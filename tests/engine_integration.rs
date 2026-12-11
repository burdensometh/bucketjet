use bucketjet::engine::{Condition, Engine, Mutation};
use bucketjet::journal::Fault;
use bucketjet::snapshot::View;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};

static SEQ: AtomicUsize = AtomicUsize::new(0);

struct Fixture(PathBuf);

impl Fixture {
    fn new() -> Self {
        let dir = std::env::temp_dir().join(format!(
            "bucketjet-test-{}-{}", std::process::id(), SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        Engine::create(&dir, 41, 4).unwrap();
        Self(dir)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for Fixture {
    fn drop(&mut self) { let _ = std::fs::remove_dir_all(&self.0); }
}

#[test]
fn split_merge_preserve_old_view_and_every_key() {
    let fixture = Fixture::new();
    let mut engine = Engine::open(fixture.path()).unwrap();
    let keys: Vec<Vec<u8>> = (0..21).map(|n| format!("key-{n}").into_bytes()).collect();
    let content = vec![b'v'; 3000];
    let inserted = engine.write(
        "initial".into(), keys.iter().cloned().map(|key| Mutation::put(key, content.clone())).collect(), Fault::None
    ).unwrap();
    engine.pin("initial".into(), View::Current).unwrap();
    let prior = engine.audit(&View::Current).unwrap();
    let split = engine.split("grow".into(), Fault::None).unwrap();
    assert_eq!(split.affected, vec![0, 2]);
    assert_eq!(engine.audit(&View::Current).unwrap().digest, prior.digest);
    let merged = engine.merge("shrink".into(), Fault::None).unwrap();
    assert_eq!(merged.affected, vec![0]);
    assert_eq!(engine.audit(&View::Current).unwrap().digest, prior.digest);
    engine.checkpoint(Fault::None).unwrap();
    drop(engine);
    let engine = Engine::open(fixture.path()).unwrap();
    for key in &keys {
        let row = engine.lookup(key, &View::Pin("initial".into())).unwrap().record.unwrap();
        assert_eq!(row.revision, inserted.generation);
        assert_eq!(row.value, content);
    }
}

#[test]
fn failed_condition_commits_neither_change() {
    let fixture = Fixture::new();
    let mut engine = Engine::open(fixture.path()).unwrap();
    let original = engine.write(
        "initial".into(), vec![Mutation::put(b"a".to_vec(), b"old".to_vec())], Fault::None
    ).unwrap();
    let result = engine.write(
        "failed".into(),
        vec![
            Mutation::put(b"b".to_vec(), b"new".to_vec()),
            Mutation::delete(b"a".to_vec()).expecting(Condition::Revision(original.generation + 1)),
        ],
        Fault::None,
    );
    assert_eq!(result.unwrap_err().code(), "conflict");
    drop(engine);
    let engine = Engine::open(fixture.path()).unwrap();
    assert!(engine.lookup(b"b", &View::Current).unwrap().record.is_none());
    assert_eq!(engine.lookup(b"a", &View::Current).unwrap().record.unwrap().value, b"old");
    assert!(engine.labels("failed").unwrap().is_empty());
}

#[test]
fn trimming_and_vacuum_keep_only_reachable_chains() {
    let fixture = Fixture::new();
    let mut engine = Engine::open(fixture.path()).unwrap();
    for n in 1..=4 {
        engine.write(format!("write-{n}"), vec![Mutation::put(b"key".to_vec(), vec![n])], Fault::None).unwrap();
        if n == 1 {
            engine.pin("old".into(), View::Current).unwrap();
        }
    }
    engine.trim_history(4).unwrap();
    assert_eq!(engine.physical().unwrap().disk.pages, 4);
    assert_eq!(engine.vacuum().unwrap().deleted.pages, 2);
    assert_eq!(engine.physical().unwrap().reclaimable.pages, 0);
    let old = engine.lookup(b"key", &View::Pin("old".into())).unwrap().record.unwrap();
    assert_eq!(old.value, vec![1]);
    engine.unpin("old".into()).unwrap();
    engine.trim_history(4).unwrap();
    assert_eq!(engine.vacuum().unwrap().deleted.pages, 1);
}

fn put(engine: &mut Engine, label: &str, key: &[u8], value: &[u8]) {
    engine.write(label.into(), vec![Mutation::put(key.to_vec(), value.to_vec())], Fault::None).unwrap();
}

fn tear_checkpoint(path: &Path) -> Vec<u8> {
    let checkpoint = path.join("checkpoint.bjc");
    let bytes = fs::read(&checkpoint).unwrap();
    let torn = bytes[..bytes.len() / 2].to_vec();
    fs::write(&checkpoint, &torn).unwrap();
    torn
}

#[test]
fn torn_checkpoint_recovers_confirmed_writes_and_pinned_history() {
    let fixture = Fixture::new();
    let mut engine = Engine::open(fixture.path()).unwrap();
    put(&mut engine, "w1", b"apple", b"red");
    engine.pin("mark".into(), View::Current).unwrap();
    engine.checkpoint(Fault::None).unwrap();
    put(&mut engine, "w2", b"banana", b"yellow");
    put(&mut engine, "w3", b"cherry", b"green");
    drop(engine);

    let torn = tear_checkpoint(fixture.path());

    let engine = Engine::open(fixture.path()).unwrap();
    let recovery = engine.recovery();
    assert!(recovery.recovered_from_backup);
    assert!(recovery.quarantined_checkpoint);
    // Every retained WAL frame postdates the backup and is applied; the torn checkpoint itself
    // contributes nothing and no partial bytes are counted as a write.
    assert!(recovery.records_applied >= 3);
    assert_eq!(recovery.bytes_discarded, 0);
    // The damaged original is retained byte-for-byte as evidence.
    let quarantine = fixture.path().join("checkpoint.bjc.quarantine");
    assert_eq!(fs::read(&quarantine).unwrap(), torn);

    // Every write confirmed before the crash is readable, including the pinned historical view.
    let current = engine.lookup(b"cherry", &View::Current).unwrap();
    assert_eq!(current.record.unwrap().value, b"green");
    let marked = engine.lookup(b"apple", &View::Pin("mark".into())).unwrap();
    assert_eq!(marked.record.unwrap().value, b"red");
    engine.audit(&View::Current).unwrap();

    // A recovered store stays writable and reopens normally again.
    let mut engine = engine;
    put(&mut engine, "w4", b"date", b"plum");
    engine.checkpoint(Fault::None).unwrap();
    drop(engine);
    let engine = Engine::open(fixture.path()).unwrap();
    assert!(!engine.recovery().recovered_from_backup);
    assert_eq!(engine.lookup(b"date", &View::Current).unwrap().record.unwrap().value, b"plum");
    assert_eq!(engine.lookup(b"apple", &View::Pin("mark".into())).unwrap().record.unwrap().value, b"red");
}

#[test]
fn torn_checkpoint_without_usable_backup_reports_loss_and_keeps_originals() {
    let fixture = Fixture::new();
    let mut engine = Engine::open(fixture.path()).unwrap();
    put(&mut engine, "w1", b"apple", b"red");
    engine.checkpoint(Fault::None).unwrap();
    put(&mut engine, "w2", b"banana", b"yellow");
    drop(engine);

    let primary = fixture.path().join("checkpoint.bjc");
    let backup = fixture.path().join("checkpoint.bjc.bak");
    let wal = fixture.path().join("events.bjw");
    let originals = [
        ("primary", fs::read(&primary).unwrap()),
        ("backup", fs::read(&backup).unwrap()),
        ("wal", fs::read(&wal).unwrap()),
    ];
    fs::write(&primary, &originals[0].1[..originals[0].1.len() / 2]).unwrap();
    fs::write(&backup, &originals[1].1[..originals[1].1.len() / 2]).unwrap();

    let error = match Engine::open(fixture.path()) {
        Err(error) => error,
        Ok(_) => panic!("opening a store without any valid checkpoint must fail"),
    };
    assert_eq!(error.code(), "corrupt");
    // Evidence is insufficient: nothing on disk may be rewritten or removed.
    assert_eq!(fs::read(&primary).unwrap().len(), originals[0].1.len() / 2);
    assert_eq!(fs::read(&backup).unwrap().len(), originals[1].1.len() / 2);
    assert_eq!(fs::read(&wal).unwrap(), originals[2].1);
}

fn bucketjet_bin() -> PathBuf {
    // `cargo test` exposes the built binary through this compile-time env var.
    PathBuf::from(env!("CARGO_BIN_EXE_bucketjet"))
}

#[test]
fn half_written_wal_frame_is_discarded_not_committed() {
    let fixture = Fixture::new();
    let mut engine = Engine::open(fixture.path()).unwrap();
    put(&mut engine, "w1", b"apple", b"red");
    engine.checkpoint(Fault::None).unwrap();
    put(&mut engine, "w2", b"banana", b"yellow");
    drop(engine);

    // The child process exits mid-WAL-frame, leaving a physically incomplete final frame.
    let status = Command::new(bucketjet_bin())
        .arg(fixture.path())
        .args(["stop", "partial-wal", "put", "w3", "cherry", "green", "-"])
        .status()
        .unwrap();
    assert_eq!(status.code(), Some(86));

    let engine = Engine::open(fixture.path()).unwrap();
    assert!(engine.lookup(b"cherry", &View::Current).unwrap().record.is_none());
    assert_eq!(engine.lookup(b"banana", &View::Current).unwrap().record.unwrap().value, b"yellow");
    assert!(engine.recovery().bytes_discarded > 0);
    let mut engine = engine;
    put(&mut engine, "w4", b"date", b"plum");
    drop(engine);
    let engine = Engine::open(fixture.path()).unwrap();
    assert_eq!(engine.lookup(b"date", &View::Current).unwrap().record.unwrap().value, b"plum");
}

#[test]
fn checkpoint_keeps_backup_replayable_wal_prefix_across_generations() {
    let fixture = Fixture::new();
    let mut engine = Engine::open(fixture.path()).unwrap();
    for key in [b"a".as_slice(), b"b", b"c"] {
        put(&mut engine, "batch1", key, b"one");
    }
    engine.checkpoint(Fault::None).unwrap();
    put(&mut engine, "batch2", b"d", b"two");
    put(&mut engine, "batch2", b"e", b"two");
    engine.checkpoint(Fault::None).unwrap();
    put(&mut engine, "batch3", b"f", b"three");
    drop(engine);

    // Tear the newest primary: the retained backup plus its untrimmed WAL suffix must rebuild it.
    tear_checkpoint(fixture.path());
    let engine = Engine::open(fixture.path()).unwrap();
    assert!(engine.recovery().recovered_from_backup);
    for key in [b"a".as_slice(), b"b", b"c", b"d", b"e", b"f"] {
        assert!(engine.lookup(key, &View::Current).unwrap().record.is_some(), "missing {key:?}");
    }
    engine.audit(&View::Current).unwrap();
}

#[test]
fn checkpoint_published_before_wal_trim_still_reopens_after_crash() {
    let fixture = Fixture::new();
    let mut engine = Engine::open(fixture.path()).unwrap();
    put(&mut engine, "w1", b"apple", b"red");
    engine.checkpoint(Fault::None).unwrap();
    put(&mut engine, "w2", b"banana", b"yellow");
    drop(engine);

    // The child publishes the new checkpoint and exits before its WAL prefix trim.
    let status = Command::new(bucketjet_bin())
        .arg(fixture.path())
        .args(["stop", "after-checkpoint", "checkpoint"])
        .status()
        .unwrap();
    assert_eq!(status.code(), Some(86));

    let engine = Engine::open(fixture.path()).unwrap();
    assert!(!engine.recovery().recovered_from_backup);
    assert_eq!(engine.lookup(b"banana", &View::Current).unwrap().record.unwrap().value, b"yellow");
}

#[test]
fn missing_primary_checkpoint_is_a_reported_loss_without_backup() {
    let fixture = Fixture::new();
    let mut engine = Engine::open(fixture.path()).unwrap();
    put(&mut engine, "w1", b"apple", b"red");
    drop(engine);
    // No checkpoint was ever taken, so there is no backup checkpoint to fall back to.
    fs::remove_file(fixture.path().join("checkpoint.bjc")).unwrap();

    let error = match Engine::open(fixture.path()) {
        Err(error) => error,
        Ok(_) => panic!("opening a store whose primary checkpoint vanished must fail"),
    };
    assert_eq!(error.code(), "missing");
    assert!(fixture.path().join("events.bjw").exists());
}

#[test]
fn missing_primary_after_a_checkpoint_rebuilds_from_backup_and_wal() {
    let fixture = Fixture::new();
    let mut engine = Engine::open(fixture.path()).unwrap();
    put(&mut engine, "w1", b"apple", b"red");
    engine.checkpoint(Fault::None).unwrap();
    put(&mut engine, "w2", b"banana", b"yellow");
    drop(engine);
    // Simulate the window where the old primary was promoted to backup before a new one published.
    fs::remove_file(fixture.path().join("checkpoint.bjc")).unwrap();
    assert!(fixture.path().join("checkpoint.bjc.bak").exists());

    let engine = Engine::open(fixture.path()).unwrap();
    assert!(engine.recovery().recovered_from_backup);
    assert!(!engine.recovery().quarantined_checkpoint);
    assert_eq!(engine.lookup(b"banana", &View::Current).unwrap().record.unwrap().value, b"yellow");
    assert!(fixture.path().join("checkpoint.bjc").exists());
}

#[test]
fn repeated_torn_checkpoints_use_distinct_quarantine_names() {
    let fixture = Fixture::new();
    for round in 0..2u8 {
        let mut engine = Engine::open(fixture.path()).unwrap();
        put(&mut engine, "w", format!("key-{round}").as_bytes(), b"v");
        engine.checkpoint(Fault::None).unwrap();
        drop(engine);
        tear_checkpoint(fixture.path());
        let engine = Engine::open(fixture.path()).unwrap();
        assert!(engine.recovery().recovered_from_backup);
        drop(engine);
    }
    assert!(fixture.path().join("checkpoint.bjc.quarantine").exists());
    assert!(fixture.path().join("checkpoint.bjc.quarantine.1").exists());
}

#[test]
fn trim_wal_does_not_break_following_append_and_reopen() {
    let fixture = Fixture::new();
    let mut engine = Engine::open(fixture.path()).unwrap();
    for n in 0..6u8 {
        put(&mut engine, "w", &[b'k', n], &[b'v', n]);
        if n % 2 == 1 {
            engine.checkpoint(Fault::None).unwrap();
        }
    }
    drop(engine);
    let engine = Engine::open(fixture.path()).unwrap();
    assert_eq!(engine.recovery().records_applied, 0);
    engine.audit(&View::Current).unwrap();
    let mut engine = engine;
    put(&mut engine, "tail", b"last", b"word");
    drop(engine);
    let engine = Engine::open(fixture.path()).unwrap();
    assert_eq!(engine.lookup(b"last", &View::Current).unwrap().record.unwrap().value, b"word");
}
