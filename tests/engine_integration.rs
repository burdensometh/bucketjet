use bucketjet::engine::{Condition, Engine, Mutation};
use bucketjet::journal::Fault;
use bucketjet::snapshot::View;
use std::path::{Path, PathBuf};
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

fn long_chain_engine() -> (Fixture, Engine, Vec<Vec<u8>>) {
    let fixture = Fixture::new();
    let mut engine = Engine::open(fixture.path()).unwrap();
    // 1024 large records, three batches under the 1024 mutation limit. Each
    // record is large enough to own a whole page, giving long overflow chains.
    let keys: Vec<Vec<u8>> = (0..1024).map(|n| format!("key-{n:05}").into_bytes()).collect();
    let value = vec![b'x'; 3000];
    for chunk in keys.chunks(500) {
        engine.write(
            "load".into(),
            chunk.iter().cloned().map(|key| Mutation::put(key, value.clone())).collect(),
            Fault::None,
        ).unwrap();
    }
    (fixture, engine, keys)
}

#[test]
fn point_lookup_prunes_long_overflow_chains() {
    let (_fixture, mut engine, keys) = long_chain_engine();
    let info = engine.bucket_info(&View::Current, None).unwrap();
    let largest = info.buckets.iter().map(|(_, root)| root.pages).max().unwrap();
    assert!(largest >= 8, "test needs a bucket with at least eight physical pages, got {largest}");

    // Every existing key still returns the exact record after reading one page.
    for key in keys.iter().step_by(7) {
        let lookup = engine.lookup(key, &View::Current).unwrap();
        let record = lookup.record.expect("present key must be found");
        assert_eq!(record.key, *key);
        assert_eq!(record.value, vec![b'x'; 3000]);
        assert_eq!(lookup.read.pages, 1);
        assert!(lookup.root.index.len() == lookup.root.pages as usize);
    }

    // Obviously mismatched missing keys read at most two pages on the long
    // chains, and never return a record.
    let missing = [
        b"aaaaa".to_vec(),
        b"key-00000x".to_vec(),
        b"key-99999".to_vec(),
        b"zzzzz".to_vec(),
        b"middle-missing-key".to_vec(),
    ];
    for key in missing {
        let lookup = engine.lookup(&key, &View::Current).unwrap();
        assert!(lookup.record.is_none());
        assert!(lookup.read.pages <= 2, "missing key read {} pages", lookup.read.pages);
    }

    // A key routing to an empty bucket is answered without touching any page.
    engine.split("grow".into(), Fault::None).unwrap();
    let empty = engine.bucket_info(&View::Current, None).unwrap().buckets.into_iter()
        .find(|(_, root)| root.head == 0)
        .map(|(bucket, _)| bucket);
    if let Some(bucket) = empty {
        // Probe keys until one routes into the empty bucket.
        for n in 0..10_000u32 {
            let key = format!("probe-{n}").into_bytes();
            let lookup = engine.lookup(&key, &View::Current).unwrap();
            if lookup.bucket == bucket {
                assert!(lookup.record.is_none());
                assert_eq!(lookup.read.pages, 0);
                break;
            }
        }
    }
}

#[test]
fn inserts_deletes_and_reshapes_keep_every_generation_correct() {
    let (fixture, mut engine, keys) = long_chain_engine();
    let baseline = engine.audit(&View::Current).unwrap().digest;
    engine.pin("retained".into(), View::Current).unwrap();

    // Repeated splits retain every historical generation.
    for label in ["s1", "s2", "s3", "s4"] {
        engine.split(label.into(), Fault::None).unwrap();
    }
    // Insert a previously absent key, overwrite, and delete in later generations.
    let fresh = b"freshly-inserted-key".to_vec();
    engine.write("add".into(), vec![Mutation::put(fresh.clone(), b"one".to_vec())], Fault::None).unwrap();
    engine.write("update".into(), vec![Mutation::put(fresh.clone(), b"two".to_vec())], Fault::None).unwrap();
    let deleted = keys[123].clone();
    engine.write("drop".into(), vec![Mutation::delete(deleted.clone())], Fault::None).unwrap();
    // A merge reverses the most recent routing step.
    engine.merge("shrink".into(), Fault::None).unwrap();

    // Every retained and current view verifies, and digests stay stable where
    // no logical change happened.
    assert_eq!(engine.audit(&View::Pin("retained".into())).unwrap().digest, baseline);
    engine.audit(&View::Current).unwrap();

    // Historical view: the original keys are all present, later mutations invisible.
    for key in keys.iter().step_by(11) {
        let old = engine.lookup(key, &View::Pin("retained".into())).unwrap();
        assert!(old.record.is_some(), "historical key {:?} missing", String::from_utf8_lossy(key));
        assert_eq!(old.read.pages, 1);
    }
    let old_fresh = engine.lookup(&fresh, &View::Pin("retained".into())).unwrap();
    assert!(old_fresh.record.is_none());
    let old_deleted = engine.lookup(&deleted, &View::Pin("retained".into())).unwrap();
    assert!(old_deleted.record.is_some());

    // Current view reflects the insert/update/delete exactly, still pruned.
    let now_fresh = engine.lookup(&fresh, &View::Current).unwrap();
    assert_eq!(now_fresh.record.unwrap().value, b"two");
    assert_eq!(now_fresh.read.pages, 1);
    let now_deleted = engine.lookup(&deleted, &View::Current).unwrap();
    assert!(now_deleted.record.is_none());
    assert!(now_deleted.read.pages <= 2);
    for key in keys.iter().step_by(13) {
        if *key == deleted {
            continue;
        }
        assert!(engine.lookup(key, &View::Current).unwrap().record.is_some());
    }

    // Persistence: checkpoint and reopen must keep hints and answers intact.
    engine.checkpoint(Fault::None).unwrap();
    drop(engine);
    let engine = Engine::open(fixture.path()).unwrap();
    engine.audit(&View::Current).unwrap();
    engine.audit(&View::Pin("retained".into())).unwrap();
    assert_eq!(engine.lookup(&fresh, &View::Current).unwrap().record.unwrap().value, b"two");
    assert!(engine.lookup(&deleted, &View::Current).unwrap().record.is_none());
    assert!(engine.lookup(&fresh, &View::Pin("retained".into())).unwrap().record.is_none());
    for key in keys.iter().step_by(17) {
        assert!(engine.lookup(key, &View::Current).unwrap().record.is_some());
    }
}

#[test]
fn root_index_validates_its_hints() {
    use bucketjet::directory::PageHint;

    let hint = PageHint::new(9, b"a".to_vec(), b"z".to_vec()).unwrap();
    assert_eq!(hint.page, 9);
    assert!(PageHint::new(0, b"a".to_vec(), b"z".to_vec()).is_err());
    assert!(PageHint::new(1, Vec::new(), b"z".to_vec()).is_err());
    assert!(PageHint::new(1, b"z".to_vec(), b"a".to_vec()).is_err());
    assert!(PageHint::new(1, vec![0u8; 513], b"z".to_vec()).is_err());

    let (_fixture, engine, _keys) = long_chain_engine();
    let info = engine.bucket_info(&View::Current, None).unwrap();
    for (_, root) in info.buckets {
        // Every produced root carries one hint per page, head first, with
        // strictly increasing non-overlapping key ranges and decreasing ids.
        assert_eq!(root.index.len(), root.pages as usize);
        if root.head != 0 {
            assert_eq!(root.index[0].page, root.head);
            for pair in root.index.windows(2) {
                assert!(pair[0].page > pair[1].page);
                assert!(pair[0].max_key < pair[1].min_key);
                assert!(pair[0].min_key <= pair[0].max_key);
            }
        }
    }
}
