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
