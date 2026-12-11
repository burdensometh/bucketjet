use bucketjet::buckets::MANIFEST_PAGES;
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
            "bucketjet-manifest-{}-{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        Engine::create(&dir, 41, 4_000).unwrap();
        Self(dir)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn big_value(marker: u8) -> Vec<u8> {
    vec![marker; 1_000]
}

/// Loads one bucket with enough ~1KB records to cross the manifest threshold.
/// Returns the bucket id that ended up with at least MANIFEST_PAGES pages and
/// the full ordered list of keys routed there.
fn load_hot_bucket(engine: &mut Engine) -> (u32, Vec<Vec<u8>>) {
    let mut routed: Vec<Vec<u8>> = Vec::new();
    for n in 0..200u32 {
        let key = format!("key-{n:04}").into_bytes();
        let report = engine
            .write(
                "bulk".into(),
                vec![Mutation::put(key.clone(), big_value(b'v'))],
                Fault::None,
            )
            .unwrap();
        if report.affected == [0] {
            routed.push(key);
        }
    }
    let info = engine.bucket_info(&View::Current, Some(0)).unwrap();
    let (_, root) = info.buckets[0];
    assert!(
        root.pages >= MANIFEST_PAGES,
        "test setup needs a bucket with at least {MANIFEST_PAGES} pages, got {}",
        root.pages
    );
    (0, routed)
}

#[test]
fn single_key_rewrite_writes_at_most_a_quarter_of_the_bucket() {
    let fixture = Fixture::new();
    let mut engine = Engine::open(fixture.path()).unwrap();
    let (bucket, keys) = load_hot_bucket(&mut engine);
    let before = engine.bucket_info(&View::Current, Some(bucket)).unwrap().buckets[0].1;

    // Exercise first, middle and last leaf positions of the indexed bucket.
    let positions = [0usize, keys.len() / 2, keys.len() - 1];
    for (round, position) in positions.into_iter().enumerate() {
        let key = keys[position].clone();
        let report = engine
            .write(
                format!("tweak-{round}"),
                vec![Mutation::put(key.clone(), big_value(b'z'))],
                Fault::None,
            )
            .unwrap();
        assert_eq!(report.affected, vec![bucket]);
        assert!(
            report.pages.bytes <= before.bytes / 4,
            "round {round}: wrote {} bytes for a one-key overwrite, quarter of bucket is {}",
            report.pages.bytes,
            before.bytes / 4
        );
        // A single leaf plus a small manifest chain: never a full rewrite.
        assert!(
            report.pages.pages <= u64::from(before.pages) / 4 + 2,
            "round {round}: wrote {} pages, bucket had {}",
            report.pages.pages,
            before.pages
        );
        let updated = engine.lookup(&key, &View::Current).unwrap().record.unwrap();
        assert_eq!(updated.value, big_value(b'z'));
        assert_eq!(updated.revision, report.generation);
    }
}

#[test]
fn overwrite_keeps_every_other_key_and_root_accounting() {
    let fixture = Fixture::new();
    let mut engine = Engine::open(fixture.path()).unwrap();
    let (bucket, keys) = load_hot_bucket(&mut engine);
    let before = engine.bucket_info(&View::Current, Some(bucket)).unwrap().buckets[0].1;
    let target = keys[keys.len() / 3].clone();

    engine
        .write(
            "one".into(),
            vec![Mutation::put(target.clone(), big_value(b'q'))],
            Fault::None,
        )
        .unwrap();

    // Every untouched key keeps its original value and revision.
    for key in &keys {
        let record = engine.lookup(key, &View::Current).unwrap().record.unwrap();
        if *key == target {
            assert_eq!(record.value, big_value(b'q'));
        } else {
            assert_eq!(record.value, big_value(b'v'));
        }
    }
    let after = engine.bucket_info(&View::Current, Some(bucket)).unwrap().buckets[0].1;
    assert_eq!(after.records, before.records);
    // Physical scan and formal verification must agree on the whole directory.
    let scan = engine.scan(&View::Current, Some(bucket)).unwrap();
    assert_eq!(scan.records.len() as u64, after.records);
    engine.audit(&View::Current).unwrap();
    engine.audit_bucket(&View::Current, bucket).unwrap();
}

#[test]
fn delete_in_indexed_bucket_removes_only_that_key() {
    let fixture = Fixture::new();
    let mut engine = Engine::open(fixture.path()).unwrap();
    let (bucket, keys) = load_hot_bucket(&mut engine);
    let victim = keys[7].clone();

    let report = engine
        .write("drop".into(), vec![Mutation::delete(victim.clone())], Fault::None)
        .unwrap();
    let after = engine.bucket_info(&View::Current, Some(bucket)).unwrap().buckets[0].1;
    assert!(
        report.pages.bytes <= after.bytes / 4 + 1024,
        "delete rewrote {} bytes, bucket is now {} bytes",
        report.pages.bytes,
        after.bytes
    );
    assert!(engine.lookup(&victim, &View::Current).unwrap().record.is_none());
    // All siblings survive and verify still passes.
    for key in keys.iter().filter(|key| **key != victim) {
        assert!(engine.lookup(key, &View::Current).unwrap().record.is_some());
    }
    engine.audit(&View::Current).unwrap();
}

#[test]
fn retained_generation_keeps_old_values_after_reopen() {
    let fixture = Fixture::new();
    let mut engine = Engine::open(fixture.path()).unwrap();
    let (_, keys) = load_hot_bucket(&mut engine);
    engine.pin("snapshot".into(), View::Current).unwrap();
    let changed = keys[10].clone();
    let deleted = keys[11].clone();
    engine
        .write(
            "mutate".into(),
            vec![
                Mutation::put(changed.clone(), big_value(b'n')),
                Mutation::delete(deleted.clone()),
            ],
            Fault::None,
        )
        .unwrap();
    engine.checkpoint(Fault::None).unwrap();
    drop(engine);

    let engine = Engine::open(fixture.path()).unwrap();
    // The retained view still sees the old value and the since-deleted key.
    let old = engine.lookup(&changed, &View::Pin("snapshot".into())).unwrap().record.unwrap();
    assert_eq!(old.value, big_value(b'v'));
    let deleted_old = engine.lookup(&deleted, &View::Pin("snapshot".into())).unwrap();
    assert!(deleted_old.record.is_some());
    // The current view sees the new value and the deletion, even after reopen.
    let now = engine.lookup(&changed, &View::Current).unwrap().record.unwrap();
    assert_eq!(now.value, big_value(b'n'));
    assert!(engine.lookup(&deleted, &View::Current).unwrap().record.is_none());
    engine.audit(&View::Pin("snapshot".into())).unwrap();
    engine.audit(&View::Current).unwrap();
}

#[test]
fn split_and_merge_after_mutations_never_revive_old_or_deleted_rows() {
    let fixture = Fixture::new();
    let mut engine = Engine::open(fixture.path()).unwrap();
    let (_, keys) = load_hot_bucket(&mut engine);
    let changed = keys[5].clone();
    let deleted = keys[6].clone();
    engine
        .write(
            "mutate".into(),
            vec![
                Mutation::put(changed.clone(), big_value(b'm')),
                Mutation::delete(deleted.clone()),
            ],
            Fault::None,
        )
        .unwrap();
    let live_digest = engine.audit(&View::Current).unwrap().digest;

    // Splitting partitions the live chain: the deleted key stays gone, the new
    // value travels with its key.
    engine.split("grow".into(), Fault::None).unwrap();
    assert!(engine.lookup(&deleted, &View::Current).unwrap().record.is_none());
    assert_eq!(
        engine.lookup(&changed, &View::Current).unwrap().record.unwrap().value,
        big_value(b'm')
    );
    let split_scan = engine.scan(&View::Current, None).unwrap();
    assert!(split_scan.records.iter().all(|row| row.record.key != deleted));
    engine.audit(&View::Current).unwrap();

    // Merging back must not resurrect anything either.
    engine.merge("shrink".into(), Fault::None).unwrap();
    assert!(engine.lookup(&deleted, &View::Current).unwrap().record.is_none());
    assert_eq!(
        engine.lookup(&changed, &View::Current).unwrap().record.unwrap().value,
        big_value(b'm')
    );
    for key in keys.iter().filter(|key| **key != deleted && **key != changed) {
        assert_eq!(
            engine.lookup(key, &View::Current).unwrap().record.unwrap().value,
            big_value(b'v')
        );
    }
    engine.audit(&View::Current).unwrap();
    // The split/merge pair preserved the live logical content digest.
    assert_eq!(engine.audit(&View::Current).unwrap().digest, live_digest);
}

#[test]
fn vacuum_reclaims_retired_leaves_without_harming_views() {
    let fixture = Fixture::new();
    let mut engine = Engine::open(fixture.path()).unwrap();
    let (_, keys) = load_hot_bucket(&mut engine);
    engine.pin("keep".into(), View::Current).unwrap();
    let key = keys[0].clone();
    for marker in 1u8..=4 {
        engine
            .write(
                format!("rev-{marker}"),
                vec![Mutation::put(key.clone(), big_value(marker))],
                Fault::None,
            )
            .unwrap();
    }
    // Retained generations keep pages reachable; trim the unpinned ones first.
    let current = engine.status().unwrap().generation;
    engine.trim_history(current).unwrap();
    let physical = engine.physical().unwrap();
    assert!(physical.reclaimable.pages > 0);
    let removed = engine.vacuum().unwrap().deleted;
    assert_eq!(removed.pages, physical.reclaimable.pages);
    assert_eq!(engine.physical().unwrap().reclaimable.pages, 0);
    // Pinned history still reads after the garbage collection.
    let pinned = engine.lookup(&key, &View::Pin("keep".into())).unwrap().record.unwrap();
    assert_eq!(pinned.value, big_value(b'v'));
    assert_eq!(engine.lookup(&key, &View::Current).unwrap().record.unwrap().value, big_value(4));
    engine.audit(&View::Current).unwrap();
    engine.audit(&View::Pin("keep".into())).unwrap();
}

#[test]
fn small_buckets_remain_plain_chains_and_still_work() {
    // Low load target keeps every bucket well below the manifest threshold.
    let dir = std::env::temp_dir().join(format!(
        "bucketjet-small-{}-{}",
        std::process::id(),
        SEQ.fetch_add(1, Ordering::Relaxed)
    ));
    Engine::create(&dir, 41, 4).unwrap();
    let mut engine = Engine::open(&dir).unwrap();
    let keys: Vec<Vec<u8>> = (0..8).map(|n| format!("k{n}").into_bytes()).collect();
    engine
        .write(
            "seed".into(),
            keys.iter().cloned().map(|key| Mutation::put(key, b"v".to_vec())).collect(),
            Fault::None,
        )
        .unwrap();
    let before = engine.bucket_info(&View::Current, None).unwrap();
    assert!(before.buckets.iter().all(|(_, root)| root.pages < MANIFEST_PAGES));

    let report = engine
        .write("edit".into(), vec![Mutation::put(keys[0].clone(), b"w".to_vec())], Fault::None)
        .unwrap();
    // A plain chain rewrite touches the whole small bucket; correctness holds.
    let after = engine.bucket_info(&View::Current, None).unwrap();
    assert_eq!(after.buckets.iter().map(|(_, root)| root.records).sum::<u64>(), 8);
    assert_eq!(report.changed, 1);
    assert_eq!(engine.lookup(&keys[0], &View::Current).unwrap().record.unwrap().value, b"w");
    engine.audit(&View::Current).unwrap();
    drop(engine);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn failed_condition_allocates_nothing_and_keeps_manifest_intact() {
    let fixture = Fixture::new();
    let mut engine = Engine::open(fixture.path()).unwrap();
    let (_, keys) = load_hot_bucket(&mut engine);
    let disk_before = engine.physical().unwrap().disk;
    let result = engine.write(
        "failed".into(),
        vec![Mutation::put(keys[0].clone(), b"x".to_vec()).expecting(Condition::Absent)],
        Fault::None,
    );
    assert_eq!(result.unwrap_err().code(), "conflict");
    assert_eq!(engine.physical().unwrap().disk, disk_before);
    assert!(engine.labels("failed").unwrap().is_empty());
    engine.audit(&View::Current).unwrap();
}
