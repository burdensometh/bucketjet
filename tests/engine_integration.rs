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

    fn page_path(&self, id: u64) -> PathBuf {
        self.0.join("pages").join(format!("{id:016x}.bjp"))
    }

    /// Flip one payload byte of a page file to simulate medium damage. The
    /// page frame checksum then no longer matches.
    fn corrupt_page(&self, id: u64) {
        let path = self.page_path(id);
        let mut bytes = std::fs::read(&path).unwrap();
        let index = bytes.len() - 1;
        bytes[index] ^= 0xff;
        std::fs::write(&path, bytes).unwrap();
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

fn seed_keys(engine: &mut Engine, count: u32) {
    let content = vec![b'z'; 200];
    for n in 0..count {
        let key = format!("key-{n:03}");
        engine.write(
            format!("seed-{n}"),
            vec![Mutation::put(key.into_bytes(), content.clone())],
            Fault::None,
        )
        .unwrap();
    }
}

#[test]
fn incremental_verify_reads_only_changed_chains() {
    let fixture = Fixture::new();
    let mut engine = Engine::open(fixture.path()).unwrap();
    seed_keys(&mut engine, 12);

    // First verification is fully physical: every chain is traversed.
    let first = engine.audit(&View::Current).unwrap();
    assert!(first.full);
    assert_eq!(first.baseline, None);
    assert_eq!(first.reused_buckets, 0);
    assert_eq!(first.verified_buckets, first.buckets);
    let physical_first = first.physical_pages;
    assert!(physical_first > 0);

    // Repeating the same verification reuses every conclusion and reads
    // nothing physically, yet reaches the identical verdict.
    let again = engine.audit(&View::Current).unwrap();
    assert!(!again.full);
    assert_eq!(again.baseline, Some(first.generation));
    assert_eq!(again.reused_buckets, first.buckets);
    assert_eq!(again.physical_pages, 0);
    assert_eq!(again.digest, first.digest);
    assert_eq!(again.records, first.records);

    // A full re-verification of the same generation matches the conclusion.
    let forced = engine.audit_full(&View::Current).unwrap();
    assert!(forced.full);
    assert_eq!(forced.digest, first.digest);
    assert_eq!(forced.records, first.records);
    assert_eq!(forced.physical_pages, physical_first);

    // One more write changes exactly one bucket chain.
    let before = engine.status().unwrap().generation;
    engine
        .write("extra".into(), vec![Mutation::put(b"key-extra".to_vec(), b"v".to_vec())], Fault::None)
        .unwrap();
    let changed = engine.compare_views(&View::Generation(before), &View::Current).unwrap();
    assert_eq!(changed.changed.len(), 1);

    let next = engine.audit(&View::Current).unwrap();
    assert!(!next.full);
    assert_eq!(next.baseline, Some(before));
    // Only the changed chain is traversed; every other chain is reused.
    assert_eq!(next.verified_buckets, 1);
    assert_eq!(next.reused_buckets, next.buckets - 1);
    assert!(next.physical_pages > 0 && next.physical_pages < physical_first);
    // The logical conclusion still equals a full physical traversal.
    let next_full = engine.audit_full(&View::Current).unwrap();
    assert_eq!(next_full.digest, next.digest);
    assert_eq!(next_full.records, next.records);
}

#[test]
fn split_verifies_key_placement_on_both_partner_chains() {
    let fixture = Fixture::new();
    let mut engine = Engine::open(fixture.path()).unwrap();
    seed_keys(&mut engine, 20);
    let before = engine.audit(&View::Current).unwrap();
    let split = engine.split("grow".into(), Fault::None).unwrap();

    // A split rewrites both partner roots, so both chains must be traversed
    // physically even when their record counts happen to match.
    let after = engine.audit(&View::Current).unwrap();
    assert_eq!(split.affected.len(), 2);
    assert_eq!(after.verified_buckets, 2);
    assert_eq!(after.reused_buckets, after.buckets - 2);
    // Moving records between partners does not change the logical content.
    assert_eq!(after.digest, before.digest);
    assert_eq!(after.records, before.records);

    // Every record still routes to the bucket that physically holds it.
    let scan = engine.scan(&View::Current, None).unwrap();
    for row in scan.records {
        let routed = engine.lookup(&row.record.key, &View::Current).unwrap();
        assert_eq!(routed.bucket, row.bucket, "key {:?} routed to the wrong bucket", row.record.key);
    }

    // The full traversal of the split generation reaches the same conclusion.
    let forced = engine.audit_full(&View::Current).unwrap();
    assert_eq!(forced.digest, after.digest);
    assert_eq!(forced.records, after.records);
}

#[test]
fn damaged_changed_chain_is_reported_incrementally() {
    let fixture = Fixture::new();
    let mut engine = Engine::open(fixture.path()).unwrap();
    seed_keys(&mut engine, 12);
    let verified = engine.audit(&View::Current).unwrap();

    // Damage a page on the chain that the next write will replace, so the
    // corruption sits on a changed chain rather than a reused one.
    let target = engine.lookup(b"key-000", &View::Current).unwrap();
    let victim = target.root.head;
    engine
        .write("rewrite".into(), vec![Mutation::put(b"key-000".to_vec(), b"new".to_vec())], Fault::None)
        .unwrap();
    assert_eq!(verified.generation + 1, engine.status().unwrap().generation);

    // Corrupt a freshly allocated page of the new chain.
    let fresh = engine.lookup(b"key-000", &View::Current).unwrap();
    assert_ne!(fresh.root.head, victim);
    drop(engine);
    let engine = Engine::open(fixture.path()).unwrap();
    fixture.corrupt_page(fresh.root.head);

    // The incremental verification must still physically read the changed
    // chain and surface the damaged page as a corruption error.
    let error = engine.audit(&View::Current).unwrap_err();
    assert_eq!(error.code(), "corrupt");
    assert!(error.to_string().contains(&fresh.root.head.to_string()));

    // A forced full verification reports the same damage.
    let full_error = engine.audit_full(&View::Current).unwrap_err();
    assert_eq!(full_error.code(), "corrupt");
}

#[test]
fn damaged_reused_chain_is_reported_on_full_reverify() {
    let fixture = Fixture::new();
    let mut engine = Engine::open(fixture.path()).unwrap();
    seed_keys(&mut engine, 12);
    engine.audit(&View::Current).unwrap();

    // Find two records that live in different buckets, then a write touching
    // one bucket leaves the other bucket's chain unchanged and reusable.
    let scan = engine.scan(&View::Current, None).unwrap();
    let touched_bucket = scan.records[0].bucket;
    let other = scan.records.iter().find(|row| row.bucket != touched_bucket)
        .expect("fixture must populate more than one bucket");
    let victim_key = other.record.key.clone();
    let victim = engine.lookup(&victim_key, &View::Current).unwrap().root.head;

    engine
        .write("rewrite".into(), vec![Mutation::put(scan.records[0].record.key.clone(), b"new".to_vec())], Fault::None)
        .unwrap();
    // The other chain keeps the same physical root after the write.
    assert_eq!(engine.lookup(&victim_key, &View::Current).unwrap().root.head, victim);
    drop(engine);
    fixture.corrupt_page(victim);

    let engine = Engine::open(fixture.path()).unwrap();
    // A fresh engine has no cache, so the first audit is full and detects it.
    let error = engine.audit(&View::Current).unwrap_err();
    assert_eq!(error.code(), "corrupt");
    assert!(error.to_string().contains(&victim.to_string()));
}

#[test]
fn older_retained_view_rechecks_chain_publication_bound() {
    let fixture = Fixture::new();
    let mut engine = Engine::open(fixture.path()).unwrap();
    seed_keys(&mut engine, 12);
    let pinned = engine.status().unwrap().generation;
    engine.pin("old".into(), View::Current).unwrap();

    // A later write rewrites one bucket; the partner bucket's chain is shared
    // unchanged between the pinned view and the current view.
    let scan = engine.scan(&View::Current, None).unwrap();
    let shared_bucket = {
        let touched = engine
            .write(
                "later".into(),
                vec![Mutation::put(scan.records[0].record.key.clone(), b"new".to_vec())],
                Fault::None,
            )
            .unwrap()
            .affected[0];
        (0..scan.records.len() as u32).find(|id| *id != touched).unwrap()
    };
    let current = engine.status().unwrap().generation;

    // Verify the newer generation first so its chain conclusions are cached.
    let newer = engine.audit(&View::Current).unwrap();
    assert_eq!(newer.generation, current);

    // The pinned, older view must still verify. The shared chain's pages were
    // all published at or before the pinned generation, so its conclusion is
    // reusable even though it was first proven against a newer view.
    let older = engine.audit(&View::Pin("old".into())).unwrap();
    assert_eq!(older.generation, pinned);
    let shared = engine.audit_bucket(&View::Pin("old".into()), shared_bucket).unwrap();
    assert!(!shared.full, "unchanged shared chain should be reused");
    assert_eq!(shared.read.pages, 0);

    // The full re-verification of the old view reaches the same conclusion.
    let forced = engine.audit_full(&View::Pin("old".into())).unwrap();
    assert_eq!(forced.digest, older.digest);
    assert_eq!(forced.records, older.records);
}

#[test]
fn pruned_generation_can_still_be_fully_reverified() {
    let fixture = Fixture::new();
    let mut engine = Engine::open(fixture.path()).unwrap();
    seed_keys(&mut engine, 8);
    let pinned_generation = engine.status().unwrap().generation;
    engine.pin("keep".into(), View::Current).unwrap();
    for n in 0..6u32 {
        engine
            .write(format!("later-{n}"), vec![Mutation::put(format!("later-{n}").into_bytes(), b"v".to_vec())], Fault::None)
            .unwrap();
    }
    let current = engine.audit(&View::Current).unwrap();

    // Trim every unpinned intermediate generation; the pinned view survives.
    let cutoff = current.generation;
    let removed = engine.trim_history(cutoff).unwrap();
    assert!(removed > 0);

    // The pinned generation is still retained and verifies completely.
    let pinned = engine.audit_full(&View::Pin("keep".into())).unwrap();
    assert!(pinned.full);
    assert_eq!(pinned.generation, pinned_generation);

    // An incremental first look at the pinned view degrades gracefully to a
    // full traversal because its baseline was pruned.
    let again = engine.audit(&View::Pin("keep".into())).unwrap();
    assert_eq!(again.digest, pinned.digest);
    assert_eq!(again.records, pinned.records);

    // The current view still verifies and agrees with the full conclusion.
    let current_now = engine.audit(&View::Current).unwrap();
    assert_eq!(current_now.digest, current.digest);
    assert_eq!(current_now.records, current.records);
}
