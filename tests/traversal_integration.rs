use bucketjet::engine::{Condition, Engine, Mutation, MAX_TRAVERSE_BATCH};
use bucketjet::journal::Fault;
use bucketjet::snapshot::View;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};

static SEQ: AtomicUsize = AtomicUsize::new(0);

struct Fixture(PathBuf);

impl Fixture {
    fn new() -> Self {
        let dir = std::env::temp_dir().join(format!(
            "bucketjet-traverse-test-{}-{}", std::process::id(), SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        Engine::create(&dir, 41, 4).unwrap();
        Self(dir)
    }

    fn path(&self) -> &Path {
        &self.0
    }

    fn reopen(&self) -> Engine {
        Engine::open(self.path()).unwrap()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) { let _ = std::fs::remove_dir_all(&self.0); }
}

fn seed_keys(engine: &mut Engine, count: u32) -> Vec<Vec<u8>> {
    let keys: Vec<Vec<u8>> = (0..count).map(|n| format!("key-{n:04}").into_bytes()).collect();
    let values: Vec<u8> = b"v0".to_vec();
    engine.write(
        "seed".into(),
        keys.iter().map(|key| Mutation::put(key.clone(), values.clone())).collect(),
        Fault::None,
    )
    .unwrap();
    keys
}

/// Drain a traversal in batches and return every delivered (key, value, revision).
fn drain(engine: &Engine, first_token: &str, limit: usize) -> Vec<(Vec<u8>, Vec<u8>, u64)> {
    let mut token = first_token.to_owned();
    let mut delivered = Vec::new();
    loop {
        let batch = engine.read_traversal(&token, limit).unwrap();
        let batch_len = batch.rows.len();
        assert!(batch_len <= limit, "batch exceeded the requested limit");
        for row in batch.rows {
            delivered.push((row.record.key, row.record.value, row.record.revision));
        }
        token = batch.next.encode(engine.seed());
        if batch.done {
            break;
        }
        assert!(batch_len > 0, "an unfinished batch must deliver rows");
    }
    delivered
}

#[test]
fn batched_traversal_returns_every_key_exactly_once() {
    let fixture = Fixture::new();
    let mut engine = fixture.reopen();
    let keys = seed_keys(&mut engine, 50);
    let snapshot_gen = engine.status().unwrap().generation;

    let cursor = engine.open_traversal("read-all".into(), View::Current, None, Fault::None).unwrap();
    let token = cursor.encode(engine.seed());
    for limit in [1usize, 3, 7, 16, 100] {
        let delivered = drain(&engine, &token, limit);
        assert_eq!(delivered.len(), keys.len());
        let mut seen: Vec<Vec<u8>> = delivered.iter().map(|(key, _, _)| key.clone()).collect();
        let unique: std::collections::BTreeSet<_> = seen.iter().collect();
        assert_eq!(unique.len(), seen.len(), "a key was delivered more than once");
        seen.sort();
        let mut expected = keys.clone();
        expected.sort();
        assert_eq!(seen, expected);
        assert!(delivered.iter().all(|(_, value, revision)| {
            value == b"v0" && *revision == snapshot_gen
        }));
    }
    engine.close_traversal("read-all".into(), Fault::None).unwrap();
    assert!(engine.traversals().is_empty());
}

#[test]
fn traversal_freezes_snapshot_against_moves_rewrites_and_deletes() {
    let fixture = Fixture::new();
    let mut engine = fixture.reopen();
    let keys = seed_keys(&mut engine, 40);
    let frozen_gen = engine.status().unwrap().generation;

    let cursor = engine.open_traversal("frozen".into(), View::Current, None, Fault::None).unwrap();
    let token = cursor.encode(engine.seed());

    // First partial batch before any mutation.
    let first = engine.read_traversal(&token, 5).unwrap();
    assert_eq!(first.rows.len(), 5);
    let partial: Vec<Vec<u8>> = first.rows.iter().map(|row| row.record.key.clone()).collect();
    let mut token = first.next.encode(engine.seed());

    // Reshape the directory several times and rewrite/delete every key.
    for _ in 0..6 {
        engine.split("grow".into(), Fault::None).unwrap();
    }
    engine.write(
        "rewrite".into(),
        keys.iter().map(|key| Mutation::put(key.clone(), b"changed".to_vec())).collect(),
        Fault::None,
    )
    .unwrap();
    engine.write(
        "wipe".into(),
        keys.iter().map(|key| Mutation::delete(key.clone())).collect(),
        Fault::None,
    )
    .unwrap();
    for _ in 0..3 {
        engine.merge("shrink".into(), Fault::None).unwrap();
    }
    assert!(engine.scan(&View::Current, None).unwrap().records.is_empty());

    // Continue from the old token: frozen values and exactly-once semantics survive.
    let mut delivered = Vec::new();
    loop {
        let batch = engine.read_traversal(&token, 4).unwrap();
        for row in batch.rows {
            assert_eq!(row.record.value, b"v0");
            assert_eq!(row.record.revision, frozen_gen);
            delivered.push(row.record.key);
        }
        token = batch.next.encode(engine.seed());
        if batch.done {
            break;
        }
    }
    let mut all = partial;
    all.append(&mut delivered);
    assert_eq!(all.len(), keys.len());
    let unique: std::collections::BTreeSet<_> = all.iter().collect();
    assert_eq!(unique.len(), keys.len());
    let mut sorted = all;
    sorted.sort();
    let mut expected = keys;
    expected.sort();
    assert_eq!(sorted, expected);

    // The frozen view is still readable and the current view is empty.
    let old_scan = engine.scan(&View::Generation(frozen_gen), None).unwrap();
    assert_eq!(old_scan.records.len(), 40);
    engine.close_traversal("frozen".into(), Fault::None).unwrap();
}

#[test]
fn traversal_survives_process_restart_with_the_same_token() {
    let fixture = Fixture::new();
    let mut engine = fixture.reopen();
    let keys = seed_keys(&mut engine, 30);
    engine.checkpoint(Fault::None).unwrap();

    let cursor = engine.open_traversal("restart-me".into(), View::Current, None, Fault::None).unwrap();
    let token = cursor.encode(engine.seed());
    let first = engine.read_traversal(&token, 7).unwrap();
    assert_eq!(first.rows.len(), 7);
    let first_keys: Vec<Vec<u8>> = first.rows.iter().map(|row| row.record.key.clone()).collect();
    let resume = first.next.encode(engine.seed());
    engine.checkpoint(Fault::None).unwrap();
    drop(engine);

    // A brand-new process: the token handed to the caller still works.
    let engine = fixture.reopen();
    assert!(engine.traversals().iter().any(|(name, _)| name == "restart-me"));
    let delivered = drain(&engine, &resume, 5);
    let mut keys_seen: Vec<Vec<u8>> = first_keys
        .into_iter()
        .chain(delivered.into_iter().map(|(key, _, _)| key))
        .collect();
    keys_seen.sort();
    let mut expected = keys;
    expected.sort();
    assert_eq!(keys_seen, expected);
    drop(engine);

    // Closing persists across restart too.
    let mut engine = fixture.reopen();
    engine.close_traversal("restart-me".into(), Fault::None).unwrap();
    drop(engine);
    let engine = fixture.reopen();
    assert!(engine.traversals().is_empty());
    let err = engine.read_traversal(&resume, 5).unwrap_err();
    assert_eq!(err.code(), "missing");
}

#[test]
fn traversal_pins_pages_against_prune_and_vacuum_until_closed() {
    let fixture = Fixture::new();
    let mut engine = fixture.reopen();
    engine.write("one".into(), vec![Mutation::put(b"keep".to_vec(), vec![1])], Fault::None).unwrap();
    let cursor = engine.open_traversal("hold".into(), View::Current, None, Fault::None).unwrap();
    let token = cursor.encode(engine.seed());
    let frozen_gen = cursor.generation;

    for n in 2..=6 {
        engine.write(
            format!("write-{n}"),
            vec![Mutation::put(b"keep".to_vec(), vec![n])],
            Fault::None,
        )
        .unwrap();
    }
    // The traversal generation must be retained even with an aggressive prune.
    let removed = engine.trim_history(1_000).unwrap();
    assert!(engine.bucket_info(&View::Generation(frozen_gen), None).is_ok());
    engine.vacuum().unwrap();
    // Frozen chain pages stay on disk: resumption reads the original value.
    let delivered = drain(&engine, &token, 2);
    assert_eq!(delivered, vec![(b"keep".to_vec(), vec![1u8], frozen_gen)]);

    engine.close_traversal("hold".into(), Fault::None).unwrap();
    let removed_after = engine.trim_history(1_000).unwrap();
    assert!(removed + removed_after > 0);
    let reclaimed = engine.vacuum().unwrap();
    assert!(reclaimed.deleted.pages > 0, "old pages should be reclaimable after close");
    assert_eq!(engine.physical().unwrap().reclaimable.pages, 0);
}

#[test]
fn single_bucket_traversal_is_limited_to_that_bucket() {
    let fixture = Fixture::new();
    let mut engine = fixture.reopen();
    seed_keys(&mut engine, 60);
    let generation = engine.status().unwrap().generation;
    let directory = engine.bucket_info(&View::Generation(generation), None).unwrap();
    assert!(directory.buckets.len() >= 2);
    let target = 1u32;
    let expected_count = directory.buckets[target as usize].1.records as usize;
    assert!(expected_count > 0);

    let cursor = engine.open_traversal("one-bucket".into(), View::Current, Some(target), Fault::None).unwrap();
    let token = cursor.encode(engine.seed());
    let batch = engine.read_traversal(&token, 10_000).unwrap();
    assert!(batch.done);
    assert_eq!(batch.rows.len(), expected_count);
    assert!(batch.rows.iter().all(|row| row.bucket == target));
    let unique: std::collections::BTreeSet<_> = batch.rows.iter().map(|row| row.record.key.clone()).collect();
    assert_eq!(unique.len(), expected_count);

    // Reusing the finished token keeps returning the empty terminal state.
    let again = engine.read_traversal(&batch.next.encode(engine.seed()), 10).unwrap();
    assert!(again.done && again.rows.is_empty());
    engine.close_traversal("one-bucket".into(), Fault::None).unwrap();
}

#[test]
fn traversal_rejects_bad_limits_unknown_names_and_corrupt_tokens() {
    let fixture = Fixture::new();
    let mut engine = fixture.reopen();
    seed_keys(&mut engine, 10);
    let cursor = engine.open_traversal("guarded".into(), View::Current, None, Fault::None).unwrap();
    let token = cursor.encode(engine.seed());

    assert_eq!(engine.read_traversal(&token, 0).unwrap_err().code(), "invalid");
    assert_eq!(
        engine.read_traversal(&token, MAX_TRAVERSE_BATCH + 1).unwrap_err().code(),
        "invalid"
    );
    // Flip a nibble inside the 8-byte generation field (after the 4-byte name
    // length and the 7-byte name "guarded"): framing stays valid, the checksum fails.
    let mut mangled = token.clone();
    let flip_at = TOKEN_HEX_START + (4 + "guarded".len()) * 2;
    let flipped = if mangled.as_bytes()[flip_at] == b'0' { b'1' } else { b'0' };
    unsafe { mangled.as_bytes_mut()[flip_at] = flipped };
    assert_eq!(engine.read_traversal(&mangled, 5).unwrap_err().code(), "corrupt");
    assert_eq!(engine.read_traversal("not-a-token", 5).unwrap_err().code(), "invalid");

    // Duplicate open is rejected; unknown bucket and unknown traversal are missing.
    assert_eq!(
        engine.open_traversal("guarded".into(), View::Current, None, Fault::None).unwrap_err().code(),
        "conflict"
    );
    assert_eq!(
        engine.open_traversal("bad-bucket".into(), View::Current, Some(999), Fault::None).unwrap_err().code(),
        "missing"
    );
    engine.close_traversal("guarded".into(), Fault::None).unwrap();
    assert_eq!(engine.close_traversal("guarded".into(), Fault::None).unwrap_err().code(), "missing");
    assert_eq!(engine.read_traversal(&token, 5).unwrap_err().code(), "missing");
}

const TOKEN_HEX_START: usize = "bjt1:".len();

#[test]
fn checkpoint_round_trip_keeps_traversal_registrations() {
    let fixture = Fixture::new();
    let mut engine = fixture.reopen();
    seed_keys(&mut engine, 20);
    let cursor = engine.open_traversal("durable".into(), View::Current, None, Fault::None).unwrap();
    let token = cursor.encode(engine.seed());
    engine.write("later".into(), vec![Mutation::put(b"extra".to_vec(), b"z".to_vec())], Fault::None)
        .unwrap();
    engine.checkpoint(Fault::None).unwrap();
    drop(engine);

    let engine = fixture.reopen();
    let batch = engine.read_traversal(&token, 3).unwrap();
    assert_eq!(batch.generation, cursor.generation);
    assert_eq!(batch.rows.len(), 3);
    let listed = engine.traversals();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].0, "durable");
}

#[test]
fn whole_directory_traversal_crosses_every_bucket_boundary() {
    let fixture = Fixture::new();
    let mut engine = fixture.reopen();
    let keys = seed_keys(&mut engine, 60);
    // Force the snapshot to span several buckets.
    for _ in 0..4 {
        engine.split("grow".into(), Fault::None).unwrap();
    }
    let generation = engine.status().unwrap().generation;
    let bucket_count = engine.bucket_info(&View::Generation(generation), None).unwrap().buckets.len();
    assert!(bucket_count > 2, "test needs multiple buckets");

    let cursor = engine.open_traversal("cross-buckets".into(), View::Current, None, Fault::None).unwrap();
    let token = cursor.encode(engine.seed());

    // limit = 1 stresses every page and bucket transition.
    let delivered = drain(&engine, &token, 1);
    assert_eq!(delivered.len(), keys.len());
    let unique: std::collections::BTreeSet<_> = delivered.iter().map(|(key, _, _)| key).collect();
    assert_eq!(unique.len(), keys.len(), "exactly-once across bucket boundaries");
    let mut seen: Vec<Vec<u8>> = delivered.iter().map(|(key, _, _)| key.clone()).collect();
    seen.sort();
    let mut expected = keys;
    expected.sort();
    assert_eq!(seen, expected);

    // Mutate and reshape after the snapshot but before finishing is already covered;
    // here confirm per-bucket delivery order matches the frozen routing.
    let mut last_bucket = 0u32;
    let mut ordered = true;
    for (key, _, _) in &delivered {
        let bucket = engine
            .lookup(key, &View::Generation(generation))
            .unwrap()
            .bucket;
        if bucket < last_bucket {
            ordered = false;
        }
        last_bucket = bucket;
    }
    assert!(ordered, "rows must advance through buckets in order");
    engine.close_traversal("cross-buckets".into(), Fault::None).unwrap();
}

#[test]
fn traversal_resumes_across_multiple_pages_of_one_chain() {
    let fixture = Fixture::new();
    let mut engine = fixture.reopen();
    // Values large enough that the 4096-byte target spans several pages per bucket.
    let big = vec![b'z'; 3000];
    let keys: Vec<Vec<u8>> = (0..12).map(|n| format!("big-{n:02}").into_bytes()).collect();
    engine.write(
        "big-seed".into(),
        keys.iter().map(|key| Mutation::put(key.clone(), big.clone())).collect(),
        Fault::None,
    )
    .unwrap();
    let generation = engine.status().unwrap().generation;
    let info = engine.bucket_info(&View::Generation(generation), None).unwrap();
    let total_pages: u32 = info.buckets.iter().map(|(_, root)| root.pages).sum();
    assert!(total_pages >= 3, "fixture must span multiple pages, got {total_pages}");

    let cursor = engine.open_traversal("paged".into(), View::Current, None, Fault::None).unwrap();
    let token = cursor.encode(engine.seed());
    // limit 1 forces resumption on every page boundary and in-page index.
    let delivered = drain(&engine, &token, 1);
    assert_eq!(delivered.len(), keys.len());
    let unique: std::collections::BTreeSet<_> = delivered.iter().map(|(key, _, _)| key).collect();
    assert_eq!(unique.len(), keys.len());

    // A mid-sized limit exercises page transitions inside a single batch too.
    let cursor = engine.open_traversal("paged-2".into(), View::Current, None, Fault::None).unwrap();
    let token = cursor.encode(engine.seed());
    let delivered = drain(&engine, &token, 3);
    assert_eq!(delivered.len(), keys.len());
    engine.close_traversal("paged".into(), Fault::None).unwrap();
    engine.close_traversal("paged-2".into(), Fault::None).unwrap();
}

#[test]
fn traversal_skips_empty_buckets_and_empty_scopes_finish_immediately() {
    let fixture = Fixture::new();
    let mut engine = fixture.reopen();
    let keys = seed_keys(&mut engine, 6);
    // Many splits relative to the key count guarantee some empty buckets.
    for _ in 0..5 {
        engine.split("grow".into(), Fault::None).unwrap();
    }
    let generation = engine.status().unwrap().generation;
    let info = engine.bucket_info(&View::Generation(generation), None).unwrap();
    let empty_buckets: Vec<u32> = info
        .buckets
        .iter()
        .filter(|(_, root)| root.records == 0)
        .map(|(id, _)| *id)
        .collect();
    assert!(!empty_buckets.is_empty(), "fixture must contain empty buckets");
    let nonempty: Vec<u32> = info
        .buckets
        .iter()
        .filter(|(_, root)| root.records > 0)
        .map(|(id, _)| *id)
        .collect();

    // Whole-directory traversal with the tightest limit crosses empty buckets.
    let cursor = engine.open_traversal("with-empty".into(), View::Current, None, Fault::None).unwrap();
    let token = cursor.encode(engine.seed());
    let delivered = drain(&engine, &token, 1);
    assert_eq!(delivered.len(), keys.len());
    let unique: std::collections::BTreeSet<_> = delivered.iter().map(|(key, _, _)| key).collect();
    assert_eq!(unique.len(), keys.len());

    // An explicitly empty single bucket is immediately done.
    let empty = empty_buckets[0];
    let cursor = engine.open_traversal("empty-scope".into(), View::Current, Some(empty), Fault::None).unwrap();
    assert!(cursor.finished);
    let token = cursor.encode(engine.seed());
    let batch = engine.read_traversal(&token, 8).unwrap();
    assert!(batch.done && batch.rows.is_empty());

    // A non-empty single bucket still returns exactly its rows.
    let full = nonempty[0];
    let expected = info.buckets[full as usize].1.records as usize;
    let cursor = engine.open_traversal("full-scope".into(), View::Current, Some(full), Fault::None).unwrap();
    let token = cursor.encode(engine.seed());
    let batch = engine.read_traversal(&token, 1).unwrap();
    assert_eq!(batch.rows.len(), expected.min(1));
    engine.close_traversal("with-empty".into(), Fault::None).unwrap();
    engine.close_traversal("empty-scope".into(), Fault::None).unwrap();
    engine.close_traversal("full-scope".into(), Fault::None).unwrap();
}

#[test]
fn delete_then_resume_does_not_skip_or_duplicate() {
    let fixture = Fixture::new();
    let mut engine = fixture.reopen();
    let keys = seed_keys(&mut engine, 25);
    let cursor = engine.open_traversal("steady".into(), View::Current, None, Fault::None).unwrap();
    let token = cursor.encode(engine.seed());
    let first = engine.read_traversal(&token, 10).unwrap();
    let seen_first: Vec<_> = first.rows.iter().map(|row| row.record.key.clone()).collect();

    // Delete half the keys while the traversal is paused.
    let half = &keys[..12];
    engine.write(
        "partial-delete".into(),
        half.iter().map(|key| Mutation::delete(key.clone()).expecting(Condition::Any)).collect(),
        Fault::None,
    )
    .unwrap();
    let resume = first.next.encode(engine.seed());
    let rest = drain(&engine, &resume, 6);
    let mut all: std::collections::BTreeSet<_> = seen_first.into_iter().collect();
    for (key, _, _) in rest {
        assert!(all.insert(key), "duplicate key after resumed delete");
    }
    assert_eq!(all.len(), keys.len());
    engine.close_traversal("steady".into(), Fault::None).unwrap();
}

#[test]
fn traversal_lease_persists_through_checkpoint_cycles() {
    let fixture = Fixture::new();
    let mut engine = fixture.reopen();
    let keys = seed_keys(&mut engine, 18);
    let cursor = engine.open_traversal("cycled".into(), View::Current, None, Fault::None).unwrap();
    let token = cursor.encode(engine.seed());
    engine.checkpoint(Fault::None).unwrap();
    drop(engine);

    // Lease and frozen generation survive a checkpoint-only reopen (empty WAL).
    let engine = fixture.reopen();
    assert_eq!(engine.recovery().records_applied, 0);
    assert!(engine.traversals().iter().any(|(name, t)| {
        name == "cycled" && t.generation == cursor.generation
    }));
    let delivered = drain(&engine, &token, 4);
    assert_eq!(delivered.len(), keys.len());
    drop(engine);

    // Close, checkpoint, reopen: the lease is gone and the token is rejected.
    let mut engine = fixture.reopen();
    engine.close_traversal("cycled".into(), Fault::None).unwrap();
    engine.checkpoint(Fault::None).unwrap();
    drop(engine);
    let engine = fixture.reopen();
    assert!(engine.traversals().is_empty());
    assert_eq!(engine.read_traversal(&token, 4).unwrap_err().code(), "missing");
}
