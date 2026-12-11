//! Model-based randomized stress: an in-memory BTreeMap is the source of truth
//! while the engine absorbs mixed puts, deletes, splits, merges, reopens and
//! history trims. Every physical invariant is checked after each generation.

use bucketjet::engine::{Engine, Mutation};
use bucketjet::journal::Fault;
use bucketjet::snapshot::View;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

static RUN: AtomicU64 = AtomicU64::new(0);

// A tiny deterministic PRNG (xorshift) so a failing seed is reproducible.
struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }
    fn below(&mut self, bound: usize) -> usize {
        (self.next() as usize) % bound
    }
}

fn value(marker: u8, size: usize) -> Vec<u8> {
    let mut v = vec![marker; size];
    v[0] = b'V';
    v
}

fn run_case(seed: u64) {
    let run = RUN.fetch_add(1, Ordering::Relaxed);
    let dir: PathBuf = std::env::temp_dir().join(format!(
        "bucketjet-stress-{}-{}-{}",
        std::process::id(),
        run,
        seed
    ));
    Engine::create(&dir, 7, 8_000).unwrap();
    let mut rng = Rng(seed.wrapping_mul(0x9e3779b97f4a7c15) | 1);
    // Logical model of the whole store.
    let mut model: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
    let key_space = 400usize;

    let reopen = |dir: &Path| Engine::open(dir).unwrap();
    let mut engine = reopen(&dir);

    for step in 0..400 {
        let roll = rng.below(100);
        if roll < 55 {
            // Single-key put, occasionally a very small value.
            let idx = rng.below(key_space);
            let key = format!("key-{idx:04}").into_bytes();
            let small = rng.below(4) == 0;
            let val = if small {
                vec![b'a' + (rng.below(26) as u8)]
            } else {
                value(b'v', 200 + rng.below(900))
            };
            // Original physical size of the bucket before this overwrite.
            let route = engine.lookup(&key, &View::Current).unwrap().bucket;
            let before_root = engine.bucket_info(&View::Current, Some(route)).unwrap().buckets[0].1;
            let report = engine
                .write(
                    format!("put-{step}"),
                    vec![Mutation::put(key.clone(), val.clone())],
                    Fault::None,
                )
                .unwrap();
            // Quarter bound applies once the bucket has at least 12 pages.
            if before_root.pages >= 12 {
                assert!(
                    report.pages.bytes <= before_root.bytes / 4,
                    "seed {seed} step {step}: wrote {} bytes for one key, quarter of {} original bytes is {}",
                    report.pages.bytes,
                    before_root.bytes,
                    before_root.bytes / 4
                );
            }
            model.insert(key, val);
        } else if roll < 75 {
            let idx = rng.below(key_space);
            let key = format!("key-{idx:04}").into_bytes();
            engine
                .write(format!("del-{step}"), vec![Mutation::delete(key.clone())], Fault::None)
                .unwrap();
            model.remove(&key);
        } else if roll < 85 {
            engine.split(format!("split-{step}"), Fault::None).unwrap();
        } else if roll < 92 {
            if engine.status().unwrap().count > 2 {
                engine.merge(format!("merge-{step}"), Fault::None).unwrap();
            }
        } else if roll < 96 {
            engine.checkpoint(Fault::None).unwrap();
            drop(engine);
            engine = reopen(&dir);
        } else {
            let generation_now = engine.status().unwrap().generation;
            if generation_now > 2 {
                engine.trim_history(generation_now - 1).unwrap();
            }
        }

        // Every generation: full logical agreement with the model.
        let scan = engine.scan(&View::Current, None).unwrap();
        let actual: BTreeMap<Vec<u8>, Vec<u8>> = scan
            .records
            .iter()
            .map(|row| (row.record.key.clone(), row.record.value.clone()))
            .collect();
        assert_eq!(actual.len(), model.len(), "seed {seed} step {step} row count");
        for (k, v) in &model {
            assert_eq!(actual.get(k), Some(v), "seed {seed} step {step} key {k:?} mismatch");
        }
        // Physical verification of every chain and root count.
        engine.audit(&View::Current).unwrap();
        // Point lookups agree for a random sample.
        for _ in 0..5 {
            let idx = rng.below(key_space);
            let key = format!("key-{idx:04}").into_bytes();
            let got = engine.lookup(&key, &View::Current).unwrap().record.map(|r| r.value);
            assert_eq!(got, model.get(&key).cloned(), "seed {seed} step {step} lookup {key:?}");
        }
    }

    // Final: physical inventory has no garbage once everything unreachable is vacuumed.
    engine.checkpoint(Fault::None).unwrap();
    let generation_now = engine.status().unwrap().generation;
    engine.trim_history(generation_now).unwrap();
    let before = engine.physical().unwrap();
    let removed = engine.vacuum().unwrap().deleted;
    assert_eq!(removed.pages, before.reclaimable.pages, "seed {seed} vacuum accounting");
    assert_eq!(engine.physical().unwrap().reclaimable.pages, 0, "seed {seed} leftover garbage");
    engine.audit(&View::Current).unwrap();
    drop(engine);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn randomized_mutations_match_the_model() {
    for seed in 1..=12u64 {
        run_case(seed);
    }
}
