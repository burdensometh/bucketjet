use crate::buckets::{BucketStore, IoCount};
use crate::directory::{BucketRef, Directory};
use crate::{Error, Result};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Audit {
    pub generation: u64,
    pub layout: u64,
    pub buckets: u32,
    pub records: u64,
    pub digest: u64,
    pub read: IoCount,
    pub max_bucket_pages: u64,
    /// Generation whose verification supplied the reused chain conclusions.
    pub baseline: Option<u64>,
    /// Bucket chains whose prior verification conclusion was reused.
    pub reused_buckets: u32,
    /// Bucket chains physically traversed during this verification.
    pub verified_buckets: u32,
    /// Pages read physically during this verification.
    pub physical_pages: u64,
    /// True when every chain was traversed physically instead of reused.
    pub full: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Reachability {
    pub pages: BTreeSet<u64>,
    pub views: u64,
    pub roots: u64,
    pub read: IoCount,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BucketAudit {
    pub bucket: u32,
    pub root: BucketRef,
    pub physical: Vec<u64>,
    pub records: u64,
    pub digest: u64,
    pub read: IoCount,
    /// True when the chain was traversed physically; false for a reused conclusion.
    pub full: bool,
}

/// Verifying one bucket chain yields a conclusion keyed by the root's physical
/// identity. Bucket pages are immutable and page identities are never reused,
/// so a conclusion stays valid for every retained directory that names the
/// same root, even after later generations split, merge, or prune history.
#[derive(Clone, Debug, PartialEq, Eq)]
struct ChainProof {
    digest: u64,
    records: u64,
    physical: Vec<u64>,
    /// Highest page publication generation seen during traversal. A chain may
    /// only be reused by a view whose generation is at least this value; for an
    /// older retained view it is re-traversed so the born bound is re-checked.
    max_born: u64,
}

/// Conclusion of a complete directory verification. It lets later generations
/// reuse still-valid chain conclusions incrementally.
#[derive(Clone, Debug, PartialEq, Eq)]
struct DirectoryProof {
    digest: u64,
    records: u64,
    max_bucket_pages: u64,
    /// Root identity per bucket at the verified generation.
    roots: Vec<BucketRef>,
}

pub struct Verifier {
    chains: BTreeMap<BucketKey, ChainProof>,
    directories: BTreeMap<u64, DirectoryProof>,
}

/// A root is only ever reachable from one fixed bucket index inside a single
/// directory lineage, so the bucket index disambiguates roots while the
/// BucketRef carries the physical identity that makes a conclusion reusable.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct BucketKey {
    bucket: u32,
    head: u64,
    pages: u32,
    records: u64,
    bytes: u64,
}

impl BucketKey {
    fn of(bucket: u32, root: BucketRef) -> Self {
        Self { bucket, head: root.head, pages: root.pages, records: root.records, bytes: root.bytes }
    }
}

impl Default for Verifier {
    fn default() -> Self {
        Self::new()
    }
}

impl Verifier {
    pub fn new() -> Self {
        Self { chains: BTreeMap::new(), directories: BTreeMap::new() }
    }

    fn key(&self, bucket: u32, root: BucketRef) -> BucketKey {
        BucketKey::of(bucket, root)
    }

    /// Physically traverse one bucket chain, checking page identity, ordering,
    /// advertised counts, publication generation, and that every record key
    /// routes to the bucket in this directory.
    fn traverse(
        &mut self,
        store: &BucketStore,
        directory: &Directory,
        generation: u64,
        bucket: u32,
        root: BucketRef,
    ) -> Result<(ChainProof, IoCount)> {
        let mut walk = store.walk(root);
        let mut physical = Vec::new();
        let mut digest = 0;
        let mut records = 0;
        let mut max_born = 0;
        while let Some(page) = walk.read_next()? {
            if page.born > generation {
                return Err(Error::Corrupt(format!(
                    "generation {generation} refers to newer page {}", page.id
                )));
            }
            max_born = max_born.max(page.born);
            physical.push(page.id);
            for record in page.records {
                // A split can leave the two partner chains with equal record
                // counts; the hash route, not the count, decides ownership.
                let actual = directory.route(&record.key);
                if actual != bucket {
                    return Err(Error::Corrupt(format!(
                        "page {} has a key for bucket {actual}, expected {bucket}", page.id
                    )));
                }
                digest ^= record.digest(directory.seed);
                records += 1;
            }
        }
        let proof = ChainProof {
            digest,
            records,
            physical,
            max_born,
        };
        self.chains.insert(self.key(bucket, root), proof.clone());
        Ok((proof, walk.reads()))
    }

    fn proof_for(
        &mut self,
        store: &BucketStore,
        directory: &Directory,
        generation: u64,
        bucket: u32,
        root: BucketRef,
        full: bool,
    ) -> Result<(ChainProof, IoCount, bool)> {
        if !full {
            if let Some(proof) = self.chains.get(&self.key(bucket, root)).cloned() {
                // The chain was proven against a possibly newer view. It can
                // only be reused by an older generation when every page was
                // already published at that generation; otherwise re-traverse
                // so the born bound is enforced physically.
                if proof.max_born <= generation {
                    return Ok((proof, IoCount::default(), false));
                }
            }
        }
        let (proof, read) = self.traverse(store, directory, generation, bucket, root)?;
        Ok((proof, read, true))
    }

    /// Verify a single bucket. Reuses a cached conclusion unless `full` forces
    /// a physical traversal.
    pub fn bucket(
        &mut self,
        store: &BucketStore,
        directory: &Directory,
        generation: u64,
        bucket: u32,
        full: bool,
    ) -> Result<BucketAudit> {
        let root = directory.root(bucket)?;
        let (proof, read, traversed) =
            self.proof_for(store, directory, generation, bucket, root, full)?;
        Ok(BucketAudit {
            bucket,
            root,
            physical: proof.physical,
            records: proof.records,
            digest: proof.digest,
            read,
            full: traversed,
        })
    }

    /// Drop directory conclusions whose generation is no longer retained in
    /// the catalog (history trim), keeping every pinned generation's baseline.
    pub fn sync_retained(&mut self, retained: &BTreeSet<u64>) {
        self.directories.retain(|generation, _| retained.contains(generation));
    }

    /// Drop every cached conclusion. Subsequent verification degrades to a
    /// complete physical traversal, which still yields the same verdict.
    pub fn clear(&mut self) {
        self.chains.clear();
        self.directories.clear();
    }

    /// Choose the newest verified generation that can supply chain
    /// conclusions for `generation`. The generation itself is eligible when
    /// it was verified before, so repeating a verification reuses every
    /// conclusion; otherwise the newest retained verified ancestor is used.
    /// Returns None when no retained baseline exists, in which case the
    /// verification degrades to a full physical traversal.
    fn baseline<'a>(
        &self,
        history: impl Iterator<Item = (u64, &'a Directory)>,
        generation: u64,
    ) -> Option<u64> {
        history
            .map(|(version, _)| version)
            .filter(|version| *version <= generation && self.directories.contains_key(version))
            .max()
    }

    /// Verify a whole directory. When a verified retained ancestor exists,
    /// only chains whose root identity changed (or that belong to buckets
    /// absent from the baseline) are read physically; every unchanged chain
    /// reuses its prior conclusion. A split therefore always traverses both
    /// partner chains because both get freshly allocated roots.
    pub fn directory<'a>(
        &mut self,
        store: &BucketStore,
        directory: &Directory,
        generation: u64,
        full: bool,
        history: impl Iterator<Item = (u64, &'a Directory)>,
    ) -> Result<Audit> {
        directory.validate()?;
        let baseline = if full { None } else { self.baseline(history, generation) };
        let prior = baseline.and_then(|version| self.directories.get(&version).cloned());

        let mut audit = Audit {
            generation,
            layout: directory.layout,
            buckets: directory.count(),
            full: true,
            baseline,
            ..Audit::default()
        };
        let mut roots = Vec::with_capacity(directory.count() as usize);
        let mut owners = BTreeMap::new();
        for id in 0..directory.count() {
            let root = directory.root(id)?;
            roots.push(root);
            audit.max_bucket_pages = audit.max_bucket_pages.max(u64::from(root.pages));
            if root.head == 0 {
                // Empty bucket: nothing physical to read and nothing to own.
                self.chains.entry(self.key(id, root)).or_insert_with(|| ChainProof {
                    digest: 0,
                    records: 0,
                    physical: Vec::new(),
                    max_born: 0,
                });
                continue;
            }
            let unchanged = prior
                .as_ref()
                .and_then(|proof| proof.roots.get(id as usize))
                .is_some_and(|saved| *saved == root);
            let (proof, read, traversed) =
                self.proof_for(store, directory, generation, id, root, full || !unchanged)?;
            audit.digest ^= proof.digest;
            audit.records += proof.records;
            audit.read.add(read);
            audit.physical_pages += read.pages;
            if traversed {
                audit.verified_buckets += 1;
            } else {
                audit.reused_buckets += 1;
                audit.full = false;
            }
            // Ownership covers reused chains too, using their cached page
            // identities, so a page shared between two buckets is still
            // detected without any additional physical reads.
            for page in proof.physical {
                if let Some(prior_owner) = owners.insert(page, id) {
                    return Err(Error::Corrupt(format!(
                        "page {page} shared by buckets {prior_owner} and {id}"
                    )));
                }
            }
        }
        self.directories.insert(
            generation,
            DirectoryProof {
                digest: audit.digest,
                records: audit.records,
                max_bucket_pages: audit.max_bucket_pages,
                roots,
            },
        );
        Ok(audit)
    }
}

pub fn reachable<'a>(
    store: &BucketStore,
    views: impl IntoIterator<Item = &'a Directory>,
) -> Result<Reachability> {
    let mut reachability = Reachability::default();
    let mut heads = BTreeMap::new();
    for directory in views {
        reachability.views += 1;
        for root in &directory.roots {
            if root.head != 0 {
                match heads.insert(root.head, *root) {
                    Some(prior) if prior != *root => return Err(Error::Corrupt(format!(
                        "head {} has inconsistent reachability metadata", root.head
                    ))),
                    _ => {}
                }
            }
        }
    }
    for root in heads.into_values() {
        let mut chain = store.walk(root);
        while let Some(page) = chain.read_next()? {
            reachability.pages.insert(page.id);
        }
        reachability.read.add(chain.reads());
        reachability.roots += 1;
    }
    Ok(reachability)
}
