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
}

pub fn bucket(
    store: &BucketStore,
    directory: &Directory,
    generation: u64,
    bucket: u32,
) -> Result<BucketAudit> {
    let root = directory.root(bucket)?;
    let mut walk = store.walk(&root);
    let mut physical = Vec::new();
    let mut digest = 0;
    let mut records = 0;
    while let Some(page) = walk.read_next()? {
        if page.born > generation {
            return Err(Error::Corrupt(format!(
                "generation {generation} refers to newer page {}", page.id
            )));
        }
        physical.push(page.id);
        for record in page.records {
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
    Ok(BucketAudit { bucket, root: root.clone(), physical, records, digest, read: walk.reads() })
}

pub fn directory(store: &BucketStore, directory: &Directory, generation: u64) -> Result<Audit> {
    directory.validate()?;
    let mut audit = Audit {
        generation,
        layout: directory.layout,
        buckets: directory.count(),
        ..Audit::default()
    };
    let mut owners = BTreeMap::new();
    for id in 0..directory.count() {
        let verified = bucket(store, directory, generation, id)?;
        audit.digest ^= verified.digest;
        audit.records += verified.records;
        audit.read.add(verified.read);
        audit.max_bucket_pages = audit.max_bucket_pages.max(verified.read.pages);
        for page in verified.physical {
            if let Some(prior) = owners.insert(page, id) {
                return Err(Error::Corrupt(format!("page {page} shared by buckets {prior} and {id}")));
            }
        }
    }
    Ok(audit)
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
                match heads.insert(root.head, root.clone()) {
                    Some(prior) if prior != *root => return Err(Error::Corrupt(format!(
                        "head {} has inconsistent reachability metadata", root.head
                    ))),
                    _ => {}
                }
            }
        }
    }
    for root in heads.into_values() {
        let mut chain = store.walk(&root);
        while let Some(page) = chain.read_next()? {
            reachability.pages.insert(page.id);
        }
        reachability.read.add(chain.reads());
        reachability.roots += 1;
    }
    Ok(reachability)
}
