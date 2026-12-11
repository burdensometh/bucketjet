use super::Engine;
use crate::buckets::{IoCount, Record};
use crate::directory::{BucketRef, Shape};
use crate::journal::event::Transaction;
use crate::snapshot::{Meter, View};
use crate::verify::{self, Audit, BucketAudit};
use crate::{Error, Result, validate_key};
use std::collections::BTreeMap;
use std::sync::Arc;

#[derive(Clone, Debug)]
pub struct LookUp {
    pub generation: u64,
    pub layout: u64,
    pub hash: u64,
    pub bucket: u32,
    pub root: BucketRef,
    pub record: Option<Record>,
    pub read: IoCount,
}

#[derive(Clone, Debug)]
pub struct RecordAt {
    pub bucket: u32,
    pub page: u64,
    pub record: Record,
}

#[derive(Clone, Debug)]
pub struct ScanResult {
    pub generation: u64,
    pub layout: u64,
    pub records: Vec<RecordAt>,
    pub read: IoCount,
}

#[derive(Clone, Debug)]
pub struct BucketInfo {
    pub generation: u64,
    pub layout: u64,
    pub buckets: Vec<(u32, BucketRef)>,
}

#[derive(Clone, Debug)]
pub struct Status {
    pub serial: u64,
    pub generation: u64,
    pub layout: u64,
    pub base: u32,
    pub cursor: u32,
    pub count: u32,
    pub seed: u64,
    pub target_records: u64,
    pub retained: usize,
    pub pins: usize,
    pub records: u64,
    pub wal_bytes: u64,
    pub meter: Meter,
    pub next_split: Option<Shape>,
    pub next_merge: Option<Shape>,
}

#[derive(Clone, Debug)]
pub struct PhysicalReport {
    pub disk: IoCount,
    pub reachable: IoCount,
    pub reclaimable: IoCount,
    pub highest: u64,
    pub views: u64,
    pub roots: u64,
    pub traversed: IoCount,
}

#[derive(Clone, Debug)]
pub struct CollectionReport {
    pub before: PhysicalReport,
    pub deleted: IoCount,
}

#[derive(Clone, Debug)]
pub struct InspectChange {
    pub older: u64,
    pub newer: u64,
    pub changed: Vec<u32>,
    pub added: Vec<u32>,
    pub removed: Vec<u32>,
}

impl Engine {
    pub fn status(&self) -> Result<Status> {
        let directory = self.catalog.current();
        Ok(Status {
            serial: self.catalog.serial,
            generation: self.catalog.generation,
            layout: directory.layout,
            base: directory.base,
            cursor: directory.cursor,
            count: directory.count(),
            seed: directory.seed,
            target_records: self.catalog.target_records,
            retained: self.catalog.history().count(),
            pins: self.catalog.pins().count(),
            records: directory.roots.iter().map(|root| root.records).sum(),
            wal_bytes: self.journal.bytes()?,
            meter: self.catalog.statistics,
            next_split: directory.next_split().ok(),
            next_merge: directory.next_merge().ok(),
        })
    }

    pub fn lookup(&self, key: &[u8], view: &View) -> Result<LookUp> {
        validate_key(key)?;
        let (generation, directory) = self.catalog.resolve(view)?;
        let hash = directory.hash(key);
        let bucket = directory.route_hash(hash);
        let root = directory.root(bucket)?;
        let (record, read) = self.pages.find(root, key)?;
        Ok(LookUp {
            generation,
            layout: directory.layout,
            hash,
            bucket,
            root,
            record,
            read,
        })
    }

    pub fn scan(&self, view: &View, bucket: Option<u32>) -> Result<ScanResult> {
        let (generation, directory) = self.catalog.resolve(view)?;
        let mut scan = ScanResult {
            generation,
            layout: directory.layout,
            records: Vec::new(),
            read: IoCount::default(),
        };
        let range = match bucket {
            Some(bucket) => {
                directory.root(bucket)?;
                bucket..bucket + 1
            }
            None => 0..directory.count(),
        };
        for bucket in range {
            let mut pages = self.pages.walk(directory.root(bucket)?);
            while let Some(page) = pages.read_next()? {
                for record in page.records {
                    scan.records.push(RecordAt { bucket, page: page.id, record });
                }
            }
            scan.read.add(pages.reads());
        }
        Ok(scan)
    }

    pub fn bucket_info(&self, view: &View, bucket: Option<u32>) -> Result<BucketInfo> {
        let (generation, directory) = self.catalog.resolve(view)?;
        let buckets = match bucket {
            Some(bucket) => vec![(bucket, directory.root(bucket)?)],
            None => directory.root_ids().collect(),
        };
        Ok(BucketInfo { generation, layout: directory.layout, buckets })
    }

    pub fn compare_views(&self, older: &View, newer: &View) -> Result<InspectChange> {
        let (left, older) = self.catalog.resolve(older)?;
        let (right, newer) = self.catalog.resolve(newer)?;
        let paired = older.count().min(newer.count());
        let mut changed = Vec::new();
        for id in 0..paired {
            if older.root(id)? != newer.root(id)? {
                changed.push(id);
            }
        }
        Ok(InspectChange {
            older: left,
            newer: right,
            changed,
            added: (paired..newer.count()).collect(),
            removed: (paired..older.count()).collect(),
        })
    }

    pub fn audit(&self, view: &View) -> Result<Audit> {
        let (generation, directory) = self.catalog.resolve(view)?;
        let history = self.catalog.history().map(|(version, view)| (version, &**view));
        self.verifier
            .borrow_mut()
            .directory(&self.pages, &directory, generation, false, history)
    }

    /// Force a complete physical traversal, ignoring every cached conclusion.
    /// The result must equal an incremental verification of the same view
    /// apart from physical read accounting.
    pub fn audit_full(&self, view: &View) -> Result<Audit> {
        let (generation, directory) = self.catalog.resolve(view)?;
        self.verifier.borrow_mut().directory(
            &self.pages,
            &directory,
            generation,
            true,
            std::iter::empty(),
        )
    }

    pub fn audit_bucket(&self, view: &View, bucket: u32) -> Result<BucketAudit> {
        let (generation, directory) = self.catalog.resolve(view)?;
        self.verifier
            .borrow_mut()
            .bucket(&self.pages, &directory, generation, bucket, false)
    }

    /// Full physical verification of one bucket chain.
    pub fn audit_bucket_full(&self, view: &View, bucket: u32) -> Result<BucketAudit> {
        let (generation, directory) = self.catalog.resolve(view)?;
        self.verifier
            .borrow_mut()
            .bucket(&self.pages, &directory, generation, bucket, true)
    }

    fn reachability(&self) -> Result<verify::Reachability> {
        verify::reachable(&self.pages, self.catalog.history().map(|(_, directory)| &**directory))
    }

    fn inventory(&self) -> Result<(PhysicalReport, Vec<u64>)> {
        let reachable = self.reachability()?;
        let mut report = PhysicalReport {
            disk: IoCount::default(),
            reachable: IoCount::default(),
            reclaimable: IoCount::default(),
            highest: self.catalog.page_highwater,
            views: reachable.views,
            roots: reachable.roots,
            traversed: reachable.read,
        };
        let mut unreachable = Vec::new();
        for page in self.pages.inventory()? {
            report.highest = report.highest.max(page.id);
            let count = IoCount { pages: 1, bytes: page.bytes };
            report.disk.add(count);
            if reachable.pages.contains(&page.id) {
                report.reachable.add(count);
            } else {
                report.reclaimable.add(count);
                unreachable.push(page.id);
            }
        }
        if report.reachable.pages != reachable.pages.len() as u64 {
            return Err(Error::Corrupt("page inventory changed during traversal".into()));
        }
        Ok((report, unreachable))
    }

    pub fn physical(&self) -> Result<PhysicalReport> {
        self.inventory().map(|(report, _)| report)
    }

    pub fn vacuum(&mut self) -> Result<CollectionReport> {
        self.journal.writable()?;
        let (before, garbage) = self.inventory()?;
        let deleted = self.pages.delete_pages(garbage)?;
        Ok(CollectionReport { before, deleted })
    }

    pub fn receipt(&self, generation: u64) -> Result<Arc<Transaction>> {
        self.catalog.get_transaction(generation)
    }

    pub fn labels(&self, label: &str) -> Result<Vec<u64>> {
        crate::validate_label(label)?;
        Ok(self.catalog.history().filter_map(|(generation, _)| {
            let transaction = self.catalog.get_transaction(generation).ok()?;
            (transaction.label == label).then_some(generation)
        }).collect())
    }

    pub fn history(&self) -> Vec<(u64, u64, u32)> {
        self.catalog.history().map(|(generation, directory)| (generation, directory.layout, directory.count())).collect()
    }

    pub fn pins(&self) -> BTreeMap<String, u64> {
        self.catalog.pins().map(|(label, generation)| (label.to_owned(), generation)).collect()
    }
}
