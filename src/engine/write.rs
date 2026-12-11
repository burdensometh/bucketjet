use super::Engine;
use crate::buckets::{Collection, IoCount, Record};
use crate::directory::{BucketRef, Shape};
use crate::journal::Fault;
use crate::journal::event::{Effect, Event, Transaction};
use crate::snapshot::Meter;
use crate::{Error, MAX_BATCH, MAX_VALUE, Result, validate_key, validate_label};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Condition {
    #[default]
    Any,
    Absent,
    Revision(u64),
}

impl Condition {
    fn check(self, actual: Option<u64>) -> bool {
        match self {
            Self::Any => true,
            Self::Absent => actual.is_none(),
            Self::Revision(expected) => actual == Some(expected),
        }
    }
}

#[derive(Clone, Debug)]
pub struct Mutation {
    pub key: Vec<u8>,
    pub value: Option<Vec<u8>>,
    pub condition: Condition,
}

impl Mutation {
    pub fn put(key: Vec<u8>, value: Vec<u8>) -> Self {
        Self { key, value: Some(value), condition: Condition::Any }
    }

    pub fn delete(key: Vec<u8>) -> Self {
        Self { key, value: None, condition: Condition::Any }
    }

    pub fn expecting(mut self, condition: Condition) -> Self {
        self.condition = condition;
        self
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommitReport {
    pub generation: u64,
    pub layout: u64,
    pub pages: IoCount,
    pub read: IoCount,
    pub affected: Vec<u32>,
    pub changed: usize,
    pub examined: u64,
    pub moved: u64,
    pub shape: Shape,
}

struct Writes {
    generation: u64,
    prior_layout: u64,
    shape: Shape,
    label: String,
    read: IoCount,
    /// Physical pages and bytes actually allocated during this transaction.
    written: IoCount,
    meter: Meter,
    effects: Vec<Effect>,
    updates: Vec<(u32, BucketRef)>,
    moved: u64,
}

impl Writes {
    fn record_pages(&mut self, bucket: u32, root: BucketRef, written: IoCount) {
        self.written.add(written);
        self.updates.push((bucket, root));
    }
}

impl Engine {
    fn finish(&mut self, writes: Writes, fault: Fault) -> Result<CommitReport> {
        let mut meter = writes.meter;
        meter.allocated_pages = writes.written.pages;
        meter.allocated_bytes = writes.written.bytes;
        let transaction = Transaction {
            generation: writes.generation,
            prior_layout: writes.prior_layout,
            shape: writes.shape,
            label: writes.label,
            updates: writes.updates,
            effects: writes.effects,
            meter,
        };
        let directory = self.catalog.preview(&transaction)?;
        let report = CommitReport {
            generation: transaction.generation,
            layout: directory.layout,
            pages: IoCount { pages: meter.allocated_pages, bytes: meter.allocated_bytes },
            read: writes.read,
            affected: transaction.updates.iter().map(|(id, _)| *id).collect(),
            changed: transaction.effects.len(),
            examined: writes.meter.reshaped_records,
            moved: writes.moved,
            shape: transaction.shape,
        };
        self.commit(Event::Commit(transaction), fault)?;
        Ok(report)
    }

    fn start(&self, label: String, shape: Shape) -> Result<Writes> {
        validate_label(&label)?;
        self.journal.writable()?;
        Ok(Writes {
            generation: self.catalog.next_generation()?,
            prior_layout: self.catalog.current().layout,
            shape,
            label,
            read: IoCount::default(),
            written: IoCount::default(),
            meter: Meter::default(),
            effects: Vec::new(),
            updates: Vec::new(),
            moved: 0,
        })
    }

    pub fn write(
        &mut self,
        label: String,
        mutations: Vec<Mutation>,
        fault: Fault,
    ) -> Result<CommitReport> {
        if mutations.is_empty() || mutations.len() > MAX_BATCH {
            return Err(Error::Invalid(format!("transaction requires 1 to {MAX_BATCH} changes")));
        }
        let mut writes = self.start(label, Shape::Stable)?;
        let directory = self.catalog.current().clone();
        let mut by_bucket: BTreeMap<u32, Vec<Mutation>> = BTreeMap::new();
        for change in mutations {
            validate_key(&change.key)?;
            if change.value.as_ref().is_some_and(|value| value.len() > MAX_VALUE) {
                return Err(Error::Invalid(format!("value exceeds {MAX_VALUE} bytes")));
            }
            by_bucket.entry(directory.route(&change.key)).or_default().push(change);
        }
        // The physical layout of each affected bucket is collected before any
        // conditions are tested, so an aborted transaction allocates nothing.
        let mut pending: Vec<(u32, BucketRef, Collection)> = Vec::new();
        for (bucket, changes) in by_bucket {
            let previous = directory.root(bucket)?;
            let mut collection = self.pages.collect_groups(previous)?;
            writes.read.add(collection.read);
            let mut keys = BTreeSet::new();
            for change in changes {
                if !keys.insert(change.key.clone()) {
                    return Err(Error::Invalid("transaction repeats a key".into()));
                }
                let observed = collection.rows.get(&change.key).map(|record| record.revision);
                if !change.condition.check(observed) {
                    return Err(Error::Conflict(format!(
                        "comparison failed in bucket {bucket}, observed revision {}",
                        observed.unwrap_or(0)
                    )));
                }
                if let Some(value) = &change.value {
                    let record = Record::new(change.key.clone(), value.clone(), writes.generation)?;
                    collection.rows.insert(change.key.clone(), record);
                } else {
                    collection.rows.remove(&change.key);
                }
                writes.effects.push(Effect { key: change.key, value: change.value, previous: observed });
            }
            pending.push((bucket, previous, collection));
        }
        for (bucket, previous, mut collection) in pending {
            let target = std::mem::take(&mut collection.rows);
            let (root, written) =
                self.pages.rewrite_bucket(previous, &collection, target, writes.generation)?;
            writes.record_pages(bucket, root, written);
        }
        writes.effects.sort_by(|a, b| a.key.cmp(&b.key));
        writes.meter.successful_writes = writes.effects.len() as u64;
        self.finish(writes, fault)
    }

    pub fn split(&mut self, label: String, fault: Fault) -> Result<CommitReport> {
        let shape = self.catalog.current().next_split()?;
        self.reshape(label, shape, fault)
    }

    pub fn merge(&mut self, label: String, fault: Fault) -> Result<CommitReport> {
        let shape = self.catalog.current().next_merge()?;
        self.reshape(label, shape, fault)
    }

    fn reshape(&mut self, label: String, shape: Shape, fault: Fault) -> Result<CommitReport> {
        let mut writes = self.start(label, shape)?;
        let current = self.catalog.current().clone();
        let mut next = (*current).clone();
        next.reshape(shape)?;
        match shape {
            Shape::Split { source, new_bucket } => {
                let (before, read) = self.pages.collect(current.root(source)?)?;
                writes.read.add(read);
                writes.meter.reshaped_records = before.len() as u64;
                let mut stay = BTreeMap::new();
                let mut move_to = BTreeMap::new();
                for (key, record) in before {
                    match next.route(&key) {
                        bucket if bucket == source => { stay.insert(key, record); }
                        bucket if bucket == new_bucket => { move_to.insert(key, record); }
                        bucket => return Err(Error::Corrupt(format!("split routed to unrelated bucket {bucket}"))),
                    }
                }
                writes.moved = move_to.len() as u64;
                for (bucket, records) in [(source, stay), (new_bucket, move_to)] {
                    let root = self.pages.write_chain(records, writes.generation)?;
                    let written = IoCount { pages: u64::from(root.pages), bytes: root.bytes };
                    writes.record_pages(bucket, root, written);
                }
            }
            Shape::Merge { survivor, retired } => {
                let (mut records, left) = self.pages.collect(current.root(survivor)?)?;
                let (siblings, right) = self.pages.collect(current.root(retired)?)?;
                writes.read.add(left);
                writes.read.add(right);
                writes.moved = siblings.len() as u64;
                writes.meter.reshaped_records = (records.len() + siblings.len()) as u64;
                for (key, record) in siblings {
                    if next.route(&key) != survivor || records.insert(key, record).is_some() {
                        return Err(Error::Corrupt("merge would produce an invalid collision chain".into()));
                    }
                }
                let root = self.pages.write_chain(records, writes.generation)?;
                let written = IoCount { pages: u64::from(root.pages), bytes: root.bytes };
                writes.record_pages(survivor, root, written);
            }
            Shape::Stable => return Err(Error::Invalid("reshape requires a partner".into())),
        }
        writes.meter.reshape_reads = writes.read.pages;
        self.finish(writes, fault)
    }

    pub fn balance(&mut self) -> Result<Option<CommitReport>> {
        let current = self.catalog.current();
        let total = current.roots.iter().map(|root| root.records).sum::<u64>();
        let capacity = u64::from(current.count()).saturating_mul(self.catalog.target_records);
        if total > capacity && current.count() < crate::directory::MAX_BUCKETS {
            return self.split("balance".into(), Fault::None).map(Some);
        }
        Ok(None)
    }
}
