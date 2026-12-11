use crate::directory::Directory;
use crate::journal::codec::{Decoder, Encoder};
use crate::journal::event::{Event, Transaction};
use crate::{Error, MAX_LABEL, Result, validate_label};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

const MAX_VIEWS: usize = 2_000_000;
const MAX_PINS: usize = 100_000;
const MAX_TRAVERSALS: usize = 100_000;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum View {
    Current,
    Generation(u64),
    Pin(String),
}

/// A retained snapshot for a resumable key traversal.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Traversal {
    pub generation: u64,
    /// `None` means every bucket of the directory; otherwise a single bucket.
    pub bucket: Option<u32>,
}

pub struct Catalog {
    pub serial: u64,
    pub generation: u64,
    pub page_highwater: u64,
    pub target_records: u64,
    pub statistics: Meter,
    views: BTreeMap<u64, Arc<Directory>>,
    pins: BTreeMap<String, u64>,
    traversals: BTreeMap<String, Traversal>,
    commits: BTreeMap<u64, Arc<Transaction>>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Meter {
    pub successful_writes: u64,
    pub allocated_bytes: u64,
    pub allocated_pages: u64,
    pub reshaped_records: u64,
    pub reshape_reads: u64,
}

impl Meter {
    pub fn add(&mut self, other: Self) {
        self.successful_writes = self.successful_writes.saturating_add(other.successful_writes);
        self.allocated_bytes = self.allocated_bytes.saturating_add(other.allocated_bytes);
        self.allocated_pages = self.allocated_pages.saturating_add(other.allocated_pages);
        self.reshaped_records = self.reshaped_records.saturating_add(other.reshaped_records);
        self.reshape_reads = self.reshape_reads.saturating_add(other.reshape_reads);
    }

    pub(crate) fn encode(&self, encoder: &mut Encoder) {
        for value in [self.successful_writes, self.allocated_bytes, self.allocated_pages,
            self.reshaped_records, self.reshape_reads] {
            encoder.u64(value);
        }
    }

    pub(crate) fn decode(decoder: &mut Decoder<'_>) -> Result<Self> {
        Ok(Self {
            successful_writes: decoder.u64()?,
            allocated_bytes: decoder.u64()?,
            allocated_pages: decoder.u64()?,
            reshaped_records: decoder.u64()?,
            reshape_reads: decoder.u64()?,
        })
    }
}

impl Catalog {
    pub fn initial(seed: u64, target_records: u64) -> Result<Self> {
        if target_records == 0 {
            return Err(Error::Invalid("target records per bucket must be positive".into()));
        }
        Ok(Self {
            serial: 0,
            generation: 0,
            page_highwater: 0,
            target_records,
            statistics: Meter::default(),
            views: BTreeMap::from([(0, Arc::new(Directory::initial(seed)))]),
            pins: BTreeMap::new(),
            traversals: BTreeMap::new(),
            commits: BTreeMap::new(),
        })
    }

    pub fn current(&self) -> &Arc<Directory> {
        self.views.get(&self.generation).expect("current directory retained")
    }

    pub fn resolve(&self, view: &View) -> Result<(u64, Arc<Directory>)> {
        let generation = match view {
            View::Current => self.generation,
            View::Generation(generation) => *generation,
            View::Pin(name) => *self.pins.get(name)
                .ok_or_else(|| Error::Missing(format!("pin {name} does not exist")))?,
        };
        let directory = self.views.get(&generation).cloned()
            .ok_or_else(|| Error::Missing(format!("generation {generation} is not retained")))?;
        Ok((generation, directory))
    }

    pub fn get_transaction(&self, generation: u64) -> Result<Arc<Transaction>> {
        self.commits.get(&generation).cloned()
            .ok_or_else(|| Error::Missing(format!("receipt {generation} is not retained")))
    }

    pub fn validate_pin(&self, name: &str, generation: u64) -> Result<()> {
        validate_label(name)?;
        self.resolve(&View::Generation(generation))?;
        if self.pins.get(name).is_some_and(|saved| *saved != generation) {
            return Err(Error::Conflict(format!("pin {name} already points to a different generation")));
        }
        if self.pins.len() >= MAX_PINS && !self.pins.contains_key(name) {
            return Err(Error::Conflict("catalog pin capacity exhausted".into()));
        }
        Ok(())
    }

    pub fn pin_generation(&self, name: &str) -> Option<u64> {
        self.pins.get(name).copied()
    }

    pub fn pins(&self) -> impl Iterator<Item = (&str, u64)> {
        self.pins.iter().map(|(name, generation)| (name.as_str(), *generation))
    }

    pub fn traversal(&self, name: &str) -> Option<&Traversal> {
        self.traversals.get(name)
    }

    pub fn traversals(&self) -> impl Iterator<Item = (&str, &Traversal)> {
        self.traversals.iter().map(|(name, traversal)| (name.as_str(), traversal))
    }

    pub fn validate_traversal(&self, name: &str, generation: u64, bucket: Option<u32>) -> Result<()> {
        validate_label(name)?;
        let directory = self.resolve(&View::Generation(generation))?.1;
        if let Some(bucket) = bucket
            && bucket >= directory.count()
        {
            return Err(Error::Missing(format!(
                "bucket {bucket} does not exist in layout {}", directory.layout
            )));
        }
        if self.traversals.get(name).is_some() {
            return Err(Error::Conflict(format!("traversal {name} is already open")));
        }
        if self.traversals.len() >= MAX_TRAVERSALS {
            return Err(Error::Conflict("traversal capacity exhausted".into()));
        }
        Ok(())
    }

    fn retained_generations(&self) -> BTreeSet<u64> {
        let mut retained: BTreeSet<_> = self.pins.values().copied().collect();
        retained.extend(self.traversals.values().map(|traversal| traversal.generation));
        retained
    }

    pub fn history(&self) -> impl DoubleEndedIterator<Item = (u64, &Arc<Directory>)> {
        self.views.iter().map(|(generation, view)| (*generation, view))
    }

    pub fn count_trim(&self, cutoff: u64) -> usize {
        let retained = self.retained_generations();
        self.views.keys().filter(|generation| {
            **generation < cutoff && **generation != self.generation && !retained.contains(generation)
        }).count()
    }

    pub fn next_serial(&self) -> Result<u64> {
        self.serial.checked_add(1)
            .ok_or_else(|| Error::Conflict("journal serial exhausted".into()))
    }

    pub fn next_generation(&self) -> Result<u64> {
        if self.views.len() >= MAX_VIEWS {
            return Err(Error::Conflict("history is full; prune retained generations".into()));
        }
        self.generation.checked_add(1)
            .ok_or_else(|| Error::Conflict("catalog generation exhausted".into()))
    }

    pub fn preview(&self, transaction: &Transaction) -> Result<Directory> {
        if transaction.generation != self.next_generation()?
            || transaction.prior_layout != self.current().layout
        {
            return Err(Error::Corrupt("commit starts at the wrong generation or layout".into()));
        }
        let mut directory = (**self.current()).clone();
        directory.reshape(transaction.shape)?;
        let mut prior = None;
        for (bucket, root) in &transaction.updates {
            if prior.is_some_and(|value| value >= *bucket) {
                return Err(Error::Corrupt("unordered or repeated bucket update".into()));
            }
            if root.head != 0 && root.head <= self.page_highwater {
                return Err(Error::Corrupt("commit reuses an allocated page identity".into()));
            }
            directory.replace(*bucket, *root)?;
            prior = Some(*bucket);
        }
        transaction.validate_shape()?;
        Ok(directory)
    }

    pub fn apply(&mut self, serial: u64, event: Event) -> Result<()> {
        if serial != self.next_serial()? {
            return Err(Error::Corrupt(format!("nonconsecutive WAL serial {serial} after {}", self.serial)));
        }
        match event {
            Event::Commit(transaction) => {
                let directory = self.preview(&transaction)?;
                for (_, root) in &transaction.updates {
                    self.page_highwater = self.page_highwater.max(root.head);
                }
                self.generation = transaction.generation;
                self.statistics.add(transaction.meter);
                self.views.insert(self.generation, Arc::new(directory));
                self.commits.insert(self.generation, Arc::new(transaction));
            }
            Event::Pin { name, generation } => {
                self.validate_pin(&name, generation)?;
                self.pins.insert(name, generation);
            }
            Event::Unpin { name } => {
                if self.pins.remove(&name).is_none() {
                    return Err(Error::Corrupt(format!("unpin references missing pin {name}")));
                }
            }
            Event::Trim { cutoff } => {
                let retained = self.retained_generations();
                self.views.retain(|generation, _| {
                    *generation >= cutoff || *generation == self.generation || retained.contains(generation)
                });
                self.commits.retain(|generation, _| self.views.contains_key(generation));
            }
            Event::TraverseOpen { name, generation, bucket } => {
                self.validate_traversal(&name, generation, bucket)?;
                self.traversals.insert(name, Traversal { generation, bucket });
            }
            Event::TraverseClose { name } => {
                if self.traversals.remove(&name).is_none() {
                    return Err(Error::Corrupt(format!("traversal close references missing traversal {name}")));
                }
            }
        }
        self.serial = serial;
        Ok(())
    }

    pub(crate) fn encode(&self, encoder: &mut Encoder) -> Result<()> {
        encoder.u64(self.serial);
        encoder.u64(self.generation);
        encoder.u64(self.page_highwater);
        encoder.u64(self.target_records);
        self.statistics.encode(encoder);
        encoder.count(self.views.len())?;
        for (generation, directory) in &self.views {
            encoder.u64(*generation);
            directory.encode(encoder)?;
        }
        encoder.count(self.pins.len())?;
        for (name, generation) in &self.pins {
            encoder.sized(name.as_bytes())?;
            encoder.u64(*generation);
        }
        encoder.count(self.traversals.len())?;
        for (name, traversal) in &self.traversals {
            encoder.sized(name.as_bytes())?;
            encoder.u64(traversal.generation);
            match traversal.bucket {
                Some(bucket) => {
                    encoder.u8(1);
                    encoder.u32(bucket);
                }
                None => encoder.u8(0),
            }
        }
        encoder.count(self.commits.len())?;
        for commit in self.commits.values() {
            commit.encode(encoder)?;
        }
        Ok(())
    }

    pub(crate) fn decode(decoder: &mut Decoder<'_>) -> Result<Self> {
        let serial = decoder.u64()?;
        let generation = decoder.u64()?;
        let page_highwater = decoder.u64()?;
        let target_records = decoder.u64()?;
        let statistics = Meter::decode(decoder)?;
        let mut views = BTreeMap::new();
        let view_count = decoder.count(MAX_VIEWS)?;
        for _ in 0..view_count {
            let version = decoder.u64()?;
            let directory = Directory::decode(decoder)?;
            if version > generation || directory.layout > version
                || directory.roots.iter().any(|root| root.head > page_highwater)
                || views.insert(version, Arc::new(directory)).is_some()
            {
                return Err(Error::Corrupt(format!("invalid retained generation {version}")));
            }
        }
        let mut pins = BTreeMap::new();
        let pin_count = decoder.count(MAX_PINS)?;
        for _ in 0..pin_count {
            let name = decoder.string(MAX_LABEL)?;
            let version = decoder.u64()?;
            validate_label(&name)?;
            if !views.contains_key(&version) || pins.insert(name, version).is_some() {
                return Err(Error::Corrupt("invalid retained pin".into()));
            }
        }
        let mut traversals = BTreeMap::new();
        let traversal_count = decoder.count(MAX_TRAVERSALS)?;
        for _ in 0..traversal_count {
            let name = decoder.string(MAX_LABEL)?;
            let version = decoder.u64()?;
            let bucket = match decoder.u8()? {
                0 => None,
                1 => Some(decoder.u32()?),
                tag => return Err(Error::Corrupt(format!("unknown traversal scope tag {tag}"))),
            };
            let directory = views.get(&version)
                .ok_or_else(|| Error::Corrupt(format!("traversal {name} retains missing generation {version}")))?;
            if bucket.is_some_and(|bucket| bucket >= directory.count())
                || traversals.insert(name.clone(), Traversal { generation: version, bucket }).is_some()
            {
                return Err(Error::Corrupt("invalid retained traversal".into()));
            }
        }
        let mut commits = BTreeMap::new();
        let commit_count = decoder.count(MAX_VIEWS)?;
        for _ in 0..commit_count {
            let commit = Transaction::decode(decoder)?;
            let version = commit.generation;
            if version == 0 || !views.contains_key(&version)
                || commits.insert(version, Arc::new(commit)).is_some()
            {
                return Err(Error::Corrupt(format!("unexpected receipt {version}")));
            }
        }
        if serial < generation || target_records == 0 || !views.contains_key(&generation)
            || views.keys().any(|version| *version != 0 && !commits.contains_key(version))
        {
            return Err(Error::Corrupt("incomplete checkpoint catalog".into()));
        }
        Ok(Self { serial, generation, page_highwater, target_records, statistics, views, pins, traversals, commits })
    }
}
