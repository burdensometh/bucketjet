mod query;
mod write;

pub use query::{BucketInfo, CollectionReport, InspectChange, LookUp, PhysicalReport, RecordAt, ScanResult, Status};
pub use write::{CommitReport, Condition, Mutation};

use crate::buckets::BucketStore;
use crate::journal::event::Event;
use crate::journal::{Fault, Journal, Recovery};
use crate::snapshot::{Catalog, View};
use crate::verify::Verifier;
use crate::{Error, Result};
use std::cell::RefCell;
use std::collections::BTreeSet;
use std::path::Path;

pub const DEFAULT_SEED: u64 = 0x5279_d68e_7ad4_61ab;
pub const DEFAULT_LOAD: u64 = 128;

pub struct Engine {
    pub(crate) catalog: Catalog,
    pub(crate) pages: BucketStore,
    journal: Journal,
    /// Caches still-valid per-chain verification conclusions so verifying a
    /// new retained generation only reads the chains that actually changed.
    pub(crate) verifier: RefCell<Verifier>,
}

impl Engine {
    pub fn create(root: impl AsRef<Path>, seed: u64, target_records: u64) -> Result<()> {
        Journal::create(root.as_ref(), seed, target_records)
    }

    pub fn open(root: impl AsRef<Path>) -> Result<Self> {
        let root = root.as_ref();
        let (journal, catalog) = Journal::open(root)?;
        let mut pages = BucketStore::open(root)?;
        pages.reserve_after(catalog.page_highwater)?;
        Ok(Self { catalog, pages, journal, verifier: RefCell::new(Verifier::new()) })
    }

    pub fn recovery(&self) -> Recovery {
        self.journal.recovery
    }

    fn commit(&mut self, event: Event, fault: Fault) -> Result<()> {
        let serial = self.catalog.next_serial()?;
        self.journal.append(serial, &event, fault)?;
        self.catalog.apply(serial, event)
    }

    pub fn pin(&mut self, name: String, view: View) -> Result<u64> {
        let (generation, _) = self.catalog.resolve(&view)?;
        self.catalog.validate_pin(&name, generation)?;
        if self.catalog.pin_generation(&name).is_none() {
            self.commit(Event::Pin { name, generation }, Fault::None)?;
        }
        Ok(generation)
    }

    pub fn unpin(&mut self, name: String) -> Result<u64> {
        let generation = self.catalog.pin_generation(&name)
            .ok_or_else(|| Error::Missing(format!("pin {name} does not exist")))?;
        self.commit(Event::Unpin { name }, Fault::None)?;
        Ok(generation)
    }

    pub fn trim_history(&mut self, cutoff: u64) -> Result<usize> {
        let count = self.catalog.count_trim(cutoff);
        if count > 0 {
            self.commit(Event::Trim { cutoff }, Fault::None)?;
            let retained: BTreeSet<u64> = self.catalog.history().map(|(generation, _)| generation).collect();
            self.verifier.get_mut().sync_retained(&retained);
        }
        Ok(count)
    }

    pub fn checkpoint(&mut self, fault: Fault) -> Result<u64> {
        self.journal.checkpoint(&self.catalog, fault)
    }
}
