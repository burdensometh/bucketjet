pub mod page;

use crate::directory::BucketRef;
use crate::journal::codec::sync_dir;
use crate::{Error, Result};
use page::{Page, PageKind};
pub use page::Record;
use std::collections::{BTreeMap, VecDeque};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};

/// A bucket is published with an indirection manifest once it reaches this many
/// physical pages. From that point on, single-key rewrites only touch the leaf
/// involved plus the small manifest chain instead of the whole bucket.
pub const MANIFEST_PAGES: u32 = 12;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct IoCount {
    pub pages: u64,
    pub bytes: u64,
}

impl IoCount {
    pub fn add(&mut self, other: Self) {
        self.pages += other.pages;
        self.bytes += other.bytes;
    }
}

#[derive(Clone, Copy)]
pub struct FilePage {
    pub id: u64,
    pub bytes: u64,
}

/// One leaf page of a bucket as observed during a traversal.
#[derive(Clone, Debug)]
pub struct LeafGroup {
    pub id: u64,
    pub bytes: u64,
    pub records: Vec<Record>,
}

/// The full ordered content of a bucket, retaining physical leaf boundaries.
#[derive(Clone, Debug, Default)]
pub struct Collection {
    pub rows: BTreeMap<Vec<u8>, Record>,
    pub groups: Vec<LeafGroup>,
    pub manifest: bool,
    pub read: IoCount,
}

pub struct BucketStore {
    root: PathBuf,
    next: u64,
}

enum IterState {
    /// First page of the chain has not been read yet, so its kind is unknown.
    Start(u64),
    /// Classic flat leaf chain; this is the next leaf page id.
    Legacy(u64),
    /// Reading the manifest chain itself while queuing referenced leaf ids.
    ManifestChain { next: u64, queue: Vec<u64> },
    /// Manifest chain exhausted; read queued leaves in order.
    Leaves(VecDeque<u64>),
    Done,
}

pub struct BucketIter<'a> {
    store: &'a BucketStore,
    expected: BucketRef,
    state: IterState,
    visited: IoCount,
    records: u64,
    last: Option<Vec<u8>>,
    /// Physical size of the most recently traversed page.
    pub last_page_bytes: u64,
}

impl BucketStore {
    pub fn open(root: &Path) -> Result<Self> {
        let path = root.join("pages");
        fs::create_dir_all(&path)?;
        sync_dir(root)?;
        let mut store = Self { root: path, next: 1 };
        let files = store.inventory()?;
        if let Some(last) = files.last() {
            store.reserve_after(last.id)?;
        }
        Ok(store)
    }

    pub fn reserve_after(&mut self, highest: u64) -> Result<()> {
        let next = highest.checked_add(1)
            .ok_or_else(|| Error::Conflict("page identities exhausted".into()))?;
        self.next = self.next.max(next);
        Ok(())
    }

    pub fn path(&self, id: u64) -> PathBuf {
        self.root.join(format!("{id:016x}.bjp"))
    }

    pub fn inventory(&self) -> Result<Vec<FilePage>> {
        let mut files = Vec::new();
        for entry in fs::read_dir(&self.root)? {
            let entry = entry?;
            let name = entry.file_name();
            let Some(name) = name.to_str() else { continue };
            let Some(id) = name.strip_suffix(".bjp") else { continue };
            if id.len() != 16 {
                continue;
            }
            let Ok(id) = u64::from_str_radix(id, 16) else { continue };
            let metadata = entry.metadata()?;
            if !metadata.is_file() || id == 0 {
                return Err(Error::Corrupt(format!("invalid page file {name}")));
            }
            files.push(FilePage { id, bytes: metadata.len() });
        }
        files.sort_by_key(|page| page.id);
        Ok(files)
    }

    pub fn delete_pages(&self, pages: impl IntoIterator<Item = u64>) -> Result<IoCount> {
        let mut deleted = IoCount::default();
        for id in pages {
            let path = self.path(id);
            match fs::metadata(&path) {
                Ok(metadata) => {
                    fs::remove_file(path)?;
                    deleted.pages += 1;
                    deleted.bytes += metadata.len();
                }
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
        }
        if deleted.pages > 0 {
            sync_dir(&self.root)?;
        }
        Ok(deleted)
    }

    pub fn read_page(&self, id: u64) -> Result<(Page, u64)> {
        let path = self.path(id);
        let file = File::open(&path).map_err(|error| {
            if error.kind() == io::ErrorKind::NotFound {
                Error::Corrupt(format!("page {id} is missing"))
            } else {
                error.into()
            }
        })?;
        let mut bytes = Vec::new();
        file.take((page::MAX_FILE_BYTES + 1) as u64).read_to_end(&mut bytes)?;
        if bytes.len() > page::MAX_FILE_BYTES {
            return Err(Error::Corrupt(format!("page {id} exceeds size limit")));
        }
        let page = Page::read_any(&bytes)
            .map_err(|error| Error::Corrupt(format!("page {id}: {error}")))?;
        if page.id != id {
            return Err(Error::Corrupt(format!("page {id} claims to be {}", page.id)));
        }
        Ok((page, bytes.len() as u64))
    }

    pub fn walk(&self, root: BucketRef) -> BucketIter<'_> {
        BucketIter {
            store: self,
            expected: root,
            state: IterState::Start(root.head),
            visited: IoCount::default(),
            records: 0,
            last: None,
            last_page_bytes: 0,
        }
    }

    /// Reads a bucket while preserving its physical leaf grouping and reports
    /// whether the root is fronted by a manifest chain.
    pub fn collect_groups(&self, root: BucketRef) -> Result<Collection> {
        let mut collection = Collection::default();
        let mut pages = self.walk(root);
        while let Some(page) = pages.read_next()? {
            match page.kind {
                PageKind::Manifest => collection.manifest = true,
                PageKind::Leaf => {
                    for record in &page.records {
                        collection.rows.insert(record.key.clone(), record.clone());
                    }
                    collection.groups.push(LeafGroup {
                        id: page.id,
                        bytes: pages.last_page_bytes,
                        records: page.records,
                    });
                }
            }
        }
        collection.read = pages.reads();
        Ok(collection)
    }

    pub fn collect(&self, root: BucketRef) -> Result<(BTreeMap<Vec<u8>, Record>, IoCount)> {
        let collection = self.collect_groups(root)?;
        Ok((collection.rows, collection.read))
    }

    pub fn find(&self, root: BucketRef, key: &[u8]) -> Result<(Option<Record>, IoCount)> {
        if root.head == 0 {
            return Ok((None, IoCount::default()));
        }
        let (head, head_bytes) = self.read_page(root.head)?;
        let io = IoCount { pages: 1, bytes: head_bytes };
        match head.kind {
            PageKind::Leaf => self.find_legacy(root, head, key, io),
            PageKind::Manifest => self.find_manifest(root, head, key, io),
        }
    }

    fn find_legacy(
        &self,
        root: BucketRef,
        head: Page,
        key: &[u8],
        mut io: IoCount,
    ) -> Result<(Option<Record>, IoCount)> {
        let mut last = head.records.last().unwrap().key.clone();
        let mut current = head;
        loop {
            if let Ok(position) =
                current.records.binary_search_by(|record| record.key.as_slice().cmp(key))
            {
                let record = current.records.into_iter().nth(position).unwrap();
                return Ok((Some(record), io));
            }
            if current.next == 0 {
                return Ok((None, io));
            }
            let (page, bytes) = self.read_page(current.next)?;
            if page.kind != PageKind::Leaf {
                return Err(Error::Corrupt(format!("legacy chain page {} is not a leaf page", page.id)));
            }
            let first = &page.records[0].key;
            if last >= *first {
                return Err(Error::Corrupt(format!("out-of-order chain at page {}", page.id)));
            }
            last = page.records.last().unwrap().key.clone();
            io.add(IoCount { pages: 1, bytes });
            if io.bytes > root.bytes || io.pages > u64::from(root.pages) {
                return Err(Error::Corrupt("bucket exceeds advertised size".into()));
            }
            current = page;
        }
    }

    fn find_manifest(
        &self,
        root: BucketRef,
        head: Page,
        key: &[u8],
        mut io: IoCount,
    ) -> Result<(Option<Record>, IoCount)> {
        let within_bounds = |io: &IoCount| io.pages <= u64::from(root.pages) && io.bytes <= root.bytes;
        // The head manifest page was already read; continue along its chain.
        let mut leaves = head.entries;
        let mut next = head.next;
        while next != 0 {
            let (page, bytes) = self.read_page(next)?;
            if page.kind != PageKind::Manifest {
                return Err(Error::Corrupt(format!("page {next} is not a manifest page")));
            }
            io.add(IoCount { pages: 1, bytes });
            if !within_bounds(&io) {
                return Err(Error::Corrupt("manifest chain exceeds advertised bucket size".into()));
            }
            leaves.extend(page.entries);
            next = page.next;
        }
        // Binary search across leaves; every evaluated midpoint is distinct.
        let mut low = 0usize;
        let mut high = leaves.len();
        while low < high {
            let mid = low + (high - low) / 2;
            let (page, bytes) = self.read_page(leaves[mid])?;
            if page.kind != PageKind::Leaf {
                return Err(Error::Corrupt(format!("manifest entry {} does not address a leaf page", leaves[mid])));
            }
            io.add(IoCount { pages: 1, bytes });
            if !within_bounds(&io) {
                return Err(Error::Corrupt("manifest lookup exceeds advertised bucket size".into()));
            }
            let first = page.records.first().unwrap().key.as_slice();
            let last = page.records.last().unwrap().key.as_slice();
            if key < first {
                high = mid;
            } else if key > last {
                low = mid + 1;
            } else if let Ok(position) = page.records.binary_search_by(|record| record.key.as_slice().cmp(key)) {
                return Ok((Some(page.records.into_iter().nth(position).unwrap()), io));
            } else {
                return Ok((None, io));
            }
        }
        Ok((None, io))
    }

    /// Publishes a full leaf chain without indirection. Used by reshapes and by
    /// buckets that are still smaller than the manifest threshold.
    pub fn write_chain(
        &mut self,
        records: BTreeMap<Vec<u8>, Record>,
        generation: u64,
    ) -> Result<BucketRef> {
        let chunks = Self::pack(records.into_values().collect());
        let cardinality = chunks.iter().map(|chunk| chunk.len() as u64).sum::<u64>();
        let mut root = BucketRef { records: cardinality, ..BucketRef::default() };
        for records in chunks.into_iter().rev() {
            let id = self.next;
            self.reserve_after(id)?;
            let bytes = Page::leaf(id, root.head, generation, records).wrap()?;
            self.persist(id, &bytes)?;
            root.head = id;
            root.pages = root.pages.checked_add(1)
                .ok_or_else(|| Error::Conflict("bucket page count exhausted".into()))?;
            root.bytes += bytes.len() as u64;
        }
        if root.head != 0 {
            sync_dir(&self.root)?;
        }
        Ok(root)
    }

    /// Rewrites one bucket after a transaction, reusing every leaf that the
    /// transaction did not touch. Buckets at or above the manifest threshold and
    /// buckets already fronted by a manifest keep their leaves independently
    /// addressable, so the bytes written stay close to the changed leaf alone.
    pub fn rewrite_bucket(
        &mut self,
        previous: BucketRef,
        collection: &Collection,
        target: BTreeMap<Vec<u8>, Record>,
        generation: u64,
    ) -> Result<(BucketRef, IoCount)> {
        if target.is_empty() {
            return Ok((BucketRef::default(), IoCount::default()));
        }
        let indexed = collection.manifest || previous.pages >= MANIFEST_PAGES;
        if !indexed {
            let root = self.write_chain(target, generation)?;
            let written = IoCount { pages: u64::from(root.pages), bytes: root.bytes };
            return Ok((root, written));
        }
        self.write_indexed(collection, target, generation)
    }

    fn write_indexed(
        &mut self,
        collection: &Collection,
        target: BTreeMap<Vec<u8>, Record>,
        generation: u64,
    ) -> Result<(BucketRef, IoCount)> {
        let boundaries: Vec<&[u8]> =
            collection.groups.iter().map(|group| group.records.first().unwrap().key.as_slice()).collect();
        // Partition the new key set along the previous leaf boundaries.
        let mut built: Vec<Vec<Record>> = vec![Vec::new(); collection.groups.len().max(1)];
        for (key, record) in target {
            let index = match boundaries.partition_point(|start| *start <= key.as_slice()) {
                0 => 0,
                point => point - 1,
            };
            built[index].push(record);
        }

        let mut leaf_ids: Vec<u64> = Vec::new();
        let mut leaf_bytes: u64 = 0;
        let mut written = IoCount::default();
        let mut leaf_count: u32 = 0;
        for (old, candidates) in collection.groups.iter().zip(built.iter()) {
            let unchanged = old.records == *candidates;
            if unchanged {
                leaf_ids.push(old.id);
                leaf_bytes += old.bytes;
                leaf_count += 1;
                continue;
            }
            // A dirty group packs into one or more fresh leaves; an emptied
            // group contributes nothing and its old page becomes unreachable.
            for records in Self::pack(candidates.clone()) {
                let id = self.next;
                self.reserve_after(id)?;
                let bytes = Page::leaf(id, 0, generation, records).wrap()?;
                self.persist(id, &bytes)?;
                written.pages += 1;
                written.bytes += bytes.len() as u64;
                leaf_bytes += bytes.len() as u64;
                leaf_ids.push(id);
                leaf_count += 1;
            }
        }

        let mut root = BucketRef {
            head: 0,
            pages: leaf_count,
            records: built.iter().map(|group| group.len() as u64).sum(),
            bytes: leaf_bytes,
        };
        let manifest_pages = leaf_ids.chunks(page::MANIFEST_TARGET).rev().map(|chunk| chunk.to_vec()).collect::<Vec<_>>();
        let mut manifest_count: u32 = 0;
        for entries in manifest_pages {
            let id = self.next;
            self.reserve_after(id)?;
            let bytes = Page::manifest(id, root.head, generation, entries).wrap()?;
            self.persist(id, &bytes)?;
            written.pages += 1;
            written.bytes += bytes.len() as u64;
            root.head = id;
            root.bytes += bytes.len() as u64;
            manifest_count += 1;
        }
        root.pages = root
            .pages
            .checked_add(manifest_count)
            .ok_or_else(|| Error::Conflict("bucket page count exhausted".into()))?;
        sync_dir(&self.root)?;
        Ok((root, written))
    }

    fn pack(records: Vec<Record>) -> Vec<Vec<Record>> {
        let mut chunks = Vec::new();
        let mut page = Vec::new();
        let mut payload_bytes = 0;
        for record in records {
            let width = record.encoded_len();
            if payload_bytes + width > page::PAGE_TARGET && !page.is_empty() {
                chunks.push(std::mem::take(&mut page));
                payload_bytes = 0;
            }
            payload_bytes += width;
            page.push(record);
        }
        if !page.is_empty() {
            chunks.push(page);
        }
        chunks
    }

    fn persist(&self, id: u64, bytes: &[u8]) -> Result<()> {
        let mut file = OpenOptions::new().create_new(true).write(true).open(self.path(id))?;
        file.write_all(bytes)?;
        file.sync_all()?;
        Ok(())
    }
}

impl BucketIter<'_> {
    pub fn read_next(&mut self) -> Result<Option<Page>> {
        match self.state {
            IterState::Done => Ok(None),
            IterState::Start(0) | IterState::Legacy(0) => self.finish(),
            IterState::Start(id) => {
                let (page, bytes) = self.store.read_page(id)?;
                match page.kind {
                    PageKind::Leaf => {
                        self.state = IterState::Legacy(page.next);
                        self.accept_leaf(page, bytes)
                    }
                    PageKind::Manifest => {
                        let queue = page.entries.clone();
                        self.state = IterState::ManifestChain { next: page.next, queue };
                        self.accept_manifest(page, bytes)
                    }
                }
            }
            IterState::Legacy(id) => {
                let (page, bytes) = self.store.read_page(id)?;
                if page.kind != PageKind::Leaf {
                    return Err(Error::Corrupt(format!("legacy chain page {id} is not a leaf page")));
                }
                self.state = IterState::Legacy(page.next);
                self.accept_leaf(page, bytes)
            }
            IterState::ManifestChain { next, ref mut queue } => {
                if next == 0 {
                    let leaves = VecDeque::from(std::mem::take(queue));
                    self.state = IterState::Leaves(leaves);
                    self.read_next()
                } else {
                    let (page, bytes) = self.store.read_page(next)?;
                    if page.kind != PageKind::Manifest {
                        return Err(Error::Corrupt(format!("manifest chain page {next} is not a manifest page")));
                    }
                    queue.extend(page.entries.iter().copied());
                    self.state = IterState::ManifestChain { next: page.next, queue: std::mem::take(queue) };
                    self.accept_manifest(page, bytes)
                }
            }
            IterState::Leaves(ref mut queue) => {
                let Some(id) = queue.pop_front() else {
                    return self.finish();
                };
                let (page, bytes) = self.store.read_page(id)?;
                if page.kind != PageKind::Leaf {
                    return Err(Error::Corrupt(format!("manifest entry {id} does not address a leaf page")));
                }
                self.accept_leaf(page, bytes)
            }
        }
    }

    fn accept_manifest(&mut self, page: Page, bytes: u64) -> Result<Option<Page>> {
        self.account(bytes, 0)?;
        Ok(Some(page))
    }

    fn accept_leaf(&mut self, page: Page, bytes: u64) -> Result<Option<Page>> {
        let first = &page.records[0].key;
        if self.last.as_ref().is_some_and(|last| last >= first) {
            return Err(Error::Corrupt(format!("out-of-order chain at page {}", page.id)));
        }
        self.last = Some(page.records.last().unwrap().key.clone());
        let count = page.records.len() as u64;
        self.account(bytes, count)?;
        Ok(Some(page))
    }

    fn account(&mut self, bytes: u64, records: u64) -> Result<()> {
        if self.visited.pages >= u64::from(self.expected.pages) {
            return Err(Error::Corrupt("bucket chain exceeds advertised page count".into()));
        }
        self.last_page_bytes = bytes;
        self.visited.add(IoCount { pages: 1, bytes });
        self.records += records;
        if self.records > self.expected.records || self.visited.bytes > self.expected.bytes {
            return Err(Error::Corrupt("bucket exceeds advertised size".into()));
        }
        Ok(())
    }

    fn finish(&mut self) -> Result<Option<Page>> {
        if self.visited.pages != u64::from(self.expected.pages)
            || self.visited.bytes != self.expected.bytes
            || self.records != self.expected.records
        {
            return Err(Error::Corrupt("bucket chain and root counts differ".into()));
        }
        self.state = IterState::Done;
        Ok(None)
    }

    pub fn reads(&self) -> IoCount {
        self.visited
    }
}
