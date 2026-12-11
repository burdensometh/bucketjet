pub mod page;

use crate::directory::{BucketRef, PageHint};
use crate::journal::codec::sync_dir;
use crate::{Error, Result};
use page::{MAX_FILE_BYTES, PAGE_TARGET, Page};
pub use page::Record;
use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};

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

pub struct BucketStore {
    root: PathBuf,
    next: u64,
}

pub struct BucketIter<'a> {
    store: &'a BucketStore,
    expected: &'a BucketRef,
    position: usize,
    next: u64,
    visited: IoCount,
    records: u64,
    last: Option<Vec<u8>>,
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
        file.take((MAX_FILE_BYTES + 1) as u64).read_to_end(&mut bytes)?;
        if bytes.len() > MAX_FILE_BYTES {
            return Err(Error::Corrupt(format!("page {id} exceeds size limit")));
        }
        let page = Page::read(&bytes)
            .map_err(|error| Error::Corrupt(format!("page {id}: {error}")))?;
        if page.id != id {
            return Err(Error::Corrupt(format!("page {id} claims to be {}", page.id)));
        }
        Ok((page, bytes.len() as u64))
    }

    pub fn walk<'a>(&'a self, root: &'a BucketRef) -> BucketIter<'a> {
        BucketIter {
            store: self,
            expected: root,
            position: 0,
            next: root.head,
            visited: IoCount::default(),
            records: 0,
            last: None,
        }
    }

    pub fn collect(&self, root: &BucketRef) -> Result<(BTreeMap<Vec<u8>, Record>, IoCount)> {
        let mut rows = BTreeMap::new();
        let mut pages = self.walk(root);
        while let Some(page) = pages.read_next()? {
            for record in page.records {
                rows.insert(record.key.clone(), record);
            }
        }
        Ok((rows, pages.reads()))
    }

    /// Point lookup driven by the root's per-page range hints.
    ///
    /// The hints are an ordered partition of the chain's key space, so a
    /// binary search identifies at most one page that could contain `key`.
    /// A key outside every advertised range is answered from the root without
    /// touching a data page; otherwise exactly the candidate page is read and
    /// its real key range is checked against the hint before trusting it.
    pub fn find(&self, root: &BucketRef, key: &[u8]) -> Result<(Option<Record>, IoCount)> {
        let position = root.index.partition_point(|hint| hint.max_key.as_slice() < key);
        let Some(hint) = root.index.get(position) else {
            return Ok((None, IoCount::default()));
        };
        if key < hint.min_key.as_slice() {
            return Ok((None, IoCount::default()));
        }
        let (page, bytes) = self.read_page(hint.page)?;
        let first = page.records.first().map(|record| record.key.as_slice());
        let last = page.records.last().map(|record| record.key.as_slice());
        if first != Some(hint.min_key.as_slice()) || last != Some(hint.max_key.as_slice()) {
            return Err(Error::Corrupt(format!(
                "page {} does not match its root range hint", hint.page
            )));
        }
        let read = IoCount { pages: 1, bytes };
        match page.records.binary_search_by(|record| record.key.as_slice().cmp(key)) {
            Ok(index) => Ok((Some(page.records.into_iter().nth(index).unwrap()), read)),
            Err(_) => Ok((None, read)),
        }
    }

    pub fn write_chain(
        &mut self,
        records: BTreeMap<Vec<u8>, Record>,
        generation: u64,
    ) -> Result<BucketRef> {
        let mut chunks = Vec::new();
        let mut page = Vec::new();
        let mut payload_bytes = 0;
        let cardinality = records.len() as u64;
        for record in records.into_values() {
            let width = record.encoded_len();
            if payload_bytes + width > PAGE_TARGET && !page.is_empty() {
                chunks.push(std::mem::take(&mut page));
                payload_bytes = 0;
            }
            payload_bytes += width;
            page.push(record);
        }
        if !page.is_empty() {
            chunks.push(page);
        }
        let mut root = BucketRef { records: cardinality, ..BucketRef::default() };
        // Pages are allocated tail first; collect hints in that order and
        // reverse afterwards so the root index runs from head to tail.
        let mut reversed: Vec<PageHint> = Vec::with_capacity(chunks.len());
        for records in chunks.into_iter().rev() {
            let id = self.next;
            self.reserve_after(id)?;
            let min_key = records.first().unwrap().key.clone();
            let max_key = records.last().unwrap().key.clone();
            let bytes = Page { id, next: root.head, born: generation, records }.wrap()?;
            let mut file = OpenOptions::new().create_new(true).write(true).open(self.path(id))?;
            file.write_all(&bytes)?;
            file.sync_all()?;
            root.head = id;
            root.pages = root.pages.checked_add(1)
                .ok_or_else(|| Error::Conflict("bucket page count exhausted".into()))?;
            root.bytes += bytes.len() as u64;
            reversed.push(PageHint::new(id, min_key, max_key)?);
        }
        reversed.reverse();
        root.index = reversed;
        root.validate()?;
        if root.head != 0 {
            sync_dir(&self.root)?;
        }
        Ok(root)
    }
}

impl BucketIter<'_> {
    pub fn read_next(&mut self) -> Result<Option<Page>> {
        if self.next == 0 {
            if self.visited.pages != u64::from(self.expected.pages)
                || self.visited.bytes != self.expected.bytes
                || self.records != self.expected.records
                || self.position != self.expected.index.len()
            {
                return Err(Error::Corrupt("bucket chain and root counts differ".into()));
            }
            return Ok(None);
        }
        if self.visited.pages >= u64::from(self.expected.pages) {
            return Err(Error::Corrupt("bucket chain exceeds advertised page count".into()));
        }
        let hint = self.expected.index.get(self.position).ok_or_else(|| {
            Error::Corrupt("bucket chain is longer than its root index".into())
        })?;
        if hint.page != self.next {
            return Err(Error::Corrupt(format!(
                "chain page {} does not match root hint {}", self.next, hint.page
            )));
        }
        let (page, bytes) = self.store.read_page(self.next)?;
        let first = &page.records[0].key;
        let last = &page.records.last().unwrap().key;
        if first.as_slice() != hint.min_key.as_slice()
            || last.as_slice() != hint.max_key.as_slice()
        {
            return Err(Error::Corrupt(format!(
                "page {} does not match its root range hint", page.id
            )));
        }
        if self.last.as_ref().is_some_and(|last| last >= first) {
            return Err(Error::Corrupt(format!("out-of-order chain at page {}", page.id)));
        }
        self.last = Some(last.clone());
        self.records += page.records.len() as u64;
        self.visited.add(IoCount { pages: 1, bytes });
        self.position += 1;
        self.next = page.next;
        if self.records > self.expected.records || self.visited.bytes > self.expected.bytes {
            return Err(Error::Corrupt("bucket exceeds advertised size".into()));
        }
        Ok(Some(page))
    }

    pub fn reads(&self) -> IoCount {
        self.visited
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn record(key: &[u8]) -> Record {
        Record::new(key.to_vec(), b"v".to_vec(), 1).unwrap()
    }

    fn store() -> BucketStore {
        let root = std::env::temp_dir().join(format!(
            "bucketjet-unit-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()
        ));
        BucketStore::open(&root).unwrap()
    }

    fn keys(how_many: u32) -> BTreeMap<Vec<u8>, Record> {
        (0..how_many).map(|n| {
            let key = format!("key-{n:04}").into_bytes();
            (key.clone(), record(&key))
        }).collect()
    }

    #[test]
    fn find_uses_one_page_for_hits_and_skips_pages_for_misses() {
        let mut storage = store();
        // Large values force one record per page -> a long overflow chain.
        let big = vec![b'x'; PAGE_TARGET];
        let mut rows: BTreeMap<Vec<u8>, Record> = BTreeMap::new();
        for n in 0..12u32 {
            let key = format!("key-{n:04}").into_bytes();
            rows.insert(key.clone(), Record::new(key, big.clone(), 7).unwrap());
        }
        let root = storage.write_chain(rows, 7).unwrap();
        assert!(root.pages >= 8);
        assert_eq!(root.index.len(), root.pages as usize);

        // Hit: exactly the single candidate page.
        let (found, read) = storage.find(&root, b"key-0000").unwrap();
        assert_eq!(found.unwrap().key, b"key-0000");
        assert_eq!(read.pages, 1);

        let (found, read) = storage.find(&root, b"key-0011").unwrap();
        assert_eq!(found.unwrap().key, b"key-0011");
        assert_eq!(read.pages, 1);

        // Miss below the first range and above the last: zero page reads.
        let (found, read) = storage.find(&root, b"aaaa").unwrap();
        assert!(found.is_none());
        assert_eq!(read.pages, 0);
        let (found, read) = storage.find(&root, b"zzzz").unwrap();
        assert!(found.is_none());
        assert_eq!(read.pages, 0);

        // A miss inside the covered key space reads at most the one candidate.
        let (found, read) = storage.find(&root, b"key-0005x").unwrap();
        assert!(found.is_none());
        assert!(read.pages <= 1);
    }

    #[test]
    fn in_range_miss_reads_candidate_page_on_multi_record_pages() {
        let mut storage = store();
        let root = storage.write_chain(keys(400), 3).unwrap();
        assert!(root.pages >= 2, "expected multiple pages, got {}", root.pages);
        // Sorts between two real keys inside some page's [min, max].
        let (found, read) = storage.find(&root, b"key-0010x").unwrap();
        assert!(found.is_none());
        assert_eq!(read.pages, 1);
    }

    #[test]
    fn find_rejects_a_root_hint_that_disagrees_with_the_page() {
        let mut storage = store();
        let mut root = storage.write_chain(keys(200), 3).unwrap();
        assert!(root.pages >= 2);
        // Tamper with a hint's advertised bounds; the page itself is untouched.
        root.index[0].max_key = b"totally-different-max".to_vec();
        assert!(storage.find(&root, &root.index[0].min_key.clone()).is_err());
    }

    #[test]
    fn walk_cross_checks_every_page_against_its_hint() {
        let mut storage = store();
        let mut root = storage.write_chain(keys(200), 3).unwrap();
        assert!(root.pages >= 2);
        root.index[1].page = root.index[1].page.wrapping_add(999);
        let mut walk = storage.walk(&root);
        assert!(walk.read_next().is_ok());
        assert!(walk.read_next().is_err());
    }
}
