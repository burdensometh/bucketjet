pub mod page;

use crate::directory::BucketRef;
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
    expected: BucketRef,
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

    pub fn walk(&self, root: BucketRef) -> BucketIter<'_> {
        BucketIter {
            store: self,
            expected: root,
            next: root.head,
            visited: IoCount::default(),
            records: 0,
            last: None,
        }
    }

    pub fn collect(&self, root: BucketRef) -> Result<(BTreeMap<Vec<u8>, Record>, IoCount)> {
        let mut rows = BTreeMap::new();
        let mut pages = self.walk(root);
        while let Some(page) = pages.read_next()? {
            for record in page.records {
                rows.insert(record.key.clone(), record);
            }
        }
        Ok((rows, pages.reads()))
    }

    pub fn find(&self, root: BucketRef, key: &[u8]) -> Result<(Option<Record>, IoCount)> {
        let mut pages = self.walk(root);
        while let Some(page) = pages.read_next()? {
            if let Ok(position) = page.records.binary_search_by(|record| record.key.as_slice().cmp(key)) {
                let record = page.records.into_iter().nth(position).unwrap();
                return Ok((Some(record), pages.reads()));
            }
        }
        Ok((None, pages.reads()))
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
        for records in chunks.into_iter().rev() {
            let id = self.next;
            self.reserve_after(id)?;
            let bytes = Page { id, next: root.head, born: generation, records }.wrap()?;
            let mut file = OpenOptions::new().create_new(true).write(true).open(self.path(id))?;
            file.write_all(&bytes)?;
            file.sync_all()?;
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
}

impl BucketIter<'_> {
    pub fn read_next(&mut self) -> Result<Option<Page>> {
        if self.next == 0 {
            if self.visited.pages != u64::from(self.expected.pages)
                || self.visited.bytes != self.expected.bytes
                || self.records != self.expected.records
            {
                return Err(Error::Corrupt("bucket chain and root counts differ".into()));
            }
            return Ok(None);
        }
        if self.visited.pages >= u64::from(self.expected.pages) {
            return Err(Error::Corrupt("bucket chain exceeds advertised page count".into()));
        }
        let (page, bytes) = self.store.read_page(self.next)?;
        let first = &page.records[0].key;
        if self.last.as_ref().is_some_and(|last| last >= first) {
            return Err(Error::Corrupt(format!("out-of-order chain at page {}", page.id)));
        }
        self.last = Some(page.records.last().unwrap().key.clone());
        self.records += page.records.len() as u64;
        self.visited.add(IoCount { pages: 1, bytes });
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
