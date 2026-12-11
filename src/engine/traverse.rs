use super::Engine;
use crate::buckets::{IoCount, Record};
use crate::directory::{BucketRef, hash};
use crate::journal::Fault;
use crate::journal::event::Event;
use crate::snapshot::{Traversal, View};
use crate::{Error, Result, validate_label};

/// Maximum rows one `tread` call may return.
pub const MAX_TRAVERSE_BATCH: usize = 10_000;
const TOKEN_PREFIX: &str = "bjt1:";

/// A row handed back by a traversal batch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TraversalRow {
    pub bucket: u32,
    pub page: u64,
    pub record: Record,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TraversalBatch {
    pub name: String,
    pub generation: u64,
    pub rows: Vec<TraversalRow>,
    pub next: TraversalCursor,
    pub done: bool,
    pub read: IoCount,
}

/// Opaque, self-describing resumption position.
///
/// A cursor names the snapshot generation, the bucket currently being read,
/// the head of that bucket's chain when the traversal opened, and the exact
/// next record (page id and index inside that page). It survives process
/// restarts because every field needed to resume is encoded in the token.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TraversalCursor {
    pub name: String,
    pub generation: u64,
    pub scope: Option<u32>,
    pub bucket: u32,
    pub root_head: u64,
    pub root_pages: u32,
    pub root_records: u64,
    pub root_bytes: u64,
    pub page: u64,
    pub index: u32,
    pub finished: bool,
}

impl TraversalCursor {
    fn signature_input(&self) -> Vec<u8> {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(self.name.as_bytes());
        bytes.push(0);
        for value in [
            self.generation,
            u64::from(self.bucket),
            self.root_head,
            u64::from(self.root_pages),
            self.root_records,
            self.root_bytes,
            self.page,
            u64::from(self.index),
            u64::from(self.finished),
        ] {
            bytes.extend_from_slice(&value.to_le_bytes());
        }
        if let Some(scope) = self.scope {
            bytes.push(1);
            bytes.extend_from_slice(&scope.to_le_bytes());
        } else {
            bytes.push(0);
        }
        bytes
    }

    fn checksum(&self, seed: u64) -> u64 {
        hash(seed ^ 0x7472_6176_6572_7365, &self.signature_input())
    }

    pub fn encode(&self, seed: u64) -> String {
        let mut payload = Vec::new();
        payload.extend_from_slice(&(self.name.len() as u32).to_le_bytes());
        payload.extend_from_slice(self.name.as_bytes());
        payload.extend_from_slice(&self.generation.to_le_bytes());
        match self.scope {
            Some(scope) => {
                payload.push(1);
                payload.extend_from_slice(&scope.to_le_bytes());
            }
            None => payload.push(0),
        }
        payload.extend_from_slice(&self.bucket.to_le_bytes());
        payload.extend_from_slice(&self.root_head.to_le_bytes());
        payload.extend_from_slice(&self.root_pages.to_le_bytes());
        payload.extend_from_slice(&self.root_records.to_le_bytes());
        payload.extend_from_slice(&self.root_bytes.to_le_bytes());
        payload.extend_from_slice(&self.page.to_le_bytes());
        payload.extend_from_slice(&self.index.to_le_bytes());
        payload.push(u8::from(self.finished));
        payload.extend_from_slice(&self.checksum(seed).to_le_bytes());
        format!("{TOKEN_PREFIX}{}", hex_encode(&payload))
    }

    pub fn decode(token: &str, seed: u64) -> Result<Self> {
        let payload = hex_decode(token.strip_prefix(TOKEN_PREFIX)
            .ok_or_else(|| Error::Invalid("malformed traversal token".into()))?)?;
        let mut cursor = CursorReader::new(payload)?;
        let name = cursor.name()?;
        let generation = cursor.u64()?;
        let scope = match cursor.u8()? {
            0 => None,
            1 => Some(cursor.u32()?),
            tag => return Err(Error::Corrupt(format!("unknown traversal scope tag {tag}"))),
        };
        let bucket = cursor.u32()?;
        let root_head = cursor.u64()?;
        let root_pages = cursor.u32()?;
        let root_records = cursor.u64()?;
        let root_bytes = cursor.u64()?;
        let page = cursor.u64()?;
        let index = cursor.u32()?;
        let finished = match cursor.u8()? {
            0 => false,
            1 => true,
            tag => return Err(Error::Corrupt(format!("unknown traversal finish tag {tag}"))),
        };
        let checksum = cursor.u64()?;
        cursor.end()?;
        let decoded = Self {
            name, generation, scope, bucket, root_head, root_pages, root_records,
            root_bytes, page, index, finished,
        };
        if decoded.checksum(seed) != checksum {
            return Err(Error::Corrupt("traversal token integrity mismatch".into()));
        }
        Ok(decoded)
    }
}

struct CursorReader {
    bytes: Vec<u8>,
    offset: usize,
}

impl CursorReader {
    fn new(bytes: Vec<u8>) -> Result<Self> {
        if bytes.len() < 4 {
            return Err(Error::Invalid("malformed traversal token".into()));
        }
        Ok(Self { bytes, offset: 0 })
    }

    fn take(&mut self, length: usize) -> Result<&[u8]> {
        let end = self.offset.checked_add(length)
            .ok_or_else(|| Error::Invalid("malformed traversal token".into()))?;
        let slice = self.bytes.get(self.offset..end)
            .ok_or_else(|| Error::Invalid("malformed traversal token".into()))?;
        self.offset = end;
        Ok(slice)
    }

    fn u8(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }

    fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap()))
    }

    fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }

    fn name(&mut self) -> Result<String> {
        let length = u32::from_le_bytes(self.take(4)?.try_into().unwrap()) as usize;
        let name = self.take(length)?;
        let name = String::from_utf8(name.to_vec())
            .map_err(|_| Error::Corrupt("invalid traversal name in token".into()))?;
        validate_label(&name)?;
        Ok(name)
    }

    fn end(self) -> Result<()> {
        if self.offset == self.bytes.len() {
            Ok(())
        } else {
            Err(Error::Invalid("malformed traversal token".into()))
        }
    }
}

fn hex_encode(bytes: &[u8]) -> String {
    const DIGITS: &[u8] = b"0123456789abcdef";
    let mut output = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        output.push(char::from(DIGITS[(byte >> 4) as usize]));
        output.push(char::from(DIGITS[(byte & 15) as usize]));
    }
    output
}

fn hex_decode(input: &str) -> Result<Vec<u8>> {
    let bytes = input.as_bytes();
    if bytes.len() % 2 != 0 {
        return Err(Error::Invalid("malformed traversal token".into()));
    }
    let digit = |byte: u8| char::from(byte).to_digit(16).map(|value| value as u8);
    let mut output = Vec::with_capacity(bytes.len() / 2);
    for pair in bytes.chunks_exact(2) {
        let (Some(left), Some(right)) = (digit(pair[0]), digit(pair[1])) else {
            return Err(Error::Invalid("malformed traversal token".into()));
        };
        output.push((left << 4) | right);
    }
    Ok(output)
}

impl Engine {
    /// Open a traversal pinned to the selected view. The traversal retains the
    /// view's directory and pages until it is closed.
    pub fn open_traversal(
        &mut self,
        name: String,
        view: View,
        bucket: Option<u32>,
        fault: Fault,
    ) -> Result<TraversalCursor> {
        validate_label(&name)?;
        let (generation, directory) = self.catalog.resolve(&view)?;
        if let Some(bucket) = bucket
            && bucket >= directory.count()
        {
            return Err(Error::Missing(format!(
                "bucket {bucket} does not exist in layout {}", directory.layout
            )));
        }
        self.catalog.validate_traversal(&name, generation, bucket)?;
        self.commit(Event::TraverseOpen { name: name.clone(), generation, bucket }, fault)?;
        let end_bucket = bucket.map_or(directory.count(), |bucket| bucket + 1);
        // Anchor at the first non-empty chain in scope; an empty scope is done.
        match self.next_chain(&directory, bucket.unwrap_or(0), end_bucket)? {
            Some((start_bucket, root)) => Ok(TraversalCursor {
                name,
                generation,
                scope: bucket,
                bucket: start_bucket,
                root_head: root.head,
                root_pages: root.pages,
                root_records: root.records,
                root_bytes: root.bytes,
                page: root.head,
                index: 0,
                finished: false,
            }),
            None => Ok(TraversalCursor {
                name,
                generation,
                scope: bucket,
                bucket: bucket.unwrap_or(0),
                root_head: 0,
                root_pages: 0,
                root_records: 0,
                root_bytes: 0,
                page: 0,
                index: 0,
                finished: true,
            }),
        }
    }

    pub fn close_traversal(&mut self, name: String, fault: Fault) -> Result<()> {
        validate_label(&name)?;
        if self.catalog.traversal(&name).is_none() {
            return Err(Error::Missing(format!("traversal {name} is not open")));
        }
        self.commit(Event::TraverseClose { name }, fault)
    }

    pub fn traversals(&self) -> Vec<(String, Traversal)> {
        self.catalog.traversals()
            .map(|(name, traversal)| (name.to_owned(), traversal.clone()))
            .collect()
    }

    /// Read up to `limit` rows starting at the cursor. The returned cursor
    /// resumes exactly after the last returned row, so every key of the
    /// frozen snapshot is delivered exactly once.
    pub fn read_traversal(&self, token: &str, limit: usize) -> Result<TraversalBatch> {
        if limit == 0 || limit > MAX_TRAVERSE_BATCH {
            return Err(Error::Invalid(format!(
                "traversal batch limit must be between 1 and {MAX_TRAVERSE_BATCH} rows"
            )));
        }
        let mut cursor = TraversalCursor::decode(token, self.catalog.current().seed)?;
        let traversal = self.catalog.traversal(&cursor.name)
            .ok_or_else(|| Error::Missing(format!("traversal {} is not open", cursor.name)))?
            .clone();
        if traversal.generation != cursor.generation || traversal.bucket != cursor.scope {
            return Err(Error::Conflict("traversal token does not match the open traversal".into()));
        }
        let (_, directory) = self.catalog.resolve(&View::Generation(cursor.generation))?;
        if directory.seed != self.catalog.current().seed {
            return Err(Error::Corrupt("traversal token belongs to a different store".into()));
        }
        let end_bucket = cursor.scope.map_or(directory.count(), |bucket| bucket + 1);
        if cursor.bucket >= end_bucket || cursor.scope.is_some_and(|scope| cursor.bucket != scope) {
            return Err(Error::Corrupt("traversal token points outside its scope".into()));
        }

        let mut rows = Vec::new();
        let mut read = IoCount::default();
        if cursor.finished {
            return Ok(TraversalBatch {
                name: cursor.name.clone(),
                generation: cursor.generation,
                rows,
                next: cursor,
                done: true,
                read,
            });
        }

        let mut current_bucket = cursor.bucket;
        let mut current_root = self.anchor_root(&directory, &cursor)?;
        let mut current_page_id = cursor.page;
        let mut index_in_page = cursor.index;
        let mut last_key: Option<Vec<u8>> = None;
        let mut done = false;

        while rows.len() < limit {
            if current_page_id == 0 {
                // Finished the current bucket chain; move to the next non-empty one.
                match self.next_chain(&directory, current_bucket + 1, end_bucket)? {
                    Some((next_bucket, next_root)) => {
                        current_bucket = next_bucket;
                        current_root = next_root;
                        current_page_id = current_root.head;
                        index_in_page = 0;
                        last_key = None;
                    }
                    None => {
                        done = true;
                        break;
                    }
                }
                continue;
            }
            let (page, bytes) = self.pages.read_page(current_page_id)?;
            read.add(IoCount { pages: 1, bytes });
            if page.id != current_page_id {
                return Err(Error::Corrupt(format!("page {current_page_id} claims to be {}", page.id)));
            }
            if page.born > cursor.generation {
                return Err(Error::Corrupt(format!(
                    "generation {} refers to newer page {}", cursor.generation, page.id
                )));
            }
            if last_key.as_ref().is_some_and(|key| key >= &page.records[0].key) {
                return Err(Error::Corrupt(format!("out-of-order chain at page {}", page.id)));
            }
            if index_in_page as usize >= page.records.len() {
                return Err(Error::Corrupt("traversal token points past its page".into()));
            }
            let start = index_in_page as usize;
            let available = page.records.len() - start;
            let take = available.min(limit - rows.len());
            for record in &page.records[start..start + take] {
                if directory.route(&record.key) != current_bucket {
                    return Err(Error::Corrupt(format!(
                        "page {} has a key routed outside bucket {}", page.id, current_bucket
                    )));
                }
                rows.push(TraversalRow {
                    bucket: current_bucket,
                    page: page.id,
                    record: record.clone(),
                });
                last_key = Some(record.key.clone());
            }
            index_in_page = (start + take) as u32;
            if (index_in_page as usize) < page.records.len() {
                // Limit reached inside this page: stay on the page and keep the index.
                break;
            }
            // Page fully consumed: follow the chain link.
            index_in_page = 0;
            current_page_id = page.next;
        }

        if done {
            cursor.finished = true;
            cursor.page = 0;
            cursor.index = 0;
        } else if current_page_id == 0 {
            // The batch ended exactly on a bucket boundary. Skip any empty
            // buckets and anchor the cursor at the next non-empty chain so a
            // resumption token never holds page == 0 while still unfinished.
            match self.next_chain(&directory, current_bucket + 1, end_bucket)? {
                Some((next_bucket, next_root)) => {
                    cursor.bucket = next_bucket;
                    cursor.root_head = next_root.head;
                    cursor.root_pages = next_root.pages;
                    cursor.root_records = next_root.records;
                    cursor.root_bytes = next_root.bytes;
                    cursor.page = next_root.head;
                    cursor.index = 0;
                }
                None => {
                    cursor.finished = true;
                    cursor.page = 0;
                    cursor.index = 0;
                    done = true;
                }
            }
        } else {
            // Keep the invariant: root_* describes the bucket named by `bucket`.
            cursor.bucket = current_bucket;
            cursor.root_head = current_root.head;
            cursor.root_pages = current_root.pages;
            cursor.root_records = current_root.records;
            cursor.root_bytes = current_root.bytes;
            cursor.page = current_page_id;
            cursor.index = index_in_page;
        }
        Ok(TraversalBatch {
            name: cursor.name.clone(),
            generation: cursor.generation,
            rows,
            next: cursor,
            done,
            read,
        })
    }

    /// Find the first non-empty bucket chain at or after `from` and below
    /// `end_bucket` in the frozen directory.
    fn next_chain(
        &self,
        directory: &crate::directory::Directory,
        from: u32,
        end_bucket: u32,
    ) -> Result<Option<(u32, BucketRef)>> {
        for bucket in from..end_bucket {
            let root = directory.root(bucket)?;
            if root.head != 0 {
                return Ok(Some((bucket, root)));
            }
        }
        Ok(None)
    }

    /// Resolve and validate the bucket root backing the cursor position.
    ///
    /// The cursor's root snapshot must match the retained directory for its
    /// bucket. A resumed page normally sits in the middle of the chain (chain
    /// page ids decrease toward the tail), so membership is proven by the
    /// forward walk rather than by comparing against the head id.
    fn anchor_root(
        &self,
        directory: &crate::directory::Directory,
        cursor: &TraversalCursor,
    ) -> Result<BucketRef> {
        let root = directory.root(cursor.bucket)?;
        if root.head != cursor.root_head
            || root.pages != cursor.root_pages
            || root.records != cursor.root_records
            || root.bytes != cursor.root_bytes
        {
            return Err(Error::Corrupt("traversal root no longer matches the retained directory".into()));
        }
        if cursor.page == 0 || cursor.page > root.head {
            return Err(Error::Corrupt("traversal token points outside its bucket chain".into()));
        }
        Ok(root)
    }
}
