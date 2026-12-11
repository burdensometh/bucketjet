use crate::directory::hash;
use crate::journal::codec::{Decoder, Encoder, frame, unframe};
use crate::{Error, MAX_KEY, MAX_VALUE, Result, validate_key};

pub const LEAF_MAGIC: [u8; 4] = *b"BJP1";
pub const MANIFEST_MAGIC: [u8; 4] = *b"BJP2";
pub const PAGE_TARGET: usize = 4096;
pub const MAX_FILE_BYTES: usize = MAX_KEY + MAX_VALUE + PAGE_TARGET;
const MAX_RECORDS: usize = PAGE_TARGET / 17;
/// A manifest entry is one 64-bit leaf page identity.
pub const MANIFEST_TARGET: usize = PAGE_TARGET / 8;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PageKind {
    Leaf,
    Manifest,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Record {
    pub key: Vec<u8>,
    pub value: Vec<u8>,
    pub revision: u64,
}

impl Record {
    pub fn new(key: Vec<u8>, value: Vec<u8>, revision: u64) -> Result<Self> {
        validate_key(&key)?;
        if value.len() > MAX_VALUE {
            return Err(Error::Invalid(format!("value exceeds {MAX_VALUE} bytes")));
        }
        Ok(Self { key, value, revision })
    }

    pub fn encoded_len(&self) -> usize {
        16 + self.key.len() + self.value.len()
    }

    pub fn digest(&self, seed: u64) -> u64 {
        let value_hash = hash(seed ^ self.revision, &self.value);
        hash(value_hash, &self.key)
    }

    fn encode(&self, encoder: &mut Encoder) -> Result<()> {
        encoder.u64(self.revision);
        encoder.sized(&self.key)?;
        encoder.sized(&self.value)
    }

    fn decode(decoder: &mut Decoder<'_>) -> Result<Self> {
        let revision = decoder.u64()?;
        let key = decoder.sized(MAX_KEY)?;
        let value = decoder.sized(MAX_VALUE)?;
        if key.is_empty() || revision == 0 {
            return Err(Error::Corrupt("invalid page record".into()));
        }
        Ok(Self { key, value, revision })
    }
}

#[derive(Debug)]
pub struct Page {
    pub id: u64,
    pub next: u64,
    pub born: u64,
    pub kind: PageKind,
    pub records: Vec<Record>,
    /// Manifest pages only: ordered leaf page identities.
    pub entries: Vec<u64>,
}

impl Page {
    pub fn leaf(id: u64, next: u64, born: u64, records: Vec<Record>) -> Self {
        Self { id, next, born, kind: PageKind::Leaf, records, entries: Vec::new() }
    }

    pub fn manifest(id: u64, next: u64, born: u64, entries: Vec<u64>) -> Self {
        Self { id, next, born, kind: PageKind::Manifest, records: Vec::new(), entries }
    }

    pub fn is_manifest(&self) -> bool {
        self.kind == PageKind::Manifest
    }

    pub fn wrap(self) -> Result<Vec<u8>> {
        self.validate()?;
        let mut payload = Encoder::default();
        payload.u64(self.id);
        payload.u64(self.next);
        payload.u64(self.born);
        match self.kind {
            // BJP1 keeps its original byte layout with no kind tag so existing
            // stores remain readable.
            PageKind::Leaf => {
                payload.count(self.records.len())?;
                for record in &self.records {
                    record.encode(&mut payload)?;
                }
                frame(LEAF_MAGIC, &payload.finish())
            }
            // BJP2 introduces a kind tag ahead of its manifest entries.
            PageKind::Manifest => {
                payload.u8(MANIFEST_MAGIC[3]);
                payload.count(self.entries.len())?;
                for entry in &self.entries {
                    payload.u64(*entry);
                }
                frame(MANIFEST_MAGIC, &payload.finish())
            }
        }
    }

    /// Reads a page, accepting either a leaf (BJP1) or a manifest (BJP2) file.
    pub fn read_any(bytes: &[u8]) -> Result<Self> {
        if bytes.len() < 4 {
            return Err(Error::Corrupt("page file is shorter than its frame header".into()));
        }
        let magic: [u8; 4] = bytes[..4].try_into().unwrap();
        match magic {
            LEAF_MAGIC => Self::read_leaf(bytes),
            MANIFEST_MAGIC => Self::read_manifest(bytes),
            _ => Err(Error::Corrupt("unrecognized page magic".into())),
        }
    }

    fn read_leaf(bytes: &[u8]) -> Result<Self> {
        let mut decoder = Decoder::new(unframe(LEAF_MAGIC, bytes)?);
        let id = decoder.u64()?;
        let next = decoder.u64()?;
        let born = decoder.u64()?;
        let count = decoder.count(MAX_RECORDS)?;
        let mut records = Vec::new();
        for _ in 0..count {
            records.push(Record::decode(&mut decoder)?);
        }
        decoder.end()?;
        let page = Self::leaf(id, next, born, records);
        page.validate()?;
        Ok(page)
    }

    fn read_manifest(bytes: &[u8]) -> Result<Self> {
        let mut decoder = Decoder::new(unframe(MANIFEST_MAGIC, bytes)?);
        let id = decoder.u64()?;
        let next = decoder.u64()?;
        let born = decoder.u64()?;
        let tag = decoder.u8()?;
        if tag != MANIFEST_MAGIC[3] {
            return Err(Error::Corrupt("manifest kind tag does not match its file magic".into()));
        }
        let count = decoder.count(MANIFEST_TARGET)?;
        let mut entries = Vec::new();
        for _ in 0..count {
            entries.push(decoder.u64()?);
        }
        decoder.end()?;
        let page = Self::manifest(id, next, born, entries);
        page.validate()?;
        Ok(page)
    }

    fn validate(&self) -> Result<()> {
        if self.id == 0 || self.born == 0 || self.next >= self.id {
            return Err(Error::Corrupt("invalid page identity or chain link".into()));
        }
        match self.kind {
            PageKind::Leaf => {
                if self.records.is_empty() {
                    return Err(Error::Corrupt("leaf page carries no records".into()));
                }
                if self.records.iter().any(|record| record.revision > self.born) {
                    return Err(Error::Corrupt("record is newer than its containing page".into()));
                }
                if self.records.windows(2).any(|pair| pair[0].key >= pair[1].key) {
                    return Err(Error::Corrupt("records within page are out of order".into()));
                }
            }
            PageKind::Manifest => {
                if self.entries.is_empty() {
                    return Err(Error::Corrupt("manifest page carries no leaf entries".into()));
                }
                let mut seen = std::collections::BTreeSet::new();
                for entry in &self.entries {
                    if *entry == 0 || *entry >= self.id || !seen.insert(*entry) {
                        return Err(Error::Corrupt("invalid or repeated manifest leaf entry".into()));
                    }
                }
            }
        }
        Ok(())
    }
}
