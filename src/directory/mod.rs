use crate::journal::codec::{Decoder, Encoder};
use crate::{Error, MAX_KEY, Result};
use std::collections::BTreeSet;

pub const MIN_BUCKETS: u32 = 2;
pub const MAX_BUCKETS: u32 = 1 << 20;

/// A point-lookup hint for one physical page of an overflow chain.
///
/// Pages are immutable and hold a sorted, disjoint key range. The root keeps
/// one hint per page so a point read can binary-search the chain in memory and
/// touch at most the single candidate page.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PageHint {
    pub page: u64,
    pub min_key: Vec<u8>,
    pub max_key: Vec<u8>,
}

impl PageHint {
    pub fn new(page: u64, min_key: Vec<u8>, max_key: Vec<u8>) -> Result<Self> {
        let hint = Self { page, min_key, max_key };
        hint.validate()?;
        Ok(hint)
    }

    pub fn validate(&self) -> Result<()> {
        if self.page == 0
            || self.min_key.is_empty()
            || self.max_key.is_empty()
            || self.min_key.len() > MAX_KEY
            || self.max_key.len() > MAX_KEY
            || self.min_key > self.max_key
        {
            return Err(Error::Corrupt("invalid page range hint".into()));
        }
        Ok(())
    }

    pub(crate) fn encode(&self, encoder: &mut Encoder) -> Result<()> {
        encoder.u64(self.page);
        encoder.sized(&self.min_key)?;
        encoder.sized(&self.max_key)
    }

    pub(crate) fn decode(decoder: &mut Decoder<'_>) -> Result<Self> {
        let hint = Self {
            page: decoder.u64()?,
            min_key: decoder.sized(MAX_KEY)?,
            max_key: decoder.sized(MAX_KEY)?,
        };
        hint.validate()?;
        Ok(hint)
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct BucketRef {
    pub head: u64,
    pub pages: u32,
    pub records: u64,
    pub bytes: u64,
    /// One range hint per physical page, ordered from head to chain tail.
    pub index: Vec<PageHint>,
}

impl BucketRef {
    pub(crate) fn encode(&self, encoder: &mut Encoder) -> Result<()> {
        encoder.u64(self.head);
        encoder.u32(self.pages);
        encoder.u64(self.records);
        encoder.u64(self.bytes);
        encoder.count(self.index.len())?;
        for hint in &self.index {
            hint.encode(encoder)?;
        }
        Ok(())
    }

    pub(crate) fn decode(decoder: &mut Decoder<'_>) -> Result<Self> {
        let root = Self {
            head: decoder.u64()?,
            pages: decoder.u32()?,
            records: decoder.u64()?,
            bytes: decoder.u64()?,
            index: (0..decoder.count(MAX_BUCKETS as usize)?)
                .map(|_| PageHint::decode(decoder))
                .collect::<Result<Vec<_>>>()?,
        };
        root.validate()?;
        Ok(root)
    }

    pub fn validate(&self) -> Result<()> {
        if (self.head == 0) != (self.pages == 0)
            || (self.head == 0) != (self.records == 0)
            || (self.head == 0) != (self.bytes == 0)
            || u64::from(self.pages) > self.records
        {
            return Err(Error::Corrupt("inconsistent bucket root counts".into()));
        }
        if self.index.len() != self.pages as usize {
            return Err(Error::Corrupt("bucket index does not match its page count".into()));
        }
        if self.index.is_empty() {
            return Ok(());
        }
        if self.index[0].page != self.head {
            return Err(Error::Corrupt("bucket index does not start at the head page".into()));
        }
        for pair in self.index.windows(2) {
            if pair[0].page <= pair[1].page || pair[0].max_key >= pair[1].min_key {
                return Err(Error::Corrupt("bucket index hints are out of chain order".into()));
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Directory {
    pub layout: u64,
    pub seed: u64,
    pub base: u32,
    pub cursor: u32,
    pub roots: Vec<BucketRef>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Shape {
    Stable,
    Split { source: u32, new_bucket: u32 },
    Merge { survivor: u32, retired: u32 },
}

impl Directory {
    pub fn initial(seed: u64) -> Self {
        Self {
            layout: 0,
            seed,
            base: MIN_BUCKETS,
            cursor: 0,
            roots: vec![BucketRef::default(); MIN_BUCKETS as usize],
        }
    }

    pub fn count(&self) -> u32 {
        self.base + self.cursor
    }

    pub fn hash(&self, key: &[u8]) -> u64 {
        hash(self.seed, key)
    }

    pub fn route_hash(&self, hash: u64) -> u32 {
        let low = hash as u32;
        let bucket = low & (self.base - 1);
        if bucket < self.cursor {
            low & ((self.base << 1) - 1)
        } else {
            bucket
        }
    }

    pub fn route(&self, key: &[u8]) -> u32 {
        self.route_hash(self.hash(key))
    }

    pub fn root(&self, bucket: u32) -> Result<BucketRef> {
        self.roots.get(bucket as usize).cloned()
            .ok_or_else(|| Error::Missing(format!("bucket {bucket} does not exist in layout {}", self.layout)))
    }

    pub fn root_ids(&self) -> impl Iterator<Item = (u32, BucketRef)> + '_ {
        self.roots.iter().cloned().enumerate().map(|(id, root)| (id as u32, root))
    }

    pub fn replace(&mut self, bucket: u32, root: BucketRef) -> Result<()> {
        root.validate()?;
        let saved = self.roots.get_mut(bucket as usize)
            .ok_or_else(|| Error::Corrupt(format!("directory update targets unavailable bucket {bucket}")))?;
        *saved = root;
        Ok(())
    }

    pub fn next_split(&self) -> Result<Shape> {
        if self.count() == MAX_BUCKETS {
            return Err(Error::Conflict("maximum bucket count reached".into()));
        }
        Ok(Shape::Split { source: self.cursor, new_bucket: self.count() })
    }

    pub fn next_merge(&self) -> Result<Shape> {
        if self.count() == MIN_BUCKETS {
            return Err(Error::Conflict("already at minimum bucket count".into()));
        }
        let survivor = if self.cursor > 0 {
            self.cursor - 1
        } else {
            (self.base >> 1) - 1
        };
        Ok(Shape::Merge { survivor, retired: self.count() - 1 })
    }

    pub fn reshape(&mut self, shape: Shape) -> Result<()> {
        match shape {
            Shape::Stable => return Ok(()),
            Shape::Split { .. } if shape == self.next_split()? => {
                self.roots.push(BucketRef::default());
                self.cursor += 1;
                if self.cursor == self.base {
                    self.base <<= 1;
                    self.cursor = 0;
                }
            }
            Shape::Merge { .. } if shape == self.next_merge()? => {
                self.roots.pop();
                if self.cursor == 0 {
                    self.base >>= 1;
                    self.cursor = self.base - 1;
                } else {
                    self.cursor -= 1;
                }
            }
            _ => return Err(Error::Corrupt("directory transition refers to the wrong partner".into())),
        }
        self.layout = self.layout.checked_add(1)
            .ok_or_else(|| Error::Conflict("layout generation exhausted".into()))?;
        Ok(())
    }

    pub fn validate(&self) -> Result<()> {
        if !self.base.is_power_of_two()
            || !(MIN_BUCKETS..=MAX_BUCKETS).contains(&self.base)
            || self.cursor >= self.base
            || self.count() > MAX_BUCKETS
            || self.roots.len() != self.count() as usize
        {
            return Err(Error::Corrupt("invalid linear hash directory".into()));
        }
        let mut heads = BTreeSet::new();
        for root in &self.roots {
            root.validate()?;
            if root.head != 0 && !heads.insert(root.head) {
                return Err(Error::Corrupt(format!("shared head {} inside one directory", root.head)));
            }
        }
        Ok(())
    }

    pub(crate) fn encode(&self, encoder: &mut Encoder) -> Result<()> {
        encoder.u64(self.layout);
        encoder.u64(self.seed);
        encoder.u32(self.base);
        encoder.u32(self.cursor);
        encoder.count(self.roots.len())?;
        for root in &self.roots {
            root.encode(encoder)?;
        }
        Ok(())
    }

    pub(crate) fn decode(decoder: &mut Decoder<'_>) -> Result<Self> {
        let layout = decoder.u64()?;
        let seed = decoder.u64()?;
        let base = decoder.u32()?;
        let cursor = decoder.u32()?;
        let size = decoder.count(MAX_BUCKETS as usize)?;
        let mut roots = Vec::new();
        for _ in 0..size {
            roots.push(BucketRef::decode(decoder)?);
        }
        let directory = Self { layout, seed, base, cursor, roots };
        directory.validate()?;
        Ok(directory)
    }
}

impl Shape {
    pub fn participants(self) -> Option<(u32, u32)> {
        match self {
            Self::Stable => None,
            Self::Split { source, new_bucket } => Some((source, new_bucket)),
            Self::Merge { survivor, retired } => Some((survivor, retired)),
        }
    }

    pub(crate) fn encode(self, encoder: &mut Encoder) {
        match self {
            Self::Stable => encoder.u8(0),
            Self::Split { source, new_bucket } => {
                encoder.u8(1);
                encoder.u32(source);
                encoder.u32(new_bucket);
            }
            Self::Merge { survivor, retired } => {
                encoder.u8(2);
                encoder.u32(survivor);
                encoder.u32(retired);
            }
        }
    }

    pub(crate) fn decode(decoder: &mut Decoder<'_>) -> Result<Self> {
        match decoder.u8()? {
            0 => Ok(Self::Stable),
            1 => Ok(Self::Split { source: decoder.u32()?, new_bucket: decoder.u32()? }),
            2 => Ok(Self::Merge { survivor: decoder.u32()?, retired: decoder.u32()? }),
            kind => Err(Error::Corrupt(format!("unknown directory change {kind}"))),
        }
    }
}

pub fn hash(seed: u64, key: &[u8]) -> u64 {
    let mut result = seed ^ 0xcbf29ce484222325;
    for byte in key {
        result ^= u64::from(*byte);
        result = result.wrapping_mul(0x100000001b3);
    }
    result ^= result >> 32;
    result = result.wrapping_mul(0xd6e8feb86659fd93);
    result ^ (result >> 32)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hint(page: u64, min_key: &[u8], max_key: &[u8]) -> PageHint {
        PageHint::new(page, min_key.to_vec(), max_key.to_vec()).unwrap()
    }

    fn root(index: Vec<PageHint>) -> BucketRef {
        let pages = index.len() as u32;
        BucketRef {
            head: index.first().map(|entry| entry.page).unwrap_or(0),
            pages,
            records: pages as u64,
            bytes: pages as u64,
            index,
        }
    }

    #[test]
    fn empty_and_well_formed_roots_validate() {
        BucketRef::default().validate().unwrap();
        root(vec![hint(3, b"a", b"m"), hint(2, b"n", b"z")]).validate().unwrap();
    }

    #[test]
    fn index_length_must_match_page_count() {
        let mut bad = root(vec![hint(3, b"a", b"z")]);
        bad.pages = 2;
        assert!(bad.validate().is_err());
        let mut bad = root(vec![hint(3, b"a", b"z")]);
        bad.index = Vec::new();
        assert!(bad.validate().is_err());
    }

    #[test]
    fn index_must_start_at_head_and_follow_the_chain() {
        // First hint is not the head page.
        let bad = BucketRef {
            head: 9,
            pages: 1,
            records: 1,
            bytes: 1,
            index: vec![hint(8, b"a", b"z")],
        };
        assert!(bad.validate().is_err());
        // Page ids must decrease along the chain.
        assert!(root(vec![hint(2, b"a", b"m"), hint(3, b"n", b"z")]).validate().is_err());
        // Key ranges must not overlap and must be ordered.
        assert!(root(vec![hint(3, b"a", b"n"), hint(2, b"m", b"z")]).validate().is_err());
        assert!(root(vec![hint(3, b"a", b"n"), hint(2, b"n", b"z")]).validate().is_err());
    }

    #[test]
    fn malformed_hints_are_rejected() {
        assert!(PageHint::new(0, b"a".to_vec(), b"z".to_vec()).is_err());
        assert!(PageHint::new(1, Vec::new(), b"z".to_vec()).is_err());
        assert!(PageHint::new(1, b"z".to_vec(), b"a".to_vec()).is_err());
    }
}
