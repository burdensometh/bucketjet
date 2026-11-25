use crate::directory::hash;
use crate::journal::codec::{Decoder, Encoder, frame, unframe};
use crate::{Error, MAX_KEY, MAX_VALUE, Result, validate_key};

pub const MAGIC: [u8; 4] = *b"BJP1";
pub const PAGE_TARGET: usize = 4096;
pub const MAX_FILE_BYTES: usize = MAX_KEY + MAX_VALUE + PAGE_TARGET;
const MAX_RECORDS: usize = PAGE_TARGET / 17;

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
    pub records: Vec<Record>,
}

impl Page {
    pub fn wrap(self) -> Result<Vec<u8>> {
        self.validate()?;
        let mut payload = Encoder::default();
        payload.u64(self.id);
        payload.u64(self.next);
        payload.u64(self.born);
        payload.count(self.records.len())?;
        for record in &self.records {
            record.encode(&mut payload)?;
        }
        frame(MAGIC, &payload.finish())
    }

    pub fn read(bytes: &[u8]) -> Result<Self> {
        let mut decoder = Decoder::new(unframe(MAGIC, bytes)?);
        let id = decoder.u64()?;
        let next = decoder.u64()?;
        let born = decoder.u64()?;
        let count = decoder.count(MAX_RECORDS)?;
        let mut records = Vec::new();
        for _ in 0..count {
            records.push(Record::decode(&mut decoder)?);
        }
        decoder.end()?;
        let page = Self { id, next, born, records };
        page.validate()?;
        Ok(page)
    }

    fn validate(&self) -> Result<()> {
        if self.id == 0 || self.born == 0 || self.next >= self.id || self.records.is_empty() {
            return Err(Error::Corrupt("invalid page identity or chain link".into()));
        }
        if self.records.iter().any(|record| record.revision > self.born) {
            return Err(Error::Corrupt("record is newer than its containing page".into()));
        }
        if self.records.windows(2).any(|pair| pair[0].key >= pair[1].key) {
            return Err(Error::Corrupt("records within page are out of order".into()));
        }
        Ok(())
    }
}
