use super::codec::{Decoder, Encoder};
use crate::directory::{BucketRef, MAX_BUCKETS, Shape};
use crate::snapshot::Meter;
use crate::{Error, MAX_BATCH, MAX_KEY, MAX_LABEL, MAX_VALUE, Result, validate_key, validate_label};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Effect {
    pub key: Vec<u8>,
    pub previous: Option<u64>,
    pub value: Option<Vec<u8>>,
}

impl Effect {
    pub fn validate(&self, generation: u64) -> Result<()> {
        validate_key(&self.key)?;
        if self.previous.is_some_and(|revision| revision == 0 || revision >= generation)
            || self.value.as_ref().is_some_and(|value| value.len() > MAX_VALUE)
        {
            return Err(Error::Corrupt("invalid logical effect".into()));
        }
        Ok(())
    }

    fn encode(&self, encoder: &mut Encoder) -> Result<()> {
        encoder.sized(&self.key)?;
        encoder.u64(self.previous.unwrap_or(0));
        match &self.value {
            Some(value) => {
                encoder.u8(1);
                encoder.sized(value)?;
            }
            None => encoder.u8(0),
        }
        Ok(())
    }

    fn decode(decoder: &mut Decoder<'_>) -> Result<Self> {
        let key = decoder.sized(MAX_KEY)?;
        let revision = decoder.u64()?;
        let previous = (revision != 0).then_some(revision);
        let value = match decoder.u8()? {
            0 => None,
            1 => Some(decoder.sized(MAX_VALUE)?),
            tag => return Err(Error::Corrupt(format!("unknown value tag {tag}"))),
        };
        Ok(Self { key, previous, value })
    }
}

#[derive(Clone, Debug)]
pub struct Transaction {
    pub generation: u64,
    pub prior_layout: u64,
    pub label: String,
    pub shape: Shape,
    pub updates: Vec<(u32, BucketRef)>,
    pub effects: Vec<Effect>,
    pub meter: Meter,
}

impl Transaction {
    pub fn validate_shape(&self) -> Result<()> {
        validate_label(&self.label)?;
        match self.shape {
            Shape::Stable if !self.effects.is_empty() && !self.updates.is_empty() => {}
            Shape::Split { source, new_bucket }
                if self.effects.is_empty() && self.updates.len() == 2
                    && self.updates[0].0 == source && self.updates[1].0 == new_bucket => {}
            Shape::Merge { survivor, .. }
                if self.effects.is_empty() && self.updates.len() == 1
                    && self.updates[0].0 == survivor => {}
            _ => return Err(Error::Corrupt("commit does not match its transaction shape".into())),
        }
        if self.effects.windows(2).any(|pair| pair[0].key >= pair[1].key) {
            return Err(Error::Corrupt("transaction effect keys are duplicated or unsorted".into()));
        }
        for effect in &self.effects {
            effect.validate(self.generation)?;
        }
        Ok(())
    }

    pub(crate) fn encode(&self, encoder: &mut Encoder) -> Result<()> {
        self.validate_shape()?;
        encoder.u64(self.generation);
        encoder.u64(self.prior_layout);
        encoder.sized(self.label.as_bytes())?;
        self.shape.encode(encoder);
        encoder.count(self.updates.len())?;
        for (bucket, root) in &self.updates {
            encoder.u32(*bucket);
            root.encode(encoder);
        }
        encoder.count(self.effects.len())?;
        for effect in &self.effects {
            effect.encode(encoder)?;
        }
        self.meter.encode(encoder);
        Ok(())
    }

    pub(crate) fn decode(decoder: &mut Decoder<'_>) -> Result<Self> {
        let generation = decoder.u64()?;
        let prior_layout = decoder.u64()?;
        let label = decoder.string(MAX_LABEL)?;
        let shape = Shape::decode(decoder)?;
        let count = decoder.count(MAX_BUCKETS as usize)?;
        let mut updates = Vec::new();
        for _ in 0..count {
            updates.push((decoder.u32()?, BucketRef::decode(decoder)?));
        }
        let count = decoder.count(MAX_BATCH)?;
        let mut effects = Vec::new();
        for _ in 0..count {
            effects.push(Effect::decode(decoder)?);
        }
        let meter = Meter::decode(decoder)?;
        let transaction = Self { generation, prior_layout, label, shape, updates, effects, meter };
        transaction.validate_shape()?;
        Ok(transaction)
    }
}

pub enum Event {
    Commit(Transaction),
    Pin { name: String, generation: u64 },
    Unpin { name: String },
    Trim { cutoff: u64 },
    TraverseOpen { name: String, generation: u64, bucket: Option<u32> },
    TraverseClose { name: String },
}

impl Event {
    pub fn encode(&self, serial: u64) -> Result<Vec<u8>> {
        let mut encoder = Encoder::default();
        encoder.u64(serial);
        match self {
            Self::Commit(commit) => {
                encoder.u8(0);
                commit.encode(&mut encoder)?;
            }
            Self::Pin { name, generation } => {
                encoder.u8(1);
                encoder.sized(name.as_bytes())?;
                encoder.u64(*generation);
            }
            Self::Unpin { name } => {
                encoder.u8(2);
                encoder.sized(name.as_bytes())?;
            }
            Self::Trim { cutoff } => {
                encoder.u8(3);
                encoder.u64(*cutoff);
            }
            Self::TraverseOpen { name, generation, bucket } => {
                encoder.u8(4);
                encoder.sized(name.as_bytes())?;
                encoder.u64(*generation);
                match bucket {
                    Some(bucket) => {
                        encoder.u8(1);
                        encoder.u32(*bucket);
                    }
                    None => encoder.u8(0),
                }
            }
            Self::TraverseClose { name } => {
                encoder.u8(5);
                encoder.sized(name.as_bytes())?;
            }
        }
        Ok(encoder.finish())
    }

    pub fn decode(payload: &[u8]) -> Result<(u64, Self)> {
        let mut decoder = Decoder::new(payload);
        let serial = decoder.u64()?;
        let event = match decoder.u8()? {
            0 => Self::Commit(Transaction::decode(&mut decoder)?),
            1 => Self::Pin { name: decoder.string(MAX_LABEL)?, generation: decoder.u64()? },
            2 => Self::Unpin { name: decoder.string(MAX_LABEL)? },
            3 => Self::Trim { cutoff: decoder.u64()? },
            4 => {
                let name = decoder.string(MAX_LABEL)?;
                let generation = decoder.u64()?;
                let bucket = match decoder.u8()? {
                    0 => None,
                    1 => Some(decoder.u32()?),
                    tag => return Err(Error::Corrupt(format!("unknown traversal scope tag {tag}"))),
                };
                Self::TraverseOpen { name, generation, bucket }
            }
            5 => Self::TraverseClose { name: decoder.string(MAX_LABEL)? },
            tag => return Err(Error::Corrupt(format!("unknown journal event {tag}"))),
        };
        decoder.end()?;
        Ok((serial, event))
    }
}
