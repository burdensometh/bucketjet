use crate::{Error, Result};
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::Path;

pub const FRAME_HEADER: usize = 16;
pub const MAX_FRAME: usize = 256 * 1024 * 1024;

pub fn checksum(bytes: &[u8]) -> u64 {
    // An integrity check for torn writes and damaged files.
    let mut hash = 0xcbf29ce484222325u64;
    for byte in bytes {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    hash
}

#[derive(Default)]
pub struct Encoder {
    bytes: Vec<u8>,
}

impl Encoder {
    pub fn u8(&mut self, value: u8) {
        self.bytes.push(value);
    }

    pub fn u32(&mut self, value: u32) {
        self.bytes.extend_from_slice(&value.to_le_bytes());
    }

    pub fn u64(&mut self, value: u64) {
        self.bytes.extend_from_slice(&value.to_le_bytes());
    }

    pub fn sized(&mut self, bytes: &[u8]) -> Result<()> {
        self.count(bytes.len())?;
        self.bytes.extend_from_slice(bytes);
        Ok(())
    }

    pub fn count(&mut self, count: usize) -> Result<()> {
        let value = u32::try_from(count)
            .map_err(|_| Error::Invalid("encoded collection is too large".into()))?;
        self.u32(value);
        Ok(())
    }

    pub fn finish(self) -> Vec<u8> {
        self.bytes
    }
}

pub struct Decoder<'a> {
    bytes: &'a [u8],
}

impl<'a> Decoder<'a> {
    pub fn new(bytes: &'a [u8]) -> Self {
        Self { bytes }
    }

    fn bytes(&mut self, length: usize) -> Result<&'a [u8]> {
        let (front, remaining) = self.bytes.split_at_checked(length)
            .ok_or_else(|| Error::Corrupt("truncated payload".into()))?;
        self.bytes = remaining;
        Ok(front)
    }

    pub fn u8(&mut self) -> Result<u8> {
        Ok(self.bytes(1)?[0])
    }

    pub fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(self.bytes(4)?.try_into().unwrap()))
    }

    pub fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(self.bytes(8)?.try_into().unwrap()))
    }

    pub fn count(&mut self, limit: usize) -> Result<usize> {
        let count = self.u32()? as usize;
        if count > limit {
            return Err(Error::Corrupt(format!("encoded length {count} exceeds {limit}")));
        }
        Ok(count)
    }

    pub fn sized(&mut self, limit: usize) -> Result<Vec<u8>> {
        let count = self.count(limit)?;
        Ok(self.bytes(count)?.to_vec())
    }

    pub fn string(&mut self, limit: usize) -> Result<String> {
        String::from_utf8(self.sized(limit)?)
            .map_err(|_| Error::Corrupt("invalid text in payload".into()))
    }

    pub fn end(self) -> Result<()> {
        if self.bytes.is_empty() {
            Ok(())
        } else {
            Err(Error::Corrupt(format!("{} unexpected payload bytes", self.bytes.len())))
        }
    }
}

pub fn frame(magic: [u8; 4], payload: &[u8]) -> Result<Vec<u8>> {
    if payload.len() > MAX_FRAME {
        return Err(Error::Invalid(format!("frame exceeds {MAX_FRAME} bytes")));
    }
    let mut bytes = Vec::with_capacity(FRAME_HEADER + payload.len());
    bytes.extend_from_slice(&magic);
    bytes.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    bytes.extend_from_slice(&checksum(payload).to_le_bytes());
    bytes.extend_from_slice(payload);
    Ok(bytes)
}

pub struct Header {
    pub length: usize,
    checksum: u64,
}

impl Header {
    pub fn decode(magic: [u8; 4], bytes: &[u8]) -> Result<Self> {
        if bytes.len() != FRAME_HEADER || bytes[..4] != magic {
            return Err(Error::Corrupt("invalid frame header".into()));
        }
        let length = u32::from_le_bytes(bytes[4..8].try_into().unwrap()) as usize;
        if length > MAX_FRAME {
            return Err(Error::Corrupt(format!("encoded frame length {length} exceeds limit")));
        }
        let checksum = u64::from_le_bytes(bytes[8..16].try_into().unwrap());
        Ok(Self { length, checksum })
    }

    pub fn verify(&self, bytes: &[u8]) -> Result<()> {
        if self.length != bytes.len() || checksum(bytes) != self.checksum {
            return Err(Error::Corrupt("frame integrity mismatch".into()));
        }
        Ok(())
    }
}

pub fn unframe(magic: [u8; 4], bytes: &[u8]) -> Result<&[u8]> {
    let (header, payload) = bytes.split_at_checked(FRAME_HEADER)
        .ok_or_else(|| Error::Corrupt("truncated frame header".into()))?;
    let header = Header::decode(magic, header)?;
    header.verify(payload)?;
    Ok(payload)
}

pub fn sync_dir(path: &Path) -> Result<()> {
    #[cfg(unix)]
    File::open(path)?.sync_all()?;
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

pub fn replace_file(path: &Path, bytes: &[u8]) -> Result<()> {
    let temporary = path.with_extension("tmp");
    let mut file = OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .open(&temporary)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    drop(file);
    fs::rename(temporary, path)?;
    sync_dir(path.parent().ok_or_else(|| Error::Invalid("file has no parent".into()))?)
}
