pub mod codec;
pub mod event;

use crate::snapshot::Catalog;
use crate::{Error, Result};
use codec::{Decoder, Encoder, FRAME_HEADER, Header, MAX_FRAME, frame, replace_file, sync_dir, unframe};
use event::Event;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

const CHECKPOINT_MAGIC: [u8; 4] = *b"BJC2";
const WAL_MAGIC: [u8; 4] = *b"BJW2";
pub const CHECKPOINT_NAME: &str = "checkpoint.bjc";
pub const WAL_NAME: &str = "events.bjw";

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Fault {
    #[default]
    None,
    BeforeWal,
    PartialWal,
    AfterWal,
    AfterCheckpoint,
}

impl Fault {
    pub fn parse(mode: &str) -> Result<Self> {
        match mode {
            "none" => Ok(Self::None),
            "before-wal" => Ok(Self::BeforeWal),
            "partial-wal" => Ok(Self::PartialWal),
            "after-wal" => Ok(Self::AfterWal),
            "after-checkpoint" => Ok(Self::AfterCheckpoint),
            _ => Err(Error::Invalid(format!("unknown local stop point {mode}"))),
        }
    }

    fn stop(self, point: Self, serial: u64) {
        if self == point {
            eprintln!("BUCKETJET_STOP point={point:?} serial={serial}");
            std::process::exit(86);
        }
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct Recovery {
    pub checkpoint_serial: u64,
    pub records_applied: u64,
    pub records_covered: u64,
    pub bytes_discarded: u64,
}

pub struct Journal {
    root: PathBuf,
    log: File,
    _lock: File,
    poisoned: bool,
    pub recovery: Recovery,
}

impl Journal {
    pub fn create(root: &Path, seed: u64, target_records: u64) -> Result<()> {
        fs::create_dir_all(root)?;
        let _lock = Self::lock(root)?;
        if root.join(CHECKPOINT_NAME).exists() || root.join(WAL_NAME).exists() {
            return Err(Error::Conflict("storage already initialized".into()));
        }
        let catalog = Catalog::initial(seed, target_records)?;
        Self::write_checkpoint(root, &catalog)?;
        // A missing WAL is treated as an empty WAL, including interrupted initialization.
        OpenOptions::new().create_new(true).write(true).open(root.join(WAL_NAME))?
            .sync_all()?;
        sync_dir(root)?;
        Ok(())
    }

    fn lock(root: &Path) -> Result<File> {
        let lock = OpenOptions::new().create(true).truncate(false).write(true)
            .open(root.join("storage.lock"))?;
        lock.try_lock()
            .map_err(|error| Error::Busy(format!("cannot exclusively open {}: {error}", root.display())))?;
        Ok(lock)
    }

    pub fn open(root: &Path) -> Result<(Self, Catalog)> {
        let _lock = Self::lock(root)?;
        let mut catalog = Self::read_checkpoint(root)?;
        let mut log = OpenOptions::new().create(true).truncate(false).read(true).write(true)
            .open(root.join(WAL_NAME))?;
        sync_dir(root)?;
        let recovery = Self::replay(&mut log, &mut catalog)?;
        Ok((Self { root: root.to_path_buf(), log, _lock, poisoned: false, recovery }, catalog))
    }

    fn read_checkpoint(root: &Path) -> Result<Catalog> {
        let file = File::open(root.join(CHECKPOINT_NAME)).map_err(|error| {
            if error.kind() == io::ErrorKind::NotFound {
                Error::Missing("storage checkpoint is missing".into())
            } else {
                error.into()
            }
        })?;
        let mut bytes = Vec::new();
        file.take((MAX_FRAME + FRAME_HEADER + 1) as u64).read_to_end(&mut bytes)?;
        let mut decoder = Decoder::new(unframe(CHECKPOINT_MAGIC, &bytes)
            .map_err(|error| Error::Corrupt(format!("checkpoint: {error}")))?);
        let catalog = Catalog::decode(&mut decoder)?;
        decoder.end()?;
        Ok(catalog)
    }

    fn write_checkpoint(root: &Path, catalog: &Catalog) -> Result<u64> {
        let mut encoder = Encoder::default();
        catalog.encode(&mut encoder)?;
        let bytes = frame(CHECKPOINT_MAGIC, &encoder.finish())?;
        replace_file(&root.join(CHECKPOINT_NAME), &bytes)?;
        Ok(bytes.len() as u64)
    }

    fn replay(log: &mut File, catalog: &mut Catalog) -> Result<Recovery> {
        let mut recovery = Recovery { checkpoint_serial: catalog.serial, ..Recovery::default() };
        let total = log.metadata()?.len();
        let mut offset = 0;
        let mut prior_serial: Option<u64> = None;
        while offset < total {
            if total - offset < FRAME_HEADER as u64 {
                break;
            }
            let mut bytes = [0u8; FRAME_HEADER];
            log.read_exact(&mut bytes)?;
            let header = Header::decode(WAL_MAGIC, &bytes)
                .map_err(|error| Error::Corrupt(format!("WAL header at {offset}: {error}")))?;
            let end = offset + FRAME_HEADER as u64 + header.length as u64;
            if end > total {
                break;
            }
            let mut payload = vec![0; header.length];
            log.read_exact(&mut payload)?;
            header.verify(&payload)
                .map_err(|error| Error::Corrupt(format!("WAL payload at {offset}: {error}")))?;
            let (serial, event) = Event::decode(&payload)?;
            if serial == 0 || prior_serial.is_some_and(|prior| prior.checked_add(1) != Some(serial)) {
                return Err(Error::Corrupt(format!("WAL serial {serial} out of order at {offset}")));
            }
            if serial > recovery.checkpoint_serial {
                catalog.apply(serial, event)?;
                recovery.records_applied += 1;
            } else {
                recovery.records_covered += 1;
            }
            prior_serial = Some(serial);
            offset = end;
        }
        recovery.bytes_discarded = total - offset;
        if offset != total {
            log.set_len(offset)?;
            log.sync_all()?;
        }
        log.seek(SeekFrom::Start(offset))?;
        Ok(recovery)
    }

    pub fn bytes(&self) -> Result<u64> {
        Ok(self.log.metadata()?.len())
    }

    pub fn append(&mut self, serial: u64, event: &Event, fault: Fault) -> Result<()> {
        self.writable()?;
        let frame_bytes = frame(WAL_MAGIC, &event.encode(serial)?)?;
        fault.stop(Fault::BeforeWal, serial);
        let result = if fault == Fault::PartialWal {
            let prefix = FRAME_HEADER + (frame_bytes.len() - FRAME_HEADER) / 2;
            self.log.write_all(&frame_bytes[..prefix]).and_then(|()| self.log.sync_all())
        } else {
            self.log.write_all(&frame_bytes).and_then(|()| self.log.sync_all())
        };
        if let Err(error) = result {
            self.poisoned = true;
            return Err(error.into());
        }
        fault.stop(Fault::PartialWal, serial);
        fault.stop(Fault::AfterWal, serial);
        Ok(())
    }

    pub fn checkpoint(&mut self, catalog: &Catalog, fault: Fault) -> Result<u64> {
        self.writable()?;
        let bytes = Self::write_checkpoint(&self.root, catalog)?;
        fault.stop(Fault::AfterCheckpoint, catalog.serial);
        let result = self.log.set_len(0)
            .and_then(|()| self.log.seek(SeekFrom::Start(0)))
            .and_then(|_| self.log.sync_all());
        if let Err(error) = result {
            self.poisoned = true;
            return Err(error.into());
        }
        Ok(bytes)
    }

    pub fn writable(&self) -> Result<()> {
        if self.poisoned {
            Err(Error::Stopped("journal write failed; reopen before continuing".into()))
        } else {
            Ok(())
        }
    }
}
