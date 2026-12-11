pub mod codec;
pub mod event;

use crate::snapshot::Catalog;
use crate::{Error, Result};
use codec::{Decoder, Encoder, FRAME_HEADER, Header, MAX_FRAME, frame, replace_file, sync_dir, unframe};
use event::Event;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

const CHECKPOINT_MAGIC: [u8; 4] = *b"BJC1";
const WAL_MAGIC: [u8; 4] = *b"BJW1";
pub const CHECKPOINT_NAME: &str = "checkpoint.bjc";
pub const CHECKPOINT_BACKUP_NAME: &str = "checkpoint.bjc.bak";
const QUARANTINE_NAME: &str = "checkpoint.bjc.quarantine";
pub const WAL_NAME: &str = "events.bjw";
const WAL_TMP_NAME: &str = "events.bjw.tmp";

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
    /// The primary checkpoint was damaged and recovery fell back to the retained backup.
    pub recovered_from_backup: bool,
    /// The damaged primary checkpoint bytes were preserved under a quarantine name.
    pub quarantined_checkpoint: bool,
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
        let primary = root.join(CHECKPOINT_NAME);
        let backup = root.join(CHECKPOINT_BACKUP_NAME);
        let mut catalog = match Self::read_checkpoint_file(&primary) {
            Ok(catalog) => catalog,
            Err(primary_error) => {
                // The primary is absent or damaged. Rebuilding is only justified when an older,
                // intact backup checkpoint plus the complete WAL covering every later write exist.
                let mut recovered = match Self::read_checkpoint_file(&backup) {
                    Ok(catalog) => catalog,
                    // With no backup either, the store genuinely cannot be established: keep the
                    // underlying missing/corrupt status rather than masking it.
                    Err(backup_error) if matches!(backup_error, Error::Missing(_)) => {
                        return Err(backup_error);
                    }
                    Err(backup_error) => {
                        return Err(Error::Corrupt(format!(
                            "primary checkpoint unreadable ({primary_error}) and backup checkpoint \
                             cannot establish the store ({backup_error})"
                        )));
                    }
                };
                let mut log = OpenOptions::new().create(true).truncate(false).read(true).write(true)
                    .open(root.join(WAL_NAME))?;
                // Replay first: if the evidence is insufficient the original files stay untouched
                // and the open fails with an explicit loss report. A half-written final frame is
                // truncated by replay and never counted as a confirmed write.
                let mut recovery = Self::replay(&mut log, &mut recovered)?;
                // Evidence confirmed every durable write. Preserve any damaged bytes, then publish
                // the recovered state so the store stays writable. Replay already truncated any
                // incomplete final frame and positioned the cursor at the log end; keep it there.
                if primary.exists() {
                    let quarantine = Self::quarantine_path(root);
                    fs::rename(&primary, &quarantine)?;
                    sync_dir(root)?;
                    recovery.quarantined_checkpoint = true;
                }
                let bytes = Self::encode_checkpoint(&recovered)?;
                replace_file(&primary, &bytes)?;
                recovery.recovered_from_backup = true;
                return Ok((
                    Self {
                        root: root.to_path_buf(),
                        log,
                        _lock,
                        poisoned: false,
                        recovery,
                    },
                    recovered,
                ));
            }
        };
        let mut log = OpenOptions::new().create(true).truncate(false).read(true).write(true)
            .open(root.join(WAL_NAME))?;
        sync_dir(root)?;
        let recovery = Self::replay(&mut log, &mut catalog)?;
        Ok((Self { root: root.to_path_buf(), log, _lock, poisoned: false, recovery }, catalog))
    }

    fn quarantine_path(root: &Path) -> PathBuf {
        let path = root.join(QUARANTINE_NAME);
        if !path.exists() {
            return path;
        }
        let mut suffix = 1;
        loop {
            let candidate = root.join(format!("{QUARANTINE_NAME}.{suffix}"));
            if !candidate.exists() {
                return candidate;
            }
            suffix += 1;
        }
    }

    fn read_checkpoint_file(path: &Path) -> Result<Catalog> {
        let file = File::open(path).map_err(|error| {
            if error.kind() == io::ErrorKind::NotFound {
                Error::Missing(format!("checkpoint {} is missing", path.display()))
            } else {
                error.into()
            }
        })?;
        let mut bytes = Vec::new();
        file.take((MAX_FRAME + FRAME_HEADER + 1) as u64).read_to_end(&mut bytes)?;
        let mut decoder = Decoder::new(unframe(CHECKPOINT_MAGIC, &bytes)
            .map_err(|error| Error::Corrupt(format!("checkpoint {}: {error}", path.display())))?);
        let catalog = Catalog::decode(&mut decoder)?;
        decoder.end()?;
        Ok(catalog)
    }

    fn encode_checkpoint(catalog: &Catalog) -> Result<Vec<u8>> {
        let mut encoder = Encoder::default();
        catalog.encode(&mut encoder)?;
        frame(CHECKPOINT_MAGIC, &encoder.finish())
    }

    fn write_checkpoint(root: &Path, catalog: &Catalog) -> Result<u64> {
        let bytes = Self::encode_checkpoint(catalog)?;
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
        // Retain the last known-good checkpoint before publishing a new one. The backup keeps the
        // WAL prefix that brought the store to its serial, so the WAL is only trimmed up to what
        // the backup covers — never past it. This pair lets a later open rebuild a torn primary by
        // replaying every confirmed frame that followed the backup.
        let backup_serial = Self::rotate_checkpoint_backup(&self.root)?;
        let bytes = Self::write_checkpoint(&self.root, catalog)?;
        fault.stop(Fault::AfterCheckpoint, catalog.serial);
        if let Err(error) = self.trim_wal_to(backup_serial) {
            self.poisoned = true;
            return Err(error);
        }
        Ok(bytes)
    }

    /// Publishes the trimmed WAL atomically: the surviving suffix is written to a temporary file
    /// and renamed over the live log, so a crash at any point leaves either the old complete log
    /// or the new complete log — never a half-shifted one.
    fn trim_wal_to(&mut self, covered_serial: u64) -> Result<()> {
        let path = self.root.join(WAL_NAME);
        let tmp = self.root.join(WAL_TMP_NAME);
        let mut reader = File::open(&path)?;
        let total = reader.metadata()?.len();
        let mut offset = 0u64;
        let mut cut = 0u64;
        while offset < total {
            if total - offset < FRAME_HEADER as u64 {
                break;
            }
            let mut header_bytes = [0u8; FRAME_HEADER];
            reader.read_exact(&mut header_bytes)?;
            let header = match Header::decode(WAL_MAGIC, &header_bytes) {
                Ok(header) => header,
                Err(_) => break,
            };
            let end = offset + FRAME_HEADER as u64 + header.length as u64;
            if end > total {
                break;
            }
            let mut payload = vec![0; header.length];
            reader.read_exact(&mut payload)?;
            if header.verify(&payload).is_err() {
                break;
            }
            let (serial, _) = match Event::decode(&payload) {
                Ok(decoded) => decoded,
                Err(_) => break,
            };
            offset = end;
            if serial <= covered_serial {
                cut = end;
            } else {
                break;
            }
        }
        drop(reader);
        if cut == 0 {
            return Ok(());
        }
        // A stale temp log can only be the residue of a trim that crashed before its rename.
        // Remove it before publishing a fresh one so it never accumulates.
        if tmp.exists() {
            fs::remove_file(&tmp)?;
        }
        // Copy the surviving suffix into the temp log, then atomically replace the live file.
        {
            let mut reader = File::open(&path)?;
            reader.seek(SeekFrom::Start(cut))?;
            let mut writer = OpenOptions::new().create(true).truncate(true).write(true).open(&tmp)?;
            io::copy(&mut reader, &mut writer)?;
            writer.sync_all()?;
        }
        fs::rename(&tmp, &path)?;
        sync_dir(&self.root)?;
        // The old handle now points at an unlinked inode; reopen the published log.
        self.log = OpenOptions::new().create(true).truncate(false).read(true).write(true).open(&path)?;
        self.log.seek(SeekFrom::End(0))?;
        Ok(())
    }

    /// Atomically promotes the current primary checkpoint to the backup slot. The returned serial
    /// bounds how far the WAL may be trimmed while keeping the backup replayable.
    fn rotate_checkpoint_backup(root: &Path) -> Result<u64> {
        let primary = root.join(CHECKPOINT_NAME);
        if !primary.exists() {
            return Err(Error::Missing("storage checkpoint is missing".into()));
        }
        let catalog = Self::read_checkpoint_file(&primary)?;
        let bytes = fs::read(&primary)?;
        replace_file(&root.join(CHECKPOINT_BACKUP_NAME), &bytes)?;
        Ok(catalog.serial)
    }

    pub fn writable(&self) -> Result<()> {
        if self.poisoned {
            Err(Error::Stopped("journal write failed; reopen before continuing".into()))
        } else {
            Ok(())
        }
    }
}
