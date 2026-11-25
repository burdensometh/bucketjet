pub mod buckets;
pub mod directory;
pub mod engine;
pub mod journal;
pub mod service;
pub mod snapshot;
pub mod verify;

use std::fmt;
use std::io;

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug)]
pub enum Error {
    Io(io::Error),
    Invalid(String),
    Conflict(String),
    Missing(String),
    Corrupt(String),
    Busy(String),
    Stopped(String),
}

impl Error {
    pub fn code(&self) -> &'static str {
        match self {
            Self::Io(_) => "io",
            Self::Invalid(_) => "invalid",
            Self::Conflict(_) => "conflict",
            Self::Missing(_) => "missing",
            Self::Corrupt(_) => "corrupt",
            Self::Busy(_) => "busy",
            Self::Stopped(_) => "stopped",
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(err) => write!(formatter, "{err}"),
            Self::Invalid(message)
            | Self::Conflict(message)
            | Self::Missing(message)
            | Self::Corrupt(message)
            | Self::Busy(message)
            | Self::Stopped(message) => formatter.write_str(message),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(err) => Some(err),
            _ => None,
        }
    }
}

impl From<io::Error> for Error {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

pub const MAX_KEY: usize = 512;
pub const MAX_VALUE: usize = 65536;
pub const MAX_BATCH: usize = 1024;
pub const MAX_LABEL: usize = 64;

pub fn validate_key(key: &[u8]) -> Result<()> {
    if key.is_empty() || key.len() > MAX_KEY {
        return Err(Error::Invalid(format!("key must contain 1 to {MAX_KEY} bytes")));
    }
    Ok(())
}

pub fn validate_label(label: &str) -> Result<()> {
    if label.is_empty()
        || label.len() > MAX_LABEL
        || !label.bytes().all(|c| c.is_ascii_alphanumeric() || b"_.-".contains(&c))
    {
        return Err(Error::Invalid(format!(
            "name must contain 1 to {MAX_LABEL} ASCII letters, digits, periods, underscores or hyphens"
        )));
    }
    Ok(())
}
