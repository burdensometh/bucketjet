mod format;
mod output;
mod protocol;
mod transport;

use self::format::{Json, object};
use crate::engine::{DEFAULT_LOAD, DEFAULT_SEED, Engine};
use crate::journal::Fault;
use crate::{Error, Result};
use std::fs;
use std::io;
use std::path::Path;
use std::time::Duration;

const USAGE: &str = "bucketjet init STORE [SEED [TARGET]]
bucketjet STORE OPERATION [ARGS...]
bucketjet session STORE
bucketjet serve STORE [PORT [BALANCE_MS]]
bucketjet client PORT OPERATION [ARGS...]
bucketjet help";

fn init(args: &[String]) -> Result<Json> {
    let [path, rest @ ..] = args else { return Err(Error::Invalid(USAGE.into())) };
    if rest.len() > 2 {
        return Err(Error::Invalid(USAGE.into()));
    }
    let seed = rest.first().map(|arg| protocol::number(arg, "seed")).transpose()?.unwrap_or(DEFAULT_SEED);
    let target = rest.get(1).map(|arg| protocol::number(arg, "target records")).transpose()?.unwrap_or(DEFAULT_LOAD);
    Engine::create(path, seed, target)?;
    Ok(object([("seed", seed.into()), ("target_records", target.into())]))
}

fn command(path: &str, args: &[String]) -> Result<Json> {
    if path == "help" && args.is_empty() {
        return Ok(object([
            ("usage", USAGE.into()),
            ("operations", format::array(protocol::OPERATIONS.iter().copied().map(Json::from))),
        ]));
    }
    if args.is_empty() {
        return Err(Error::Invalid(USAGE.into()));
    }
    let mut engine = Engine::open(path)?;
    let command: Vec<_> = args.iter().map(String::as_str).collect();
    protocol::execute(&mut engine, &command, Fault::None, true)
}

fn serve(args: &[String]) -> Result<()> {
    let [path, rest @ ..] = args else { return Err(Error::Invalid(USAGE.into())) };
    if rest.len() > 2 {
        return Err(Error::Invalid(USAGE.into()));
    }
    let port = rest.first().map(|arg| protocol::number(arg, "port")).transpose()?.unwrap_or(0);
    let millis = rest.get(1).map(|arg| protocol::number::<u64>(arg, "balance interval")).transpose()?;
    let interval = millis.filter(|value| *value > 0).map(Duration::from_millis);
    let engine = Engine::open(path)?;
    transport::serve(engine, port, interval)
}

pub fn main_entry(arguments: impl IntoIterator<Item = String>) -> i32 {
    let args: Vec<_> = arguments.into_iter().collect();
    let Some((first, rest)) = args.split_first() else {
        eprintln!("{USAGE}");
        return 2;
    };
    let result = match first.as_str() {
        "session" => match rest {
            [path] => Engine::open(path).and_then(transport::session).map(|()| None),
            _ => Err(Error::Invalid(USAGE.into())),
        },
        "serve" => serve(rest).map(|()| None),
        "client" => match rest {
            [port, command @ ..] if !command.is_empty() => {
                protocol::number(port, "port").and_then(|port| transport::client(port, command))
                    .map(|()| None)
            }
            _ => Err(Error::Invalid(USAGE.into())),
        },
        "init" => init(rest).map(Some),
        path => command(path, rest).map(Some),
    };
    match result {
        Ok(Some(result)) => {
            println!("{}", protocol::response(Ok(result)).render());
            0
        }
        Ok(None) => 0,
        Err(error) => {
            let code = match &error {
                Error::Invalid(_) => 2,
                Error::Conflict(_) => 3,
                Error::Missing(_) => 4,
                Error::Io(err) if err.kind() == io::ErrorKind::BrokenPipe => return 1,
                _ => 1,
            };
            println!("{}", protocol::response(Err(error)).render());
            code
        }
    }
}

/// Returns the physical files in a store for read-only administration.
pub fn store_files(path: &Path) -> Result<Vec<(String, u64)>> {
    let mut files = Vec::new();
    for file in fs::read_dir(path)? {
        let file = file?;
        if file.file_type()?.is_file() {
            files.push((file.file_name().to_string_lossy().into_owned(), file.metadata()?.len()));
        }
    }
    files.sort();
    Ok(files)
}
