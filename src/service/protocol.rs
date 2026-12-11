use super::format::{Json, array, object};
use super::output;
use crate::engine::{Condition, Engine, Mutation};
use crate::journal::Fault;
use crate::snapshot::View;
use crate::{Error, MAX_KEY, MAX_VALUE, Result};
use std::str::FromStr;

pub fn number<T: FromStr>(argument: &str, name: &str) -> Result<T> {
    argument.parse().map_err(|_| Error::Invalid(format!("invalid {name}: {argument}")))
}

fn bytes(input: &str, limit: usize) -> Result<Vec<u8>> {
    if let Some(input) = input.strip_prefix("x:") {
        if input.len() > limit * 2 || input.len() % 2 != 0 {
            return Err(Error::Invalid("invalid hexadecimal field length".into()));
        }
        let digit = |byte: u8| char::from(byte).to_digit(16).map(|value| value as u8);
        let mut result = Vec::new();
        for pair in input.as_bytes().chunks_exact(2) {
            let left = digit(pair[0]);
            let right = digit(pair[1]);
            let (Some(left), Some(right)) = (left, right) else {
                return Err(Error::Invalid("invalid hexadecimal digit".into()));
            };
            result.push((left << 4) | right);
        }
        return Ok(result);
    }
    let data = input.strip_prefix("s:").unwrap_or(input).as_bytes();
    if data.len() > limit {
        return Err(Error::Invalid(format!("field exceeds {limit} bytes")));
    }
    Ok(data.to_vec())
}

fn view(input: Option<&str>) -> Result<View> {
    match input {
        None | Some("current") => Ok(View::Current),
        Some(name) if name.starts_with('@') => Ok(View::Pin(name[1..].to_owned())),
        Some(value) => Ok(View::Generation(number(value, "generation")?)),
    }
}

fn condition(argument: &str) -> Result<Condition> {
    match argument {
        "*" => Ok(Condition::Any),
        "-" => Ok(Condition::Absent),
        revision => {
            let revision = number(revision, "revision")?;
            if revision == 0 {
                return Err(Error::Invalid("revision must be positive; use - to require absence".into()));
            }
            Ok(Condition::Revision(revision))
        }
    }
}

fn optional_bucket(argument: Option<&str>) -> Result<Option<u32>> {
    argument.map(|value| number(value, "bucket")).transpose()
}

fn error_for(operation: &str) -> Error {
    Error::Invalid(format!("unknown operation or arguments: {operation}; use help"))
}

fn batch(arguments: &[&str]) -> Result<Vec<Mutation>> {
    let triples = arguments.chunks_exact(3);
    if triples.len() == 0 || !triples.remainder().is_empty() {
        return Err(Error::Invalid("batch expects groups of key, value or !, and condition".into()));
    }
    triples.map(|group| {
        let key = bytes(group[0], MAX_KEY)?;
        let mutation = if group[1] == "!" {
            Mutation::delete(key)
        } else {
            Mutation::put(key, bytes(group[1], MAX_VALUE)?)
        };
        Ok(mutation.expecting(condition(group[2])?))
    }).collect()
}

pub const OPERATIONS: &[&str] = &[
    "status", "recovery", "get KEY [VIEW]", "put LABEL KEY VALUE [COND]",
    "delete LABEL KEY [COND]", "batch LABEL [KEY VALUE|! COND]...",
    "scan [VIEW [BUCKET]]", "buckets [VIEW [BUCKET]]", "compare VIEW VIEW",
    "verify [VIEW [BUCKET]]", "history", "pins", "pin NAME [VIEW]", "unpin NAME",
    "traverse NAME [VIEW [BUCKET]]", "tread TOKEN LIMIT", "tclose NAME", "tlist",
    "receipt GENERATION", "receipts LABEL", "prune CUTOFF",
    "split [LABEL]", "merge [LABEL]", "balance", "physical", "vacuum", "checkpoint",
    "stop POINT OPERATION...", "help",
];

pub fn execute(
    engine: &mut Engine,
    command: &[&str],
    fault: Fault,
    allow_stop: bool,
) -> Result<Json> {
    let (&name, arguments) = command.split_first()
        .ok_or_else(|| Error::Invalid("expected an operation".into()))?;
    if fault != Fault::None {
        let valid = match fault {
            Fault::AfterCheckpoint => name == "checkpoint",
            _ => matches!(
                name,
                "put" | "delete" | "batch" | "split" | "merge" | "traverse" | "tclose"
            ),
        };
        if !valid {
            return Err(Error::Invalid(format!("stop point {fault:?} does not apply to {name}")));
        }
    }
    match (name, arguments) {
        ("help", []) => Ok(array(OPERATIONS.iter().copied().map(Json::from))),
        ("status", []) => Ok(output::status(engine.status()?)),
        ("recovery", []) => Ok(output::recovery(engine.recovery())),
        ("get", [key] | [key, _]) => {
            let key = bytes(key, MAX_KEY)?;
            let selected = view(arguments.get(1).copied())?;
            Ok(output::lookup(engine.lookup(&key, &selected)?))
        }
        ("put", [label, key, value] | [label, key, value, _]) => {
            let key = bytes(key, MAX_KEY)?;
            let value = bytes(value, MAX_VALUE)?;
            let condition = condition(arguments.get(3).copied().unwrap_or("*"))?;
            let changes = vec![Mutation::put(key, value).expecting(condition)];
            Ok(output::commit(engine.write((*label).to_owned(), changes, fault)?))
        }
        ("delete", [label, key] | [label, key, _]) => {
            let key = bytes(key, MAX_KEY)?;
            let condition = condition(arguments.get(2).copied().unwrap_or("*"))?;
            let changes = vec![Mutation::delete(key).expecting(condition)];
            Ok(output::commit(engine.write((*label).to_owned(), changes, fault)?))
        }
        ("batch", [label, changes @ ..]) => {
            Ok(output::commit(engine.write((*label).to_owned(), batch(changes)?, fault)?))
        }
        ("scan" | "buckets" | "verify", []) | ("scan" | "buckets" | "verify", [_] | [_, _]) => {
            let selected = view(arguments.first().copied())?;
            let bucket = optional_bucket(arguments.get(1).copied())?;
            match (name, bucket) {
                ("scan", bucket) => Ok(output::scan(engine.scan(&selected, bucket)?)),
                ("buckets", bucket) => Ok(output::bucket_info(engine.bucket_info(&selected, bucket)?)),
                ("verify", Some(bucket)) => Ok(output::bucket_audit(engine.audit_bucket(&selected, bucket)?)),
                ("verify", None) => Ok(output::audit(engine.audit(&selected)?)),
                _ => unreachable!(),
            }
        }
        ("compare", [left, right]) => {
            let value = engine.compare_views(&view(Some(left))?, &view(Some(right))?)?;
            Ok(object([
                ("older", value.older.into()),
                ("newer", value.newer.into()),
                ("changed", array(value.changed.into_iter().map(Json::from))),
                ("added", array(value.added.into_iter().map(Json::from))),
                ("removed", array(value.removed.into_iter().map(Json::from))),
            ]))
        }
        ("history", []) => Ok(array(engine.history().into_iter().map(|(generation, layout, buckets)| {
            object([("generation", generation.into()), ("layout", layout.into()), ("buckets", buckets.into())])
        }))),
        ("pins", []) => Ok(array(engine.pins().into_iter().map(|(name, generation)| {
            object([("name", name.into()), ("generation", generation.into())])
        }))),
        ("pin", [name] | [name, _]) => {
            let generation = engine.pin((*name).to_owned(), view(arguments.get(1).copied())?)?;
            Ok(object([("name", (*name).into()), ("generation", generation.into())]))
        }
        ("unpin", [name]) => {
            let generation = engine.unpin((*name).to_owned())?;
            Ok(object([("name", (*name).into()), ("generation", generation.into())]))
        }
        ("traverse", [name] | [name, _] | [name, _, _]) => {
            let selected = view(arguments.get(1).copied())?;
            let bucket = optional_bucket(arguments.get(2).copied())?;
            let cursor = engine.open_traversal((*name).to_owned(), selected, bucket, fault)?;
            let token = cursor.encode(engine.seed());
            Ok(output::traversal_cursor(
                &cursor.name,
                cursor.generation,
                cursor.scope,
                token,
            ))
        }
        ("tread", [token, limit]) => {
            let limit = number(limit, "traversal batch limit")?;
            Ok(output::traversal_batch(engine, engine.read_traversal(token, limit)?))
        }
        ("tclose", [name]) => {
            engine.close_traversal((*name).to_owned(), fault)?;
            Ok(object([("name", (*name).into()), ("closed", true.into())]))
        }
        ("tlist", []) => Ok(output::traversals(engine.traversals())),
        ("receipt", [id]) => {
            let transaction = engine.receipt(number(id, "receipt")?)?;
            Ok(output::receipt(transaction.as_ref()))
        }
        ("receipts", [label]) => Ok(array(engine.labels(label)?.into_iter().map(Json::from))),
        ("prune", [cutoff]) => {
            let removed = engine.trim_history(number(cutoff, "cutoff generation")?)?;
            Ok(object([("removed", removed.into())]))
        }
        ("split" | "merge", [] | [_]) => {
            let label = arguments.first().copied().unwrap_or(name).to_owned();
            let report = if name == "split" { engine.split(label, fault)? } else { engine.merge(label, fault)? };
            Ok(output::commit(report))
        }
        ("balance", []) => Ok(engine.balance()?.map_or(Json::Null, output::commit)),
        ("physical", []) => Ok(output::physical(engine.physical()?)),
        ("vacuum", []) => {
            let report = engine.vacuum()?;
            Ok(object([("before", output::physical(report.before)), ("deleted", output::counts(report.deleted))]))
        }
        ("checkpoint", []) => {
            let bytes = engine.checkpoint(fault)?;
            Ok(object([("bytes", bytes.into())]))
        }
        ("stop", [point, rest @ ..]) if allow_stop && fault == Fault::None => {
            let fault = Fault::parse(point)?;
            if fault == Fault::None {
                return Err(Error::Invalid("stop requires a local stop point".into()));
            }
            execute(engine, rest, fault, false)
        }
        _ => Err(error_for(name)),
    }
}

pub fn response(result: Result<Json>) -> Json {
    match result {
        Ok(value) => object([("ok", true.into()), ("result", value)]),
        Err(error) => object([
            ("ok", false.into()),
            ("code", error.code().into()),
            ("message", error.to_string().into()),
        ]),
    }
}
