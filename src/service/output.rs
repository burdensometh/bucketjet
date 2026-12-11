use super::format::{Json, array, hex, object, text};
use crate::buckets::{IoCount, Record};
use crate::directory::{BucketRef, Shape};
use crate::engine::{BucketInfo, CommitReport, LookUp, PhysicalReport, ScanResult, Status, TraversalBatch};
use crate::journal::Recovery;
use crate::journal::event::Transaction;
use crate::snapshot::Meter;
use crate::verify::{Audit, BucketAudit};

pub fn counts(count: IoCount) -> Json {
    object([("pages", count.pages.into()), ("bytes", count.bytes.into())])
}

pub fn shape(shape: Shape) -> Json {
    match shape {
        Shape::Stable => object([("kind", "stable".into())]),
        Shape::Split { source, new_bucket } => object([
            ("kind", "split".into()), ("source", source.into()), ("new", new_bucket.into())
        ]),
        Shape::Merge { survivor, retired } => object([
            ("kind", "merge".into()), ("survivor", survivor.into()), ("retired", retired.into())
        ]),
    }
}

fn root(root: BucketRef) -> Json {
    object([
        ("head", root.head.into()),
        ("pages", root.pages.into()),
        ("records", root.records.into()),
        ("bytes", root.bytes.into()),
    ])
}

fn record(row: Record) -> Json {
    object([
        ("key", text(&row.key)),
        ("key_hex", hex(&row.key).into()),
        ("value", text(&row.value)),
        ("value_hex", hex(&row.value).into()),
        ("revision", row.revision.into()),
    ])
}

fn meter(meter: Meter) -> Json {
    object([
        ("writes", meter.successful_writes.into()),
        ("allocated_bytes", meter.allocated_bytes.into()),
        ("allocated_pages", meter.allocated_pages.into()),
        ("reshaped_records", meter.reshaped_records.into()),
        ("reshape_reads", meter.reshape_reads.into()),
    ])
}

pub fn lookup(value: LookUp) -> Json {
    object([
        ("generation", value.generation.into()),
        ("layout", value.layout.into()),
        ("bucket", value.bucket.into()),
        ("hash", value.hash.into()),
        ("root", root(value.root)),
        ("read", counts(value.read)),
        ("record", value.record.map(record).unwrap_or(Json::Null)),
    ])
}

pub fn scan(scan: ScanResult) -> Json {
    let rows = scan.records.into_iter().map(|entry| {
        object([
            ("bucket", entry.bucket.into()),
            ("page", entry.page.into()),
            ("record", record(entry.record)),
        ])
    });
    object([
        ("generation", scan.generation.into()),
        ("layout", scan.layout.into()),
        ("read", counts(scan.read)),
        ("rows", array(rows)),
    ])
}

pub fn bucket_info(info: BucketInfo) -> Json {
    let buckets = info.buckets.into_iter().map(|(id, value)| {
        object([("id", id.into()), ("root", root(value))])
    });
    object([
        ("generation", info.generation.into()),
        ("layout", info.layout.into()),
        ("buckets", array(buckets)),
    ])
}

pub fn status(value: Status) -> Json {
    object([
        ("generation", value.generation.into()),
        ("serial", value.serial.into()),
        ("layout", value.layout.into()),
        ("base", value.base.into()),
        ("cursor", value.cursor.into()),
        ("count", value.count.into()),
        ("seed", value.seed.into()),
        ("target_records", value.target_records.into()),
        ("retained", value.retained.into()),
        ("pins", value.pins.into()),
        ("records", value.records.into()),
        ("wal_bytes", value.wal_bytes.into()),
        ("meter", meter(value.meter)),
        ("next_split", value.next_split.map_or(Json::Null, shape)),
        ("next_merge", value.next_merge.map_or(Json::Null, shape)),
    ])
}

pub fn commit(value: CommitReport) -> Json {
    object([
        ("generation", value.generation.into()),
        ("layout", value.layout.into()),
        ("changed", value.changed.into()),
        ("affected", array(value.affected.into_iter().map(Json::from))),
        ("examined", value.examined.into()),
        ("moved", value.moved.into()),
        ("read", counts(value.read)),
        ("written", counts(value.pages)),
        ("shape", shape(value.shape)),
    ])
}

pub fn physical(report: PhysicalReport) -> Json {
    object([
        ("disk", counts(report.disk)),
        ("reachable", counts(report.reachable)),
        ("reclaimable", counts(report.reclaimable)),
        ("traversed", counts(report.traversed)),
        ("highest", report.highest.into()),
        ("views", report.views.into()),
        ("roots", report.roots.into()),
    ])
}

pub fn audit(value: Audit) -> Json {
    object([
        ("generation", value.generation.into()),
        ("layout", value.layout.into()),
        ("buckets", value.buckets.into()),
        ("records", value.records.into()),
        ("digest", format!("{:016x}", value.digest).into()),
        ("read", counts(value.read)),
        ("max_bucket_pages", value.max_bucket_pages.into()),
    ])
}

pub fn bucket_audit(value: BucketAudit) -> Json {
    object([
        ("bucket", value.bucket.into()),
        ("root", root(value.root)),
        ("physical", array(value.physical.into_iter().map(Json::from))),
        ("records", value.records.into()),
        ("digest", format!("{:016x}", value.digest).into()),
        ("read", counts(value.read)),
    ])
}

pub fn receipt(value: &Transaction) -> Json {
    let effects = value.effects.iter().map(|effect| {
        object([
            ("key", text(&effect.key)),
            ("key_hex", hex(&effect.key).into()),
            ("previous", effect.previous.into()),
            ("value_hex", effect.value.as_ref().map(|value| hex(value)).into()),
        ])
    });
    let roots = value.updates.iter().map(|(id, value)| {
        object([("bucket", (*id).into()), ("root", root(*value))])
    });
    object([
        ("generation", value.generation.into()),
        ("prior_layout", value.prior_layout.into()),
        ("label", value.label.as_str().into()),
        ("shape", shape(value.shape)),
        ("roots", array(roots)),
        ("effects", array(effects)),
        ("meter", meter(value.meter)),
    ])
}

pub fn recovery(value: Recovery) -> Json {
    object([
        ("checkpoint_serial", value.checkpoint_serial.into()),
        ("applied", value.records_applied.into()),
        ("covered", value.records_covered.into()),
        ("discarded", value.bytes_discarded.into()),
    ])
}

pub fn traversal_cursor(
    name: &str,
    generation: u64,
    scope: Option<u32>,
    token: String,
) -> Json {
    object([
        ("name", name.into()),
        ("generation", generation.into()),
        ("bucket", scope.into()),
        ("token", token.into()),
    ])
}

pub fn traversal_batch(engine: &crate::engine::Engine, value: TraversalBatch) -> Json {
    let TraversalBatch { name, generation, rows, next, done, read } = value;
    let count = rows.len();
    let token = next.encode(engine.seed());
    let rendered = rows.into_iter().map(|entry| {
        object([
            ("bucket", entry.bucket.into()),
            ("page", entry.page.into()),
            ("record", record(entry.record)),
        ])
    });
    object([
        ("name", name.into()),
        ("generation", generation.into()),
        ("read", counts(read)),
        ("rows", array(rendered)),
        ("count", count.into()),
        ("done", done.into()),
        ("token", token.into()),
    ])
}

pub fn traversals(values: Vec<(String, crate::snapshot::Traversal)>) -> Json {
    array(values.into_iter().map(|(name, traversal)| {
        object([
            ("name", name.into()),
            ("generation", traversal.generation.into()),
            ("bucket", traversal.bucket.into()),
        ])
    }))
}
