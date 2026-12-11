# BucketJet

BucketJet is a persistent Rust key-value engine using a linear hash directory. Each split changes one source bucket and its new partner. A bucket is an ordered chain of immutable pages carrying full binary keys, values, and record revisions. The engine retains directory versions for point reads, scans, and physical verification.

## Build and open a store

Use Rust 1.90 or later on Linux. There are no external crate or service dependencies.

```sh
cargo build --offline --locked --release
cargo test --offline --locked
B=target/release/bucketjet
STORE=$(mktemp -d)/example
$B init "$STORE" 41
$B "$STORE" put save-a apple red -
$B "$STORE" pin before
$B "$STORE" split grow
$B "$STORE" put save-b apple green
$B "$STORE" get apple
$B "$STORE" get apple @before
$B "$STORE" scan @before
$B "$STORE" verify
$B "$STORE" status
```

Each standalone command opens the actual store and writes one JSON envelope. Successful replies have `ok` and `result`. Failure replies have `ok: false`, a string `code`, and a message. A missing key is a successful get with `record: null`. A missing generation or pin produces a `missing` error. Keys and values are UTF-8 by default. Use `x:` followed by hex for binary fields, and `s:` to force literal text. An empty value is `x:`. References to a view use `current`, a numeric generation, or `@name`.

A conditional write uses `*` for unconditional, `-` for absence, or a positive record revision. `batch LABEL KEY VALUE CONDITION ...` commits all changes in one generation. Use `!` as the value for deletion in a batch. Labels are visible in `receipt GENERATION` and searchable with `receipts LABEL`. Labels can group commits and may repeat.

## Interact with a running store

`bucketjet session STORE` reads one whitespace-separated operation per line and returns one JSON envelope per command. This avoids reopening the store between operations. `quit` closes the session. To have separate simultaneous clients, run `bucketjet serve STORE 0`. The server binds the loopback interface and prints the assigned port. Run `bucketjet client PORT get KEY` or another operation from a second terminal. Each client connection sends one command. A store has one exclusive engine owner. Issue maintenance and inspection operations through the active owner. Pass a positive balance interval in milliseconds as the final argument to `serve` to run automatic split checks. The owner and its test data can run under an ordinary account without external services, mounts, or a container runtime.

## Observe physical and recovered state

- `get` reports record revision, route, root, physical pages and bytes actually read. `buckets` reports all roots or one selected root for a view. `scan` reads all rows or a single bucket and reports each row's physical page.
- `status` reports the directory round, cursor, next partner, commit generation, and allocation totals. `split` and `merge` report examined records, moved records, and actual reads and allocations.
- `verify VIEW` walks every chain of that directory and checks key placement and page identity. `verify VIEW BUCKET` limits the physical check to one bucket. `compare LEFT RIGHT` reports actual changed, added, and retired roots.
- `pin NAME [VIEW]` and `unpin NAME` manage named retained views. `prune CUTOFF` drops unpinned generations older than the cutoff while preserving the current view. `physical` reports live and reclaimable bytes, and `vacuum` deletes unreachable page files. `checkpoint` saves the catalog, retains the previous checkpoint as `checkpoint.bjc.bak`, and trims only the WAL prefix already covered by that backup. Receipt retention follows generation retention.
- Local test data can exercise actual process exits using `stop before-wal`, `stop partial-wal`, or `stop after-wal` before a state-changing operation. For example, `bucketjet STORE stop partial-wal put rehearsal key trial` exits with status 86. `stop after-checkpoint checkpoint` exits after publishing the checkpoint and before trimming the WAL. A subsequent `recovery` reports how many log records it applied, skipped as covered, and discarded as incomplete. These process stops are available only through the local program or session.
- If the primary checkpoint is left partial or goes missing, reopening does not fail outright when evidence is sufficient: the engine rebuilds from `checkpoint.bjc.bak` and the retained WAL, applying every intact frame and discarding only a torn final frame. The damaged bytes are kept as `checkpoint.bjc.quarantine`, the rebuilt catalog is republished, and the store stays writable and reopens normally. When the backup or a complete WAL frame cannot verify, the open reports a `corrupt` loss and leaves the original files unchanged rather than treating partial evidence as success.

The store contains `checkpoint.bjc`, `events.bjw`, and `pages/*.bjp`. WAL frames contain a serial, an operation, and an integrity checksum. Bucket files are identified in commands by decimal page IDs and on disk by 16 hexadecimal digits. The engine treats corrupted complete frames or referenced damaged pages as errors. Test with a separate temporary store when simulating interrupted writes or medium failure.

Run `bucketjet help` for the full command list. See [storage format](docs/format.md) for the commit protocol and [sample session](examples/session.txt) for a small repeatable sequence.
