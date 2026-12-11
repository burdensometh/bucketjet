# Persistent layout

The format version is encoded in the magic of each file. Integers inside frames use little-endian unsigned encoding. Sized byte strings have a 32-bit length. A frame has four magic bytes, a 32-bit payload length, a 64-bit checksum, and the payload. The checksum detects torn writes and storage damage. Bucket IDs are implicit directory indices. Page IDs are positive 64-bit numbers.

## Directory and buckets

The directory starts with two buckets. At round width B and split cursor S, the initial bucket comes from the low bits masked by B-1. If that bucket number is below S, use the low bits masked by 2B-1. Splitting bucket S inserts bucket B+S, partitions only the source chain, and advances S. When S reaches B, the round width doubles and S resets. A merge reverses the most recent routing step and retires only the last bucket. A layout generation increments even if the affected buckets were empty.

Each root contains its head page ID, page count, record count, and byte count. Pages carry their own ID, a decreasing next-page ID, the publication generation, and sorted records. Records store revision, key, and value. The next page is zero at the end. A large record can occupy a page by itself. Checksums, physical identity, ordering, and advertised counts are checked when traversing a chain.

## Publication and recovery

Mutations first resolve the current directory. Each affected bucket is read into its ordered key set. Conditions are tested before allocating its replacement pages. All pages and their directory entries are synchronized before a transaction is published. The transaction frame has the next journal serial, catalog generation, prior layout, changed roots and logical effects. A single synchronization makes the complete frame durable. A process stopped before publication leaves its pages physically present and unreachable.

Pin, unpin and history-prune events have serials and do not change the catalog generation. A checkpoint captures the current directory, retained historical directories, pin names, retained receipts, allocator high-water mark, and counters. Before publishing a new checkpoint, the previous known-good primary is atomically retained as `checkpoint.bjc.bak`; the new checkpoint is then written to a temporary file and renamed over `checkpoint.bjc`. The WAL is trimmed only up to the serial captured by the backup, using a temporary file and an atomic rename, so the backup always keeps the complete WAL prefix needed to rebuild the newest checkpoint. Replay rejects a corrupt complete frame and skips complete frames already represented in the checkpoint it starts from. A physically incomplete final frame can be truncated. The high-water mark and existing files jointly determine future page identities.

If the primary checkpoint is missing or its frame fails integrity, an open falls back to the retained backup checkpoint and replays the WAL from its serial: every intact frame is a confirmed write and is applied, while a torn final frame is truncated and never counted as committed. Recovery proceeds only when the backup and every required WAL frame verify; otherwise the open fails with a corruption error and leaves all original files untouched. On a successful fallback the damaged primary bytes are renamed aside as `checkpoint.bjc.quarantine` (numbered if one already exists) and the rebuilt catalog is republished as the primary, after which the store accepts writes and reopens normally again.

Every open holds an exclusive file lock. The local service serializes requests within that process. Page removal first traverses roots of all retained directories. A pinned generation survives history trimming, including across process open.
