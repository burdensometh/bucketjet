# Persistent layout

The format version is encoded in the magic of each file. Integers inside frames use little-endian unsigned encoding. Sized byte strings have a 32-bit length. A frame has four magic bytes, a 32-bit payload length, a 64-bit checksum, and the payload. The checksum detects torn writes and storage damage. Bucket IDs are implicit directory indices. Page IDs are positive 64-bit numbers.

## Directory and buckets

The directory starts with two buckets. At round width B and split cursor S, the initial bucket comes from the low bits masked by B-1. If that bucket number is below S, use the low bits masked by 2B-1. Splitting bucket S inserts bucket B+S, partitions only the source chain, and advances S. When S reaches B, the round width doubles and S resets. A merge reverses the most recent routing step and retires only the last bucket. A layout generation increments even if the affected buckets were empty.

Each root contains its head page ID, page count, record count, and byte count. Pages carry their own ID, a decreasing next-page ID, the publication generation, and sorted records. Records store revision, key, and value. The next page is zero at the end. A large record can occupy a page by itself. Checksums, physical identity, ordering, and advertised counts are checked when traversing a chain.

## Incremental verification

A verification conclusion for a chain is keyed by its full root identity (head, page, record, and byte counts). Pages are immutable and page identities are never reused, so once a chain is physically traversed, its digest, record total, and page ownership stay valid for every retained directory that names the same root. The engine keeps these chain conclusions in memory together with one conclusion per verified directory generation.

When verifying a new retained generation, the newest retained verified generation supplies the baseline. A bucket whose root identity is unchanged reuses its prior conclusion without any physical read; only changed roots and newly added buckets are traversed, so physical reads grow with the pages on the changed chains. A split allocates fresh roots for both partner buckets, so both chains are always traversed and every record key is re-checked against its hash route — equal record counts on the two sides never short-circuit this. Each cached chain also records the highest page publication generation it saw; reusing a conclusion for an older retained view is refused unless every page was already published at that older generation, in which case the chain is re-traversed. Reused chains still contribute their cached page identities to the cross-bucket shared-page check. A forced full verification ignores the cache and produces the same digest and record totals. If the baseline generation has been pruned, or the engine was reopened, the verification degrades to a complete physical traversal, so any retained view remains fully re-verifiable.

## Publication and recovery

Mutations first resolve the current directory. Each affected bucket is read into its ordered key set. Conditions are tested before allocating its replacement pages. All pages and their directory entries are synchronized before a transaction is published. The transaction frame has the next journal serial, catalog generation, prior layout, changed roots and logical effects. A single synchronization makes the complete frame durable. A process stopped before publication leaves its pages physically present and unreachable.

Pin, unpin and history-prune events have serials and do not change the catalog generation. A checkpoint captures the current directory, retained historical directories, pin names, retained receipts, allocator high-water mark, and counters. It is synchronized and renamed in the same directory before clearing the covered WAL. Replay rejects a corrupt complete frame and skips complete frames already represented in the checkpoint. A physically incomplete final frame can be truncated. The high-water mark and existing files jointly determine future page identities.

Every open holds an exclusive file lock. The local service serializes requests within that process. Page removal first traverses roots of all retained directories. A pinned generation survives history trimming, including across process open.
