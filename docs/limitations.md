# Limitations

pg-koldstore keeps PostgreSQL authoritative for hot rows and stores flushed rows
as Parquet plus manifest metadata. That boundary is important: cold row values
can be preserved in cold files, but PostgreSQL-owned indexes remain attached to
rows that still live inside PostgreSQL.

## Shared preload is mandatory

`shared_preload_libraries` must include `koldstore`. Planner hooks that inject
`KoldMergeScan` are registered only when the library loads at postmaster start.
Without preload, fresh sessions can silently run ordinary heap `Seq Scan` on
managed tables and return **hot-only** rows after flush.

- Install order: package files → set preload → **restart** → `CREATE EXTENSION`
- `session_preload_libraries` is not sufficient
- Removing preload after `manage_table` is **unsupported** (no extension code
  runs to intercept heap reads; restore preload and restart)

Check with `SELECT koldstore.preload_status();`.

## PostgreSQL semantic compatibility

The original relation remains a PostgreSQL heap, but a cold row returned from
Parquet is not a heap tuple. The preview therefore does not claim that every
PostgreSQL operation keeps its normal semantics across both tiers.

- Mirror capture is asynchronous and sees committed WAL only. It does not
  provide read-your-own-uncommitted-writes for a key with an older cold version
  ([#121](https://github.com/kalamdb/koldstore/issues/121)).
- `wait_for_async_mirror()` fences commits up to a captured WAL boundary. Call
  it before acquiring a fixed `REPEATABLE READ` or `SERIALIZABLE` snapshot; it
  cannot advance an existing snapshot or decode the caller's uncommitted work.
- Normal `UPDATE` and `DELETE` cannot target a row that exists only in cold
  storage. Native `INSERT ... ON CONFLICT` and primary-key checks inspect the
  hot index, not a global hot+cold constraint index
  ([#122](https://github.com/kalamdb/koldstore/issues/122)).
- Cold rows have no heap `ctid`, `xmin`, tuple lock, or SSI predicate lock.
  System-column projections and `SELECT ... FOR UPDATE/SHARE` are unsupported;
  `SERIALIZABLE` is not a PostgreSQL-equivalent guarantee for cold reads.
- Partitioned/inherited/foreign/temporary/unlogged relations, `TABLESAMPLE`,
  and `TRUNCATE ... CASCADE` are outside the supported preview contract unless
  a specific test documents otherwise
  ([#125](https://github.com/kalamdb/koldstore/issues/125)).
- Table/schema renames after cold publication are unsafe because object paths
  still depend on mutable names. Other schema evolution can apply in PostgreSQL
  before KoldStore discovers it is unsupported; defaults and constraints are
  not retroactively enforced on older Parquet rows
  ([#123](https://github.com/kalamdb/koldstore/issues/123)).
- `pg_dump --data-only -t table` and `COPY table TO` export the heap and can omit
  cold-only rows. Only a planned query such as `COPY (SELECT ...) TO` can enter
  `KoldMergeScan`, and coordinated backup/PITR is not shipped
  ([#126](https://github.com/kalamdb/koldstore/issues/126)).

The generated user-scope policy is application-context filtering, not an
authentication boundary. `koldstore.user_id` is a user-settable GUC, and the
generated policy is permissive, so another permissive policy can broaden the
combined RLS expression. Use a trusted connection layer and dedicated roles;
do not advertise this surface as database-enforced tenant isolation. Management
API privilege hardening is tracked in
[#120](https://github.com/kalamdb/koldstore/issues/120).

Planner cardinality and cost estimates are also a preview limitation. Current
estimates can reflect the hot child rather than the logical hot+cold row set;
cold-aware statistics work is tracked in
[#124](https://github.com/kalamdb/koldstore/issues/124).

## Unique and Foreign Key Constraints

PostgreSQL `UNIQUE` and foreign-key constraints on managed tables are enforced on
the **hot heap only**. After flush, cold row values are preserved in Parquet,
but PostgreSQL removes the corresponding index and constraint entries from the
hot table.

Koldstore does **not** currently implement a global hot+cold constraint layer.
Manifest metadata and segment statistics are used for pruning and operator
accounting, not for proving that a unique value is absent from cold storage on
`INSERT` or `UPDATE`.

### Runtime behavior

| Constraint | Hot rows | Cold rows | Normal DML checks cold? |
|------------|----------|-----------|-------------------------|
| Primary key | Yes | Logical winner via merge | No; the native check is hot-only |
| `UNIQUE` (non-PK) | Yes | No | No |
| Foreign keys | Yes | No | No |

Example after flush:

```text
cold row:  id=1, email='a@x.com'
hot heap:  (no row with email='a@x.com')
INSERT INTO users (id=2, email='a@x.com')  → succeeds on hot path
merge scan: can return two rows with the same email
```

The same boundary applies to foreign keys: a child row can reference a parent
that exists only in cold storage, or miss a parent that was flushed, because
native FK checks inspect the hot heap only.

### `manage_table` validation

When `hot_row_limit` is set (flush enabled), `koldstore.manage_table` fails fast
before creating mirrors or migration jobs if the table has:

- non-primary-key `UNIQUE` constraints or unique indexes
- inbound or outbound foreign keys

The error lists the constraint names and columns involved.

Hot-only management (`hot_row_limit` omitted) keeps native PostgreSQL constraint
semantics because flushed rows are not expected to leave the hot heap.

### What manifest metadata cannot do today

Segment `row_count`, manifest generation state, and per-column min/max stats can
help pruning and `koldstore.table_status`, but they cannot reliably answer
“does this unique value already exist in cold storage?” on the insert path.
Min/max stats can only prove absence when a value falls outside every cold
segment range; values inside the observed range still require a future dedicated
cold constraint index or a Parquet read.

Until that layer exists, treat global uniqueness and referential integrity
across hot and cold as an explicit non-goal.

## Custom and Extension Indexes

PostgreSQL indexes do not move to cold storage. When a flush writes eligible
rows to cold files and removes those rows from the hot table, PostgreSQL removes
their index entries too.

This applies to built-in indexes, custom indexes, and extension-owned indexes.
Kalam does not automatically translate those indexes into object-storage
indexes over Parquet files.

## pgvector

pgvector indexes such as HNSW and IVFFlat speed vector similarity search over
rows in a PostgreSQL table. IVFFlat splits vectors into lists and searches
nearby lists; HNSW builds a graph for approximate nearest-neighbor search. Both
index entries point to rows that are still resident in PostgreSQL.

When Kalam flushes old rows to cold storage:

```text
PostgreSQL hot table: row removed
pgvector index: row removed from index
Cold Parquet: row values retained in cold storage
```

The result is intentionally strict:

- Hot rows remain searchable through pgvector.
- Cold rows are not part of pgvector HNSW or IVFFlat indexes after they are
  flushed.
- Vector columns require explicit Kalam type support before they can be flushed
  safely; v0.1 does not yet include pgvector's `vector` type in the supported
  type matrix.

For v1 behavior, vector search should be treated as hot-only unless a
Kalam-managed cold-vector mode is explicitly enabled.

## ParadeDB and BM25

ParadeDB and BM25-style indexes follow the same boundary. They index data that
is resident in PostgreSQL. They do not automatically index Kalam's external
Parquet cold files.

Kalam's current product promise is ordinary PostgreSQL app tables that can
retain history cheaply, not that every PostgreSQL extension index follows rows
into object storage.

## Supported Search Modes

### Hot-only search

This is the default and safest v1 behavior for pgvector queries:

```sql
SELECT *
FROM documents
ORDER BY embedding <-> $query_embedding
LIMIT 20;
```

That query searches only rows still hot in PostgreSQL. It is a good fit for
recent messages, recent memories, active user documents, and fresh
recommendations. It is not a complete search over archived cold history.

### Cold exact scan

For narrow filters with a small amount of cold data, Kalam can later support
exact vector scans by reading candidate Parquet segments, computing distances in
Rust, and merging cold top-k results with hot pgvector results.

This can work for user-scoped queries such as:

```sql
WHERE user_id = 'u_123'
  AND created_at > now() - interval '1 year'
```

It is not appropriate for global semantic search over all users or millions of
cold vectors.

### Cold vector side index

The future path is a Kalam-managed cold-vector engine. On flush, Kalam can write
a segment-level sidecar vector index next to each Parquet segment:

```text
s3://bucket/kalam/documents/user_id=u1/segment-001.parquet
s3://bucket/kalam/documents/user_id=u1/segment-001.usearch
s3://bucket/kalam/documents/user_id=u1/segment-001.manifest.json
```

Cold vector search would then:

1. Use the manifest to choose candidate cold segments.
2. Search the segment-level sidecar index.
3. Fetch matching rows from Parquet.
4. Merge cold results with hot pgvector results.

USearch is the current preferred candidate for this file-backed custom vector
index. Other embedded index implementations may be evaluated later, but the
important design rule is that cold vector indexes are Kalam-owned files, not
pgvector indexes moved out of PostgreSQL.

## Design Rule

Cold vector search should start segment-based, not as one giant global cold
index. A practical layout is per table, per user or tenant, and per time
segment:

```text
documents/user_id=123/year=2026/month=01/segment-0001.parquet
documents/user_id=123/year=2026/month=01/segment-0001.usearch
```

That keeps rebuilds, compaction, deletes, and tenant-scoped search manageable.

## Memory on small machines

Flushing millions of rows is streaming: peak extension memory tracks
**`max_rows_per_file`**, not total flush volume. Large demo/bench file sizes
(hundreds of thousands to 1M rows per Parquet segment) intentionally raise RSS;
product defaults (`max_rows_per_file = 1000`) keep the spike small. Idle
container RSS near ~200 MiB after work is usually PostgreSQL `shared_buffers`
(default 128 MB), which does not shrink while the postmaster is up.

See [Memory and small machines](performance.md#memory-and-small-machines) for
knobs (`max_parallel_flush_jobs`, async apply tick budgets, merge seen-key cap)
and a small-host checklist.

## Behavior Summary

| Feature | Hot rows | Cold rows |
|---------|----------|-----------|
| Supported `SELECT` shapes | Yes | Yes, through `KoldMergeScan` |
| Primary key enforcement | Yes | No global enforcement; winner resolution only |
| `UNIQUE` (non-PK) | Yes | No |
| Foreign keys | Yes | No |
| PostgreSQL custom indexes | Yes | No |
| pgvector index search | Yes | No |
| ParadeDB/BM25 index search | Yes | No, unless separately indexed |
| Vector column value | Yes | Planned with explicit type support |
| Exact vector scan | Yes | Possible for narrow scans, slower |
| Approximate vector search | Yes, through pgvector | Future Kalam sidecar index |

## Write and consistency semantics

Moved here from the project README. These are preview limitations, not hidden compatibility guarantees.

Foreground `INSERT`, `UPDATE`, and `DELETE` operate on the PostgreSQL heap.

Committed primary-key changes are then applied asynchronously to the latest-state mirror through logical WAL.

Use the explicit consistency fence before work that must observe source changes that committed before the fence captured its WAL boundary:

```sql
SELECT koldstore.wait_for_async_mirror();
```

Important boundaries:

- The fence does not expose the caller's uncommitted changes. In `REPEATABLE READ` or `SERIALIZABLE`, call it before establishing the snapshot that must include those commits.
- Standard DML does not currently mutate a row that exists only in cold storage.
- An unfenced update or delete can temporarily leave an older cold version visible.
- PostgreSQL row locks, system columns, native uniqueness checks, and predicate locking do not extend to cold Parquet rows.
- The mirror stores the latest state per primary key; it is not an append-only event history.
- Primary-key mutation is not supported for managed tables.
- PostgreSQL-native indexes remain attached only to hot rows.

The read path and how KoldStore differs from a warehouse or an export tool are in [architecture](architecture.md#read-semantics).
