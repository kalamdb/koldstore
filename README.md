# KoldStore

Keep the hot working set in PostgreSQL. Move historical rows to compressed Parquet. Keep querying the original table.

<p align="center">
  <a href="https://github.com/kalamdb/koldstore/actions/workflows/ci.yml">
    <img
      src="https://github.com/kalamdb/koldstore/actions/workflows/ci.yml/badge.svg"
      alt="CI"
    />
  </a>
  <a href="https://github.com/kalamdb/koldstore/releases">
    <img
      src="https://img.shields.io/github/v/release/kalamdb/koldstore?include_prereleases&amp;label=release"
      alt="Latest release, including prereleases"
    />
  </a>
  <img
    src="https://img.shields.io/badge/PostgreSQL-15%E2%80%9319-336791"
    alt="PostgreSQL 15–19"
  />
  <a href="https://hub.docker.com/r/kalamdb/pg-koldstore">
    <img
      src="https://img.shields.io/badge/Docker%20Hub-kalamdb%2Fpg--koldstore-2496ED?logo=docker&amp;logoColor=white"
      alt="Docker Hub kalamdb/pg-koldstore"
    />
  </a>
  <a href="LICENSE">
    <img
      src="https://img.shields.io/badge/license-Apache--2.0-blue.svg"
      alt="Apache License 2.0"
    />
  </a>
</p>

<p align="center">⭐ Star the repository to follow experiments, benchmarks, architectural decisions, and progress toward a production-ready implementation.</p>

> [!WARNING]
> **KoldStore is an open research project with a working experimental implementation. It is not production-ready.**
>
> The current implementation can manage existing tables, capture committed changes, flush historical rows to Parquet, and query supported hot and cold data through the original table.
>
> Direct cold-row DML, compaction, coordinated backup and recovery, broader schema evolution, and several execution optimizations remain under active research.

PostgreSQL tables that keep years of history — messages, audit logs, AI traces, completed workflows, telemetry — stay large forever. The recent working set is small. The older rows still have to be queryable, but they do not have to stay in the heap, the indexes, or every `VACUUM`.

That move has a cost. On a short HammerDB TPROC-C run (PostgreSQL 18, release build, 2 warehouses, 2 virtual users, 2 minutes, only `HISTORY` managed, commit `166efdc`) mean NOPM was about 21% lower than plain PostgreSQL on the same VM and the same seed. A draft single-sample 10 million-row comparison (2026-08-07, git `b220d79339ac`, not a 6-rep publication; treat query rates as noisy) went from 5.85 GiB to 670.82 MiB, and `VACUUM (FULL, ANALYZE)` from 142 s to 3.86 s. Method and the full table: [RESULTS.md](docs/benchmarks/RESULTS.md).

- The hot working set stays in PostgreSQL.
- Historical rows move to compressed Parquet.
- Supported reads still use the original table.
- Manage only the tables that grow forever.
- Local filesystem storage works today. S3/MinIO, GCS, and Azure Blob are still being hardened.

[Try it](#try-it) · [Contributing](CONTRIBUTING.md) · [Code of conduct](CODE_OF_CONDUCT.md) · [Security](SECURITY.md) · [License](LICENSE) · [Good first issues](https://github.com/kalamdb/koldstore/issues?q=is%3Aissue+is%3Aopen+label%3A%22good+first+issue%22)

## Contents

- [A long-run storage win](#a-long-run-storage-win)
- [Try it](#try-it)
- [What works today](#what-works-today)
- [How it works](#how-it-works)
- [Not a good fit yet](#not-a-good-fit-yet)
- [Requirements](#requirements)
- [Longer notes](#longer-notes)
- [License](#license)

## A long-run storage win

The useful result is a smaller hot heap as history accumulates, not a higher transaction rate on a fresh table.

Draft single-sample storage comparison, 2026-08-07, git `b220d79339ac`. PostgreSQL 16, 10 million rows, a 100,000-row hot limit, about 9.9 million rows flushed, zstd Parquet. One sample per side. This is not a 6-rep publication; treat the query rates as noisy. Full results: [RESULTS.md](docs/benchmarks/RESULTS.md). Method: [benchmarks/README.md](docs/benchmarks/README.md).

| Metric | PostgreSQL only | PostgreSQL + KoldStore |
|---|---:|---:|
| Total hot + cold footprint | 5.85 GiB | 670.82 MiB |
| PostgreSQL-resident footprint | 5.85 GiB | 72.23 MiB |
| Index footprint | 414.86 MiB | 11.45 MiB |
| `VACUUM (FULL, ANALYZE)` | 142.22 s | 3.86 s |
| Foreground insert throughput | 100,214 rows/s | 96,867 rows/s |
| Foreground update throughput | 86,487 rows/s | 57,131 rows/s |
| Hot point-query p99 | 339 µs | 486 µs |
| Cold point-query p99 | 283 µs | 3.02 ms |

HammerDB TPROC-C on commit `166efdc`: PostgreSQL 18, release build, 2 warehouses, 2 virtual users, 2 minutes, only `HISTORY` managed. Mean NOPM was about 21% lower than plain PostgreSQL on the same VM and the same seed. That short run is the offload cost.

A smaller CI storage bench on the same commit (10,000 rows, 8,000 flushed) moved the same way: hot heap plus the `__cl` mirror 1.27 MiB versus 5.59 MiB plain; total hot and cold storage 2.15 MiB versus 6.42 MiB; `VACUUM` 43.7 ms versus 303.8 ms.

Cold point lookups and mixed reads are slower than native B-tree access, and updates cost more. Flush peak RSS scales with `max_rows_per_file`, not with the number of rows flushed. See [Memory and small machines](docs/performance.md#memory-and-small-machines).

```text
Original PostgreSQL table
├── Hot working set → PostgreSQL heap and native indexes
└── Historical rows → Parquet on filesystem or object storage
```

<p align="center">
  <img
    src="image.png"
    alt="KoldStore tiered storage architecture"
    width="900"
  />
</p>

<p align="center">
  <img
    src="docs/assets/koldstore-demo.gif"
    alt="KoldStore moves historical PostgreSQL rows to Parquet while queries continue using the original table"
    width="900"
  />
</p>

## Try it

`latest` is PostgreSQL 18. The same tags exist on Docker Hub and on `ghcr.io/kalamdb/pg-koldstore`.

| Tag | PostgreSQL | Architectures |
|---|---|---|
| `latest`, `pg18` | 18 | amd64 and arm64 |
| `pg19` | 19 | amd64 and arm64 |
| `pg16` | 16 | amd64 |
| `pg17` | 17 | amd64; published only when that Release run sets `docker_push_pg17`. `0.1.12-preview.0` did. |

```bash
docker pull kalamdb/pg-koldstore:latest

docker run --rm \
  --name koldstore \
  -e POSTGRES_PASSWORD=postgres \
  -p 5432:5432 \
  kalamdb/pg-koldstore:latest
```

```bash
psql postgres://postgres:postgres@127.0.0.1:5432/koldstoredb
```

The image already includes `koldstore` in `shared_preload_libraries`, sets `wal_level=logical`, and creates the extension in `koldstoredb` on first init. Register an empty directory, then manage an ordinary heap table. The reloptions are prefixed: `koldstore_hot_row_limit`, `koldstore_min_flush_rows`, and `koldstore_max_rows_per_file`.

```sql
SELECT koldstore.register_storage(
  name         => 'local-dev',
  storage_type => 'filesystem',
  base_path    => '/tmp/koldstore-demo',
  credentials  => '{}'::jsonb,
  config       => '{}'::jsonb
);

CREATE TABLE messages (
  id         bigint PRIMARY KEY,
  body       text NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now()
);

ALTER TABLE messages SET (
  koldstore_enabled           = true,
  koldstore_storage           = 'local-dev',
  koldstore_hot_row_limit     = 1000,
  koldstore_min_flush_rows    = 1,
  koldstore_max_rows_per_file = 1000
);

-- Default auto-flush would also move these rows. Turn it off so the
-- flush_table call below is the one that writes Parquet.
SELECT koldstore.set_table_auto_flush('messages'::regclass, false);

INSERT INTO messages (id, body)
SELECT gs, 'row ' || gs FROM generate_series(1, 2000) AS gs;

-- The mirror must see the inserts before flush_table decides the work is due.
SELECT koldstore.wait_for_async_mirror();
SELECT jsonb_pretty(koldstore.flush_table(table_name => 'messages'::regclass));
```

A Parquet file is written when at least `max_rows_per_file` rows (1000 here) are past the hot limit. Two thousand inserts leave 1000 eligible rows. Queue mode returns as soon as the job is durable. Checked on PostgreSQL 18. The job id changes every run:

```text
{
    "ok": true,
    "error": null,
    "force": false,
    "job_id": "0f6a0c96-b78b-412a-b953-0a06d2f9b6a9",
    "reason": "job durably enqueued; supervisor dispatches a one-shot executor after commit",
    "status": "queued",
    "execution": "queue",
    "rows_flushed": null,
    "estimated_rows": 1000
}
```

The executor then finishes the job. On that run it completed with 1000 rows flushed:

```sql
SELECT status, rows_flushed
FROM koldstore.jobs
WHERE job_type = 'flush'
ORDER BY created_at DESC
LIMIT 1;
```

```text
  status   | rows_flushed
-----------+--------------
 completed |         1000
```

`count(*)` is unchanged, because the original table still returns the cold rows:

```sql
SELECT count(*) FROM messages;
```

```text
 count
-------
  2000
```

`table_status` shows the split. The 1000 oldest keys are cold; the newest 1000 stay hot:

```sql
SELECT
  (koldstore.table_status('messages'::regclass)::jsonb->>'hot_rows')::int AS hot_rows,
  (koldstore.table_status('messages'::regclass)::jsonb->>'cold_row_count')::int AS cold_row_count;
```

```text
 hot_rows | cold_row_count
----------+----------------
     1000 |           1000
```

`koldstore.manage_table(...)` registers the same kind of table. `ALTER TABLE ... SET` is the shorter path above. The [quickstart](docs/quickstart.md) uses `manage_table` and walks through preload, the mirror, and `EXPLAIN`. Names and defaults: [SQL API](docs/sql-api.md).

Without Docker, install a build for your PostgreSQL major from the [release assets](https://github.com/kalamdb/koldstore/releases). Set `shared_preload_libraries = 'koldstore'` and `wal_level = logical`, restart, then `CREATE EXTENSION koldstore`. The SQL above is the same after that.

## What works today

| Capability | Status |
|---|---|
| Manage existing PostgreSQL tables | ✅ Working |
| Keep application-visible schemas clean | ✅ Working |
| Query supported hot and cold rows through the original table | 🧪 Experimental |
| Native PostgreSQL foreground writes against hot rows | ✅ Working |
| Committed-WAL latest-state mirror | ✅ Working, asynchronous |
| Manual and automatic flushing | ✅ Working |
| Row-limit and age-based lifecycle policies | ✅ Working |
| Parquet writing with zstd compression | ✅ Working |
| Local filesystem storage | ✅ Working |
| S3/MinIO, GCS, and Azure Blob | 🧪 Integration hardening |
| Segment and row-group pruning | 🧪 Working baseline |
| Latest-state `changes_since` cursor | 🧪 Working baseline |
| Durable migration and flush jobs | ✅ Working baseline |
| PostgreSQL 15–19 build and experimental runtime matrix | 🧪 Tested |
| Standard DML against cold-only rows | ❌ Not supported yet |
| Global hot+cold `UNIQUE` and foreign keys | ❌ Not supported |
| Compaction | 🚧 In development |
| Coordinated backup, restore, and PITR | 🚧 In development |
| Broad schema evolution | 🚧 In development |
| Tenant-scoped object paths | 🚧 Planned |
| Versioned data branches | 🔬 Research |

## How it works

```mermaid
flowchart LR
  App[Application / ORM] --> Table[Original PostgreSQL table]

  Table --> Planner[PostgreSQL planner]
  Planner --> Hot[Native PostgreSQL hot access]
  Planner --> Merge[KoldMergeScan]

  Merge --> Hot
  Merge --> Catalog[KoldStore catalog]
  Catalog --> Cold[Parquet / object storage]

  WAL[Committed PK-only WAL] --> Applier[Persistent WAL applier]
  Applier --> Mirror[Latest-state mirror]
  Mirror --> Flush[Flush jobs]
  Flush --> Cold
```

1. The source table remains a normal PostgreSQL heap.
2. PostgreSQL continues handling foreground transactions and hot indexes.
3. A persistent per-database WAL applier consumes committed primary-key changes from logical WAL.
4. Flush jobs write eligible historical rows to immutable Parquet segments.
5. Cold visibility is published before matching hot rows are removed.
6. `KoldMergeScan` combines current hot state, cold history, and mirror metadata for supported reads.

KoldStore does not replace PostgreSQL with another database engine, and Parquet remains an open storage format. Read and write rules, and how this differs from a warehouse or an export tool, are in the [architecture notes](docs/architecture.md#read-semantics) and the [limitations](docs/limitations.md#write-and-consistency-semantics).

- [Architecture overview](docs/architecture.md)
- [Managing tables](docs/architecture/manage-table.md)
- [Mirror capture](docs/architecture/mirror-capture.md)
- [Flushing](docs/architecture/flushing-table.md)
- [Scanning managed tables](docs/architecture/scanning-table.md)
- [Crate architecture](docs/architecture/crate-architecture.md)

## Not a good fit yet

KoldStore should not currently be used for:

- Payment ledgers, balances, or inventory state
- Tables whose historical rows remain frequently mutable
- FK-heavy models requiring hot+cold referential integrity
- Schemas requiring global hot+cold non-primary-key uniqueness
- Workloads requiring native B-tree latency for archived rows
- Global vector or full-text search over cold history
- Environments that cannot install and preload a native PostgreSQL extension
- Systems that cannot tolerate cold-storage availability affecting a query

See the full [limitations](docs/limitations.md).

## Requirements

- PostgreSQL 15, 16, 17, 18, or 19
- `shared_preload_libraries = 'koldstore'`
- `wal_level = logical`
- A primary key on every managed table
- Supported PostgreSQL column types
- Filesystem or configured object storage

`shared_preload_libraries` is required for correct managed-table reads. Without the planner hook, PostgreSQL could otherwise execute an incomplete hot-only plan after rows have been flushed.

Read the following before managing a table:

- [Quickstart](docs/quickstart.md)
- [SQL API](docs/sql-api.md)
- [Limitations](docs/limitations.md)
- [Performance / small-machine memory](docs/performance.md#memory-and-small-machines)
- [Backup and operations](docs/backup-and-operations.md)

## Longer notes

Research questions, the read path, how KoldStore differs from a warehouse, the roadmap lists, and the research principles moved out of this page:

- [Research questions, roadmap, and principles](docs/roadmap.md#research-questions)
- [Read semantics and how this differs](docs/architecture.md#read-semantics)
- [Write and consistency boundaries](docs/limitations.md#write-and-consistency-semantics)

Workload reports and contribution areas are in [CONTRIBUTING.md](CONTRIBUTING.md). [Good first issues](https://github.com/kalamdb/koldstore/issues?q=is%3Aissue+is%3Aopen+label%3A%22good+first+issue%22) are labeled in the tracker. Security reports go to [SECURITY.md](SECURITY.md).

## License

[Apache License 2.0](LICENSE). Copyright 2026 KoldStore contributors.

- [LICENSE](LICENSE)
- [CONTRIBUTING.md](CONTRIBUTING.md)
- [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md)
- [SECURITY.md](SECURITY.md)
