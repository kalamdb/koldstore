# Quick Start (detailed)

This walkthrough expands the short Docker demo in the [README](../README.md).
It configures KoldStore's two storage tiers: PostgreSQL for the hot working set
and local Parquet files for cold historical rows. Local filesystem storage lets
you try the extension without S3.

## 0. Shared preload (required)

KoldStore installs planner hooks in `_PG_init`. Those hooks must exist in
**every** backend, or managed `SELECT`s silently fall back to heap-only scans
after flush (missing cold rows).

```bash
# Ubuntu / Debian example (merge with any existing preload list)
echo "shared_preload_libraries = 'koldstore'" | \
  sudo tee /etc/postgresql/16/main/conf.d/koldstore.conf
sudo systemctl restart postgresql@16-main   # reload is NOT enough
```

Docker release images already set this and `wal_level=logical`. Confirm:

```sql
SHOW shared_preload_libraries;          -- must include koldstore
SHOW wal_level;                         -- must be logical
SELECT koldstore.preload_status();      -- loaded_via_shared_preload = true
```

`session_preload_libraries` is **not** sufficient.

## 1. Create the extension and register storage

```sql
CREATE EXTENSION koldstore;

SELECT koldstore.register_storage(
  name         => 'local-dev',
  storage_type => 'filesystem',
  base_path    => '/tmp/koldstore-demo',
  credentials  => '{}'::jsonb,
  config       => '{}'::jsonb
);
```

## 2. Create and load a normal heap table

```sql
CREATE SCHEMA IF NOT EXISTS app;

CREATE TABLE app.messages (
  id bigint PRIMARY KEY,
  account_id bigint NOT NULL,
  title text NOT NULL,
  body text NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now()
);

INSERT INTO app.messages (id, account_id, title, body)
SELECT
  gs,
  gs % 3,
  'message-' || lpad(gs::text, 6, '0'),
  'hello from row ' || gs
FROM generate_series(1, 2000) AS gs;
```

## 3. Manage the table

```sql
SELECT koldstore.manage_table(
  table_name        => 'app.messages',
  storage           => 'local-dev',
  hot_row_limit     => 1000,
  min_flush_rows    => 1,
  max_rows_per_file => 1000,
  migration_order_by => 'id',
  auto_flush        => false
) AS manage_job_id;
```

`hot_row_limit` is how many of the newest primary keys a flush leaves hot. It
does not cap the heap by itself. With `auto_flush => false`, all 2000 rows stay
hot until the `flush_table` step below, which moves the oldest 1000 once at
least `max_rows_per_file` rows are past that target. The low `min_flush_rows`
keeps the tutorial predictable; production tables usually use `1000` or higher.
Keep `max_rows_per_file` small on low-RAM hosts — flush peak RSS scales with
that setting, not with total rows flushed. See
[Memory and small machines](performance.md#memory-and-small-machines).

Sample result:

```text
            manage_job_id
--------------------------------------
 2c2bcf44-d6ea-4b3e-b62c-cfaf18ad5225
```

Management runs inline for this table. The returned UUID is the
`migrate_backfill` job id in `koldstore.jobs`.

### Mirror capture and consistency

`manage_table` always configures committed-WAL capture. It requires PostgreSQL
to start with `wal_level=logical`. That server setting and restart are the only
manual administrator step. Do **not** create a publication or logical slot
yourself: `CREATE EXTENSION` ensures the empty publication, and the first
`manage_table` creates the database's slot before changing the table or
KoldStore catalogs. Provisioning is idempotent.

Source transactions commit before mirror work. A managed-table commit wakes the
persistent WAL applier immediately; concurrent commits coalesce into one drain
rather than queueing one task per transaction. Use the explicit fence before
work that must observe every source commit visible at the start of the call:

```sql
SELECT koldstore.wait_for_async_mirror();
```

The fence covers committed WAL only; it cannot expose the caller's uncommitted
changes. In `REPEATABLE READ` or `SERIALIZABLE`, run it before beginning the
transaction/snapshot that must include those commits.

Queue-mode `flush_table` does not catch the mirror up before it decides whether
work is due. That check uses the mirror as it stands, so call
`wait_for_async_mirror()` first when these inserts must count; otherwise the
call can return `not_due` while apply is still behind. Once a job is running,
the executor applies committed WAL before it selects rows.

To remove the logical slot and publication, first unmanage every managed table and then run:

```sql
SELECT koldstore.disable_async_mirror();
```

The cleanup function is idempotent and refuses to run while an active managed
table depends on the infrastructure. A later `manage_table` recreates it
automatically. See [Mirror capture](architecture/mirror-capture.md)
for consistency, WAL-retention, monitoring, and recovery details.

The application table is still the table you created:

```sql
SELECT id, account_id, title
FROM app.messages
ORDER BY id
LIMIT 3;
```

```text
 id | account_id |     title
----+------------+----------------
  1 |          1 | message-000001
  2 |          2 | message-000002
  3 |          0 | message-000003
```

## 4. Latest-state mirror (optional inspection)

Management also creates `koldstore.app_messages__cl` (the source schema and
table name joined with `_`), a latest-state mirror with
one metadata row per primary key. It stores the key columns plus `seq` and
`op`; it does not duplicate full application row payloads. The mirror follows
committed WAL and may briefly lag; the worker and consistency fence close that
gap before flush or any caller-selected committed-change boundary. The fence
does not expose uncommitted work. Full semantics live in the
[architecture docs](architecture.md).

```sql
SELECT id, seq, op
FROM koldstore.app_messages__cl
ORDER BY id
LIMIT 3;
```

```text
 id |        seq         | op
----+--------------------+----
  1 | 332882280164896768 |  1
  2 | 332882280169091072 |  1
  3 | 332882280173285376 |  1
```

With 2000 keys, `hot_row_limit => 1000`, and `auto_flush => false`, all rows
are still hot immediately after management. Nothing is cold yet:

```sql
SELECT
  (koldstore.table_status(table_name => 'app.messages')::jsonb->>'hot_rows')::int AS hot_rows,
  (koldstore.table_status(table_name => 'app.messages')::jsonb->>'mirror_rows')::int AS mirror_rows,
  (koldstore.table_status(table_name => 'app.messages')::jsonb->>'cold_row_count')::int AS cold_row_count;
```

```text
 hot_rows | mirror_rows | cold_row_count
----------+-------------+----------------
     2000 |        2000 |              0
```

## 5. Flush to cold

`koldstore.flush_table` returns jsonb. In the default queue mode it does not
wait for a worker. Call `wait_for_async_mirror` first so the mirror has the
inserted keys; otherwise the due-check can still return `not_due`. With these
settings, 1000 of the 2000 keys are eligible. Checked on PostgreSQL 18. The
job id changes every run:

```sql
SELECT koldstore.wait_for_async_mirror();
SELECT jsonb_pretty(koldstore.flush_table(table_name => 'app.messages'));
```

```text
{
    "ok": true,
    "error": null,
    "force": false,
    "job_id": "95cdf865-4bd9-40ec-8b70-21999b2335b0",
    "reason": "job durably enqueued; supervisor dispatches a one-shot executor after commit",
    "status": "queued",
    "execution": "queue",
    "rows_flushed": null,
    "estimated_rows": 1000
}
```

Poll the job until it completes:

```sql
SELECT status, rows_flushed
FROM koldstore.jobs
WHERE id = '95cdf865-4bd9-40ec-8b70-21999b2335b0'::uuid;
```

```text
  status   | rows_flushed
-----------+--------------
 completed |         1000
```

The application table still returns every row, including the cold ones:

```sql
SELECT count(*) FROM app.messages;
```

```text
 count
-------
  2000
```

Failures also show up as `WARNING` in the PostgreSQL log.

Cold files, once a flush publishes them, are written below the storage root:

```text
/tmp/koldstore-demo/app/messages/
  manifest.json
  001/segment-0001-<8-hex>.parquet
```

Schedule periodic flush with [pg_cron](operations/scheduling.md).

## 6. Describe table stats

```sql
SELECT jsonb_pretty(koldstore.table_status(table_name => 'app.messages'));
```

After the flush above, `hot_rows` is 1000, `mirror_rows` is 1000,
`cold_row_count` is 1000, `cold_segment_count` is 1, and `manifest_state` is
`in_sync`.

Field meanings, sample JSON, and job-progress queries are in
[`koldstore.table_status`](sql-api.md#koldstoretable_status).

## 7. Explain a managed query

KoldStore-managed reads show up in `EXPLAIN` as `Custom Scan (KoldMergeScan)`.

```sql
EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, BUFFERS OFF)
SELECT id, title
FROM app.messages
WHERE title = 'message-000007';
```

Sample output:

```text
Custom Scan (KoldMergeScan) on messages (actual rows=1 loops=1)
  Filter: (title = 'message-000007'::text)
  Manifest: app/messages/manifest.json, 0.479 ms
  Parquet segment: app/messages/001/segment-0001-<8-hex>.parquet, 12 rows, 0.485 ms
 Planning Time: 0.025 ms
 Execution Time: 7.884 ms
```

The result is still normal SQL:

```sql
SELECT id, title
FROM app.messages
WHERE title = 'message-000007';
```

```text
 id |     title
----+----------------
  7 | message-000007
```

## Shared and user tables

`manage_table` supports two table types.

| Type     | Use when                                        | Cold layout                          |
| -------- | ----------------------------------------------- | ------------------------------------ |
| `shared` | Every query may see the same table-wide archive | `{namespace}/{tableName}/`           |
| `user`   | Rows are scoped to a tenant or user             | `{namespace}/{tableName}/{scopeId}/` |

User-scoped tables require a `scope_column` and a session `koldstore.user_id`
value. Reads and writes fail closed when the scope is missing or mismatched.

```sql
SELECT koldstore.manage_table(
  table_name     => 'app.user_messages',
  storage        => 'local-dev',
  hot_row_limit  => 1000,
  max_rows_per_file => 1000,
  table_type     => 'user',
  scope_column   => 'user_id',
  migration_order_by => 'id'
);

SET koldstore.user_id = 'user-123';
```

## Storage backends

| Provider             | `storage_type` | Example `base_path`         | Cargo feature |
| -------------------- | -------------- | --------------------------- | ------------- |
| Local filesystem     | `filesystem`   | `/var/lib/koldstore`        | (always)      |
| Amazon S3 / MinIO    | `s3`           | `s3://bucket/prefix/`       | `s3`          |
| Google Cloud Storage | `gcs`          | `gs://bucket/prefix/`       | `gcs`         |
| Azure Blob           | `azure`        | `azure://container/prefix/` | `azure`       |

All I/O goes through `object_store`; each cloud kind is a thin catalog → builder
factory. Enable backends when installing the extension, for example
`--features "pg16 cloud"` (or `s3` / `gcs` / `azure` individually).

Example S3-compatible registration:

```sql
SELECT koldstore.register_storage(
  name         => 'local-minio',
  storage_type => 's3',
  base_path    => 's3://koldstore-test/',
  credentials  => '{"access_key_id":"minioadmin","secret_access_key":"minioadmin"}'::jsonb,
  config       => '{"endpoint":"http://localhost:9000","region":"us-east-1","path_style":true}'::jsonb
);
```

Example GCS registration (service account JSON key string, or nested object):

```sql
SELECT koldstore.register_storage(
  name         => 'gcs-prod',
  storage_type => 'gcs',
  base_path    => 'gs://koldstore-prod/cold/',
  credentials  => '{"service_account_key":"{...}"}'::jsonb,
  config       => '{}'::jsonb
);
```

Example Azure Blob registration:

```sql
SELECT koldstore.register_storage(
  name         => 'azure-prod',
  storage_type => 'azure',
  base_path    => 'azure://koldstore/cold/',
  credentials  => '{"account_name":"myaccount","access_key":"..."}'::jsonb,
  config       => '{}'::jsonb
);
```

`abfs://filesystem@account.dfs.core.windows.net/prefix` is also accepted for Azure.
