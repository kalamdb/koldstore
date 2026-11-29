# pg-koldstore Development

## Full local aggregator

```bash
scripts/run-all-tests.sh
```

Runs fmt, clippy, workspace unit tests (nextest), pgrx compile/install,
in-server `#[pg_test]` via nextest, E2E (WAL-only capture, nextest),
examples, storage comparison, SQL regression, memory checks, and a short
benchmark. Use `--skip-*` flags to narrow the run; example/storage sizing
defaults match CI (`2000` / `10000` rows).

## Local Build

Debug builds use `debug = "line-tables-only"` (file/line backtraces, no full
DWARF). The repo `rust-toolchain.toml` is nightly so `.cargo/config.toml` can
use `-Z threads=8` for the parallel frontend. Optional Cranelift for local
`profile.dev` (nightly only; not committed, because Cargo 1.99.1 rejects that
unstable profile key):

```bash
export CARGO_PROFILE_DEV_CODEGEN_BACKEND=cranelift
```

Release / `release-pg` profiles stay on LLVM. CI and the `rust:1.99.1` Docker
image set `RUSTUP_TOOLCHAIN=1.99.1` (so they ignore the nightly
`rust-toolchain.toml`) and clear `CARGO_ENCODED_RUSTFLAGS` so those jobs never
pass `-Z` to stable rustc.

```bash
cargo fmt --all
cargo check --workspace --all-targets --no-default-features
cargo nextest run --workspace --no-default-features \
  --exclude e2e --exclude examples --exclude storage-comparison \
  --exclude pg-koldstore-benchmarks --exclude koldstore-memory-tests \
  --exclude stress
```

`e2e`, `examples`, `storage-comparison`, and `stress` need a prepared pgrx PostgreSQL; run them via `scripts/run-pg-e2e.sh`, `scripts/run-examples.sh`, `scripts/run-storage-comparison.sh`, and `scripts/run-chat-penetration.sh`.

## Code-health audit

Run these independently so each signal remains actionable:

```bash
# Unused direct dependencies. `#[path]`-included test modules are documented
# through package-level cargo-machete ignores.
cargo machete --with-metadata

# Complexity. With no LCOV file, .cargo-crap.toml reports cyclomatic
# complexity directly instead of assuming zero coverage.
cargo crap --workspace --top 40

# Exact normalized copy/paste blocks (report-only by default).
scripts/find-rust-duplicates.py crates tests

# Compiler-backed redundancy and complexity checks.
cargo clippy -p pg_koldstore --no-default-features --features pg16 -- \
  -W clippy::complexity -W clippy::perf -W clippy::redundant_clone
```

When LCOV data is available, pass it to `cargo crap --lcov path/to/lcov.info`
to combine complexity with real line coverage. Use `--baseline` and
`--fail-regression` for CI or review gates; do not fail legacy code merely
because it predates the current threshold.

## Production-readiness test layers

```bash
# Unit
cargo nextest run --workspace --no-default-features \
  --exclude e2e --exclude examples --exclude storage-comparison \
  --exclude pg-koldstore-benchmarks --exclude koldstore-memory-tests \
  --exclude stress

# In-server pgrx #[pg_test]
RUST_TEST_THREADS=1 cargo pgrx test --manifest-path crates/pg_koldstore/Cargo.toml pg16

# KoldStore SQL regression (normalization rules in tests/sql/README.md)
scripts/run-sql-regression.sh 16

# E2E (WAL-only capture)
scripts/run-pg-e2e.sh 16

# Isolation (two-session schedules; no sleep-based races)
scripts/readiness/run-isolation.sh 16

# Crash / failpoint recovery (GUC koldstore.failpoint; see failpoints.rs)
scripts/readiness/run-crash-recovery.sh 16
# Full matrix: KOLDSTORE_CRASH_FULL_MATRIX=1 scripts/readiness/run-crash-recovery.sh 16
# Real postmaster restart (serial; stops cluster):
scripts/readiness/run-postmaster-restart.sh 16

# SQLsmith (skips if not installed). CI default 30s; nightly may use 600.
KOLDSTORE_SQLSMITH_SECONDS=30 scripts/readiness/run-sqlsmith.sh 16

# Differential SQLsmith compare (baseline vs managed; skips if sqlsmith missing)
KOLDSTORE_DIFF_STATE=mixed scripts/readiness/run-differential-sqlsmith.sh 16

# Integrity (pg_amcheck if available + KS catalog queries)
scripts/readiness/run-integrity-checks.sh 16

# Optional upstream PG installcheck — external confidence signal only
scripts/readiness/run-upstream-pg-regress.sh 16

# Optional Toxiproxy+MinIO network faults (Docker; does not vendor Toxiproxy)
# scripts/ci/start-toxiproxy.sh
# cargo nextest run -p e2e -E 'test(failure_injection::)'

# HammerDB (skips if not installed; manage append-heavy tables only)
scripts/readiness/run-hammerdb.sh 16

# Readiness report (never claims "production safe")
scripts/readiness/run-readiness-report.sh 16
```

Nightly workflow: `.github/workflows/nightly-readiness.yml` (isolation, crash
with executor SIGKILL, postmaster restart, SQLsmith, differential compare,
integrity).
Weekly long tests: `.github/workflows/weekly-long-tests.yml` (full crash
matrix, toxiproxy, soak, longer SQLsmith — suites PR CI skips). Scheduled
runs use PostgreSQL 16; manual `workflow_dispatch` exposes checkboxes to
multi-select PostgreSQL 15–19.
Weekly HammerDB: `.github/workflows/weekly-hammerdb.yml`.
External-tool layout: `docs/plans/2026-07-21-testing-gaps-external-tools.md`.
Script layout: `scripts/README.md` (everyday runners at top level; readiness/CI/build in subfolders).

PR / main CI: `.github/workflows/ci.yml` runs fmt/clippy/unit and
`cargo pgrx test` across PostgreSQL 15–19. E2E covers PostgreSQL 15–19 with
WAL-only capture. Examples, storage comparison, and SQL regression retain
their PostgreSQL matrix. Manual workflow runs expose a PostgreSQL dropdown
(`All`, 15, 16, 17, 18, or 19). Pull requests also build release packages for
every supported major.

The extension crate is structured so pure Rust tests compile without a local PostgreSQL install. PostgreSQL-specific pgrx builds use the `pg15`, `pg16`, `pg17`, `pg18`, or `pg19` feature when `cargo pgrx` is configured.

## pgrx Setup

```bash
cargo install cargo-pgrx
cargo pgrx init
scripts/run-pg-e2e.sh
```

The SQL extension name is `koldstore`; public SQL lives in the `koldstore` schema. The local pgrx E2E runner installs the extension into a **template database**, clones `KOLDSTORE_E2E_THREADS` (default **4**) worker databases (`koldstore_pgrx_e2e_w0` …), and runs the E2E crate with matching `--test-threads`. Each fixture maps `NEXTEST_TEST_GLOBAL_SLOT` onto a worker DB so WAL capture (one slot/worker/apply lock per database) can run in parallel safely. Schema-only isolation on a shared DB is not enough for WAL apply, and an in-process pool cannot coordinate nextest's process-per-test model. Prefer `scripts/run-pg-e2e.sh` for multi-process E2E; use
`RUST_TEST_THREADS=1 cargo pgrx test` for in-server `#[pg_test]` modules under
`crates/pg_koldstore/src/pg_tests/` (one shared DB/slot; parallel tests race).

## Local pgrx PostgreSQL Matrix

```bash
scripts/run-pgrx-matrix.sh
```

The matrix runner executes non-E2E workspace tests once, then loops over PostgreSQL 15, 16, 17, 18, and 19 for pgrx feature clippy, extension install, and E2E checks. Use `scripts/run-pgrx-matrix.sh --download-missing` to let cargo-pgrx download missing PostgreSQL versions. On local machines without ICU development packages, add `--without-icu` for downloaded PostgreSQL builds.

For a single version, use `scripts/run-pg-e2e.sh 18`; use `scripts/run-pgrx-matrix.sh --pg-versions 18` for the version matrix. After the E2E runner prepares the worker-database pool and installs the extension, it executes the E2E crate with `KOLDSTORE_E2E_DB_POOL=1`. Override parallelism with `KOLDSTORE_E2E_THREADS=8`. Set `KOLDSTORE_E2E_SOAK=1` (optional `KOLDSTORE_E2E_SOAK_SECONDS`, default 45) to run the longer mixed-load soak; without it the soak fixture still runs for a few seconds.

Every E2E test now calls a shared pgrx gate before running. The gate connects to the configured PostgreSQL port, verifies the server major version and listening port, and ensures `koldstore` is installed in the E2E database. If pgrx PostgreSQL is stopped or unreachable, the suite fails fast instead of letting contract-only tests pass.

## MinIO / S3-backed E2E

Most E2E fixtures use local filesystem cold storage. The `flush_minio` test exercises flush + merge-scan against a real S3-compatible MinIO endpoint. It is opt-in and skipped unless enabled:

```bash
# Start MinIO + create the koldstore-test bucket (Docker required):
bash scripts/ci/start-minio.sh

export KOLDSTORE_MINIO=1
export KOLDSTORE_MINIO_ENDPOINT=http://127.0.0.1:9000
export KOLDSTORE_MINIO_ACCESS_KEY=minioadmin
export KOLDSTORE_MINIO_SECRET_KEY=minioadmin
export KOLDSTORE_MINIO_BUCKET=koldstore-test

scripts/run-pg-e2e.sh 16
```

CI starts MinIO before the pgrx E2E job so `flush_minio` runs on every PostgreSQL matrix entry.

Low-level storage-client MinIO tests remain available as:

```bash
KOLDSTORE_MINIO=1 cargo nextest run -p koldstore-storage --test storage_minio
```

## Published try-it Docker image

Release builds can publish prebuilt `koldstore` and `pg_cron` (no extension
rebuild) to Docker Hub (`kalamdb/pg-koldstore`) and GitHub Packages / GHCR
(`ghcr.io/kalamdb/pg-koldstore`). Enable `docker_push` on the Release workflow
after setting `DOCKERHUB_USERNAME` and `DOCKERHUB_TOKEN` (GHCR uses the workflow
`GITHUB_TOKEN`). The Hub token needs `read`/`write`/`delete` scope so the job
can update the repository overview from `docker/image-description.txt` after a
successful push.

```bash
docker pull kalamdb/pg-koldstore:latest   # PostgreSQL 18, amd64+arm64
docker run --rm -e POSTGRES_PASSWORD=postgres -p 5432:5432 kalamdb/pg-koldstore:latest
# same tags: ghcr.io/kalamdb/pg-koldstore:latest
# pg19: amd64+arm64. pg16 and pg17: amd64.
# psql postgres://postgres:postgres@127.0.0.1:5432/koldstoredb
# koldstore is created on first boot; built-in auto-flush handles hot_row_limit
# pg_cron is optional if you want to schedule manual flush_table yourself
```

Local source builds still use `docker/run.sh` / `docker/Dockerfile` (compiles the
extension). The release image uses `docker/Dockerfile.release` (default
`PG_MAJOR=18`) and `docker/test-release-image.sh`. Published floating tags are
`latest` and `pg18` (amd64+arm64), `pg19` (amd64+arm64), and `pg16` / `pg17`
(amd64). A Release run includes PG17 only when `docker_push_pg17` is true.
Docker Hub overview content lives in
`docker/image-description.txt` and is synced by the Release workflow — not from
the project `README.md`.

## pg_cron periodic flush (manual)

Flush is on-demand unless you schedule it. Operator recipe:
[operations/scheduling.md](operations/scheduling.md).

Extension install and the production GUC baseline are documented in
[operations/upgrade.md](operations/upgrade.md). Catalog DDL changes during
development go into `crates/pg_koldstore/sql/koldstore--0.1.0.sql` directly
(no packaged `ALTER EXTENSION … UPDATE` edges in beta).

To verify that recipe against local pgrx PostgreSQL (builds/installs `pg_cron`
if needed, waits for a one-minute cron tick):

```bash
scripts/readiness/run-test-with-cron.sh
scripts/readiness/run-test-with-cron.sh --pg-version 16
scripts/readiness/run-test-with-cron.sh --skip-prepare   # reuse an already-prepared DB
```

This is intentionally outside the default E2E/CI loop because `pg_cron` needs
`shared_preload_libraries` and a ~1–2 minute wait for the scheduler.

## Benchmark Thresholds

Hot DML benchmark scenarios compare a plain heap table with an equivalent pg-koldstore managed table. The release threshold is at most 10 percent overhead for hot INSERT, UPDATE, and DELETE paths that do not require cold lookup. PK cold lookup pruning must skip at least 90 percent of row groups in the benchmark fixture.

## Memory Checks

```bash
tests/memory/run_memory_checks.sh
```

Runs probe unit tests, then the deep E2E leak gates in
`tests/e2e/suite/memory_leak.rs` (flush + hot DML + merge-scan SELECT loops;
MinIO parquet reads when `KOLDSTORE_MINIO=1`), peak-spike gates, and
per-process WAL/flush footprint gates. Also prints a plain-Postgres vs
koldstore comparison table (idle / DML / hot-only / flush / hot+cold) with
context+RSS before/after/Δ/spike columns. Snapshots use
`pg_backend_memory_contexts` plus process RSS. Set
`KOLDSTORE_MEMORY_SKIP_E2E=1` for unit probes only. See
`tests/memory/heap_profile.md` for budgets and overrides.
