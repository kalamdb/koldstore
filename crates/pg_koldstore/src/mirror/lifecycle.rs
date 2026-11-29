//! Logical-slot and publication lifecycle for mirror capture.
//!
//! A database owns one slot and one publication. Tables enter the publication
//! under a short source-table lock during manage_table activation so concurrent
//! DML cannot escape capture. Authoritative mirror `seq` values are allocated
//! only by the serialized WAL applier.

use std::time::Duration;

use koldstore_common::{quote_ident, QualifiedTableName};
use koldstore_supervisor::DatabaseOid;
use koldstore_wal_mirror::{
    flush_replication_origin_name as wal_flush_origin_name,
    is_flush_replication_origin as wal_is_flush_replication_origin, published_column_list,
    slot_name as wal_slot_name,
};
use pgrx::datum::DatumWithOid;

pub use koldstore_wal_mirror::PUBLICATION_NAME;

const APPLY_LOCK_NAMESPACE: i32 = 1_263_354_732;
const SLOT_PROVISION_LOCK_NAMESPACE: i32 = 1_263_354_734;
const LIFECYCLE_LOCK_NAMESPACE: i32 = 1_263_354_735;
/// Serializes PG15 flush-origin `replorigin_session_setup` within one database.
#[cfg(feature = "pg15")]
pub(crate) const FLUSH_ORIGIN_LOCK_NAMESPACE: i32 = 1_263_354_736;

/// Returns the database-scoped flush replication origin name (PG15 prune path).
#[must_use]
pub(crate) fn flush_replication_origin_name(database_oid: DatabaseOid) -> String {
    wal_flush_origin_name(database_oid.get())
}

/// Returns true when `name` is a flush-prune origin for `database_oid`.
#[must_use]
pub(crate) fn is_flush_replication_origin(name: &str, database_oid: DatabaseOid) -> bool {
    wal_is_flush_replication_origin(name, database_oid.get())
}

/// Returns the cluster-unique logical slot name for a database OID.
#[must_use]
pub(crate) fn slot_name(database_oid: u32) -> String {
    wal_slot_name(database_oid)
}

/// Prepares the database slot before `manage_table` performs transactional DDL.
///
/// PostgreSQL rejects logical-slot creation after a transaction has written.
/// This function therefore validates `wal_level` and reserves the deterministic
/// slot before the manage workflow takes locks or changes catalogs.
///
/// # Errors
///
/// Returns an error when logical decoding is disabled, installation did not
/// cannot provision the publication, the current transaction already has an
/// XID (slot creation would deadlock), or the deterministic slot name is
/// incompatible.
pub(crate) fn prepare_capture() -> Result<(), String> {
    if unsafe { pgrx::pg_sys::wal_level }
        != pgrx::pg_sys::WalLevel::WAL_LEVEL_LOGICAL as std::os::raw::c_int
    {
        return Err(
            "koldstore.manage_table requires wal_level=logical (restart PostgreSQL after changing it)"
                .to_string(),
        );
    }

    let database_oid = unsafe { pgrx::pg_sys::MyDatabaseId }.to_u32();
    let slot = slot_name(database_oid);
    // Native advisory locking and slot discovery avoid SPI assigning the
    // parent transaction an XID before the autonomous worker finds its
    // consistent point.
    native_slot_provision_lock(database_oid, true);
    let prepared = prepare_slot_locked(database_oid, &slot);
    native_slot_provision_lock(database_oid, false);
    prepared?;
    // Held until manage_table commits. Cleanup takes the same lock, preventing
    // it from removing infrastructure between slot preparation and catalog
    // activation.
    lock_database(LIFECYCLE_LOCK_NAMESPACE, database_oid)?;
    Ok(())
}

fn prepare_slot_locked(database_oid: u32, slot: &str) -> Result<(), String> {
    // Do not call SPI before creating a missing logical slot: pgrx SPI assigns
    // the parent an XID, and the slot's consistent-point search would then
    // wait for the parent while the parent waits for the provisioner.
    let slot_ready = native_slot_exists(slot);
    let publication_ready = native_publication_exists_for_provision();
    if !slot_ready || !publication_ready {
        require_no_assigned_xid_for_slot_provision()?;
        super::provision::provision_infrastructure(database_oid)?;
    }
    validate_slot(slot)?;
    if publication_exists()? {
        Ok(())
    } else {
        Err(format!(
            "async mirror provisioner did not create publication {PUBLICATION_NAME}"
        ))
    }
}

/// Slot init waits for concurrent XIDs. If this backend already wrote, the
/// provisioner blocks on us while we block on its shutdown → deadlock.
fn require_no_assigned_xid_for_slot_provision() -> Result<(), String> {
    let xid = unsafe { pgrx::pg_sys::GetCurrentTransactionIdIfAny() };
    if xid != pgrx::pg_sys::InvalidTransactionId {
        return Err(
            "async mirror slot provisioning cannot run after the current transaction has written; \
             commit preceding statements first, then call manage_table"
                .to_string(),
        );
    }
    Ok(())
}

/// Native publication probe for pre-SPI provisioning paths (no XID assigned).
pub(super) fn native_publication_exists_for_provision() -> bool {
    let name = std::ffi::CString::new(PUBLICATION_NAME).expect("publication name contains no NUL");
    unsafe { pgrx::pg_sys::get_publication_oid(name.as_ptr(), true) != pgrx::pg_sys::InvalidOid }
}

pub(super) fn publication_exists() -> Result<bool, String> {
    pgrx::Spi::get_one_with_args::<bool>(
        "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_publication WHERE pubname = $1)",
        &[DatumWithOid::from(PUBLICATION_NAME)],
    )
    .map_err(|error| error.to_string())?
    .ok_or_else(|| "publication existence query returned no row".to_string())
}

pub(crate) fn native_slot_exists(slot: &str) -> bool {
    let slot = std::ffi::CString::new(slot).expect("deterministic slot name contains no NUL");
    native_slot_exists_cstr(&slot)
}

pub(crate) fn native_slot_exists_cstr(slot: &std::ffi::CStr) -> bool {
    !unsafe { pgrx::pg_sys::SearchNamedReplicationSlot(slot.as_ptr(), true) }.is_null()
}

/// Returns the slot's `confirmed_flush` LSN from shared memory (no SPI).
///
/// Used by the applier idle gate: when insert LSN is still at or behind this
/// value there is nothing new to decode.
#[must_use]
pub(crate) fn native_slot_confirmed_flush_cstr(slot: &std::ffi::CStr) -> Option<u64> {
    let ptr = unsafe { pgrx::pg_sys::SearchNamedReplicationSlot(slot.as_ptr(), true) };
    if ptr.is_null() {
        return None;
    }
    Some(unsafe { (*ptr).data.confirmed_flush })
}

unsafe extern "C-unwind" fn advisory_lock_int4(
    call_info: pgrx::pg_sys::FunctionCallInfo,
) -> pgrx::pg_sys::Datum {
    unsafe { pgrx::pg_sys::pg_advisory_lock_int4(call_info) }
}

unsafe extern "C-unwind" fn advisory_unlock_int4(
    call_info: pgrx::pg_sys::FunctionCallInfo,
) -> pgrx::pg_sys::Datum {
    unsafe { pgrx::pg_sys::pg_advisory_unlock_int4(call_info) }
}

fn native_slot_provision_lock(database_oid: u32, acquire: bool) {
    let function = if acquire {
        advisory_lock_int4
    } else {
        advisory_unlock_int4
    };
    unsafe {
        pgrx::pg_sys::DirectFunctionCall2Coll(
            Some(function),
            pgrx::pg_sys::InvalidOid,
            pgrx::pg_sys::Datum::from(SLOT_PROVISION_LOCK_NAMESPACE),
            pgrx::pg_sys::Datum::from(database_oid as i32),
        );
    }
}

/// Publishes one managed table for WAL capture and schedules maintenance.
///
/// Publication membership is transactional with manage_table. The source table
/// should already hold a short write lock (or be empty) so concurrent DML cannot
/// escape capture between ADD TABLE and the recorded activation boundary.
///
/// # Errors
///
/// Returns an error when publication DDL fails.
pub(crate) fn activate_table(
    source: &QualifiedTableName,
    _mirror: &QualifiedTableName,
    primary_key: &koldstore_common::PrimaryKeyShape,
    order_column: Option<&str>,
) -> Result<(), String> {
    let publication = quote_ident(PUBLICATION_NAME);

    let source_oid = pgrx::Spi::get_one_with_args::<pgrx::pg_sys::Oid>(
        "SELECT $1::regclass::oid",
        &[DatumWithOid::from(source.quoted().as_str())],
    )
    .map_err(|error| error.to_string())?
    .ok_or_else(|| format!("source table {} no longer exists", source.quoted()))?;
    let is_member = pgrx::Spi::get_one_with_args::<bool>(
        "SELECT EXISTS (\
           SELECT 1 FROM pg_catalog.pg_publication_rel pr \
           JOIN pg_catalog.pg_publication p ON p.oid = pr.prpubid \
           WHERE p.pubname = $1 AND pr.prrelid = $2\
         )",
        &[
            DatumWithOid::from(PUBLICATION_NAME),
            DatumWithOid::from(source_oid),
        ],
    )
    .map_err(|error| error.to_string())?
    .unwrap_or(false);
    if !is_member {
        let published_columns = published_column_list(primary_key, order_column);
        pgrx::Spi::run(&format!(
            "ALTER PUBLICATION {publication} ADD TABLE {} ({published_columns})",
            source.quoted(),
        ))
        .map_err(|error| error.to_string())?;
    } else {
        // Renames keep publication membership by attnum; refresh the explicit
        // column list so pgoutput Relation messages use current names.
        reconcile_publication_columns(source, primary_key, order_column)?;
    }

    // Activation is transactional. The dirty scheduling bit is published only
    // after commit; abort/prepare clears it, so no foreground worker lifecycle
    // coordination or registration lock is required here.
    crate::worker::require_async_mirror_worker()?;
    Ok(())
}

/// Updates an existing publication membership's published column list after rename.
fn reconcile_publication_columns(
    source: &QualifiedTableName,
    primary_key: &koldstore_common::PrimaryKeyShape,
    order_column: Option<&str>,
) -> Result<(), String> {
    let publication = quote_ident(PUBLICATION_NAME);
    let published_columns = published_column_list(primary_key, order_column);
    pgrx::Spi::run(&format!(
        "ALTER PUBLICATION {publication} SET TABLE {} ({published_columns})",
        source.quoted(),
    ))
    .map_err(|error| error.to_string())?;
    Ok(())
}

fn validate_slot(slot: &str) -> Result<(), String> {
    let compatible = pgrx::Spi::get_one_with_args::<bool>(
        "SELECT EXISTS (\
           SELECT 1 FROM pg_catalog.pg_replication_slots \
           WHERE slot_name = $1 AND slot_type = 'logical' \
             AND plugin = 'pgoutput' AND database = pg_catalog.current_database()\
         )",
        &[DatumWithOid::from(slot)],
    )
    .map_err(|error| error.to_string())?
    .unwrap_or(false);
    if compatible {
        Ok(())
    } else {
        Err(format!(
            "async mirror slot {slot} is missing or has an incompatible database, type, or output plugin"
        ))
    }
}

/// Serializes logical decoding and explicit cleanup for one database (slot lock).
///
/// Transaction-scoped advisory lock. Flush must not hold this during Parquet
/// encode/upload — only during claim-time watermark reads (optional) and the
/// finalize fence. The WAL applier uses [`try_lock_slot`] and yields when
/// finalize already holds the lock. Finalize itself waits on the queue via
/// [`lock_slot_within`]; a try-lock poll never joins that queue, so the next
/// apply tick cuts in front for the whole deadline.
pub(crate) fn lock_slot(database_oid: u32) -> Result<(), String> {
    lock_database(APPLY_LOCK_NAMESPACE, database_oid)
}

/// Waits on the slot-lock queue until this transaction holds it or `timeout` elapses.
///
/// The caller must already be inside a transaction. On timeout the caller's
/// transaction is still usable and this returns `Ok(false)`. A granted lock is
/// held until that transaction commits.
///
/// # Errors
///
/// Returns an error when PostgreSQL cannot start the wait or evaluate the lock
/// for a reason other than `lock_timeout`.
pub(crate) fn lock_slot_within(database_oid: u32, timeout: Duration) -> Result<bool, String> {
    let previous_timeout = pgrx::Spi::get_one_with_args::<String>(
        "SELECT pg_catalog.current_setting($1)",
        &[DatumWithOid::from("lock_timeout")],
    )
    .map_err(|error| error.to_string())?
    .ok_or_else(|| "lock_timeout lookup returned no row".to_string())?;
    let timeout_ms = timeout.as_millis();
    let timeout_setting = format!("{timeout_ms}ms");

    unsafe {
        pgrx::pg_sys::BeginInternalSubTransaction(std::ptr::null());
    }
    let outcome = pgrx::PgTryBuilder::new(|| {
        set_local_guc("lock_timeout", &timeout_setting)?;
        lock_database(APPLY_LOCK_NAMESPACE, database_oid)?;
        set_local_guc("lock_timeout", &previous_timeout)?;
        Ok(true)
    })
    .catch_others(|error| {
        if lock_not_available(&error) {
            Ok(false)
        } else {
            Err(format!("slot lock wait: {}", caught_message(&error)))
        }
    })
    .catch_rust_panic(|error| Err(format!("slot lock wait panic: {}", caught_message(&error))))
    .execute();

    let release = matches!(outcome, Ok(true));
    unsafe {
        if pgrx::pg_sys::GetCurrentTransactionNestLevel() > 1 {
            if release && !pgrx::pg_sys::IsAbortedTransactionBlockState() {
                pgrx::pg_sys::ReleaseCurrentSubTransaction();
            } else {
                pgrx::pg_sys::RollbackAndReleaseCurrentSubTransaction();
            }
        }
    }
    if unsafe { pgrx::pg_sys::IsAbortedTransactionBlockState() } {
        return Err("slot lock wait aborted the transaction".to_string());
    }
    outcome
}

fn set_local_guc(name: &str, value: &str) -> Result<(), String> {
    pgrx::Spi::run_with_args(
        "SELECT pg_catalog.set_config($1, $2, true)",
        &[DatumWithOid::from(name), DatumWithOid::from(value)],
    )
    .map_err(|error| error.to_string())
}

fn lock_not_available(error: &pgrx::pg_sys::panic::CaughtError) -> bool {
    use pgrx::pg_sys::errcodes::PgSqlErrorCode;
    use pgrx::pg_sys::panic::CaughtError;

    let report = match error {
        CaughtError::PostgresError(report) | CaughtError::ErrorReport(report) => report,
        CaughtError::RustPanic { ereport, .. } => ereport,
    };
    report.sql_error_code() == PgSqlErrorCode::ERRCODE_LOCK_NOT_AVAILABLE
        || report.message().contains("lock timeout")
}

fn caught_message(error: &pgrx::pg_sys::panic::CaughtError) -> String {
    use pgrx::pg_sys::panic::CaughtError;

    match error {
        CaughtError::PostgresError(report) | CaughtError::ErrorReport(report) => {
            report.message().to_string()
        }
        CaughtError::RustPanic { ereport, .. } => ereport.message().to_string(),
    }
}

/// Non-blocking variant of [`lock_slot`].
///
/// Returns `true` when this transaction now holds the lock (including when the
/// same backend already held it). Returns `false` when another backend holds it.
///
/// # Errors
///
/// Returns an error when PostgreSQL cannot evaluate the advisory lock query.
pub(crate) fn try_lock_slot(database_oid: u32) -> Result<bool, String> {
    try_lock_database(APPLY_LOCK_NAMESPACE, database_oid)
}

/// How long flush finalize waits on the slot-lock queue before failing the job.
pub(crate) const SLOT_LOCK_WAIT: Duration = Duration::from_secs(10);

/// Poll interval while waiting for another backend to release the logical slot.
const SLOT_INACTIVE_POLL: Duration = Duration::from_millis(10);
/// Abort-window wait only: locks are released before `ReplicationSlotRelease`.
const SLOT_INACTIVE_MAX_WAIT: Duration = Duration::from_secs(2);

/// Returns the PID holding `slot`, if any.
fn slot_active_pid(slot: &str) -> Result<Option<i32>, String> {
    // Scalar subquery always returns exactly one row (NULL when missing), so SPI
    // never hits "SpiTupleTable positioned before the start or after the end".
    pgrx::Spi::get_one_with_args::<i32>(
        "SELECT (SELECT active_pid FROM pg_catalog.pg_replication_slots WHERE slot_name = $1)",
        &[DatumWithOid::from(slot)],
    )
    .map_err(|error| error.to_string())
}

/// Waits until `slot` is missing or has no `active_pid`.
///
/// PostgreSQL's SQL slot APIs (`pg_logical_slot_peek_*`,
/// `pg_replication_slot_advance`, `pg_drop_replication_slot`) acquire with
/// `nowait=true` and ERROR immediately when another PID holds the slot. Callers
/// must already hold [`lock_slot`] so only abort/exit windows (locks released
/// before `ReplicationSlotRelease`) can still show an active PID. Also used by
/// apply before peek/advance after a worker terminate.
///
/// # Errors
///
/// Returns an error when the slot stays active longer than
/// [`SLOT_INACTIVE_MAX_WAIT`].
pub(super) fn wait_until_slot_inactive(slot: &str) -> Result<(), String> {
    let deadline = std::time::Instant::now() + SLOT_INACTIVE_MAX_WAIT;
    loop {
        match slot_active_pid(slot)? {
            // Slot gone, or present with NULL active_pid.
            None => return Ok(()),
            Some(pid) if pid == unsafe { pgrx::pg_sys::MyProcPid } => {
                // We already own it (should not happen before peek/drop).
                return Ok(());
            }
            Some(_) => {
                if std::time::Instant::now() >= deadline {
                    return Err(format!(
                        "replication slot {slot} stayed active for longer than {}s",
                        SLOT_INACTIVE_MAX_WAIT.as_secs()
                    ));
                }
                std::thread::sleep(SLOT_INACTIVE_POLL);
                // Allow CANCEL / postmaster death between polls.
                pgrx::check_for_interrupts();
            }
        }
    }
}

/// Temporarily disables WAL-service restarts while teardown removes the slot.
/// If any cleanup step fails, Drop restores the requirement and requests
/// supervisor recovery so a surviving slot is not left without its applier.
struct WalServiceDisableGuard {
    database_oid: u32,
    restore_on_drop: bool,
}

impl WalServiceDisableGuard {
    fn new(database_oid: u32) -> Self {
        crate::worker::wal::disable(database_oid);
        Self {
            database_oid,
            restore_on_drop: true,
        }
    }

    fn disarm(&mut self) {
        self.restore_on_drop = false;
    }
}

impl Drop for WalServiceDisableGuard {
    fn drop(&mut self) {
        if self.restore_on_drop {
            let _ = crate::worker::wal::require(self.database_oid);
            crate::worker::wake::request_recovery(self.database_oid);
        }
    }
}

/// Stops the current database WAL applier so callers can take [`lock_slot`] safely.
///
/// The applier may hold the apply lock inside a peek that waits for concurrent
/// XIDs — including this backend's open transaction (common under `#[pg_test]`).
/// Terminate by `backend_type` (not only `active_pid`) so a worker blocked
/// before acquiring the slot is also cleared.
///
/// Used by disable/teardown and by `#[pg_test]` fixtures that manage a populated
/// table in the same uncommitted transaction that wrote the seed rows.
pub(crate) fn stop_async_mirror_applier(database_oid: u32, slot: &str) -> Result<(), String> {
    let worker_type = koldstore_wal_mirror::wal_applier_worker_type(database_oid);
    // Always return a row: an empty SELECT through Spi::run_with_args errors with
    // "SpiTupleTable positioned before the start or after the end" when no WAL
    // applier is running.
    let _ = pgrx::Spi::get_one_with_args::<bool>(
        "SELECT COALESCE(\
           (SELECT bool_or(pg_catalog.pg_terminate_backend(pid)) \
            FROM pg_catalog.pg_stat_activity \
            WHERE backend_type = $1), \
           false)",
        &[DatumWithOid::from(worker_type.as_str())],
    )
    .map_err(|error| error.to_string())?;
    // Also clear a non-worker holder (manual fence) if it still owns the slot.
    if let Some(active_pid) = slot_active_pid(slot)? {
        let my_pid = unsafe { pgrx::pg_sys::MyProcPid };
        if active_pid != my_pid {
            let _ = pgrx::Spi::get_one_with_args::<bool>(
                "SELECT pg_catalog.pg_terminate_backend($1)",
                &[DatumWithOid::from(active_pid)],
            )
            .map_err(|error| error.to_string())?;
        }
    }
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    let my_pid = unsafe { pgrx::pg_sys::MyProcPid };
    loop {
        let slot_idle = match slot_active_pid(slot)? {
            None => true,
            Some(pid) => pid == my_pid,
        };
        let worker_gone = pgrx::Spi::get_one_with_args::<bool>(
            "SELECT NOT EXISTS (\
               SELECT 1 FROM pg_catalog.pg_stat_activity WHERE backend_type = $1\
             )",
            &[DatumWithOid::from(worker_type.as_str())],
        )
        .map_err(|error| error.to_string())?
        .unwrap_or(false);
        if slot_idle && worker_gone {
            return Ok(());
        }
        if std::time::Instant::now() >= deadline {
            return Err(format!(
                "async mirror WAL applier for slot {slot} did not stop after terminate \
                 (slot_idle={slot_idle}, worker_gone={worker_gone})"
            ));
        }
        // Re-signal in case SIGTERM landed during a non-interruptible decoding window.
        let _ = pgrx::Spi::get_one_with_args::<bool>(
            "SELECT COALESCE(\
               (SELECT bool_or(pg_catalog.pg_terminate_backend(pid)) \
                FROM pg_catalog.pg_stat_activity \
                WHERE backend_type = $1), \
               false)",
            &[DatumWithOid::from(worker_type.as_str())],
        );
        if let Some(active_pid) = slot_active_pid(slot)? {
            if active_pid != my_pid {
                let _ = pgrx::Spi::get_one_with_args::<bool>(
                    "SELECT pg_catalog.pg_terminate_backend($1)",
                    &[DatumWithOid::from(active_pid)],
                );
            }
        }
        std::thread::sleep(SLOT_INACTIVE_POLL);
        pgrx::check_for_interrupts();
    }
}

fn lock_database(namespace: i32, database_oid: u32) -> Result<(), String> {
    pgrx::Spi::run_with_args(
        "SELECT pg_catalog.pg_advisory_xact_lock($1, $2)",
        &[
            DatumWithOid::from(namespace),
            DatumWithOid::from(database_oid as i32),
        ],
    )
    .map_err(|error| error.to_string())
}

fn try_lock_database(namespace: i32, database_oid: u32) -> Result<bool, String> {
    pgrx::Spi::get_one_with_args::<bool>(
        "SELECT pg_catalog.pg_try_advisory_xact_lock($1, $2)",
        &[
            DatumWithOid::from(namespace),
            DatumWithOid::from(database_oid as i32),
        ],
    )
    .map_err(|error| error.to_string())?
    .ok_or_else(|| "database advisory try-lock returned no row".to_string())
}

/// Returns the logical-slot name KoldStore creates for this database.
///
/// Not exposed as a public SQL function — use
/// `koldstore.async_mirror_status()->>'slot_name'` or
/// `koldstore.table_status(...)->'async_mirror'->>'slot_name'`.
#[must_use]
pub(crate) fn current_slot_name() -> String {
    slot_name(unsafe { pgrx::pg_sys::MyDatabaseId }.to_u32())
}

/// Removes automatic async-mirror infrastructure after async tables are gone.
///
/// SQL contract: `koldstore.disable_async_mirror()` is idempotent and refuses
/// cleanup while an active table still depends on async capture.
#[pgrx::pg_extern(name = "disable_async_mirror", schema = "koldstore", security_definer)]
pub fn disable_async_mirror() -> bool {
    disable_async_mirror_impl()
        .unwrap_or_else(|error| pgrx::error!("disable async mirror failed: {error}"))
}

fn disable_async_mirror_impl() -> Result<bool, String> {
    let database_oid = unsafe { pgrx::pg_sys::MyDatabaseId }.to_u32();
    lock_database(LIFECYCLE_LOCK_NAMESPACE, database_oid)?;
    let active = pgrx::Spi::get_one::<bool>(
        "SELECT EXISTS (\
           SELECT 1 FROM koldstore.schemas \
           WHERE active\
         )",
    )
    .map_err(|error| error.to_string())?
    .unwrap_or(false);
    if active {
        return Err(
            "unmanage every managed table before disabling async mirror infrastructure".to_string(),
        );
    }
    let slot = slot_name(database_oid);
    let mut wal_service_guard = WalServiceDisableGuard::new(database_oid);
    // Stop the persistent WAL applier before lock_slot: a peek blocked on
    // concurrent XIDs (including this backend's open transaction) holds the
    // apply lock and would otherwise deadlock with disable.
    stop_async_mirror_applier(database_oid, &slot)
        .map_err(|error| format!("stop WAL applier: {error}"))?;
    lock_slot(database_oid).map_err(|error| format!("lock apply: {error}"))?;
    let slot_exists = pgrx::Spi::get_one_with_args::<bool>(
        "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_replication_slots WHERE slot_name = $1)",
        &[DatumWithOid::from(slot.as_str())],
    )
    .map_err(|error| error.to_string())?
    .unwrap_or(false);
    let publication_exists = publication_exists()?;
    let flush_origin = flush_replication_origin_name(DatabaseOid::new(database_oid));
    let flush_origins_dropped = pgrx::Spi::get_one_with_args::<i64>(
        "WITH dropped AS (\
           SELECT pg_catalog.pg_replication_origin_drop(roname) AS _ \
           FROM pg_catalog.pg_replication_origin \
           WHERE roname = 'koldstore_flush' OR roname = $1\
         ) SELECT count(*)::bigint FROM dropped",
        &[DatumWithOid::from(flush_origin.as_str())],
    )
    .map_err(|error| format!("drop flush replication origins: {error}"))?
    .unwrap_or(0);
    if slot_exists {
        // Drop uses nowait acquire; wait out abort/exit windows first.
        wait_until_slot_inactive(&slot).map_err(|error| format!("wait slot inactive: {error}"))?;
        // Void-returning drop must still produce a readable SPI row.
        let _ = pgrx::Spi::get_one_with_args::<bool>(
            "SELECT (pg_catalog.pg_drop_replication_slot($1) IS NULL)",
            &[DatumWithOid::from(slot.as_str())],
        )
        .map_err(|error| format!("drop slot: {error}"))?;
    }
    if publication_exists {
        pgrx::Spi::run(&format!(
            "DROP PUBLICATION IF EXISTS {}",
            quote_ident(PUBLICATION_NAME)
        ))
        .map_err(|error| format!("drop publication: {error}"))?;
    }
    // DELETE may affect zero rows; SELECT-wrap keeps SPI positioning safe.
    let _ = pgrx::Spi::get_one_with_args::<i64>(
        "WITH deleted AS (\
           DELETE FROM koldstore.async_mirror_state WHERE database_oid = $1 RETURNING 1\
         ) SELECT count(*)::bigint FROM deleted",
        &[DatumWithOid::from(pgrx::pg_sys::Oid::from(database_oid))],
    )
    .map_err(|error| format!("clear async_mirror_state: {error}"))?;
    wal_service_guard.disarm();
    Ok(slot_exists || publication_exists || flush_origins_dropped > 0)
}
