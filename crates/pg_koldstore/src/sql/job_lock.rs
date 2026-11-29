//! PostgreSQL advisory locks for table-scoped job execution.
//!
//! The durable jobs catalog prevents duplicate active rows. These **session-level**
//! locks are the primary ownership signal for flush executors: they survive
//! short commits between batches and are released on explicit unlock, backend
//! exit, or crash.
//!
//! Keys use the single-argument `bigint` advisory-lock form so every table OID
//! maps 1:1. Lock/unlock go through `DirectFunctionCall` (not SPI) so queue
//! flush executors can release ownership between short SPI commits without an
//! open transaction (`GetCurrentTransactionId` / relcache asserts).

/// Namespace for table-scoped flush/migration job locks (fits in 32 bits).
const TABLE_JOB_LOCK_NAMESPACE: i64 = 0x4b54_4a42;

/// Namespace for the flush-enqueue critical section (`KTEN`).
///
/// Distinct from [`TABLE_JOB_LOCK_NAMESPACE`] so this transaction-scoped lock
/// does not share a lock count with the session-level executor ownership lock.
const TABLE_JOB_ENQUEUE_LOCK_NAMESPACE: i64 = 0x4b54_454e;

/// Packs namespace + table OID into one PostgreSQL bigint advisory-lock key.
#[must_use]
pub(crate) const fn table_job_advisory_lock_key(table_oid: u32) -> i64 {
    (TABLE_JOB_LOCK_NAMESPACE << 32) | (table_oid as i64)
}

/// Advisory-lock key that serializes flush job insert/lookup for one table.
///
/// Held with `pg_advisory_xact_lock` until the inserting transaction commits.
#[must_use]
pub(crate) const fn table_job_enqueue_lock_key(table_oid: u32) -> i64 {
    (TABLE_JOB_ENQUEUE_LOCK_NAMESPACE << 32) | (table_oid as i64)
}

/// Session-level table job ownership guard.
///
/// Unlocks on drop so manage/flush/drop paths cannot leak the lock across
/// statement boundaries when using session advisory locks.
pub struct TableJobLockGuard {
    table_oid: pgrx::pg_sys::Oid,
    held: bool,
}

impl TableJobLockGuard {
    /// Blocks until the session lock is acquired.
    ///
    /// # Errors
    ///
    /// Returns an error when PostgreSQL cannot evaluate the advisory lock query.
    pub fn lock(table_oid: pgrx::pg_sys::Oid) -> Result<Self, String> {
        lock_table_job(table_oid)?;
        Ok(Self {
            table_oid,
            held: true,
        })
    }

    /// Attempts a non-blocking acquire.
    ///
    /// Returns `Ok(None)` when another backend holds the lock.
    ///
    /// # Errors
    ///
    /// Returns an error when PostgreSQL cannot evaluate the advisory lock query.
    pub fn try_lock(table_oid: pgrx::pg_sys::Oid) -> Result<Option<Self>, String> {
        if try_lock_table_job(table_oid)? {
            Ok(Some(Self {
                table_oid,
                held: true,
            }))
        } else {
            Ok(None)
        }
    }

    /// Releases ownership without waiting for `Drop`.
    pub fn unlock(mut self) {
        self.release();
    }

    fn release(&mut self) {
        if !self.held {
            return;
        }
        self.held = false;
        if let Err(error) = unlock_table_job(self.table_oid) {
            pgrx::warning!(
                "koldstore: failed to release table job lock oid={}: {error}",
                self.table_oid.to_u32()
            );
        }
    }
}

impl Drop for TableJobLockGuard {
    fn drop(&mut self) {
        self.release();
    }
}

unsafe extern "C-unwind" fn advisory_lock_int8(
    call_info: pgrx::pg_sys::FunctionCallInfo,
) -> pgrx::pg_sys::Datum {
    unsafe { pgrx::pg_sys::pg_advisory_lock_int8(call_info) }
}

unsafe extern "C-unwind" fn advisory_try_lock_int8(
    call_info: pgrx::pg_sys::FunctionCallInfo,
) -> pgrx::pg_sys::Datum {
    unsafe { pgrx::pg_sys::pg_try_advisory_lock_int8(call_info) }
}

unsafe extern "C-unwind" fn advisory_unlock_int8(
    call_info: pgrx::pg_sys::FunctionCallInfo,
) -> pgrx::pg_sys::Datum {
    unsafe { pgrx::pg_sys::pg_advisory_unlock_int8(call_info) }
}

unsafe extern "C-unwind" fn advisory_xact_lock_int8(
    call_info: pgrx::pg_sys::FunctionCallInfo,
) -> pgrx::pg_sys::Datum {
    unsafe { pgrx::pg_sys::pg_advisory_xact_lock_int8(call_info) }
}

unsafe extern "C-unwind" fn advisory_try_xact_lock_int8(
    call_info: pgrx::pg_sys::FunctionCallInfo,
) -> pgrx::pg_sys::Datum {
    unsafe { pgrx::pg_sys::pg_try_advisory_xact_lock_int8(call_info) }
}

/// Serializes flush-job enqueue until the current transaction commits.
///
/// `INSERT … ON CONFLICT` on `jobs_one_active_flush_per_scope_idx` does not
/// arbitrate `jobs_one_active_table_work_idx`. Two transactions inserting a
/// flush job for the same table can therefore raise
/// `duplicate key value violates unique constraint "jobs_one_active_table_work_idx"`
/// even though both rows also match the per-scope index. Waiting here until the
/// other transaction commits makes the follow-up insert observe that row and
/// take `ON CONFLICT DO UPDATE` instead of inserting a second one.
///
/// The key is not the session table-job lock, so queue mode can still release
/// executor ownership before commit without dropping this critical section.
///
/// Uses `DirectFunctionCall` rather than SPI so claim can take it while an SPI
/// connection is already open. The caller must already be inside a transaction;
/// the lock lasts until that transaction commits.
///
/// # Errors
///
/// Returns an error when PostgreSQL cannot evaluate the advisory lock.
pub(crate) fn lock_table_job_enqueue(table_oid: pgrx::pg_sys::Oid) -> Result<(), String> {
    let key = table_job_enqueue_lock_key(table_oid.to_u32());
    unsafe {
        pgrx::pg_sys::DirectFunctionCall1Coll(
            Some(advisory_xact_lock_int8),
            pgrx::pg_sys::InvalidOid,
            pgrx::pg_sys::Datum::from(key),
        );
    }
    Ok(())
}

/// Attempts the flush-enqueue lock without waiting.
///
/// Returns `true` when this transaction holds the lock (including when it
/// already did). Returns `false` when another transaction holds it.
///
/// WAL apply calls this while it already owns the database slot lock. A
/// blocking wait would pin that slot until a flush, which holds this enqueue
/// lock and is itself waiting for the slot, gave up.
///
/// # Errors
///
/// Returns an error when PostgreSQL cannot evaluate the advisory lock.
pub(crate) fn try_lock_table_job_enqueue(table_oid: pgrx::pg_sys::Oid) -> Result<bool, String> {
    let key = table_job_enqueue_lock_key(table_oid.to_u32());
    let datum = unsafe {
        pgrx::pg_sys::DirectFunctionCall1Coll(
            Some(advisory_try_xact_lock_int8),
            pgrx::pg_sys::InvalidOid,
            pgrx::pg_sys::Datum::from(key),
        )
    };
    Ok(datum.value() != 0)
}

/// Takes a session-scoped lock for flush/migration work on one table.
///
/// Blocks until the lock is available. Used by `manage_table` / DROP cleanup
/// and by flush after a successful try-lock (re-entrant). Manual `flush_table`
/// fail-fasts via [`try_lock_table_job`] instead of waiting here.
///
/// Prefer [`TableJobLockGuard`] so unlock cannot be skipped on error paths.
///
/// # Errors
///
/// Returns an error when PostgreSQL cannot evaluate the advisory lock query.
pub fn lock_table_job(table_oid: pgrx::pg_sys::Oid) -> Result<(), String> {
    let key = table_job_advisory_lock_key(table_oid.to_u32());
    unsafe {
        pgrx::pg_sys::DirectFunctionCall1Coll(
            Some(advisory_lock_int8),
            pgrx::pg_sys::InvalidOid,
            pgrx::pg_sys::Datum::from(key),
        );
    }
    Ok(())
}

/// Attempts a non-blocking session table job lock.
///
/// Returns `true` when this backend now holds the lock (including when the
/// same backend already held it — PostgreSQL increments the lock count).
/// Returns `false` when another backend owns the table.
///
/// # Errors
///
/// Returns an error when PostgreSQL cannot evaluate the advisory lock query.
pub fn try_lock_table_job(table_oid: pgrx::pg_sys::Oid) -> Result<bool, String> {
    let key = table_job_advisory_lock_key(table_oid.to_u32());
    let datum = unsafe {
        pgrx::pg_sys::DirectFunctionCall1Coll(
            Some(advisory_try_lock_int8),
            pgrx::pg_sys::InvalidOid,
            pgrx::pg_sys::Datum::from(key),
        )
    };
    // PostgreSQL bool datums are non-zero for true (`DatumGetBool` is a C macro).
    Ok(datum.value() != 0)
}

/// Releases one level of session table job lock ownership.
///
/// Safe to call with no open PostgreSQL transaction (queue flush Drop paths).
///
/// # Errors
///
/// Returns an error when the lock was not held by this backend.
pub fn unlock_table_job(table_oid: pgrx::pg_sys::Oid) -> Result<(), String> {
    let key = table_job_advisory_lock_key(table_oid.to_u32());
    let datum = unsafe {
        pgrx::pg_sys::DirectFunctionCall1Coll(
            Some(advisory_unlock_int8),
            pgrx::pg_sys::InvalidOid,
            pgrx::pg_sys::Datum::from(key),
        )
    };
    let released = datum.value() != 0;
    if !released {
        return Err(format!(
            "table job lock was not held for oid={}",
            table_oid.to_u32()
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{table_job_advisory_lock_key, table_job_enqueue_lock_key};

    #[test]
    fn enqueue_lock_key_does_not_alias_the_session_job_lock() {
        for oid in [0, 1, 42, i32::MAX as u32, u32::MAX] {
            assert_ne!(
                table_job_advisory_lock_key(oid),
                table_job_enqueue_lock_key(oid),
                "oid {oid}"
            );
            assert_eq!(
                table_job_enqueue_lock_key(oid) & 0xffff_ffff,
                i64::from(oid)
            );
        }
    }

    #[test]
    fn high_oids_stay_distinct_from_low_oids() {
        let low = table_job_advisory_lock_key(1);
        let high = table_job_advisory_lock_key(u32::MAX);
        let mid = table_job_advisory_lock_key(i32::MAX as u32 + 1);
        assert_ne!(low, high);
        assert_ne!(low, mid);
        assert_ne!(high, mid);
        // OID bits occupy the low 32 bits without sign-wrapping.
        assert_eq!(low & 0xffff_ffff, 1);
        assert_eq!(high & 0xffff_ffff, u32::MAX as i64);
        assert_eq!(mid & 0xffff_ffff, (i32::MAX as u32 + 1) as i64);
    }
}
