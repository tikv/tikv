// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.

use kvproto::kvrpcpb::WriteConflictReason;
// #[PerformanceCriticalPath]
use tikv_util::Either;
use txn_types::{
    Key, LastChange, Lock, OldValue, PessimisticLock, SharedLocks, TimeStamp, Value, Write,
    WriteType,
};

use crate::storage::{
    Snapshot,
    mvcc::{
        Error as MvccError, ErrorInner, MvccTxn, Result as MvccResult, SnapshotReader,
        TxnCommitRecord,
        metrics::{MVCC_CONFLICT_COUNTER, MVCC_DUPLICATE_CMD_COUNTER_VEC, RowVersionCheckKind},
    },
    txn::{
        actions::{
            check_data_constraint::check_data_constraint,
            common::{check_row_version, next_last_change_info},
        },
        sched_pool::tls_can_enable,
        scheduler::LAST_CHANGE_TS,
    },
    types::PessimisticLockKeyResult,
};

/// Acquires pessimistic lock on a single key. Optionally reads the previous
/// value by the way.
///
/// When `need_value` is set, the first return value will be
/// `PessimisticLockKeyResult::Value`. When `need_value` is not set but
/// `need_check_existence` is set, the first return value will be
/// `PessimisticLockKeyResult::Existence`. If neither `need_value` nor
/// `need_check_existence` is set, the first return value will be
/// `PessimisticLockKeyResult::Empty`.
///
/// If `allow_lock_with_conflict` is set, and the lock is acquired successfully
/// ignoring a write conflict, the first return value will be
/// `PessimisticLockKeyResult::LockedWithConflict` no matter how `need_value`
/// and `need_check_existence` are set, and the `for_update_ts` in
/// the actually-written lock will be equal to the `commit_ts` of the latest
/// Write record found on the key.
///
/// When the client supplies `expected_commit_ts`, compare it with the latest
/// committed row, even if a repeated request reads an older snapshot.
///
/// The second return value contains the previous value of the key if
/// `need_old_value` is set, or `OldValue::Unspecified` otherwise.
///
/// The third return value reports whether the key holds an acquired/upgraded
/// lock after a successful result (`false` when `lock_only_if_exists` misses on
/// an absent row without writing a lock).
pub fn acquire_pessimistic_lock<S: Snapshot>(
    txn: &mut MvccTxn,
    reader: &mut SnapshotReader<S>,
    key: Key,
    primary: &[u8],
    should_not_exist: bool,
    lock_ttl: u64,
    mut for_update_ts: TimeStamp,
    need_value: bool,
    need_check_existence: bool,
    min_commit_ts: TimeStamp,
    need_old_value: bool,
    lock_only_if_exists: bool,
    allow_lock_with_conflict: bool,
    is_shared_lock_req: bool,
    is_shared_lock_upgrade: bool,
    blocks_shared_admission: impl FnOnce(&Key) -> bool,
    expected_commit_ts: Option<TimeStamp>,
) -> MvccResult<(PessimisticLockKeyResult, OldValue, bool)> {
    fail_point!("acquire_pessimistic_lock", |err| Err(
        crate::storage::mvcc::txn::make_txn_error(err, &key, reader.start_ts).into()
    ));
    if lock_only_if_exists && !need_value {
        error!(
            "lock_only_if_exists of a pessimistic lock request is set to true, but return_value is not";
            "start_ts" => reader.start_ts,
            "key" => log_wrappers::Value::key(key.as_encoded()),
        );
        return Err(ErrorInner::LockIfExistsFailed {
            start_ts: reader.start_ts,
            key: key.into_raw()?,
        }
        .into());
    }
    if is_shared_lock_upgrade && (is_shared_lock_req || allow_lock_with_conflict) {
        return Err(box_err!(
            "shared lock upgrade requires exclusive PessimisticLock mutations and normal wake-up mode"
        ));
    }
    if is_shared_lock_req && allow_lock_with_conflict {
        return Err(box_err!("shared locking reads require normal wake-up mode"));
    }
    // Checking a row version also reads committed state, even if the client
    // did not request a value. Advance max_ts for all these reads to preserve
    // linearizability and snapshot isolation.
    if should_not_exist || need_value || need_check_existence || expected_commit_ts.is_some() {
        txn.concurrency_manager.update_max_ts(for_update_ts, || {
            format!("pessimistic_lock-{}-{}", reader.start_ts, for_update_ts)
        })?;
    }

    // When `need_value` is set, the value need to be loaded of course. If
    // `need_check_existence` and `need_old_value` are both set, we also load
    // the value even if `need_value` is false, so that it avoids
    // `load_old_value` doing repeated work.
    let mut need_load_value = need_value || (need_check_existence && need_old_value);
    let (mut current_lock, from_in_memory) = reader.load_lock_with_source(&key)?;
    if is_shared_lock_upgrade {
        // An ordinary X may use the current statement timestamp. An upgrade
        // must preserve what the transaction read under its *original* S.
        let valid = match current_lock.as_mut() {
            Some(Either::Left(lock)) if lock.ts == reader.start_ts => {
                // A successful upgrade always persists X. An in-memory X can
                // also mask an older, already superseded upgrade.
                !from_in_memory
                    && lock.primary == primary
                    && lock.is_pessimistic_lock()
                    && lock.for_update_ts == for_update_ts
                    && !lock.is_pessimistic_lock_with_conflict()
            }
            Some(Either::Right(holders)) => {
                holders.get_lock(&reader.start_ts)?.is_some_and(|holder| {
                    holder.is_pessimistic_lock()
                        && holder.primary == primary
                        && holder.for_update_ts <= for_update_ts
                })
            }
            _ => false,
        };
        if !valid {
            return match reader.get_txn_commit_record(&key)? {
                TxnCommitRecord::SingleRecord { commit_ts, write }
                    if write.write_type != WriteType::Rollback =>
                {
                    Err(ErrorInner::Committed {
                        start_ts: reader.start_ts,
                        commit_ts,
                        key: key.to_raw()?,
                    }
                    .into())
                }
                _ => Err(ErrorInner::SharedLockLost {
                    start_ts: reader.start_ts,
                    key: key.to_raw()?,
                }
                .into()),
            };
        }
    }
    let mut current_shared_locks: Option<SharedLocks> = None;
    if let Some(lock_or_shared) = current_lock {
        match lock_or_shared {
            Either::Left(lock) => {
                if is_shared_lock_req
                    && lock.ts == reader.start_ts
                    && lock.primary != primary
                    && for_update_ts <= lock.for_update_ts
                {
                    return Err(
                        ErrorInner::PrimaryMismatch(lock.into_lock_info(key.to_raw()?)).into(),
                    );
                }
                if !is_shared_lock_req || lock.ts == reader.start_ts {
                    // An S request on our own X retains X.
                    return handle_existing_exclusive_lock(
                        txn,
                        reader,
                        key,
                        primary,
                        should_not_exist,
                        lock_ttl,
                        for_update_ts,
                        need_value,
                        need_check_existence,
                        min_commit_ts,
                        need_old_value,
                        allow_lock_with_conflict,
                        lock,
                        if is_shared_lock_req {
                            ExistingLockRequest::SharedRead
                        } else {
                            ExistingLockRequest::Exclusive
                        },
                        expected_commit_ts,
                    );
                } else {
                    // Shared lock request blocked by exclusive lock
                    return Err(
                        ErrorInner::KeyIsLocked(lock.into_lock_info(key.into_raw()?)).into(),
                    );
                }
            }
            Either::Right(mut shared_locks) => {
                if !is_shared_lock_req {
                    let is_sole_holder = shared_locks.len() == 1;
                    if let Some(member) = shared_locks.get_lock(&reader.start_ts)? {
                        if !is_shared_lock_upgrade {
                            return Err(box_err!(
                                "exclusive pessimistic lock on own shared lock requires is_shared_lock_upgrade"
                            ));
                        }
                        if is_sole_holder {
                            let member = member.clone();
                            return handle_existing_exclusive_lock(
                                txn,
                                reader,
                                key,
                                primary,
                                should_not_exist,
                                lock_ttl,
                                for_update_ts,
                                need_value,
                                need_check_existence,
                                min_commit_ts,
                                need_old_value,
                                allow_lock_with_conflict,
                                member,
                                ExistingLockRequest::Upgrade {
                                    only_if_exists: lock_only_if_exists,
                                },
                                expected_commit_ts,
                            );
                        }
                    }
                    let lock_info = shared_locks.into_lock_info(key.into_raw()?);
                    return Err(ErrorInner::KeyIsLocked(lock_info).into());
                } else {
                    // Shared lock request with existing shared locks
                    if shared_locks.contains_start_ts(reader.start_ts) {
                        return handle_existing_shared_lock(
                            txn,
                            reader,
                            key,
                            primary,
                            should_not_exist,
                            lock_ttl,
                            min_commit_ts,
                            for_update_ts,
                            need_value,
                            need_check_existence,
                            need_old_value,
                            allow_lock_with_conflict,
                            shared_locks,
                            expected_commit_ts,
                        )
                        .map(|(res, old_value)| (res, old_value, true));
                    }
                    // Legacy wrappers drain independently of the local wait queue.
                    if shared_locks.is_shrink_only() || blocks_shared_admission(&key) {
                        let lock_info = shared_locks.into_lock_info(key.into_raw()?);
                        return Err(ErrorInner::KeyIsLocked(lock_info).into());
                    }
                    // Fall through to add a new lock to existing shared locks
                    current_shared_locks = Some(shared_locks);
                }
            }
        }
    }

    let mut conflict_info = None;

    // Conflict checks use the newest write, which can be a Lock or Rollback.
    // Resolve the visible Put only when its value or version is needed.
    let mut last_change;
    let mut prev_write = if let Some((commit_ts, write)) =
        reader.seek_write(&key, TimeStamp::max())?
    {
        // A write newer than the locking read's snapshot requires a retry
        // or Force Lock. Even a write at or before for_update_ts can differ
        // from the row the client used, so check expected_commit_ts below.
        if commit_ts > for_update_ts {
            MVCC_CONFLICT_COUNTER
                .acquire_pessimistic_lock_conflict
                .inc();
            if allow_lock_with_conflict {
                // TODO: New metrics.
                conflict_info = Some(ConflictInfo {
                    conflict_start_ts: write.start_ts,
                    conflict_commit_ts: commit_ts,
                });
                for_update_ts = commit_ts;
                // Force Lock returns the value even for a lock-only request so
                // TiDB can retry the statement from its cache without another RPC.
                need_load_value = true;
            } else {
                return Err(ErrorInner::WriteConflict {
                    start_ts: reader.start_ts,
                    conflict_start_ts: write.start_ts,
                    conflict_commit_ts: commit_ts,
                    key: key.into_raw()?,
                    primary: primary.to_vec(),
                    reason: WriteConflictReason::PessimisticRetry,
                }
                .into());
            }
        }

        // Handle rollback.
        // The rollback information may come from either a Rollback record or a record
        // with `has_overlapped_rollback` flag.
        if commit_ts == reader.start_ts
            && (write.write_type == WriteType::Rollback || write.has_overlapped_rollback)
        {
            assert!(write.has_overlapped_rollback || write.start_ts == commit_ts);
            return Err(ErrorInner::PessimisticLockRolledBack {
                start_ts: reader.start_ts,
                key: key.into_raw()?,
            }
            .into());
        }
        // If `commit_ts` we seek is already before `start_ts`, the rollback must not
        // exist.
        if commit_ts > reader.start_ts {
            if let Some((older_commit_ts, older_write)) =
                reader.seek_write(&key, reader.start_ts)?
            {
                if older_commit_ts == reader.start_ts
                    && (older_write.write_type == WriteType::Rollback
                        || older_write.has_overlapped_rollback)
                {
                    return Err(ErrorInner::PessimisticLockRolledBack {
                        start_ts: reader.start_ts,
                        key: key.into_raw()?,
                    }
                    .into());
                }
            }
        }

        // Check data constraint when acquiring pessimistic lock.
        check_data_constraint(reader, should_not_exist, &write, commit_ts, &key).or_else(|e| {
            if is_already_exist(&e) {
                // If `allow_lock_with_conflict` is set and there is write conflict,
                // and the constraint check doesn't pass on the latest version,
                // return a WriteConflict error instead of AlreadyExist, to inform the
                // client to retry.
                if let Some(conflict_info) = conflict_info {
                    return Err(conflict_info.into_write_conflict_error(
                        reader.start_ts,
                        primary.to_vec(),
                        key.to_raw()?,
                    ));
                }
            }
            Err(e)
        })?;

        last_change = next_last_change_info(&key, &write, txn.start_ts, reader, commit_ts)?;

        // A successful absence check already looked through any non-data writes.
        (!should_not_exist).then_some((write, commit_ts))
    } else {
        last_change = LastChange::NotExist;
        None
    };
    if need_load_value || need_check_existence || expected_commit_ts.is_some() {
        prev_write = reader.data_write_from(&key, prev_write)?;
        if let Some(expected) = expected_commit_ts {
            check_row_version(
                RowVersionCheckKind::acquire_pessimistic_lock,
                reader.start_ts,
                &key,
                primary,
                expected,
                prev_write.as_ref(),
            )?;
        }
    }
    let val = match prev_write.take_if(|_| need_load_value || need_check_existence) {
        Some((write, ts)) if need_load_value => Some((reader.load_data(&key, write)?, ts)),
        Some((_, ts)) => Some((vec![], ts)),
        None => None,
    };
    if !tls_can_enable(LAST_CHANGE_TS) {
        last_change = LastChange::Unknown;
    }

    let old_value = load_old_value(
        need_old_value,
        need_load_value,
        val.as_ref(),
        reader,
        &key,
        for_update_ts,
        true,
        prev_write.map(|(write, _)| write),
    )?;
    let lock = PessimisticLock {
        primary: primary.into(),
        start_ts: reader.start_ts,
        ttl: lock_ttl,
        for_update_ts,
        min_commit_ts,
        last_change,
        is_locked_with_conflict: conflict_info.is_some(),
    };

    // When lock_only_if_exists is false, always acquire pessimistic lock, otherwise
    // do it when val exists
    let key_locked = if !lock_only_if_exists || val.is_some() {
        if is_shared_lock_req {
            txn.insert_shared_lock(
                key,
                current_shared_locks.unwrap_or_default(),
                lock.into_lock(),
            )?;
        } else {
            txn.put_pessimistic_lock(key, lock, true);
        }
        true
    } else if let Some(conflict_info) = conflict_info {
        return Err(conflict_info.into_write_conflict_error(
            reader.start_ts,
            primary.to_vec(),
            key.into_raw()?,
        ));
    } else {
        current_shared_locks.is_some()
    };
    // TODO don't we need to commit the modifies in txn?

    Ok((
        PessimisticLockKeyResult::new_success(
            need_value,
            need_check_existence,
            conflict_info.map(ConflictInfo::into_locked_with_conflict_ts),
            val,
        ),
        old_value,
        key_locked,
    ))
}

fn load_old_value<S: Snapshot>(
    need_old_value: bool,
    value_loaded: bool,
    val: Option<&(Value, TimeStamp)>,
    reader: &mut SnapshotReader<S>,
    key: &Key,
    for_update_ts: TimeStamp,
    prev_write_loaded: bool,
    prev_write: Option<Write>,
) -> MvccResult<OldValue> {
    if !need_old_value {
        return Ok(OldValue::Unspecified);
    }
    if value_loaded {
        Ok(match val {
            Some((val, _)) => OldValue::Value { value: val.clone() },
            None => OldValue::None,
        })
    } else {
        reader.get_old_value(key, for_update_ts, prev_write_loaded, prev_write)
    }
}

enum ExistingLockRequest {
    Exclusive,
    SharedRead,
    Upgrade { only_if_exists: bool },
}

fn handle_existing_exclusive_lock<S: Snapshot>(
    txn: &mut MvccTxn,
    reader: &mut SnapshotReader<S>,
    key: Key,
    primary: &[u8],
    should_not_exist: bool,
    lock_ttl: u64,
    mut for_update_ts: TimeStamp,
    need_value: bool,
    need_check_existence: bool,
    min_commit_ts: TimeStamp,
    need_old_value: bool,
    allow_lock_with_conflict: bool,
    mut lock: Lock,
    request: ExistingLockRequest,
    expected_commit_ts: Option<TimeStamp>,
) -> MvccResult<(PessimisticLockKeyResult, OldValue, bool)> {
    if lock.ts != reader.start_ts {
        return Err(ErrorInner::KeyIsLocked(lock.into_lock_info(key.into_raw()?)).into());
    }
    if !lock.is_pessimistic_lock() {
        return Err(ErrorInner::LockTypeNotMatch {
            start_ts: reader.start_ts,
            key: key.into_raw()?,
            pessimistic: false,
        }
        .into());
    }

    let mut val = None;
    let mut need_load_value = need_value || (need_check_existence && need_old_value);

    if matches!(request, ExistingLockRequest::SharedRead) && for_update_ts < lock.for_update_ts {
        let mut ts = TimeStamp::max();
        while let Some((commit_ts, write)) = reader.seek_write(&key, ts)? {
            if commit_ts <= for_update_ts {
                break;
            }
            if write.write_type == WriteType::Rollback {
                ts = commit_ts.prev();
                continue;
            }
            MVCC_CONFLICT_COUNTER
                .acquire_pessimistic_lock_conflict
                .inc();
            return Err(ConflictInfo {
                conflict_start_ts: write.start_ts,
                conflict_commit_ts: commit_ts,
            }
            .into_write_conflict_error(
                reader.start_ts,
                primary.to_vec(),
                key.into_raw()?,
            ));
        }
    }
    let requested_for_update_ts = for_update_ts;
    let locked_with_conflict_ts = if allow_lock_with_conflict && for_update_ts < lock.for_update_ts
    {
        need_load_value = true;
        for_update_ts = lock.for_update_ts;
        Some(lock.for_update_ts)
    } else {
        None
    };

    if let Some((write, commit_ts)) = read_locked_row(
        reader,
        &key,
        primary,
        expected_commit_ts,
        lock.for_update_ts,
        (need_load_value || need_check_existence || should_not_exist).then_some(for_update_ts),
    )? {
        if should_not_exist {
            check_data_constraint(reader, should_not_exist, &write, commit_ts, &key).or_else(
                |e| {
                    if is_already_exist(&e) && commit_ts > requested_for_update_ts {
                        let conflict_info = ConflictInfo {
                            conflict_start_ts: write.start_ts,
                            conflict_commit_ts: commit_ts,
                        };
                        return Err(conflict_info.into_write_conflict_error(
                            reader.start_ts,
                            primary.to_vec(),
                            key.to_raw()?,
                        ));
                    }
                    Err(e)
                },
            )?;
        }
        if need_load_value {
            val = Some((reader.load_data(&key, write)?, commit_ts));
        } else if need_check_existence {
            val = Some((vec![], commit_ts));
        }
    }

    let old_value = load_old_value(
        need_old_value,
        need_load_value,
        val.as_ref(),
        reader,
        &key,
        for_update_ts,
        false,
        None,
    )?;

    lock.ttl = lock.ttl.max(lock_ttl);
    lock.min_commit_ts = lock.min_commit_ts.max(min_commit_ts);
    let advanced = for_update_ts > lock.for_update_ts;
    if advanced {
        primary.clone_into(&mut lock.primary);
        lock.for_update_ts = for_update_ts;
    }
    let mut key_locked = true;
    match request {
        ExistingLockRequest::Upgrade { only_if_exists } => {
            if !only_if_exists || val.is_some() {
                txn.put_lock(key, &lock, true);
            } else {
                key_locked = false;
            }
        }
        ExistingLockRequest::SharedRead => {
            // A CF_LOCK Put also evicts any in-memory X when Raft applies it.
            txn.put_lock(key, &lock, false);
        }
        ExistingLockRequest::Exclusive if advanced => {
            let pessimistic = PessimisticLock {
                start_ts: lock.ts,
                ttl: lock.ttl,
                for_update_ts,
                min_commit_ts: lock.min_commit_ts,
                is_locked_with_conflict: lock.is_pessimistic_lock_with_conflict(),
                last_change: lock.last_change,
                primary: lock.primary.into(),
            };
            txn.put_pessimistic_lock(key, pessimistic, false);
        }
        ExistingLockRequest::Exclusive => MVCC_DUPLICATE_CMD_COUNTER_VEC
            .acquire_pessimistic_lock
            .inc(),
    }

    Ok((
        PessimisticLockKeyResult::new_success(
            need_value,
            need_check_existence,
            locked_with_conflict_ts,
            val,
        ),
        old_value,
        key_locked,
    ))
}

// The held lock excludes newer committed changes. A retry with an older
// read_ts still needs the latest row for validation and the older row for
// its response.
fn read_locked_row<S: Snapshot>(
    reader: &mut SnapshotReader<S>,
    key: &Key,
    primary: &[u8],
    expected_commit_ts: Option<TimeStamp>,
    held_for_update_ts: TimeStamp,
    read_ts: Option<TimeStamp>,
) -> MvccResult<Option<(Write, TimeStamp)>> {
    if let Some(expected) = expected_commit_ts {
        let current = reader.get_write_with_commit_ts(key, TimeStamp::max())?;
        check_row_version(
            RowVersionCheckKind::acquire_pessimistic_lock,
            reader.start_ts,
            key,
            primary,
            expected,
            current.as_ref(),
        )?;
        if read_ts.is_some_and(|ts| ts >= held_for_update_ts) {
            return Ok(current);
        }
    }
    match read_ts {
        Some(ts) => reader.get_write_with_commit_ts(key, ts),
        None => Ok(None),
    }
}

fn handle_existing_shared_lock<S: Snapshot>(
    txn: &mut MvccTxn,
    reader: &mut SnapshotReader<S>,
    key: Key,
    primary: &[u8],
    should_not_exist: bool,
    lock_ttl: u64,
    min_commit_ts: TimeStamp,
    for_update_ts: TimeStamp,
    need_value: bool,
    need_check_existence: bool,
    need_old_value: bool,
    allow_lock_with_conflict: bool,
    mut shared_locks: SharedLocks,
    expected_commit_ts: Option<TimeStamp>,
) -> MvccResult<(PessimisticLockKeyResult, OldValue)> {
    debug_assert!(!allow_lock_with_conflict);

    let sub_lock = shared_locks
        .get_lock(&reader.start_ts)?
        .expect("shared lock entry must exist for the current transaction");
    if sub_lock.primary != primary && for_update_ts <= sub_lock.for_update_ts {
        return Err(
            ErrorInner::PrimaryMismatch(sub_lock.clone().into_lock_info(key.to_raw()?)).into(),
        );
    }
    if !sub_lock.is_pessimistic_lock() {
        return Err(ErrorInner::LockTypeNotMatch {
            start_ts: reader.start_ts,
            key: key.into_raw()?,
            pessimistic: false,
        }
        .into());
    }

    let need_load_value = need_value || (need_check_existence && need_old_value);
    let mut val = None;
    if let Some((write, commit_ts)) = read_locked_row(
        reader,
        &key,
        primary,
        expected_commit_ts,
        sub_lock.for_update_ts,
        (need_load_value || need_check_existence || should_not_exist).then_some(for_update_ts),
    )? {
        check_data_constraint(reader, should_not_exist, &write, commit_ts, &key)?;
        if need_load_value {
            val = Some((reader.load_data(&key, write)?, commit_ts));
        } else if need_check_existence {
            val = Some((vec![], commit_ts));
        }
    }
    let old_value = load_old_value(
        need_old_value,
        need_load_value,
        val.as_ref(),
        reader,
        &key,
        for_update_ts,
        false,
        None,
    )?;

    if for_update_ts > sub_lock.for_update_ts {
        let primary_grew = primary.len() > sub_lock.primary.len();
        let mut refreshed = sub_lock.clone();
        primary.clone_into(&mut refreshed.primary);
        refreshed.for_update_ts = for_update_ts;
        refreshed.ttl = lock_ttl.max(refreshed.ttl);
        refreshed.min_commit_ts = min_commit_ts.max(refreshed.min_commit_ts);
        shared_locks.update_lock(refreshed)?;
        if primary_grew {
            txn.update_shared_locks_checked(key, &shared_locks, false, for_update_ts)?;
        } else {
            txn.put_shared_locks(key, &shared_locks, false);
        }
    } else {
        MVCC_DUPLICATE_CMD_COUNTER_VEC
            .acquire_pessimistic_lock_shared
            .inc();
    }

    Ok((
        PessimisticLockKeyResult::new_success(need_value, need_check_existence, None, val),
        old_value,
    ))
}

#[derive(Clone, Copy)]
struct ConflictInfo {
    conflict_start_ts: TimeStamp,
    conflict_commit_ts: TimeStamp,
}

impl ConflictInfo {
    fn into_locked_with_conflict_ts(self) -> TimeStamp {
        self.conflict_commit_ts
    }

    fn into_write_conflict_error(
        self,
        start_ts: TimeStamp,
        primary: Vec<u8>,
        key: Vec<u8>,
    ) -> MvccError {
        ErrorInner::WriteConflict {
            start_ts,
            conflict_start_ts: self.conflict_start_ts,
            conflict_commit_ts: self.conflict_commit_ts,
            key,
            primary,
            reason: WriteConflictReason::PessimisticRetry,
        }
        .into()
    }
}

fn is_already_exist(res: &MvccError) -> bool {
    matches!(res, MvccError(box ErrorInner::AlreadyExist { .. }))
}

pub mod tests {
    use concurrency_manager::ConcurrencyManager;
    use kvproto::kvrpcpb::Context;
    #[cfg(test)]
    use kvproto::kvrpcpb::PrewriteRequestPessimisticAction::*;
    use txn_types::{Lock, TimeStamp};

    use super::*;
    use crate::storage::{
        Engine,
        kv::WriteData,
        mvcc::{Error as MvccError, MvccReader},
    };
    #[cfg(test)]
    use crate::storage::{
        TestEngineBuilder,
        mvcc::tests::*,
        txn::actions::prewrite::tests::{
            OldValueRandomTest, old_value_put_delete_lock_insert, old_value_random,
        },
        txn::commands::pessimistic_rollback,
        txn::tests::*,
    };

    pub fn acquire_pessimistic_lock_allow_lock_with_conflict<E: Engine>(
        engine: &mut E,
        key: &[u8],
        pk: &[u8],
        start_ts: impl Into<TimeStamp>,
        for_update_ts: impl Into<TimeStamp>,
        need_value: bool,
        need_check_existence: bool,
        should_not_exist: bool,
        lock_only_if_exists: bool,
        ttl: u64,
    ) -> MvccResult<PessimisticLockKeyResult> {
        let ctx = Context::default();
        let snapshot = engine.snapshot(Default::default()).unwrap();
        let cm = ConcurrencyManager::new_for_test(0.into());
        let start_ts = start_ts.into();
        let mut txn = MvccTxn::new(start_ts, cm);
        let mut reader = SnapshotReader::new(start_ts, snapshot, true);
        let res = acquire_pessimistic_lock(
            &mut txn,
            &mut reader,
            Key::from_raw(key),
            pk,
            should_not_exist,
            ttl,
            for_update_ts.into(),
            need_value,
            need_check_existence,
            0.into(),
            false,
            lock_only_if_exists,
            true,
            false,
            false,
            |_| false,
            None,
        );
        if res.is_ok() {
            let modifies = txn.into_modifies();
            if !modifies.is_empty() {
                engine
                    .write(&ctx, WriteData::from_modifies(modifies))
                    .unwrap();
            }
        }
        res.map(|r| r.0)
    }

    pub fn must_succeed_allow_lock_with_conflict<E: Engine>(
        engine: &mut E,
        key: &[u8],
        pk: &[u8],
        start_ts: impl Into<TimeStamp>,
        for_update_ts: impl Into<TimeStamp>,
        need_value: bool,
        need_check_existence: bool,
        ttl: u64,
    ) -> PessimisticLockKeyResult {
        acquire_pessimistic_lock_allow_lock_with_conflict(
            engine,
            key,
            pk,
            start_ts,
            for_update_ts,
            need_value,
            need_check_existence,
            false,
            false,
            ttl,
        )
        .unwrap()
    }

    pub fn must_succeed_impl<E: Engine>(
        engine: &mut E,
        key: &[u8],
        pk: &[u8],
        start_ts: impl Into<TimeStamp>,
        should_not_exist: bool,
        lock_ttl: u64,
        for_update_ts: impl Into<TimeStamp>,
        need_value: bool,
        need_check_existence: bool,
        min_commit_ts: impl Into<TimeStamp>,
        lock_only_if_exists: bool,
    ) -> Option<Value> {
        let ctx = Context::default();
        let snapshot = engine.snapshot(Default::default()).unwrap();
        let min_commit_ts = min_commit_ts.into();
        let cm = ConcurrencyManager::new_for_test(min_commit_ts);
        let start_ts = start_ts.into();
        let mut txn = MvccTxn::new(start_ts, cm);
        let mut reader = SnapshotReader::new(start_ts, snapshot, true);
        let res = acquire_pessimistic_lock(
            &mut txn,
            &mut reader,
            Key::from_raw(key),
            pk,
            should_not_exist,
            lock_ttl,
            for_update_ts.into(),
            need_value,
            need_check_existence,
            min_commit_ts,
            false,
            lock_only_if_exists,
            false,
            false,
            false,
            |_| false,
            None,
        )
        .unwrap();
        let modifies = txn.into_modifies();
        if !modifies.is_empty() {
            engine
                .write(&ctx, WriteData::from_modifies(modifies))
                .unwrap();
        }
        // TODO: Adapt to new interface
        match res.0 {
            PessimisticLockKeyResult::Value(v) => v.map(|(value, _)| value),
            PessimisticLockKeyResult::Existence(e) => {
                if e {
                    Some(vec![])
                } else {
                    None
                }
            }
            PessimisticLockKeyResult::Empty => None,
            res => panic!("unexpected result: {:?}", res),
        }
    }

    pub fn must_succeed<E: Engine>(
        engine: &mut E,
        key: &[u8],
        pk: &[u8],
        start_ts: impl Into<TimeStamp>,
        for_update_ts: impl Into<TimeStamp>,
    ) {
        must_succeed_with_ttl(engine, key, pk, start_ts, for_update_ts, 0);
    }

    pub fn must_succeed_return_value<E: Engine>(
        engine: &mut E,
        key: &[u8],
        pk: &[u8],
        start_ts: impl Into<TimeStamp>,
        for_update_ts: impl Into<TimeStamp>,
        lock_only_if_exists: bool,
    ) -> Option<Value> {
        must_succeed_impl(
            engine,
            key,
            pk,
            start_ts,
            false,
            0,
            for_update_ts.into(),
            true,
            false,
            TimeStamp::zero(),
            lock_only_if_exists,
        )
    }

    pub fn must_succeed_with_ttl<E: Engine>(
        engine: &mut E,
        key: &[u8],
        pk: &[u8],
        start_ts: impl Into<TimeStamp>,
        for_update_ts: impl Into<TimeStamp>,
        ttl: u64,
    ) {
        assert!(
            must_succeed_impl(
                engine,
                key,
                pk,
                start_ts,
                false,
                ttl,
                for_update_ts.into(),
                false,
                false,
                TimeStamp::zero(),
                false,
            )
            .is_none()
        );
    }

    pub fn must_succeed_for_large_txn<E: Engine>(
        engine: &mut E,
        key: &[u8],
        pk: &[u8],
        start_ts: impl Into<TimeStamp>,
        for_update_ts: impl Into<TimeStamp>,
        lock_ttl: u64,
    ) {
        let for_update_ts = for_update_ts.into();
        let min_commit_ts = for_update_ts.next();
        must_succeed_impl(
            engine,
            key,
            pk,
            start_ts,
            false,
            lock_ttl,
            for_update_ts,
            false,
            false,
            min_commit_ts,
            false,
        );
    }

    pub fn must_err<E: Engine>(
        engine: &mut E,
        key: &[u8],
        pk: &[u8],
        start_ts: impl Into<TimeStamp>,
        for_update_ts: impl Into<TimeStamp>,
    ) -> MvccError {
        must_err_impl(
            engine,
            key,
            pk,
            start_ts,
            false,
            for_update_ts,
            false,
            false,
            TimeStamp::zero(),
            false,
            false,
        )
    }

    pub fn must_err_shared_lock<E: Engine>(
        engine: &mut E,
        key: &[u8],
        pk: &[u8],
        start_ts: impl Into<TimeStamp>,
        for_update_ts: impl Into<TimeStamp>,
    ) -> MvccError {
        must_err_impl(
            engine,
            key,
            pk,
            start_ts,
            false,
            for_update_ts,
            false,
            false,
            TimeStamp::zero(),
            false,
            true,
        )
    }

    pub fn must_err_return_value<E: Engine>(
        engine: &mut E,
        key: &[u8],
        pk: &[u8],
        start_ts: impl Into<TimeStamp>,
        for_update_ts: impl Into<TimeStamp>,
        lock_only_if_exists: bool,
    ) -> MvccError {
        must_err_impl(
            engine,
            key,
            pk,
            start_ts,
            false,
            for_update_ts,
            true,
            false,
            TimeStamp::zero(),
            lock_only_if_exists,
            false,
        )
    }

    fn must_err_impl<E: Engine>(
        engine: &mut E,
        key: &[u8],
        pk: &[u8],
        start_ts: impl Into<TimeStamp>,
        should_not_exist: bool,
        for_update_ts: impl Into<TimeStamp>,
        need_value: bool,
        need_check_existence: bool,
        min_commit_ts: impl Into<TimeStamp>,
        lock_only_if_exists: bool,
        is_shared_lock_req: bool,
    ) -> MvccError {
        let snapshot = engine.snapshot(Default::default()).unwrap();
        let min_commit_ts = min_commit_ts.into();
        let cm = ConcurrencyManager::new_for_test(min_commit_ts);
        let start_ts = start_ts.into();
        let mut txn = MvccTxn::new(start_ts, cm);
        let mut reader = SnapshotReader::new(start_ts, snapshot, true);
        acquire_pessimistic_lock(
            &mut txn,
            &mut reader,
            Key::from_raw(key),
            pk,
            should_not_exist,
            0,
            for_update_ts.into(),
            need_value,
            need_check_existence,
            min_commit_ts,
            false,
            lock_only_if_exists,
            false,
            is_shared_lock_req,
            false,
            |_| false,
            None,
        )
        .unwrap_err()
    }

    pub fn must_pessimistic_locked<E: Engine>(
        engine: &mut E,
        key: &[u8],
        start_ts: impl Into<TimeStamp>,
        for_update_ts: impl Into<TimeStamp>,
    ) -> Lock {
        let snapshot = engine.snapshot(Default::default()).unwrap();
        let mut reader = MvccReader::new(snapshot, None, true);
        let lock = match reader.load_lock(&Key::from_raw(key)).unwrap().unwrap() {
            Either::Left(lock) => lock,
            Either::Right(_shared_locks) => {
                unimplemented!("SharedLocks returned from load_lock is not supported here")
            }
        };
        assert_eq!(lock.ts, start_ts.into());
        assert_eq!(lock.for_update_ts, for_update_ts.into());
        assert!(lock.is_pessimistic_lock());
        lock
    }

    pub fn must_acquire_shared_pessimistic_lock<E: Engine>(
        engine: &mut E,
        key: &[u8],
        pk: &[u8],
        start_ts: impl Into<TimeStamp>,
        for_update_ts: impl Into<TimeStamp>,
        lock_ttl: u64,
    ) -> PessimisticLockKeyResult {
        let ctx = Context::default();
        let snapshot = engine.snapshot(Default::default()).unwrap();
        let min_commit_ts = TimeStamp::zero();
        let start_ts = start_ts.into();
        let for_update_ts = for_update_ts.into();
        let cm = ConcurrencyManager::new_for_test(min_commit_ts);
        let mut txn = MvccTxn::new(start_ts, cm);
        let mut reader = SnapshotReader::new(start_ts, snapshot, true);
        let res = acquire_pessimistic_lock(
            &mut txn,
            &mut reader,
            Key::from_raw(key),
            pk,
            false,
            lock_ttl,
            for_update_ts,
            false,
            false,
            min_commit_ts,
            false,
            false,
            false,
            true,
            false,
            |_| false,
            None,
        )
        .unwrap();
        let modifies = txn.into_modifies();
        if !modifies.is_empty() {
            engine
                .write(&ctx, WriteData::from_modifies(modifies))
                .unwrap();
        }
        res.0
    }

    #[cfg(test)]
    fn load_shared_locks<E: Engine>(engine: &mut E, key: &[u8]) -> SharedLocks {
        use tikv_util::Either;
        let snapshot = engine.snapshot(Default::default()).unwrap();
        let mut reader = MvccReader::new(snapshot, None, true);
        let lock_or_shared = reader
            .load_lock(&Key::from_raw(key))
            .unwrap()
            .expect("lock should exist");
        match lock_or_shared {
            Either::Right(shared_locks) => shared_locks,
            Either::Left(_) => panic!("Expected SharedLocks, got exclusive Lock"),
        }
    }

    #[test]
    fn test_pessimistic_lock() {
        let mut engine = TestEngineBuilder::new().build().unwrap();

        let k = b"k1";
        let v = b"v1";

        // TODO: Some corner cases don't give proper results. Although they are not
        // important, we should consider whether they are better to be fixed.

        // Normal
        must_succeed(&mut engine, k, k, 1, 1);
        must_pessimistic_locked(&mut engine, k, 1, 1);
        must_pessimistic_prewrite_put(&mut engine, k, v, k, 1, 1, DoPessimisticCheck);
        must_locked(&mut engine, k, 1);
        must_commit(&mut engine, k, 1, 2);
        must_unlocked(&mut engine, k);

        // Lock conflict
        must_prewrite_put(&mut engine, k, v, k, 3);
        must_err(&mut engine, k, k, 4, 4);
        must_cleanup(&mut engine, k, 3, 0);
        must_unlocked(&mut engine, k);
        must_succeed(&mut engine, k, k, 5, 5);
        must_prewrite_lock_err(&mut engine, k, k, 6);
        must_err(&mut engine, k, k, 6, 6);
        must_cleanup(&mut engine, k, 5, 0);
        must_unlocked(&mut engine, k);

        // Data conflict
        must_prewrite_put(&mut engine, k, v, k, 7);
        must_commit(&mut engine, k, 7, 9);
        must_unlocked(&mut engine, k);
        must_prewrite_lock_err(&mut engine, k, k, 8);
        must_err(&mut engine, k, k, 8, 8);
        must_succeed(&mut engine, k, k, 8, 9);
        must_pessimistic_prewrite_put(&mut engine, k, v, k, 8, 8, DoPessimisticCheck);
        must_commit(&mut engine, k, 8, 10);
        must_unlocked(&mut engine, k);

        // Rollback
        must_succeed(&mut engine, k, k, 11, 11);
        must_pessimistic_locked(&mut engine, k, 11, 11);
        must_cleanup(&mut engine, k, 11, 0);
        must_err(&mut engine, k, k, 11, 11);
        must_pessimistic_prewrite_put_err(&mut engine, k, v, k, 11, 11, DoPessimisticCheck);
        must_prewrite_lock_err(&mut engine, k, k, 11);
        must_unlocked(&mut engine, k);

        must_succeed(&mut engine, k, k, 12, 12);
        must_pessimistic_prewrite_put(&mut engine, k, v, k, 12, 12, DoPessimisticCheck);
        must_locked(&mut engine, k, 12);
        must_cleanup(&mut engine, k, 12, 0);
        must_err(&mut engine, k, k, 12, 12);
        must_pessimistic_prewrite_put_err(&mut engine, k, v, k, 12, 12, DoPessimisticCheck);
        must_prewrite_lock_err(&mut engine, k, k, 12);
        must_unlocked(&mut engine, k);

        // Duplicated
        must_succeed(&mut engine, k, k, 13, 13);
        must_pessimistic_locked(&mut engine, k, 13, 13);
        must_succeed(&mut engine, k, k, 13, 13);
        must_pessimistic_locked(&mut engine, k, 13, 13);
        must_pessimistic_prewrite_put(&mut engine, k, v, k, 13, 13, DoPessimisticCheck);
        must_locked(&mut engine, k, 13);
        must_pessimistic_prewrite_put(&mut engine, k, v, k, 13, 13, DoPessimisticCheck);
        must_locked(&mut engine, k, 13);
        must_commit(&mut engine, k, 13, 14);
        must_unlocked(&mut engine, k);
        must_commit(&mut engine, k, 13, 14);
        must_unlocked(&mut engine, k);

        // Pessimistic lock doesn't block reads.
        must_succeed(&mut engine, k, k, 15, 15);
        must_pessimistic_locked(&mut engine, k, 15, 15);
        must_get(&mut engine, k, 16, v);
        must_pessimistic_prewrite_delete(&mut engine, k, k, 15, 15, DoPessimisticCheck);
        must_get_err(&mut engine, k, 16);
        must_commit(&mut engine, k, 15, 17);

        // Rollback
        must_succeed(&mut engine, k, k, 18, 18);
        must_rollback(&mut engine, k, 18, false);
        must_unlocked(&mut engine, k);
        must_prewrite_put(&mut engine, k, v, k, 19);
        must_commit(&mut engine, k, 19, 20);
        must_err(&mut engine, k, k, 18, 21);
        must_unlocked(&mut engine, k);

        // LockTypeNotMatch
        must_prewrite_put(&mut engine, k, v, k, 23);
        must_locked(&mut engine, k, 23);
        must_err(&mut engine, k, k, 23, 23);
        must_cleanup(&mut engine, k, 23, 0);
        must_succeed(&mut engine, k, k, 24, 24);
        must_pessimistic_locked(&mut engine, k, 24, 24);
        must_prewrite_put_err(&mut engine, k, v, k, 24);
        must_rollback(&mut engine, k, 24, false);

        // Acquire lock on a prewritten key should fail.
        must_succeed(&mut engine, k, k, 26, 26);
        must_pessimistic_locked(&mut engine, k, 26, 26);
        must_pessimistic_prewrite_delete(&mut engine, k, k, 26, 26, DoPessimisticCheck);
        must_locked(&mut engine, k, 26);
        must_err(&mut engine, k, k, 26, 26);
        must_locked(&mut engine, k, 26);

        // Acquire lock on a committed key should fail.
        must_commit(&mut engine, k, 26, 27);
        must_unlocked(&mut engine, k);
        must_get_none(&mut engine, k, 28);
        must_err(&mut engine, k, k, 26, 26);
        must_unlocked(&mut engine, k);
        must_get_none(&mut engine, k, 28);
        // Pessimistic prewrite on a committed key should fail.
        must_pessimistic_prewrite_put_err(&mut engine, k, v, k, 26, 26, DoPessimisticCheck);
        must_unlocked(&mut engine, k);
        must_get_none(&mut engine, k, 28);
        // Currently we cannot avoid this.
        must_succeed(&mut engine, k, k, 26, 29);
        pessimistic_rollback::tests::must_success(&mut engine, k, 26, 29);
        must_unlocked(&mut engine, k);

        // Non pessimistic key in pessimistic transaction.
        must_pessimistic_prewrite_put(&mut engine, k, v, k, 30, 30, SkipPessimisticCheck);
        must_locked(&mut engine, k, 30);
        must_commit(&mut engine, k, 30, 31);
        must_unlocked(&mut engine, k);
        must_get_commit_ts(&mut engine, k, 30, 31);

        // Rollback collapsed.
        must_rollback(&mut engine, k, 32, false);
        must_rollback(&mut engine, k, 33, false);
        must_err(&mut engine, k, k, 32, 32);
        // Currently we cannot avoid this.
        must_succeed(&mut engine, k, k, 32, 34);
        pessimistic_rollback::tests::must_success(&mut engine, k, 32, 34);
        must_unlocked(&mut engine, k);

        // Acquire lock when there is lock with different for_update_ts.
        must_succeed(&mut engine, k, k, 35, 36);
        must_pessimistic_locked(&mut engine, k, 35, 36);
        must_succeed(&mut engine, k, k, 35, 35);
        must_pessimistic_locked(&mut engine, k, 35, 36);
        must_succeed(&mut engine, k, k, 35, 37);
        must_pessimistic_locked(&mut engine, k, 35, 37);

        // Cannot prewrite when there is another transaction's pessimistic lock.
        must_pessimistic_prewrite_put_err(&mut engine, k, v, k, 36, 36, DoPessimisticCheck);
        must_pessimistic_prewrite_put_err(&mut engine, k, v, k, 36, 38, DoPessimisticCheck);
        must_pessimistic_locked(&mut engine, k, 35, 37);
        // Cannot prewrite when there is another transaction's non-pessimistic lock.
        must_pessimistic_prewrite_put(&mut engine, k, v, k, 35, 37, DoPessimisticCheck);
        must_locked(&mut engine, k, 35);
        must_pessimistic_prewrite_put_err(&mut engine, k, v, k, 36, 38, DoPessimisticCheck);
        must_locked(&mut engine, k, 35);

        // Commit pessimistic transaction's key but with smaller commit_ts than
        // for_update_ts. Currently not checked, so in this case it will
        // actually be successfully committed.
        must_commit(&mut engine, k, 35, 36);
        must_unlocked(&mut engine, k);
        must_get_commit_ts(&mut engine, k, 35, 36);

        // Prewrite meets pessimistic lock on a non-pessimistic key.
        // Currently not checked, so prewrite will success.
        must_succeed(&mut engine, k, k, 40, 40);
        must_pessimistic_locked(&mut engine, k, 40, 40);
        must_pessimistic_prewrite_put(&mut engine, k, v, k, 40, 40, SkipPessimisticCheck);
        must_locked(&mut engine, k, 40);
        must_commit(&mut engine, k, 40, 41);
        must_unlocked(&mut engine, k);

        // Prewrite with different for_update_ts.
        // Currently not checked.
        must_succeed(&mut engine, k, k, 42, 45);
        must_pessimistic_locked(&mut engine, k, 42, 45);
        must_pessimistic_prewrite_put(&mut engine, k, v, k, 42, 43, DoPessimisticCheck);
        must_locked(&mut engine, k, 42);
        must_commit(&mut engine, k, 42, 45);
        must_unlocked(&mut engine, k);

        must_succeed(&mut engine, k, k, 46, 47);
        must_pessimistic_locked(&mut engine, k, 46, 47);
        must_pessimistic_prewrite_put(&mut engine, k, v, k, 46, 48, DoPessimisticCheck);
        must_locked(&mut engine, k, 46);
        must_commit(&mut engine, k, 46, 50);
        must_unlocked(&mut engine, k);

        // Prewrite on non-pessimistic key meets write with larger commit_ts than
        // current for_update_ts (non-pessimistic data conflict).
        // Normally non-pessimistic keys in pessimistic transactions are used when we
        // are sure that there won't be conflicts. So this case is also not checked, and
        // prewrite will succeeed.
        must_pessimistic_prewrite_put(&mut engine, k, v, k, 47, 48, SkipPessimisticCheck);
        must_locked(&mut engine, k, 47);
        must_cleanup(&mut engine, k, 47, 0);
        must_unlocked(&mut engine, k);

        // The rollback of the primary key in a pessimistic transaction should be
        // protected from being collapsed.
        must_succeed(&mut engine, k, k, 49, 60);
        must_pessimistic_prewrite_put(&mut engine, k, v, k, 49, 60, DoPessimisticCheck);
        must_locked(&mut engine, k, 49);
        must_cleanup(&mut engine, k, 49, 0);
        must_get_rollback_protected(&mut engine, k, 49, true);
        must_prewrite_put(&mut engine, k, v, k, 51);
        must_rollback(&mut engine, k, 51, false);
        must_err(&mut engine, k, k, 49, 60);

        // Overlapped rollback record will be written when the current start_ts equals
        // to another write records' commit ts. Now there is a commit record with
        // commit_ts = 50.
        must_succeed(&mut engine, k, k, 50, 61);
        must_pessimistic_prewrite_put(&mut engine, k, v, k, 50, 61, DoPessimisticCheck);
        must_locked(&mut engine, k, 50);
        must_cleanup(&mut engine, k, 50, 0);
        must_get_overlapped_rollback(&mut engine, k, 50, 46, WriteType::Put, Some(0));

        // start_ts and commit_ts interlacing
        for start_ts in &[140, 150, 160] {
            let for_update_ts = start_ts + 48;
            let commit_ts = start_ts + 50;
            must_succeed(&mut engine, k, k, *start_ts, for_update_ts);
            must_pessimistic_prewrite_put(
                &mut engine,
                k,
                v,
                k,
                *start_ts,
                for_update_ts,
                DoPessimisticCheck,
            );
            must_commit(&mut engine, k, *start_ts, commit_ts);
            must_get(&mut engine, k, commit_ts + 1, v);
        }

        must_rollback(&mut engine, k, 170, false);

        // Now the data should be like: (start_ts -> commit_ts)
        // 140 -> 190
        // 150 -> 200
        // 160 -> 210
        // 170 -> rollback
        must_get_commit_ts(&mut engine, k, 140, 190);
        must_get_commit_ts(&mut engine, k, 150, 200);
        must_get_commit_ts(&mut engine, k, 160, 210);
        must_get_rollback_ts(&mut engine, k, 170);
    }

    #[test]
    fn test_pessimistic_lock_return_value() {
        let mut engine = TestEngineBuilder::new().build().unwrap();
        let (k, v) = (b"k", b"v");

        assert_eq!(
            must_succeed_return_value(&mut engine, k, k, 10, 10, false),
            None
        );
        must_pessimistic_locked(&mut engine, k, 10, 10);
        pessimistic_rollback::tests::must_success(&mut engine, k, 10, 10);

        // Put
        must_prewrite_put(&mut engine, k, v, k, 10);
        // KeyIsLocked
        match must_err_return_value(&mut engine, k, k, 20, 20, false) {
            MvccError(box ErrorInner::KeyIsLocked(_)) => (),
            e => panic!("unexpected error: {}", e),
        };
        must_commit(&mut engine, k, 10, 20);
        // WriteConflict
        match must_err_return_value(&mut engine, k, k, 15, 15, false) {
            MvccError(box ErrorInner::WriteConflict { .. }) => (),
            e => panic!("unexpected error: {}", e),
        };
        assert_eq!(
            must_succeed_return_value(&mut engine, k, k, 25, 25, false),
            Some(v.to_vec())
        );
        must_pessimistic_locked(&mut engine, k, 25, 25);
        pessimistic_rollback::tests::must_success(&mut engine, k, 25, 25);

        // Skip Write::Lock
        must_prewrite_lock(&mut engine, k, k, 30);
        must_commit(&mut engine, k, 30, 40);
        assert_eq!(
            must_succeed_return_value(&mut engine, k, k, 45, 45, false),
            Some(v.to_vec())
        );
        must_pessimistic_locked(&mut engine, k, 45, 45);
        pessimistic_rollback::tests::must_success(&mut engine, k, 45, 45);

        // Skip Write::Rollback
        must_rollback(&mut engine, k, 50, false);
        assert_eq!(
            must_succeed_return_value(&mut engine, k, k, 55, 55, false),
            Some(v.to_vec())
        );
        must_pessimistic_locked(&mut engine, k, 55, 55);
        pessimistic_rollback::tests::must_success(&mut engine, k, 55, 55);

        // Delete
        must_prewrite_delete(&mut engine, k, k, 60);
        must_commit(&mut engine, k, 60, 70);
        assert_eq!(
            must_succeed_return_value(&mut engine, k, k, 75, 75, false),
            None
        );
        // Duplicated command
        assert_eq!(
            must_succeed_return_value(&mut engine, k, k, 75, 75, false),
            None
        );
        assert_eq!(
            must_succeed_return_value(&mut engine, k, k, 75, 55, false),
            Some(v.to_vec())
        );
        must_pessimistic_locked(&mut engine, k, 75, 75);
        pessimistic_rollback::tests::must_success(&mut engine, k, 75, 75);
    }

    #[test]
    fn test_pessimistic_lock_only_if_exists() {
        let mut engine = TestEngineBuilder::new().build().unwrap();
        let (k, v) = (b"k", b"v");

        // The key doesn't exist, no pessimistic lock is generated
        assert_eq!(
            must_succeed_return_value(&mut engine, k, k, 10, 10, true),
            None
        );
        must_unlocked(&mut engine, k);

        match must_err_impl(
            &mut engine,
            k,
            k,
            10,
            false,
            10,
            false,
            false,
            TimeStamp::zero(),
            true,
            false,
        ) {
            MvccError(box ErrorInner::LockIfExistsFailed {
                start_ts: _,
                key: _,
            }) => (),
            e => panic!("unexpected error: {}", e),
        };

        // Put the value, writecf: k_20_put_v
        must_prewrite_put(&mut engine, k, v, k, 10);
        must_commit(&mut engine, k, 10, 20);
        // Pessimistic lock generated
        assert_eq!(
            must_succeed_return_value(&mut engine, k, k, 25, 25, true),
            Some(v.to_vec())
        );
        must_pessimistic_locked(&mut engine, k, 25, 25);
        pessimistic_rollback::tests::must_success(&mut engine, k, 25, 25);

        // Skip Write::Lock, WriteRecord: k_20_put_v k_40_lock
        must_prewrite_lock(&mut engine, k, k, 30);
        must_commit(&mut engine, k, 30, 40);
        assert_eq!(
            must_succeed_return_value(&mut engine, k, k, 45, 45, true),
            Some(v.to_vec())
        );
        must_pessimistic_locked(&mut engine, k, 45, 45);
        pessimistic_rollback::tests::must_success(&mut engine, k, 45, 45);

        // Skip Write::Rollback WriteRecord: k_20_put_v k_40_lock k_50_R
        must_rollback(&mut engine, k, 50, false);
        assert_eq!(
            must_succeed_return_value(&mut engine, k, k, 55, 55, true),
            Some(v.to_vec())
        );
        must_pessimistic_locked(&mut engine, k, 55, 55);
        pessimistic_rollback::tests::must_success(&mut engine, k, 55, 55);

        // Delete WriteRecord: k_20_put_v k_40_lock k_50_R k_70_delete
        must_prewrite_delete(&mut engine, k, k, 60);
        must_commit(&mut engine, k, 60, 70);
        assert_eq!(
            must_succeed_return_value(&mut engine, k, k, 75, 75, true),
            None
        );
        must_unlocked(&mut engine, k);

        // Duplicated command
        assert_eq!(
            must_succeed_return_value(&mut engine, k, k, 75, 75, false),
            None
        );
        must_pessimistic_locked(&mut engine, k, 75, 75);
        assert_eq!(
            must_succeed_return_value(&mut engine, k, k, 75, 85, true),
            None
        );
        must_pessimistic_locked(&mut engine, k, 75, 85);
        pessimistic_rollback::tests::must_success(&mut engine, k, 75, 85);
        must_unlocked(&mut engine, k);
    }

    #[test]
    fn test_overwrite_pessimistic_lock() {
        let mut engine = TestEngineBuilder::new().build().unwrap();

        let k = b"k1";

        must_succeed(&mut engine, k, k, 1, 2);
        must_pessimistic_locked(&mut engine, k, 1, 2);
        must_succeed(&mut engine, k, k, 1, 1);
        must_pessimistic_locked(&mut engine, k, 1, 2);
        must_succeed(&mut engine, k, k, 1, 3);
        must_pessimistic_locked(&mut engine, k, 1, 3);
    }

    #[test]
    fn test_pessimistic_lock_check_gc_fence() {
        use pessimistic_rollback::tests::must_success as must_pessimistic_rollback;

        let mut engine = TestEngineBuilder::new().build().unwrap();

        // PUT,           Read
        //  `------^
        must_prewrite_put(&mut engine, b"k1", b"v1", b"k1", 10);
        must_commit(&mut engine, b"k1", 10, 30);
        must_cleanup_with_gc_fence(&mut engine, b"k1", 30, 0, 40, true);

        // PUT,           Read
        //  * (GC fence ts = 0)
        must_prewrite_put(&mut engine, b"k2", b"v2", b"k2", 11);
        must_commit(&mut engine, b"k2", 11, 30);
        must_cleanup_with_gc_fence(&mut engine, b"k2", 30, 0, 0, true);

        // PUT, LOCK,   LOCK, Read
        //  `---------^
        must_prewrite_put(&mut engine, b"k3", b"v3", b"k3", 12);
        must_commit(&mut engine, b"k3", 12, 30);
        must_prewrite_lock(&mut engine, b"k3", b"k3", 37);
        must_commit(&mut engine, b"k3", 37, 38);
        must_cleanup_with_gc_fence(&mut engine, b"k3", 30, 0, 40, true);
        must_prewrite_lock(&mut engine, b"k3", b"k3", 42);
        must_commit(&mut engine, b"k3", 42, 43);

        // PUT, LOCK,   LOCK, Read
        //  *
        must_prewrite_put(&mut engine, b"k4", b"v4", b"k4", 13);
        must_commit(&mut engine, b"k4", 13, 30);
        must_prewrite_lock(&mut engine, b"k4", b"k4", 37);
        must_commit(&mut engine, b"k4", 37, 38);
        must_prewrite_lock(&mut engine, b"k4", b"k4", 42);
        must_commit(&mut engine, b"k4", 42, 43);
        must_cleanup_with_gc_fence(&mut engine, b"k4", 30, 0, 0, true);

        // PUT,   PUT,    READ
        //  `-----^ `------^
        must_prewrite_put(&mut engine, b"k5", b"v5", b"k5", 14);
        must_commit(&mut engine, b"k5", 14, 20);
        must_prewrite_put(&mut engine, b"k5", b"v5x", b"k5", 21);
        must_commit(&mut engine, b"k5", 21, 30);
        must_cleanup_with_gc_fence(&mut engine, b"k5", 20, 0, 30, false);
        must_cleanup_with_gc_fence(&mut engine, b"k5", 30, 0, 40, true);

        // PUT,   PUT,    READ
        //  `-----^ *
        must_prewrite_put(&mut engine, b"k6", b"v6", b"k6", 15);
        must_commit(&mut engine, b"k6", 15, 20);
        must_prewrite_put(&mut engine, b"k6", b"v6x", b"k6", 22);
        must_commit(&mut engine, b"k6", 22, 30);
        must_cleanup_with_gc_fence(&mut engine, b"k6", 20, 0, 30, false);
        must_cleanup_with_gc_fence(&mut engine, b"k6", 30, 0, 0, true);

        // PUT,  LOCK,    READ
        //  `----------^
        // Note that this case is special because usually the `LOCK` is the first write
        // already got during prewrite/acquire_pessimistic_lock and will continue
        // searching an older version from the `LOCK` record.
        must_prewrite_put(&mut engine, b"k7", b"v7", b"k7", 16);
        must_commit(&mut engine, b"k7", 16, 30);
        must_prewrite_lock(&mut engine, b"k7", b"k7", 37);
        must_commit(&mut engine, b"k7", 37, 38);
        must_cleanup_with_gc_fence(&mut engine, b"k7", 30, 0, 40, true);

        let cases = vec![
            (b"k1" as &[u8], None),
            (b"k2", Some(b"v2" as &[u8])),
            (b"k3", None),
            (b"k4", Some(b"v4")),
            (b"k5", None),
            (b"k6", Some(b"v6x")),
            (b"k7", None),
        ];

        for (key, expected_value) in cases {
            // Test constraint check with `should_not_exist`.
            if expected_value.is_none() {
                assert!(
                    must_succeed_impl(
                        &mut engine,
                        key,
                        key,
                        50,
                        true,
                        0,
                        50,
                        false,
                        false,
                        51,
                        false
                    )
                    .is_none()
                );
                must_pessimistic_rollback(&mut engine, key, 50, 51);
            } else {
                must_err_impl(
                    &mut engine,
                    key,
                    key,
                    50,
                    true,
                    50,
                    false,
                    false,
                    51,
                    false,
                    false,
                );
            }
            must_unlocked(&mut engine, key);

            // Test getting value.
            let res = must_succeed_impl(
                &mut engine,
                key,
                key,
                50,
                false,
                0,
                50,
                true,
                false,
                51,
                false,
            );
            assert_eq!(res, expected_value.map(|v| v.to_vec()));
            must_pessimistic_rollback(&mut engine, key, 50, 51);

            // Test getting value when already locked.
            must_succeed(&mut engine, key, key, 50, 51);
            let res2 = must_succeed_impl(
                &mut engine,
                key,
                key,
                50,
                false,
                0,
                50,
                true,
                false,
                51,
                false,
            );
            assert_eq!(res2, expected_value.map(|v| v.to_vec()));
            must_pessimistic_rollback(&mut engine, key, 50, 51);
        }
    }

    #[test]
    fn test_old_value_put_delete_lock_insert() {
        let mut engine = crate::storage::TestEngineBuilder::new().build().unwrap();
        let start_ts = old_value_put_delete_lock_insert(&mut engine, b"k1");
        let key = Key::from_raw(b"k1");
        for should_not_exist in &[true, false] {
            for need_value in &[true, false] {
                for need_check_existence in &[true, false] {
                    let snapshot = engine.snapshot(Default::default()).unwrap();
                    let cm = ConcurrencyManager::new_for_test(start_ts);
                    let mut txn = MvccTxn::new(start_ts, cm);
                    let mut reader = SnapshotReader::new(start_ts, snapshot, true);
                    let need_old_value = true;
                    let lock_ttl = 0;
                    let for_update_ts = start_ts;
                    let min_commit_ts = 0.into();
                    let (_, old_value, _) = acquire_pessimistic_lock(
                        &mut txn,
                        &mut reader,
                        key.clone(),
                        key.as_encoded(),
                        *should_not_exist,
                        lock_ttl,
                        for_update_ts,
                        *need_value,
                        *need_check_existence,
                        min_commit_ts,
                        need_old_value,
                        false,
                        false,
                        false,
                        false,
                        |_| false,
                        None,
                    )
                    .unwrap();
                    assert_eq!(old_value, OldValue::None);
                }
            }
        }
    }

    #[test]
    fn test_old_value_for_update_ts() {
        let mut engine = TestEngineBuilder::new().build().unwrap();

        let k = b"k1";
        let v1 = b"v1";

        // Put v1 @ start ts 1, commit ts 2
        must_succeed(&mut engine, k, k, 1, 1);
        must_pessimistic_prewrite_put(&mut engine, k, v1, k, 1, 1, DoPessimisticCheck);
        must_commit(&mut engine, k, 1, 2);

        let v2 = b"v2";
        // Put v2 @ start ts 10, commit ts 11
        must_succeed(&mut engine, k, k, 10, 10);
        must_pessimistic_prewrite_put(&mut engine, k, v2, k, 10, 10, DoPessimisticCheck);
        must_commit(&mut engine, k, 10, 11);

        // Lock @ start ts 9, for update ts 12, commit ts 13
        let snapshot = engine.snapshot(Default::default()).unwrap();
        let min_commit_ts = TimeStamp::zero();
        let cm = ConcurrencyManager::new_for_test(min_commit_ts);
        let start_ts = TimeStamp::new(9);
        let for_update_ts = TimeStamp::new(12);
        let need_old_value = true;
        // Force to read old via reader.
        let need_value = false;
        let need_check_existence = false;
        let mut txn = MvccTxn::new(start_ts, cm.clone());
        let mut reader = SnapshotReader::new(start_ts, snapshot, true);
        let res = acquire_pessimistic_lock(
            &mut txn,
            &mut reader,
            Key::from_raw(k),
            k,
            false,
            0,
            for_update_ts,
            need_value,
            need_check_existence,
            min_commit_ts,
            need_old_value,
            false,
            false,
            false,
            false,
            |_| false,
            None,
        )
        .unwrap();
        assert_eq!(
            res.1,
            OldValue::Value {
                value: b"v2".to_vec()
            }
        );

        // Write the lock.
        let modifies = txn.into_modifies();
        if !modifies.is_empty() {
            engine
                .write(&Default::default(), WriteData::from_modifies(modifies))
                .unwrap();
        }

        // Lock again.
        let mut txn = MvccTxn::new(start_ts, cm);
        let snapshot = engine.snapshot(Default::default()).unwrap();
        let mut reader = SnapshotReader::new(start_ts, snapshot, true);
        let res = acquire_pessimistic_lock(
            &mut txn,
            &mut reader,
            Key::from_raw(k),
            k,
            false,
            0,
            for_update_ts,
            false,
            false,
            min_commit_ts,
            true,
            false,
            false,
            false,
            false,
            |_| false,
            None,
        )
        .unwrap();
        assert_eq!(
            res.1,
            OldValue::Value {
                value: b"v2".to_vec()
            }
        );
    }

    #[test]
    fn test_old_value_random() {
        let key = b"k1";
        let mut tests: Vec<OldValueRandomTest> = vec![];
        let mut tests_require_old_value_none: Vec<OldValueRandomTest> = vec![];

        for should_not_exist in &[true, false] {
            for need_value in &[true, false] {
                for need_check_existence in &[true, false] {
                    let should_not_exist = *should_not_exist;
                    let need_value = *need_value;
                    let t = Box::new(move |snapshot, start_ts| {
                        let key = Key::from_raw(key);
                        let cm = ConcurrencyManager::new_for_test(start_ts);
                        let mut txn = MvccTxn::new(start_ts, cm);
                        let mut reader = SnapshotReader::new(start_ts, snapshot, true);
                        let need_old_value = true;
                        let lock_ttl = 0;
                        let for_update_ts = start_ts;
                        let min_commit_ts = 0.into();
                        let (_, old_value, _) = acquire_pessimistic_lock(
                            &mut txn,
                            &mut reader,
                            key.clone(),
                            key.as_encoded(),
                            should_not_exist,
                            lock_ttl,
                            for_update_ts,
                            need_value,
                            *need_check_existence,
                            min_commit_ts,
                            need_old_value,
                            false,
                            false,
                            false,
                            false,
                            |_| false,
                            None,
                        )?;
                        Ok(old_value)
                    });
                    if should_not_exist {
                        tests_require_old_value_none.push(t);
                    } else {
                        tests.push(t);
                    }
                }
            }
        }
        let require_old_value_none = false;
        old_value_random(key, require_old_value_none, tests);
        let require_old_value_none = true;
        old_value_random(key, require_old_value_none, tests_require_old_value_none);
    }

    #[test]
    fn test_acquire_pessimistic_lock_should_not_exist() {
        let mut engine = TestEngineBuilder::new().build().unwrap();

        let (key, value) = (b"k", b"val");

        // T1: start_ts = 3, commit_ts = 5, put key:value
        must_succeed(&mut engine, key, key, 3, 3);
        must_pessimistic_prewrite_put(&mut engine, key, value, key, 3, 3, DoPessimisticCheck);
        must_commit(&mut engine, key, 3, 5);

        // T2: start_ts = 15, acquire pessimistic lock on k, with should_not_exist flag
        // set.
        let snapshot = engine.snapshot(Default::default()).unwrap();
        let min_commit_ts = TimeStamp::zero();
        let cm = ConcurrencyManager::new_for_test(min_commit_ts);
        let start_ts = TimeStamp::new(15);
        let for_update_ts = TimeStamp::new(15);
        let need_old_value = true;
        let need_value = false;
        let need_check_existence = false;
        let mut txn = MvccTxn::new(start_ts, cm.clone());
        let mut reader = SnapshotReader::new(start_ts, snapshot, true);
        let _res = acquire_pessimistic_lock(
            &mut txn,
            &mut reader,
            Key::from_raw(key),
            key,
            true,
            0,
            for_update_ts,
            need_value,
            need_check_existence,
            min_commit_ts,
            need_old_value,
            false,
            false,
            false,
            false,
            |_| false,
            None,
        )
        .unwrap_err();

        assert_eq!(cm.max_ts().into_inner(), 15);

        // T3: start_ts = 8, commit_ts = max_ts + 1 = 16, prewrite a DELETE operation on
        // k
        must_succeed(&mut engine, key, key, 8, 8);
        must_pessimistic_prewrite_delete(&mut engine, key, key, 8, 8, DoPessimisticCheck);
        must_commit(&mut engine, key, 8, cm.max_ts().into_inner() + 1);

        // T1: start_ts = 10, repeatedly acquire pessimistic lock on k, with
        // should_not_exist flag set
        let snapshot = engine.snapshot(Default::default()).unwrap();
        let start_ts = TimeStamp::new(10);
        let for_update_ts = TimeStamp::new(10);
        let need_old_value = true;
        let need_value = false;
        let check_existence = false;
        let mut txn = MvccTxn::new(start_ts, cm);
        let mut reader = SnapshotReader::new(start_ts, snapshot, true);
        let _res = acquire_pessimistic_lock(
            &mut txn,
            &mut reader,
            Key::from_raw(key),
            key,
            true,
            0,
            for_update_ts,
            need_value,
            check_existence,
            min_commit_ts,
            need_old_value,
            false,
            false,
            false,
            false,
            |_| false,
            None,
        )
        .unwrap_err();
    }

    #[test]
    fn test_check_existence() {
        use pessimistic_rollback::tests::must_success as must_pessimistic_rollback;
        let mut engine = TestEngineBuilder::new().build().unwrap();

        // k1: Not exists

        // k2: Exists
        must_prewrite_put(&mut engine, b"k2", b"v2", b"k2", 5);
        must_commit(&mut engine, b"k2", 5, 20);

        // k3: Delete
        must_prewrite_put(&mut engine, b"k3", b"v3", b"k3", 5);
        must_commit(&mut engine, b"k3", 5, 6);
        must_prewrite_delete(&mut engine, b"k3", b"k3", 7);
        must_commit(&mut engine, b"k3", 7, 20);

        // k4: Exist + Lock + Rollback
        must_prewrite_put(&mut engine, b"k4", b"v4", b"k4", 5);
        must_commit(&mut engine, b"k4", 5, 15);
        must_prewrite_lock(&mut engine, b"k4", b"k4", 16);
        must_commit(&mut engine, b"k4", 16, 17);
        must_rollback(&mut engine, b"k4", 20, true);

        // k5: GC fence invalid
        must_prewrite_put(&mut engine, b"k5", b"v5", b"k5", 5);
        must_commit(&mut engine, b"k5", 5, 6);
        // A invalid gc fence is assumed never pointing to a ts greater than GC
        // safepoint, and a read operation's ts is assumed never less than the
        // GC safepoint. Therefore since we will read at ts=10 later, we can't
        // put a version greater than 10 in this case.
        must_cleanup_with_gc_fence(&mut engine, b"k5", 6, 0, 8, true);

        for &need_value in &[false, true] {
            for &need_check_existence in &[false, true] {
                for &start_ts in &[30u64, 10u64] {
                    for &repeated_request in &[false, true] {
                        println!(
                            "{} {} {} {}",
                            need_value, need_check_existence, start_ts, repeated_request
                        );
                        if repeated_request {
                            for &k in &[b"k1", b"k2", b"k3", b"k4", b"k5"] {
                                must_succeed(&mut engine, k, k, start_ts, 30);
                            }
                        }

                        let expected_value = |value: Option<&[u8]>| {
                            if need_value {
                                value.map(|v| v.to_vec())
                            } else if need_check_existence {
                                value.map(|_| vec![])
                            } else {
                                None
                            }
                        };

                        let value1 = must_succeed_impl(
                            &mut engine,
                            b"k1",
                            b"k1",
                            start_ts,
                            false,
                            1000,
                            30,
                            need_value,
                            need_check_existence,
                            0,
                            false,
                        );
                        assert_eq!(value1, None);
                        must_pessimistic_rollback(&mut engine, b"k1", start_ts, 30);

                        let value2 = must_succeed_impl(
                            &mut engine,
                            b"k2",
                            b"k2",
                            start_ts,
                            false,
                            1000,
                            30,
                            need_value,
                            need_check_existence,
                            0,
                            false,
                        );
                        assert_eq!(value2, expected_value(Some(b"v2")));
                        must_pessimistic_rollback(&mut engine, b"k2", start_ts, 30);

                        let value3 = must_succeed_impl(
                            &mut engine,
                            b"k3",
                            b"k3",
                            start_ts,
                            false,
                            1000,
                            30,
                            need_value,
                            need_check_existence,
                            0,
                            false,
                        );
                        assert_eq!(value3, None);
                        must_pessimistic_rollback(&mut engine, b"k3", start_ts, 30);

                        let value4 = must_succeed_impl(
                            &mut engine,
                            b"k4",
                            b"k4",
                            start_ts,
                            false,
                            1000,
                            30,
                            need_value,
                            need_check_existence,
                            0,
                            false,
                        );
                        assert_eq!(value4, expected_value(Some(b"v4")));
                        must_pessimistic_rollback(&mut engine, b"k4", start_ts, 30);

                        let value5 = must_succeed_impl(
                            &mut engine,
                            b"k5",
                            b"k5",
                            start_ts,
                            false,
                            1000,
                            30,
                            need_value,
                            need_check_existence,
                            0,
                            false,
                        );
                        assert_eq!(value5, None);
                        must_pessimistic_rollback(&mut engine, b"k5", start_ts, 30);
                    }
                }
            }
        }
    }

    #[test]
    fn test_calculate_last_change_ts() {
        use engine_traits::CF_WRITE;
        use pd_client::FeatureGate;

        use crate::storage::txn::sched_pool::set_tls_feature_gate;

        let mut engine = TestEngineBuilder::new().build().unwrap();
        let key = b"k";

        let feature_gate = FeatureGate::default();
        feature_gate.set_version("6.4.0").unwrap();
        set_tls_feature_gate(feature_gate.clone());

        // Latest version is a PUT, but last_change_ts is enabled with cluster version
        // higher than 6.5.0.
        let write = Write::new(WriteType::Put, 15.into(), Some(b"value".to_vec()));
        engine
            .put_cf(
                Default::default(),
                CF_WRITE,
                Key::from_raw(key).append_ts(20.into()),
                write.as_ref().to_bytes(),
            )
            .unwrap();
        must_succeed(&mut engine, key, key, 10, 30);
        let lock = must_pessimistic_locked(&mut engine, key, 10, 30);
        assert_eq!(lock.last_change, LastChange::Unknown);
        pessimistic_rollback::tests::must_success(&mut engine, key, 10, 30);
        // Set cluster version to 6.5.0, last_change_ts should work now.
        feature_gate.set_version("6.5.0").unwrap();
        must_succeed(&mut engine, key, key, 10, 30);
        let lock = must_pessimistic_locked(&mut engine, key, 10, 30);
        assert_eq!(lock.last_change, LastChange::make_exist(20.into(), 1));
        pessimistic_rollback::tests::must_success(&mut engine, key, 10, 30);

        // Latest version is a DELETE
        let write = Write::new(WriteType::Delete, 40.into(), None);
        engine
            .put_cf(
                Default::default(),
                CF_WRITE,
                Key::from_raw(key).append_ts(50.into()),
                write.as_ref().to_bytes(),
            )
            .unwrap();
        must_succeed(&mut engine, key, key, 60, 70);
        let lock = must_pessimistic_locked(&mut engine, key, 60, 70);
        assert_eq!(lock.last_change, LastChange::make_exist(50.into(), 1));
        pessimistic_rollback::tests::must_success(&mut engine, key, 60, 70);

        // Latest version is a LOCK without last_change_ts
        let write = Write::new(WriteType::Lock, 70.into(), None);
        engine
            .put_cf(
                Default::default(),
                CF_WRITE,
                Key::from_raw(key).append_ts(75.into()),
                write.as_ref().to_bytes(),
            )
            .unwrap();
        must_succeed(&mut engine, key, key, 80, 80);
        let lock = must_pessimistic_locked(&mut engine, key, 80, 80);
        assert_eq!(lock.last_change, LastChange::NotExist);
        pessimistic_rollback::tests::must_success(&mut engine, key, 80, 80);

        // Latest version is a ROLLBACK without last_change_ts
        let write = Write::new(WriteType::Lock, 90.into(), None);
        engine
            .put_cf(
                Default::default(),
                CF_WRITE,
                Key::from_raw(key).append_ts(90.into()),
                write.as_ref().to_bytes(),
            )
            .unwrap();
        must_succeed(&mut engine, key, key, 95, 95);
        let lock = must_pessimistic_locked(&mut engine, key, 95, 95);
        assert_eq!(lock.last_change, LastChange::NotExist);
        pessimistic_rollback::tests::must_success(&mut engine, key, 95, 95);

        // Latest version is a LOCK with last_change_ts
        let write = Write::new(WriteType::Lock, 100.into(), None)
            .set_last_change(LastChange::make_exist(40.into(), 4));
        engine
            .put_cf(
                Default::default(),
                CF_WRITE,
                Key::from_raw(key).append_ts(110.into()),
                write.as_ref().to_bytes(),
            )
            .unwrap();
        must_succeed(&mut engine, key, key, 120, 130);
        let lock = must_pessimistic_locked(&mut engine, key, 120, 130);
        assert_eq!(lock.last_change, LastChange::make_exist(40.into(), 5));
        pessimistic_rollback::tests::must_success(&mut engine, key, 120, 130);

        // Latest version is a ROLLBACK with last_change_ts
        let write = Write::new(WriteType::Rollback, 120.into(), None)
            .set_last_change(LastChange::make_exist(40.into(), 5));
        engine
            .put_cf(
                Default::default(),
                CF_WRITE,
                Key::from_raw(key).append_ts(120.into()),
                write.as_ref().to_bytes(),
            )
            .unwrap();
        must_succeed(&mut engine, key, key, 140, 140);
        let lock = must_pessimistic_locked(&mut engine, key, 140, 140);
        assert_eq!(lock.last_change, LastChange::make_exist(40.into(), 6));
        pessimistic_rollback::tests::must_success(&mut engine, key, 140, 140);

        // Lock on a key with no write record
        must_succeed(&mut engine, b"k2", b"k2", 150, 150);
        let lock = must_pessimistic_locked(&mut engine, b"k2", 150, 150);
        assert_eq!(lock.last_change, LastChange::NotExist);
    }

    #[test]
    fn test_lock_with_conflict() {
        use pessimistic_rollback::tests::must_success as must_pessimistic_rollback;

        let mut engine = TestEngineBuilder::new().build().unwrap();

        must_prewrite_put(&mut engine, b"k1", b"v1", b"k1", 10);
        must_commit(&mut engine, b"k1", 10, 20);

        // Normal cases.
        must_succeed_allow_lock_with_conflict(&mut engine, b"k1", b"k1", 10, 30, false, false, 1)
            .assert_empty();
        must_pessimistic_rollback(&mut engine, b"k1", 10, 30);
        must_unlocked(&mut engine, b"k1");

        must_succeed_allow_lock_with_conflict(&mut engine, b"k1", b"k1", 10, 30, false, true, 1)
            .assert_existence(true);
        must_pessimistic_rollback(&mut engine, b"k1", 10, 30);
        must_unlocked(&mut engine, b"k1");

        must_succeed_allow_lock_with_conflict(&mut engine, b"k1", b"k1", 10, 30, true, false, 1)
            .assert_value(Some(b"v1"));
        must_pessimistic_rollback(&mut engine, b"k1", 10, 30);
        must_unlocked(&mut engine, b"k1");

        must_succeed_allow_lock_with_conflict(&mut engine, b"k1", b"k1", 10, 30, true, true, 1)
            .assert_value(Some(b"v1"));
        must_pessimistic_rollback(&mut engine, b"k1", 10, 30);
        must_unlocked(&mut engine, b"k1");

        // Conflicting cases.
        for &(need_value, need_check_existence) in
            &[(false, false), (false, true), (true, false), (true, true)]
        {
            must_succeed_allow_lock_with_conflict(
                &mut engine,
                b"k1",
                b"k1",
                10,
                15,
                need_value,
                need_check_existence,
                1,
            )
            .assert_locked_with_conflict(Some(b"v1"), 20);
            let lock = must_pessimistic_locked(&mut engine, b"k1", 10, 20);
            assert!(lock.is_pessimistic_lock_with_conflict());
            must_pessimistic_rollback(&mut engine, b"k1", 10, 20);
            must_unlocked(&mut engine, b"k1");
        }

        // Idempotency
        must_succeed_allow_lock_with_conflict(&mut engine, b"k1", b"k1", 10, 50, false, false, 1)
            .assert_empty();
        let force_lock = must_succeed_allow_lock_with_conflict;
        let expected = PessimisticLockKeyResult::LockedWithConflict {
            value: Some((b"v1".to_vec(), 20.into())),
            conflict_ts: 50.into(),
        };
        for ts in [40, 15] {
            let res = force_lock(&mut engine, b"k1", b"k1", 10, ts, false, false, 1);
            assert_eq!(res, expected);
        }
        let lock = must_pessimistic_locked(&mut engine, b"k1", 10, 50);
        assert!(!lock.is_pessimistic_lock_with_conflict());
        must_pessimistic_rollback(&mut engine, b"k1", 10, 50);
        must_unlocked(&mut engine, b"k1");

        // Lock waiting.
        must_succeed_allow_lock_with_conflict(&mut engine, b"k1", b"k1", 10, 50, false, false, 1)
            .assert_empty();
        let err = acquire_pessimistic_lock_allow_lock_with_conflict(
            &mut engine,
            b"k1",
            b"k1",
            11,
            55,
            false,
            false,
            false,
            false,
            1,
        )
        .unwrap_err();
        assert!(matches!(err, MvccError(box ErrorInner::KeyIsLocked(_))));
        let err = acquire_pessimistic_lock_allow_lock_with_conflict(
            &mut engine,
            b"k1",
            b"k1",
            9,
            9,
            false,
            false,
            false,
            false,
            1,
        )
        .unwrap_err();
        assert!(matches!(err, MvccError(box ErrorInner::KeyIsLocked(_))));
        must_pessimistic_locked(&mut engine, b"k1", 10, 50);
        must_pessimistic_rollback(&mut engine, b"k1", 10, 50);
        must_unlocked(&mut engine, b"k1");
    }

    #[test]
    fn test_repeated_request_check_should_not_exist() {
        let mut engine = TestEngineBuilder::new().build().unwrap();

        for &(return_values, check_existence) in
            &[(false, false), (false, true), (true, false), (true, true)]
        {
            let key = &[b'k', (return_values as u8 * 2) + check_existence as u8] as &[u8];

            // An empty key.
            must_succeed(&mut engine, key, key, 10, 10);
            let res = must_succeed_impl(
                &mut engine,
                key,
                key,
                10,
                true,
                1000,
                10,
                return_values,
                check_existence,
                15,
                false,
            );
            assert!(res.is_none());
            must_pessimistic_prewrite_lock(&mut engine, key, key, 10, 10, DoPessimisticCheck);
            must_commit(&mut engine, key, 10, 19);

            // The key has one record: Lock(10, 19)
            must_succeed(&mut engine, key, key, 20, 20);
            let res = must_succeed_impl(
                &mut engine,
                key,
                key,
                20,
                true,
                1000,
                20,
                return_values,
                check_existence,
                25,
                false,
            );
            assert!(res.is_none());
            must_pessimistic_prewrite_put(&mut engine, key, b"v1", key, 20, 20, DoPessimisticCheck);
            must_commit(&mut engine, key, 20, 29);

            // The key has records:
            // Lock(10, 19), Put(20, 29)
            must_succeed(&mut engine, key, key, 30, 30);
            let error = must_err_impl(
                &mut engine,
                key,
                key,
                30,
                true,
                30,
                return_values,
                check_existence,
                35,
                false,
                false,
            );
            assert!(matches!(
                error,
                MvccError(box ErrorInner::AlreadyExist { .. })
            ));
            must_pessimistic_prewrite_lock(&mut engine, key, key, 30, 30, DoPessimisticCheck);
            must_commit(&mut engine, key, 30, 39);

            // Lock(10, 19), Put(20, 29), Lock(30, 39)
            must_succeed(&mut engine, key, key, 40, 40);
            let error = must_err_impl(
                &mut engine,
                key,
                key,
                40,
                true,
                40,
                return_values,
                check_existence,
                45,
                false,
                false,
            );
            assert!(matches!(
                error,
                MvccError(box ErrorInner::AlreadyExist { .. })
            ));
            must_pessimistic_prewrite_delete(&mut engine, key, key, 40, 40, DoPessimisticCheck);
            must_commit(&mut engine, key, 40, 49);

            // Lock(10, 19), Put(20, 29), Lock(30, 39), Delete(40, 49)
            must_succeed(&mut engine, key, key, 50, 50);
            let res = must_succeed_impl(
                &mut engine,
                key,
                key,
                50,
                true,
                1000,
                50,
                return_values,
                check_existence,
                55,
                false,
            );
            assert!(res.is_none());
            must_pessimistic_prewrite_lock(&mut engine, key, key, 50, 50, DoPessimisticCheck);
            must_commit(&mut engine, key, 50, 59);

            // Lock(10, 19), Put(20, 29), Lock(30, 39), Delete(40, 49), Lock(50, 59)
            must_succeed(&mut engine, key, key, 60, 60);
            let res = must_succeed_impl(
                &mut engine,
                key,
                key,
                60,
                true,
                1000,
                60,
                return_values,
                check_existence,
                65,
                false,
            );
            assert!(res.is_none());
            must_pessimistic_prewrite_lock(&mut engine, key, key, 60, 60, DoPessimisticCheck);
            must_commit(&mut engine, key, 60, 69);
        }
    }

    #[test]
    fn test_lock_with_conflict_should_not_exist() {
        let mut engine = TestEngineBuilder::new().build().unwrap();

        must_prewrite_put(&mut engine, b"k1", b"v1", b"k1", 20);
        must_commit(&mut engine, b"k1", 20, 30);

        // Key already exists.
        let e = acquire_pessimistic_lock_allow_lock_with_conflict(
            &mut engine,
            b"k1",
            b"k1",
            10,
            10,
            false,
            false,
            true,
            false,
            1,
        )
        .unwrap_err();
        match e {
            MvccError(box ErrorInner::WriteConflict { .. }) => (),
            e => panic!("unexpected error: {:?}", e),
        }
        must_unlocked(&mut engine, b"k1");

        // Key already exists and already locked by the same txn.
        must_succeed(&mut engine, b"k1", b"k1", 10, 30);
        must_pessimistic_locked(&mut engine, b"k1", 10, 30);
        let e = acquire_pessimistic_lock_allow_lock_with_conflict(
            &mut engine,
            b"k1",
            b"k1",
            10,
            10,
            false,
            false,
            true,
            false,
            1,
        )
        .unwrap_err();
        match e {
            MvccError(box ErrorInner::WriteConflict { .. }) => (),
            e => panic!("unexpected error: {:?}", e),
        }
        must_pessimistic_locked(&mut engine, b"k1", 10, 30);

        // Key already exists and already locked by a larger for_update_ts (stale
        // request).
        must_succeed(&mut engine, b"k1", b"k1", 10, 40);
        must_pessimistic_locked(&mut engine, b"k1", 10, 40);
        let e = acquire_pessimistic_lock_allow_lock_with_conflict(
            &mut engine,
            b"k1",
            b"k1",
            10,
            10,
            false,
            false,
            true,
            false,
            1,
        )
        .unwrap_err();
        match e {
            MvccError(box ErrorInner::WriteConflict { .. }) => (),
            e => panic!("unexpected error: {:?}", e),
        }
        must_pessimistic_locked(&mut engine, b"k1", 10, 40);

        // Key not exist.
        must_pessimistic_prewrite_delete(&mut engine, b"k1", b"k1", 10, 40, DoPessimisticCheck);
        must_commit(&mut engine, b"k1", 10, 60);
        must_unlocked(&mut engine, b"k1");

        acquire_pessimistic_lock_allow_lock_with_conflict(
            &mut engine,
            b"k1",
            b"k1",
            50,
            50,
            false,
            false,
            true,
            false,
            1,
        )
        .unwrap()
        .assert_locked_with_conflict(None, 60);
        must_pessimistic_locked(&mut engine, b"k1", 50, 60);
        // Key not exist and key is already locked (idempotency).
        acquire_pessimistic_lock_allow_lock_with_conflict(
            &mut engine,
            b"k1",
            b"k1",
            50,
            50,
            false,
            false,
            true,
            false,
            1,
        )
        .unwrap()
        .assert_locked_with_conflict(None, 60);
        must_pessimistic_locked(&mut engine, b"k1", 50, 60);

        // Key not exist and key is locked with a larger for_update_ts (stale request).
        must_succeed(&mut engine, b"k1", b"k1", 50, 70);
        acquire_pessimistic_lock_allow_lock_with_conflict(
            &mut engine,
            b"k1",
            b"k1",
            50,
            50,
            false,
            false,
            true,
            false,
            1,
        )
        .unwrap()
        .assert_locked_with_conflict(None, 70);
        must_pessimistic_locked(&mut engine, b"k1", 50, 70);

        // The following test cases tests if `allow_lock_with_conflict` causes any
        // problem when there's no write conflict.

        // Key not exist and no conflict.
        acquire_pessimistic_lock_allow_lock_with_conflict(
            &mut engine,
            b"k2",
            b"k2",
            10,
            10,
            false,
            false,
            true,
            false,
            1,
        )
        .unwrap()
        .assert_empty();
        must_pessimistic_locked(&mut engine, b"k2", 10, 10);

        // Idempotency
        acquire_pessimistic_lock_allow_lock_with_conflict(
            &mut engine,
            b"k2",
            b"k2",
            10,
            10,
            false,
            false,
            true,
            false,
            1,
        )
        .unwrap()
        .assert_empty();
        must_pessimistic_locked(&mut engine, b"k2", 10, 10);

        // Locked by a larger for_update_ts (stale request).
        // Note that in this case, the client must have been requested a lock with
        // larger for_update_ts, and the current request must be stale.
        // Therefore it doesn't matter what result this request returns. It only
        // need to guarantee the data won't be broken.
        must_succeed(&mut engine, b"k2", b"k2", 10, 20);
        must_pessimistic_locked(&mut engine, b"k2", 10, 20);
        acquire_pessimistic_lock_allow_lock_with_conflict(
            &mut engine,
            b"k2",
            b"k2",
            10,
            10,
            false,
            false,
            true,
            false,
            1,
        )
        .unwrap()
        .assert_locked_with_conflict(None, 20);
        must_pessimistic_locked(&mut engine, b"k2", 10, 20);

        // Locked by a smaller for_update_ts.
        acquire_pessimistic_lock_allow_lock_with_conflict(
            &mut engine,
            b"k2",
            b"k2",
            10,
            25,
            false,
            false,
            true,
            false,
            1,
        )
        .unwrap()
        .assert_empty();
        must_pessimistic_locked(&mut engine, b"k2", 10, 25);

        // Key exists and no conflict.
        must_pessimistic_prewrite_put(&mut engine, b"k2", b"v2", b"k2", 10, 20, DoPessimisticCheck);
        must_commit(&mut engine, b"k2", 10, 30);
        must_unlocked(&mut engine, b"k2");

        let e = acquire_pessimistic_lock_allow_lock_with_conflict(
            &mut engine,
            b"k2",
            b"k2",
            40,
            40,
            false,
            false,
            true,
            false,
            1,
        )
        .unwrap_err();
        match e {
            MvccError(box ErrorInner::AlreadyExist { .. }) => (),
            e => panic!("unexpected error: {:?}", e),
        }
        must_unlocked(&mut engine, b"k2");

        // Key exists, no conflict, and key is already locked.
        must_succeed(&mut engine, b"k2", b"k2", 40, 40);
        must_pessimistic_locked(&mut engine, b"k2", 40, 40);
        let e = acquire_pessimistic_lock_allow_lock_with_conflict(
            &mut engine,
            b"k2",
            b"k2",
            40,
            40,
            false,
            false,
            true,
            false,
            1,
        )
        .unwrap_err();
        match e {
            MvccError(box ErrorInner::AlreadyExist { .. }) => (),
            e => panic!("unexpected error: {:?}", e),
        }
        must_pessimistic_locked(&mut engine, b"k2", 40, 40);

        // Key exists, no conflict, and key is locked with a larger for_update_ts (stale
        // request).
        // Note that in this case, the client must have been requested a lock with
        // larger for_update_ts, and the current request must be stale.
        // Therefore it doesn't matter what result this request returns. It only
        // need to guarantee the data won't be broken.
        must_succeed(&mut engine, b"k2", b"k2", 40, 50);
        must_pessimistic_locked(&mut engine, b"k2", 40, 50);
        let e = acquire_pessimistic_lock_allow_lock_with_conflict(
            &mut engine,
            b"k2",
            b"k2",
            40,
            40,
            false,
            false,
            true,
            false,
            1,
        )
        .unwrap_err();
        match e {
            MvccError(box ErrorInner::AlreadyExist { .. }) => (),
            e => panic!("unexpected error: {:?}", e),
        }
        must_pessimistic_locked(&mut engine, b"k2", 40, 50);

        // Key exists, no conflict, and key is locked with a smaller for_update_ts.
        let e = acquire_pessimistic_lock_allow_lock_with_conflict(
            &mut engine,
            b"k2",
            b"k2",
            40,
            60,
            false,
            false,
            true,
            false,
            1,
        )
        .unwrap_err();
        match e {
            MvccError(box ErrorInner::AlreadyExist { .. }) => (),
            e => panic!("unexpected error: {:?}", e),
        }
        must_pessimistic_locked(&mut engine, b"k2", 40, 50);
    }

    #[test]
    fn test_lock_with_conflict_lock_only_if_exists() {
        let mut engine = TestEngineBuilder::new().build().unwrap();

        must_prewrite_put(&mut engine, b"k1", b"v1", b"k1", 20);
        must_commit(&mut engine, b"k1", 20, 30);

        // Key exists.
        acquire_pessimistic_lock_allow_lock_with_conflict(
            &mut engine,
            b"k1",
            b"k1",
            10,
            10,
            true,
            false,
            false,
            true,
            1,
        )
        .unwrap()
        .assert_locked_with_conflict(Some(b"v1"), 30);
        let lock = must_pessimistic_locked(&mut engine, b"k1", 10, 30);
        assert!(lock.is_pessimistic_lock_with_conflict());

        // Key exists and already locked (idempotency).
        acquire_pessimistic_lock_allow_lock_with_conflict(
            &mut engine,
            b"k1",
            b"k1",
            10,
            10,
            true,
            false,
            false,
            true,
            1,
        )
        .unwrap()
        .assert_locked_with_conflict(Some(b"v1"), 30);
        let lock = must_pessimistic_locked(&mut engine, b"k1", 10, 30);
        assert!(lock.is_pessimistic_lock_with_conflict());

        // Key exists and is locked with a larger for_update_ts (stale request)
        must_succeed(&mut engine, b"k1", b"k1", 10, 40);
        acquire_pessimistic_lock_allow_lock_with_conflict(
            &mut engine,
            b"k1",
            b"k1",
            10,
            10,
            true,
            false,
            false,
            true,
            1,
        )
        .unwrap()
        .assert_locked_with_conflict(Some(b"v1"), 40);
        let lock = must_pessimistic_locked(&mut engine, b"k1", 10, 40);
        assert!(lock.is_pessimistic_lock_with_conflict());

        // Key not exist.
        must_pessimistic_prewrite_delete(&mut engine, b"k1", b"k1", 10, 40, DoPessimisticCheck);
        must_commit(&mut engine, b"k1", 10, 60);
        must_unlocked(&mut engine, b"k1");

        let e = acquire_pessimistic_lock_allow_lock_with_conflict(
            &mut engine,
            b"k1",
            b"k1",
            50,
            50,
            true,
            false,
            false,
            true,
            1,
        )
        .unwrap_err();
        match e {
            MvccError(box ErrorInner::WriteConflict { .. }) => (),
            e => panic!("unexpected error: {:?}", e),
        }
        must_unlocked(&mut engine, b"k1");

        // lock_only_if_exists didn't handle the case that the key doesn't exist but
        // already locked. So do not test it in this case.

        // The following test cases tests if `allow_lock_with_conflict` causes any
        // problem when there's no write conflict.

        // Key not exist and no conflict.
        acquire_pessimistic_lock_allow_lock_with_conflict(
            &mut engine,
            b"k2",
            b"k2",
            10,
            10,
            true,
            false,
            false,
            true,
            1,
        )
        .unwrap()
        .assert_value(None);
        must_unlocked(&mut engine, b"k2");

        // Key exists and no conflict.
        must_prewrite_put(&mut engine, b"k2", b"v2", b"k2", 10);
        must_commit(&mut engine, b"k2", 10, 30);

        acquire_pessimistic_lock_allow_lock_with_conflict(
            &mut engine,
            b"k2",
            b"k2",
            40,
            40,
            true,
            false,
            false,
            true,
            1,
        )
        .unwrap()
        .assert_value(Some(b"v2"));
        must_pessimistic_locked(&mut engine, b"k2", 40, 40);

        // Key exists, no conflict and already locked (idempotency).
        acquire_pessimistic_lock_allow_lock_with_conflict(
            &mut engine,
            b"k2",
            b"k2",
            40,
            40,
            true,
            false,
            false,
            true,
            1,
        )
        .unwrap()
        .assert_value(Some(b"v2"));
        must_pessimistic_locked(&mut engine, b"k2", 40, 40);

        // Key exists, no conflict and locked with a larger for_update_ts (stale
        // request).
        // Note that in this case, the client must have been requested a lock with
        // larger for_update_ts, and the current request must be stale.
        // Therefore it doesn't matter what result this request returns. It only
        // need to guarantee the data won't be broken.
        must_succeed(&mut engine, b"k2", b"k2", 40, 50);
        must_pessimistic_locked(&mut engine, b"k2", 40, 50);
        acquire_pessimistic_lock_allow_lock_with_conflict(
            &mut engine,
            b"k2",
            b"k2",
            40,
            40,
            true,
            false,
            false,
            true,
            1,
        )
        .unwrap()
        .assert_locked_with_conflict(Some(b"v2"), 50);
        must_pessimistic_locked(&mut engine, b"k2", 40, 50);
    }

    #[cfg(test)]
    fn request_exclusive_lock<E: Engine>(
        engine: &mut E,
        key: &[u8],
        primary: &[u8],
        start_ts: u64,
        for_update_ts: u64,
        upgrade: bool,
        force: bool,
    ) -> MvccResult<()> {
        let snapshot = engine.snapshot(Default::default()).unwrap();
        let mut txn = MvccTxn::new(start_ts.into(), ConcurrencyManager::new_for_test(0.into()));
        let mut reader = SnapshotReader::new(start_ts.into(), snapshot, true);
        acquire_pessimistic_lock(
            &mut txn,
            &mut reader,
            Key::from_raw(key),
            primary,
            false,
            3000,
            for_update_ts.into(),
            false,
            false,
            0.into(),
            false,
            false,
            force,
            false,
            upgrade,
            |_| false,
            None,
        )?;
        let modifies = txn.into_modifies();
        if !modifies.is_empty() {
            engine
                .write(&Context::default(), WriteData::from_modifies(modifies))
                .unwrap();
        }
        Ok(())
    }

    #[cfg(test)]
    fn put_raw_write<E: Engine>(
        engine: &mut E,
        key: &[u8],
        start_ts: u64,
        commit_ts: u64,
        ty: WriteType,
    ) {
        let mut txn = MvccTxn::new(start_ts.into(), ConcurrencyManager::new_for_test(0.into()));
        txn.put_write(
            Key::from_raw(key),
            commit_ts.into(),
            Write::new(ty, start_ts.into(), None).as_ref().to_bytes(),
        );
        engine
            .write(
                &Context::default(),
                WriteData::from_modifies(txn.into_modifies()),
            )
            .unwrap();
    }

    #[test]
    fn test_shared_primary_reentry_and_upgrade_preserve_pushed_bounds() {
        let mut engine = TestEngineBuilder::new().build().unwrap();
        let key = b"primary";
        must_acquire_shared_pessimistic_lock(&mut engine, key, key, 10, 20, 3000);
        let mut holders = load_shared_locks(&mut engine, key);
        let mut member = holders.get_lock(&10.into()).unwrap().unwrap().clone();
        member.min_commit_ts = 200.into();
        member.ttl = 8000;
        holders.update_lock(member).unwrap();
        let mut txn = MvccTxn::new(10.into(), ConcurrencyManager::new_for_test(200.into()));
        txn.put_shared_locks(Key::from_raw(key), &holders, false);
        write(&engine, &Context::default(), txn.into_modifies());

        must_acquire_shared_pessimistic_lock(&mut engine, key, key, 10, 30, 2000);
        request_exclusive_lock(&mut engine, key, key, 10, 40, true, false).unwrap();
        request_exclusive_lock(&mut engine, key, key, 10, 50, false, false).unwrap();
        let lock = must_pessimistic_locked(&mut engine, key, 10, 50);
        assert_eq!(lock.ttl, 8000);
        assert_eq!(lock.min_commit_ts, 200.into());
    }

    #[test]
    fn test_upgrade_and_replay_ignore_compatible_history_when_holder_exists() {
        let mut engine = TestEngineBuilder::new().build().unwrap();
        let key = b"normal-s-upgrade";
        must_acquire_shared_pessimistic_lock(&mut engine, key, key, 10, 20, 3000);
        // Represents the lock-only commit of a compatible shared member.
        put_raw_write(&mut engine, key, 12, 30, WriteType::Lock);
        request_exclusive_lock(&mut engine, key, key, 10, 40, true, false).unwrap();
        must_pessimistic_locked(&mut engine, key, 10, 40);
        // The first successful response was lost: retry the exact same request.
        request_exclusive_lock(&mut engine, key, key, 10, 40, true, false).unwrap();
        must_pessimistic_locked(&mut engine, key, 10, 40);
        // Any mismatched for_update_ts or primary fails with SharedLockLost.
        for (pk, ts) in [
            (key.as_slice(), 41),
            (key.as_slice(), 39),
            (b"other-primary".as_slice(), 40),
        ] {
            assert!(matches!(
                request_exclusive_lock(&mut engine, key, pk, 10, ts, true, false),
                Err(MvccError(box ErrorInner::SharedLockLost { .. }))
            ));
        }
        must_pessimistic_locked(&mut engine, key, 10, 40);
    }

    #[test]
    fn test_sfs_cf_lock_format_frozen() {
        use tikv_util::codec::{bytes, number};

        fn check_lock_tlvs(raw: &[u8], expected_type: u8) {
            assert_eq!(raw[0], expected_type);
            let mut b = &raw[1..];
            let _ = bytes::decode_compact_bytes(&mut b).unwrap();
            let _ = number::decode_var_u64(&mut b).unwrap();
            let _ = number::decode_var_u64(&mut b).unwrap();
            while let Some((&tag, rest)) = b.split_first() {
                b = rest;
                match tag {
                    b'v' => b = &b[1 + b[0] as usize..],
                    b'f' | b't' | b'c' | b'g' => _ = number::decode_u64(&mut b).unwrap(),
                    b'a' => (0..number::decode_var_u64(&mut b).unwrap())
                        .for_each(|_| _ = bytes::decode_compact_bytes(&mut b).unwrap()),
                    b'r' => (0..number::decode_var_u64(&mut b).unwrap())
                        .for_each(|_| _ = number::decode_u64(&mut b).unwrap()),
                    b'l' => {
                        let _ = number::decode_u64(&mut b).unwrap();
                        let _ = number::decode_var_u64(&mut b).unwrap();
                    }
                    b's' => _ = number::decode_var_u64(&mut b).unwrap(),
                    b'F' => {}
                    other => panic!("unexpected CF_LOCK TLV flag: {:?} ({other})", other as char),
                }
            }
        }

        let check_key =
            |engine: &mut tikv_kv::RocksEngine, key: &[u8], ty: u8, member: Option<u8>| {
                let raw = engine
                    .snapshot(Default::default())
                    .unwrap()
                    .get_cf(engine_traits::CF_LOCK, &Key::from_raw(key))
                    .unwrap()
                    .unwrap();
                assert_eq!(raw[0], ty);
                if ty == b'H' {
                    let mut b = &raw[1..];
                    while let Some((&tag, rest)) = b.split_first() {
                        b = rest;
                        match tag {
                            b'i' => b = &b[1..],
                            b'h' => {
                                let n = number::decode_var_u64(&mut b).unwrap();
                                assert!(n > 0);
                                for _ in 0..n {
                                    check_lock_tlvs(
                                        &bytes::decode_compact_bytes(&mut b).unwrap(),
                                        member.unwrap(),
                                    );
                                }
                            }
                            other => {
                                panic!("unexpected SharedLocks tag: {:?} ({other})", other as char)
                            }
                        }
                    }
                } else {
                    check_lock_tlvs(&raw, ty);
                }
            };

        let mut engine = TestEngineBuilder::new().build().unwrap();
        let (shared, upgraded) = (b"sfs-freeze-shared", b"sfs-freeze-upgrade");
        must_acquire_shared_pessimistic_lock(&mut engine, shared, shared, 10, 20, 3000);
        check_key(&mut engine, shared, b'H', Some(b'S'));
        must_shared_prewrite_lock(&mut engine, shared, shared, 10, 20);
        check_key(&mut engine, shared, b'H', Some(b'L'));

        must_acquire_shared_pessimistic_lock(&mut engine, upgraded, upgraded, 10, 20, 3000);
        request_exclusive_lock(&mut engine, upgraded, upgraded, 10, 30, true, false).unwrap();
        check_key(&mut engine, upgraded, b'S', None);
        must_pessimistic_prewrite_put(
            &mut engine,
            upgraded,
            b"val",
            upgraded,
            10,
            30,
            DoPessimisticCheck,
        );
        check_key(&mut engine, upgraded, b'P', None);
    }

    #[test]
    fn test_upgrade_requires_own_shared_holder_regardless_of_history() {
        for has_history in [false, true] {
            let mut engine = TestEngineBuilder::new().build().unwrap();
            let key = b"lost-s-upgrade";
            if has_history {
                put_raw_write(&mut engine, key, 12, 30, WriteType::Lock);
            }
            let assert_lost = |engine: &mut _| {
                let err =
                    request_exclusive_lock(engine, key, key, 10, 40, true, false).unwrap_err();
                assert!(
                    matches!(err, MvccError(box ErrorInner::SharedLockLost { .. })),
                    "{err:?}"
                );
            };
            assert_lost(&mut engine);
            must_unlocked(&mut engine, key);

            must_acquire_shared_pessimistic_lock(&mut engine, key, key, 15, 40, 3000);
            assert_lost(&mut engine);
            let holders = load_shared_locks(&mut engine, key);
            assert!(!holders.is_shrink_only());
            assert_eq!(holders.len(), 1);
            assert!(holders.contains_start_ts(15.into()));

            request_exclusive_lock(&mut engine, key, key, 15, 40, true, false).unwrap();
            assert_lost(&mut engine);
            must_pessimistic_locked(&mut engine, key, 15, 40);
        }
    }

    #[test]
    fn test_upgrade_rejects_force_rebuilt_x_and_terminal_result() {
        let mut engine = TestEngineBuilder::new().build().unwrap();
        let key = b"force-rebuilt-x";
        put_raw_write(&mut engine, key, 12, 30, WriteType::Lock);
        request_exclusive_lock(&mut engine, key, key, 10, 20, false, true).unwrap();
        assert!(matches!(
            request_exclusive_lock(&mut engine, key, key, 10, 30, true, false),
            Err(MvccError(box ErrorInner::SharedLockLost { .. }))
        ));

        let rolled_back = b"rolled-back-s";
        put_raw_write(&mut engine, rolled_back, 10, 10, WriteType::Rollback);
        assert!(matches!(
            request_exclusive_lock(&mut engine, rolled_back, rolled_back, 10, 40, true, false),
            Err(MvccError(box ErrorInner::SharedLockLost { .. }))
        ));
        must_unlocked(&mut engine, rolled_back);

        let committed = b"already-committed-s";
        put_raw_write(&mut engine, committed, 10, 30, WriteType::Lock);
        assert!(
            matches!(request_exclusive_lock(&mut engine, committed, committed, 10, 40, true, false),
            Err(MvccError(box ErrorInner::Committed { commit_ts, .. })) if commit_ts == 30.into())
        );
        must_unlocked(&mut engine, committed);

        let prepared = b"already-prepared-s";
        must_acquire_shared_pessimistic_lock(&mut engine, prepared, prepared, 10, 20, 3000);
        must_shared_prewrite_lock(&mut engine, prepared, prepared, 10, 20);
        assert!(matches!(
            request_exclusive_lock(&mut engine, prepared, prepared, 10, 40, true, false),
            Err(MvccError(box ErrorInner::SharedLockLost { .. }))
        ));
        let mut holders = load_shared_locks(&mut engine, prepared);
        assert_eq!(
            holders.get_lock(&10.into()).unwrap().unwrap().lock_type,
            txn_types::LockType::Lock
        );

        // Post-prewrite upgrade retry fails with SharedLockLost without mutating Put
        // lock.
        let prewritten = b"prepared-upgrade";
        must_acquire_shared_pessimistic_lock(&mut engine, prewritten, prewritten, 10, 20, 3000);
        request_exclusive_lock(&mut engine, prewritten, prewritten, 10, 30, true, false).unwrap();
        must_pessimistic_prewrite_put(
            &mut engine,
            prewritten,
            b"value",
            prewritten,
            10,
            40,
            DoPessimisticCheck,
        );
        for ts in [40, 30] {
            assert!(matches!(
                request_exclusive_lock(&mut engine, prewritten, prewritten, 10, ts, true, false),
                Err(MvccError(box ErrorInner::SharedLockLost { .. }))
            ));
        }
        let lock = must_locked(&mut engine, prewritten, 10);
        assert_eq!(lock.lock_type, txn_types::LockType::Put);
        assert_eq!(lock.for_update_ts, 40.into());
        must_commit(&mut engine, prewritten, 10, 50);
    }

    #[test]
    fn test_shared_lock_only_if_exists_returns_value_on_retry() {
        let mut engine = TestEngineBuilder::new().build().unwrap();
        let key = b"shared-rc";
        let pk = b"primary";
        let ctx = Context::default();
        let read = |engine: &mut tikv_kv::RocksEngine, start_ts, return_value| {
            let snapshot = engine.snapshot(Default::default()).unwrap();
            let mut reader = SnapshotReader::new(start_ts, snapshot, true);
            let cm = ConcurrencyManager::new_for_test(start_ts);
            let mut txn = MvccTxn::new(start_ts, cm);
            let (result, ..) = acquire_pessimistic_lock(
                &mut txn,
                &mut reader,
                Key::from_raw(key),
                pk,
                false,
                1000,
                start_ts,
                return_value,
                !return_value,
                TimeStamp::zero(),
                false,
                return_value,
                false,
                true,
                false,
                |_| false,
                None,
            )
            .unwrap();
            let modifies = txn.into_modifies();
            if !modifies.is_empty() {
                engine
                    .write(&ctx, WriteData::from_modifies(modifies))
                    .unwrap();
            }
            result
        };

        assert_eq!(read(&mut engine, 5.into(), true).unwrap_value(), None);
        must_unlocked(&mut engine, key);

        must_prewrite_put(&mut engine, key, b"value", key, 6);
        must_commit(&mut engine, key, 6, 7);
        for _ in 0..2 {
            assert_eq!(
                read(&mut engine, 10.into(), true).unwrap_value(),
                Some((b"value".to_vec(), 7.into()))
            );
        }
        assert!(read(&mut engine, 10.into(), false).unwrap_existence());
        assert_eq!(load_shared_locks(&mut engine, key).len(), 1);
    }

    #[test]
    fn test_acquire_shared_lock_creates_shared_entry() {
        let mut engine = TestEngineBuilder::new().build().unwrap();
        let key = b"shared-create";
        let pk = b"shared-create-pk";
        let start_ts = TimeStamp::from(5);
        let for_update_ts = TimeStamp::from(15);

        let result = must_acquire_shared_pessimistic_lock(
            &mut engine,
            key,
            pk,
            start_ts,
            for_update_ts,
            2000,
        );
        assert!(matches!(result, PessimisticLockKeyResult::Empty));

        let mut shared_locks = load_shared_locks(&mut engine, key);
        assert_eq!(shared_locks.len(), 1);

        let sub_lock = shared_locks
            .get_lock(&start_ts)
            .unwrap()
            .expect("sub lock should exist");
        assert_eq!(sub_lock.lock_type, txn_types::LockType::Pessimistic);
        assert_eq!(sub_lock.primary, pk);
        assert_eq!(sub_lock.for_update_ts, for_update_ts);
    }

    #[test]
    fn test_acquire_shared_lock_merges_existing_entries() {
        let mut engine = TestEngineBuilder::new().build().unwrap();
        let key = b"shared-merge";
        let pk_one = b"shared-merge-pk1";
        let pk_two = b"shared-merge-pk2";
        let start_one = TimeStamp::from(10);
        let start_two = TimeStamp::from(12);
        let for_update_one = TimeStamp::from(20);
        let for_update_two = TimeStamp::from(18);

        must_acquire_shared_pessimistic_lock(
            &mut engine,
            key,
            pk_one,
            start_one,
            for_update_one,
            1500,
        );
        must_acquire_shared_pessimistic_lock(
            &mut engine,
            key,
            pk_two,
            start_two,
            for_update_two,
            2500,
        );

        let mut shared_locks = load_shared_locks(&mut engine, key);
        assert_eq!(shared_locks.len(), 2);

        let first = shared_locks
            .get_lock(&start_one)
            .unwrap()
            .expect("first sub lock missing");
        assert_eq!(first.lock_type, txn_types::LockType::Pessimistic);
        assert_eq!(first.for_update_ts, for_update_one);
        assert_eq!(first.primary, pk_one);

        let second = shared_locks
            .get_lock(&start_two)
            .unwrap()
            .expect("second sub lock missing");
        assert_eq!(second.lock_type, txn_types::LockType::Pessimistic);
        assert_eq!(second.for_update_ts, for_update_two);
        assert_eq!(second.primary, pk_two);
    }

    #[test]
    fn test_shared_lock_refresh_can_move_primary() {
        let mut engine = TestEngineBuilder::new().build().unwrap();
        let key = b"q";
        let ts = TimeStamp::from(10);
        must_acquire_shared_pessimistic_lock(&mut engine, key, b"p", ts, 20, 100);
        for delayed_ts in [19, 20] {
            let err = must_err_shared_lock(&mut engine, key, key, ts, delayed_ts);
            assert!(matches!(err, MvccError(box ErrorInner::PrimaryMismatch(_))));
        }
        must_acquire_shared_pessimistic_lock(&mut engine, key, key, ts, 21, 100);
        pessimistic_rollback::tests::must_success(&mut engine, key, ts, 20);
        let mut holders = load_shared_locks(&mut engine, key);
        let lock = holders.get_lock(&ts).unwrap().unwrap();
        assert_eq!(lock.primary, key);
        assert_eq!(lock.for_update_ts, 21.into());
    }

    #[test]
    fn test_shared_lock_refresh_preserves_ttl_and_min_commit_ts() {
        let mut engine = TestEngineBuilder::new().build().unwrap();
        let ts = TimeStamp::from(10);
        let key = b"q";
        let mut txn = MvccTxn::new(ts, ConcurrencyManager::new_for_test(ts));
        let snapshot = engine.snapshot(Default::default()).unwrap();
        let mut reader = SnapshotReader::new(ts, snapshot, true);
        acquire_pessimistic_lock(
            &mut txn,
            &mut reader,
            Key::from_raw(key),
            key,
            false,
            200,
            20.into(),
            false,
            false,
            50.into(),
            false,
            false,
            false,
            true,
            false,
            |_| false,
            None,
        )
        .unwrap();
        write(&engine, &Context::default(), txn.into_modifies());

        must_acquire_shared_pessimistic_lock(&mut engine, key, key, ts, 21, 50);
        let mut holders = load_shared_locks(&mut engine, key);
        let lock = holders.get_lock(&ts).unwrap().unwrap();
        assert_eq!(lock.for_update_ts, 21.into());
        assert_eq!(lock.ttl, 200);
        assert_eq!(lock.min_commit_ts, 50.into());
    }

    #[test]
    fn test_acquire_shared_lock_idempotent_for_same_txn() {
        let mut engine = TestEngineBuilder::new().build().unwrap();
        let key = b"shared-idempotent";
        let pk = b"shared-idempotent-pk";
        let start_ts = TimeStamp::from(25);
        let for_update_ts = TimeStamp::from(35);
        let new_for_update_ts = TimeStamp::from(45);

        must_acquire_shared_pessimistic_lock(&mut engine, key, pk, start_ts, for_update_ts, 3000);
        must_acquire_shared_pessimistic_lock(
            &mut engine,
            key,
            pk,
            start_ts,
            new_for_update_ts,
            3000,
        );

        let mut shared_locks = load_shared_locks(&mut engine, key);
        assert_eq!(shared_locks.len(), 1);

        let sub_lock = shared_locks
            .get_lock(&start_ts)
            .unwrap()
            .expect("sub lock should exist");
        assert_eq!(sub_lock.lock_type, txn_types::LockType::Pessimistic);
        assert_eq!(sub_lock.primary, pk);
        // the for_update_ts should be updated to the new one.
        assert_eq!(sub_lock.for_update_ts, new_for_update_ts);
    }

    #[test]
    fn test_conditional_upgrade_miss_preserves_shared_lock() {
        let mut engine = TestEngineBuilder::new().build().unwrap();
        let key = b"absent";
        must_acquire_shared_pessimistic_lock(&mut engine, key, key, 10, 20, 3000);
        let before = load_shared_locks(&mut engine, key).to_bytes();
        let mut txn = MvccTxn::new(10.into(), ConcurrencyManager::new_for_test(10.into()));
        let mut reader = SnapshotReader::new(
            10.into(),
            engine.snapshot(Default::default()).unwrap(),
            true,
        );
        let (result, ..) = acquire_pessimistic_lock(
            &mut txn,
            &mut reader,
            Key::from_raw(key),
            key,
            false,
            3000,
            30.into(),
            true,
            false,
            0.into(),
            false,
            true,
            false,
            false,
            true,
            |_| false,
            None,
        )
        .unwrap();
        result.assert_value(None);
        assert!(txn.into_modifies().is_empty());
        assert_eq!(load_shared_locks(&mut engine, key).to_bytes(), before);
        must_shared_prewrite_lock(&mut engine, key, key, 10, 30);
    }

    #[test]
    fn test_shared_read_on_force_locked_exclusive_rechecks_conflict() {
        let mut engine = TestEngineBuilder::new().build().unwrap();
        let key = b"force-locked";
        for (ts, commit, value) in [(5, 10, b"v1"), (15, 30, b"v2")] {
            must_prewrite_put(&mut engine, key, value, key, ts);
            must_commit(&mut engine, key, ts, commit);
        }
        must_succeed_allow_lock_with_conflict(&mut engine, key, key, 19, 20, true, false, 3000)
            .assert_locked_with_conflict(Some(b"v2"), 30);
        // A later rollback is not the committed version that caused the conflict.
        put_raw_write(&mut engine, key, 35, 35, WriteType::Rollback);
        let snapshot = engine.snapshot(Default::default()).unwrap();
        let mut reader = SnapshotReader::new(19.into(), snapshot, true);
        let mut txn = MvccTxn::new(19.into(), ConcurrencyManager::new_for_test(0.into()));
        let mut read = |ts: u64| {
            acquire_pessimistic_lock(
                &mut txn,
                &mut reader,
                Key::from_raw(key),
                key,
                false,
                3000,
                ts.into(),
                true,
                false,
                0.into(),
                false,
                false,
                false,
                true,
                false,
                |_| false,
                None,
            )
        };
        assert!(
            matches!(read(25), Err(MvccError(box ErrorInner::WriteConflict {
            conflict_start_ts, conflict_commit_ts, ..
        })) if conflict_start_ts == 15.into() && conflict_commit_ts == 30.into())
        );
        read(30).unwrap().0.assert_value(Some(b"v2"));
    }

    #[test]
    fn test_plain_x_cannot_upgrade_and_shared_read_retains_own_x() {
        let mut engine = TestEngineBuilder::new().build().unwrap();
        let shared_key = b"shared-lock";
        let exclusive_key = b"exclusive-lock";
        let pk = b"shared-lock-pk";
        let start_ts = TimeStamp::from(25);
        let for_update_ts = TimeStamp::from(35);
        let new_for_update_ts = TimeStamp::from(45);

        // A plain X may not implicitly upgrade an existing S.
        must_acquire_shared_pessimistic_lock(
            &mut engine,
            shared_key,
            pk,
            start_ts,
            for_update_ts,
            3000,
        );
        assert!(matches!(
            must_err(&mut engine, shared_key, pk, start_ts, new_for_update_ts),
            MvccError(box ErrorInner::Other(_))
        ));
        assert!(load_shared_locks(&mut engine, shared_key).contains_start_ts(start_ts));

        // SharedRead on own X checks PrimaryMismatch and retains/advances X.
        must_acquire_pessimistic_lock(&mut engine, exclusive_key, pk, start_ts, for_update_ts);
        for stale_ts in [34, 35] {
            assert!(matches!(
                must_err_shared_lock(&mut engine, exclusive_key, b"other", start_ts, stale_ts),
                MvccError(box ErrorInner::PrimaryMismatch(_))
            ));
        }
        must_acquire_shared_pessimistic_lock(
            &mut engine,
            exclusive_key,
            pk,
            start_ts,
            new_for_update_ts,
            3000,
        );
        must_pessimistic_locked(&mut engine, exclusive_key, start_ts, new_for_update_ts);
    }

    #[test]
    fn test_xlock_meet_slock_without_shrink_only() {
        let mut engine = TestEngineBuilder::new().build().unwrap();
        let key = b"shared-no-shrink";
        let pk = b"shared-no-shrink-pk";
        let existing_start_ts = TimeStamp::from(10);
        let existing_for_update_ts = TimeStamp::from(20);

        must_acquire_shared_pessimistic_lock(
            &mut engine,
            key,
            pk,
            existing_start_ts,
            existing_for_update_ts,
            3000,
        );

        let err = must_err(&mut engine, key, pk, 30, 30);
        match err {
            MvccError(box ErrorInner::KeyIsLocked(info)) => {
                assert_eq!(info.get_shared_lock_infos().len(), 1);
                assert_eq!(info.get_shared_lock_infos()[0].get_lock_version(), 10);
            }
            other => panic!("expected KeyIsLocked, got {:?}", other),
        }
    }

    #[test]
    fn test_slock_meet_slock_with_shrink_only() {
        let mut engine = TestEngineBuilder::new().build().unwrap();
        let key = b"shared-shrink-only";
        let pk = b"shared-shrink-only-pk";
        let existing_start_ts = TimeStamp::from(5);
        let existing_for_update_ts = TimeStamp::from(15);

        must_acquire_shared_pessimistic_lock(
            &mut engine,
            key,
            pk,
            existing_start_ts,
            existing_for_update_ts,
            3000,
        );

        // Set the slock to shrink-only.
        let mut shared_locks = load_shared_locks(&mut engine, key);
        shared_locks.set_shrink_only();
        let cm = ConcurrencyManager::new_for_test(TimeStamp::zero());
        let mut txn = MvccTxn::new(1.into(), cm);
        txn.put_shared_locks(Key::from_raw(key), &shared_locks, false);
        engine
            .write(
                &Context::default(),
                WriteData::from_modifies(txn.into_modifies()),
            )
            .unwrap();

        let err = must_err_shared_lock(&mut engine, key, pk, 20, 20);
        match err {
            MvccError(box ErrorInner::KeyIsLocked(lock_info)) => {
                assert_eq!(lock_info.get_lock_type(), kvproto::kvrpcpb::Op::SharedLock);
            }
            other => panic!("expected KeyIsLocked, got {:?}", other),
        }

        pessimistic_rollback::tests::must_success(&mut engine, key, 5, 15);
        must_acquire_shared_pessimistic_lock(&mut engine, key, pk, 20, 20, 3000);
        assert!(!load_shared_locks(&mut engine, key).is_shrink_only());
    }

    #[test]
    fn test_shared_lock_capacity_bytes_exclude_requester() {
        use crate::storage::mvcc::txn::MAX_SHARED_LOCK_BYTES;

        let mut engine = TestEngineBuilder::new().build().unwrap();
        let key = b"full";
        let now = TimeStamp::compose(111, 0);
        let large = vec![b'b'; MAX_SHARED_LOCK_BYTES - 400];
        let original = [b'a'; 200];
        must_acquire_shared_pessimistic_lock(&mut engine, key, &original, 10, 15, 100);
        must_acquire_shared_pessimistic_lock(&mut engine, key, &large, 20, 25, 200);
        must_acquire_shared_pessimistic_lock(&mut engine, key, b"d", 40, 45, 200);
        let primary = [b'c'; 256];
        // Both a new member and an existing member growing its primary need space.
        for ts in [30, 40] {
            let err = must_err_shared_lock(&mut engine, key, &primary, ts, now);
            let MvccError(box ErrorInner::SharedLockCapacityExceeded(info)) = err else {
                panic!("expected expired peer")
            };
            assert_eq!(info.get_shared_lock_infos().len(), 1);
            assert_eq!(info.get_shared_lock_infos()[0].lock_version, 10);
        }

        // Growing the only expired member cannot resolve itself.
        let err = must_err_shared_lock(&mut engine, key, &[b'a'; 512], 10, now);
        assert!(err.to_string().contains("encoded shared lock exceeds"));
        let mut holders = load_shared_locks(&mut engine, key);
        assert_eq!(holders.len(), 3);
        assert_eq!(
            holders.get_lock(&10.into()).unwrap().unwrap().primary,
            original
        );
        pessimistic_rollback::tests::must_success(&mut engine, key, 10, 15);
        must_acquire_shared_pessimistic_lock(&mut engine, key, &primary, 30, now, 200);
    }

    #[test]
    fn test_shared_lock_renewal_primary_growth_respects_size_limit() {
        use crate::storage::mvcc::txn::MAX_SHARED_LOCK_BYTES;

        let mut engine = TestEngineBuilder::new().build().unwrap();
        let key = b"shared";
        let large = vec![b'b'; MAX_SHARED_LOCK_BYTES - 200];
        must_acquire_shared_pessimistic_lock(&mut engine, key, b"a", 10, 15, 3000);
        must_acquire_shared_pessimistic_lock(&mut engine, key, &large, 20, 25, 3000);

        let err = must_err_shared_lock(&mut engine, key, &[b'c'; 256], 10, 30);
        assert!(err.to_string().contains("encoded shared lock exceeds"));
        must_acquire_shared_pessimistic_lock(&mut engine, key, b"a", 10, 35, 3000);
        let mut holders = load_shared_locks(&mut engine, key);
        assert_eq!(
            holders.get_lock(&10.into()).unwrap().unwrap().for_update_ts,
            35.into()
        );
        pessimistic_rollback::tests::must_success(&mut engine, key, 10, 35);
        assert_eq!(load_shared_locks(&mut engine, key).len(), 1);
    }
}
