// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.

use engine_traits::CF_LOCK;
use tikv_util::Either;
use txn_types::{Key, Lock, LockType, SharedLocks, TimeStamp, Write, WriteType};

use crate::storage::{
    Snapshot,
    mvcc::{self, MAX_TXN_WRITE_SIZE, MvccReader, MvccTxn, SnapshotReader},
    txn::{
        self, Result as TxnResult,
        actions::check_txn_status::{rollback_lock, rollback_shared_member_record},
    },
};

pub const FLASHBACK_BATCH_SIZE: usize = 256 + 1 /* To store the next key for multiple batches */;

// Conservative protobuf framing overhead per `CF_WRITE` modify in
// `RaftCmdRequest`.
const SHARED_ROLLBACK_PER_MODIFY_OVERHEAD: usize = 32;

pub fn flashback_to_version_read_lock(
    reader: &mut MvccReader<impl Snapshot>,
    next_lock_key: Key,
    end_key: Option<&Key>,
    flashback_start_ts: TimeStamp,
) -> TxnResult<Vec<(Key, Either<Lock, SharedLocks>)>> {
    let result = reader.scan_locks_from_storage(
        Some(&next_lock_key),
        end_key,
        // Skip the `prewrite_lock`. This lock will appear when retrying prepare
        |_, lock| lock.ts != flashback_start_ts,
        FLASHBACK_BATCH_SIZE,
    );
    let (key_locks, _) = result?;
    Ok(key_locks)
}

pub fn flashback_to_version_read_write(
    reader: &mut MvccReader<impl Snapshot>,
    next_write_key: Key,
    start_key: &Key,
    end_key: Option<&Key>,
    flashback_version: TimeStamp,
    flashback_commit_ts: TimeStamp,
) -> TxnResult<Vec<Key>> {
    // To flashback the data, we need to get all the latest visible keys first by
    // scanning every unique key in `CF_WRITE`.
    let keys_result = reader.scan_latest_user_keys(
        Some(&next_write_key),
        end_key,
        |key, latest_commit_ts| {
            // There is no any other write could happen after the flashback begins.
            assert!(latest_commit_ts <= flashback_commit_ts);
            // - Skip the `start_key` which as prewrite key.
            // - No need to find an old version for the key if its latest `commit_ts` is
            // smaller than or equal to the flashback version.
            // - No need to flashback a key twice if its latest `commit_ts` is equal to the
            //   flashback `commit_ts`.
            key != start_key
                && latest_commit_ts > flashback_version
                && latest_commit_ts < flashback_commit_ts
        },
        FLASHBACK_BATCH_SIZE,
    );
    let (keys, _) = keys_result?;
    Ok(keys)
}

// At the very first beginning of flashback, we need to rollback all locks in
// `CF_LOCK`.
pub fn rollback_locks(
    txn: &mut MvccTxn,
    reader: &mut SnapshotReader<impl Snapshot>,
    key_locks: Vec<(Key, Either<Lock, SharedLocks>)>,
) -> TxnResult<Option<Key>> {
    for (key, lock_or_shared) in key_locks {
        if txn.write_size() >= MAX_TXN_WRITE_SIZE {
            return Ok(Some(key));
        }
        match lock_or_shared {
            Either::Left(lock) => {
                // To guarantee rollback with start ts of the locks
                reader.start_ts = lock.ts;
                rollback_lock(
                    txn,
                    reader,
                    key.clone(),
                    &lock,
                    lock.is_pessimistic_txn(),
                    true,
                )?;
            }
            Either::Right(batch) => {
                // ScanLock paginates by member count. A batch can contain only
                // a prefix of the holders on this key. Read the full wrapper
                // under the write latch and keep members not in this batch.
                let Some(Either::Right(mut holders)) = reader.load_lock(&key)? else {
                    continue;
                };
                // Upper-bound slack per removed member in `estimated_encoded_size`
                // (`MAX_VAR_I64_LEN - 1`).
                const SEGMENT_BOUND_SLACK: usize = 9;

                let initial_wrapper_size = holders.estimated_encoded_size();
                let mut wrapper_size = initial_wrapper_size;
                let key_size = CF_LOCK.len() + key.as_encoded().len();
                let key_start_modifies = txn.modifies.len();
                let mut removed_count = 0usize;
                let mut write_only = false;

                // Sort member timestamps so two-phase passes revisit the exact
                // same prefix whose rollback records were persisted earlier.
                let mut batch_ts: Vec<TimeStamp> = batch.iter_ts().copied().collect();
                batch_ts.sort_unstable();

                for ts in batch_ts {
                    let Some((lock, member_size)) = holders
                        .get_lock_with_size_bound(&ts)
                        .map_err(mvcc::Error::from)?
                    else {
                        continue;
                    };
                    reader.start_ts = ts;
                    // This helper only appends write CF modifications. Keep the previous
                    // boundary so we can retry this member in the next Raft command.
                    let previous_size = txn.write_size();
                    let previous_modifies = txn.modifies.len();
                    rollback_shared_member_record(txn, reader, &key, &lock, true, true)?;
                    let write_wire_size =
                        txn.write_size() + txn.modifies.len() * SHARED_ROLLBACK_PER_MODIFY_OVERHEAD;
                    if write_only {
                        if write_wire_size > MAX_TXN_WRITE_SIZE {
                            txn.modifies.truncate(previous_modifies);
                            txn.write_size = previous_size;
                            return Ok(Some(key));
                        }
                        continue;
                    }

                    let next_wrapper_size = wrapper_size - member_size;
                    let remaining_size = if holders.len() == 1 {
                        0
                    } else {
                        next_wrapper_size
                    };
                    let size = txn.write_size() + key_size + remaining_size;
                    let fits_in_write_budget = size <= MAX_TXN_WRITE_SIZE;
                    let slack_count = removed_count + 1 + usize::from(remaining_size == 0);
                    let shrinks_oversized_wrapper = key_start_modifies == 0
                        && txn.write_size() <= MAX_TXN_WRITE_SIZE
                        && write_wire_size
                            <= (initial_wrapper_size - remaining_size)
                                .saturating_sub(slack_count * SEGMENT_BOUND_SLACK);

                    if !fits_in_write_budget && !shrinks_oversized_wrapper {
                        if previous_modifies != 0 || removed_count > 0 {
                            txn.modifies.truncate(previous_modifies);
                            txn.write_size = previous_size;
                            if removed_count > 0 {
                                txn.put_remaining_shared_locks(key.clone(), &holders);
                            }
                            return Ok(Some(key));
                        }
                        // Even the first member in an empty batch would exceed
                        // MAX_TXN_WRITE_SIZE and grow past the original lock size.
                        // Persist only CF_WRITE rollback records in this pass so the
                        // next pass sees them (0 write bytes) and purely shrinks CF_LOCK.
                        write_only = true;
                        if write_wire_size >= MAX_TXN_WRITE_SIZE {
                            return Ok(Some(key));
                        }
                        continue;
                    }

                    wrapper_size = next_wrapper_size;
                    holders.discard_lock(&ts);
                    removed_count += 1;
                }
                if write_only {
                    return Ok(Some(key));
                }
                if removed_count == 0 {
                    continue;
                }
                // Only the final wrapper belongs in the Raft command; encoding
                // every intermediate state would make the batch quadratic.
                if holders.is_empty() {
                    txn.unlock_key(key, true, TimeStamp::zero());
                } else {
                    txn.put_remaining_shared_locks(key.clone(), &holders);
                    return Ok(Some(key));
                }
            }
        }
    }
    Ok(None)
}

// To flashback the `CF_WRITE` and `CF_DEFAULT`, we need to write a new MVCC
// record for each key in keys with its old value at `flashback_version`,
// specifically, the flashback will have the following behavior:
//   - If a key doesn't exist or isn't invisible at `flashback_version`, it will
//     be put a `WriteType::Delete`.
//   - If a key exists and is visible at `flashback_version`, it will be put the
//     exact same record in `CF_WRITE` and `CF_DEFAULT` with `self.commit_ts`
//     and `self.start_ts`.
pub fn flashback_to_version_write(
    txn: &mut MvccTxn,
    reader: &mut MvccReader<impl Snapshot>,
    keys: Vec<Key>,
    flashback_version: TimeStamp,
    flashback_start_ts: TimeStamp,
    flashback_commit_ts: TimeStamp,
) -> TxnResult<Option<Key>> {
    for key in keys {
        #[cfg(feature = "failpoints")]
        {
            let should_skip = || {
                fail::fail_point!("flashback_skip_1_key_in_write", |_| true);
                false
            };
            if should_skip() {
                continue;
            }
        }
        if txn.write_size() >= MAX_TXN_WRITE_SIZE {
            return Ok(Some(key.clone()));
        }
        let old_write = reader.get_write(&key, flashback_version, None)?;
        let new_write = if let Some(old_write) = old_write {
            // If it's a `WriteType::Put` without the short value, we should put the old
            // value in `CF_DEFAULT` with `self.start_ts` as well.
            if old_write.write_type == WriteType::Put && old_write.short_value.is_none() {
                txn.put_value(
                    key.clone(),
                    flashback_start_ts,
                    reader.load_data(&key, old_write.clone())?,
                );
            }
            Write::new(
                old_write.write_type,
                flashback_start_ts,
                old_write.short_value.clone(),
            )
        } else {
            // If the old write doesn't exist, we should put a `WriteType::Delete` record to
            // delete the current key when needed.
            Write::new(WriteType::Delete, flashback_start_ts, None)
        };
        txn.put_write(key, flashback_commit_ts, new_write.as_ref().to_bytes());
    }
    Ok(None)
}

// Prewrite the `key_to_lock`, namely the `self.start_key`, to do a special 2PC
// transaction.
pub fn prewrite_flashback_key(
    txn: &mut MvccTxn,
    reader: &mut MvccReader<impl Snapshot>,
    key_to_lock: &Key,
    flashback_version: TimeStamp,
    flashback_start_ts: TimeStamp,
) -> TxnResult<()> {
    if reader.load_lock(key_to_lock)?.is_some() {
        return Ok(());
    }
    let old_write = reader.get_write(key_to_lock, flashback_version, None)?;
    // Flashback the value in `CF_DEFAULT` as well if the old write is a
    // `WriteType::Put` without the short value.
    if let Some(old_write) = old_write.as_ref() {
        if old_write.write_type == WriteType::Put
            && old_write.short_value.is_none()
            // If the value with `flashback_start_ts` already exists, we don't need to write again.
            && reader.get_value(key_to_lock, flashback_start_ts)?.is_none()
        {
            txn.put_value(
                key_to_lock.clone(),
                flashback_start_ts,
                reader.load_data(key_to_lock, old_write.clone())?,
            );
        }
    }
    txn.put_lock(
        key_to_lock.clone(),
        &Lock::new(
            old_write.as_ref().map_or(LockType::Delete, |write| {
                if write.write_type == WriteType::Delete {
                    LockType::Delete
                } else {
                    LockType::Put
                }
            }),
            key_to_lock.as_encoded().to_vec(),
            flashback_start_ts,
            0,
            old_write.and_then(|write| write.short_value),
            TimeStamp::zero(),
            1,
            TimeStamp::zero(),
            false,
        ),
        false, // Assuming flashback transactions won't participate any lock conflicts.
    );
    Ok(())
}

pub fn commit_flashback_key(
    txn: &mut MvccTxn,
    reader: &mut MvccReader<impl Snapshot>,
    key_to_commit: &Key,
    flashback_start_ts: TimeStamp,
    flashback_commit_ts: TimeStamp,
) -> TxnResult<()> {
    if let Some(lock) = reader.load_lock(key_to_commit)? {
        let is_pessimistic_txn = match lock {
            Either::Left(mut lock) => {
                txn.put_write(
                    key_to_commit.clone(),
                    flashback_commit_ts,
                    Write::new(
                        WriteType::from_lock_type(lock.lock_type).unwrap(),
                        flashback_start_ts,
                        lock.short_value.take(),
                    )
                    .set_last_change(lock.last_change.clone())
                    .set_txn_source(lock.txn_source)
                    .as_ref()
                    .to_bytes(),
                );
                lock.is_pessimistic_txn()
            }
            Either::Right(_) => {
                txn.put_write(
                    key_to_commit.clone(),
                    flashback_commit_ts,
                    Write::new(WriteType::Lock, flashback_start_ts, None)
                        .as_ref()
                        .to_bytes(),
                );
                true
            }
        };
        txn.unlock_key(
            key_to_commit.clone(),
            is_pessimistic_txn,
            flashback_commit_ts,
        );
    } else {
        return Err(txn::Error::from_mvcc(mvcc::ErrorInner::TxnLockNotFound {
            start_ts: flashback_start_ts,
            commit_ts: flashback_commit_ts,
            key: key_to_commit.to_raw()?,
            mvcc_info: None,
        }));
    }
    Ok(())
}

// Check if the flashback has been finished before.
pub fn check_flashback_commit(
    reader: &mut MvccReader<impl Snapshot>,
    key_to_commit: &Key,
    flashback_start_ts: TimeStamp,
    flashback_commit_ts: TimeStamp,
    region_id: u64,
) -> TxnResult<bool> {
    match reader.load_lock(key_to_commit)? {
        // If the lock exists, it means the flashback hasn't been finished.
        Some(lock_or_shared_locks) => {
            if let Either::Left(lock) = lock_or_shared_locks.as_ref() {
                if lock.ts == flashback_start_ts {
                    return Ok(false);
                }
            }
            error!(
                "check flashback commit exception: lock record mismatched";
                "key_to_commit" => log_wrappers::Value::key(key_to_commit.as_encoded()),
                "flashback_start_ts" => flashback_start_ts,
                "flashback_commit_ts" => flashback_commit_ts,
                "lock" => ?lock_or_shared_locks,
            );
        }
        // If the lock doesn't exist and the flashback commit record exists, it means the flashback
        // has been finished.
        None => {
            let write_res = reader.seek_write(key_to_commit, flashback_commit_ts)?;
            if let Some((commit_ts, ref write)) = write_res {
                if commit_ts == flashback_commit_ts && write.start_ts == flashback_start_ts {
                    return Ok(true);
                }
            }
            error!(
                "check flashback commit exception: write record mismatched";
                "key_to_commit" => log_wrappers::Value::key(key_to_commit.as_encoded()),
                "flashback_start_ts" => flashback_start_ts,
                "flashback_commit_ts" => flashback_commit_ts,
                "write" => ?write_res,
            );
        }
    }
    // If both the flashback lock and commit records are mismatched, it means
    // the current region is not in the flashback state.
    Err(txn::Error::from(txn::ErrorInner::FlashbackNotPrepared(
        region_id,
    )))
}

pub fn get_first_user_key(
    reader: &mut MvccReader<impl Snapshot>,
    start_key: &Key,
    end_key: Option<&Key>,
    flashback_version: TimeStamp,
) -> TxnResult<Option<Key>> {
    let (mut keys_result, _) = reader.scan_latest_user_keys(
        Some(start_key),
        end_key,
        // Make sure we will get the same first user key each time.
        |_, latest_commit_ts| latest_commit_ts > flashback_version,
        1,
    )?;
    Ok(keys_result.pop())
}

#[cfg(test)]
pub mod tests {
    use concurrency_manager::ConcurrencyManager;
    use kvproto::kvrpcpb::{Context, PrewriteRequestPessimisticAction::DoPessimisticCheck};
    use tikv_kv::ScanMode;
    use txn_types::{SHORT_VALUE_MAX_LEN, TimeStamp};

    use super::*;
    use crate::storage::{
        Engine, TestEngineBuilder,
        mvcc::tests::{
            must_get, must_get_none, must_get_rollback_protected, must_load_shared_lock,
            must_unlocked, write,
        },
        txn::{
            actions::{
                acquire_pessimistic_lock::tests::must_pessimistic_locked,
                commit::tests::must_succeed as must_commit,
                tests::{must_prewrite_delete, must_prewrite_put, must_rollback},
            },
            tests::{
                must_acquire_pessimistic_lock, must_acquire_shared_pessimistic_lock,
                must_pessimistic_prewrite_put_err,
            },
        },
    };

    fn must_rollback_lock<E: Engine>(
        engine: &mut E,
        key: &[u8],
        start_ts: impl Into<TimeStamp>,
    ) -> usize {
        let start_ts = start_ts.into();
        let next_key = Key::from_raw(keys::next_key(key).as_slice());
        let key = Key::from_raw(key);
        let ctx = Context::default();
        let snapshot = engine.snapshot(Default::default()).unwrap();
        let mut reader = MvccReader::new_with_ctx(snapshot.clone(), Some(ScanMode::Forward), &ctx);
        let key_locks =
            flashback_to_version_read_lock(&mut reader, key, Some(next_key).as_ref(), start_ts)
                .unwrap();
        let cm = ConcurrencyManager::new_for_test(TimeStamp::zero());
        let mut txn = MvccTxn::new(start_ts, cm);
        let mut reader = SnapshotReader::new(start_ts, snapshot, false);
        reader.reader.set_allow_in_flashback(true);
        rollback_locks(&mut txn, &mut reader, key_locks).unwrap();
        let rows = txn.modifies.len();
        write(engine, &ctx, txn.into_modifies());
        rows
    }

    fn must_prewrite_flashback_key<E: Engine>(
        engine: &mut E,
        key: &[u8],
        version: impl Into<TimeStamp>,
        start_ts: impl Into<TimeStamp>,
    ) -> usize {
        let (version, start_ts) = (version.into(), start_ts.into());
        let cm = ConcurrencyManager::new_for_test(TimeStamp::zero());
        let mut txn = MvccTxn::new(start_ts, cm);
        let snapshot = engine.snapshot(Default::default()).unwrap();
        let ctx = Context::default();
        let mut reader = MvccReader::new_with_ctx(snapshot, Some(ScanMode::Forward), &ctx);
        let prewrite_key = if let Some(first_key) = get_first_user_key(
            &mut reader,
            &Key::from_raw(key),
            Some(Key::from_raw(b"z")).as_ref(),
            version,
        )
        .unwrap()
        {
            first_key
        } else {
            // If the key is None return directly
            return 0;
        };
        prewrite_flashback_key(&mut txn, &mut reader, &prewrite_key, version, start_ts).unwrap();
        let rows = txn.modifies.len();
        write(engine, &ctx, txn.into_modifies());
        rows
    }

    fn must_flashback_write_to_version<E: Engine>(
        engine: &mut E,
        key: &[u8],
        version: impl Into<TimeStamp>,
        start_ts: impl Into<TimeStamp>,
        commit_ts: impl Into<TimeStamp>,
    ) -> usize {
        let next_key = Key::from_raw_maybe_unbounded(keys::next_key(key).as_slice());
        let key = Key::from_raw(key);
        let (version, start_ts, commit_ts) = (version.into(), start_ts.into(), commit_ts.into());
        let ctx = Context::default();
        let snapshot = engine.snapshot(Default::default()).unwrap();
        let mut reader = MvccReader::new_with_ctx(snapshot, Some(ScanMode::Forward), &ctx);
        // Flashback the writes.
        let keys = flashback_to_version_read_write(
            &mut reader,
            key,
            &Key::from_raw(b""),
            next_key.as_ref(),
            version,
            commit_ts,
        )
        .unwrap();
        let cm = ConcurrencyManager::new_for_test(TimeStamp::zero());
        let mut txn = MvccTxn::new(start_ts, cm);
        flashback_to_version_write(&mut txn, &mut reader, keys, version, start_ts, commit_ts)
            .unwrap();
        let rows = txn.modifies.len();
        write(engine, &ctx, txn.into_modifies());
        rows
    }

    fn must_commit_flashback_key<E: Engine>(
        engine: &mut E,
        key: &[u8],
        version: impl Into<TimeStamp>,
        start_ts: impl Into<TimeStamp>,
        commit_ts: impl Into<TimeStamp>,
    ) -> usize {
        let (version, start_ts, commit_ts) = (version.into(), start_ts.into(), commit_ts.into());
        let cm = ConcurrencyManager::new_for_test(TimeStamp::zero());
        let mut txn = MvccTxn::new(start_ts, cm);
        let snapshot = engine.snapshot(Default::default()).unwrap();
        let ctx = Context::default();
        let mut reader = MvccReader::new_with_ctx(snapshot, Some(ScanMode::Forward), &ctx);
        let key_to_lock = get_first_user_key(
            &mut reader,
            &Key::from_raw(key),
            Some(Key::from_raw(b"z")).as_ref(),
            version,
        )
        .unwrap()
        .unwrap();
        commit_flashback_key(&mut txn, &mut reader, &key_to_lock, start_ts, commit_ts).unwrap();
        let rows = txn.modifies.len();
        write(engine, &ctx, txn.into_modifies());
        rows
    }

    #[test]
    fn test_flashback_write_to_version() {
        let mut engine = TestEngineBuilder::new().build().unwrap();
        let mut ts = TimeStamp::zero();
        let k = b"k";
        // Prewrite and commit Put(k -> v1) with stat_ts = 1, commit_ts = 2.
        let v1 = b"v1";
        must_prewrite_put(&mut engine, k, v1, k, *ts.incr());
        must_commit(&mut engine, k, ts, *ts.incr());
        must_get(&mut engine, k, *ts.incr(), v1);
        // Prewrite and rollback Put(k -> v2) with stat_ts = 4.
        let v2 = b"v2";
        must_prewrite_put(&mut engine, k, v2, k, *ts.incr());
        must_rollback(&mut engine, k, ts, false);
        must_get(&mut engine, k, *ts.incr(), v1);
        // Prewrite and rollback Delete(k) with stat_ts = 6.
        must_prewrite_delete(&mut engine, k, k, *ts.incr());
        must_rollback(&mut engine, k, ts, false);
        must_get(&mut engine, k, *ts.incr(), v1);
        // Prewrite and commit Delete(k) with stat_ts = 8, commit_ts = 9.
        must_prewrite_delete(&mut engine, k, k, *ts.incr());
        must_commit(&mut engine, k, ts, *ts.incr());
        must_get_none(&mut engine, k, *ts.incr());
        // Prewrite and commit Put(k -> v2) with stat_ts = 11, commit_ts = 12.
        must_prewrite_put(&mut engine, k, v2, k, *ts.incr());
        must_commit(&mut engine, k, ts, *ts.incr());
        must_get(&mut engine, k, *ts.incr(), v2);
        // Flashback to version 1 with start_ts = 14, commit_ts = 15.
        assert_eq!(
            must_flashback_write_to_version(&mut engine, k, 1, *ts.incr(), *ts.incr()),
            1
        );
        must_get_none(&mut engine, k, *ts.incr());
        // Flashback to version 2 with start_ts = 17, commit_ts = 18.
        assert_eq!(
            must_flashback_write_to_version(&mut engine, k, 2, *ts.incr(), *ts.incr()),
            1
        );
        must_get(&mut engine, k, *ts.incr(), v1);
        // Flashback to version 5 with start_ts = 20, commit_ts = 21.
        assert_eq!(
            must_flashback_write_to_version(&mut engine, k, 5, *ts.incr(), *ts.incr()),
            1
        );
        must_get(&mut engine, k, *ts.incr(), v1);
        // Flashback to version 7 with start_ts = 23, commit_ts = 24.
        assert_eq!(
            must_flashback_write_to_version(&mut engine, k, 7, *ts.incr(), *ts.incr()),
            1
        );
        must_get(&mut engine, k, *ts.incr(), v1);
        // Flashback to version 10 with start_ts = 26, commit_ts = 27.
        assert_eq!(
            must_flashback_write_to_version(&mut engine, k, 10, *ts.incr(), *ts.incr()),
            1
        );
        must_get_none(&mut engine, k, *ts.incr());
        // Flashback to version 13 with start_ts = 29, commit_ts = 30.
        assert_eq!(
            must_flashback_write_to_version(&mut engine, k, 13, *ts.incr(), *ts.incr()),
            1
        );
        must_get(&mut engine, k, *ts.incr(), v2);
        // Flashback to version 27 with start_ts = 32, commit_ts = 33.
        assert_eq!(
            must_flashback_write_to_version(&mut engine, k, 27, *ts.incr(), *ts.incr()),
            1
        );
        must_get_none(&mut engine, k, *ts.incr());
    }

    #[test]
    fn test_flashback_write_to_version_deleted() {
        let mut engine = TestEngineBuilder::new().build().unwrap();
        let mut ts = TimeStamp::zero();
        let (k, v) = (b"k", b"v");
        must_prewrite_put(&mut engine, k, v, k, *ts.incr());
        must_commit(&mut engine, k, ts, *ts.incr());
        must_get(&mut engine, k, ts, v);
        must_prewrite_delete(&mut engine, k, k, *ts.incr());
        must_commit(&mut engine, k, ts, *ts.incr());
        // Though the key has been deleted, flashback to version 1 still needs to write
        // a new `WriteType::Delete` with the flashback `commit_ts`.
        assert_eq!(
            must_flashback_write_to_version(&mut engine, k, 1, *ts.incr(), *ts.incr()),
            1
        );
        must_get_none(&mut engine, k, ts);
    }

    #[test]
    fn test_flashback_write_to_version_pessimistic() {
        let mut engine = TestEngineBuilder::new().build().unwrap();
        let k = b"k";
        let (v1, v2, v3) = (b"v1", b"v2", b"v3");
        // Prewrite and commit Put(k -> v1) with stat_ts = 10, commit_ts = 15.
        must_prewrite_put(&mut engine, k, v1, k, 10);
        must_commit(&mut engine, k, 10, 15);
        // Prewrite and commit Put(k -> v2) with stat_ts = 20, commit_ts = 25.
        must_prewrite_put(&mut engine, k, v2, k, 20);
        must_commit(&mut engine, k, 20, 25);

        must_acquire_pessimistic_lock(&mut engine, k, k, 30, 30);
        must_pessimistic_locked(&mut engine, k, 30, 30);

        // Flashback to version 17 with start_ts = 35, commit_ts = 40.
        // Distinguish from pessimistic start_ts 30 to make sure rollback ts is by lock
        // ts.
        assert_eq!(must_rollback_lock(&mut engine, k, 35), 2);
        assert_eq!(
            must_flashback_write_to_version(&mut engine, k, 17, 35, 40),
            1
        );

        // Pessimistic Prewrite Put(k -> v3) with stat_ts = 30 will be error with
        // Rollback.
        must_pessimistic_prewrite_put_err(&mut engine, k, v3, k, 30, 30, DoPessimisticCheck);
        must_get(&mut engine, k, 45, v1);
    }

    #[test]
    fn test_duplicated_flashback_write_to_version() {
        let mut engine = TestEngineBuilder::new().build().unwrap();
        let mut ts = TimeStamp::zero();
        let (k, v) = (b"k", b"v");
        must_prewrite_put(&mut engine, k, v, k, *ts.incr());
        must_commit(&mut engine, k, ts, *ts.incr());
        must_get(&mut engine, k, ts, v);
        let start_ts = *ts.incr();
        let commit_ts = *ts.incr();
        assert_eq!(
            must_flashback_write_to_version(&mut engine, k, 1, start_ts, commit_ts),
            1
        );
        must_get_none(&mut engine, k, ts);
        // Flashback again with the same `start_ts` and `commit_ts` should not do
        // anything.
        assert_eq!(
            must_flashback_write_to_version(&mut engine, k, 1, start_ts, commit_ts),
            0
        );
    }

    #[test]
    fn test_duplicated_prewrite_flashback_key() {
        let mut engine = TestEngineBuilder::new().build().unwrap();
        let mut ts = TimeStamp::zero();
        let (k, v) = (b"k", [u8::MAX; SHORT_VALUE_MAX_LEN + 1]);
        for _ in 0..2 {
            must_prewrite_put(&mut engine, k, &v, k, *ts.incr());
            must_commit(&mut engine, k, ts, *ts.incr());
            must_get(&mut engine, k, ts, &v);
        }

        let flashback_start_ts = *ts.incr();
        // Rollback nothing.
        assert_eq!(must_rollback_lock(&mut engine, k, flashback_start_ts), 0);
        // Lock and write the value of `k`.
        assert_eq!(
            must_prewrite_flashback_key(&mut engine, k, 2, flashback_start_ts),
            2
        );
        // Retry Prepare
        // Skip `k` no need to write again.
        assert_eq!(must_rollback_lock(&mut engine, k, flashback_start_ts), 0);
        assert_eq!(
            must_prewrite_flashback_key(&mut engine, k, 2, flashback_start_ts),
            0
        );
    }

    #[test]
    fn test_prewrite_with_special_key() {
        let mut engine = TestEngineBuilder::new().build().unwrap();
        let mut ts = TimeStamp::zero();
        let (prewrite_key, k, v) = (b"b", b"c", b"val");
        for k in [prewrite_key, k] {
            let (start_ts, commit_ts) = (*ts.incr(), *ts.incr());
            must_prewrite_put(&mut engine, k, v, k, start_ts);
            must_commit(&mut engine, k, start_ts, commit_ts);
            must_get(&mut engine, k, commit_ts, v);
        }
        // Check for prewrite key b"b".
        let ctx = Context::default();
        let snapshot = engine.snapshot(Default::default()).unwrap();
        let mut reader = MvccReader::new_with_ctx(snapshot, Some(ScanMode::Forward), &ctx);
        let flashback_version = TimeStamp::zero();
        let first_key = get_first_user_key(
            &mut reader,
            &Key::from_raw(b""),
            Some(Key::from_raw(b"z")).as_ref(),
            flashback_version,
        )
        .unwrap_or_else(|_| Some(Key::from_raw(b"")))
        .unwrap();
        assert_eq!(first_key, Key::from_raw(prewrite_key));

        // case 1: start key is before all keys, flashback b"c".
        let start_key = b"a";
        let (flashback_start_ts, flashback_commit_ts) = (*ts.incr(), *ts.incr());
        // Rollback nothing.
        assert_eq!(must_rollback_lock(&mut engine, k, flashback_start_ts), 0);
        // Prewrite "prewrite_key" not "start_key".
        assert_eq!(
            must_prewrite_flashback_key(
                &mut engine,
                start_key,
                flashback_version,
                flashback_start_ts
            ),
            1
        );
        // Flashback (b"c", v2) to (b"c", v1).
        assert_eq!(
            must_flashback_write_to_version(
                &mut engine,
                k,
                flashback_version,
                flashback_start_ts,
                flashback_commit_ts
            ),
            1
        );
        // Put prewrite record and Unlock, will commit "prewrite_key" not "start_key".
        assert_eq!(
            must_commit_flashback_key(
                &mut engine,
                start_key,
                flashback_version,
                flashback_start_ts,
                flashback_commit_ts
            ),
            2
        );
        must_get_none(&mut engine, prewrite_key, ts);
        must_get_none(&mut engine, k, ts);
        // case 2: start key is after all keys, prewrite will return None.
        let start_key = b"d";
        let flashback_start_ts = *ts.incr();
        // Rollback nothing.
        assert_eq!(must_rollback_lock(&mut engine, k, flashback_start_ts), 0);
        // Prewrite null.
        assert_eq!(
            must_prewrite_flashback_key(
                &mut engine,
                start_key,
                flashback_version,
                flashback_start_ts
            ),
            0
        );
        must_get_none(&mut engine, prewrite_key, ts);
        must_get_none(&mut engine, k, ts);
        // case 3: for last region, end_key will be None, prewrite key will be valid.
        assert_eq!(
            get_first_user_key(&mut reader, &Key::from_raw(b"a"), None, flashback_version)
                .unwrap()
                .unwrap(),
            Key::from_raw(prewrite_key)
        );
    }

    #[test]
    fn test_flashback_preserves_shared_primaries_beyond_scan_limit() {
        let mut engine = TestEngineBuilder::new().build().unwrap();
        let key = b"many-primaries";
        let count = FLASHBACK_BATCH_SIZE as u64 + 1;
        for ts in 1..=count {
            must_acquire_shared_pessimistic_lock(&mut engine, key, key, ts, ts, 1000);
        }
        let flashback_ts = count + 1;
        assert_eq!(
            must_rollback_lock(&mut engine, key, flashback_ts),
            FLASHBACK_BATCH_SIZE + 1
        );
        assert_eq!(must_load_shared_lock(&mut engine, key).len(), 1);
        assert_eq!(must_rollback_lock(&mut engine, key, flashback_ts), 2);
        must_unlocked(&mut engine, key);
        for ts in 1..=count {
            must_get_rollback_protected(&mut engine, key, ts, true);
        }
    }

    #[test]
    fn test_flashback_makes_progress_with_an_oversized_shared_wrapper() {
        let mut engine = TestEngineBuilder::new().build().unwrap();
        let key = vec![b'p'; 1024];
        let count = 40;
        for ts in 1..=count {
            must_acquire_shared_pessimistic_lock(&mut engine, &key, &key, ts, ts, 1000);
        }
        let initial_lock_size = CF_LOCK.len()
            + Key::from_raw(&key).as_encoded().len()
            + must_load_shared_lock(&mut engine, &key).to_bytes().len();
        assert!(initial_lock_size > MAX_TXN_WRITE_SIZE);

        let mut passes = 0;
        loop {
            let next_key = Key::from_raw(keys::next_key(&key).as_slice());
            let k = Key::from_raw(&key);
            let ctx = Context::default();
            let snapshot = engine.snapshot(Default::default()).unwrap();
            let mut scan =
                MvccReader::new_with_ctx(snapshot.clone(), Some(ScanMode::Forward), &ctx);
            let key_locks =
                flashback_to_version_read_lock(&mut scan, k, Some(&next_key), (count + 1).into())
                    .unwrap();
            if key_locks.is_empty() {
                break;
            }
            let cm = ConcurrencyManager::new_for_test(TimeStamp::zero());
            let mut txn = MvccTxn::new((count + 1).into(), cm);
            let mut reader = SnapshotReader::new((count + 1).into(), snapshot, false);
            reader.reader.set_allow_in_flashback(true);
            rollback_locks(&mut txn, &mut reader, key_locks).unwrap();
            let batch_bytes: usize = txn.modifies.iter().map(|m| m.size()).sum();
            assert!(
                batch_bytes <= initial_lock_size,
                "pass {passes} wrote {batch_bytes} bytes > initial lock {initial_lock_size}"
            );
            assert!(!txn.modifies.is_empty());
            write(&engine, &ctx, txn.into_modifies());
            passes += 1;
        }
        // Two-phase batching should complete in a handful of passes instead of
        // degrading to 1-by-1 wrapper rewrites.
        assert!(passes <= 4, "expected few passes, took {passes}");
        must_unlocked(&mut engine, &key);
        for ts in 1..=count {
            must_get_rollback_protected(&mut engine, &key, ts, true);
        }
    }

    #[test]
    fn test_flashback_write_only_pass_accounts_for_per_modify_overhead() {
        let mut engine = TestEngineBuilder::new().build().unwrap();
        let key = vec![b'k'; 144];
        let primary = vec![b'p'; 100];
        let count = 300u64;
        let mut shared = SharedLocks::new();
        for ts in 1..=count {
            shared
                .insert_lock(Lock::new(
                    LockType::Pessimistic,
                    primary.clone(),
                    ts.into(),
                    1000,
                    None,
                    ts.into(),
                    1,
                    TimeStamp::zero(),
                    false,
                ))
                .unwrap();
        }
        let ctx = Context::default();
        let mut setup_txn = MvccTxn::new(
            TimeStamp::zero(),
            ConcurrencyManager::new_for_test(0.into()),
        );
        setup_txn.put_shared_locks(Key::from_raw(&key), &shared, false);
        write(&engine, &ctx, setup_txn.into_modifies());

        let k = Key::from_raw(&key);
        let next_key = Key::from_raw(keys::next_key(&key).as_slice());
        let snapshot = engine.snapshot(Default::default()).unwrap();
        let mut scan = MvccReader::new_with_ctx(snapshot.clone(), Some(ScanMode::Forward), &ctx);
        let key_locks = flashback_to_version_read_lock(
            &mut scan,
            k.clone(),
            Some(&next_key),
            (count + 1).into(),
        )
        .unwrap();
        let mut txn = MvccTxn::new(
            (count + 1).into(),
            ConcurrencyManager::new_for_test(0.into()),
        );
        let mut reader = SnapshotReader::new((count + 1).into(), snapshot, false);
        reader.reader.set_allow_in_flashback(true);
        let next = rollback_locks(&mut txn, &mut reader, key_locks).unwrap();
        assert_eq!(next, Some(k));
        assert!(txn.modifies.len() > 100);
        assert!(
            txn.write_size() + txn.modifies.len() * SHARED_ROLLBACK_PER_MODIFY_OVERHEAD
                <= MAX_TXN_WRITE_SIZE
        );
        // Write-only pass must leave CF_LOCK untouched so the next pass shrinks it.
        write(&engine, &ctx, txn.into_modifies());
        assert_eq!(
            must_load_shared_lock(&mut engine, &key).len(),
            count as usize
        );
    }

    #[test]
    fn test_flashback_oversized_shared_wrapper_batches_multiple_members() {
        let mut engine = TestEngineBuilder::new().build().unwrap();
        let key = b"k";
        let primary = vec![b'p'; 256];
        let count = FLASHBACK_BATCH_SIZE as u64 + 43;
        for ts in 1..=count {
            must_acquire_shared_pessimistic_lock(&mut engine, key, &primary, ts, ts, 1000);
        }
        let initial_wrapper = must_load_shared_lock(&mut engine, key);
        let initial_lock_size = CF_LOCK.len()
            + Key::from_raw(key).as_encoded().len()
            + initial_wrapper.to_bytes().len();
        assert!(initial_lock_size > MAX_TXN_WRITE_SIZE);

        // First pass should remove the entire scan batch in one wrapper rewrite,
        // rather than stopping after 1 member.
        let rows = must_rollback_lock(&mut engine, key, count + 1);
        assert_eq!(rows, FLASHBACK_BATCH_SIZE + 1);
        assert_eq!(
            must_load_shared_lock(&mut engine, key).len(),
            count as usize - FLASHBACK_BATCH_SIZE
        );

        // Second pass drains the remaining 43 members and deletes CF_LOCK.
        let rows = must_rollback_lock(&mut engine, key, count + 1);
        assert!(rows > 43);
        must_unlocked(&mut engine, key);
        must_get_rollback_protected(&mut engine, key, count, false);
    }

    #[test]
    fn test_flashback_drops_stale_shared_pessimistic_holder_with_commit_record() {
        use crate::storage::mvcc::tests::must_get_commit_ts;

        let mut engine = TestEngineBuilder::new().build().unwrap();
        let key = b"stale-shared-key";
        let stale_ts = TimeStamp::from(1);
        let commit_ts = TimeStamp::from(2);
        let total = FLASHBACK_BATCH_SIZE as u64 + 2;

        // Create a shared pessimistic holder that will be in the first scan batch,
        // along with enough other holders to spill past FLASHBACK_BATCH_SIZE.
        must_acquire_shared_pessimistic_lock(&mut engine, key, b"other", stale_ts, stale_ts, 100);
        for ts in 3..=total {
            must_acquire_shared_pessimistic_lock(&mut engine, key, key, ts, ts, 100);
        }
        // Coexisting commit record for the stale shared pessimistic holder, matching
        // the fixture in commands/check_txn_status.rs.
        let mut txn = MvccTxn::new(stale_ts, ConcurrencyManager::new_for_test(stale_ts));
        let record = Write::new(WriteType::Lock, stale_ts, None);
        txn.put_write(Key::from_raw(key), commit_ts, record.as_ref().to_bytes());
        write(&engine, &Context::default(), txn.into_modifies());

        let flashback_ts = total + 10;
        // Pass 1: drops stale_ts without panicking or writing a rollback for it,
        // rolls back the other members in the first batch, and keeps holders outside
        // the first batch intact.
        assert_eq!(
            must_rollback_lock(&mut engine, key, flashback_ts),
            (FLASHBACK_BATCH_SIZE - 1) + 1
        );
        must_get_commit_ts(&mut engine, key, stale_ts, commit_ts);
        let remaining = must_load_shared_lock(&mut engine, key);
        assert_eq!(remaining.len(), 1);
        assert!(remaining.contains_start_ts(total.into()));

        // Pass 2: finishes the remaining holder and preserves the original commit.
        assert_eq!(must_rollback_lock(&mut engine, key, flashback_ts), 2);
        must_unlocked(&mut engine, key);
        must_get_commit_ts(&mut engine, key, stale_ts, commit_ts);
        for ts in 3..=total {
            must_get_rollback_protected(&mut engine, key, ts, true);
        }
    }

    #[test]
    fn test_flashback_write_to_version_rollback_shared_locks() {
        let mut engine = TestEngineBuilder::new().build().unwrap();
        let k = b"k";
        let pk1 = b"pk1";
        let pk2 = b"pk2";
        let (v1, v2) = (b"v1", b"v2");
        // Prewrite and commit Put(k -> v1) with stat_ts = 10, commit_ts = 15.
        must_prewrite_put(&mut engine, k, v1, k, 10);
        must_commit(&mut engine, k, 10, 15);
        // Prewrite and commit Put(k -> v2) with stat_ts = 20, commit_ts = 25.
        must_prewrite_put(&mut engine, k, v2, k, 20);
        must_commit(&mut engine, k, 20, 25);

        // Acquire two shared pessimistic locks on the same key from different
        // transactions.
        must_acquire_shared_pessimistic_lock(&mut engine, k, pk1, 30, 30, 3000);
        must_acquire_shared_pessimistic_lock(&mut engine, k, pk2, 35, 35, 3000);

        // Flashback to version 17 with start_ts = 40, commit_ts = 45.
        // Two rollback records and one deletion of the shared wrapper.
        assert_eq!(must_rollback_lock(&mut engine, k, 40), 3);
        assert_eq!(
            must_flashback_write_to_version(&mut engine, k, 17, 40, 45),
            1
        );

        // After flashback, the key should have the value at version 17, which is v1.
        must_get(&mut engine, k, 50, v1);
    }
}
