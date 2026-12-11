// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    fmt::{Debug, Formatter},
    sync::Arc,
};

// #[PerformanceCriticalPath]
use kvproto::kvrpcpb::ExtraOp;
use txn_types::{Key, OldValues, TimeStamp, insert_old_value_if_resolved};

use crate::storage::{
    Error as StorageError, PessimisticLockKeyResult, ProcessResult, Result as StorageResult,
    Snapshot,
    lock_manager::{
        LockManager, LockWaitToken, lock_wait_context::LockWaitContextSharedState,
        lock_waiting_queue::LockWaitEntry,
    },
    mvcc::{
        Error as MvccError, ErrorInner as MvccErrorInner, MvccTxn, ReleasedLock, SnapshotReader,
    },
    txn::{
        Error, Result,
        actions::acquire_pessimistic_lock::acquire_pessimistic_lock,
        commands::{
            Command, CommandExt, ReleasedLocks, ResponsePolicy, TypedCommand, WriteCommand,
            WriteContext, WriteResult, WriteResultLockInfo,
            acquire_pessimistic_lock::make_write_data,
        },
    },
    types::{PessimisticLockParameters, PessimisticLockResults},
};

pub struct ResumedPessimisticLockItem {
    pub key: Key,
    pub should_not_exist: bool,
    pub params: PessimisticLockParameters,
    pub lock_wait_token: LockWaitToken,
    pub req_states: Arc<LockWaitContextSharedState>,
}

impl Debug for ResumedPessimisticLockItem {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ResumedPessimisticLockItem")
            .field("key", &self.key)
            .field("should_not_exist", &self.should_not_exist)
            .field("params", &self.params)
            .field("lock_wait_token", &self.lock_wait_token)
            .finish()
    }
}

impl tikv_util::memory::HeapSize for ResumedPessimisticLockItem {
    fn approximate_heap_size(&self) -> usize {
        // TODO: account heap size for params
        self.key.approximate_heap_size()
    }
}

command! {
    /// Acquire a Pessimistic lock on the keys.
    ///
    /// This can be rolled back with a [`PessimisticRollback`](Command::PessimisticRollback) command.
    AcquirePessimisticLockResumed:
        cmd_ty => StorageResult<PessimisticLockResults>,
        display => { "kv::command::acquirepessimisticlockresumed {:?}", (items), }
        content => {
            items: Vec<ResumedPessimisticLockItem>,
        }
        in_heap => {
            items,
        }
}

impl CommandExt for AcquirePessimisticLockResumed {
    ctx!();
    tag!(acquire_pessimistic_lock_resumed);
    request_type!(KvPessimisticLock);

    property!(can_be_pipelined);

    fn write_bytes(&self) -> usize {
        self.items
            .iter()
            .map(|item| item.key.as_encoded().len())
            .sum()
    }

    gen_lock!(items: multiple(|x| &x.key));
}

impl<S: Snapshot, L: LockManager> WriteCommand<S, L> for AcquirePessimisticLockResumed {
    fn process_write(self, snapshot: S, context: WriteContext<'_, L>) -> Result<WriteResult> {
        fail_point!("acquire_pessimistic_lock_resumed_before_process_write");
        let mut modifies = vec![];
        let mut new_acquired_locks = vec![];
        let mut txn = None;
        let mut reader: Option<SnapshotReader<S>> = None;

        let total_keys = self.items.len();
        let mut res = PessimisticLockResults::with_capacity(total_keys);
        let mut encountered_locks = vec![];
        let need_old_value = context.extra_op == ExtraOp::ReadOldValue;
        let mut old_values = OldValues::default();

        let mut new_locked_keys = Vec::with_capacity(total_keys);
        let mut released_locks = ReleasedLocks::new();

        for item in self.items.into_iter() {
            let ResumedPessimisticLockItem {
                key,
                should_not_exist,
                params,
                lock_wait_token,
                req_states,
            } = item;

            // TODO: Refine the code for rebuilding txn state.
            if txn
                .as_ref()
                .is_none_or(|t: &MvccTxn| t.start_ts != params.start_ts)
            {
                if let Some(mut prev_txn) = txn.replace(MvccTxn::new(
                    params.start_ts,
                    context.concurrency_manager.clone(),
                )) {
                    new_acquired_locks.extend(prev_txn.take_new_locks());
                    modifies.extend(prev_txn.into_modifies());
                }
                // TODO: Is it possible to reuse the same reader but change the start_ts stored
                // in it?
                if let Some(mut prev_reader) = reader.replace(SnapshotReader::new_with_ctx(
                    params.start_ts,
                    snapshot.clone(),
                    &self.ctx,
                )) {
                    context.statistics.add(&prev_reader.take_statistics());
                }
            }
            let txn = txn.as_mut().unwrap();
            let reader = reader.as_mut().unwrap();

            match acquire_pessimistic_lock(
                txn,
                reader,
                key.clone(),
                &params.primary,
                should_not_exist,
                params.lock_ttl,
                params.for_update_ts,
                params.return_values,
                params.check_existence,
                params.min_commit_ts,
                need_old_value,
                params.lock_only_if_exists,
                true,
                false,
                params.is_shared_lock_upgrade,
                false,
            ) {
                Ok((key_res, old_value, key_locked)) => {
                    // When `lock_only_if_exists` succeeds on an absent, unlocked row
                    // without acquiring a lock, no future unlock will wake the
                    // remaining waiters on this key. Pass the wakeup along now without
                    // firing on duplicate-X re-locks where the key remains locked.
                    if !key_locked {
                        released_locks.push(Some(ReleasedLock::new(
                            TimeStamp::zero(),
                            TimeStamp::zero(),
                            key.clone(),
                            true,
                        )));
                    } else {
                        new_locked_keys.push((params.start_ts, key.clone()));
                    }
                    res.push(key_res);

                    insert_old_value_if_resolved(
                        &mut old_values,
                        key,
                        params.start_ts,
                        old_value,
                        None,
                    );
                }
                Err(MvccError(box MvccErrorInner::KeyIsLocked(lock_info))) => {
                    let mut lock_info =
                        WriteResultLockInfo::new(lock_info, params, key, should_not_exist, false);
                    lock_info.lock_wait_token = lock_wait_token;
                    lock_info.req_states = Some(req_states);
                    res.push(PessimisticLockKeyResult::Waiting);
                    encountered_locks.push(lock_info);
                }
                Err(MvccError(box MvccErrorInner::NotInShrinkMode(shared_locks))) => {
                    // TODO(slock): Currently we just let the resumed item wait without setting the
                    // `shared_locks` to shrink-only. It may lead to starvation in some cases.
                    let lock_info_pb = shared_locks.into_lock_info(key.to_raw()?);
                    let mut lock_info = WriteResultLockInfo::new(
                        lock_info_pb,
                        params,
                        key,
                        should_not_exist,
                        false,
                    );
                    lock_info.lock_wait_token = lock_wait_token;
                    lock_info.req_states = Some(req_states);
                    res.push(PessimisticLockKeyResult::Waiting);
                    encountered_locks.push(lock_info);
                }
                Err(e) => {
                    // Failed without acquiring the lock. Only pass the wakeup along
                    // when the key is actually unlocked; if a lock already exists on
                    // this key (for example, shared holders or an own exclusive lock),
                    // its real unlock will wake remaining waiters.
                    if !new_locked_keys
                        .iter()
                        .any(|(_, locked_key)| locked_key == &key)
                        && matches!(reader.load_lock(&key), Ok(None))
                    {
                        let (conflict_start_ts, conflict_commit_ts) = match &e {
                            MvccError(box MvccErrorInner::WriteConflict {
                                conflict_start_ts,
                                conflict_commit_ts,
                                ..
                            }) => (*conflict_start_ts, *conflict_commit_ts),
                            _ => (TimeStamp::zero(), TimeStamp::zero()),
                        };
                        released_locks.push(Some(ReleasedLock::new(
                            conflict_start_ts,
                            conflict_commit_ts,
                            key,
                            true,
                        )));
                    }
                    res.push(PessimisticLockKeyResult::Failed(
                        StorageError::from(Error::from(e)).into(),
                    ));
                }
            };
        }

        if let Some(mut txn) = txn {
            if !txn.is_empty() {
                new_acquired_locks.extend(txn.take_new_locks());
                modifies.extend(txn.into_modifies());
            }
        }
        if let Some(mut reader) = reader {
            context.statistics.add(&reader.take_statistics());
        }

        let pr = ProcessResult::PessimisticLockRes { res: Ok(res) };
        let to_be_write = make_write_data(modifies, old_values);

        Ok(WriteResult {
            ctx: self.ctx,
            to_be_write,
            rows: total_keys,
            pr,
            lock_info: encountered_locks,
            released_locks,
            new_acquired_locks,
            lock_guards: vec![],
            response_policy: ResponsePolicy::OnProposed,
            known_txn_status: vec![],
        })
    }
}

impl AcquirePessimisticLockResumed {
    pub fn from_lock_wait_entries(
        lock_wait_entries: impl IntoIterator<Item = Box<LockWaitEntry>>,
    ) -> TypedCommand<StorageResult<PessimisticLockResults>> {
        let items: Vec<_> = lock_wait_entries
            .into_iter()
            .map(|item| {
                assert!(item.key_cb.is_none());
                ResumedPessimisticLockItem {
                    key: item.key,
                    should_not_exist: item.should_not_exist,
                    params: item.parameters,
                    lock_wait_token: item.lock_wait_token,
                    req_states: item.req_states,
                }
            })
            .collect();

        assert!(!items.is_empty());
        let ctx = items[0].params.pb_ctx.clone();
        // TODO: May it cause problem by using the first one as the pb_ctx of the
        // Command?
        Self::new(items, ctx)
    }
}

#[cfg(test)]
mod tests {
    use concurrency_manager::ConcurrencyManager;
    use kvproto::kvrpcpb::Context;
    use rand::random;
    use tikv_kv::Engine;
    use txn_types::TimeStamp;

    use super::*;
    use crate::storage::{
        TestEngineBuilder,
        lock_manager::{MockLockManager, WaitTimeout},
        mvcc::tests::{must_locked, write},
        txn::{
            commands::pessimistic_rollback::tests::must_success as must_pessimistic_rollback,
            tests::{must_commit, must_pessimistic_locked, must_prewrite_put, must_rollback},
            txn_status_cache::TxnStatusCache,
        },
    };

    #[allow(clippy::vec_box)]
    fn must_success<E: Engine>(
        engine: &mut E,
        lock_wait_entries: Vec<Box<LockWaitEntry>>,
    ) -> PessimisticLockResults {
        must_success_with_released_locks(engine, lock_wait_entries).0
    }

    #[allow(clippy::vec_box)]
    fn must_success_with_released_locks<E: Engine>(
        engine: &mut E,
        lock_wait_entries: Vec<Box<LockWaitEntry>>,
    ) -> (PessimisticLockResults, ReleasedLocks) {
        let ctx = Context::default();
        let snapshot = engine.snapshot(Default::default()).unwrap();
        let cm = ConcurrencyManager::new_for_test(TimeStamp::zero());

        let items_info: Vec<_> = lock_wait_entries
            .iter()
            .map(|item| {
                (
                    item.lock_wait_token,
                    item.key.clone(),
                    item.parameters.clone(),
                    item.should_not_exist,
                )
            })
            .collect();

        let command = AcquirePessimisticLockResumed::from_lock_wait_entries(lock_wait_entries).cmd;
        let result = command
            .process_write(
                snapshot,
                WriteContext {
                    lock_mgr: &MockLockManager::new(),
                    concurrency_manager: cm,
                    extra_op: Default::default(),
                    statistics: &mut Default::default(),
                    async_apply_prewrite: false,
                    raw_ext: None,
                    txn_status_cache: Arc::new(TxnStatusCache::new_for_test()),
                },
            )
            .unwrap();
        let res = if let ProcessResult::PessimisticLockRes { res } = result.pr {
            res.unwrap()
        } else {
            panic!("unexpected process result: {:?}", result.pr);
        };

        // Check correctness of returned lock info.
        let mut lock_info_index = 0;
        for (i, res) in res.0.iter().enumerate() {
            if let PessimisticLockKeyResult::Waiting = res {
                let (token, key, params, should_not_exist) = &items_info[i];
                let lock_info: &WriteResultLockInfo = &result.lock_info[lock_info_index];
                lock_info_index += 1;

                assert_eq!(lock_info.lock_wait_token, *token);
                assert_eq!(&lock_info.key, key);
                assert_eq!(&lock_info.parameters, params);
                assert_eq!(lock_info.should_not_exist, *should_not_exist);
            }
        }
        assert_eq!(lock_info_index, result.lock_info.len());

        write(engine, &ctx, result.to_be_write.modifies);
        (res, result.released_locks)
    }

    fn make_lock_waiting(
        key: &[u8],
        start_ts: impl Into<TimeStamp>,
        for_update_ts: impl Into<TimeStamp>,
        return_values: bool,
        check_existence: bool,
    ) -> Box<LockWaitEntry> {
        let start_ts = start_ts.into();
        let for_update_ts = for_update_ts.into();
        assert!(for_update_ts >= start_ts);
        let parameters = PessimisticLockParameters {
            pb_ctx: Context::default(),
            primary: key.to_vec(),
            start_ts,
            lock_ttl: 1000,
            for_update_ts,
            wait_timeout: Some(WaitTimeout::Millis(1000)),
            return_values,
            min_commit_ts: for_update_ts.next(),
            check_existence,
            is_first_lock: false,
            lock_only_if_exists: false,
            allow_lock_with_conflict: true,
            is_shared_lock_upgrade: false,
        };

        let key = Key::from_raw(key);
        let lock_hash = key.gen_hash();
        let token = LockWaitToken(Some(random()));
        // The tests in this file doesn't need a valid req_state. Set a dummy value
        // here.
        let req_states = Arc::new(LockWaitContextSharedState::new_dummy(token, key.clone()));
        let entry = LockWaitEntry {
            key,
            lock_hash,
            parameters,
            should_not_exist: false,
            is_shared_lock: false,
            is_lock_upgrade: false,
            lock_wait_token: token,
            legacy_wake_up_index: Some(0),
            req_states,
            key_cb: None,
        };
        Box::new(entry)
    }

    #[test]
    fn test_acquire_pessimistic_lock_resumed() {
        let mut engine = TestEngineBuilder::new().build().unwrap();

        let res = must_success(
            &mut engine,
            vec![make_lock_waiting(b"k1", 10, 15, false, false)],
        );
        assert_eq!(res.0.len(), 1);
        res.0[0].assert_empty();
        must_pessimistic_locked(&mut engine, b"k1", 10, 15);
        must_pessimistic_rollback(&mut engine, b"k1", 10, 15);

        let res = must_success(
            &mut engine,
            vec![
                make_lock_waiting(b"k1", 20, 25, false, false),
                make_lock_waiting(b"k2", 20, 25, false, false),
                make_lock_waiting(b"k3", 21, 26, false, false),
            ],
        );
        assert_eq!(res.0.len(), 3);
        res.0.iter().for_each(|x| x.assert_empty());
        must_pessimistic_locked(&mut engine, b"k1", 20, 25);
        must_pessimistic_locked(&mut engine, b"k2", 20, 25);
        must_pessimistic_locked(&mut engine, b"k3", 21, 26);

        must_pessimistic_rollback(&mut engine, b"k1", 20, 25);
        must_pessimistic_rollback(&mut engine, b"k2", 20, 25);
        must_pessimistic_rollback(&mut engine, b"k3", 21, 26);

        must_prewrite_put(&mut engine, b"k1", b"v1", b"k1", 30);
        must_commit(&mut engine, b"k1", 30, 35);
        must_prewrite_put(&mut engine, b"k2", b"v2", b"k1", 30);
        must_prewrite_put(&mut engine, b"k3", b"v3", b"k3", 28);
        must_commit(&mut engine, b"k3", 28, 29);
        let res = must_success(
            &mut engine,
            vec![
                make_lock_waiting(b"k1", 31, 31, false, false),
                make_lock_waiting(b"k2", 32, 32, false, false),
                make_lock_waiting(b"k3", 33, 33, true, false),
                make_lock_waiting(b"k4", 34, 34, false, true),
                make_lock_waiting(b"k5", 35, 35, false, false),
            ],
        );
        assert_eq!(res.0.len(), 5);
        res.0[0].assert_locked_with_conflict(Some(b"v1"), 35);
        res.0[1].assert_waiting();
        res.0[2].assert_value(Some(b"v3"));
        res.0[3].assert_existence(false);
        res.0[4].assert_empty();
        must_pessimistic_locked(&mut engine, b"k1", 31, 35);
        must_locked(&mut engine, b"k2", 30);
        must_pessimistic_locked(&mut engine, b"k3", 33, 33);
        must_pessimistic_locked(&mut engine, b"k4", 34, 34);
        must_pessimistic_locked(&mut engine, b"k5", 35, 35);

        must_pessimistic_rollback(&mut engine, b"k1", 31, 35);
        must_pessimistic_rollback(&mut engine, b"k3", 33, 33);
        must_pessimistic_rollback(&mut engine, b"k4", 34, 34);
        must_pessimistic_rollback(&mut engine, b"k5", 35, 35);

        must_prewrite_put(&mut engine, b"k4", b"v4", b"k4", 40);
        must_prewrite_put(&mut engine, b"k6", b"v6", b"k4", 40);
        let res = must_success(
            &mut engine,
            vec![
                make_lock_waiting(b"k1", 41, 41, false, false),
                make_lock_waiting(b"k2", 41, 41, false, false),
                make_lock_waiting(b"k3", 42, 42, false, false),
                make_lock_waiting(b"k4", 42, 42, false, false),
                make_lock_waiting(b"k5", 43, 43, false, false),
                make_lock_waiting(b"k6", 43, 43, false, false),
            ],
        );
        assert_eq!(res.0.len(), 6);
        for &i in &[0, 2, 4] {
            res.0[i].assert_empty();
        }
        for &i in &[1, 3, 5] {
            res.0[i].assert_waiting();
        }
        must_pessimistic_locked(&mut engine, b"k1", 41, 41);
        must_pessimistic_locked(&mut engine, b"k3", 42, 42);
        must_pessimistic_locked(&mut engine, b"k5", 43, 43);

        must_pessimistic_rollback(&mut engine, b"k1", 41, 41);
        must_rollback(&mut engine, b"k2", 30, false);
        must_pessimistic_rollback(&mut engine, b"k3", 43, 43);
        must_rollback(&mut engine, b"k2", 40, false);
        must_pessimistic_rollback(&mut engine, b"k5", 45, 45);
        must_rollback(&mut engine, b"k2", 40, false);
    }

    #[test]
    fn test_acquire_pessimistic_lock_resumed_failed_releases_key() {
        let mut engine = TestEngineBuilder::new().build().unwrap();

        must_prewrite_put(&mut engine, b"k1", b"v1", b"k1", 10);
        must_commit(&mut engine, b"k1", 10, 20);
        must_prewrite_put(&mut engine, b"k2", b"v2", b"k2", 10);
        must_commit(&mut engine, b"k2", 10, 20);
        must_prewrite_put(&mut engine, b"k4", b"v4", b"k4", 30);

        let mut entries = vec![
            // Conflicts with the write committed at 20 and the key exists: WriteConflict.
            make_lock_waiting(b"k1", 15, 15, false, false),
            // No conflict but the key exists: AlreadyExist.
            make_lock_waiting(b"k2", 25, 25, false, false),
            // Succeeds.
            make_lock_waiting(b"k3", 25, 25, false, false),
            // Meets another lock and waits again.
            make_lock_waiting(b"k4", 35, 35, false, false),
        ];
        for entry in &mut entries {
            entry.should_not_exist = true;
        }
        let (res, released_locks) = must_success_with_released_locks(&mut engine, entries);
        assert_eq!(res.0.len(), 4);
        res.0[0].unwrap_err();
        res.0[1].unwrap_err();
        res.0[2].assert_empty();
        res.0[3].assert_waiting();
        must_pessimistic_locked(&mut engine, b"k3", 25, 25);

        // Keys of the failed requests are reported as released so that the next
        // waiters on them can be woken up.
        let released: Vec<_> = released_locks
            .into_iter()
            .map(|l| (l.key.into_raw().unwrap(), l.start_ts, l.commit_ts))
            .collect();
        assert_eq!(
            released,
            vec![
                (b"k1".to_vec(), 10.into(), 20.into()),
                (b"k2".to_vec(), TimeStamp::zero(), TimeStamp::zero()),
            ]
        );
    }

    #[test]
    fn test_acquire_pessimistic_lock_resumed_failed_while_locked_does_not_release_key() {
        let mut engine = TestEngineBuilder::new().build().unwrap();
        let ctx = Context::default();

        // Key with an existing shared lock held by txns 10 and 20.
        let cm = ConcurrencyManager::new_for_test(TimeStamp::zero());
        let mut mvcc_txn = MvccTxn::new(10.into(), cm);
        let mut shared_locks = txn_types::SharedLocks::new();
        for ts in [10u64, 20u64] {
            shared_locks
                .insert_lock(txn_types::Lock::new(
                    txn_types::LockType::Pessimistic,
                    b"k_shared".to_vec(),
                    ts.into(),
                    1000,
                    None,
                    ts.into(),
                    0,
                    TimeStamp::zero(),
                    false,
                ))
                .unwrap();
        }
        mvcc_txn.put_shared_locks(Key::from_raw(b"k_shared"), &shared_locks, true);
        write(&engine, &ctx, mvcc_txn.into_modifies());

        // Key with an existing committed value and own pessimistic X lock (txn 10).
        must_prewrite_put(&mut engine, b"k_excl", b"v1", b"k_excl", 5);
        must_commit(&mut engine, b"k_excl", 5, 8);
        let res = must_success(
            &mut engine,
            vec![make_lock_waiting(b"k_excl", 10, 10, false, false)],
        );
        res.0[0].assert_empty();

        // Unlocked key with an existing committed value.
        must_prewrite_put(&mut engine, b"k_unlocked", b"v2", b"k_unlocked", 5);
        must_commit(&mut engine, b"k_unlocked", 5, 8);

        let mut excl_entry = make_lock_waiting(b"k_excl", 10, 10, false, false);
        excl_entry.should_not_exist = true;
        let mut unlocked_entry = make_lock_waiting(b"k_unlocked", 15, 15, false, false);
        unlocked_entry.should_not_exist = true;

        let (res, released_locks) = must_success_with_released_locks(
            &mut engine,
            vec![
                // Fails because txn 10 already holds a shared lock on k_shared.
                make_lock_waiting(b"k_shared", 10, 10, false, false),
                // Fails with AlreadyExist while txn 10 still holds its X lock on k_excl.
                excl_entry,
                // Fails with AlreadyExist on an unlocked key: must still emit release.
                unlocked_entry,
            ],
        );
        assert_eq!(res.0.len(), 3);
        res.0[0].unwrap_err();
        res.0[1].unwrap_err();
        res.0[2].unwrap_err();

        let released: Vec<_> = released_locks
            .into_iter()
            .map(|l| (l.key.into_raw().unwrap(), l.start_ts, l.commit_ts))
            .collect();
        assert_eq!(
            released,
            vec![(b"k_unlocked".to_vec(), TimeStamp::zero(), TimeStamp::zero())]
        );
    }
}
