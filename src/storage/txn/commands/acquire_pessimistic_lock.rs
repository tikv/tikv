// Copyright 2020 TiKV Project Authors. Licensed under Apache-2.0.

// #[PerformanceCriticalPath]
use kvproto::kvrpcpb::ExtraOp;
use resource_metering::record_network_out_bytes;
use tikv_kv::Modify;
use txn_types::{Key, OldValues, TimeStamp, TxnExtra, insert_old_value_if_resolved};

use crate::storage::{
    Error as StorageError, PessimisticLockKeyResult, ProcessResult, Result as StorageResult,
    Snapshot,
    kv::WriteData,
    lock_manager::{LockManager, WaitTimeout, lock_waiting_queue::LockWaitQueues},
    mvcc::{Error as MvccError, ErrorInner as MvccErrorInner, MvccTxn, SnapshotReader},
    txn::{
        Error, ErrorInner, Result, acquire_pessimistic_lock,
        commands::{
            Command, CommandExt, ReaderWithStats, ReleasedLocks, ResponsePolicy, TypedCommand,
            WriteCommand, WriteContext, WriteResult, WriteResultLockInfo,
        },
    },
    types::{PessimisticLockParameters, PessimisticLockResults},
};

command! {
    /// Acquire a Pessimistic lock on the keys.
    ///
    /// This can be rolled back with a [`PessimisticRollback`](Command::PessimisticRollback) command.
    AcquirePessimisticLock:
        cmd_ty => StorageResult<PessimisticLockResults>,
        display => {
            "kv::command::acquirepessimisticlock keys({:?}) @ {} {} {} {:?} {} {} {} | {:?}",
            (keys, start_ts, lock_ttl, for_update_ts, wait_timeout, min_commit_ts,
                check_existence, lock_only_if_exists, ctx),
        }
        content => {
            /// Sparse (index into `keys`, expected commit ts) pairs in strictly increasing index order.
            expected_versions: Vec<(usize, TimeStamp)>,
            /// Include the optional commit timestamps in response size accounting.
            return_value_commit_ts: bool,
            /// The set of keys to lock.
            /// (Key, bool, bool) means (key, should_not_exist, is_shared_lock)
            keys: Vec<(Key, bool, bool)>,
            /// The primary lock. Secondary locks (from `keys`) will refer to the primary lock.
            primary: Vec<u8>,
            /// The transaction timestamp.
            start_ts: TimeStamp,
            /// The Time To Live of the lock, in milliseconds
            lock_ttl: u64,
            is_first_lock: bool,
            for_update_ts: TimeStamp,
            /// Time to wait for lock released in milliseconds when encountering locks.
            wait_timeout: Option<WaitTimeout>,
            /// If it is true, TiKV will return values of the keys if no error, so TiDB can cache the values for
            /// later read in the same transaction.
            return_values: bool,
            min_commit_ts: TimeStamp,
            check_existence: bool,
            lock_only_if_exists: bool,
            allow_lock_with_conflict: bool,
            is_shared_lock_upgrade: bool,
        }
        in_heap => {
            primary,
            expected_versions,
            keys,
        }
}

impl CommandExt for AcquirePessimisticLock {
    ctx!();
    tag!(acquire_pessimistic_lock);
    request_type!(KvPessimisticLock);
    ts!(start_ts);
    property!(can_be_pipelined);

    fn write_bytes(&self) -> usize {
        self.keys
            .iter()
            .map(|(key, ..)| key.as_encoded().len())
            .sum()
    }

    gen_lock!(keys: multiple(|x| &x.0));
}

impl<S: Snapshot, L: LockManager> WriteCommand<S, L> for AcquirePessimisticLock {
    fn process_write(self, snapshot: S, context: WriteContext<'_, L>) -> Result<WriteResult> {
        self.process_write_with_queues(snapshot, context, None)
    }
}

impl AcquirePessimisticLock {
    pub(crate) fn process_write_with_queues<S: Snapshot, L: LockManager>(
        self,
        snapshot: S,
        context: WriteContext<'_, L>,
        lock_wait_queues: Option<&LockWaitQueues<L>>,
    ) -> Result<WriteResult> {
        if self.allow_lock_with_conflict && self.keys.len() > 1 {
            // Currently multiple keys with `allow_lock_with_conflict` set is not supported.
            return Err(Error::from(ErrorInner::Other(box_err!(
                "multiple keys in a single request with allowed_lock_with_conflict set is not allowed"
            ))));
        }
        if self.allow_lock_with_conflict && self.keys.iter().any(|(_, _, is_shared)| *is_shared) {
            return Err(Error::from(ErrorInner::Other(box_err!(
                "shared pessimistic lock with allow_lock_with_conflict set is not allowed"
            ))));
        }
        if self.is_shared_lock_upgrade
            && (self.allow_lock_with_conflict
                || self.keys.iter().any(|(_, _, is_shared)| *is_shared))
        {
            return Err(Error::from(ErrorInner::Other(box_err!(
                "shared lock upgrade requires exclusive PessimisticLock mutations and normal wake-up mode"
            ))));
        }

        let (start_ts, ctx, keys) = (self.start_ts, self.ctx, self.keys);
        let mut txn = MvccTxn::new(start_ts, context.concurrency_manager);
        let mut reader = ReaderWithStats::new(
            SnapshotReader::new_with_ctx(start_ts, snapshot, &ctx),
            context.statistics,
        );

        let total_keys = keys.len();
        let mut res = PessimisticLockResults::with_capacity(total_keys);
        let mut encountered_locks = vec![];
        let need_old_value = context.extra_op == ExtraOp::ReadOldValue;
        let mut old_values = OldValues::default();
        let release_upgrade_keys: Vec<Key> = if self.is_shared_lock_upgrade
            && lock_wait_queues.is_some_and(|queues| queues.has_reservations())
        {
            keys.iter().map(|(k, ..)| k.clone()).collect()
        } else {
            Vec::new()
        };
        let mut non_writing_upgrade_keys = Vec::new();
        let mut expected_versions = self.expected_versions.into_iter().peekable();
        for (i, (k, should_not_exist, is_shared_lock)) in keys.into_iter().enumerate() {
            let expected_commit_ts = expected_versions
                .next_if(|(idx, _)| *idx == i)
                .map(|(_, ts)| ts);
            let mut blocked_by_admission_gate = false;
            match acquire_pessimistic_lock(
                &mut txn,
                &mut reader,
                k.clone(),
                &self.primary,
                should_not_exist,
                self.lock_ttl,
                self.for_update_ts,
                self.return_values,
                self.check_existence,
                self.min_commit_ts,
                need_old_value,
                self.lock_only_if_exists,
                self.allow_lock_with_conflict,
                is_shared_lock,
                self.is_shared_lock_upgrade,
                |key| {
                    blocked_by_admission_gate =
                        lock_wait_queues.is_some_and(|queues| queues.blocks_shared_admission(key));
                    blocked_by_admission_gate
                },
                expected_commit_ts,
            ) {
                Ok((key_res, old_value, key_locked)) => {
                    if !key_locked && !release_upgrade_keys.is_empty() {
                        non_writing_upgrade_keys.push(k.clone());
                    }
                    res.push(key_res);
                    // MutationType is unknown in AcquirePessimisticLock stage.
                    insert_old_value_if_resolved(&mut old_values, k, txn.start_ts, old_value, None);
                }
                Err(MvccError(box MvccErrorInner::SharedLockCapacityExceeded(info))) => {
                    // Let the client resolve expired candidates immediately, even for
                    // waiting requests. Drop any earlier writes in this batch.
                    return Err(Error::from(MvccError::from(MvccErrorInner::KeyIsLocked(
                        info,
                    ))));
                }
                Err(MvccError(box MvccErrorInner::KeyIsLocked(lock_info))) => {
                    let request_parameters = PessimisticLockParameters {
                        expected_commit_ts,
                        pb_ctx: ctx.clone(),
                        primary: self.primary.clone(),
                        start_ts,
                        lock_ttl: self.lock_ttl,
                        for_update_ts: self.for_update_ts,
                        wait_timeout: self.wait_timeout,
                        return_values: self.return_values,
                        min_commit_ts: self.min_commit_ts,
                        check_existence: self.check_existence,
                        is_first_lock: self.is_first_lock,
                        lock_only_if_exists: self.lock_only_if_exists,
                        allow_lock_with_conflict: self.allow_lock_with_conflict,
                        is_shared_lock_upgrade: self.is_shared_lock_upgrade,
                    };
                    let mut lock_info = WriteResultLockInfo::new(
                        lock_info,
                        request_parameters,
                        k,
                        should_not_exist,
                        is_shared_lock,
                    );
                    lock_info.blocked_by_admission_gate = blocked_by_admission_gate;
                    encountered_locks.push(lock_info);
                    // Do not lock previously succeeded keys.
                    txn.clear();
                    res.0.clear();
                    res.push(PessimisticLockKeyResult::Waiting);
                    break;
                }
                Err(e) => {
                    if let Some(queues) = lock_wait_queues {
                        for key in &release_upgrade_keys {
                            queues.release_upgrade_reservation_if_owner(key, start_ts);
                        }
                    }
                    return Err(Error::from(e));
                }
            }
        }

        if let Some(queues) = lock_wait_queues {
            if !encountered_locks.is_empty() && self.wait_timeout.is_none() {
                for key in &release_upgrade_keys {
                    queues.release_upgrade_reservation_if_owner(key, start_ts);
                }
            } else if encountered_locks.is_empty() {
                for key in &non_writing_upgrade_keys {
                    queues.release_upgrade_reservation_if_owner(key, start_ts);
                }
            }
        }

        let new_acquired_locks = txn.take_new_locks();
        let modifies = txn.into_modifies();

        let mut res = Ok(res);

        // If encountered lock and `wait_timeout` is `None` (which means no wait),
        // return error directly here.
        if !encountered_locks.is_empty() && self.wait_timeout.is_none() {
            // Mind the difference of the protocols of legacy requests and resumable
            // requests. For resumable requests (allow_lock_with_conflict ==
            // true), key errors are considered key by key instead of for the
            // whole request.
            let lock_info = encountered_locks.drain(..).next().unwrap().lock_info_pb;
            let err = StorageError::from(Error::from(MvccError::from(
                MvccErrorInner::KeyIsLocked(lock_info),
            )));
            if self.allow_lock_with_conflict {
                res.as_mut().unwrap().0[0] = PessimisticLockKeyResult::Failed(err.into())
            } else {
                res = Err(err)
            }
        }

        let rows = if res.is_ok() { total_keys } else { 0 };

        if let Ok(results) = &res {
            record_network_out_bytes(results.estimate_resp_size(self.return_value_commit_ts));
        }
        let pr = ProcessResult::PessimisticLockRes { res };

        let response_policy = pessimistic_lock_response_policy(&modifies);
        let to_be_write = make_write_data(modifies, old_values);

        Ok(WriteResult {
            ctx,
            to_be_write,
            rows,
            pr,
            lock_info: encountered_locks,
            released_locks: ReleasedLocks::new(),
            new_acquired_locks,
            lock_guards: vec![],
            response_policy,
            known_txn_status: vec![],
        })
    }
}

fn pessimistic_lock_response_policy(modifies: &[Modify]) -> ResponsePolicy {
    if modifies
        .iter()
        .all(|m| matches!(m, Modify::PessimisticLock(..)))
    {
        ResponsePolicy::OnProposed
    } else {
        ResponsePolicy::OnApplied
    }
}

pub(super) fn make_write_data(modifies: Vec<Modify>, old_values: OldValues) -> WriteData {
    if !modifies.is_empty() {
        let extra = TxnExtra {
            old_values,
            // One pc status is unknown in AcquirePessimisticLock stage.
            one_pc: false,
            allowed_in_flashback: false,
        };
        WriteData::new(modifies, extra)
    } else {
        WriteData::default()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use concurrency_manager::ConcurrencyManager;
    use kvproto::kvrpcpb;
    use txn_types::LockInfoExt;

    use super::*;
    use crate::storage::{
        Engine, Statistics, TestEngineBuilder,
        lock_manager::MockLockManager,
        mvcc::tests::must_load_shared_lock,
        txn::{
            actions::{
                acquire_pessimistic_lock::tests::must_pessimistic_locked,
                tests::{must_prewrite_delete, must_prewrite_lock, must_prewrite_put},
            },
            commands::test_util::pessimistic_lock,
            tests::{must_commit, must_rollback},
            txn_status_cache::TxnStatusCache,
        },
    };

    impl PartialEq for PessimisticLockKeyResult {
        fn eq(&self, other: &Self) -> bool {
            match (self, other) {
                (Self::Empty, Self::Empty) => true,
                (Self::Value(a), Self::Value(b)) => a == b,
                (Self::Existence(a), Self::Existence(b)) => a == b,
                (
                    Self::LockedWithConflict {
                        value: v1,
                        conflict_ts: ts1,
                    },
                    Self::LockedWithConflict {
                        value: v2,
                        conflict_ts: ts2,
                    },
                ) => v1 == v2 && ts1 == ts2,
                (Self::Waiting, Self::Waiting) => true,
                (Self::Failed(a), Self::Failed(b)) => format!("{:?}", a) == format!("{:?}", b),
                _ => false,
            }
        }
    }

    #[test]
    fn test_sparse_expected_versions() {
        let mut req = kvrpcpb::PessimisticLockRequest::default();
        for ts in [None, Some(0), None, Some(110)] {
            let m = req.mut_mutations().push_default();
            m.set_op(kvrpcpb::Op::PessimisticLock);
            if let Some(ts) = ts {
                m.mut_expected_row_version().set_commit_ts(ts);
            }
        }
        let Command::AcquirePessimisticLock(cmd) = TypedCommand::from(req).cmd else {
            unreachable!()
        };
        assert_eq!(
            cmd.expected_versions,
            [(1, TimeStamp::zero()), (3, 110.into())]
        );
    }

    #[test]
    fn test_pessimistic_with_return_values() {
        let mut engine = TestEngineBuilder::new().build().unwrap();
        let mut statistics = Statistics::default();

        let k1 = b"k1";
        let k2 = b"k2";
        let k3 = b"k3";
        let k4 = b"k4";
        let k5 = b"k5";

        let v1 = b"v1";
        let v2 = b"v2";
        let v3 = b"v3";

        // MVCC Versions
        // commit_ts  writes
        // 20         k1: put(v1)  k2: put(v1) k3: put(v1)    k4: put(v1)
        // 40         k1: put(v2)  k2: put(v2) k3: delete     k4: delete
        // 50         k1: rollback             k3: rollback
        // 60                      k2: lock                   k4: lock
        // values:    k1: v2       k2: v2      k3: -          k4: -          k5: -

        // version 20
        for k in [k1, k2, k3, k4] {
            must_prewrite_put(&mut engine, k, v1, k1, 10);
        }
        for k in [k1, k2, k3, k4] {
            must_commit(&mut engine, k, 10, 20);
        }
        // version 40
        for k in [k1, k2] {
            must_prewrite_put(&mut engine, k, v2, k1, 30);
        }
        for k in [k3, k4] {
            must_prewrite_delete(&mut engine, k, k1, 30);
        }
        for k in [k1, k2, k3, k4] {
            must_commit(&mut engine, k, 30, 40);
        }
        // version 50
        for k in [k1, k3] {
            must_prewrite_put(&mut engine, k, v3, k1, 50);
        }
        for k in [k1, k3] {
            must_rollback(&mut engine, k, 50, false)
        }
        // version 60
        for k in [k2, k4] {
            must_prewrite_lock(&mut engine, k, v2, 51);
        }
        for k in [k2, k4] {
            must_commit(&mut engine, k, 51, 60);
        }

        for start_ts in [15, 25, 35, 45, 55, 65] {
            let for_update_ts = start_ts + 50;
            let pk = k1.to_vec();
            let keys = vec![k1, k2, k3, k4, k5];
            let expects = [Some(v2), Some(v2), None, None, None]
                .map(|v| PessimisticLockKeyResult::Value(v.map(|v| (v.to_vec(), 40.into()))));
            let res = pessimistic_lock(
                &mut engine,
                &mut statistics,
                keys.clone()
                    .into_iter()
                    .map(|k| (k.as_ref(), false))
                    .collect(),
                pk,
                start_ts,
                for_update_ts,
                true,
            );
            assert_eq!(res.0, expects);
            for key in keys.clone() {
                must_pessimistic_locked(&mut engine, key, start_ts, for_update_ts);
            }
            for key in keys.clone() {
                must_rollback(&mut engine, key, start_ts, false)
            }

            // single key lock test
            let start_ts = start_ts + 1;
            let for_update_ts = start_ts + 50;
            for (i, key) in keys.clone().into_iter().enumerate() {
                let pk = key.to_vec();
                let keys = vec![(key.as_ref(), false)];
                let expect = &expects[i];
                let res = pessimistic_lock(
                    &mut engine,
                    &mut statistics,
                    keys,
                    pk,
                    start_ts,
                    for_update_ts,
                    true,
                );
                assert_eq!(res.0.len(), 1);
                assert_eq!(&res.0[0], expect);
                must_pessimistic_locked(&mut engine, key, start_ts, for_update_ts);
            }
            for key in keys {
                must_rollback(&mut engine, key, start_ts, false);
            }
        }
    }

    #[test]
    fn test_shared_locks() {
        let mut engine = TestEngineBuilder::new().build().unwrap();
        let mut statistics = Statistics::default();
        let pk = b"shared-lock-pk";
        let key = b"shared-lock";
        let ctx = kvrpcpb::Context::default();

        // Acquire slock and write to engine.
        let res = must_process_acquire_pessimistic_cmd(
            &mut engine,
            &mut statistics,
            ctx.clone(),
            5,
            5,
            pk,
            key,
            true,
        );
        engine.write(&ctx, res.to_be_write).unwrap();

        // Acquire another slock on the same key, which should succeed since the slock
        // is not shrink-only.
        let res = must_process_acquire_pessimistic_cmd(
            &mut engine,
            &mut statistics,
            ctx.clone(),
            7,
            7,
            pk,
            key,
            true,
        );
        engine.write(&ctx, res.to_be_write).unwrap();

        // A NOWAIT exclusive lock on an open shared wrapper must fail without
        // emitting modifies or flipping the wrapper to shrink-only.
        let nowait_cmd = AcquirePessimisticLock::new(
            vec![],
            false,
            vec![(Key::from_raw(key), false, false)],
            pk.to_vec(),
            9.into(),
            3000,
            false,
            9.into(),
            None,
            false,
            TimeStamp::zero(),
            false,
            false,
            false,
            false,
            ctx.clone(),
        );
        let nowait_res = nowait_cmd
            .cmd
            .process_write(
                engine.snapshot(Default::default()).unwrap(),
                WriteContext {
                    lock_mgr: &MockLockManager::new(),
                    concurrency_manager: ConcurrencyManager::new_for_test(9.into()),
                    extra_op: ExtraOp::Noop,
                    statistics: &mut statistics,
                    async_apply_prewrite: false,
                    raw_ext: None,
                    txn_status_cache: Arc::new(TxnStatusCache::new_for_test()),
                },
            )
            .unwrap();
        assert!(nowait_res.to_be_write.modifies.is_empty());
        assert!(nowait_res.pr.get_key_lock_info().unwrap().is_shared_lock());
        assert!(!must_load_shared_lock(&mut engine, key).is_shrink_only());

        // The first conflict queues the writer without changing the wrapper.
        let res = must_process_acquire_pessimistic_cmd(
            &mut engine,
            &mut statistics,
            ctx.clone(),
            10,
            10,
            pk,
            key,
            false,
        );
        assert_eq!(res.lock_info.len(), 1);
        assert_eq!(
            res.lock_info[0].lock_info_pb.get_shared_lock_infos().len(),
            2
        );
        assert!(res.to_be_write.modifies.is_empty());
        match &res.pr {
            ProcessResult::PessimisticLockRes { res } => {
                let res = res.as_ref().unwrap();
                assert_eq!(res.0.len(), 1);
                assert_eq!(res.0[0], PessimisticLockKeyResult::Waiting);
            }
            _ => panic!("unexpected process result"),
        }

        // Without a queued writer the wrapper is still open to readers.
        let res = must_process_acquire_pessimistic_cmd(
            &mut engine,
            &mut statistics,
            ctx.clone(),
            15,
            15,
            pk,
            key,
            true,
        );
        assert!(res.lock_info.is_empty());
        engine.write(&ctx, res.to_be_write).unwrap();
        assert_eq!(must_load_shared_lock(&mut engine, key).len(), 3);
    }

    #[test]
    fn test_shared_lock_capacity_resolve_and_retry() {
        use txn_types::{Lock, LockType, SharedLocks};

        use crate::storage::{
            TxnStatus,
            errors::extract_key_error,
            mvcc::{tests::must_unlocked, txn::MAX_SHARED_LOCK_HOLDERS},
            test_util::new_acquire_pessimistic_lock_command_with_pk_with_shared,
            txn::commands::check_txn_status,
        };

        let mut engine = TestEngineBuilder::new().build().unwrap();
        let ctx = kvrpcpb::Context::default();
        let key = b"full";
        let start_ts = TimeStamp::compose(50, 0);
        let now = TimeStamp::compose(111, 0);
        let mut holders = SharedLocks::new();
        for i in 0..MAX_SHARED_LOCK_HOLDERS {
            let ts = TimeStamp::compose(10, i as u64);
            let ttl = if i == 0 { 100 } else { 200 };
            holders
                .insert_lock(Lock::new(
                    LockType::Pessimistic,
                    key.to_vec(),
                    ts,
                    ttl,
                    None,
                    ts,
                    0,
                    TimeStamp::zero(),
                    false,
                ))
                .unwrap();
        }
        let cm = ConcurrencyManager::new_for_test(now);
        let mut txn = MvccTxn::new(start_ts, cm.clone());
        txn.put_shared_locks(Key::from_raw(key), &holders, true);
        engine
            .write(&ctx, WriteData::from_modifies(txn.into_modifies()))
            .unwrap();

        let acquire = |snapshot, timeout| {
            let cmd = new_acquire_pessimistic_lock_command_with_pk_with_shared(
                vec![
                    (Key::from_raw(b"free"), false, true),
                    (Key::from_raw(key), false, true),
                ],
                None,
                start_ts,
                now,
                false,
                false,
            )
            .lock_wait_timeout(timeout);
            cmd.cmd.process_write(
                snapshot,
                WriteContext {
                    lock_mgr: &MockLockManager::new(),
                    concurrency_manager: cm.clone(),
                    extra_op: ExtraOp::Noop,
                    statistics: &mut Statistics::default(),
                    async_apply_prewrite: false,
                    raw_ext: None,
                    txn_status_cache: Arc::new(TxnStatusCache::new_for_test()),
                },
            )
        };
        let expired = TimeStamp::compose(10, 0);
        for timeout in [
            None,
            Some(WaitTimeout::Default),
            Some(WaitTimeout::Millis(5000)),
        ] {
            // A queued conflict would return Ok(Waiting) instead of an immediate error.
            let err = acquire(engine.snapshot(Default::default()).unwrap(), timeout)
                .err()
                .expect("capacity must bypass lock waiting");
            let error = extract_key_error(&StorageError::from(err));
            assert!(error.get_abort().is_empty());
            let info = error.get_locked();
            assert!(info.is_shared_lock());
            assert_eq!(info.get_shared_lock_infos().len(), 1);
            let peer = &info.get_shared_lock_infos()[0];
            assert_eq!(peer.get_primary_lock(), key);
            assert_eq!(peer.lock_version, expired.into_inner());
        }
        must_unlocked(&mut engine, b"free");
        assert_eq!(
            must_load_shared_lock(&mut engine, key).len(),
            MAX_SHARED_LOCK_HOLDERS
        );
        check_txn_status::tests::must_success(
            &mut engine,
            key,
            expired,
            0,
            now,
            true,
            false,
            true,
            |s| matches!(s, TxnStatus::PessimisticRollBack),
        );
        assert_eq!(
            must_load_shared_lock(&mut engine, key).len(),
            MAX_SHARED_LOCK_HOLDERS - 1
        );
        let result = acquire(
            engine.snapshot(Default::default()).unwrap(),
            Some(WaitTimeout::Default),
        )
        .unwrap();
        assert!(result.lock_info.is_empty());
        engine.write(&ctx, result.to_be_write).unwrap();
        let holders = must_load_shared_lock(&mut engine, key);
        assert_eq!(holders.len(), MAX_SHARED_LOCK_HOLDERS);
        assert!(holders.contains_start_ts(start_ts));
        assert!(!holders.contains_start_ts(expired));
    }

    #[test]
    fn test_shared_pessimistic_lock_rejects_allow_lock_with_conflict() {
        use crate::storage::mvcc::tests::must_unlocked;

        let mut engine = TestEngineBuilder::new().build().unwrap();
        let mut statistics = Statistics::default();
        let key = b"shared-force-lock";
        let ctx = kvrpcpb::Context::default();

        // Commit a newer version so for_update_ts=5 would conflict if allowed through.
        must_prewrite_put(&mut engine, key, b"v1", key, 10);
        must_commit(&mut engine, key, 10, 20);

        let snap = engine.snapshot(Default::default()).unwrap();
        let cmd = AcquirePessimisticLock::new(
            vec![],
            false,
            vec![(Key::from_raw(key), false, true)],
            key.to_vec(),
            5.into(),
            3000,
            false,
            5.into(),
            Some(WaitTimeout::Default),
            false,
            TimeStamp::zero(),
            false,
            false,
            true,
            false,
            ctx,
        );
        let context = WriteContext {
            lock_mgr: &MockLockManager::new(),
            concurrency_manager: ConcurrencyManager::new_for_test(5.into()),
            extra_op: ExtraOp::Noop,
            statistics: &mut statistics,
            async_apply_prewrite: false,
            raw_ext: None,
            txn_status_cache: Arc::new(TxnStatusCache::new_for_test()),
        };
        match cmd.cmd.process_write(snap, context) {
            Err(Error(box ErrorInner::Other(_))) => {}
            Err(err) => panic!("expected ErrorInner::Other, got {:?}", err),
            Ok(_) => panic!("expected ErrorInner::Other, got Ok"),
        }
        must_unlocked(&mut engine, key);
    }

    #[test]
    fn test_invalid_shared_lock_upgrade_combinations_abort() {
        use crate::storage::mvcc::tests::must_unlocked;

        let mut engine = TestEngineBuilder::new().build().unwrap();
        let mut statistics = Statistics::default();
        let key_a = b"upgrade-invalid-a";
        let key_b = b"upgrade-invalid-b";
        let cases = [
            (
                vec![
                    (Key::from_raw(key_a), false, false),
                    (Key::from_raw(key_b), false, true),
                ],
                false,
            ),
            (vec![(Key::from_raw(key_a), false, false)], true),
        ];

        for (keys, allow_lock_with_conflict) in cases {
            let snap = engine.snapshot(Default::default()).unwrap();
            let cmd = AcquirePessimisticLock::new(
                vec![],
                false,
                keys,
                key_a.to_vec(),
                5.into(),
                3000,
                false,
                5.into(),
                Some(WaitTimeout::Default),
                false,
                TimeStamp::zero(),
                false,
                false,
                allow_lock_with_conflict,
                true,
                kvrpcpb::Context::default(),
            );
            let context = WriteContext {
                lock_mgr: &MockLockManager::new(),
                concurrency_manager: ConcurrencyManager::new_for_test(5.into()),
                extra_op: ExtraOp::Noop,
                statistics: &mut statistics,
                async_apply_prewrite: false,
                raw_ext: None,
                txn_status_cache: Arc::new(TxnStatusCache::new_for_test()),
            };
            match cmd.cmd.process_write(snap, context) {
                Err(Error(box ErrorInner::Other(_))) => {}
                Err(err) => panic!("expected ErrorInner::Other, got {:?}", err),
                Ok(_) => panic!("expected ErrorInner::Other, got Ok"),
            }
        }
        must_unlocked(&mut engine, key_a);
        must_unlocked(&mut engine, key_b);
    }

    #[test]
    fn test_sync_upgrade_reservation_release_without_expiry_timer() {
        use crate::storage::lock_manager::lock_waiting_queue::tests::{
            expect_write_conflict, install_upgrade_reservation,
        };

        let mut engine = TestEngineBuilder::new().build().unwrap();
        let mut statistics = Statistics::default();
        let ctx = kvrpcpb::Context::default();
        let pk = b"upgrade-sync-pk";
        let key = b"upgrade-sync-k";

        let res = must_process_acquire_pessimistic_cmd(
            &mut engine,
            &mut statistics,
            ctx.clone(),
            10,
            10,
            pk,
            key,
            true,
        );
        engine.write(&ctx, res.to_be_write).unwrap();

        let queues = LockWaitQueues::new(MockLockManager::new());

        // A wrong primary (SharedLockLost), a row version mismatch, and a
        // lock_only_if_exists miss all leave the upgrade unwritten. Each must
        // release the reservation and wake the reader without polling the
        // expiry timer.
        for (primary, lock_only_if_exists, expected) in [
            (b"wrong-pk".as_slice(), false, vec![]),
            (pk.as_slice(), false, vec![(0, 9.into())]),
            (pk.as_slice(), true, vec![(0, TimeStamp::zero())]),
        ] {
            let (reader, expiries) = install_upgrade_reservation(&queues, key, 10, 20, Some(30));
            assert_eq!(expiries.len(), 1);
            assert!(queues.has_reservations());

            let seeks = statistics.write.seek;
            let typed = AcquirePessimisticLock::new(
                expected,
                false,
                vec![(Key::from_raw(key), false, false)],
                primary.to_vec(),
                10.into(),
                3000,
                false,
                10.into(),
                Some(WaitTimeout::Millis(10_000)),
                lock_only_if_exists,
                TimeStamp::zero(),
                false,
                lock_only_if_exists,
                false,
                true,
                ctx.clone(),
            );
            let Command::AcquirePessimisticLock(cmd) = typed.cmd else {
                unreachable!()
            };
            let result = cmd.process_write_with_queues(
                engine.snapshot(Default::default()).unwrap(),
                WriteContext {
                    lock_mgr: &MockLockManager::new(),
                    concurrency_manager: ConcurrencyManager::new_for_test(10.into()),
                    extra_op: ExtraOp::Noop,
                    statistics: &mut statistics,
                    async_apply_prewrite: false,
                    raw_ext: None,
                    txn_status_cache: Arc::new(TxnStatusCache::new_for_test()),
                },
                Some(&queues),
            );
            if lock_only_if_exists {
                let write_res = result.unwrap();
                assert!(write_res.to_be_write.modifies.is_empty());
                match write_res.pr {
                    ProcessResult::PessimisticLockRes { res } => {
                        assert!(matches!(
                            res.unwrap().0.as_slice(),
                            [PessimisticLockKeyResult::Value(None)]
                        ));
                    }
                    other => panic!("unexpected process result: {:?}", other),
                }
            } else if primary == pk {
                assert!(matches!(
                    result,
                    Err(Error(box ErrorInner::Mvcc(MvccError(
                        box MvccErrorInner::WriteConflict {
                            reason: kvrpcpb::WriteConflictReason::ExpectedCommitTsMismatch,
                            ..
                        },
                    ))))
                ));
                assert_eq!(statistics.write.seek, seeks + 1);
            } else {
                match result {
                    Err(Error(box ErrorInner::Mvcc(MvccError(
                        box MvccErrorInner::SharedLockLost { .. },
                    )))) => {}
                    Err(err) => panic!("expected SharedLockLost, got {:?}", err),
                    Ok(_) => panic!("expected SharedLockLost, got Ok"),
                }
            }
            assert!(!queues.has_reservations());
            let wakeup = reader
                .unwrap()
                .wake_up_rx
                .try_recv()
                .expect("blocked reader must wake synchronously without polling expiry timer");
            expect_write_conflict(&wakeup.unwrap_err().0, 0, 0);
            drop(expiries);
        }
        crate::storage::mvcc::metrics::TLS_ROW_VERSION_CHECKS.with(|checks| {
            assert_eq!(checks.acquire_pessimistic_lock.get(), 2);
        });
    }

    fn must_process_acquire_pessimistic_cmd<E: Engine>(
        engine: &mut E,
        statistics: &mut Statistics,
        ctx: kvrpcpb::Context,
        start_ts: u64,
        for_update_ts: u64,
        pk: &[u8],
        key: &[u8],
        shared: bool,
    ) -> WriteResult {
        let snap = engine.snapshot(Default::default()).unwrap();
        let concurrency_manager = ConcurrencyManager::new_for_test(start_ts.into());
        let cmd = AcquirePessimisticLock::new(
            vec![],
            false,
            vec![(Key::from_raw(key), false, shared)],
            pk.to_vec(),
            start_ts.into(),
            3000,
            false,
            for_update_ts.into(),
            Some(WaitTimeout::Default),
            false,
            TimeStamp::zero(),
            false,
            false,
            false,
            false,
            ctx,
        );
        let context = WriteContext {
            lock_mgr: &MockLockManager::new(),
            concurrency_manager,
            extra_op: ExtraOp::Noop,
            statistics,
            async_apply_prewrite: false,
            raw_ext: None,
            txn_status_cache: Arc::new(TxnStatusCache::new_for_test()),
        };
        cmd.cmd.process_write(snap, context).unwrap()
    }
}
