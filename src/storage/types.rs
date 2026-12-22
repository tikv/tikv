// Copyright 2016 TiKV Project Authors. Licensed under Apache-2.0.

//! Core data types.

use std::fmt::Debug;

use kvproto::kvrpcpb;
use txn_types::{Key, LastChange, Value};

use crate::storage::{
    Callback, Result,
    errors::SharedError,
    lock_manager::WaitTimeout,
    mvcc::{Lock, LockType, TimeStamp, Write, WriteType},
    txn::ProcessResult,
};

/// `MvccInfo` stores all mvcc information of given key.
/// Used by `MvccGetByKey` and `MvccGetByStartTs`.
#[derive(Debug, Default, Clone)]
pub struct MvccInfo {
    pub lock: Option<Lock>,
    /// commit_ts and write
    pub writes: Vec<(TimeStamp, Write)>,
    /// start_ts and value
    pub values: Vec<(TimeStamp, Value)>,
}

impl MvccInfo {
    pub fn into_proto(self) -> kvrpcpb::MvccInfo {
        fn extract_2pc_values(res: Vec<(TimeStamp, Value)>) -> Vec<kvrpcpb::MvccValue> {
            res.into_iter()
                .map(|(start_ts, value)| {
                    let mut value_info = kvrpcpb::MvccValue::default();
                    value_info.set_start_ts(start_ts.into_inner());
                    value_info.set_value(value);
                    value_info
                })
                .collect()
        }

        fn extract_2pc_writes(res: Vec<(TimeStamp, Write)>) -> Vec<kvrpcpb::MvccWrite> {
            res.into_iter()
                .map(|(commit_ts, write)| {
                    let mut write_info = kvrpcpb::MvccWrite::default();
                    let op = match write.write_type {
                        WriteType::Put => kvrpcpb::Op::Put,
                        WriteType::Delete => kvrpcpb::Op::Del,
                        WriteType::Lock => kvrpcpb::Op::Lock,
                        WriteType::Rollback => kvrpcpb::Op::Rollback,
                    };
                    write_info.set_type(op);
                    write_info.set_start_ts(write.start_ts.into_inner());
                    write_info.set_commit_ts(commit_ts.into_inner());
                    write_info.set_short_value(write.short_value.unwrap_or_default());
                    write_info.set_has_overlapped_rollback(write.has_overlapped_rollback);
                    if let Some(gc_fence) = write.gc_fence {
                        write_info.set_has_gc_fence(true);
                        write_info.set_gc_fence(gc_fence.into_inner());
                    }
                    if !matches!(
                        write.last_change,
                        LastChange::NotExist | LastChange::Exist { .. }
                    ) {
                        let (last_change_ts, versions) = write.last_change.to_parts();
                        write_info.set_last_change_ts(last_change_ts.into_inner());
                        write_info.set_versions_to_last_change(versions);
                    }
                    write_info
                })
                .collect()
        }

        let mut mvcc_info = kvrpcpb::MvccInfo::default();
        if let Some(lock) = self.lock {
            let mut lock_info = kvrpcpb::MvccLock::default();
            let op = match lock.lock_type {
                LockType::Put => kvrpcpb::Op::Put,
                LockType::Delete => kvrpcpb::Op::Del,
                LockType::Lock => kvrpcpb::Op::Lock,
                LockType::Pessimistic => kvrpcpb::Op::PessimisticLock,
                LockType::Shared => kvrpcpb::Op::SharedLock,
            };
            lock_info.set_type(op);
            lock_info.set_start_ts(lock.ts.into_inner());
            lock_info.set_primary(lock.primary);
            lock_info.set_short_value(lock.short_value.unwrap_or_default());
            if matches!(
                lock.last_change,
                LastChange::NotExist | LastChange::Exist { .. }
            ) {
                let (last_change_ts, versions) = lock.last_change.to_parts();
                lock_info.set_last_change_ts(last_change_ts.into_inner());
                lock_info.set_versions_to_last_change(versions);
            }
            mvcc_info.set_lock(lock_info);
        }
        let vv = extract_2pc_values(self.values);
        let vw = extract_2pc_writes(self.writes);
        mvcc_info.set_writes(vw.into());
        mvcc_info.set_values(vv.into());
        mvcc_info
    }
}

/// Represents the status of a transaction.
#[derive(PartialEq, Debug)]
pub enum TxnStatus {
    /// The txn was already rolled back before.
    RolledBack,
    /// The txn is just rolled back due to expiration.
    TtlExpire,
    /// The txn is just rolled back due to lock not exist.
    LockNotExist,
    /// The txn haven't yet been committed.
    Uncommitted {
        lock: Lock,
        min_commit_ts_pushed: bool,
    },
    /// The txn was committed.
    Committed { commit_ts: TimeStamp },
    /// The primary key is pessimistically rolled back.
    PessimisticRollBack,
    /// The txn primary key is not found and nothing is done.
    LockNotExistDoNothing,
}

impl TxnStatus {
    pub fn uncommitted(lock: Lock, min_commit_ts_pushed: bool) -> Self {
        Self::Uncommitted {
            lock,
            min_commit_ts_pushed,
        }
    }

    pub fn committed(commit_ts: TimeStamp) -> Self {
        Self::Committed { commit_ts }
    }

    // Returns if the transaction is already committed or rolled back.
    pub fn is_decided(&self) -> bool {
        matches!(
            self,
            TxnStatus::RolledBack | TxnStatus::TtlExpire | TxnStatus::Committed { .. }
        )
    }
}

#[derive(Debug)]
pub struct PrewriteResult {
    pub locks: Vec<Result<()>>,
    pub min_commit_ts: TimeStamp,
    pub one_pc_commit_ts: TimeStamp,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct PessimisticLockParameters {
    /// None skips validation. Some(0) requires an absent row.
    pub expected_commit_ts: Option<TimeStamp>,
    /// A resumed batch may contain keys from requests with different options.
    pub return_value_commit_ts: bool,
    pub pb_ctx: kvrpcpb::Context,
    pub primary: Vec<u8>,
    pub start_ts: TimeStamp,
    pub lock_ttl: u64,
    pub for_update_ts: TimeStamp,
    pub wait_timeout: Option<WaitTimeout>,
    pub return_values: bool,
    pub min_commit_ts: TimeStamp,
    pub check_existence: bool,
    pub is_first_lock: bool,
    pub lock_only_if_exists: bool,

    /// Whether it's allowed for an pessimistic lock request to acquire the lock
    /// even there is write conflict (i.e. the latest version's `commit_ts` is
    /// greater than the current request's `for_update_ts`.
    ///
    /// When this is true, it's also inferred that the request is resumable,
    /// which means, if such a request encounters a lock of another
    /// transaction and it waits for the lock, it can resume executing and
    /// continue trying to acquire the lock when it's woken up. Also see:
    /// [`super::lock_manager::lock_waiting_queue`]
    pub allow_lock_with_conflict: bool,
    /// Preserve the original read dependency across retries after a wait.
    pub is_shared_lock_upgrade: bool,
}

impl PessimisticLockParameters {
    /// An existence check and the old value can share a single read.
    pub(crate) fn need_load_value(&self, need_old_value: bool) -> bool {
        self.return_values || (self.check_existence && need_old_value)
    }
}

/// Represents the result of pessimistic lock on a single key.
#[derive(Debug, Clone)]
pub enum PessimisticLockKeyResult {
    /// The lock is acquired successfully, returning no additional information.
    Empty,
    /// The lock is acquired successfully, and the previous value is read and
    /// returned with its commit timestamp (zero for an absent key).
    Value(Option<Value>, TimeStamp),
    /// The lock is acquired successfully, and also checked if the key exists
    /// previously.
    Existence(bool),
    /// There is a write conflict, but the lock is acquired ignoring the write
    /// conflict.
    LockedWithConflict {
        /// The previous value of the key.
        value: Option<Value>,
        /// The `commit_ts` of the latest Write record found on this key. This
        /// is also the actual `for_update_ts` written to the lock.
        conflict_ts: TimeStamp,
        /// Commit timestamp of the returned Put, or zero for absence.
        /// The conflicting Write above may itself be a Lock or Rollback.
        value_commit_ts: TimeStamp,
    },
    /// The key is already locked and lock-waiting is needed.
    Waiting,
    /// Failed to acquire the lock due to some error.
    Failed(SharedError),
}

#[cfg(any(test, feature = "testexport"))]
impl PartialEq for PessimisticLockKeyResult {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Empty, Self::Empty) => true,
            (Self::Value(a, ta), Self::Value(b, tb)) => a == b && ta == tb,
            (Self::Existence(a), Self::Existence(b)) => a == b,
            (
                Self::LockedWithConflict {
                    value: v1,
                    conflict_ts: ts1,
                    value_commit_ts: vt1,
                },
                Self::LockedWithConflict {
                    value: v2,
                    conflict_ts: ts2,
                    value_commit_ts: vt2,
                },
            ) => v1 == v2 && ts1 == ts2 && vt1 == vt2,
            (Self::Waiting, Self::Waiting) => true,
            (Self::Failed(a), Self::Failed(b)) => format!("{:?}", a) == format!("{:?}", b),
            _ => false,
        }
    }
}

impl PessimisticLockKeyResult {
    pub(crate) fn estimate_resp_size(&self, return_value_commit_ts: bool) -> u64 {
        let version_bytes = if return_value_commit_ts { 8 } else { 0 };
        match self {
            // No response is sent until the waiter finishes.
            Self::Waiting => 0,
            Self::Empty | Self::Failed(_) => 1, // type only, excluding error text
            Self::Existence(_) => 2,
            Self::Value(value, _) => version_bytes + value.as_ref().map_or(0, |v| v.len() as u64),
            Self::LockedWithConflict { value, .. } => {
                // Type, existence, conflict timestamp, optional value timestamp and value.
                10 + version_bytes + value.as_ref().map_or(0, |v| v.len() as u64)
            }
        }
    }

    pub fn new_success(
        params: &PessimisticLockParameters,
        locked_with_conflict_ts: Option<TimeStamp>,
        value: Option<Value>,
        value_commit_ts: TimeStamp,
    ) -> Self {
        if let Some(conflict_ts) = locked_with_conflict_ts {
            Self::LockedWithConflict {
                value,
                conflict_ts,
                value_commit_ts,
            }
        } else if params.return_values {
            Self::Value(value, value_commit_ts)
        } else if params.check_existence {
            Self::Existence(value.is_some())
        } else {
            Self::Empty
        }
    }

    pub fn unwrap_value(self) -> Option<Value> {
        match self {
            Self::Value(v, _) => v,
            x => panic!(
                "pessimistic lock key result expected to be a value, got {:?}",
                x
            ),
        }
    }

    pub fn unwrap_existence(self) -> bool {
        match self {
            Self::Existence(e) => e,
            x => panic!(
                "pessimistic lock key result expected to be existence, got {:?}",
                x
            ),
        }
    }

    pub fn assert_empty(&self) {
        match self {
            Self::Empty => (),
            x => panic!(
                "pessimistic lock key result not match, expected Empty, got {:?}",
                x
            ),
        }
    }

    #[cfg(test)]
    pub fn assert_value(&self, expected_value: Option<&[u8]>) {
        match self {
            Self::Value(v, _) if v.as_ref().map(|v| v.as_slice()) == expected_value => (),
            x => panic!(
                "pessimistic lock key result not match, expected Value({:?}), got {:?}",
                expected_value, x
            ),
        }
    }

    #[cfg(test)]
    pub fn assert_existence(&self, expected_existence: bool) {
        match self {
            Self::Existence(e) if *e == expected_existence => (),
            x => panic!(
                "pessimistic lock key result not match, expected Existence({:?}), got {:?}",
                expected_existence, x
            ),
        }
    }

    #[cfg(test)]
    pub fn assert_locked_with_conflict(
        &self,
        expected_value: Option<&[u8]>,
        expected_conflict_ts: impl Into<TimeStamp>,
    ) {
        let expected_conflict_ts = expected_conflict_ts.into();
        match self {
            Self::LockedWithConflict {
                value, conflict_ts, ..
            } if value.as_ref().map(|v| v.as_slice()) == expected_value
                && *conflict_ts == expected_conflict_ts => {}
            x => panic!(
                "pessimistic lock key result not match, expected LockedWithConflict{{ value: {:?}, conflict_ts: {} }}, got {:?}",
                expected_value, expected_conflict_ts, x
            ),
        }
    }

    #[cfg(test)]
    pub fn assert_waiting(&self) {
        assert!(matches!(self, Self::Waiting));
    }

    pub fn unwrap_err(&self) -> SharedError {
        match self {
            Self::Failed(e) => e.clone(),
            x => panic!(
                "pessimistic lock key result not match expected Failed, got {:?}",
                x,
            ),
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct PessimisticLockResults(pub Vec<PessimisticLockKeyResult>);

impl PessimisticLockResults {
    pub fn new() -> Self {
        Self(vec![])
    }

    pub fn with_capacity(capacity: usize) -> Self {
        Self(Vec::with_capacity(capacity))
    }

    pub fn push(&mut self, key_res: PessimisticLockKeyResult) {
        self.0.push(key_res);
    }

    pub fn into_pb(
        self,
        return_value_commit_ts: bool,
    ) -> (Vec<kvrpcpb::PessimisticLockKeyResult>, Option<SharedError>) {
        let mut error = None;
        let res = self
            .0
            .into_iter()
            .map(|res| {
                let mut res_pb = kvrpcpb::PessimisticLockKeyResult::default();
                match res {
                    PessimisticLockKeyResult::Empty => {
                        res_pb.set_type(kvrpcpb::PessimisticLockKeyResultType::LockResultNormal)
                    }
                    PessimisticLockKeyResult::Value(v, ts) => {
                        if return_value_commit_ts {
                            res_pb.set_value_commit_ts(ts.into_inner());
                        }
                        res_pb.set_type(kvrpcpb::PessimisticLockKeyResultType::LockResultNormal);
                        res_pb.set_existence(v.is_some());
                        res_pb.set_value(v.unwrap_or_default());
                    }
                    PessimisticLockKeyResult::Existence(e) => {
                        res_pb.set_type(kvrpcpb::PessimisticLockKeyResultType::LockResultNormal);
                        res_pb.set_existence(e);
                    }
                    PessimisticLockKeyResult::LockedWithConflict {
                        value,
                        conflict_ts,
                        value_commit_ts,
                    } => {
                        if return_value_commit_ts {
                            res_pb.set_value_commit_ts(value_commit_ts.into_inner());
                        }
                        res_pb.set_type(
                            kvrpcpb::PessimisticLockKeyResultType::LockResultLockedWithConflict,
                        );
                        res_pb.set_existence(value.is_some());
                        res_pb.set_value(value.unwrap_or_default());
                        res_pb.set_locked_with_conflict_ts(conflict_ts.into_inner());
                    }
                    PessimisticLockKeyResult::Waiting => unreachable!(),
                    PessimisticLockKeyResult::Failed(e) => {
                        if error.is_none() {
                            error = Some(e)
                        }
                        res_pb.set_type(kvrpcpb::PessimisticLockKeyResultType::LockResultFailed);
                    }
                }
                res_pb
            })
            .collect();
        (res, error)
    }

    pub fn into_legacy_values(
        self,
        return_value_commit_ts: bool,
    ) -> (Vec<Value>, Vec<bool>, Vec<u64>) {
        if self.0.is_empty() {
            return (vec![], vec![], vec![]);
        }

        match &self.0[0] {
            PessimisticLockKeyResult::Empty => {
                self.0.into_iter().for_each(|res| res.assert_empty());
                (vec![], vec![], vec![])
            }
            PessimisticLockKeyResult::Existence(_) => {
                let not_founds = self.0.into_iter().map(|x| !x.unwrap_existence()).collect();
                (vec![], not_founds, vec![])
            }
            PessimisticLockKeyResult::Value(..) => {
                let n = self.0.len();
                let mut versions = Vec::with_capacity(if return_value_commit_ts { n } else { 0 });
                let mut not_founds = Vec::with_capacity(n);
                let mut values = Vec::with_capacity(n);
                for result in self.0 {
                    let PessimisticLockKeyResult::Value(value, ts) = result else {
                        unreachable!()
                    };
                    if return_value_commit_ts {
                        versions.push(ts.into_inner());
                    }
                    not_founds.push(value.is_none());
                    values.push(value.unwrap_or_default());
                }
                (values, not_founds, versions)
            }
            _ => unreachable!(),
        }
    }

    pub fn estimate_resp_size(&self, return_value_commit_ts: bool) -> u64 {
        self.0
            .iter()
            .map(|res| res.estimate_resp_size(return_value_commit_ts))
            .sum()
    }
}

#[derive(Debug, PartialEq)]
pub enum SecondaryLocksStatus {
    Locked(Vec<kvrpcpb::LockInfo>),
    Committed(TimeStamp),
    RolledBack,
}

impl SecondaryLocksStatus {
    pub fn push(&mut self, lock: kvrpcpb::LockInfo) {
        match self {
            SecondaryLocksStatus::Locked(v) => v.push(lock),
            _ => panic!("unexpected SecondaryLocksStatus"),
        }
    }
}

macro_rules! storage_callback {
    ($($variant: ident ( $cb_ty: ty ) $result_variant: pat => $result: expr,)*) => {
        pub enum StorageCallback {
            $($variant(Callback<$cb_ty>),)*
        }

        impl StorageCallback {
            /// Delivers the process result of a command to the storage callback.
            pub fn execute(self, pr: ProcessResult) {
                match self {
                    $(StorageCallback::$variant(cb) => match pr {
                        $result_variant => cb(Ok($result)),
                        ProcessResult::Failed { err } => cb(Err(err)),
                        _ => panic!("process result mismatch"),
                    },)*
                }
            }
        }

        $(impl StorageCallbackType for $cb_ty {
            fn callback(cb: Callback<Self>) -> StorageCallback {
                StorageCallback::$variant(cb)
            }
        })*
    }
}

storage_callback! {
    Boolean(()) ProcessResult::Res => (),
    Booleans(Vec<Result<()>>) ProcessResult::MultiRes { results } => results,
    MvccInfoByKey(MvccInfo) ProcessResult::MvccKey { mvcc } => mvcc,
    MvccInfoByStartTs(Option<(Key, MvccInfo)>) ProcessResult::MvccStartTs { mvcc } => mvcc,
    Locks(Vec<kvrpcpb::LockInfo>) ProcessResult::Locks { locks } => locks,
    TxnStatus(TxnStatus) ProcessResult::TxnStatus { txn_status } => txn_status,
    Prewrite(PrewriteResult) ProcessResult::PrewriteResult { result } => result,
    PessimisticLock(Result<PessimisticLockResults>) ProcessResult::PessimisticLockRes { res } => res,
    SecondaryLocksStatus(SecondaryLocksStatus) ProcessResult::SecondaryLocksStatus { status } => status,
    RawCompareAndSwap((Option<Value>, bool)) ProcessResult::RawCompareAndSwapRes { previous_value, succeed } => (previous_value, succeed),
}

pub trait StorageCallbackType: Sized {
    fn callback(cb: Callback<Self>) -> StorageCallback;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_pessimistic_lock_optional_value_commit_ts() {
        use PessimisticLockKeyResult::{LockedWithConflict, Value};
        let normal = PessimisticLockResults(vec![
            Value(Some(vec![1]), 90.into()),
            Value(None, TimeStamp::zero()),
        ]);
        // Force Lock can return a value even when return_values was false.
        let force = PessimisticLockResults(vec![
            Value(Some(vec![1]), 90.into()),
            LockedWithConflict {
                value: Some(vec![2]),
                conflict_ts: 120.into(),
                value_commit_ts: 110.into(),
            },
        ]);
        for enabled in [false, true] {
            let version_bytes = if enabled { 16 } else { 0 };
            assert_eq!(
                PessimisticLockKeyResult::Waiting.estimate_resp_size(enabled),
                0
            );
            let (values, missing, versions) = normal.clone().into_legacy_values(enabled);
            assert_eq!(values, [vec![1], vec![]]);
            assert_eq!(missing, [false, true]);
            assert_eq!(versions, if enabled { vec![90, 0] } else { vec![] });
            assert_eq!(normal.estimate_resp_size(enabled), 1 + version_bytes);
            let (results, err) = force.clone().into_pb(enabled);
            assert!(err.is_none());
            let timestamps: Vec<_> = results.iter().map(|r| r.get_value_commit_ts()).collect();
            assert_eq!(timestamps, if enabled { [90, 110] } else { [0, 0] });
            assert_eq!(results[1].get_value(), &[2]);
            assert_eq!(results[1].get_locked_with_conflict_ts(), 120);
            assert_eq!(force.estimate_resp_size(enabled), 12 + version_bytes);
        }
    }
}
