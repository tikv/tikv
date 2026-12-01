// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.

//! This mod contains the [`LockWaitQueues`] for managing waiting and waking up
//! of `AcquirePessimisticLock` requests in lock-contention scenarios, and other
//! related accessories, including:
//!
//! - [`SharedError`]: A wrapper type to [`crate::storage::Error`] to allow the
//!   error being shared in multiple places
//! - Related type aliases
//! - [`LockWaitEntry`]: which is used to represent lock-waiting requests in the
//!   queue
//! - [`Box<LockWaitEntry>`]: The comparable wrapper of [`LockWaitEntry`] which
//!   defines the priority ordering among lock-waiting requests
//!
//! Each key may have its own lock-waiting queue, which is a priority queue that
//! orders the entries with the order defined by
//! [`Box<LockWaitEntry>`].
//!
//! There are be two kinds of `AcquirePessimisticLock` requests:
//!
//! * Requests in legacy mode: indicated by `allow_lock_with_conflict = false`.
//!   A legacy request is woken up, it should return a `WriteConflict`
//!   immediately to the client to tell the client to retry. Then, the remaining
//!   lock-waiting entries should be woken up after delaying for
//!   `wake-up-delay-duration` which is a configurable value.
//! * Resumable requests: indicated by `allow_lock_with_conflict = true`.  This
//!   kind of requests are allowed to lock even if there is write conflict, When
//!   it's woken up after waiting for another lock, it can then resume execution
//!   and try to acquire the lock again. No delayed waking up is necessary.
//!   **Note that though the `LockWaitQueues` is designed to accept it, this
//!   kind of requests are currently not implemented yet.**
//!
//! ## Details about delayed waking up
//!
//! The delayed waking-up is needed after waking up a request in legacy mode.
//! The reasons are:
//!
//! * The head of the queue (let's denote its belonging transaction by `T1`) is
//!   woken up after the current lock being released, then the request will
//!   return a `WriteConflict` error immediately, and the key is left unlocked.
//!   It's possible that `T1` won't lock the key again. However, the other
//!   waiting requests need releasing-lock event to be woken up. In this case,
//!   we should not let them wait forever until timeout.
//! * When many transactions are blocked on the same key, and a transaction is
//!   granted the lock after another releasing the lock, the transaction that's
//!   blocking other transactions is changed. After cancelling the other
//!   transactions and let them retry the `AcquirePessimisticLock` request, they
//!   will be able to re-detect deadlocks with the latest information.
//!
//! To achieve this, after delaying for `wake-up-delay-duration` since the
//! latest waking-up event on the key, a call to
//! [`LockWaitQueues::delayed_notify_all`] will be made. However, since the
//! [`LockWaitQueues`] do not have its own thread pool, the user may receive a
//! future after calling some of the functions, and the user will be responsible
//! for executing the future in a suitable place.

use std::{
    future::Future,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use collections::HashSet;
use dashmap::{self, mapref::entry::Entry as DashMapEntry};
use futures_util::compat::Future01CompatExt;
use keyed_priority_queue::KeyedPriorityQueue;
use kvproto::kvrpcpb;
use smallvec::SmallVec;
use sync_wrapper::SyncWrapper;
use tikv_util::{time::InstantExt, timer::GLOBAL_TIMER_HANDLE};
use txn_types::{Key, TimeStamp};

use crate::storage::{
    Error as StorageError, ErrorInner as StorageErrorInner,
    lock_manager::{
        KeyLockWaitInfo, LockDigest, LockManager, LockWaitToken, UpdateWaitForEvent, WaitTimeout,
        lock_wait_context::{LockWaitContextSharedState, PessimisticLockKeyCallback},
    },
    metrics::*,
    mvcc::{Error as MvccError, ErrorInner as MvccErrorInner, SharedLockUpgradeHint},
    txn::{Error as TxnError, ErrorInner as TxnErrorInner},
    types::PessimisticLockParameters,
};

// Bounded grace window that holds shared-reader admission closed after a
// pending upgrader is woken at the sole-holder boundary, preventing concurrent
// readers from overtaking the upgrader's retry while guaranteeing recovery if
// the upgrader abandons the retry.
const DEFAULT_UPGRADE_RESERVATION_DURATION_MS: u64 = 200;

// Bound per-key wait records as well as their fan-out to shared holders.
const MAX_SHARED_LOCK_WAITERS: usize = 1024;
const MAX_SHARED_LOCK_WAIT_EDGES: usize = 16 * 1024;

// A resumed entry can be requeued without new lock information. API V1 also
// permits an empty raw key, with the holder identified by its timestamp.
fn has_lock_info(info: &kvrpcpb::LockInfo) -> bool {
    info.lock_version != 0 || !info.get_shared_lock_infos().is_empty() || !info.key.is_empty()
}

fn shared_wait_capacity(holders: usize) -> usize {
    MAX_SHARED_LOCK_WAITERS.min(MAX_SHARED_LOCK_WAIT_EDGES / holders.max(1))
}

/// Represents an `AcquirePessimisticLock` request that's waiting for a lock,
/// and contains the request's parameters.
pub struct LockWaitEntry {
    pub key: Key,
    pub lock_hash: u64,
    pub parameters: PessimisticLockParameters,
    // `parameters` provides parameter for a request, but `should_not_exist` is specified key-wise.
    // Put it in a separated field.
    pub should_not_exist: bool,
    /// Whether the waiting request is acquiring a shared lock.
    pub is_shared_lock: bool,
    /// Whether this waiting request is a same-key shared-lock upgrade.
    pub is_lock_upgrade: bool,
    /// Active `(key, reservation_id)` upgrade reservations owned by this
    /// transaction at admission that must be released if this wait is rejected
    /// or terminates without retrying.
    pub upgrade_reservations: Vec<(Key, u64)>,
    pub lock_wait_token: LockWaitToken,
    pub req_states: Arc<LockWaitContextSharedState>,
    pub legacy_wake_up_index: Option<usize>,
    pub key_cb: Option<SyncWrapper<PessimisticLockKeyCallback>>,
}

impl PartialEq<Self> for LockWaitEntry {
    fn eq(&self, other: &Self) -> bool {
        self.parameters.start_ts == other.parameters.start_ts
    }
}

impl Eq for LockWaitEntry {}

impl PartialOrd<Self> for LockWaitEntry {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        // Reverse it since the priority queue is a max heap and we want to pop the
        // minimal.
        other
            .parameters
            .start_ts
            .partial_cmp(&self.parameters.start_ts)
    }
}

impl Ord for LockWaitEntry {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        // Reverse it since the priority queue is a max heap and we want to pop the
        // minimal.
        other.parameters.start_ts.cmp(&self.parameters.start_ts)
    }
}

#[derive(Clone, Copy)]
struct PendingUpgrader {
    start_ts: TimeStamp,
    token: LockWaitToken,
}

#[derive(Clone, Copy)]
struct UpgradeReservation {
    id: u64,
    start_ts: TimeStamp,
    deadline: Instant,
}

pub struct KeyLockWaitState {
    #[allow(dead_code)]
    current_lock: Arc<kvrpcpb::LockInfo>,

    /// The counter of wake up events of legacy pessimistic lock requests
    /// (`allow_lock_with_conflict == false`). When an lock wait entry is
    /// pushed to the queue, it records the current counter. The purpose
    /// is to mark the entries that needs to be woken up after delaying.
    ///
    /// Here is an example showing how it works (note that requests in
    /// the example are all in legacy mode):
    ///
    /// Let's denote a lock-wait entry by `(start_ts,
    /// legacy_wake_up_index)`. Consider there are three requests with
    /// start_ts 20, 30, 40 respectively, and they are pushed to the
    /// queue when the `KeyLockWaitState::legacy_wake_up_index` is 0. Then the
    /// `KeyLockWaitState` is:
    ///
    /// ```text
    /// legacy_wake_up_index: 0, queue: [(20, 0), (30, 0), (40, 0)]
    /// ```
    ///
    /// Then the lock on the key is released. We pops the first entry in the
    /// queue to wake it up, and then schedule a call to
    /// [`LockWaitQueues::delayed_notify_all`] after delaying for
    /// `wake_up_delay_duration`. The current state becomes:
    ///
    /// ```text
    /// legacy_wake_up_index: 1, queue: [(30, 0), (40, 0)]
    /// ````
    ///
    /// Here, if some other request arrives, one of them may successfully
    /// acquire the lock and others are pushed to the queue. the state
    /// becomes:
    ///
    /// ```text
    /// legacy_wake_up_index: 1, queue: [(30, 0), (40, 0), (50, 1), (60, 1)]
    /// ```
    ///
    /// Then `wake_up_delay_duration` is elapsed since the previous waking up.
    /// Here, we expect that the lock wait entries 30 and 40 can be woken
    /// up, since they exists when the previous waking up occurs. But we
    /// don't want to wake up later-arrived entries (50 and 60) since it
    /// introduces useless pessimistic retries to transaction 50 and 60 when
    /// they don't need to. The solution is, only wake up the entries that
    /// has `entry.legacy_wake_up_index <
    /// key_lock_wait_state.legacy_wake_up_index`. Therefore, we only wakes up
    /// entries 30 and 40 who has `legacy_wake_up_index < 1`, while 50
    /// and 60 will be left untouched.
    ///
    /// When waking up resumable requests, the mechanism above won't take
    /// effect. If a legacy request is woken up and triggered the mechanism,
    /// and there is a resumable request in the queue, `delayed_notify_all`
    /// will stop at the first resumable request it meets, pop it out, and
    /// return it from a [`DelayedNotifyAllFuture`]. See
    /// [`LockWaitQueues::pop_for_waking_up`].
    legacy_wake_up_index: usize,
    queue: KeyedPriorityQueue<
        LockWaitToken,
        Box<LockWaitEntry>,
        std::hash::BuildHasherDefault<fxhash::FxHasher>,
    >,

    /// The start_ts of the most recent waking up event.
    last_conflict_start_ts: TimeStamp,
    /// The commit_ts of the most recent waking up event.
    last_conflict_commit_ts: TimeStamp,

    /// `(id, start_time, delay_duration)`
    delayed_notify_all_state: Option<(u64, Instant, Arc<AtomicU64>)>,
    pending_upgrader: Option<PendingUpgrader>,
    upgrade_reservation: Option<UpgradeReservation>,
    upgrader_blocked_readers: HashSet<LockWaitToken>,
}

impl KeyLockWaitState {
    fn new() -> Self {
        Self {
            current_lock: Arc::new(kvrpcpb::LockInfo::default()),
            legacy_wake_up_index: 0,
            queue: KeyedPriorityQueue::default(),
            last_conflict_start_ts: TimeStamp::zero(),
            last_conflict_commit_ts: TimeStamp::zero(),
            delayed_notify_all_state: None,
            pending_upgrader: None,
            upgrade_reservation: None,
            upgrader_blocked_readers: HashSet::default(),
        }
    }

    fn is_idle(&self) -> bool {
        self.queue.is_empty() && self.upgrade_reservation.is_none()
    }

    fn has_active_upgrade_reservation(&self, now: Instant) -> bool {
        self.upgrade_reservation
            .is_some_and(|reservation| now < reservation.deadline)
    }
}

pub type DelayedNotifyAllFuture = Pin<Box<dyn Future<Output = Option<Box<LockWaitEntry>>> + Send>>;
pub type UpgradeReservationExpiryFuture = Pin<Box<dyn Future<Output = ()> + Send>>;

enum SharedWaitWakeupKind {
    Retry,
    SharedLockLost,
}

pub struct LockWaitQueueInner<L: LockManager> {
    queue_map: dashmap::DashMap<Key, KeyLockWaitState>,
    id_allocated: AtomicU64,
    entries_count: AtomicUsize,
    reservations_count: AtomicUsize,
    upgrade_reservation_duration_ms: AtomicU64,
    lock_mgr: L,
}

#[derive(Clone)]
pub struct LockWaitQueues<L: LockManager> {
    inner: Arc<LockWaitQueueInner<L>>,
}

impl<L: LockManager> LockWaitQueues<L> {
    pub fn new(lock_mgr: L) -> Self {
        Self {
            inner: Arc::new(LockWaitQueueInner {
                queue_map: dashmap::DashMap::new(),
                id_allocated: AtomicU64::new(1),
                entries_count: AtomicUsize::new(0),
                reservations_count: AtomicUsize::new(0),
                upgrade_reservation_duration_ms: AtomicU64::new(
                    DEFAULT_UPGRADE_RESERVATION_DURATION_MS,
                ),
                lock_mgr,
            }),
        }
    }

    fn set_upgrade_reservation(
        &self,
        state: &mut KeyLockWaitState,
        reservation: UpgradeReservation,
    ) {
        debug_assert!(state.pending_upgrader.is_none());
        if state.upgrade_reservation.replace(reservation).is_none() {
            self.inner.reservations_count.fetch_add(1, Ordering::SeqCst);
        }
    }

    fn clear_upgrade_reservation(
        &self,
        state: &mut KeyLockWaitState,
    ) -> Option<UpgradeReservation> {
        let prev = state.upgrade_reservation.take();
        if prev.is_some() {
            self.inner.reservations_count.fetch_sub(1, Ordering::SeqCst);
        }
        prev
    }

    fn upgrade_reservation_duration(&self, wait_timeout: Option<WaitTimeout>) -> Duration {
        let configured_ms = self
            .inner
            .upgrade_reservation_duration_ms
            .load(Ordering::Relaxed);
        let ceiling_ms = self
            .inner
            .lock_mgr
            .wait_for_lock_timeout_ms()
            .map_or(configured_ms, |limit_ms| configured_ms.min(limit_ms));
        match wait_timeout {
            Some(timeout) => timeout.into_duration_with_ceiling(ceiling_ms),
            None => Duration::from_millis(ceiling_ms),
        }
    }

    /// Enqueues a lock wait entry. The key is indicated by the `key` field of
    /// the `lock_wait_entry`. The caller also needs to provide the
    /// information of the current-holding lock.
    ///
    /// Returns whether the entry is actually inserted into the queue.
    pub fn push_lock_wait(
        &self,
        mut lock_wait_entry: Box<LockWaitEntry>,
        current_lock: impl Into<Arc<kvrpcpb::LockInfo>>,
    ) -> bool {
        let mut new_key = false;
        let current_lock = current_lock.into();
        // Declared before the DashMap guard so any replaced snapshot is always
        // dropped after releasing the shard lock on every return path.
        let mut replaced_lock = None;

        let map_entry = self.inner.queue_map.entry(lock_wait_entry.key.clone());

        // If it's not the first time the request is put into the queue, the request
        // might be canceled from outside when the entry is temporarily absent
        // in the queue. In this case, the cancellation operation is not done.
        // Do it here. For details about this corner case, see document of
        // `LockWaitContext::is_canceled` field.
        if lock_wait_entry.req_states.is_canceled() {
            self.on_push_canceled_entry(lock_wait_entry, map_entry);
            return false;
        }

        let mut key_state = map_entry.or_insert_with(|| {
            new_key = true;
            KeyLockWaitState::new()
        });
        if has_lock_info(&current_lock) {
            replaced_lock = Some(std::mem::replace(&mut key_state.current_lock, current_lock));
        }

        if lock_wait_entry.legacy_wake_up_index.is_none() {
            lock_wait_entry.legacy_wake_up_index = Some(key_state.value().legacy_wake_up_index);
        }

        // Shared-lock upgrade waits have a stricter invariant than ordinary waiters:
        // each key may have at most one active upgrader (queued or holding an
        // in-flight upgrade reservation). A later upgrader is rejected immediately
        // as DuplicateInFlight / SecondUpgrader instead of entering the ordinary
        // wait queue; otherwise it would keep its shared lock while queued behind
        // the current upgrader and create an unresolvable deadlock.
        if lock_wait_entry.is_lock_upgrade {
            let conflict = if let Some(pending_upgrader) = key_state.pending_upgrader {
                let reason = if pending_upgrader.start_ts == lock_wait_entry.parameters.start_ts {
                    kvrpcpb::LockUpgradeConflictReason::DuplicateInFlight
                } else {
                    kvrpcpb::LockUpgradeConflictReason::SecondUpgrader
                };
                Some((pending_upgrader.start_ts, reason))
            } else if let Some(reservation) = key_state.upgrade_reservation {
                if Instant::now() < reservation.deadline
                    && reservation.start_ts != lock_wait_entry.parameters.start_ts
                {
                    Some((
                        reservation.start_ts,
                        kvrpcpb::LockUpgradeConflictReason::SecondUpgrader,
                    ))
                } else {
                    None
                }
            } else {
                None
            };
            if let Some((owner_start_ts, reason)) = conflict {
                // Release the queue-map guard before invoking external callback.
                drop(key_state);

                match reason {
                    kvrpcpb::LockUpgradeConflictReason::DuplicateInFlight => {
                        LOCK_UPGRADE_CONFLICT_COUNTER_VEC.duplicate_in_flight.inc();
                    }
                    kvrpcpb::LockUpgradeConflictReason::SecondUpgrader => {
                        LOCK_UPGRADE_CONFLICT_COUNTER_VEC.second_upgrader.inc();
                        self.release_upgrade_reservations(&lock_wait_entry.upgrade_reservations);
                    }
                    _ => unreachable!(),
                }
                let cb = lock_wait_entry.key_cb.unwrap().into_inner();
                let err = StorageError::from(TxnError::from(MvccError::from(
                    MvccErrorInner::LockUpgradeConflict {
                        start_ts: lock_wait_entry.parameters.start_ts,
                        owner_start_ts,
                        key: lock_wait_entry.key.clone().into_raw().unwrap(),
                        reason,
                    },
                )));
                cb(Err(err.into()), true);
                return false;
            }
        }

        let holders = key_state.current_lock.get_shared_lock_infos().len();
        if holders != 0 || lock_wait_entry.is_shared_lock || lock_wait_entry.is_lock_upgrade {
            let capacity = shared_wait_capacity(holders);
            if key_state.queue.len() >= capacity {
                drop(key_state);
                if new_key {
                    self.inner
                        .queue_map
                        .remove_if(&lock_wait_entry.key, |_, state| state.is_idle());
                }
                self.release_upgrade_reservations(&lock_wait_entry.upgrade_reservations);
                let cb = lock_wait_entry.key_cb.unwrap().into_inner();
                cb(
                    Err(StorageError::from(StorageErrorInner::SharedLockWaitQueueFull).into()),
                    true,
                );
                return false;
            }
        }
        if lock_wait_entry.is_lock_upgrade {
            // Either the reservation belongs to this upgrader re-entering the queue
            // or the previous reservation has already expired.
            self.clear_upgrade_reservation(&mut key_state);
            debug_assert!(key_state.upgrade_reservation.is_none());
            key_state.pending_upgrader = Some(PendingUpgrader {
                start_ts: lock_wait_entry.parameters.start_ts,
                token: lock_wait_entry.lock_wait_token,
            });
        }

        key_state
            .value_mut()
            .queue
            .push(lock_wait_entry.lock_wait_token, lock_wait_entry);
        self.inner.entries_count.fetch_add(1, Ordering::SeqCst);

        let len = key_state.value_mut().queue.len();
        drop(key_state);
        drop(replaced_lock);
        LOCK_WAIT_QUEUE_ENTRIES_GAUGE_VEC.waiters.inc();
        LOCK_WAIT_QUEUE_LENGTH_HISTOGRAM.observe(len as f64);
        if new_key {
            LOCK_WAIT_QUEUE_ENTRIES_GAUGE_VEC.keys.inc()
        }
        true
    }

    // Register after LockManager::wait_for so a retry also removes its wait graph
    // entry. The upgrader or its reservation can disappear between the MVCC check
    // and registration.
    pub fn register_upgrader_blocked_reader(&self, key: &Key, token: LockWaitToken) {
        let mut retry_entries = Vec::new();
        let removed_key = self.inner.queue_map.remove_if_mut(key, |_, state| {
            if state.queue.get_priority(&token).is_none() {
                return false;
            }
            if state.pending_upgrader.is_some() {
                state.upgrader_blocked_readers.insert(token);
                return false;
            }
            if let Some(reservation) = state.upgrade_reservation {
                if Instant::now() < reservation.deadline {
                    state.upgrader_blocked_readers.insert(token);
                    return false;
                }
                self.clear_upgrade_reservation(state);
                if !state.current_lock.get_shared_lock_infos().is_empty() {
                    self.pop_upgrader_blocked_readers(state, &mut retry_entries);
                }
            }
            self.pop_wait_entries(state, std::iter::once(token), &mut retry_entries);
            state.is_idle()
        });
        if removed_key.is_some() {
            LOCK_WAIT_QUEUE_ENTRIES_GAUGE_VEC.keys.dec();
        }
        Self::finish_shared_wait_retries(retry_entries);
    }

    // Entries are already heap-boxed in `KeyLockWaitState`'s priority queue; keep
    // collecting `Box<LockWaitEntry>` directly to avoid unboxing/moving large
    // entries.
    #[allow(clippy::vec_box)]
    fn pop_wait_entries(
        &self,
        state: &mut KeyLockWaitState,
        tokens: impl IntoIterator<Item = LockWaitToken>,
        out: &mut Vec<Box<LockWaitEntry>>,
    ) {
        let mut ignored = Vec::new();
        for token in tokens {
            if let Some(entry) = self.remove_wait_entry(state, token, &mut ignored) {
                out.push(entry);
            }
        }
        debug_assert!(ignored.is_empty());
    }

    #[allow(clippy::vec_box)]
    fn pop_upgrader_blocked_readers(
        &self,
        state: &mut KeyLockWaitState,
        out: &mut Vec<Box<LockWaitEntry>>,
    ) {
        let readers = std::mem::take(&mut state.upgrader_blocked_readers);
        self.pop_wait_entries(state, readers, out);
    }

    #[allow(clippy::vec_box)]
    fn finish_shared_wait_retries(retry_entries: Vec<Box<LockWaitEntry>>) {
        for entry in retry_entries {
            Self::finish_shared_wait(entry, SharedWaitWakeupKind::Retry);
        }
    }

    fn on_dequeue(
        key_state: &mut KeyLockWaitState,
        lock_wait_token: LockWaitToken,
        readers: &mut Vec<LockWaitToken>,
    ) {
        key_state.upgrader_blocked_readers.remove(&lock_wait_token);
        if key_state
            .pending_upgrader
            .as_ref()
            .is_some_and(|pending| pending.token == lock_wait_token)
        {
            key_state.pending_upgrader = None;
            if !key_state.current_lock.get_shared_lock_infos().is_empty() {
                readers.extend(key_state.upgrader_blocked_readers.drain());
            }
        }
    }

    fn finish_shared_wait(lock_wait_entry: Box<LockWaitEntry>, wakeup_kind: SharedWaitWakeupKind) {
        let cb = lock_wait_entry.key_cb.unwrap().into_inner();
        let err = match wakeup_kind {
            SharedWaitWakeupKind::Retry => StorageError::from(TxnError::from(MvccError::from(
                MvccErrorInner::WriteConflict {
                    start_ts: lock_wait_entry.parameters.start_ts,
                    conflict_start_ts: TimeStamp::zero(),
                    conflict_commit_ts: TimeStamp::zero(),
                    key: lock_wait_entry.key.into_raw().unwrap(),
                    primary: lock_wait_entry.parameters.primary,
                    reason: kvrpcpb::WriteConflictReason::PessimisticRetry,
                },
            ))),
            SharedWaitWakeupKind::SharedLockLost => StorageError::from(TxnError::from(
                MvccError::from(MvccErrorInner::SharedLockLost {
                    start_ts: lock_wait_entry.parameters.start_ts,
                    key: lock_wait_entry.key.into_raw().unwrap(),
                }),
            )),
        };
        cb(Err(err.into()), false);
    }

    fn on_push_canceled_entry(
        &self,
        lock_wait_entry: Box<LockWaitEntry>,
        key_state: DashMapEntry<'_, Key, KeyLockWaitState, impl std::hash::BuildHasher>,
    ) {
        fail_point!("lock_wait_queue_before_canceled_error");
        let latest_lock_info = match &key_state {
            DashMapEntry::Occupied(entry) => {
                let info = &entry.get().current_lock;
                has_lock_info(info).then(|| Arc::clone(info))
            }
            DashMapEntry::Vacant(_) => None,
        };
        // Cancellation must acquire this shard lock before sending the error.
        // Release both occupied and vacant guards before waiting for it.
        drop(key_state);
        if !self.has_pending_upgrader_for(&lock_wait_entry.key, lock_wait_entry.parameters.start_ts)
        {
            self.release_upgrade_reservations(&lock_wait_entry.upgrade_reservations);
        }
        let mut err = lock_wait_entry.req_states.get_external_error();

        if let StorageError(box StorageErrorInner::Txn(TxnError(box TxnErrorInner::Mvcc(
            MvccError(box MvccErrorInner::KeyIsLocked(lock_info)),
        )))) = &mut err
        {
            // Update the error with the lock info observed before releasing the shard.
            if let Some(latest_lock_info) = latest_lock_info {
                *lock_info = Arc::unwrap_or_clone(latest_lock_info);
            }
        }

        let cb = lock_wait_entry.key_cb.unwrap().into_inner();
        cb(Err(err.into()), true);
    }

    /// Dequeues the head of the lock waiting queue of the specified key,
    /// assuming the popped entry will be woken up.
    ///
    /// If it's waking up a legacy request and the queue is not empty, a future
    /// will be returned and the caller will be responsible for executing it.
    /// The future waits until `wake_up_delay_duration` is elapsed since the
    /// most recent waking-up, and then wakes up all lock waiting entries that
    /// exists at the time when the latest waking-up happens. The future will
    /// return a `LockWaitEntry` if a resumable entry is popped out from the
    /// queue while executing, and in this case the caller will be responsible
    /// to wake it up. When the head of the queue is a shared lock wait, all
    /// consecutive shared lock waits are returned together in the vector.
    #[allow(clippy::vec_box)]
    pub fn pop_for_waking_up(
        &self,
        key: &Key,
        conflicting_start_ts: TimeStamp,
        conflicting_commit_ts: TimeStamp,
        wake_up_delay_duration_ms: u64,
    ) -> (Vec<Box<LockWaitEntry>>, Option<DelayedNotifyAllFuture>) {
        self.pop_for_waking_up_impl(
            key,
            conflicting_start_ts,
            conflicting_commit_ts,
            Some(wake_up_delay_duration_ms),
        )
    }

    #[allow(clippy::vec_box)]
    fn pop_for_waking_up_impl(
        &self,
        key: &Key,
        conflicting_start_ts: TimeStamp,
        conflicting_commit_ts: TimeStamp,
        wake_up_delay_duration_ms: Option<u64>,
    ) -> (Vec<Box<LockWaitEntry>>, Option<DelayedNotifyAllFuture>) {
        let mut popped_entries: Vec<Box<LockWaitEntry>> = Vec::new();
        let mut popped_future: Option<DelayedNotifyAllFuture> = None;
        // For statistics.
        let mut removed_waiters = 0usize;
        let mut retry_entries = Vec::new();

        // We don't want other threads insert any more entries between finding the
        // queue is empty and removing the queue from the map. Wrap the logic
        // within a call to `remove_if_mut` to avoid releasing lock during the
        // procedure.
        let removed_key = self.inner.queue_map.remove_if_mut(key, |_, v| {
            v.last_conflict_start_ts = conflicting_start_ts;
            v.last_conflict_commit_ts = conflicting_commit_ts;

            if let Some((_, lock_wait_entry)) = v.queue.pop() {
                let mut readers = Vec::new();
                removed_waiters += 1;
                Self::on_dequeue(v, lock_wait_entry.lock_wait_token, &mut readers);

                let mut group_entries = Vec::with_capacity(4);
                let mut schedule_delayed_wake_up = false;

                if !lock_wait_entry.parameters.allow_lock_with_conflict {
                    v.legacy_wake_up_index += 1;
                    schedule_delayed_wake_up = true;
                }

                let shared_group = lock_wait_entry.is_shared_lock;
                group_entries.push(lock_wait_entry);

                if shared_group {
                    while let Some((_, front)) = v.queue.peek() {
                        if !front.is_shared_lock {
                            break;
                        }
                        let (_, shared_entry) = v.queue.pop().unwrap();
                        removed_waiters += 1;
                        Self::on_dequeue(v, shared_entry.lock_wait_token, &mut readers);
                        if !shared_entry.parameters.allow_lock_with_conflict {
                            v.legacy_wake_up_index += 1;
                            schedule_delayed_wake_up = true;
                        }
                        group_entries.push(shared_entry);
                    }
                }

                self.pop_wait_entries(v, readers, &mut retry_entries);

                let notify_all_future = if schedule_delayed_wake_up {
                    match wake_up_delay_duration_ms {
                        Some(delay) if !v.queue.is_empty() => {
                            self.handle_delayed_wake_up(v, key, delay)
                        }
                        _ => None,
                    }
                } else {
                    None
                };

                popped_future = notify_all_future;
                popped_entries = group_entries;
            }

            self.inner
                .entries_count
                .fetch_sub(removed_waiters, Ordering::SeqCst);

            // Remove the queue state if no waiters or upgrade reservation remain.
            v.is_idle()
        });

        if removed_waiters != 0 {
            LOCK_WAIT_QUEUE_ENTRIES_GAUGE_VEC
                .waiters
                .sub(removed_waiters as i64);
        }
        if removed_key.is_some() {
            LOCK_WAIT_QUEUE_ENTRIES_GAUGE_VEC.keys.dec();
        }

        Self::finish_shared_wait_retries(retry_entries);
        (popped_entries, popped_future)
    }

    /// Schedule delayed waking up on the specified key.
    ///
    /// Returns a future if it's needed to spawn a new async task to do the
    /// delayed waking up. The caller should be responsible for executing
    /// it.
    fn handle_delayed_wake_up(
        &self,
        key_lock_wait_state: &mut KeyLockWaitState,
        key: &Key,
        wake_up_delay_duration_ms: u64,
    ) -> Option<DelayedNotifyAllFuture> {
        if let Some((_, start_time, delay_duration)) =
            &mut key_lock_wait_state.delayed_notify_all_state
        {
            // There's already an async task spawned for handling delayed waking up on this
            // key. Update its state to extend its delaying duration (until now
            // + wake_up_delay_duration).
            let new_delay_duration =
                (start_time.saturating_elapsed().as_millis() as u64) + wake_up_delay_duration_ms;
            delay_duration.store(new_delay_duration, Ordering::Release);
            None
        } else {
            // It's needed to spawn a new async task for performing delayed waking up on
            // this key. Return a future to let the caller execute it in a
            // proper thread pool.
            let notify_id = self.allocate_internal_id();
            let start_time = Instant::now();
            let delay_ms = Arc::new(AtomicU64::new(wake_up_delay_duration_ms));

            key_lock_wait_state.delayed_notify_all_state =
                Some((notify_id, start_time, delay_ms.clone()));
            Some(Box::pin(self.clone().async_delayed_notify_all(
                key.clone(),
                start_time,
                delay_ms,
                notify_id,
            )))
        }
    }

    fn allocate_internal_id(&self) -> u64 {
        self.inner.id_allocated.fetch_add(1, Ordering::SeqCst)
    }

    async fn async_delayed_notify_all(
        self,
        key: Key,
        start_time: Instant,
        delay_ms: Arc<AtomicU64>,
        notify_id: u64,
    ) -> Option<Box<LockWaitEntry>> {
        let mut prev_delay_ms = 0;
        // The delay duration may be extended by later waking-up events, by updating the
        // value of `delay_ms`. So we loop until we find that the elapsed
        // duration is larger than `delay_ms`.
        loop {
            let current_delay_ms = delay_ms.load(Ordering::Acquire);
            if current_delay_ms == 0 {
                // Cancelled.
                return None;
            }

            if current_delay_ms <= prev_delay_ms
                || (start_time.saturating_elapsed().as_millis() as u64) >= current_delay_ms
            {
                // Timed out.
                break;
            }

            let deadline = start_time + Duration::from_millis(current_delay_ms);

            GLOBAL_TIMER_HANDLE.delay(deadline).compat().await.unwrap();

            prev_delay_ms = current_delay_ms;
        }

        fail_point!("lock_waiting_queue_before_delayed_notify_all");

        self.delayed_notify_all(&key, notify_id)
    }

    fn delayed_notify_all(&self, key: &Key, notify_id: u64) -> Option<Box<LockWaitEntry>> {
        let mut popped_lock_wait_entries = SmallVec::<[_; 4]>::new();

        let mut woken_up_resumable_entry = None;
        let mut conflicting_start_ts = TimeStamp::zero();
        let mut conflicting_commit_ts = TimeStamp::zero();

        let mut removed_waiters = 0usize;
        let mut retry_entries = Vec::new();

        // We don't want other threads insert any more entries between finding the
        // queue is empty and removing the queue from the map. Wrap the logic
        // within a call to `remove_if_mut` to avoid releasing lock during the
        // procedure.
        let removed_key = self.inner.queue_map.remove_if_mut(key, |_, v| {
            // The KeyLockWaitState of the key might have been removed from the map and then
            // recreated. Skip.
            if v.delayed_notify_all_state
                .as_ref()
                .is_none_or(|(id, ..)| *id != notify_id)
            {
                return false;
            }

            // Clear the state which indicates the scheduled `delayed_notify_all` has
            // finished.
            v.delayed_notify_all_state = None;

            conflicting_start_ts = v.last_conflict_start_ts;
            conflicting_commit_ts = v.last_conflict_commit_ts;

            let legacy_wake_up_index = v.legacy_wake_up_index;
            let mut readers = Vec::new();

            while let Some((_, front)) = v.queue.peek() {
                if front
                    .legacy_wake_up_index
                    .is_some_and(|idx| idx >= legacy_wake_up_index)
                {
                    // This entry is added after the legacy-wakeup that issued the current
                    // delayed_notify_all operation. Keep it and other remaining items in the queue.
                    break;
                }
                let (_, lock_wait_entry) = v.queue.pop().unwrap();
                Self::on_dequeue(v, lock_wait_entry.lock_wait_token, &mut readers);
                removed_waiters += 1;
                if lock_wait_entry.parameters.allow_lock_with_conflict {
                    woken_up_resumable_entry = Some(lock_wait_entry);
                    break;
                }
                popped_lock_wait_entries.push(lock_wait_entry);
            }

            self.pop_wait_entries(v, readers, &mut retry_entries);

            self.inner
                .entries_count
                .fetch_sub(removed_waiters, Ordering::SeqCst);

            // Remove the queue state if no waiters or upgrade reservation remain.
            v.is_idle()
        });

        if removed_waiters != 0 {
            LOCK_WAIT_QUEUE_ENTRIES_GAUGE_VEC
                .waiters
                .sub(removed_waiters as i64);
        }
        if removed_key.is_some() {
            LOCK_WAIT_QUEUE_ENTRIES_GAUGE_VEC.keys.dec();
        }

        Self::finish_shared_wait_retries(retry_entries);

        // Call callbacks to cancel these entries here.
        // TODO: Perhaps we'd better make it concurrent with scheduling the new command
        // (if `woken_up_resumable_entry` is some) if there are too many.
        for lock_wait_entry in popped_lock_wait_entries {
            let lock_wait_entry = *lock_wait_entry;
            let cb = lock_wait_entry.key_cb.unwrap().into_inner();
            let e = StorageError::from(TxnError::from(MvccError::from(
                MvccErrorInner::WriteConflict {
                    start_ts: lock_wait_entry.parameters.start_ts,
                    conflict_start_ts: conflicting_start_ts,
                    conflict_commit_ts: conflicting_commit_ts,
                    key: lock_wait_entry.key.into_raw().unwrap(),
                    primary: lock_wait_entry.parameters.primary,
                    reason: kvrpcpb::WriteConflictReason::PessimisticRetry,
                },
            )));
            cb(Err(e.into()), false);
        }

        // Return the item to be woken up in resumable way.
        woken_up_resumable_entry
    }

    /// Finds a specific LockWaitEntry by key and token, and removes it from the
    /// queue. Releases any upgrade reservations owned by the removed entry
    /// before waking blocked shared-lock readers.
    /// The caller is responsible for finishing or cancelling the request to
    /// let it return the response to the client.
    pub fn remove_by_token(
        &self,
        key: &Key,
        lock_wait_token: LockWaitToken,
    ) -> Option<Box<LockWaitEntry>> {
        let mut result: Option<Box<LockWaitEntry>> = None;
        let mut retry_entries = Vec::new();
        // We don't want other threads insert any more entries between finding the
        // queue is empty and removing the queue from the map. Wrap the logic
        // within a call to `remove_if_mut` to avoid releasing lock during the
        // procedure.
        let removed_key = self.inner.queue_map.remove_if_mut(key, |_, v| {
            let mut readers = Vec::new();
            result = self.remove_wait_entry(v, lock_wait_token, &mut readers);
            self.pop_wait_entries(v, readers, &mut retry_entries);
            v.is_idle()
        });

        if removed_key.is_some() {
            LOCK_WAIT_QUEUE_ENTRIES_GAUGE_VEC.keys.dec();
        }

        if let Some(entry) = result.as_ref() {
            self.release_upgrade_reservations_collecting_retries(
                &entry.upgrade_reservations,
                &mut retry_entries,
            );
        }

        Self::finish_shared_wait_retries(retry_entries);
        result
    }

    fn remove_wait_entry(
        &self,
        state: &mut KeyLockWaitState,
        token: LockWaitToken,
        readers: &mut Vec<LockWaitToken>,
    ) -> Option<Box<LockWaitEntry>> {
        let entry = state.queue.remove(&token)?;
        self.inner.entries_count.fetch_sub(1, Ordering::SeqCst);
        LOCK_WAIT_QUEUE_ENTRIES_GAUGE_VEC.waiters.dec();
        Self::on_dequeue(state, token, readers);
        Some(entry)
    }

    pub fn has_pending_upgrader(&self, key: &Key) -> bool {
        self.inner
            .queue_map
            .get(key)
            .is_some_and(|state| state.pending_upgrader.is_some())
    }

    pub fn has_pending_upgrader_for(&self, key: &Key, start_ts: TimeStamp) -> bool {
        self.inner.queue_map.get(key).is_some_and(|state| {
            state
                .pending_upgrader
                .is_some_and(|pending| pending.start_ts == start_ts)
        })
    }

    /// Returns the ID of the current upgrade reservation on `key` if it belongs
    /// to `owner_start_ts`.
    pub fn active_upgrade_reservation_id(
        &self,
        key: &Key,
        owner_start_ts: TimeStamp,
    ) -> Option<u64> {
        if !self.has_reservations() {
            return None;
        }
        self.inner.queue_map.get(key).and_then(|state| {
            state
                .upgrade_reservation
                .filter(|reservation| reservation.start_ts == owner_start_ts)
                .map(|reservation| reservation.id)
        })
    }

    /// Returns whether new shared-lock readers on `key` should wait behind an
    /// active upgrader (either queued as `pending_upgrader` or holding a
    /// bounded retry reservation).
    pub fn blocks_shared_admission(&self, key: &Key) -> bool {
        let expired_reservation_id = {
            let Some(state) = self.inner.queue_map.get(key) else {
                return false;
            };
            if state.pending_upgrader.is_some() {
                return true;
            }
            let Some(reservation) = state.upgrade_reservation else {
                return false;
            };
            if Instant::now() < reservation.deadline {
                return true;
            }
            reservation.id
        };
        // Lazy expiry: clear an elapsed reservation before allowing admission.
        self.expire_upgrade_reservation(key, expired_reservation_id);
        self.inner.queue_map.get(key).is_some_and(|state| {
            state.pending_upgrader.is_some() || state.has_active_upgrade_reservation(Instant::now())
        })
    }

    pub fn update_lock_wait(&self, lock_info: Vec<kvrpcpb::LockInfo>) {
        let mut update_wait_for_events = vec![];
        let mut retry_entries = Vec::new();
        let mut stale_entries = Vec::new();
        let mut evicted_entries = Vec::new();
        for lock_info in lock_info {
            let key = Key::from_raw(lock_info.get_key());
            if !self.inner.queue_map.contains_key(&key) {
                continue;
            }
            let mut lock_info = Some(Arc::new(lock_info));
            let mut replaced_lock = None;
            let removed_key = self.inner.queue_map.remove_if_mut(&key, |_, key_state| {
                replaced_lock = Some(std::mem::replace(
                    &mut key_state.current_lock,
                    lock_info.take().unwrap(),
                ));
                let holders = key_state.current_lock.get_shared_lock_infos();
                if !holders.is_empty() {
                    let capacity = shared_wait_capacity(holders.len());
                    let mut readers = Vec::new();
                    if let Some(pending) = key_state.pending_upgrader.filter(|pending| {
                        !holders
                            .iter()
                            .any(|h| h.lock_version == pending.start_ts.into_inner())
                    }) {
                        if let Some(entry) =
                            self.remove_wait_entry(key_state, pending.token, &mut readers)
                        {
                            stale_entries.push(entry);
                        }
                    }
                    if let Some(reservation) = key_state.upgrade_reservation {
                        let holder_present = key_state
                            .current_lock
                            .get_shared_lock_infos()
                            .iter()
                            .any(|h| h.lock_version == reservation.start_ts.into_inner());
                        if !holder_present || Instant::now() >= reservation.deadline {
                            self.clear_upgrade_reservation(key_state);
                            if key_state.pending_upgrader.is_none() {
                                readers.extend(key_state.upgrader_blocked_readers.drain());
                            }
                        }
                    }
                    self.pop_wait_entries(key_state, readers.drain(..), &mut retry_entries);
                    if key_state.queue.len() > capacity {
                        // Keep the oldest registrations and discard excess waiters before
                        // copying the expanded blocker set into update events.
                        let mut tokens: Vec<_> =
                            key_state.queue.iter().map(|(&token, _)| token).collect();
                        tokens.sort_unstable_by_key(|t| t.0);
                        for token in &tokens[capacity..] {
                            evicted_entries.push(
                                self.remove_wait_entry(key_state, *token, &mut readers)
                                    .unwrap(),
                            );
                        }
                        self.pop_wait_entries(key_state, readers, &mut retry_entries);
                    }
                } else {
                    self.clear_upgrade_reservation(key_state);
                    key_state.upgrader_blocked_readers.clear();
                }

                if key_state.is_idle() {
                    return true;
                }

                update_wait_for_events.reserve(key_state.queue.len());
                for (&token, entry) in key_state.queue.iter() {
                    let event = UpdateWaitForEvent {
                        token,
                        start_ts: entry.parameters.start_ts,
                        is_first_lock: entry.parameters.is_first_lock,
                        wait_info: KeyLockWaitInfo {
                            key: key.clone(),
                            lock_digest: LockDigest {
                                ts: key_state.current_lock.lock_version.into(),
                                hash: entry.lock_hash,
                            },
                            lock_info: Arc::clone(&key_state.current_lock),
                            allow_lock_with_conflict: entry.parameters.allow_lock_with_conflict,
                        },
                    };
                    update_wait_for_events.push(event);
                }
                false
            });
            drop(replaced_lock);
            if removed_key.is_some() {
                LOCK_WAIT_QUEUE_ENTRIES_GAUGE_VEC.keys.dec();
            }
        }
        for entry in &stale_entries {
            self.release_upgrade_reservations_collecting_retries(
                &entry.upgrade_reservations,
                &mut retry_entries,
            );
        }
        for entry in &evicted_entries {
            self.release_upgrade_reservations_collecting_retries(
                &entry.upgrade_reservations,
                &mut retry_entries,
            );
        }
        Self::finish_shared_wait_retries(retry_entries);
        for entry in stale_entries {
            Self::finish_shared_wait(entry, SharedWaitWakeupKind::SharedLockLost);
        }
        for entry in evicted_entries {
            // This waiter was already registered. Its normal completion callback
            // removes it from the waiter manager and cleans up detector edges.
            let cb = entry.key_cb.unwrap().into_inner();
            cb(
                Err(StorageError::from(StorageErrorInner::SharedLockWaitQueueFull).into()),
                false,
            );
        }
        if !update_wait_for_events.is_empty() {
            self.inner.lock_mgr.update_wait_for(update_wait_for_events);
        }
    }

    async fn async_expire_upgrade_reservation(
        self,
        key: Key,
        reservation_id: u64,
        deadline: Instant,
    ) {
        loop {
            if Instant::now() >= deadline {
                break;
            }
            if GLOBAL_TIMER_HANDLE.delay(deadline).compat().await.is_err() {
                return;
            }
        }
        fail_point!("lock_waiting_queue_before_expire_upgrade_reservation");
        self.expire_upgrade_reservation(&key, reservation_id);
    }

    #[allow(clippy::vec_box)]
    fn take_upgrade_reservation_readers(
        &self,
        key: &Key,
        reservation_id: u64,
        retry_entries: &mut Vec<Box<LockWaitEntry>>,
    ) {
        let removed_key = self.inner.queue_map.remove_if_mut(key, |_, v| {
            if v.upgrade_reservation
                .is_none_or(|reservation| reservation.id != reservation_id)
            {
                return false;
            }
            self.clear_upgrade_reservation(v);
            if v.pending_upgrader.is_none() && !v.current_lock.get_shared_lock_infos().is_empty() {
                self.pop_upgrader_blocked_readers(v, retry_entries);
            }
            v.is_idle()
        });
        if removed_key.is_some() {
            LOCK_WAIT_QUEUE_ENTRIES_GAUGE_VEC.keys.dec();
        }
    }

    fn expire_upgrade_reservation(&self, key: &Key, reservation_id: u64) {
        let mut retry_entries = Vec::new();
        self.take_upgrade_reservation_readers(key, reservation_id, &mut retry_entries);
        Self::finish_shared_wait_retries(retry_entries);
    }

    #[allow(clippy::vec_box)]
    fn release_upgrade_reservations_collecting_retries(
        &self,
        reservations: &[(Key, u64)],
        retry_entries: &mut Vec<Box<LockWaitEntry>>,
    ) {
        if reservations.is_empty() || !self.has_reservations() {
            return;
        }
        for (key, reservation_id) in reservations {
            self.take_upgrade_reservation_readers(key, *reservation_id, retry_entries);
        }
    }

    /// Releases the exact `(key, reservation_id)` upgrade reservations captured
    /// by an upgrade attempt when that attempt finishes without replacing the
    /// shared lock with an exclusive lock (for example, `lock_only_if_exists`
    /// on an absent row or a terminal upgrade error).
    pub fn release_upgrade_reservations(&self, reservations: &[(Key, u64)]) {
        let mut retry_entries = Vec::new();
        self.release_upgrade_reservations_collecting_retries(reservations, &mut retry_entries);
        Self::finish_shared_wait_retries(retry_entries);
    }

    /// Clears any upgrade reservations on keys whose lock was physically
    /// deleted and applied to storage. When `wake_blocked_readers` is true (a
    /// physical lock deletion that did not emit a matching `ReleasedLock`, such
    /// as `FlashbackToVersion`), wakes registered blocked readers so they do
    /// not wait until timeout on a now-unlocked key.
    pub fn clear_upgrade_reservations_for_released_keys(&self, keys: &[(Key, bool)]) {
        if keys.is_empty() || !self.has_reservations() {
            return;
        }
        let mut retry_entries = Vec::new();
        for (key, wake_blocked_readers) in keys {
            let removed_key = self.inner.queue_map.remove_if_mut(key, |_, v| {
                if self.clear_upgrade_reservation(v).is_some() {
                    if *wake_blocked_readers && v.pending_upgrader.is_none() {
                        self.pop_upgrader_blocked_readers(v, &mut retry_entries);
                    } else {
                        v.upgrader_blocked_readers.clear();
                    }
                }
                v.is_idle()
            });
            if removed_key.is_some() {
                LOCK_WAIT_QUEUE_ENTRIES_GAUGE_VEC.keys.dec();
            }
        }
        Self::finish_shared_wait_retries(retry_entries);
    }

    /// Completes the current pending upgrader for each one-holder boundary
    /// hint and installs a bounded upgrade reservation for matching upgraders.
    ///
    /// The caller must hold the latch for every hinted key until its write
    /// finishes, and must spawn every returned expiry future.
    #[must_use]
    pub fn consume_shared_lock_upgrade_hints(
        &self,
        hints: Vec<SharedLockUpgradeHint>,
    ) -> Vec<UpgradeReservationExpiryFuture> {
        let mut expiry_futures: Vec<UpgradeReservationExpiryFuture> = Vec::new();
        let mut retry_entries = Vec::new();
        let mut woken_upgraders = Vec::new();
        for hint in hints {
            let removed_key = self.inner.queue_map.remove_if_mut(&hint.key, |_, v| {
                if let Some(pending) = v.pending_upgrader {
                    let Some(entry) = v.queue.remove(&pending.token) else {
                        v.pending_upgrader = None;
                        return v.is_idle();
                    };
                    self.inner.entries_count.fetch_sub(1, Ordering::SeqCst);
                    LOCK_WAIT_QUEUE_ENTRIES_GAUGE_VEC.waiters.dec();

                    if pending.start_ts == hint.sole_holder_start_ts {
                        v.upgrader_blocked_readers.remove(&pending.token);
                        v.pending_upgrader = None;
                        let duration =
                            self.upgrade_reservation_duration(entry.parameters.wait_timeout);
                        if duration.is_zero() {
                            if !v.current_lock.get_shared_lock_infos().is_empty() {
                                self.pop_upgrader_blocked_readers(v, &mut retry_entries);
                            }
                        } else {
                            let reservation_id = self.allocate_internal_id();
                            let deadline = Instant::now() + duration;
                            self.set_upgrade_reservation(
                                v,
                                UpgradeReservation {
                                    id: reservation_id,
                                    start_ts: pending.start_ts,
                                    deadline,
                                },
                            );
                            expiry_futures.push(Box::pin(
                                self.clone().async_expire_upgrade_reservation(
                                    hint.key.clone(),
                                    reservation_id,
                                    deadline,
                                ),
                            ));
                        }
                        woken_upgraders.push((entry, SharedWaitWakeupKind::Retry));
                    } else {
                        let mut readers = Vec::new();
                        Self::on_dequeue(v, pending.token, &mut readers);
                        self.pop_wait_entries(v, readers, &mut retry_entries);
                        woken_upgraders.push((entry, SharedWaitWakeupKind::SharedLockLost));
                    }
                } else if let Some(reservation) = v.upgrade_reservation {
                    if reservation.start_ts != hint.sole_holder_start_ts
                        || Instant::now() >= reservation.deadline
                    {
                        self.clear_upgrade_reservation(v);
                        self.pop_upgrader_blocked_readers(v, &mut retry_entries);
                    }
                }
                v.is_idle()
            });

            if removed_key.is_some() {
                LOCK_WAIT_QUEUE_ENTRIES_GAUGE_VEC.keys.dec();
            }
        }

        // Release earlier reservations for any stale upgraders before invoking
        // any user callbacks (including blocked-reader retries).
        for (entry, wakeup_kind) in &woken_upgraders {
            if matches!(wakeup_kind, SharedWaitWakeupKind::SharedLockLost) {
                self.release_upgrade_reservations_collecting_retries(
                    &entry.upgrade_reservations,
                    &mut retry_entries,
                );
            }
        }

        Self::finish_shared_wait_retries(retry_entries);
        for (entry, wakeup_kind) in woken_upgraders {
            Self::finish_shared_wait(entry, wakeup_kind);
        }
        expiry_futures
    }

    /// Gets the count of entries currently waiting in queues.
    ///
    /// Mind that the contents of the queues may be changed concurrently.
    pub fn entry_count(&self) -> usize {
        self.inner.entries_count.load(Ordering::SeqCst)
    }

    /// Checks whether there's nothing at all waiting in queue.
    ///
    /// Mind that the contents of the queues may be changed concurrently.
    pub fn is_empty(&self) -> bool {
        self.entry_count() == 0
    }

    /// Checks whether any key currently holds an active upgrade reservation.
    pub fn has_reservations(&self) -> bool {
        self.inner.reservations_count.load(Ordering::SeqCst) != 0
    }

    #[cfg(test)]
    pub fn set_upgrade_reservation_duration_ms(&self, duration_ms: u64) {
        self.inner
            .upgrade_reservation_duration_ms
            .store(duration_ms, Ordering::Relaxed);
    }

    #[allow(dead_code)]
    pub(super) fn get_lock_mgr(&self) -> &L {
        &self.inner.lock_mgr
    }

    #[cfg(test)]
    pub fn must_not_contain_key(&self, key: &[u8]) {
        assert!(self.inner.queue_map.get(&Key::from_raw(key)).is_none());
    }

    #[cfg(test)]
    pub fn must_have_next_entry(&self, key: &[u8], start_ts: impl Into<TimeStamp>) {
        assert_eq!(
            self.inner
                .queue_map
                .get(&Key::from_raw(key))
                .unwrap()
                .queue
                .peek()
                .unwrap()
                .1
                .parameters
                .start_ts,
            start_ts.into()
        );
    }
}

#[cfg(test)]
pub(crate) static LOCK_UPGRADE_CONFLICT_METRIC_TEST_MUTEX: std::sync::Mutex<()> =
    std::sync::Mutex::new(());

#[cfg(test)]
mod tests {
    use std::{
        sync::{
            Mutex,
            mpsc::{Receiver, RecvTimeoutError, channel},
        },
        thread,
        time::Duration,
    };

    use super::*;
    use crate::storage::{
        ErrorInner as StorageErrorInner, PessimisticLockKeyResult, PessimisticLockResults,
        StorageCallback,
        errors::SharedError,
        lock_manager::{MockLockManager, WaitTimeout, lock_wait_context::LockWaitContext},
        txn::ErrorInner as TxnErrorInner,
    };

    const LOCK_UPGRADE_CONFLICT_METRIC: &str = "tikv_lock_upgrade_conflict_total";

    fn lock_upgrade_conflict_count(reason: &str) -> f64 {
        for family in prometheus::gather() {
            if family.get_name() != LOCK_UPGRADE_CONFLICT_METRIC {
                continue;
            }
            for metric in family.get_metric() {
                let has_reason = metric
                    .get_label()
                    .iter()
                    .any(|label| label.get_name() == "reason" && label.get_value() == reason);
                if has_reason {
                    return metric.get_counter().get_value();
                }
            }
        }
        0.0
    }

    struct TestLockWaitEntryHandle {
        token: LockWaitToken,
        wake_up_rx: Receiver<Result<PessimisticLockKeyResult, SharedError>>,
        cancel_cb: Box<dyn FnOnce()>,
    }

    struct TestUpgradeWaitRequestHandle {
        request_rx:
            Receiver<crate::storage::Result<crate::storage::Result<PessimisticLockResults>>>,
        cancel_cb: Box<dyn FnOnce()>,
    }

    fn upgrade_hint(key: &[u8], sole_holder_start_ts: u64) -> SharedLockUpgradeHint {
        SharedLockUpgradeHint {
            key: Key::from_raw(key),
            sole_holder_start_ts: sole_holder_start_ts.into(),
        }
    }

    impl TestLockWaitEntryHandle {
        fn wait_for_result_timeout(
            &self,
            timeout: Duration,
        ) -> Option<Result<PessimisticLockKeyResult, SharedError>> {
            match self.wake_up_rx.recv_timeout(timeout) {
                Ok(res) => Some(res),
                Err(RecvTimeoutError::Timeout) => None,
                Err(e) => panic!(
                    "unexpected error when receiving result of a LockWaitEntry: {:?}",
                    e
                ),
            }
        }

        fn wait_for_result(self) -> Result<PessimisticLockKeyResult, SharedError> {
            self.wake_up_rx
                .recv_timeout(Duration::from_secs(10))
                .unwrap()
        }

        fn cancel(self) {
            (self.cancel_cb)();
        }
    }

    // Additionally add some helper functions to the LockWaitQueues for simplifying
    // test code.
    impl<L: LockManager> LockWaitQueues<L> {
        pub fn make_lock_info_pb(&self, key: &[u8], ts: impl Into<TimeStamp>) -> kvrpcpb::LockInfo {
            let ts = ts.into();
            let mut lock_info = kvrpcpb::LockInfo::default();
            lock_info.set_lock_version(ts.into_inner());
            lock_info.set_lock_for_update_ts(ts.into_inner());
            lock_info.set_key(key.to_owned());
            lock_info.set_primary_lock(key.to_owned());
            lock_info
        }

        fn make_mock_lock_wait_entry(
            &self,
            key: &[u8],
            start_ts: impl Into<TimeStamp>,
            lock_info_pb: kvrpcpb::LockInfo,
        ) -> (Box<LockWaitEntry>, TestLockWaitEntryHandle) {
            let start_ts = start_ts.into();
            let token = self.inner.lock_mgr.allocate_token();
            let dummy_request_cb = StorageCallback::PessimisticLock(Box::new(|_| ()));
            let dummy_ctx = LockWaitContext::new(
                Key::from_raw(key),
                self.clone(),
                token,
                dummy_request_cb,
                false,
            );

            let parameters = PessimisticLockParameters {
                pb_ctx: Default::default(),
                primary: key.to_owned(),
                start_ts,
                lock_ttl: 1000,
                for_update_ts: start_ts,
                wait_timeout: Some(WaitTimeout::Default),
                return_values: false,
                min_commit_ts: 0.into(),
                check_existence: false,
                is_first_lock: false,
                lock_only_if_exists: false,
                allow_lock_with_conflict: false,
                is_shared_lock_upgrade: false,
            };

            let key = Key::from_raw(key);
            let lock_hash = key.gen_hash();
            let (tx, rx) = channel();
            let lock_wait_entry = Box::new(LockWaitEntry {
                key,
                lock_hash,
                parameters,
                should_not_exist: false,
                is_shared_lock: false,
                is_lock_upgrade: false,
                upgrade_reservations: Vec::new(),
                lock_wait_token: token,
                req_states: dummy_ctx.get_shared_states().clone(),
                legacy_wake_up_index: None,
                key_cb: Some(SyncWrapper::new(Box::new(move |res, _| {
                    tx.send(res).unwrap()
                }))),
            });

            let cancel_callback = dummy_ctx.get_callback_for_cancellation();
            let cancel = move || {
                cancel_callback(StorageError::from(TxnError::from(MvccError::from(
                    MvccErrorInner::KeyIsLocked(lock_info_pb),
                ))))
            };

            (
                lock_wait_entry,
                TestLockWaitEntryHandle {
                    token,
                    wake_up_rx: rx,
                    cancel_cb: Box::new(cancel),
                },
            )
        }

        fn mock_lock_wait(
            &self,
            key: &[u8],
            start_ts: impl Into<TimeStamp>,
            encountered_lock_ts: impl Into<TimeStamp>,
            resumable: bool,
        ) -> TestLockWaitEntryHandle {
            self.mock_lock_wait_with_shared(key, start_ts, encountered_lock_ts, resumable, false)
        }

        fn mock_lock_wait_with_shared(
            &self,
            key: &[u8],
            start_ts: impl Into<TimeStamp>,
            encountered_lock_ts: impl Into<TimeStamp>,
            resumable: bool,
            shared: bool,
        ) -> TestLockWaitEntryHandle {
            let mut lock_info_pb = self.make_lock_info_pb(key, encountered_lock_ts);
            if shared {
                lock_info_pb.set_lock_type(kvrpcpb::Op::SharedPessimisticLock);
            }
            let (mut entry, handle) =
                self.make_mock_lock_wait_entry(key, start_ts, lock_info_pb.clone());
            entry.parameters.allow_lock_with_conflict = resumable;
            entry.is_shared_lock = shared;
            self.push_lock_wait(entry, lock_info_pb);
            handle
        }

        fn mock_upgrade_wait(
            &self,
            key: &[u8],
            start_ts: impl Into<TimeStamp>,
            encountered_lock_ts: impl Into<TimeStamp>,
        ) -> TestLockWaitEntryHandle {
            let start_ts = start_ts.into();
            let mut lock_info_pb = self.make_lock_info_pb(key, encountered_lock_ts);
            lock_info_pb.set_lock_type(kvrpcpb::Op::SharedLock);

            let mut holder = self.make_lock_info_pb(key, start_ts);
            holder.set_lock_type(kvrpcpb::Op::PessimisticLock);
            lock_info_pb.set_shared_lock_infos(vec![holder].into());

            let (mut entry, handle) =
                self.make_mock_lock_wait_entry(key, start_ts, lock_info_pb.clone());
            entry.is_lock_upgrade = true;
            self.push_lock_wait(entry, lock_info_pb);
            handle
        }

        fn mock_upgrade_wait_with_request_callback(
            &self,
            key: &[u8],
            start_ts: impl Into<TimeStamp>,
            encountered_lock_ts: impl Into<TimeStamp>,
        ) -> TestUpgradeWaitRequestHandle {
            let start_ts = start_ts.into();
            let mut lock_info_pb = self.make_lock_info_pb(key, encountered_lock_ts);
            lock_info_pb.set_lock_type(kvrpcpb::Op::SharedLock);

            let mut holder = self.make_lock_info_pb(key, start_ts);
            holder.set_lock_type(kvrpcpb::Op::PessimisticLock);
            lock_info_pb.set_shared_lock_infos(vec![holder].into());

            let token = self.inner.lock_mgr.allocate_token();
            let (request_tx, request_rx) = channel();
            let request_cb = StorageCallback::PessimisticLock(Box::new(move |res| {
                request_tx.send(res).unwrap()
            }));
            let wait_ctx =
                LockWaitContext::new(Key::from_raw(key), self.clone(), token, request_cb, false);
            let cancel_cb = wait_ctx.get_callback_for_cancellation();
            let cancel_lock_info = lock_info_pb.clone();
            let cancel = move || {
                cancel_cb(StorageError::from(TxnError::from(MvccError::from(
                    MvccErrorInner::KeyIsLocked(cancel_lock_info),
                ))))
            };
            let key = Key::from_raw(key);
            let lock_wait_entry = Box::new(LockWaitEntry {
                key: key.clone(),
                lock_hash: key.gen_hash(),
                parameters: PessimisticLockParameters {
                    pb_ctx: Default::default(),
                    primary: key.to_raw().unwrap(),
                    start_ts,
                    lock_ttl: 1000,
                    for_update_ts: start_ts,
                    wait_timeout: Some(WaitTimeout::Default),
                    return_values: false,
                    min_commit_ts: 0.into(),
                    check_existence: false,
                    is_first_lock: false,
                    lock_only_if_exists: false,
                    allow_lock_with_conflict: false,
                    is_shared_lock_upgrade: false,
                },
                should_not_exist: false,
                is_shared_lock: false,
                is_lock_upgrade: true,
                upgrade_reservations: Vec::new(),
                lock_wait_token: token,
                req_states: wait_ctx.get_shared_states().clone(),
                legacy_wake_up_index: None,
                key_cb: Some(SyncWrapper::new(wait_ctx.get_callback_for_blocked_key())),
            });
            assert!(self.push_lock_wait(lock_wait_entry, lock_info_pb));

            TestUpgradeWaitRequestHandle {
                request_rx,
                cancel_cb: Box::new(cancel),
            }
        }

        /// Pop an entry from the queue of the specified key, but do not create
        /// the future for delayed wake up. Used in tests that do not
        /// care about the delayed wake up.
        fn must_pop(
            &self,
            key: &[u8],
            conflicting_start_ts: impl Into<TimeStamp>,
            conflicting_commit_ts: impl Into<TimeStamp>,
        ) -> Box<LockWaitEntry> {
            let (mut entries, future) = self.pop_for_waking_up_impl(
                &Key::from_raw(key),
                conflicting_start_ts.into(),
                conflicting_commit_ts.into(),
                None,
            );
            assert_eq!(entries.len(), 1);
            assert!(future.is_none());
            entries.pop().unwrap()
        }

        fn must_pop_none(
            &self,
            key: &[u8],
            conflicting_start_ts: impl Into<TimeStamp>,
            conflicting_commit_ts: impl Into<TimeStamp>,
        ) {
            let (entries, future) = self.pop_for_waking_up_impl(
                &Key::from_raw(key),
                conflicting_start_ts.into(),
                conflicting_commit_ts.into(),
                Some(1),
            );
            assert!(entries.is_empty());
            assert!(future.is_none());
        }

        fn must_pop_with_delayed_notify(
            &self,
            key: &[u8],
            conflicting_start_ts: impl Into<TimeStamp>,
            conflicting_commit_ts: impl Into<TimeStamp>,
        ) -> (Box<LockWaitEntry>, DelayedNotifyAllFuture) {
            let (mut entries, future) = self.pop_for_waking_up_impl(
                &Key::from_raw(key),
                conflicting_start_ts.into(),
                conflicting_commit_ts.into(),
                Some(50),
            );
            assert_eq!(entries.len(), 1);
            (entries.pop().unwrap(), future.unwrap())
        }

        fn must_pop_with_no_delayed_notify(
            &self,
            key: &[u8],
            conflicting_start_ts: impl Into<TimeStamp>,
            conflicting_commit_ts: impl Into<TimeStamp>,
        ) -> Box<LockWaitEntry> {
            let (mut entries, future) = self.pop_for_waking_up_impl(
                &Key::from_raw(key),
                conflicting_start_ts.into(),
                conflicting_commit_ts.into(),
                Some(50),
            );
            assert_eq!(entries.len(), 1);
            assert!(future.is_none());
            entries.pop().unwrap()
        }

        fn get_delayed_notify_id(&self, key: &[u8]) -> Option<u64> {
            self.inner
                .queue_map
                .get(&Key::from_raw(key))
                .unwrap()
                .delayed_notify_all_state
                .as_ref()
                .map(|(id, ..)| *id)
        }

        fn get_queue_length_of_key(&self, key: &[u8]) -> usize {
            self.inner
                .queue_map
                .get(&Key::from_raw(key))
                .map_or(0, |v| v.queue.len())
        }

        fn pending_upgrader(&self, key: &[u8]) -> Option<PendingUpgrader> {
            self.inner
                .queue_map
                .get(&Key::from_raw(key))
                .and_then(|v| v.pending_upgrader)
        }
    }

    impl LockWaitEntry {
        fn check_key(&self, expected_key: &[u8]) -> &Self {
            assert_eq!(self.key, Key::from_raw(expected_key));
            self
        }

        fn check_shared(&self, expected: bool) -> &Self {
            assert_eq!(self.is_shared_lock, expected);
            self
        }

        fn check_start_ts(&self, expected_start_ts: impl Into<TimeStamp>) -> &Self {
            assert_eq!(self.parameters.start_ts, expected_start_ts.into());
            self
        }
    }

    fn expect_write_conflict(
        err: &StorageError,
        expect_conflict_start_ts: impl Into<TimeStamp>,
        expect_conflict_commit_ts: impl Into<TimeStamp>,
    ) {
        match &*err.0 {
            StorageErrorInner::Txn(TxnError(box TxnErrorInner::Mvcc(MvccError(
                box MvccErrorInner::WriteConflict {
                    conflict_start_ts,
                    conflict_commit_ts,
                    ..
                },
            )))) => {
                assert_eq!(*conflict_start_ts, expect_conflict_start_ts.into());
                assert_eq!(*conflict_commit_ts, expect_conflict_commit_ts.into());
            }
            e => panic!("unexpected error: {:?}", e),
        }
    }

    fn expect_lock_upgrade_conflict(
        err: &StorageError,
        expect_start_ts: impl Into<TimeStamp>,
        expect_owner_start_ts: impl Into<TimeStamp>,
        expect_key: &[u8],
        expect_reason: kvrpcpb::LockUpgradeConflictReason,
    ) {
        match &*err.0 {
            StorageErrorInner::Txn(TxnError(box TxnErrorInner::Mvcc(MvccError(
                box MvccErrorInner::LockUpgradeConflict {
                    start_ts,
                    owner_start_ts,
                    key,
                    reason,
                },
            )))) => {
                assert_eq!(*start_ts, expect_start_ts.into());
                assert_eq!(*owner_start_ts, expect_owner_start_ts.into());
                assert_eq!(key, expect_key);
                assert_eq!(*reason, expect_reason);
            }
            e => panic!("unexpected error: {:?}", e),
        }
    }

    fn expect_shared_lock_lost(
        err: &StorageError,
        expect_start_ts: impl Into<TimeStamp>,
        expect_key: &[u8],
    ) {
        match &*err.0 {
            StorageErrorInner::Txn(TxnError(box TxnErrorInner::Mvcc(MvccError(
                box MvccErrorInner::SharedLockLost { start_ts, key },
            )))) => {
                assert_eq!(*start_ts, expect_start_ts.into());
                assert_eq!(key, expect_key);
            }
            e => panic!("unexpected error: {:?}", e),
        }
    }

    #[test]
    fn test_simple_push_pop() {
        let queues = LockWaitQueues::new(MockLockManager::new());
        assert_eq!(queues.entry_count(), 0);
        assert!(queues.is_empty());

        queues.mock_lock_wait(b"k1", 10, 5, false);
        queues.mock_lock_wait(b"k2", 11, 5, false);
        assert_eq!(queues.entry_count(), 2);
        assert!(!queues.is_empty());

        queues
            .must_pop(b"k1", 5, 6)
            .check_key(b"k1")
            .check_start_ts(10);
        queues.must_pop_none(b"k1", 5, 6);
        queues.must_not_contain_key(b"k1");
        assert_eq!(queues.entry_count(), 1);
        assert!(!queues.is_empty());

        queues
            .must_pop(b"k2", 5, 6)
            .check_key(b"k2")
            .check_start_ts(11);
        queues.must_pop_none(b"k2", 5, 6);
        queues.must_not_contain_key(b"k2");
        assert_eq!(queues.entry_count(), 0);
        assert!(queues.is_empty());
    }

    #[test]
    fn test_popping_priority() {
        let queues = LockWaitQueues::new(MockLockManager::new());
        assert_eq!(queues.entry_count(), 0);

        queues.mock_lock_wait(b"k1", 10, 5, false);
        queues.mock_lock_wait(b"k1", 20, 5, false);
        queues.mock_lock_wait(b"k1", 12, 5, false);
        queues.mock_lock_wait(b"k1", 13, 5, false);
        // Duplication is possible considering network issues and RPC retrying.
        queues.mock_lock_wait(b"k1", 12, 5, false);
        assert_eq!(queues.entry_count(), 5);

        // Ordered by start_ts
        for &expected_start_ts in &[10u64, 12, 12, 13, 20] {
            queues
                .must_pop(b"k1", 5, 6)
                .check_key(b"k1")
                .check_start_ts(expected_start_ts);
        }

        queues.must_not_contain_key(b"k1");
        assert_eq!(queues.entry_count(), 0);
    }

    #[test]
    fn test_removing_by_token() {
        let queues = LockWaitQueues::new(MockLockManager::new());
        assert_eq!(queues.entry_count(), 0);

        queues.mock_lock_wait(b"k1", 10, 5, false);
        let token11 = queues.mock_lock_wait(b"k1", 11, 5, false).token;
        queues.mock_lock_wait(b"k1", 12, 5, false);
        let token13 = queues.mock_lock_wait(b"k1", 13, 5, false).token;
        queues.mock_lock_wait(b"k1", 14, 5, false);
        assert_eq!(queues.get_queue_length_of_key(b"k1"), 5);
        assert_eq!(queues.entry_count(), 5);

        queues
            .remove_by_token(&Key::from_raw(b"k1"), token11)
            .unwrap()
            .check_key(b"k1")
            .check_start_ts(11);
        queues
            .remove_by_token(&Key::from_raw(b"k1"), token13)
            .unwrap()
            .check_key(b"k1")
            .check_start_ts(13);
        assert_eq!(queues.get_queue_length_of_key(b"k1"), 3);
        assert_eq!(queues.entry_count(), 3);

        // Removing not-existing entry takes no effect.
        assert!(
            queues
                .remove_by_token(&Key::from_raw(b"k1"), token11)
                .is_none()
        );
        assert!(
            queues
                .remove_by_token(&Key::from_raw(b"k2"), token11)
                .is_none()
        );
        assert_eq!(queues.get_queue_length_of_key(b"k1"), 3);
        assert_eq!(queues.entry_count(), 3);

        queues.must_pop(b"k1", 5, 6).check_start_ts(10);
        queues.must_pop(b"k1", 5, 6).check_start_ts(12);
        queues.must_pop(b"k1", 5, 6).check_start_ts(14);
        queues.must_not_contain_key(b"k1");
        assert_eq!(queues.entry_count(), 0);
    }

    #[test]
    fn test_dropping_cancelled_entries() {
        let queues = LockWaitQueues::new(MockLockManager::new());
        assert_eq!(queues.entry_count(), 0);

        let h10 = queues.mock_lock_wait(b"k1", 10, 5, false);
        let h11 = queues.mock_lock_wait(b"k1", 11, 5, false);
        queues.mock_lock_wait(b"k1", 12, 5, false);
        let h13 = queues.mock_lock_wait(b"k1", 13, 5, false);
        queues.mock_lock_wait(b"k1", 14, 5, false);

        assert_eq!(queues.get_queue_length_of_key(b"k1"), 5);
        assert_eq!(queues.entry_count(), 5);

        h10.cancel();
        h11.cancel();
        h13.cancel();

        assert_eq!(queues.get_queue_length_of_key(b"k1"), 2);
        assert_eq!(queues.entry_count(), 2);

        for &expected_start_ts in &[12u64, 14] {
            queues
                .must_pop(b"k1", 5, 6)
                .check_start_ts(expected_start_ts);
        }
        queues.must_not_contain_key(b"k1");
        assert_eq!(queues.entry_count(), 0);
    }

    #[tokio::test]
    async fn test_delayed_notify_all() {
        let queues = LockWaitQueues::new(MockLockManager::new());
        assert_eq!(queues.entry_count(), 0);

        queues.mock_lock_wait(b"k1", 8, 5, false);

        let handles1 = vec![
            queues.mock_lock_wait(b"k1", 11, 5, false),
            queues.mock_lock_wait(b"k1", 12, 5, false),
            queues.mock_lock_wait(b"k1", 13, 5, false),
        ];

        // Current queue: [8, 11, 12, 13]
        assert_eq!(queues.entry_count(), 4);

        let (entry, delay_wake_up_future) = queues.must_pop_with_delayed_notify(b"k1", 5, 6);
        entry.check_key(b"k1").check_start_ts(8);

        // Current queue: [11*, 12*, 13*] (Items marked with * means it has
        // legacy_wake_up_index less than that in KeyLockWaitState, so it might
        // be woken up when calling delayed_notify_all).
        assert_eq!(queues.entry_count(), 3);

        let handles2 = vec![
            queues.mock_lock_wait(b"k1", 14, 5, false),
            queues.mock_lock_wait(b"k1", 15, 5, true),
            queues.mock_lock_wait(b"k1", 16, 5, false),
        ];

        // Current queue: [11*, 12*, 13*, 14, 15, 16]
        assert_eq!(queues.entry_count(), 6);

        assert!(
            handles1[0]
                .wait_for_result_timeout(Duration::from_millis(100))
                .is_none()
        );

        // Wakes up transaction 11 to 13, and cancels them.
        assert!(delay_wake_up_future.await.is_none());
        assert!(queues.get_delayed_notify_id(b"k1").is_none());
        handles1
            .into_iter()
            .for_each(|h| expect_write_conflict(&h.wait_for_result().unwrap_err().0, 5, 6));
        // 14 is not woken up.
        assert!(
            handles2[0]
                .wait_for_result_timeout(Duration::from_millis(100))
                .is_none()
        );

        // Current queue: [14, 15, 16]
        assert_eq!(queues.entry_count(), 3);

        queues.mock_lock_wait(b"k1", 9, 5, false);
        // Current queue: [9, 14, 15, 16]
        assert_eq!(queues.entry_count(), 4);

        // 9 will be woken up and delayed wake up should be scheduled. After delaying,
        // 14 to 16 should be all woken up later if they are all not resumable.
        // However since 15 is resumable, it will only wake up 14 and return 15
        // through the result of the `delay_wake_up_future`.
        let (entry, delay_wake_up_future) = queues.must_pop_with_delayed_notify(b"k1", 7, 8);
        entry.check_key(b"k1").check_start_ts(9);

        // Current queue: [14*, 15*, 16*]
        assert_eq!(queues.entry_count(), 3);

        queues.mock_lock_wait(b"k1", 17, 5, false);
        let handle18 = queues.mock_lock_wait(b"k1", 18, 5, false);

        // Current queue: [14*, 15*, 16*, 17, 18]
        assert_eq!(queues.entry_count(), 5);

        // Wakes up 14, and stops at 15 which is resumable. Then, 15 should be returned
        // and the caller should be responsible for waking it up.
        let entry15 = delay_wake_up_future.await.unwrap();
        entry15.check_key(b"k1").check_start_ts(15);

        // Current queue: [16*, 17, 18]
        assert_eq!(queues.entry_count(), 3);

        let mut it = handles2.into_iter();
        // Receive 14.
        expect_write_conflict(&it.next().unwrap().wait_for_result().unwrap_err().0, 7, 8);
        // 15 is not woken up.
        assert!(
            it.next()
                .unwrap()
                .wait_for_result_timeout(Duration::from_millis(100))
                .is_none()
        );
        // Neither did 16.
        let handle16 = it.next().unwrap();
        assert!(
            handle16
                .wait_for_result_timeout(Duration::from_millis(100))
                .is_none()
        );

        queues.must_have_next_entry(b"k1", 16);

        // Call delayed_notify_all when the key does not have
        // `delayed_notify_all_state`. This case may happen when the key is
        // removed and recreated in the map. Nothing would happen.
        assert!(queues.get_delayed_notify_id(b"k1").is_none());
        assert!(
            queues
                .delayed_notify_all(&Key::from_raw(b"k1"), 1)
                .is_none()
        );
        queues.must_have_next_entry(b"k1", 16);
        assert!(
            handle16
                .wait_for_result_timeout(Duration::from_millis(100))
                .is_none()
        );

        // Current queue: [16*, 17, 18]
        assert_eq!(queues.entry_count(), 3);

        let (entry, delayed_wake_up_future) = queues.must_pop_with_delayed_notify(b"k1", 7, 8);
        entry.check_key(b"k1").check_start_ts(16);
        queues.must_have_next_entry(b"k1", 17);
        let notify_id = queues.get_delayed_notify_id(b"k1").unwrap();
        // Call `delayed_notify_all` with a different ID. Nothing happens.
        assert!(
            queues
                .delayed_notify_all(&Key::from_raw(b"k1"), notify_id - 1)
                .is_none()
        );
        queues.must_have_next_entry(b"k1", 17);

        // Current queue: [17*, 18*]
        assert_eq!(queues.entry_count(), 2);

        // Don't need to create new future if there already exists one for the key.
        let entry = queues.must_pop_with_no_delayed_notify(b"k1", 9, 10);
        entry.check_key(b"k1").check_start_ts(17);
        queues.must_have_next_entry(b"k1", 18);

        // Current queue: [18*]
        assert_eq!(queues.entry_count(), 1);

        queues.mock_lock_wait(b"k1", 19, 5, false);
        // Current queue: [18*, 19]
        assert_eq!(queues.entry_count(), 2);
        assert!(delayed_wake_up_future.await.is_none());
        // 18 will be cancelled with ts of the latest wake-up event.
        expect_write_conflict(&handle18.wait_for_result().unwrap_err().0, 9, 10);
        // Current queue: [19]
        assert_eq!(queues.entry_count(), 1);

        // Don't need to create new future if the queue is cleared.
        let entry = queues.must_pop_with_no_delayed_notify(b"k1", 9, 10);
        entry.check_key(b"k1").check_start_ts(19);
        // Current queue: empty
        assert_eq!(queues.entry_count(), 0);
        queues.must_not_contain_key(b"k1");

        // Calls delayed_notify_all on keys that not exists (maybe deleted due to
        // completely waking up). Nothing would happen.
        assert!(
            queues
                .delayed_notify_all(&Key::from_raw(b"k1"), 1)
                .is_none()
        );
        queues.must_not_contain_key(b"k1");
        assert_eq!(queues.entry_count(), 0);
    }

    #[test]
    fn test_pop_shared_group() {
        let queues = LockWaitQueues::new(MockLockManager::new());
        assert_eq!(queues.entry_count(), 0);

        queues.mock_lock_wait_with_shared(b"k1", 10, 5, false, true);
        queues.mock_lock_wait_with_shared(b"k1", 11, 5, false, true);
        queues.mock_lock_wait_with_shared(b"k1", 12, 5, false, true);
        queues.mock_lock_wait_with_shared(b"k1", 20, 5, false, false);
        assert_eq!(queues.entry_count(), 4);

        let (entries, future) =
            queues.pop_for_waking_up_impl(&Key::from_raw(b"k1"), 5.into(), 6.into(), Some(50));
        assert_eq!(entries.len(), 3);
        let mut start_ts_set = vec![];
        for entry in &entries {
            entry.check_shared(true);
            start_ts_set.push(entry.parameters.start_ts.into_inner());
        }
        start_ts_set.sort();
        assert_eq!(start_ts_set, vec![10, 11, 12]);
        assert!(future.is_some());

        let (next_entries, next_future) =
            queues.pop_for_waking_up_impl(&Key::from_raw(b"k1"), 7.into(), 8.into(), Some(50));
        assert_eq!(next_entries.len(), 1);
        next_entries[0].check_shared(false).check_start_ts(20);
        assert!(next_future.is_none());

        queues.must_not_contain_key(b"k1");
        assert_eq!(queues.entry_count(), 0);
    }

    #[bench]
    fn bench_update_lock_wait_empty(b: &mut test::Bencher) {
        let queues = LockWaitQueues::new(MockLockManager::new());
        queues.mock_lock_wait(b"k1", 5, 6, false);

        let mut lock_info = kvrpcpb::LockInfo::default();
        let key = b"t\x00\x00\x00\x00\x00\x00\x00\x01_r\x00\x00\x00\x00\x00\x00\x00\x01";
        lock_info.set_key(key.to_vec());
        lock_info.set_primary_lock(key.to_vec());
        lock_info.set_lock_version(10);
        lock_info.set_lock_for_update_ts(10);
        let lock_info = vec![lock_info];

        b.iter(|| {
            queues.update_lock_wait(lock_info.clone());
        });
    }

    #[bench]
    fn bench_update_lock_wait_queue_len_512(b: &mut test::Bencher) {
        let queues = LockWaitQueues::new(MockLockManager::new());

        let key = b"t\x00\x00\x00\x00\x00\x00\x00\x01_r\x00\x00\x00\x00\x00\x00\x00\x01";

        for i in 0..512 {
            queues.mock_lock_wait(key, 15 + i, 10, true);
        }

        let mut lock_info = kvrpcpb::LockInfo::default();
        lock_info.set_key(key.to_vec());
        lock_info.set_primary_lock(key.to_vec());
        lock_info.set_lock_version(10);
        lock_info.set_lock_for_update_ts(10);
        let lock_info = vec![lock_info];

        b.iter(|| {
            queues.update_lock_wait(lock_info.clone());
        });
    }

    fn bench_update_lock_wait_shared_impl(
        b: &mut test::Bencher,
        holders: usize,
        waiters: usize,
        primary_len: usize,
    ) {
        let queues = LockWaitQueues::new(MockLockManager::new());
        let raw_key = b"t\x00\x00\x00\x00\x00\x00\x00\x01_r\x00\x00\x00\x00\x00\x00\x00\x01";
        let primary = vec![b'p'; primary_len];
        let mut lock_info = kvrpcpb::LockInfo::default();
        lock_info.set_lock_type(kvrpcpb::Op::SharedLock);
        lock_info.set_key(raw_key.to_vec());
        let shared: Vec<kvrpcpb::LockInfo> = (1..=(holders as u64))
            .map(|ts| {
                let mut child = kvrpcpb::LockInfo::default();
                child.set_key(raw_key.to_vec());
                child.set_primary_lock(primary.clone());
                child.set_lock_version(ts);
                child.set_lock_for_update_ts(ts);
                child.set_lock_ttl(3000);
                child.set_lock_type(kvrpcpb::Op::PessimisticLock);
                child
            })
            .collect();
        lock_info.set_shared_lock_infos(shared.into());

        let mut _handles = Vec::with_capacity(waiters);
        for i in 0..waiters {
            let (entry, handle) =
                queues.make_mock_lock_wait_entry(raw_key, 100_000 + i as u64, lock_info.clone());
            assert!(queues.push_lock_wait(entry, lock_info.clone()));
            _handles.push(handle);
        }

        b.iter(|| {
            queues.update_lock_wait(vec![lock_info.clone()]);
        });
    }

    #[bench]
    fn bench_update_lock_wait_shared_1024x16_32b(b: &mut test::Bencher) {
        bench_update_lock_wait_shared_impl(b, 1024, 16, 32);
    }

    #[bench]
    fn bench_update_lock_wait_shared_1024x16_900b(b: &mut test::Bencher) {
        bench_update_lock_wait_shared_impl(b, 1024, 16, 900);
    }

    #[test]
    fn test_shared_readers_waiting_on_an_exclusive_holder_are_bounded() {
        let queues = LockWaitQueues::new(MockLockManager::new());
        let key = b"writer";
        let blocker = queues.make_lock_info_pb(key, 1);
        let mut handles = Vec::with_capacity(MAX_SHARED_LOCK_WAITERS);
        for i in 0..MAX_SHARED_LOCK_WAITERS {
            let (mut entry, handle) =
                queues.make_mock_lock_wait_entry(key, (i + 2) as u64, blocker.clone());
            entry.is_shared_lock = true;
            assert!(queues.push_lock_wait(entry, blocker.clone()));
            handles.push(handle);
        }
        let (mut entry, rejected) =
            queues.make_mock_lock_wait_entry(key, u32::MAX as u64, blocker.clone());
        entry.is_shared_lock = true;
        assert!(!queues.push_lock_wait(entry, blocker));
        assert!(matches!(
            *rejected.wait_for_result().unwrap_err().0.0,
            StorageErrorInner::SharedLockWaitQueueFull
        ));
        assert_eq!(queues.get_queue_length_of_key(key), MAX_SHARED_LOCK_WAITERS);
    }

    #[test]
    fn test_refresh_growing_shared_holder_set_evicts_excess_waiters() {
        let queues = LockWaitQueues::new(MockLockManager::new());
        let key = b"grow";
        let mut handles = Vec::new();
        for i in 0..17 {
            handles.push(queues.mock_lock_wait(key, 2000 + i, 10, false));
        }
        let upgrade = queues.mock_upgrade_wait_with_request_callback(key, 10, 20);
        let mut info = queues.make_lock_info_pb(key, 0);
        info.set_lock_type(kvrpcpb::Op::SharedLock);
        info.set_shared_lock_infos(
            (1..=1024)
                .map(|ts| queues.make_lock_info_pb(key, ts))
                .collect(),
        );
        queues.update_lock_wait(vec![info]);
        let rejected = handles.pop().unwrap().wait_for_result().unwrap_err();
        assert!(matches!(
            *rejected.0.0,
            StorageErrorInner::SharedLockWaitQueueFull
        ));
        assert!(matches!(
            *upgrade
                .request_rx
                .recv_timeout(Duration::from_secs(1))
                .unwrap()
                .unwrap_err()
                .0,
            StorageErrorInner::SharedLockWaitQueueFull
        ));
        assert_eq!(queues.entry_count(), 16);
        assert!(!queues.has_pending_upgrader(&Key::from_raw(key)));
        for handle in handles {
            assert!(
                queues
                    .remove_by_token(&Key::from_raw(key), handle.token)
                    .is_some()
            );
        }
        assert!(queues.is_empty());
    }

    #[test]
    fn test_refresh_eviction_releases_earlier_reservations_before_reader_callbacks() {
        let queues = LockWaitQueues::new(MockLockManager::new());
        let raw_a = b"grow-evict-a";
        let raw_b = b"grow-evict-b";
        let key_a = Key::from_raw(raw_a);
        let key_b = Key::from_raw(raw_b);

        // Install reservation on A for T1 (10) with blocked reader R_A.
        let up_a = queues.mock_upgrade_wait(raw_a, 10, 20);
        let reader_a = push_upgrader_blocked_reader(&queues, raw_a, 30, &[10, 20]);
        let _ = queues.consume_shared_lock_upgrade_hints(vec![upgrade_hint(raw_a, 10)]);
        expect_write_conflict(&up_a.wait_for_result().unwrap_err().0, 0, 0);
        let res_id_a = queues
            .active_upgrade_reservation_id(&key_a, 10.into())
            .unwrap();

        // Populate B with 15 ordinary waiters, then a blocked reader R_B (slot #16,
        // kept under capacity=16) and T1's upgrader (slot #17, evicted when holders
        // expand to 1024).
        let shared_b = make_shared_lock_info_pb(&queues, raw_b, &[10, 20]);
        let mut handles = Vec::new();
        for i in 0..15 {
            handles.push(queues.mock_lock_wait(raw_b, 2000 + i, 10, false));
        }

        // Push R_B first so its token sorts before T1's upgrader and survives
        // capacity truncation, then attach T1's upgrader and register R_B behind it.
        let (mut reader_b_entry, reader_b_handle) =
            queues.make_mock_lock_wait_entry(raw_b, 40, shared_b.clone());
        reader_b_entry.is_shared_lock = true;
        let observed_a_blocked = Arc::new(Mutex::new(None));
        let observed_clone = observed_a_blocked.clone();
        let queues_clone = queues.clone();
        let key_a_clone = key_a.clone();
        let (rb_tx, rb_rx) = channel();
        reader_b_entry.key_cb = Some(SyncWrapper::new(Box::new(move |res, _| {
            *observed_clone.lock().unwrap() =
                Some(queues_clone.blocks_shared_admission(&key_a_clone));
            rb_tx.send(res).unwrap();
        })));
        assert!(queues.push_lock_wait(reader_b_entry, shared_b.clone()));

        let (mut up_b_entry, up_b) = queues.make_mock_lock_wait_entry(raw_b, 10, shared_b.clone());
        up_b_entry.is_lock_upgrade = true;
        up_b_entry.upgrade_reservations = vec![(key_a.clone(), res_id_a)];
        assert!(queues.push_lock_wait(up_b_entry, shared_b));
        queues.register_upgrader_blocked_reader(&key_b, reader_b_handle.token);

        let mut expanded = queues.make_lock_info_pb(raw_b, 0);
        expanded.set_lock_type(kvrpcpb::Op::SharedLock);
        expanded.set_shared_lock_infos(
            (1..=1024)
                .map(|ts| queues.make_lock_info_pb(raw_b, ts))
                .collect(),
        );
        queues.update_lock_wait(vec![expanded]);

        expect_write_conflict(
            &rb_rx
                .recv_timeout(Duration::from_secs(1))
                .unwrap()
                .unwrap_err()
                .0,
            0,
            0,
        );
        assert_eq!(
            *observed_a_blocked.lock().unwrap(),
            Some(false),
            "reader callback on B must observe A's reservation already cleared on refresh eviction"
        );
        assert!(matches!(
            *up_b.wait_for_result().unwrap_err().0.0,
            StorageErrorInner::SharedLockWaitQueueFull
        ));
        expect_write_conflict(&reader_a.wait_for_result().unwrap_err().0, 0, 0);
        assert!(!queues.has_reservations());
        queues.must_not_contain_key(raw_a);
        for handle in handles {
            assert!(queues.remove_by_token(&key_b, handle.token).is_some());
        }
        assert!(queues.is_empty());
    }

    #[test]
    fn test_shared_wait_capacity_rejects_only_new_waiters() {
        for (key, holders, limit) in [
            (b"hot".as_slice(), 1024, MAX_SHARED_LOCK_WAIT_EDGES / 1024),
            (b"", 1, MAX_SHARED_LOCK_WAITERS),
            (b"", 1024, MAX_SHARED_LOCK_WAIT_EDGES / 1024),
        ] {
            let queues = LockWaitQueues::new(MockLockManager::new());
            let mut wrapper = queues.make_lock_info_pb(key, 0);
            wrapper.set_lock_type(kvrpcpb::Op::SharedLock);
            wrapper.set_shared_lock_infos(
                (1..=holders)
                    .map(|ts| queues.make_lock_info_pb(key, ts))
                    .collect(),
            );
            let mut handles = Vec::new();
            for i in 0..limit {
                let (entry, handle) =
                    queues.make_mock_lock_wait_entry(key, (2000 + i) as u64, wrapper.clone());
                assert!(queues.push_lock_wait(entry, wrapper.clone()));
                handles.push(handle);
            }
            let (entry, rejected) = queues.make_mock_lock_wait_entry(key, 5000, wrapper.clone());
            assert!(!queues.push_lock_wait(entry, wrapper.clone()));
            let err = rejected.wait_for_result().unwrap_err();
            let region_error =
                crate::storage::errors::extract_region_error_from_error(&err.0).unwrap();
            assert_eq!(
                region_error.get_server_is_busy().get_reason(),
                "shared lock wait queue is full"
            );
            assert_eq!(queues.get_queue_length_of_key(key), limit);
            queues
                .remove_by_token(&Key::from_raw(key), handles.pop().unwrap().token)
                .unwrap();
            let (entry, _handle) = queues.make_mock_lock_wait_entry(key, 6000, wrapper.clone());
            assert!(queues.push_lock_wait(entry, wrapper));
            assert_eq!(queues.get_queue_length_of_key(key), limit);
        }
    }

    #[test]
    fn test_shared_lock_upgrade_second_upgrader_records_conflict_metric() {
        let _metric_guard = LOCK_UPGRADE_CONFLICT_METRIC_TEST_MUTEX
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let count_before = lock_upgrade_conflict_count("second_upgrader");
        let queues = LockWaitQueues::new(MockLockManager::new());

        let first = queues.mock_upgrade_wait(b"k-upgrade", 10, 5);
        let second = queues.mock_upgrade_wait(b"k-upgrade", 20, 5);

        assert_eq!(queues.get_queue_length_of_key(b"k-upgrade"), 1);
        let pending = queues.pending_upgrader(b"k-upgrade").unwrap();
        assert_eq!(pending.start_ts, 10.into());
        assert_eq!(pending.token, first.token);

        let err = second
            .wait_for_result_timeout(Duration::from_secs(1))
            .expect("second upgrader should not be queued")
            .unwrap_err();
        expect_lock_upgrade_conflict(
            &err.0,
            20,
            10,
            b"k-upgrade",
            kvrpcpb::LockUpgradeConflictReason::SecondUpgrader,
        );
        assert_eq!(
            lock_upgrade_conflict_count("second_upgrader"),
            count_before + 1.0
        );
        assert!(
            first
                .wait_for_result_timeout(Duration::from_millis(100))
                .is_none()
        );
    }

    #[test]
    fn test_shared_lock_upgrade_duplicate_in_flight_records_conflict_metric() {
        let _metric_guard = LOCK_UPGRADE_CONFLICT_METRIC_TEST_MUTEX
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let count_before = lock_upgrade_conflict_count("duplicate_in_flight");
        let queues = LockWaitQueues::new(MockLockManager::new());

        let first = queues.mock_upgrade_wait(b"k-duplicate", 10, 5);
        let duplicate = queues.mock_upgrade_wait(b"k-duplicate", 10, 5);

        assert_eq!(queues.get_queue_length_of_key(b"k-duplicate"), 1);
        let pending = queues.pending_upgrader(b"k-duplicate").unwrap();
        assert_eq!(pending.start_ts, 10.into());
        assert_eq!(pending.token, first.token);

        let err = duplicate
            .wait_for_result_timeout(Duration::from_secs(1))
            .expect("duplicate upgrader should not be queued")
            .unwrap_err();
        expect_lock_upgrade_conflict(
            &err.0,
            10,
            10,
            b"k-duplicate",
            kvrpcpb::LockUpgradeConflictReason::DuplicateInFlight,
        );
        assert_eq!(
            lock_upgrade_conflict_count("duplicate_in_flight"),
            count_before + 1.0
        );
        assert!(
            first
                .wait_for_result_timeout(Duration::from_millis(100))
                .is_none()
        );
    }

    #[test]
    fn test_delayed_notify_clears_pending_upgrader() {
        let queues = LockWaitQueues::new(MockLockManager::new());

        queues.mock_lock_wait(b"k-delayed-upgrader", 10, 5, false);
        let upgrader = queues.mock_upgrade_wait(b"k-delayed-upgrader", 20, 5);

        let (first, _delayed_notify) =
            queues.must_pop_with_delayed_notify(b"k-delayed-upgrader", 5, 6);
        first.check_start_ts(10);

        // This waiter is newer than the delayed batch, so it keeps the key state alive.
        queues.mock_lock_wait(b"k-delayed-upgrader", 30, 5, false);

        let notify_id = queues.get_delayed_notify_id(b"k-delayed-upgrader").unwrap();
        assert!(
            queues
                .delayed_notify_all(&Key::from_raw(b"k-delayed-upgrader"), notify_id)
                .is_none()
        );
        expect_write_conflict(&upgrader.wait_for_result().unwrap_err().0, 5, 6);

        assert!(queues.pending_upgrader(b"k-delayed-upgrader").is_none());

        let fresh_upgrader = queues.mock_upgrade_wait(b"k-delayed-upgrader", 20, 5);
        assert_eq!(queues.get_queue_length_of_key(b"k-delayed-upgrader"), 2);
        let pending = queues.pending_upgrader(b"k-delayed-upgrader").unwrap();
        assert_eq!(pending.start_ts, 20.into());
        assert_eq!(pending.token, fresh_upgrader.token);
        assert!(
            fresh_upgrader
                .wait_for_result_timeout(Duration::from_millis(100))
                .is_none()
        );
    }

    #[test]
    fn test_upgrade_hint_retries_matching_pending_upgrader() {
        let queues = LockWaitQueues::new(MockLockManager::new());
        let upgrader = queues.mock_upgrade_wait(b"k-matching-hint", 10, 5);

        let expiry_futures =
            queues.consume_shared_lock_upgrade_hints(vec![upgrade_hint(b"k-matching-hint", 10)]);
        assert_eq!(expiry_futures.len(), 1);

        let err = upgrader.wait_for_result().unwrap_err();
        expect_write_conflict(&err.0, 0, 0);
        assert!(queues.pending_upgrader(b"k-matching-hint").is_none());
        assert_eq!(queues.entry_count(), 0);
        assert!(queues.has_reservations());
        assert!(queues.blocks_shared_admission(&Key::from_raw(b"k-matching-hint")));
    }

    #[test]
    fn test_reader_registers_after_pending_upgrader_was_canceled() {
        let queues = LockWaitQueues::new(MockLockManager::new());
        let key = b"late-reader";
        let upgrade = queues.mock_upgrade_wait(key, 10, 20);
        let reader = queues.mock_lock_wait_with_shared(key, 30, 10, false, true);
        upgrade.cancel();
        queues.register_upgrader_blocked_reader(&Key::from_raw(key), reader.token);
        expect_write_conflict(&reader.wait_for_result().unwrap_err().0, 0, 0);
        assert!(queues.is_empty());
    }

    #[test]
    fn test_cancel_upgrader_wakes_registered_reader_on_empty_key() {
        let queues = LockWaitQueues::new(MockLockManager::new());
        let mut shared_info = kvrpcpb::LockInfo::default();
        shared_info.set_lock_type(kvrpcpb::Op::SharedLock);
        for ts in [10u64, 20] {
            let mut member = kvrpcpb::LockInfo::default();
            member.set_lock_version(ts);
            shared_info.mut_shared_lock_infos().push(member);
        }
        let mut upgrader_info = shared_info.clone();
        upgrader_info.set_lock_version(20);
        let (mut upgrader_entry, upgrade) =
            queues.make_mock_lock_wait_entry(b"", 10, upgrader_info.clone());
        upgrader_entry.is_lock_upgrade = true;
        queues.push_lock_wait(upgrader_entry, upgrader_info);

        let (mut reader_entry, reader) =
            queues.make_mock_lock_wait_entry(b"", 30, shared_info.clone());
        reader_entry.is_shared_lock = true;
        queues.push_lock_wait(reader_entry, shared_info);
        queues.register_upgrader_blocked_reader(&Key::from_raw(b""), reader.token);

        upgrade.cancel();
        expect_write_conflict(
            &reader
                .wait_for_result_timeout(Duration::from_secs(1))
                .expect("registered reader on empty key should wake on upgrader cancellation")
                .unwrap_err()
                .0,
            0,
            0,
        );
        assert!(queues.is_empty());
    }

    #[test]
    fn test_removed_upgrader_releases_slot_with_two_holders_left() {
        let queues = LockWaitQueues::new(MockLockManager::new());
        let key = b"three-holders";
        let old = queues.mock_upgrade_wait(key, 10, 20);
        let mut info = kvrpcpb::LockInfo::default();
        info.set_key(key.to_vec());
        info.set_lock_type(kvrpcpb::Op::SharedLock);
        for ts in [20, 30] {
            let mut member = kvrpcpb::LockInfo::default();
            member.set_lock_version(ts);
            info.mut_shared_lock_infos().push(member);
        }
        queues.update_lock_wait(vec![info]);
        expect_shared_lock_lost(&old.wait_for_result().unwrap_err().0, 10, key);
        assert!(!queues.has_pending_upgrader(&Key::from_raw(key)));
        let next = queues.mock_upgrade_wait(key, 20, 30);
        assert_eq!(queues.pending_upgrader(key).unwrap().token, next.token);
    }

    #[test]
    fn test_upgrade_hint_aborts_mismatching_pending_upgrader() {
        let queues = LockWaitQueues::new(MockLockManager::new());
        let upgrader = queues.mock_upgrade_wait(b"k-mismatching-hint", 10, 5);

        let expiry_futures =
            queues.consume_shared_lock_upgrade_hints(vec![upgrade_hint(b"k-mismatching-hint", 20)]);
        assert!(expiry_futures.is_empty());

        let err = upgrader.wait_for_result().unwrap_err();
        expect_shared_lock_lost(&err.0, 10, b"k-mismatching-hint");
        assert!(queues.pending_upgrader(b"k-mismatching-hint").is_none());
        assert_eq!(queues.entry_count(), 0);
        assert!(!queues.has_reservations());
        queues.must_not_contain_key(b"k-mismatching-hint");
    }

    #[test]
    fn test_upgrade_hints_are_idempotent_and_preserve_other_waiters() {
        let queues = LockWaitQueues::new(MockLockManager::new());
        let first = queues.mock_lock_wait(b"k-idempotent-hint", 5, 1, false);
        let upgrader = queues.mock_upgrade_wait(b"k-idempotent-hint", 10, 1);
        let last = queues.mock_lock_wait(b"k-idempotent-hint", 20, 1, false);

        let expiry_futures = queues.consume_shared_lock_upgrade_hints(vec![
            upgrade_hint(b"k-idempotent-hint", 10),
            upgrade_hint(b"k-idempotent-hint", 10),
        ]);
        assert_eq!(expiry_futures.len(), 1);

        let err = upgrader.wait_for_result().unwrap_err();
        expect_write_conflict(&err.0, 0, 0);
        assert_eq!(queues.entry_count(), 2);
        assert_eq!(
            queues
                .must_pop(b"k-idempotent-hint", 30, 40)
                .lock_wait_token,
            first.token
        );
        assert_eq!(
            queues
                .must_pop(b"k-idempotent-hint", 30, 40)
                .lock_wait_token,
            last.token
        );
    }

    #[test]
    fn test_upgrade_hint_races_with_cancellation_by_exact_token() {
        let queues = LockWaitQueues::new(MockLockManager::new());
        let TestUpgradeWaitRequestHandle {
            request_rx,
            cancel_cb,
        } = queues.mock_upgrade_wait_with_request_callback(b"k-cancel-hint", 10, 5);

        cancel_cb();
        let expiry_futures =
            queues.consume_shared_lock_upgrade_hints(vec![upgrade_hint(b"k-cancel-hint", 10)]);
        assert!(expiry_futures.is_empty());

        let err = request_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("cancellation should finish the request")
            .unwrap_err();
        assert!(matches!(
            &*err.0,
            StorageErrorInner::Txn(TxnError(box TxnErrorInner::Mvcc(MvccError(
                box MvccErrorInner::KeyIsLocked(_),
            ))))
        ));
        assert!(queues.pending_upgrader(b"k-cancel-hint").is_none());
        assert_eq!(queues.entry_count(), 0);
        assert!(queues.is_empty());
        assert!(!queues.has_reservations());

        let queues = LockWaitQueues::new(MockLockManager::new());
        let TestUpgradeWaitRequestHandle {
            request_rx,
            cancel_cb,
        } = queues.mock_upgrade_wait_with_request_callback(b"k-cancel-hint", 10, 5);

        let expiry_futures =
            queues.consume_shared_lock_upgrade_hints(vec![upgrade_hint(b"k-cancel-hint", 10)]);
        assert_eq!(expiry_futures.len(), 1);
        cancel_cb();

        let err = request_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("matching upgrade hint should finish the request")
            .unwrap_err();
        expect_write_conflict(&err, 0, 0);
        assert!(matches!(
            &*err.0,
            StorageErrorInner::Txn(TxnError(box TxnErrorInner::Mvcc(MvccError(
                box MvccErrorInner::WriteConflict {
                    reason: kvrpcpb::WriteConflictReason::PessimisticRetry,
                    ..
                },
            ))))
        ));
        assert!(queues.pending_upgrader(b"k-cancel-hint").is_none());
        assert_eq!(queues.entry_count(), 0);
        assert!(queues.is_empty());
        assert!(queues.has_reservations());
    }

    #[test]
    fn test_upgrade_hint_callback_runs_without_queue_guard() {
        let queues = LockWaitQueues::new(MockLockManager::new());
        let key = b"k-callback-hint";
        let ordinary_waiter = queues.mock_lock_wait(key, 20, 5, false);
        let mut current_lock = queues.make_lock_info_pb(key, 5);
        current_lock.set_lock_type(kvrpcpb::Op::SharedLock);
        let (mut entry, _unused_handle) =
            queues.make_mock_lock_wait_entry(key, 10, current_lock.clone());
        entry.is_lock_upgrade = true;

        let callback_queues = queues.clone();
        let (callback_tx, callback_rx) = channel();
        entry.key_cb = Some(SyncWrapper::new(Box::new(move |result, _| {
            let queue_len = callback_queues.get_queue_length_of_key(key);
            callback_tx.send((queue_len, result)).unwrap();
        })));
        assert!(queues.push_lock_wait(entry, current_lock));

        let consumer_queues = queues.clone();
        let consumer = thread::spawn(move || {
            let _ = consumer_queues.consume_shared_lock_upgrade_hints(vec![upgrade_hint(key, 10)]);
        });
        let (queue_len, result) = callback_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("callback should re-enter the same-key queue without deadlocking");
        consumer.join().unwrap();

        assert_eq!(queue_len, 1);
        expect_write_conflict(&result.unwrap_err().0, 0, 0);
        assert_eq!(
            queues.must_pop(key, 30, 40).lock_wait_token,
            ordinary_waiter.token
        );
    }

    fn make_shared_lock_info_pb(
        queues: &LockWaitQueues<MockLockManager>,
        key: &[u8],
        holders: &[u64],
    ) -> kvrpcpb::LockInfo {
        let mut info = kvrpcpb::LockInfo::default();
        info.set_key(key.to_vec());
        info.set_lock_type(kvrpcpb::Op::SharedLock);
        for &ts in holders {
            let mut member = queues.make_lock_info_pb(key, ts);
            member.set_lock_type(kvrpcpb::Op::PessimisticLock);
            info.mut_shared_lock_infos().push(member);
        }
        info
    }

    fn push_upgrader_blocked_reader(
        queues: &LockWaitQueues<MockLockManager>,
        key: &[u8],
        reader_ts: u64,
        holders: &[u64],
    ) -> TestLockWaitEntryHandle {
        let shared_info = make_shared_lock_info_pb(queues, key, holders);
        let (mut entry, handle) =
            queues.make_mock_lock_wait_entry(key, reader_ts, shared_info.clone());
        entry.is_shared_lock = true;
        assert!(queues.push_lock_wait(entry, shared_info));
        queues.register_upgrader_blocked_reader(&Key::from_raw(key), handle.token);
        handle
    }

    #[test]
    fn test_upgrade_reservation_blocks_readers_until_exclusive_update() {
        let queues = LockWaitQueues::new(MockLockManager::new());
        let raw_key = b"k-res-handoff";
        let key = Key::from_raw(raw_key);

        let upgrader = queues.mock_upgrade_wait(raw_key, 10, 20);
        let reader1 = push_upgrader_blocked_reader(&queues, raw_key, 30, &[10, 20]);

        let expiry_futures =
            queues.consume_shared_lock_upgrade_hints(vec![upgrade_hint(raw_key, 10)]);
        assert_eq!(expiry_futures.len(), 1);
        expect_write_conflict(&upgrader.wait_for_result().unwrap_err().0, 0, 0);

        // Sole-holder handoff keeps admission closed and does not wake queued readers.
        assert!(!queues.has_pending_upgrader(&key));
        assert!(queues.has_reservations());
        assert!(queues.blocks_shared_admission(&key));
        assert!(
            reader1
                .wait_for_result_timeout(Duration::from_millis(40))
                .is_none()
        );

        // A reader arriving during the reservation stays registered without
        // spin-waking.
        let reader2 = push_upgrader_blocked_reader(&queues, raw_key, 40, &[10]);
        assert!(
            reader2
                .wait_for_result_timeout(Duration::from_millis(40))
                .is_none()
        );

        // Updating the shared holder set while the owner still holds S preserves the
        // reservation.
        queues.update_lock_wait(vec![make_shared_lock_info_pb(&queues, raw_key, &[10])]);
        assert!(queues.has_reservations());
        assert!(queues.blocks_shared_admission(&key));
        assert!(
            reader1
                .wait_for_result_timeout(Duration::from_millis(20))
                .is_none()
        );
        assert!(
            reader2
                .wait_for_result_timeout(Duration::from_millis(20))
                .is_none()
        );

        // Once the upgrade writes an exclusive lock, the reservation clears and readers
        // stay queued waiting on the new exclusive lock.
        let mut excl = queues.make_lock_info_pb(raw_key, 10);
        excl.set_lock_type(kvrpcpb::Op::PessimisticLock);
        queues.update_lock_wait(vec![excl]);
        assert!(!queues.has_reservations());
        assert!(!queues.blocks_shared_admission(&key));
        assert_eq!(queues.entry_count(), 2);
        assert!(
            reader1
                .wait_for_result_timeout(Duration::from_millis(20))
                .is_none()
        );
        assert!(
            reader2
                .wait_for_result_timeout(Duration::from_millis(20))
                .is_none()
        );

        let (popped, _) = queues.pop_for_waking_up_impl(&key, 10.into(), 11.into(), None);
        assert_eq!(popped.len(), 2);
        queues.must_not_contain_key(raw_key);
        assert!(queues.is_empty());

        // Empty-queue reservation also cleans up its map entry when exclusive update
        // arrives.
        let solo_key = b"k-res-solo";
        let upgrader = queues.mock_upgrade_wait(solo_key, 10, 20);
        let _expiry = queues.consume_shared_lock_upgrade_hints(vec![upgrade_hint(solo_key, 10)]);
        expect_write_conflict(&upgrader.wait_for_result().unwrap_err().0, 0, 0);
        assert!(queues.is_empty());
        assert!(queues.has_reservations());
        let mut excl = queues.make_lock_info_pb(solo_key, 10);
        excl.set_lock_type(kvrpcpb::Op::PessimisticLock);
        queues.update_lock_wait(vec![excl]);
        assert!(!queues.has_reservations());
        queues.must_not_contain_key(solo_key);
    }

    #[tokio::test]
    async fn test_upgrade_reservation_expires_and_wakes_blocked_readers() {
        let queues = LockWaitQueues::new(MockLockManager::new());
        queues.set_upgrade_reservation_duration_ms(30);
        let raw_key = b"k-res-expire";
        let key = Key::from_raw(raw_key);

        let upgrader = queues.mock_upgrade_wait(raw_key, 10, 20);
        let reader1 = push_upgrader_blocked_reader(&queues, raw_key, 30, &[10, 20]);

        let mut expiry_futures =
            queues.consume_shared_lock_upgrade_hints(vec![upgrade_hint(raw_key, 10)]);
        assert_eq!(expiry_futures.len(), 1);
        expect_write_conflict(&upgrader.wait_for_result().unwrap_err().0, 0, 0);

        let reader2 = push_upgrader_blocked_reader(&queues, raw_key, 40, &[10]);
        assert!(queues.has_reservations());
        assert!(queues.blocks_shared_admission(&key));

        expiry_futures.pop().unwrap().await;

        expect_write_conflict(&reader1.wait_for_result().unwrap_err().0, 0, 0);
        expect_write_conflict(&reader2.wait_for_result().unwrap_err().0, 0, 0);
        assert!(!queues.has_reservations());
        assert!(!queues.blocks_shared_admission(&key));
        assert!(queues.is_empty());
        queues.must_not_contain_key(raw_key);
    }

    #[test]
    fn test_upgrade_reservation_lazy_expiry_in_admission_and_registration() {
        let queues = LockWaitQueues::new(MockLockManager::new());
        queues.set_upgrade_reservation_duration_ms(20);
        let raw_key = b"k-res-lazy";
        let key = Key::from_raw(raw_key);

        let upgrader = queues.mock_upgrade_wait(raw_key, 10, 20);
        let reader1 = push_upgrader_blocked_reader(&queues, raw_key, 30, &[10, 20]);
        let _dropped_expiry =
            queues.consume_shared_lock_upgrade_hints(vec![upgrade_hint(raw_key, 10)]);
        expect_write_conflict(&upgrader.wait_for_result().unwrap_err().0, 0, 0);

        thread::sleep(Duration::from_millis(35));
        assert!(!queues.blocks_shared_admission(&key));
        expect_write_conflict(&reader1.wait_for_result().unwrap_err().0, 0, 0);
        assert!(!queues.has_reservations());
        queues.must_not_contain_key(raw_key);

        // Also cover lazy expiry inside `register_upgrader_blocked_reader`.
        let raw_key2 = b"k-res-lazy-reg";
        let key2 = Key::from_raw(raw_key2);
        let upgrader2 = queues.mock_upgrade_wait(raw_key2, 10, 20);
        let existing_reader = push_upgrader_blocked_reader(&queues, raw_key2, 30, &[10, 20]);
        let _dropped_expiry =
            queues.consume_shared_lock_upgrade_hints(vec![upgrade_hint(raw_key2, 10)]);
        expect_write_conflict(&upgrader2.wait_for_result().unwrap_err().0, 0, 0);

        thread::sleep(Duration::from_millis(35));
        let late_reader = push_upgrader_blocked_reader(&queues, raw_key2, 40, &[10]);
        expect_write_conflict(&existing_reader.wait_for_result().unwrap_err().0, 0, 0);
        expect_write_conflict(&late_reader.wait_for_result().unwrap_err().0, 0, 0);
        assert!(!queues.has_reservations());
        assert!(!queues.blocks_shared_admission(&key2));
        queues.must_not_contain_key(raw_key2);
    }

    #[test]
    fn test_upgrade_reservation_cleared_on_holder_loss_mismatch_release_and_unlock() {
        let queues = LockWaitQueues::new(MockLockManager::new());

        // Holder lost while shared wrapper still exists.
        let k1 = b"k-res-holder-lost";
        let up1 = queues.mock_upgrade_wait(k1, 10, 20);
        let r1 = push_upgrader_blocked_reader(&queues, k1, 30, &[10, 20]);
        let _ = queues.consume_shared_lock_upgrade_hints(vec![upgrade_hint(k1, 10)]);
        expect_write_conflict(&up1.wait_for_result().unwrap_err().0, 0, 0);
        queues.update_lock_wait(vec![make_shared_lock_info_pb(&queues, k1, &[20, 40])]);
        expect_write_conflict(&r1.wait_for_result().unwrap_err().0, 0, 0);
        assert!(!queues.has_reservations());
        queues.must_not_contain_key(k1);

        // Mismatching sole-holder hint during active reservation.
        let k2 = b"k-res-mismatch-hint";
        let up2 = queues.mock_upgrade_wait(k2, 10, 20);
        let r2 = push_upgrader_blocked_reader(&queues, k2, 30, &[10, 20]);
        let _ = queues.consume_shared_lock_upgrade_hints(vec![upgrade_hint(k2, 10)]);
        expect_write_conflict(&up2.wait_for_result().unwrap_err().0, 0, 0);
        let mismatch = queues.consume_shared_lock_upgrade_hints(vec![upgrade_hint(k2, 20)]);
        assert!(mismatch.is_empty());
        expect_write_conflict(&r2.wait_for_result().unwrap_err().0, 0, 0);
        assert!(!queues.has_reservations());
        queues.must_not_contain_key(k2);

        // Explicit release checks the exact reservation ID before releasing.
        let k3 = b"k-res-release";
        let key3 = Key::from_raw(k3);
        let up3 = queues.mock_upgrade_wait(k3, 10, 20);
        let r3 = push_upgrader_blocked_reader(&queues, k3, 30, &[10, 20]);
        let _ = queues.consume_shared_lock_upgrade_hints(vec![upgrade_hint(k3, 10)]);
        expect_write_conflict(&up3.wait_for_result().unwrap_err().0, 0, 0);
        assert!(
            queues
                .active_upgrade_reservation_id(&key3, 99.into())
                .is_none()
        );
        let res_id = queues
            .active_upgrade_reservation_id(&key3, 10.into())
            .expect("reservation should be active for owner 10");
        queues.release_upgrade_reservations(&[(key3.clone(), res_id + 1)]);
        assert!(queues.has_reservations());
        assert!(queues.blocks_shared_admission(&key3));
        assert!(
            r3.wait_for_result_timeout(Duration::from_millis(20))
                .is_none()
        );
        queues.release_upgrade_reservations(&[(key3.clone(), res_id)]);
        expect_write_conflict(&r3.wait_for_result().unwrap_err().0, 0, 0);
        assert!(!queues.has_reservations());
        queues.must_not_contain_key(k3);

        // Full unlock cleanup clears idle reservation state.
        let k4 = b"k-res-unlock";
        let key4 = Key::from_raw(k4);
        let up4 = queues.mock_upgrade_wait(k4, 10, 20);
        let _ = queues.consume_shared_lock_upgrade_hints(vec![upgrade_hint(k4, 10)]);
        expect_write_conflict(&up4.wait_for_result().unwrap_err().0, 0, 0);
        assert!(queues.has_reservations());
        queues.clear_upgrade_reservations_for_released_keys(&[(key4, false)]);
        assert!(!queues.has_reservations());
        queues.must_not_contain_key(k4);
    }

    #[test]
    fn test_upgrade_reservation_rejects_second_upgrader_and_allows_same_owner_reentry() {
        let _metric_guard = LOCK_UPGRADE_CONFLICT_METRIC_TEST_MUTEX
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let queues = LockWaitQueues::new(MockLockManager::new());
        let raw_key = b"k-res-second-upgrader";
        let key = Key::from_raw(raw_key);

        let upgrader = queues.mock_upgrade_wait(raw_key, 10, 20);
        let reader = push_upgrader_blocked_reader(&queues, raw_key, 30, &[10, 20]);
        let _ = queues.consume_shared_lock_upgrade_hints(vec![upgrade_hint(raw_key, 10)]);
        expect_write_conflict(&upgrader.wait_for_result().unwrap_err().0, 0, 0);

        // Another transaction trying to upgrade while T1 holds the reservation is
        // rejected.
        let second = queues.mock_upgrade_wait(raw_key, 20, 10);
        let err = second
            .wait_for_result_timeout(Duration::from_secs(1))
            .expect("second upgrader should be rejected during reservation")
            .unwrap_err();
        expect_lock_upgrade_conflict(
            &err.0,
            20,
            10,
            raw_key,
            kvrpcpb::LockUpgradeConflictReason::SecondUpgrader,
        );
        assert!(queues.has_reservations());
        assert!(
            reader
                .wait_for_result_timeout(Duration::from_millis(20))
                .is_none()
        );

        // The reservation owner itself can re-enter pending_upgrader without waking
        // readers.
        let reentry = queues.mock_upgrade_wait(raw_key, 10, 20);
        assert!(!queues.has_reservations());
        assert_eq!(
            queues.pending_upgrader(raw_key).unwrap().token,
            reentry.token
        );
        assert!(
            reader
                .wait_for_result_timeout(Duration::from_millis(20))
                .is_none()
        );
        reentry.cancel();
        expect_write_conflict(&reader.wait_for_result().unwrap_err().0, 0, 0);
        queues.must_not_contain_key(raw_key);

        // After a reservation expires, another upgrader may claim the slot.
        queues.set_upgrade_reservation_duration_ms(20);
        let old = queues.mock_upgrade_wait(raw_key, 10, 20);
        let _ = queues.consume_shared_lock_upgrade_hints(vec![upgrade_hint(raw_key, 10)]);
        expect_write_conflict(&old.wait_for_result().unwrap_err().0, 0, 0);
        thread::sleep(Duration::from_millis(35));
        let next = queues.mock_upgrade_wait(raw_key, 20, 10);
        assert!(!queues.has_reservations());
        assert_eq!(queues.pending_upgrader(raw_key).unwrap().token, next.token);
        assert!(queues.blocks_shared_admission(&key));
    }

    #[tokio::test]
    async fn test_upgrade_reservation_empty_key_api_v1() {
        let queues = LockWaitQueues::new(MockLockManager::new());
        queues.set_upgrade_reservation_duration_ms(25);
        let key = Key::from_raw(b"");

        let shared_info = make_shared_lock_info_pb(&queues, b"", &[10, 20]);
        let (mut up_entry, upgrader) =
            queues.make_mock_lock_wait_entry(b"", 10, shared_info.clone());
        up_entry.is_lock_upgrade = true;
        assert!(queues.push_lock_wait(up_entry, shared_info));
        let reader = push_upgrader_blocked_reader(&queues, b"", 30, &[10, 20]);

        let mut expiry = queues.consume_shared_lock_upgrade_hints(vec![upgrade_hint(b"", 10)]);
        assert_eq!(expiry.len(), 1);
        expect_write_conflict(&upgrader.wait_for_result().unwrap_err().0, 0, 0);
        assert!(queues.blocks_shared_admission(&key));
        assert!(
            reader
                .wait_for_result_timeout(Duration::from_millis(10))
                .is_none()
        );

        expiry.pop().unwrap().await;
        expect_write_conflict(&reader.wait_for_result().unwrap_err().0, 0, 0);
        assert!(!queues.has_reservations());
        queues.must_not_contain_key(b"");
    }

    #[test]
    fn test_unnotified_physical_unlock_clears_reservation_and_wakes_blocked_readers() {
        let queues = LockWaitQueues::new(MockLockManager::new());

        // An unnotified physical CF_LOCK deletion (e.g. FlashbackToVersion with an
        // empty released_locks list) must wake readers blocked behind the reservation.
        let raw_key = b"k-flashback-unlock";
        let key = Key::from_raw(raw_key);
        let upgrader = queues.mock_upgrade_wait(raw_key, 10, 20);
        assert!(queues.has_pending_upgrader_for(&key, 10.into()));
        assert!(!queues.has_pending_upgrader_for(&key, 20.into()));
        let reader = push_upgrader_blocked_reader(&queues, raw_key, 30, &[10, 20]);
        let _expiry = queues.consume_shared_lock_upgrade_hints(vec![upgrade_hint(raw_key, 10)]);
        expect_write_conflict(&upgrader.wait_for_result().unwrap_err().0, 0, 0);
        assert!(queues.has_reservations());

        queues.clear_upgrade_reservations_for_released_keys(&[(key.clone(), true)]);
        expect_write_conflict(&reader.wait_for_result().unwrap_err().0, 0, 0);
        assert!(!queues.has_reservations());
        assert!(!queues.blocks_shared_admission(&key));
        queues.must_not_contain_key(raw_key);

        // When released_locks already handled wakeup (wake_blocked_readers = false),
        // remaining waiters stay queued without premature retry.
        let raw_key2 = b"k-notified-unlock";
        let key2 = Key::from_raw(raw_key2);
        let upgrader2 = queues.mock_upgrade_wait(raw_key2, 10, 20);
        let reader2 = push_upgrader_blocked_reader(&queues, raw_key2, 30, &[10, 20]);
        let _expiry2 = queues.consume_shared_lock_upgrade_hints(vec![upgrade_hint(raw_key2, 10)]);
        expect_write_conflict(&upgrader2.wait_for_result().unwrap_err().0, 0, 0);

        queues.clear_upgrade_reservations_for_released_keys(&[(key2.clone(), false)]);
        assert!(!queues.has_reservations());
        assert!(!queues.blocks_shared_admission(&key2));
        assert!(
            reader2
                .wait_for_result_timeout(Duration::from_millis(20))
                .is_none()
        );
        assert_eq!(queues.entry_count(), 1);
    }

    #[tokio::test]
    async fn test_upgrade_reservation_respects_lock_manager_timeout_ceiling() {
        let lock_mgr = MockLockManager::new();
        lock_mgr.set_wait_for_lock_timeout_ms(20);
        let queues = LockWaitQueues::new(lock_mgr);
        // Default reservation duration is 200ms, above the 20ms server ceiling.
        for (raw_key, timeout) in [
            (b"k-ceiling-default".as_slice(), Some(WaitTimeout::Default)),
            (
                b"k-ceiling-explicit".as_slice(),
                Some(WaitTimeout::Millis(500)),
            ),
        ] {
            let key = Key::from_raw(raw_key);
            let shared_info = make_shared_lock_info_pb(&queues, raw_key, &[10, 20]);
            let (mut up_entry, upgrader) =
                queues.make_mock_lock_wait_entry(raw_key, 10, shared_info.clone());
            up_entry.is_lock_upgrade = true;
            up_entry.parameters.wait_timeout = timeout;
            assert!(queues.push_lock_wait(up_entry, shared_info));
            let reader = push_upgrader_blocked_reader(&queues, raw_key, 30, &[10, 20]);

            let start = Instant::now();
            let mut expiry =
                queues.consume_shared_lock_upgrade_hints(vec![upgrade_hint(raw_key, 10)]);
            assert_eq!(expiry.len(), 1);
            expect_write_conflict(&upgrader.wait_for_result().unwrap_err().0, 0, 0);

            expiry.pop().unwrap().await;
            assert!(
                start.elapsed() < Duration::from_millis(150),
                "reservation should be capped by the 20ms lock-manager ceiling, elapsed={:?}",
                start.elapsed()
            );
            expect_write_conflict(&reader.wait_for_result().unwrap_err().0, 0, 0);
            assert!(!queues.blocks_shared_admission(&key));
            queues.must_not_contain_key(raw_key);
        }

        // Millis(0) skips installing a reservation and wakes blocked readers
        // immediately.
        let raw_key = b"k-zero-timeout";
        let shared_info = make_shared_lock_info_pb(&queues, raw_key, &[10, 20]);
        let (mut up_entry, upgrader) =
            queues.make_mock_lock_wait_entry(raw_key, 10, shared_info.clone());
        up_entry.is_lock_upgrade = true;
        up_entry.parameters.wait_timeout = Some(WaitTimeout::Millis(0));
        assert!(queues.push_lock_wait(up_entry, shared_info));
        let reader = push_upgrader_blocked_reader(&queues, raw_key, 30, &[10, 20]);

        let expiry = queues.consume_shared_lock_upgrade_hints(vec![upgrade_hint(raw_key, 10)]);
        assert!(expiry.is_empty());
        expect_write_conflict(&upgrader.wait_for_result().unwrap_err().0, 0, 0);
        expect_write_conflict(&reader.wait_for_result().unwrap_err().0, 0, 0);
        assert!(!queues.has_reservations());
        queues.must_not_contain_key(raw_key);
    }

    #[test]
    fn test_stale_cancel_does_not_clear_newer_same_owner_reservation() {
        let queues = LockWaitQueues::new(MockLockManager::new());
        queues.set_upgrade_reservation_duration_ms(20);
        let raw_a = b"k-stale-id-a";
        let raw_b = b"k-stale-id-b";
        let key_a = Key::from_raw(raw_a);
        let key_b = Key::from_raw(raw_b);

        // Install reservation #1 on A for T1 (10).
        let up_a1 = queues.mock_upgrade_wait(raw_a, 10, 20);
        let _ = queues.consume_shared_lock_upgrade_hints(vec![upgrade_hint(raw_a, 10)]);
        expect_write_conflict(&up_a1.wait_for_result().unwrap_err().0, 0, 0);
        let res_id_1 = queues
            .active_upgrade_reservation_id(&key_a, 10.into())
            .unwrap();

        // Admit B's upgrade wait carrying (A, res_id_1).
        let shared_b = make_shared_lock_info_pb(&queues, raw_b, &[10, 20]);
        let (mut entry_b, up_b) = queues.make_mock_lock_wait_entry(raw_b, 10, shared_b.clone());
        entry_b.is_lock_upgrade = true;
        entry_b.upgrade_reservations = vec![(key_a.clone(), res_id_1)];
        assert!(queues.push_lock_wait(entry_b, shared_b));

        // Let reservation #1 on A expire, then install a fresh reservation #2 for T1.
        thread::sleep(Duration::from_millis(35));
        assert!(!queues.blocks_shared_admission(&key_a));
        queues.set_upgrade_reservation_duration_ms(500);
        let up_a2 = queues.mock_upgrade_wait(raw_a, 10, 30);
        let reader_a = push_upgrader_blocked_reader(&queues, raw_a, 40, &[10, 30]);
        let _ = queues.consume_shared_lock_upgrade_hints(vec![upgrade_hint(raw_a, 10)]);
        expect_write_conflict(&up_a2.wait_for_result().unwrap_err().0, 0, 0);
        let res_id_2 = queues
            .active_upgrade_reservation_id(&key_a, 10.into())
            .unwrap();
        assert_ne!(res_id_1, res_id_2);

        // Canceling the stale wait on B must NOT clear reservation #2 on A.
        assert!(queues.remove_by_token(&key_b, up_b.token).is_some());
        assert_eq!(
            queues.active_upgrade_reservation_id(&key_a, 10.into()),
            Some(res_id_2)
        );
        assert!(queues.blocks_shared_admission(&key_a));
        assert!(
            reader_a
                .wait_for_result_timeout(Duration::from_millis(20))
                .is_none()
        );

        // Releasing reservation #2 clears A and wakes its blocked reader.
        queues.release_upgrade_reservations(&[(key_a.clone(), res_id_2)]);
        expect_write_conflict(&reader_a.wait_for_result().unwrap_err().0, 0, 0);
        assert!(!queues.has_reservations());
        queues.must_not_contain_key(raw_a);
        queues.must_not_contain_key(raw_b);
    }

    #[test]
    fn test_blocked_reader_callbacks_observe_released_reservations_on_cancel_refresh_and_hint() {
        enum Termination {
            Cancel,
            RefreshSharedLockLost,
            HintSharedLockLost,
        }

        for (idx, mode) in [
            Termination::Cancel,
            Termination::RefreshSharedLockLost,
            Termination::HintSharedLockLost,
        ]
        .into_iter()
        .enumerate()
        {
            let queues = LockWaitQueues::new(MockLockManager::new());
            let raw_a = format!("k-cb-order-a-{}", idx).into_bytes();
            let raw_b = format!("k-cb-order-b-{}", idx).into_bytes();
            let key_a = Key::from_raw(&raw_a);
            let key_b = Key::from_raw(&raw_b);

            // Install reservation on A for T1 (10) with blocked reader R_A.
            let up_a = queues.mock_upgrade_wait(&raw_a, 10, 20);
            let reader_a = push_upgrader_blocked_reader(&queues, &raw_a, 30, &[10, 20]);
            let _ = queues.consume_shared_lock_upgrade_hints(vec![upgrade_hint(&raw_a, 10)]);
            expect_write_conflict(&up_a.wait_for_result().unwrap_err().0, 0, 0);
            let res_id_a = queues
                .active_upgrade_reservation_id(&key_a, 10.into())
                .unwrap();

            // Admit B's upgrade wait carrying (A, res_id_a).
            let shared_b = make_shared_lock_info_pb(&queues, &raw_b, &[10, 20]);
            let (mut entry_b, up_b) =
                queues.make_mock_lock_wait_entry(&raw_b, 10, shared_b.clone());
            entry_b.is_lock_upgrade = true;
            entry_b.upgrade_reservations = vec![(key_a.clone(), res_id_a)];
            assert!(queues.push_lock_wait(entry_b, shared_b.clone()));

            // Register blocked reader R_B on B whose callback synchronously inspects A.
            let (mut reader_b_entry, reader_b_handle) =
                queues.make_mock_lock_wait_entry(&raw_b, 40, shared_b.clone());
            reader_b_entry.is_shared_lock = true;
            let observed_a_blocked = Arc::new(Mutex::new(None));
            let observed_clone = observed_a_blocked.clone();
            let queues_clone = queues.clone();
            let key_a_clone = key_a.clone();
            let (rb_tx, rb_rx) = channel();
            reader_b_entry.key_cb = Some(SyncWrapper::new(Box::new(move |res, _| {
                *observed_clone.lock().unwrap() =
                    Some(queues_clone.blocks_shared_admission(&key_a_clone));
                rb_tx.send(res).unwrap();
            })));
            assert!(queues.push_lock_wait(reader_b_entry, shared_b));
            queues.register_upgrader_blocked_reader(&key_b, reader_b_handle.token);

            match mode {
                Termination::Cancel => {
                    assert!(queues.remove_by_token(&key_b, up_b.token).is_some());
                }
                Termination::RefreshSharedLockLost => {
                    queues.update_lock_wait(vec![make_shared_lock_info_pb(
                        &queues,
                        &raw_b,
                        &[20, 50],
                    )]);
                    assert!(matches!(
                        *up_b.wait_for_result().unwrap_err().0,
                        StorageError(box StorageErrorInner::Txn(TxnError(
                            box TxnErrorInner::Mvcc(MvccError(
                                box MvccErrorInner::SharedLockLost { .. },
                            )),
                        )))
                    ));
                }
                Termination::HintSharedLockLost => {
                    let expiry =
                        queues.consume_shared_lock_upgrade_hints(vec![upgrade_hint(&raw_b, 20)]);
                    assert!(expiry.is_empty());
                    assert!(matches!(
                        *up_b.wait_for_result().unwrap_err().0,
                        StorageError(box StorageErrorInner::Txn(TxnError(
                            box TxnErrorInner::Mvcc(MvccError(
                                box MvccErrorInner::SharedLockLost { .. },
                            )),
                        )))
                    ));
                }
            }

            expect_write_conflict(
                &rb_rx
                    .recv_timeout(Duration::from_secs(1))
                    .unwrap()
                    .unwrap_err()
                    .0,
                0,
                0,
            );
            assert_eq!(
                *observed_a_blocked.lock().unwrap(),
                Some(false),
                "reader callback on B must observe A's reservation already cleared"
            );
            expect_write_conflict(&reader_a.wait_for_result().unwrap_err().0, 0, 0);
            assert!(!queues.has_reservations());
            queues.must_not_contain_key(&raw_a);
            queues.must_not_contain_key(&raw_b);
        }
    }
}
