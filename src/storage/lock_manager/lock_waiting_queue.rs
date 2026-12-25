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
use tikv_util::{Either, time::InstantExt, timer::GLOBAL_TIMER_HANDLE};
use txn_types::{Key, TimeStamp};

use crate::storage::{
    Error as StorageError, ErrorInner as StorageErrorInner,
    lock_manager::{
        KeyLockWaitInfo, LockDigest, LockManager, LockWaitToken, UpdateWaitForEvent, WaitTimeout,
        lock_wait_context::{LockWaitContextSharedState, PessimisticLockKeyCallback},
    },
    metrics::*,
    mvcc::{Error as MvccError, ErrorInner as MvccErrorInner, LockWaitUpdate},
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
    current_lock: kvrpcpb::LockInfo,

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
    // Ordinary exclusive requests only. Upgraders have their own slot.
    exclusive_waiters: usize,
    pending_upgrader: Option<PendingUpgrader>,
    upgrade_reservation: Option<UpgradeReservation>,
    admission_blocked_readers: HashSet<LockWaitToken>,
}

impl KeyLockWaitState {
    fn new() -> Self {
        Self {
            current_lock: kvrpcpb::LockInfo::default(),
            legacy_wake_up_index: 0,
            queue: KeyedPriorityQueue::default(),
            last_conflict_start_ts: TimeStamp::zero(),
            last_conflict_commit_ts: TimeStamp::zero(),
            delayed_notify_all_state: None,
            exclusive_waiters: 0,
            pending_upgrader: None,
            upgrade_reservation: None,
            admission_blocked_readers: HashSet::default(),
        }
    }

    fn is_idle(&self) -> bool {
        // Both kinds of writers and all registered readers belong to the queue.
        debug_assert!(self.exclusive_waiters <= self.queue.len());
        self.queue.is_empty() && self.upgrade_reservation.is_none()
    }

    fn blocks_shared_admission(&self, now: Instant) -> bool {
        self.exclusive_waiters != 0
            || self.pending_upgrader.is_some()
            || self.has_active_upgrade_reservation(now)
    }

    fn has_active_upgrade_reservation(&self, now: Instant) -> bool {
        self.upgrade_reservation
            .is_some_and(|reservation| now < reservation.deadline)
    }
}

pub type DelayedNotifyAllFuture = Pin<Box<dyn Future<Output = Option<Box<LockWaitEntry>>> + Send>>;
pub type UpgradeReservationExpiryFuture = Pin<Box<dyn Future<Output = ()> + Send>>;

pub(crate) enum SharedWaitWakeupKind {
    Retry,
    RetryBeforeEnqueue,
    SharedLockLost,
}

pub struct LockWaitQueueInner<L: LockManager> {
    queue_map: dashmap::DashMap<Key, KeyLockWaitState>,
    id_allocated: AtomicU64,
    entries_count: AtomicUsize,
    exclusive_waiters_count: AtomicUsize,
    pending_upgraders_count: AtomicUsize,
    reservations_count: AtomicUsize,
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
                exclusive_waiters_count: AtomicUsize::new(0),
                pending_upgraders_count: AtomicUsize::new(0),
                reservations_count: AtomicUsize::new(0),
                lock_mgr,
            }),
        }
    }

    fn set_pending_upgrader(&self, state: &mut KeyLockWaitState, pending: PendingUpgrader) {
        if state.pending_upgrader.replace(pending).is_none() {
            self.inner
                .pending_upgraders_count
                .fetch_add(1, Ordering::SeqCst);
        }
    }

    fn clear_pending_upgrader(&self, state: &mut KeyLockWaitState) -> Option<PendingUpgrader> {
        let prev = state.pending_upgrader.take();
        if prev.is_some() {
            self.inner
                .pending_upgraders_count
                .fetch_sub(1, Ordering::SeqCst);
        }
        prev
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
        match wait_timeout {
            Some(timeout) => {
                timeout.into_duration_with_ceiling(DEFAULT_UPGRADE_RESERVATION_DURATION_MS)
            }
            None => Duration::from_millis(DEFAULT_UPGRADE_RESERVATION_DURATION_MS),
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
        current_lock: kvrpcpb::LockInfo,
    ) -> bool {
        let mut new_key = false;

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
            LOCK_WAIT_QUEUE_ENTRIES_GAUGE_VEC.keys.inc();
            KeyLockWaitState::new()
        });
        if has_lock_info(&current_lock) {
            key_state.current_lock = current_lock;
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
        if lock_wait_entry.parameters.is_shared_lock_upgrade {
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
        let shared_wait = holders != 0
            || lock_wait_entry.is_shared_lock
            || lock_wait_entry.parameters.is_shared_lock_upgrade;
        if shared_wait && key_state.queue.len() >= shared_wait_capacity(holders) {
            drop(key_state);
            if new_key
                && self
                    .inner
                    .queue_map
                    .remove_if(&lock_wait_entry.key, |_, state| state.is_idle())
                    .is_some()
            {
                LOCK_WAIT_QUEUE_ENTRIES_GAUGE_VEC.keys.dec();
            }
            let cb = lock_wait_entry.key_cb.unwrap().into_inner();
            cb(
                Err(StorageError::from(StorageErrorInner::SharedLockWaitQueueFull).into()),
                true,
            );
            return false;
        }
        if lock_wait_entry.parameters.is_shared_lock_upgrade {
            // Either the reservation belongs to this upgrader re-entering the queue
            // or the previous reservation has already expired.
            self.clear_upgrade_reservation(&mut key_state);
            debug_assert!(key_state.upgrade_reservation.is_none());
            self.set_pending_upgrader(
                &mut key_state,
                PendingUpgrader {
                    start_ts: lock_wait_entry.parameters.start_ts,
                    token: lock_wait_entry.lock_wait_token,
                },
            );
        } else if !lock_wait_entry.is_shared_lock {
            key_state.exclusive_waiters += 1;
            self.inner
                .exclusive_waiters_count
                .fetch_add(1, Ordering::SeqCst);
        }

        key_state
            .value_mut()
            .queue
            .push(lock_wait_entry.lock_wait_token, lock_wait_entry);
        self.inner.entries_count.fetch_add(1, Ordering::SeqCst);

        let len = key_state.value_mut().queue.len();
        drop(key_state);
        LOCK_WAIT_QUEUE_ENTRIES_GAUGE_VEC.waiters.inc();
        LOCK_WAIT_QUEUE_LENGTH_HISTOGRAM.observe(len as f64);
        true
    }

    // Register after LockManager::wait_for so a retry removes the wait graph entry
    // even if the last writer left while the wait was being published.
    pub fn register_admission_blocked_reader(&self, key: &Key, token: LockWaitToken) {
        let mut retry_entries = Vec::new();
        let removed_key = self.inner.queue_map.remove_if_mut(key, |_, state| {
            if state.queue.get_priority(&token).is_none() {
                return false;
            }
            state.admission_blocked_readers.insert(token);
            if state.blocks_shared_admission(Instant::now()) {
                return false;
            }
            self.clear_upgrade_reservation(state);
            self.pop_admission_blocked_readers(state, &mut retry_entries);
            state.is_idle()
        });
        if removed_key.is_some() {
            LOCK_WAIT_QUEUE_ENTRIES_GAUGE_VEC.keys.dec();
        }
        Self::finish_shared_wait_retries(retry_entries);
    }

    #[allow(clippy::vec_box)]
    fn retry_readers_if_open(
        &self,
        state: &mut KeyLockWaitState,
        out: &mut Vec<Box<LockWaitEntry>>,
    ) {
        if !state.admission_blocked_readers.is_empty()
            && !state.current_lock.get_shared_lock_infos().is_empty()
            && !state.blocks_shared_admission(Instant::now())
        {
            self.pop_admission_blocked_readers(state, out);
        }
    }

    #[allow(clippy::vec_box)]
    fn pop_admission_blocked_readers(
        &self,
        state: &mut KeyLockWaitState,
        out: &mut Vec<Box<LockWaitEntry>>,
    ) {
        let readers = std::mem::take(&mut state.admission_blocked_readers);
        for token in readers {
            out.push(self.remove_wait_entry(state, token).unwrap());
        }
    }

    #[allow(clippy::vec_box)]
    fn finish_shared_wait_retries(retry_entries: Vec<Box<LockWaitEntry>>) {
        for entry in retry_entries {
            Self::finish_shared_wait(entry, SharedWaitWakeupKind::Retry);
        }
    }

    fn on_dequeue(&self, state: &mut KeyLockWaitState, entry: &LockWaitEntry) {
        if entry.is_shared_lock {
            state
                .admission_blocked_readers
                .remove(&entry.lock_wait_token);
        } else if entry.parameters.is_shared_lock_upgrade {
            self.clear_pending_upgrader(state);
        } else {
            state.exclusive_waiters -= 1;
            self.inner
                .exclusive_waiters_count
                .fetch_sub(1, Ordering::SeqCst);
        }
    }

    pub(crate) fn finish_shared_wait(
        lock_wait_entry: Box<LockWaitEntry>,
        wakeup_kind: SharedWaitWakeupKind,
    ) {
        let cb = lock_wait_entry.key_cb.unwrap().into_inner();
        let err = match wakeup_kind {
            SharedWaitWakeupKind::Retry | SharedWaitWakeupKind::RetryBeforeEnqueue => {
                StorageError::from(TxnError::from(MvccError::from(
                    MvccErrorInner::WriteConflict {
                        start_ts: lock_wait_entry.parameters.start_ts,
                        conflict_start_ts: TimeStamp::zero(),
                        conflict_commit_ts: TimeStamp::zero(),
                        key: lock_wait_entry.key.into_raw().unwrap(),
                        primary: lock_wait_entry.parameters.primary,
                        reason: kvrpcpb::WriteConflictReason::PessimisticRetry,
                    },
                )))
            }
            SharedWaitWakeupKind::SharedLockLost => StorageError::from(TxnError::from(
                MvccError::from(MvccErrorInner::SharedLockLost {
                    start_ts: lock_wait_entry.parameters.start_ts,
                    key: lock_wait_entry.key.into_raw().unwrap(),
                }),
            )),
        };
        cb(
            Err(err.into()),
            matches!(wakeup_kind, SharedWaitWakeupKind::RetryBeforeEnqueue),
        );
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
                has_lock_info(info).then(|| info.clone())
            }
            DashMapEntry::Vacant(_) => None,
        };
        // Cancellation must acquire this shard lock before sending the error.
        // Release both occupied and vacant guards before waiting for it.
        drop(key_state);
        let mut err = lock_wait_entry.req_states.get_external_error();

        if let StorageError(box StorageErrorInner::Txn(TxnError(box TxnErrorInner::Mvcc(
            MvccError(box MvccErrorInner::KeyIsLocked(lock_info)),
        )))) = &mut err
        {
            // Update the error with the lock info observed before releasing the shard.
            if let Some(latest_lock_info) = latest_lock_info {
                *lock_info = latest_lock_info;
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

        // We don't want other threads insert any more entries between finding the
        // queue is empty and removing the queue from the map. Wrap the logic
        // within a call to `remove_if_mut` to avoid releasing lock during the
        // procedure.
        let removed_key = self.inner.queue_map.remove_if_mut(key, |_, v| {
            v.last_conflict_start_ts = conflicting_start_ts;
            v.last_conflict_commit_ts = conflicting_commit_ts;

            if let Some((_, lock_wait_entry)) = v.queue.pop() {
                // Only the blocker is gone. Keep registrations for queued readers
                // in case a new shared lock forms before the delayed wake-up.
                v.current_lock = Default::default();
                removed_waiters += 1;
                self.on_dequeue(v, &lock_wait_entry);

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
                        self.on_dequeue(v, &shared_entry);
                        if !shared_entry.parameters.allow_lock_with_conflict {
                            v.legacy_wake_up_index += 1;
                            schedule_delayed_wake_up = true;
                        }
                        group_entries.push(shared_entry);
                    }
                }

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
        let mut retry_entries = Vec::new();

        let mut woken_up_resumable_entry = None;
        let mut conflicting_start_ts = TimeStamp::zero();
        let mut conflicting_commit_ts = TimeStamp::zero();

        let mut removed_waiters = 0usize;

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

            // The heap orders by start_ts. A later arrival can precede an
            // eligible waiter. Temporarily set it aside without dequeuing it.
            let mut skipped = Vec::new();
            while let Some((token, lock_wait_entry)) = v.queue.pop() {
                if lock_wait_entry
                    .legacy_wake_up_index
                    .is_some_and(|idx| idx >= legacy_wake_up_index)
                {
                    skipped.push((token, lock_wait_entry));
                    continue;
                }
                self.on_dequeue(v, &lock_wait_entry);
                removed_waiters += 1;
                if lock_wait_entry.parameters.allow_lock_with_conflict {
                    woken_up_resumable_entry = Some(lock_wait_entry);
                    break;
                }
                popped_lock_wait_entries.push(lock_wait_entry);
            }

            for (token, entry) in skipped {
                v.queue.push(token, entry);
            }
            self.retry_readers_if_open(v, &mut retry_entries);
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

        Self::finish_shared_wait_retries(retry_entries);
        // Return the item to be woken up in resumable way.
        woken_up_resumable_entry
    }

    /// Finds a specific LockWaitEntry by key and token, and removes it from the
    /// queue. The caller is responsible for finishing or cancelling the request
    /// to let it return the response to the client.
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
            result = self.remove_wait_entry(v, lock_wait_token);
            self.retry_readers_if_open(v, &mut retry_entries);
            v.is_idle()
        });

        if removed_key.is_some() {
            LOCK_WAIT_QUEUE_ENTRIES_GAUGE_VEC.keys.dec();
        }

        Self::finish_shared_wait_retries(retry_entries);
        result
    }

    fn remove_wait_entry(
        &self,
        state: &mut KeyLockWaitState,
        token: LockWaitToken,
    ) -> Option<Box<LockWaitEntry>> {
        let entry = state.queue.remove(&token)?;
        self.inner.entries_count.fetch_sub(1, Ordering::SeqCst);
        LOCK_WAIT_QUEUE_ENTRIES_GAUGE_VEC.waiters.dec();
        self.on_dequeue(state, &entry);
        Some(entry)
    }

    /// Queued writers, upgraders and bounded upgrade retries close admission.
    pub fn blocks_shared_admission(&self, key: &Key) -> bool {
        if self.inner.exclusive_waiters_count.load(Ordering::SeqCst) == 0
            && !self.has_upgrade_state()
        {
            return false;
        }
        let expired_reservation_id = {
            let Some(state) = self.inner.queue_map.get(key) else {
                return false;
            };
            if state.blocks_shared_admission(Instant::now()) {
                return true;
            }
            let Some(reservation) = state.upgrade_reservation else {
                return false;
            };
            reservation.id
        };
        // Lazy expiry: clear an elapsed reservation before allowing admission.
        self.expire_upgrade_reservation(key, expired_reservation_id);
        self.inner
            .queue_map
            .get(key)
            .is_some_and(|state| state.blocks_shared_admission(Instant::now()))
    }

    /// Refreshes queued lock wait state from newly applied locks. When a shared
    /// lock shrinks to a single holder matching a `pending_upgrader`, wakes the
    /// upgrader and installs a bounded `UpgradeReservation`, returning any
    /// expiry futures for the caller to spawn.
    #[must_use]
    pub fn update_lock_wait(
        &self,
        updates: Vec<impl Into<LockWaitUpdate>>,
    ) -> Vec<UpgradeReservationExpiryFuture> {
        let mut update_wait_for_events = vec![];
        let mut retry_entries = Vec::new();
        let mut stale_entries = Vec::new();
        let mut expiry_futures: Vec<UpgradeReservationExpiryFuture> = Vec::new();
        let mut evicted_entries = Vec::new();
        for update in updates {
            let LockWaitUpdate { key, lock } = update.into();
            // The key latch prevents new waiters. Cancellation can still remove
            // the queue, so recheck under the shard lock after building the info.
            if !self.inner.queue_map.contains_key(&key) {
                continue;
            }
            fail_point!("lock_wait_queue_before_refresh");
            let raw_key = key.to_raw().unwrap();
            let shrink_only = matches!(&lock, Either::Right(shared) if shared.is_shrink_only());
            let mut lock_info = Some(match lock {
                Either::Left(mut info) => {
                    info.set_key(raw_key);
                    info
                }
                Either::Right(shared) => shared.into_lock_info(raw_key),
            });
            let removed_key = self.inner.queue_map.remove_if_mut(&key, |_, key_state| {
                key_state.current_lock = lock_info.take().unwrap();
                let holders = key_state.current_lock.get_shared_lock_infos().len();
                if holders != 0 {
                    // Readers queued behind an exclusive lock are now waiting only
                    // for admission. A legacy shrink-only wrapper must drain first.
                    if !shrink_only {
                        key_state.admission_blocked_readers.extend(
                            key_state.queue.iter().filter_map(|(&token, entry)| {
                                entry.is_shared_lock.then_some(token)
                            }),
                        );
                    }
                    let capacity = shared_wait_capacity(holders);
                    let holder_present = |ts: TimeStamp| {
                        key_state
                            .current_lock
                            .get_shared_lock_infos()
                            .iter()
                            .any(|holder| holder.lock_version == ts.into_inner())
                    };
                    if let Some(pending) = key_state.pending_upgrader {
                        if !holder_present(pending.start_ts) {
                            if let Some(entry) = self.remove_wait_entry(key_state, pending.token) {
                                stale_entries.push(entry);
                            }
                        } else if holders == 1 {
                            if let Some(entry) = self.remove_wait_entry(key_state, pending.token) {
                                let duration = self
                                    .upgrade_reservation_duration(entry.parameters.wait_timeout);
                                if !duration.is_zero() {
                                    let reservation_id = self.allocate_internal_id();
                                    let deadline = Instant::now() + duration;
                                    self.set_upgrade_reservation(
                                        key_state,
                                        UpgradeReservation {
                                            id: reservation_id,
                                            start_ts: pending.start_ts,
                                            deadline,
                                        },
                                    );
                                    expiry_futures.push(Box::pin(
                                        self.clone().async_expire_upgrade_reservation(
                                            key.clone(),
                                            reservation_id,
                                            deadline,
                                        ),
                                    ));
                                }
                                retry_entries.push(entry);
                            }
                        }
                    } else if let Some(reservation) = key_state.upgrade_reservation {
                        if !holder_present(reservation.start_ts)
                            || Instant::now() >= reservation.deadline
                        {
                            self.clear_upgrade_reservation(key_state);
                        }
                    }
                    self.retry_readers_if_open(key_state, &mut retry_entries);
                    if key_state.queue.len() > capacity {
                        // Keep the oldest registrations and discard excess waiters before
                        // copying the expanded blocker set into update events.
                        let mut tokens: Vec<_> =
                            key_state.queue.iter().map(|(&token, _)| token).collect();
                        tokens.sort_unstable_by_key(|t| t.0);
                        for token in &tokens[capacity..] {
                            evicted_entries
                                .push(self.remove_wait_entry(key_state, *token).unwrap());
                        }
                        self.retry_readers_if_open(key_state, &mut retry_entries);
                    }
                } else {
                    self.clear_upgrade_reservation(key_state);
                    if let Some(pending) = key_state.pending_upgrader {
                        if let Some(entry) = self.remove_wait_entry(key_state, pending.token) {
                            if pending.start_ts == key_state.current_lock.lock_version.into() {
                                retry_entries.push(entry);
                            } else {
                                stale_entries.push(entry);
                            }
                        }
                    }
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
                            lock_info: key_state.current_lock.clone(),
                            allow_lock_with_conflict: entry.parameters.allow_lock_with_conflict,
                        },
                    };
                    update_wait_for_events.push(event);
                }
                false
            });
            if removed_key.is_some() {
                LOCK_WAIT_QUEUE_ENTRIES_GAUGE_VEC.keys.dec();
            }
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
        expiry_futures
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

    fn release_upgrade_reservation_if<F>(&self, key: &Key, pred: F)
    where
        F: FnOnce(&UpgradeReservation) -> bool,
    {
        if !self.has_reservations() {
            return;
        }
        let mut retry_entries = Vec::new();
        let removed_key = self.inner.queue_map.remove_if_mut(key, |_, v| {
            let Some(reservation) = v.upgrade_reservation.as_ref() else {
                return false;
            };
            if !pred(reservation) {
                return false;
            }
            self.clear_upgrade_reservation(v);
            debug_assert!(v.pending_upgrader.is_none());
            self.retry_readers_if_open(v, &mut retry_entries);
            v.is_idle()
        });
        if removed_key.is_some() {
            LOCK_WAIT_QUEUE_ENTRIES_GAUGE_VEC.keys.dec();
        }
        Self::finish_shared_wait_retries(retry_entries);
    }

    fn expire_upgrade_reservation(&self, key: &Key, reservation_id: u64) {
        self.release_upgrade_reservation_if(key, |reservation| reservation.id == reservation_id);
    }

    /// Releases an active upgrade reservation on `key` if it is owned by
    /// `owner` (for example, when an upgrade attempt finishes without replacing
    /// the shared lock or fails synchronously).
    pub fn release_upgrade_reservation_if_owner(&self, key: &Key, owner: TimeStamp) {
        self.release_upgrade_reservation_if(key, |reservation| reservation.start_ts == owner);
    }

    /// Clears upgrade reservations and evicts any stale `pending_upgrader` on
    /// keys whose lock was physically deleted and applied to storage. When
    /// `wake_blocked_readers` is true (a physical lock deletion without a
    /// matching `ReleasedLock`, such as `FlashbackToVersion`), wakes registered
    /// blocked readers so they do not wait until timeout on a now-unlocked key.
    pub fn clear_admission_state_for_released_keys(&self, keys: &[(Key, bool)]) {
        if keys.is_empty() || !self.has_admission_state() {
            return;
        }
        let mut retry_entries = Vec::new();
        let mut stale_entries = Vec::new();
        for (key, wake_blocked_readers) in keys {
            let removed_key = self.inner.queue_map.remove_if_mut(key, |_, v| {
                v.current_lock = Default::default();
                self.clear_upgrade_reservation(v);
                if *wake_blocked_readers {
                    self.pop_admission_blocked_readers(v, &mut retry_entries);
                }
                if let Some(pending) = v.pending_upgrader {
                    if let Some(entry) = self.remove_wait_entry(v, pending.token) {
                        stale_entries.push(entry);
                    }
                }
                v.is_idle()
            });
            if removed_key.is_some() {
                LOCK_WAIT_QUEUE_ENTRIES_GAUGE_VEC.keys.dec();
            }
        }
        Self::finish_shared_wait_retries(retry_entries);
        for entry in stale_entries {
            Self::finish_shared_wait(entry, SharedWaitWakeupKind::SharedLockLost);
        }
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

    pub(crate) fn has_admission_state(&self) -> bool {
        // Registered readers can outlive every writer. Only a reservation
        // can require cleanup without a queue entry.
        !self.is_empty() || self.has_reservations()
    }

    /// Check without expiring reservations or waking readers before apply.
    pub(crate) fn needs_admission_cleanup(&self, key: &Key) -> bool {
        self.inner.queue_map.get(key).is_some_and(|state| {
            state.pending_upgrader.is_some()
                || state.upgrade_reservation.is_some()
                || !state.admission_blocked_readers.is_empty()
        })
    }

    /// Checks whether any key currently tracks a pending upgrader or an active
    /// upgrade reservation.
    pub fn has_upgrade_state(&self) -> bool {
        self.has_reservations() || self.inner.pending_upgraders_count.load(Ordering::SeqCst) != 0
    }

    #[cfg(test)]
    pub fn expire_reservation_for_test(&self, key: &Key) {
        if let Some(mut state) = self.inner.queue_map.get_mut(key) {
            if let Some(reservation) = state.upgrade_reservation.as_mut() {
                reservation.deadline = Instant::now() - Duration::from_secs(1);
            }
        }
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
pub(crate) mod tests {
    use std::{
        sync::mpsc::{Receiver, RecvTimeoutError, TryRecvError, channel},
        thread,
        time::Duration,
    };

    use super::*;
    use crate::storage::{
        ErrorInner as StorageErrorInner, PessimisticLockKeyResult, StorageCallback,
        errors::SharedError,
        lock_manager::{MockLockManager, WaitTimeout, lock_wait_context::LockWaitContext},
        txn::ErrorInner as TxnErrorInner,
    };

    impl From<kvrpcpb::LockInfo> for LockWaitUpdate {
        fn from(info: kvrpcpb::LockInfo) -> Self {
            Self {
                key: Key::from_raw(info.get_key()),
                lock: Either::Left(info),
            }
        }
    }

    pub(crate) struct TestLockWaitEntryHandle {
        token: LockWaitToken,
        pub(crate) wake_up_rx: Receiver<Result<PessimisticLockKeyResult, SharedError>>,
        cancel_cb: Box<dyn FnOnce()>,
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
                expected_commit_ts: None,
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
            let encountered_lock_ts = encountered_lock_ts.into();
            let mut lock_info_pb = kvrpcpb::LockInfo::default();
            lock_info_pb.set_key(key.to_vec());
            lock_info_pb.set_lock_type(kvrpcpb::Op::SharedLock);
            for ts in [start_ts, encountered_lock_ts] {
                let mut holder = self.make_lock_info_pb(key, ts);
                holder.set_lock_type(kvrpcpb::Op::PessimisticLock);
                lock_info_pb.mut_shared_lock_infos().push(holder);
            }

            let (mut entry, handle) =
                self.make_mock_lock_wait_entry(key, start_ts, lock_info_pb.clone());
            entry.parameters.is_shared_lock_upgrade = true;
            self.push_lock_wait(entry, lock_info_pb);
            handle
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

    pub(crate) fn expect_write_conflict(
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
        let lock_info = vec![LockWaitUpdate::from(lock_info)];

        b.iter(|| {
            let _ = queues.update_lock_wait(lock_info.clone());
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
        let lock_info = vec![LockWaitUpdate::from(lock_info)];

        b.iter(|| {
            let _ = queues.update_lock_wait(lock_info.clone());
        });
    }

    #[test]
    fn test_shared_wait_rejection_removes_idle_key() {
        let queues = LockWaitQueues::new(MockLockManager::new());
        // A pre-existing wrapper can exceed the entire edge budget by itself.
        let holders: Vec<_> = (1..=MAX_SHARED_LOCK_WAIT_EDGES as u64 + 1).collect();
        let info = make_shared_lock_info_pb(&queues, b"k", &holders);
        let (entry, handle) = queues.make_mock_lock_wait_entry(b"k", 20000, info.clone());
        assert!(!queues.push_lock_wait(entry, info));
        let err = handle.wait_for_result().unwrap_err().0;
        assert!(matches!(*err.0, StorageErrorInner::SharedLockWaitQueueFull));
        let region = crate::storage::errors::extract_region_error_from_error(&err).unwrap();
        assert_eq!(
            region.get_server_is_busy().get_reason(),
            "shared lock wait queue is full"
        );
        queues.must_not_contain_key(b"k");
    }

    #[test]
    fn test_full_queue_preserves_upgrade_reservation() {
        let queues = LockWaitQueues::new(MockLockManager::new());
        let key = b"full";
        let _ = install_upgrade_reservation(&queues, key, 10, 20, None);
        for ts in 0..MAX_SHARED_LOCK_WAITERS {
            queues.mock_lock_wait(key, ts as u64 + 100, 10, false);
        }
        let reader = queues.mock_lock_wait_with_shared(key, 30, 10, false, true);
        let upgrade = queues.mock_upgrade_wait(key, 10, 20);
        for rejected in [reader, upgrade] {
            assert!(matches!(
                *rejected.wait_for_result().unwrap_err().0.0,
                StorageErrorInner::SharedLockWaitQueueFull
            ));
        }
        assert_eq!(queues.entry_count(), MAX_SHARED_LOCK_WAITERS);
        assert!(queues.has_reservations());
        assert!(queues.pending_upgrader(key).is_none());
    }

    #[test]
    fn test_refresh_growing_shared_holder_set_evicts_excess_waiters() {
        let queues = LockWaitQueues::new(MockLockManager::new());
        let key = b"grow";
        let mut handles: Vec<_> = (2000..2017)
            .map(|ts| queues.mock_lock_wait(key, ts, 10, false))
            .collect();
        let upgrade = queues.mock_upgrade_wait(key, 10, 20);
        let info = make_shared_lock_info_pb(&queues, key, &(1..=1024).collect::<Vec<_>>());
        let _ = queues.update_lock_wait(vec![info]);
        for evicted in [handles.pop().unwrap(), upgrade] {
            assert!(matches!(
                *evicted.wait_for_result().unwrap_err().0.0,
                StorageErrorInner::SharedLockWaitQueueFull
            ));
        }
        assert_eq!(queues.entry_count(), 16);
        assert!(queues.pending_upgrader(key).is_none());
        for handle in handles {
            assert_still_waiting(&handle);
            handle.cancel();
        }
        queues.must_not_contain_key(key);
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

    fn push_admission_blocked_reader(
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
        queues.register_admission_blocked_reader(&Key::from_raw(key), handle.token);
        handle
    }

    fn assert_retry_wakeup(handle: TestLockWaitEntryHandle) {
        expect_write_conflict(&handle.wait_for_result().unwrap_err().0, 0, 0);
    }

    fn assert_still_waiting(handle: &TestLockWaitEntryHandle) {
        assert!(matches!(
            handle.wake_up_rx.try_recv(),
            Err(TryRecvError::Empty)
        ));
    }

    pub(crate) fn install_upgrade_reservation(
        queues: &LockWaitQueues<MockLockManager>,
        key: &[u8],
        owner: u64,
        other: u64,
        reader_ts: Option<u64>,
    ) -> (
        Option<TestLockWaitEntryHandle>,
        Vec<UpgradeReservationExpiryFuture>,
    ) {
        let upgrader = queues.mock_upgrade_wait(key, owner, other);
        let reader =
            reader_ts.map(|ts| push_admission_blocked_reader(queues, key, ts, &[owner, other]));
        let expiries =
            queues.update_lock_wait(vec![make_shared_lock_info_pb(queues, key, &[owner])]);
        assert_retry_wakeup(upgrader);
        (reader, expiries)
    }

    #[test]
    fn test_upgrade_conflicts_and_reservation_reentry() {
        let _metric_guard = LOCK_UPGRADE_CONFLICT_METRIC_TEST_MUTEX
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        for (key, second_ts, reason, counter) in [
            (
                b"k-upgrade".as_slice(),
                20u64,
                kvrpcpb::LockUpgradeConflictReason::SecondUpgrader,
                &LOCK_UPGRADE_CONFLICT_COUNTER_VEC.second_upgrader,
            ),
            (
                b"k-duplicate".as_slice(),
                10u64,
                kvrpcpb::LockUpgradeConflictReason::DuplicateInFlight,
                &LOCK_UPGRADE_CONFLICT_COUNTER_VEC.duplicate_in_flight,
            ),
        ] {
            let count_before = counter.get();
            let queues = LockWaitQueues::new(MockLockManager::new());

            let first = queues.mock_upgrade_wait(key, 10, 5);
            let second = queues.mock_upgrade_wait(key, second_ts, 5);

            assert_eq!(queues.get_queue_length_of_key(key), 1);
            let pending = queues.pending_upgrader(key).unwrap();
            assert_eq!(pending.start_ts, 10.into());
            assert_eq!(pending.token, first.token);

            let err = second
                .wait_for_result_timeout(Duration::from_secs(1))
                .expect("conflicting upgrader should not be queued")
                .unwrap_err();
            expect_lock_upgrade_conflict(&err.0, second_ts, 10, key, reason);
            assert_eq!(counter.get(), count_before + 1);
            assert_still_waiting(&first);
        }

        // During an active reservation: second upgrader is rejected, same owner
        // re-enters pending_upgrader without waking readers, and after expiry
        // another upgrader can claim the slot.
        let queues = LockWaitQueues::new(MockLockManager::new());
        let raw_key = b"k-res-second-upgrader";
        let key = Key::from_raw(raw_key);
        let (reader, _) = install_upgrade_reservation(&queues, raw_key, 10, 20, Some(30));
        let reader = reader.unwrap();

        let second = queues.mock_upgrade_wait(raw_key, 20, 10);
        let err = second.wait_for_result().unwrap_err();
        expect_lock_upgrade_conflict(
            &err.0,
            20,
            10,
            raw_key,
            kvrpcpb::LockUpgradeConflictReason::SecondUpgrader,
        );
        assert!(queues.has_reservations());
        assert_still_waiting(&reader);

        let reentry = queues.mock_upgrade_wait(raw_key, 10, 20);
        assert!(!queues.has_reservations());
        assert_eq!(
            queues.pending_upgrader(raw_key).unwrap().token,
            reentry.token
        );
        assert_still_waiting(&reader);
        reentry.cancel();
        assert_retry_wakeup(reader);
        queues.must_not_contain_key(raw_key);

        let _ = install_upgrade_reservation(&queues, raw_key, 10, 20, None);
        queues.expire_reservation_for_test(&key);
        let next = queues.mock_upgrade_wait(raw_key, 20, 10);
        assert!(!queues.has_reservations());
        assert_eq!(queues.pending_upgrader(raw_key).unwrap().token, next.token);
        assert!(queues.blocks_shared_admission(&key));
    }

    #[test]
    fn test_delayed_notify_clears_pending_upgrader() {
        let queues = LockWaitQueues::new(MockLockManager::new());
        let key = b"k-delayed-upgrader";

        queues.mock_lock_wait(key, 10, 5, false);
        let upgrader = queues.mock_upgrade_wait(key, 20, 5);
        queues
            .must_pop_with_delayed_notify(key, 5, 6)
            .0
            .check_start_ts(10);
        // Newer waiter keeps key state alive across delayed_notify_all.
        queues.mock_lock_wait(key, 30, 5, false);

        let notify_id = queues.get_delayed_notify_id(key).unwrap();
        assert!(
            queues
                .delayed_notify_all(&Key::from_raw(key), notify_id)
                .is_none()
        );
        expect_write_conflict(&upgrader.wait_for_result().unwrap_err().0, 5, 6);
        assert!(queues.pending_upgrader(key).is_none());

        let fresh = queues.mock_upgrade_wait(key, 20, 5);
        assert_eq!(queues.get_queue_length_of_key(key), 2);
        assert_eq!(queues.pending_upgrader(key).unwrap().token, fresh.token);
        assert_still_waiting(&fresh);
    }

    #[test]
    fn test_lazy_shared_holder_refresh() {
        use concurrency_manager::ConcurrencyManager;
        use txn_types::{Lock, LockType, SharedLocks};

        use crate::storage::mvcc::MvccTxn;

        let queues = LockWaitQueues::new(MockLockManager::new());
        let refresh = |key: Key, ts: u64| {
            let mut shared = SharedLocks::new();
            shared
                .insert_lock(Lock::new(
                    LockType::Pessimistic,
                    b"k".to_vec(),
                    ts.into(),
                    1000,
                    None,
                    ts.into(),
                    0,
                    TimeStamp::zero(),
                    false,
                ))
                .unwrap();
            let mut txn = MvccTxn::new(5.into(), ConcurrencyManager::new_for_test(100.into()));
            txn.put_remaining_shared_locks(key, shared);
            queues.update_lock_wait(txn.take_new_locks())
        };

        // Decoding this key would panic. Neither an empty queue nor a waiter
        // on another key should need a LockInfo for it.
        let invalid = Key::from_encoded(vec![0]);
        assert!(refresh(invalid.clone(), 10).is_empty());
        let _unrelated = queues.mock_lock_wait(b"z", 30, 5, false);
        assert!(refresh(invalid, 10).is_empty());

        let key = Key::from_raw(b"k");
        let waiter = queues.mock_lock_wait(b"k", 30, 5, false);
        assert!(refresh(key.clone(), 10).is_empty());
        let current = queues
            .inner
            .queue_map
            .get(&key)
            .unwrap()
            .current_lock
            .clone();
        assert_eq!(current.get_shared_lock_infos()[0].lock_version, 10);
        assert_eq!(current.get_shared_lock_infos()[0].get_key(), b"k");
        waiter.cancel();

        let upgrader = queues.mock_upgrade_wait(b"k", 10, 5);
        assert_eq!(refresh(key.clone(), 10).len(), 1);
        assert_retry_wakeup(upgrader);
        assert_eq!(queues.get_queue_length_of_key(b"k"), 0);
        assert!(queues.has_reservations());
        assert!(refresh(key, 20).is_empty());
        queues.must_not_contain_key(b"k");
        assert!(!queues.has_reservations());
    }

    #[test]
    fn test_upgrade_sole_holder_update_matching_mismatching_and_idempotency() {
        let queues = LockWaitQueues::new(MockLockManager::new());

        // Matching sole-holder update wakes upgrader and opens reservation.
        let k_match = b"k-matching-sole";
        let upgrader = queues.mock_upgrade_wait(k_match, 10, 5);
        let expiries =
            queues.update_lock_wait(vec![make_shared_lock_info_pb(&queues, k_match, &[10])]);
        assert_eq!(expiries.len(), 1);
        assert_retry_wakeup(upgrader);
        assert!(queues.pending_upgrader(k_match).is_none());
        assert_eq!(queues.entry_count(), 0);
        assert!(queues.has_reservations());
        assert!(queues.blocks_shared_admission(&Key::from_raw(k_match)));

        // Mismatching sole-holder update aborts pending upgrader with SharedLockLost
        // and cleans up key.
        let k_mis = b"k-mismatching-sole";
        let upgrader = queues.mock_upgrade_wait(k_mis, 10, 5);
        assert!(
            queues
                .update_lock_wait(vec![make_shared_lock_info_pb(&queues, k_mis, &[20])])
                .is_empty()
        );
        expect_shared_lock_lost(&upgrader.wait_for_result().unwrap_err().0, 10, k_mis);
        queues.must_not_contain_key(k_mis);

        // Duplicate sole-holder updates are idempotent and preserve surrounding
        // waiters.
        let k_idem = b"k-idempotent-sole";
        let first = queues.mock_lock_wait(k_idem, 5, 1, false);
        let upgrader = queues.mock_upgrade_wait(k_idem, 10, 1);
        let last = queues.mock_lock_wait(k_idem, 20, 1, false);
        let sole = make_shared_lock_info_pb(&queues, k_idem, &[10]);
        let expiries = queues.update_lock_wait(vec![sole.clone(), sole]);
        assert_eq!(expiries.len(), 1);
        assert_retry_wakeup(upgrader);
        assert_eq!(queues.entry_count(), 2);
        assert_eq!(queues.must_pop(k_idem, 30, 40).lock_wait_token, first.token);
        assert_eq!(queues.must_pop(k_idem, 30, 40).lock_wait_token, last.token);
    }

    #[test]
    fn test_admission_reopens_only_after_last_writer() {
        let queues = LockWaitQueues::new(MockLockManager::new());
        let raw = b"writers";
        let key = Key::from_raw(raw);
        let first = queues.mock_lock_wait(raw, 20, 10, false);
        let second = queues.mock_lock_wait(raw, 30, 10, false);
        let reader = push_admission_blocked_reader(&queues, raw, 40, &[10]);
        first.cancel();
        assert!(queues.blocks_shared_admission(&key));
        assert_still_waiting(&reader);
        second.cancel();
        assert_retry_wakeup(reader);
        assert!(!queues.has_admission_state());
        queues.must_not_contain_key(raw);

        // The writer leaves after the MVCC check, before reader registration.
        let writer = queues.mock_lock_wait(raw, 20, 10, false);
        let late = queues.mock_lock_wait_with_shared(raw, 30, 10, false, true);
        writer.cancel();
        queues.register_admission_blocked_reader(&key, late.token);
        assert_retry_wakeup(late);
        queues.must_not_contain_key(raw);
    }

    #[test]
    fn test_admission_reservation_release_with_writer_and_full_unlock() {
        let queues = LockWaitQueues::new(MockLockManager::new());
        let raw = b"handoff";
        let key = Key::from_raw(raw);
        let writer = queues.mock_lock_wait(raw, 25, 10, false);
        let (reader, _) = install_upgrade_reservation(&queues, raw, 10, 20, Some(30));
        let reader = reader.unwrap();
        queues.release_upgrade_reservation_if_owner(&key, 10.into());
        assert!(queues.blocks_shared_admission(&key));
        assert_still_waiting(&reader);

        let (head, _future) = queues.must_pop_with_delayed_notify(raw, 10, 11);
        assert_eq!(head.lock_wait_token, writer.token);
        assert_still_waiting(&reader);
        let id = queues.get_delayed_notify_id(raw).unwrap();
        assert!(queues.delayed_notify_all(&key, id).is_none());
        expect_write_conflict(&reader.wait_for_result().unwrap_err().0, 10, 11);
        assert!(!queues.has_admission_state());
        queues.must_not_contain_key(raw);
    }

    #[test]
    fn test_admission_reader_survives_writer_requeue() {
        let queues = LockWaitQueues::new(MockLockManager::new());
        let raw = b"requeue";
        let key = Key::from_raw(raw);
        let writer = queues.mock_lock_wait(raw, 20, 10, false);
        let reader = push_admission_blocked_reader(&queues, raw, 30, &[10]);
        let canceled = push_admission_blocked_reader(&queues, raw, 40, &[10]);
        queues.clear_admission_state_for_released_keys(&[(key.clone(), false)]);
        let (head, _future) = queues.must_pop_with_delayed_notify(raw, 10, 11);
        assert_eq!(head.lock_wait_token, writer.token);
        canceled.cancel();
        assert_still_waiting(&reader);

        // A new wait by the same transaction has a newer generation but higher
        // priority.
        let info = make_shared_lock_info_pb(&queues, raw, &[50]);
        let (entry, retry) = queues.make_mock_lock_wait_entry(raw, 20, info.clone());
        assert!(queues.push_lock_wait(entry, info));
        let id = queues.get_delayed_notify_id(raw).unwrap();
        assert!(queues.delayed_notify_all(&key, id).is_none());
        assert_eq!(queues.entry_count(), 1);
        expect_write_conflict(&reader.wait_for_result().unwrap_err().0, 10, 11);
        assert_still_waiting(&retry);
        assert!(queues.blocks_shared_admission(&key));
        retry.cancel();
        assert!(queues.delayed_notify_all(&key, id).is_none());
        assert!(!queues.has_admission_state());
        queues.must_not_contain_key(raw);
    }

    #[test]
    fn test_exclusive_to_shared_handoff_retries_readers() {
        use txn_types::{Lock, LockType, SharedLocks};

        let queues = LockWaitQueues::new(MockLockManager::new());
        let raw = b"handoff";
        let key = Key::from_raw(raw);
        let first = queues.mock_lock_wait_with_shared(raw, 10, 5, false, true);
        let writer = queues.mock_lock_wait(raw, 20, 5, true);
        let reader = queues.mock_lock_wait_with_shared(raw, 30, 5, false, true);
        let (head, _future) = queues.must_pop_with_delayed_notify(raw, 5, 6);
        assert_eq!(head.lock_wait_token, first.token);

        let mut shared = SharedLocks::new();
        shared
            .insert_lock(Lock::new(
                LockType::Pessimistic,
                raw.to_vec(),
                10.into(),
                1000,
                None,
                10.into(),
                0,
                TimeStamp::zero(),
                false,
            ))
            .unwrap();
        let refresh = |shared| {
            assert!(
                queues
                    .update_lock_wait(vec![LockWaitUpdate {
                        key: key.clone(),
                        lock: Either::Right(shared),
                    }])
                    .is_empty()
            );
        };
        refresh(shared.clone());
        assert_still_waiting(&reader);
        let id = queues.get_delayed_notify_id(raw).unwrap();
        let resumed = queues.delayed_notify_all(&key, id).unwrap();
        assert_eq!(resumed.lock_wait_token, writer.token);
        queues.must_not_contain_key(raw);
        assert_retry_wakeup(reader);

        // A partial release on a legacy wrapper still blocks new shared holders.
        shared.set_shrink_only();
        let info = shared.clone().into_lock_info(raw.to_vec());
        let (mut entry, reader) = queues.make_mock_lock_wait_entry(raw, 30, info.clone());
        entry.is_shared_lock = true;
        assert!(queues.push_lock_wait(entry, info));
        refresh(shared);
        assert_still_waiting(&reader);
        reader.cancel();
        queues.must_not_contain_key(raw);
    }

    #[test]
    fn test_unpaired_delete_after_exclusive_takeover() {
        let queues = LockWaitQueues::new(MockLockManager::new());
        let raw = b"unpaired";
        let key = Key::from_raw(raw);
        let (reader, _expiry) = install_upgrade_reservation(&queues, raw, 10, 20, Some(30));
        let reader = reader.unwrap();
        let mut exclusive = queues.make_lock_info_pb(raw, 10);
        exclusive.set_lock_type(kvrpcpb::Op::PessimisticLock);
        let _ = queues.update_lock_wait(vec![exclusive]);
        assert!(!queues.has_upgrade_state() && !queues.blocks_shared_admission(&key));
        assert!(queues.needs_admission_cleanup(&key));
        assert!(queues.has_admission_state());
        assert_still_waiting(&reader);
        queues.clear_admission_state_for_released_keys(&[(key, true)]);
        queues.must_not_contain_key(raw);
        assert_retry_wakeup(reader);
        assert!(!queues.has_admission_state());
    }

    #[test]
    fn test_delayed_resumable_writer_reopens_admission() {
        let queues = LockWaitQueues::new(MockLockManager::new());
        let raw = b"resumable";
        let key = Key::from_raw(raw);
        let first = queues.mock_lock_wait(raw, 10, 5, false);
        let resumable = queues.mock_lock_wait(raw, 20, 5, true);
        let reader = push_admission_blocked_reader(&queues, raw, 30, &[5]);
        queues.clear_admission_state_for_released_keys(&[(key.clone(), false)]);
        let (head, _future) = queues.must_pop_with_delayed_notify(raw, 5, 6);
        assert_eq!(head.lock_wait_token, first.token);
        let _ = queues.update_lock_wait(vec![make_shared_lock_info_pb(&queues, raw, &[40])]);
        assert_still_waiting(&reader);
        let id = queues.get_delayed_notify_id(raw).unwrap();
        let entry = queues.delayed_notify_all(&key, id).unwrap();
        assert_eq!(entry.lock_wait_token, resumable.token);
        queues.must_not_contain_key(raw);
        assert_retry_wakeup(reader);
    }

    #[test]
    fn test_delayed_writer_behind_requeued_shared_group() {
        let queues = LockWaitQueues::new(MockLockManager::new());
        let raw = b"group";
        let key = Key::from_raw(raw);
        let writer = queues.mock_lock_wait(raw, 50, 100, false);
        let first = push_admission_blocked_reader(&queues, raw, 10, &[100]);
        let second = push_admission_blocked_reader(&queues, raw, 20, &[100]);
        queues.clear_admission_state_for_released_keys(&[(key.clone(), false)]);
        let (group, _future) = queues.pop_for_waking_up(&key, 100.into(), 101.into(), 20);
        assert_eq!(group.len(), 2);
        assert_eq!(group[0].lock_wait_token, first.token);
        assert_eq!(group[1].lock_wait_token, second.token);

        // The first reader acquired S. The second queued again ahead of the old writer.
        let _ = queues.update_lock_wait(vec![make_shared_lock_info_pb(&queues, raw, &[10])]);
        let retry = push_admission_blocked_reader(&queues, raw, 20, &[10]);
        queues.must_have_next_entry(raw, 20);
        let id = queues.get_delayed_notify_id(raw).unwrap();
        assert!(queues.delayed_notify_all(&key, id).is_none());
        queues.must_not_contain_key(raw);
        expect_write_conflict(&writer.wait_for_result().unwrap_err().0, 100, 101);
        assert_retry_wakeup(retry);
        assert!(!queues.has_admission_state());
    }

    #[test]
    fn test_delayed_writer_leaves_new_shared_holders() {
        let queues = LockWaitQueues::new(MockLockManager::new());
        let raw = b"new-holders";
        let key = Key::from_raw(raw);
        let first = queues.mock_lock_wait(raw, 20, 10, false);
        let second = queues.mock_lock_wait(raw, 30, 10, false);
        let (head, _future) = queues.must_pop_with_delayed_notify(raw, 10, 11);
        assert_eq!(head.lock_wait_token, first.token);

        // A new shared holder arrived on the unlocked key during the delay.
        let early = push_admission_blocked_reader(&queues, raw, 25, &[40]);
        let reader = push_admission_blocked_reader(&queues, raw, 50, &[40]);
        assert_still_waiting(&early);
        assert_still_waiting(&reader);
        let id = queues.get_delayed_notify_id(raw).unwrap();
        assert!(queues.delayed_notify_all(&key, id).is_none());
        assert!(queues.is_empty());
        expect_write_conflict(&second.wait_for_result().unwrap_err().0, 10, 11);
        assert_retry_wakeup(early);
        assert_retry_wakeup(reader);
        queues.must_not_contain_key(raw);
    }

    #[test]
    fn test_cancel_upgrader_wakes_blocked_readers_including_late_and_empty_key() {
        // Late reader registration after upgrader was already canceled.
        let queues = LockWaitQueues::new(MockLockManager::new());
        let key = b"late-reader";
        let upgrade = queues.mock_upgrade_wait(key, 10, 20);
        let reader = queues.mock_lock_wait_with_shared(key, 30, 10, false, true);
        upgrade.cancel();
        queues.register_admission_blocked_reader(&Key::from_raw(key), reader.token);
        assert_retry_wakeup(reader);
        assert!(queues.is_empty());

        // Empty API V1 key preserves shared lock info and wakes registered reader on
        // cancel.
        let shared_info = make_shared_lock_info_pb(&queues, b"", &[10, 20]);
        let (mut up_entry, upgrade) =
            queues.make_mock_lock_wait_entry(b"", 10, shared_info.clone());
        up_entry.parameters.is_shared_lock_upgrade = true;
        assert!(queues.push_lock_wait(up_entry, shared_info));
        let reader = push_admission_blocked_reader(&queues, b"", 30, &[10, 20]);

        upgrade.cancel();
        assert_retry_wakeup(reader);
        assert!(queues.is_empty());
    }

    #[test]
    fn test_upgrade_wakeup_callback_runs_without_queue_guard() {
        let queues = LockWaitQueues::new(MockLockManager::new());
        let key = b"k-callback-wakeup";
        let ordinary_waiter = queues.mock_lock_wait(key, 20, 5, false);
        let current_lock = make_shared_lock_info_pb(&queues, key, &[10, 5]);
        let (mut entry, _unused) = queues.make_mock_lock_wait_entry(key, 10, current_lock.clone());
        entry.parameters.is_shared_lock_upgrade = true;

        let callback_queues = queues.clone();
        let (cb_tx, cb_rx) = channel();
        entry.key_cb = Some(SyncWrapper::new(Box::new(move |result, _| {
            cb_tx
                .send((callback_queues.get_queue_length_of_key(key), result))
                .unwrap();
        })));
        assert!(queues.push_lock_wait(entry, current_lock));

        let sole = make_shared_lock_info_pb(&queues, key, &[10]);
        let consumer_queues = queues.clone();
        let consumer = thread::spawn(move || {
            let _ = consumer_queues.update_lock_wait(vec![sole]);
        });
        let (queue_len, result) = cb_rx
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

    #[tokio::test]
    async fn test_upgrade_reservation_expiry_and_timeout_bounds() {
        let queues = LockWaitQueues::new(MockLockManager::new());
        // 1. Ceiling arithmetic on upgrade_reservation_duration (0ms, deterministic).
        for (wait_timeout, expected_ms) in [
            (None, DEFAULT_UPGRADE_RESERVATION_DURATION_MS),
            (
                Some(WaitTimeout::Default),
                DEFAULT_UPGRADE_RESERVATION_DURATION_MS,
            ),
            (Some(WaitTimeout::Millis(50)), 50),
            (
                Some(WaitTimeout::Millis(500)),
                DEFAULT_UPGRADE_RESERVATION_DURATION_MS,
            ),
            (Some(WaitTimeout::Millis(0)), 0),
        ] {
            assert_eq!(
                queues.upgrade_reservation_duration(wait_timeout),
                Duration::from_millis(expected_ms)
            );
        }

        // 2. Async expiry future wakes blocked readers.
        let raw_key = b"k-res-expire";
        let key = Key::from_raw(raw_key);
        let shared_info = make_shared_lock_info_pb(&queues, raw_key, &[10, 20]);
        let (mut up_entry, upgrader) =
            queues.make_mock_lock_wait_entry(raw_key, 10, shared_info.clone());
        up_entry.parameters.is_shared_lock_upgrade = true;
        up_entry.parameters.wait_timeout = Some(WaitTimeout::Millis(10));
        assert!(queues.push_lock_wait(up_entry, shared_info));
        let reader1 = push_admission_blocked_reader(&queues, raw_key, 30, &[10, 20]);
        let reader2 = push_admission_blocked_reader(&queues, raw_key, 40, &[10, 20]);
        let mut expiries =
            queues.update_lock_wait(vec![make_shared_lock_info_pb(&queues, raw_key, &[10])]);
        assert_retry_wakeup(upgrader);
        assert_eq!(expiries.len(), 1);
        expiries.pop().unwrap().await;
        assert_retry_wakeup(reader1);
        assert_retry_wakeup(reader2);
        assert!(!queues.has_reservations() && !queues.blocks_shared_admission(&key));
        queues.must_not_contain_key(raw_key);

        // 3. Millis(0) skips installing a reservation and wakes blocked readers
        //    immediately.
        let raw_zero = b"k-zero-timeout";
        let shared_info = make_shared_lock_info_pb(&queues, raw_zero, &[10, 20]);
        let (mut up_entry, upgrader) =
            queues.make_mock_lock_wait_entry(raw_zero, 10, shared_info.clone());
        up_entry.parameters.is_shared_lock_upgrade = true;
        up_entry.parameters.wait_timeout = Some(WaitTimeout::Millis(0));
        assert!(queues.push_lock_wait(up_entry, shared_info));
        let reader = push_admission_blocked_reader(&queues, raw_zero, 30, &[10, 20]);
        assert!(
            queues
                .update_lock_wait(vec![make_shared_lock_info_pb(&queues, raw_zero, &[10])])
                .is_empty()
        );
        assert_retry_wakeup(upgrader);
        assert_retry_wakeup(reader);
        assert!(!queues.has_reservations());
        queues.must_not_contain_key(raw_zero);
    }

    #[test]
    fn test_upgrade_reservation_lazy_expiry() {
        let queues = LockWaitQueues::new(MockLockManager::new());

        // Lazy expiry in `blocks_shared_admission`.
        let k1 = b"k-res-lazy";
        let key1 = Key::from_raw(k1);
        let (r1, _dropped) = install_upgrade_reservation(&queues, k1, 10, 20, Some(30));
        queues.expire_reservation_for_test(&key1);
        assert!(!queues.blocks_shared_admission(&key1));
        assert_retry_wakeup(r1.unwrap());
        assert!(!queues.has_reservations());
        queues.must_not_contain_key(k1);

        // Lazy expiry in `register_admission_blocked_reader`.
        let k2 = b"k-res-lazy-reg";
        let key2 = Key::from_raw(k2);
        let (r2, _dropped) = install_upgrade_reservation(&queues, k2, 10, 20, Some(30));
        queues.expire_reservation_for_test(&key2);
        let late_reader = push_admission_blocked_reader(&queues, k2, 40, &[10]);
        assert_retry_wakeup(r2.unwrap());
        assert_retry_wakeup(late_reader);
        assert!(!queues.has_reservations() && !queues.blocks_shared_admission(&key2));
        queues.must_not_contain_key(k2);
    }

    #[test]
    fn test_upgrade_reservation_clear_triggers() {
        let queues = LockWaitQueues::new(MockLockManager::new());

        // 1. Holder lost while shared wrapper still exists (with 2 holders left):
        //    clears pending_upgrader (releasing slot) and clears reservation.
        let k0 = b"k-three-holders";
        let old = queues.mock_upgrade_wait(k0, 10, 20);
        let _ = queues.update_lock_wait(vec![make_shared_lock_info_pb(&queues, k0, &[20, 30])]);
        expect_shared_lock_lost(&old.wait_for_result().unwrap_err().0, 10, k0);
        assert!(queues.pending_upgrader(k0).is_none());
        let next = queues.mock_upgrade_wait(k0, 20, 30);
        assert_eq!(queues.pending_upgrader(k0).unwrap().token, next.token);
        next.cancel();

        let k1 = b"k-res-holder-lost";
        let (r1, _) = install_upgrade_reservation(&queues, k1, 10, 20, Some(30));
        let _ = queues.update_lock_wait(vec![make_shared_lock_info_pb(&queues, k1, &[20, 40])]);
        assert_retry_wakeup(r1.unwrap());
        queues.must_not_contain_key(k1);

        // 2. Explicit owner-checked release wakes blocked readers only for matching
        //    owner.
        let k2 = b"k-res-release";
        let key2 = Key::from_raw(k2);
        let (r2, _) = install_upgrade_reservation(&queues, k2, 10, 20, Some(30));
        let r2 = r2.unwrap();
        queues.release_upgrade_reservation_if_owner(&key2, 99.into());
        assert!(queues.has_reservations() && queues.blocks_shared_admission(&key2));
        assert_still_waiting(&r2);
        queues.release_upgrade_reservation_if_owner(&key2, 10.into());
        assert_retry_wakeup(r2);
        queues.must_not_contain_key(k2);

        // 3. Exclusive lock takeover (!is_shared): clears reservation (keeping readers
        //    queued until unlock, evicting solo keys) and evicts pending_upgrader with
        //    SharedLockLost (foreign X) or Retry (own X).
        let k3 = b"k-res-excl";
        let key3 = Key::from_raw(k3);
        let (r3, _) = install_upgrade_reservation(&queues, k3, 10, 20, Some(30));
        let r3 = r3.unwrap();
        let mut excl = queues.make_lock_info_pb(k3, 10);
        excl.set_lock_type(kvrpcpb::Op::PessimisticLock);
        let _ = queues.update_lock_wait(vec![excl]);
        assert!(!queues.has_reservations() && !queues.blocks_shared_admission(&key3));
        assert_still_waiting(&r3);
        assert_eq!(
            queues
                .pop_for_waking_up_impl(&key3, 10.into(), 11.into(), None)
                .0
                .len(),
            1
        );
        queues.must_not_contain_key(k3);

        let k3_solo = b"k-res-excl-solo";
        let _ = install_upgrade_reservation(&queues, k3_solo, 10, 20, None);
        let mut excl_solo = queues.make_lock_info_pb(k3_solo, 10);
        excl_solo.set_lock_type(kvrpcpb::Op::PessimisticLock);
        let _ = queues.update_lock_wait(vec![excl_solo]);
        queues.must_not_contain_key(k3_solo);

        let k3_takeover = b"k-pending-excl-takeover";
        let up_foreign = queues.mock_upgrade_wait(k3_takeover, 10, 20);
        let mut excl_foreign = queues.make_lock_info_pb(k3_takeover, 5);
        excl_foreign.set_lock_type(kvrpcpb::Op::PessimisticLock);
        let _ = queues.update_lock_wait(vec![excl_foreign]);
        expect_shared_lock_lost(
            &up_foreign.wait_for_result().unwrap_err().0,
            10,
            k3_takeover,
        );
        assert!(!queues.has_upgrade_state());
        queues.must_not_contain_key(k3_takeover);

        let k3_own = b"k-pending-own-excl";
        let up_own = queues.mock_upgrade_wait(k3_own, 10, 20);
        let mut excl_own = queues.make_lock_info_pb(k3_own, 10);
        excl_own.set_lock_type(kvrpcpb::Op::PessimisticLock);
        let _ = queues.update_lock_wait(vec![excl_own]);
        assert_retry_wakeup(up_own);
        queues.must_not_contain_key(k3_own);

        // 4. Unnotified physical unlock (FlashbackToVersion, wake_blocked_readers =
        //    true) clears reservation and evicts pending_upgrader with SharedLockLost
        //    while waking blocked readers.
        let k4 = b"k-flashback-res";
        let key4 = Key::from_raw(k4);
        let (r4, _) = install_upgrade_reservation(&queues, k4, 10, 20, Some(30));
        queues.clear_admission_state_for_released_keys(&[(key4.clone(), true)]);
        assert_retry_wakeup(r4.unwrap());
        assert!(!queues.has_upgrade_state() && !queues.blocks_shared_admission(&key4));
        queues.must_not_contain_key(k4);

        let k4_pending = b"k-flashback-pending";
        let key4_pending = Key::from_raw(k4_pending);
        let up4 = queues.mock_upgrade_wait(k4_pending, 10, 20);
        let r4_pending = push_admission_blocked_reader(&queues, k4_pending, 30, &[10, 20]);
        assert!(queues.has_upgrade_state());
        queues.clear_admission_state_for_released_keys(&[(key4_pending, true)]);
        expect_shared_lock_lost(&up4.wait_for_result().unwrap_err().0, 10, k4_pending);
        assert_retry_wakeup(r4_pending);
        assert!(!queues.has_upgrade_state());
        queues.must_not_contain_key(k4_pending);

        // 5. Notified unlock (wake_blocked_readers = false) clears reservation and
        //    evicts pending_upgrader with SharedLockLost without waking readers behind
        //    a resumed head, and drops idle keys.
        let k5 = b"k-notified-unlock";
        let key5 = Key::from_raw(k5);
        let up5 = queues.mock_upgrade_wait(k5, 10, 20);
        let r5 = push_admission_blocked_reader(&queues, k5, 30, &[10, 20]);
        queues.clear_admission_state_for_released_keys(&[(key5.clone(), false)]);
        expect_shared_lock_lost(&up5.wait_for_result().unwrap_err().0, 10, k5);
        assert!(!queues.has_upgrade_state() && !queues.blocks_shared_admission(&key5));
        assert_still_waiting(&r5);
        assert_eq!(queues.entry_count(), 1);
        r5.cancel();

        let k6 = b"k-res-unlock-idle";
        let _ = install_upgrade_reservation(&queues, k6, 10, 20, None);
        queues.clear_admission_state_for_released_keys(&[(Key::from_raw(k6), false)]);
        queues.must_not_contain_key(k6);
    }
}
