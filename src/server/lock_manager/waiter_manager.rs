// Copyright 2019 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    cell::RefCell,
    collections::hash_map::Entry,
    fmt::{self, Debug, Display, Formatter},
    pin::Pin,
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use collections::{HashMap, HashSet};
use futures::{
    compat::{Compat01As03, Future01CompatExt},
    future::Future,
    task::{Context, Poll},
};
use kvproto::{deadlock::WaitForEntry, metapb::RegionEpoch};
use smallvec::{SmallVec, smallvec};
use tikv_util::{
    config::ReadableDuration,
    time::{Instant as CoarseInstant, InstantExt, duration_to_sec},
    timer::GLOBAL_TIMER_HANDLE,
    worker::{FutureRunnable, FutureScheduler, Stopped},
};
use tokio::task::spawn_local;
use tracker::GLOBAL_TRACKERS;
use txn_types::LockInfoExt;

use super::{
    config::Config,
    deadlock::{LockWaitEdges, Scheduler as DetectorScheduler},
    metrics::*,
};
use crate::storage::{
    Error as StorageError, ErrorInner as StorageErrorInner,
    lock_manager::{
        CancellationCallback, DiagnosticContext, KeyLockWaitInfo, LockDigest, LockWaitToken,
        UpdateWaitForEvent, WaitTimeout,
    },
    mvcc::{Error as MvccError, ErrorInner as MvccErrorInner, TimeStamp},
    txn::Error as TxnError,
};

struct DelayInner {
    timer: Compat01As03<tokio_timer::Delay>,
    cancelled: bool,
}

/// `Delay` is a wrapper of `tokio_timer::Delay` which has a resolution of one
/// millisecond. It has some extra features than `tokio_timer::Delay` used by
/// `WaiterManager`.
///
/// `Delay` performs no work and completes with `true` once the specified
/// deadline has been reached. If it has been cancelled, it will complete with
/// `false` at arbitrary time.
// FIXME: Use `tokio_timer::DelayQueue` instead if https://github.com/tokio-rs/tokio/issues/1700 is fixed.
#[derive(Clone)]
struct Delay {
    inner: Rc<RefCell<DelayInner>>,
    deadline: Instant,
}

impl Delay {
    /// Create a new `Delay` instance that elapses at `deadline`.
    fn new(deadline: Instant) -> Self {
        let inner = DelayInner {
            timer: GLOBAL_TIMER_HANDLE.delay(deadline).compat(),
            cancelled: false,
        };
        Self {
            inner: Rc::new(RefCell::new(inner)),
            deadline,
        }
    }

    /// Resets the instance to an earlier deadline.
    fn reset(&self, deadline: Instant) {
        if deadline < self.deadline {
            self.inner.borrow_mut().timer.get_mut().reset(deadline);
        }
    }

    /// Cancels the instance. It will complete with `false` at arbitrary time.
    fn cancel(&self) {
        self.inner.borrow_mut().cancelled = true;
    }

    fn is_cancelled(&self) -> bool {
        self.inner.borrow().cancelled
    }
}

impl Future for Delay {
    // Whether the instance is triggered normally(true) or cancelled(false).
    type Output = bool;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<bool> {
        if self.is_cancelled() {
            return Poll::Ready(false);
        }
        Pin::new(&mut self.inner.borrow_mut().timer)
            .poll(cx)
            .map(|_| true)
    }
}

pub type Callback = Box<dyn FnOnce(Vec<WaitForEntry>) + Send>;

#[allow(clippy::large_enum_variant)]
pub enum Task {
    WaitFor {
        token: LockWaitToken,
        region_id: u64,
        region_epoch: RegionEpoch,
        term: u64,
        // which txn waits for the lock
        start_ts: TimeStamp,
        wait_info: KeyLockWaitInfo,
        timeout: WaitTimeout,
        cancel_callback: CancellationCallback,
        diag_ctx: DiagnosticContext,
        start_waiting_time: Instant,
        // Whether this wait registered a detector edge (false => Detect was/will be sent).
        is_first_lock: bool,
    },
    RemoveLockWait {
        token: LockWaitToken,
    },
    UpdateWaitFor {
        events: Vec<UpdateWaitForEvent>,
    },
    Dump {
        cb: Callback,
    },
    Deadlock {
        // Which txn causes deadlock
        start_ts: TimeStamp,
        key: Vec<u8>,
        lock: LockDigest,
        deadlock_key_hash: u64,
        wait_chain: Vec<WaitForEntry>,
    },
    ChangeConfig {
        timeout: Option<ReadableDuration>,
    },
    /// Signals that the deadlock detector cleared its table or reconnected to a
    /// leader, invalidating cached `edge_refs` TTL coverage.
    DetectorReset,
    #[cfg(any(test, feature = "testexport"))]
    Validate(Box<dyn FnOnce(ReadableDuration) + Send>),
}

/// Debug for task.
impl Debug for Task {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self)
    }
}

/// Display for task.
impl Display for Task {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Task::WaitFor {
                token,
                start_ts,
                wait_info,
                is_first_lock,
                ..
            } => {
                write!(
                    f,
                    "txn:{} waiting for {}:{}, token {:?}, first_lock {}",
                    start_ts,
                    wait_info.lock_digest.ts,
                    wait_info.lock_digest.hash,
                    token,
                    is_first_lock
                )
            }
            Task::RemoveLockWait { token } => {
                write!(f, "waking up txns waiting for token {:?}", token)
            }
            Task::UpdateWaitFor { events } => {
                write!(f, "updating wait info {:?}", events)
            }
            Task::Dump { .. } => write!(f, "dump"),
            Task::Deadlock { start_ts, .. } => write!(f, "txn:{} deadlock", start_ts),
            Task::ChangeConfig { timeout } => write!(
                f,
                "change config to default_wait_for_lock_timeout: {:?}",
                timeout
            ),
            Task::DetectorReset => write!(f, "detector reset"),
            #[cfg(any(test, feature = "testexport"))]
            Task::Validate(_) => write!(f, "validate waiter manager config"),
        }
    }
}

/// If a pessimistic transaction meets a lock, it will wait for the lock
/// released in `WaiterManager`.
///
/// `Waiter` contains the context of the pessimistic transaction. Each `Waiter`
/// has a timeout. Transaction will be notified when the lock is released
/// or the corresponding waiter times out.
pub(crate) struct Waiter {
    // These field will be needed for supporting region-level waking up when region errors
    // happens.
    // region_id: u64,
    // region_epoch: RegionEpoch,
    // term: u64,
    pub(crate) start_ts: TimeStamp,
    pub(crate) wait_info: KeyLockWaitInfo,
    pub(crate) cancel_callback: CancellationCallback,
    pub diag_ctx: DiagnosticContext,
    delay: Delay,
    /// Deadline on the same coarse monotonic clock as `DetectTable` so cached
    /// TTL coverage comparisons cannot drift against `DetectTable::is_expired`.
    deadline_coarse: CoarseInstant,
    start_waiting_time: Instant,
    last_updated_time: Option<Instant>,
    /// The deduplicated set of blocker timestamps currently registered in
    /// `WaitTable::edge_refs` on behalf of this waiter. Empty if this waiter
    /// never registered (`is_first_lock`) or its edges were already dropped.
    registered_blockers: HashSet<TimeStamp>,
}

impl Waiter {
    fn new(
        _region_id: u64,
        _region_epoch: RegionEpoch,
        _term: u64,
        start_ts: TimeStamp,
        wait_info: KeyLockWaitInfo,
        cancel_callback: CancellationCallback,
        deadline: Instant,
        diag_ctx: DiagnosticContext,
        start_waiting_time: Instant,
    ) -> Self {
        let remaining = deadline.saturating_duration_since(Instant::now());
        Self {
            start_ts,
            wait_info,
            cancel_callback,
            delay: Delay::new(deadline),
            deadline_coarse: add_ttl(CoarseInstant::now_coarse(), remaining),
            diag_ctx,
            start_waiting_time,
            last_updated_time: None,
            registered_blockers: HashSet::default(),
        }
    }

    fn is_currently_waiting_on(&self, blocker: TimeStamp) -> bool {
        if self.wait_info.lock_info.is_shared_lock() {
            self.wait_info
                .blocking_txns(self.start_ts)
                .any(|ts| ts == blocker)
        } else {
            self.wait_info.lock_digest.ts == blocker
        }
    }

    /// The `F` will be invoked if the `Waiter` times out normally.
    fn on_timeout<F: FnOnce()>(&self, f: F) -> impl Future<Output = ()> {
        let timer = self.delay.clone();
        async move {
            if timer.await {
                // Timer times out or error occurs.
                // It should call timeout handler to prevent starvation.
                f();
            }
            // The timer is cancelled. Don't call timeout handler.
        }
    }

    #[allow(dead_code)]
    fn reset_timeout(&self, deadline: Instant) {
        self.delay.reset(deadline);
    }

    /// Consumes the `Waiter` to notify the corresponding transaction going on.
    fn cancel(self, error: Option<StorageError>) -> KeyLockWaitInfo {
        let elapsed = self.start_waiting_time.saturating_elapsed();
        GLOBAL_TRACKERS.with_tracker(self.diag_ctx.tracker, |tracker| {
            tracker.metrics.pessimistic_lock_wait_nanos = elapsed.as_nanos() as u64;
        });
        WAITER_LIFETIME_HISTOGRAM.observe(duration_to_sec(elapsed));
        // Cancel the delay timer to prevent removing the same `Waiter` earlier.
        self.delay.cancel();
        if let Some(error) = error {
            (self.cancel_callback)(error);
        }
        self.wait_info
    }

    fn cancel_for_finished(self) -> KeyLockWaitInfo {
        self.cancel(None)
    }

    fn cancel_for_timeout(self) -> KeyLockWaitInfo {
        let mut lock_info = (*self.wait_info.lock_info).clone();
        lock_info.set_duration_to_last_update_ms(
            self.last_updated_time
                // round up, so that duration in (0, 1ms] won't be treated as 0.
                .map(|t| (t.elapsed().as_millis() as u64).max(1))
                .unwrap_or_default(),
        );
        let error = MvccError::from(MvccErrorInner::KeyIsLocked(lock_info));
        self.cancel(Some(StorageError::from(TxnError::from(error))))
    }

    pub(super) fn cancel_no_timeout(
        wait_info: KeyLockWaitInfo,
        cancel_callback: CancellationCallback,
    ) {
        let lock_info = Arc::unwrap_or_clone(wait_info.lock_info);
        let error = MvccError::from(MvccErrorInner::KeyIsLocked(lock_info));
        cancel_callback(StorageError::from(TxnError::from(error)))
    }

    fn cancel_for_deadlock(
        self,
        lock_digest: LockDigest,
        key: Vec<u8>,
        deadlock_key_hash: u64,
        wait_chain: Vec<WaitForEntry>,
    ) -> KeyLockWaitInfo {
        let e = MvccError::from(MvccErrorInner::Deadlock {
            start_ts: self.start_ts,
            lock_ts: lock_digest.ts,
            lock_key: key,
            deadlock_key_hash,
            wait_chain,
        });
        self.cancel(Some(StorageError::from(TxnError::from(e))))
    }
}

const MAX_TTL_CLAMP: Duration = Duration::from_secs(365 * 24 * 3600);

fn add_ttl(base: CoarseInstant, ttl: Duration) -> CoarseInstant {
    base + ttl.min(MAX_TTL_CLAMP)
}

fn is_coarse_expired(expires_at: CoarseInstant, now: CoarseInstant) -> bool {
    // Matches `DetectTable::is_expired` (`now.saturating_duration_since(detect) >=
    // ttl`), which truncates both coarse instants to integer milliseconds.
    expires_at.saturating_duration_since(now).is_zero()
}

struct EdgeRef {
    count: usize,
    last_detect_at: CoarseInstant,
    /// Conservative upper bound on DetectTable's coverage for this edge on the
    /// same coarse monotonic clock as `DetectTable`. `None` means invalidated
    /// (e.g. by an ignored/cleanup-only deadlock response). Clamped downward on
    /// `ChangeConfig` TTL shrink and never inflated when TTL subsequently
    /// grows.
    expires_at: Option<CoarseInstant>,
    /// `WaitTable::reset_generation` when `expires_at` was last established.
    /// Any entry with `generation != wait_table.reset_generation` is treated as
    /// invalidated, making `Task::DetectorReset` strictly O(1).
    generation: u64,
}

impl EdgeRef {
    #[inline]
    fn valid_expires_at(&self, reset_generation: u64) -> Option<CoarseInstant> {
        (self.generation == reset_generation)
            .then_some(self.expires_at)
            .flatten()
    }
}

struct WaitTable {
    // Deadlock responses identify the transaction and key, not the request token.
    wait_table: HashMap<(u64, TimeStamp), SmallVec<[LockWaitToken; 1]>>,
    waiter_pool: HashMap<LockWaitToken, Waiter>,
    // Reference counts for wait-for edges currently registered in DetectTable,
    // keyed by `(key_hash, waiter_ts, blocker_ts)`.
    edge_refs: HashMap<(u64, TimeStamp, TimeStamp), EdgeRef>,
    // Fast-path flag: false whenever every registered edge's `expires_at` is
    // guaranteed >= every owning waiter's deadline (normal steady state).
    // Set on TTL shrink, DetectorReset, or whenever an edge cannot cover a
    // waiter's deadline; cleared once `edge_refs` drains to empty.
    may_have_uncovered_edges: bool,
    // Monotonic counter bumped on `DetectorReset` when `edge_refs` is non-empty
    // so every pre-reset edge is invalidated in O(1) without scanning `edge_refs`.
    reset_generation: u64,
    waiter_count: Arc<AtomicUsize>,
}

impl WaitTable {
    fn new(waiter_count: Arc<AtomicUsize>) -> Self {
        Self {
            wait_table: HashMap::default(),
            waiter_pool: HashMap::default(),
            edge_refs: HashMap::default(),
            may_have_uncovered_edges: false,
            reset_generation: 0,
            waiter_count,
        }
    }

    #[cfg(test)]
    fn count(&self) -> usize {
        self.waiter_pool.len()
    }

    fn is_empty(&self) -> bool {
        self.waiter_pool.is_empty()
    }

    /// Adds a waiter identified by given token. The caller must guarantee that
    /// the `token` is unique and doesn't exist in waiter manager currently.
    fn add_waiter(&mut self, token: LockWaitToken, waiter: Waiter) {
        self.wait_table
            .entry((waiter.wait_info.lock_digest.hash, waiter.start_ts))
            .or_default()
            .push(token);
        assert!(self.waiter_pool.insert(token, waiter).is_none());
    }

    fn take_waiter(&mut self, token: LockWaitToken) -> Option<Waiter> {
        let waiter = self.waiter_pool.remove(&token)?;
        self.waiter_count.fetch_sub(1, Ordering::SeqCst);
        let key = (waiter.wait_info.lock_digest.hash, waiter.start_ts);
        let tokens = self.wait_table.get_mut(&key).unwrap();
        tokens.retain(|t| *t != token);
        if tokens.is_empty() {
            self.wait_table.remove(&key);
        }
        Some(waiter)
    }

    /// Registers `blockers` into `waiter_registered` and `edge_refs`.
    /// Returns blockers that must be sent to `Detector::detect`: either newly
    /// created (`0 -> 1`) edges or existing edges whose `DetectTable` coverage
    /// (`expires_at`) is invalidated, expired, or would end before
    /// `waiter_deadline`.
    #[allow(clippy::too_many_arguments)]
    fn register_blockers(
        edge_refs: &mut HashMap<(u64, TimeStamp, TimeStamp), EdgeRef>,
        may_have_uncovered_edges: &mut bool,
        reset_generation: u64,
        key_hash: u64,
        start_ts: TimeStamp,
        waiter_registered: &mut HashSet<TimeStamp>,
        blockers: impl IntoIterator<Item = TimeStamp>,
        now: CoarseInstant,
        waiter_deadline: CoarseInstant,
        detect_ttl: Duration,
    ) -> SmallVec<[TimeStamp; 1]> {
        let new_expires_at = add_ttl(now, detect_ttl);
        let mut to_detect = SmallVec::new();
        for blocker in blockers {
            if !waiter_registered.insert(blocker) {
                continue;
            }
            let expires_at = match edge_refs.entry((key_hash, start_ts, blocker)) {
                Entry::Vacant(e) => {
                    e.insert(EdgeRef {
                        count: 1,
                        last_detect_at: now,
                        expires_at: Some(new_expires_at),
                        generation: reset_generation,
                    });
                    to_detect.push(blocker);
                    new_expires_at
                }
                Entry::Occupied(mut e) => {
                    let edge_ref = e.get_mut();
                    edge_ref.count += 1;
                    let needs_refresh =
                        edge_ref
                            .valid_expires_at(reset_generation)
                            .is_none_or(|exp| {
                                is_coarse_expired(exp, now)
                                    || (edge_ref.last_detect_at < now && waiter_deadline > exp)
                            });
                    if needs_refresh {
                        edge_ref.last_detect_at = now;
                        edge_ref.expires_at = Some(new_expires_at);
                        edge_ref.generation = reset_generation;
                        to_detect.push(blocker);
                    }
                    edge_ref.valid_expires_at(reset_generation).unwrap()
                }
            };
            if expires_at < waiter_deadline {
                *may_have_uncovered_edges = true;
            }
        }
        to_detect
    }

    /// Decrements `edge_refs` for each blocker in `blockers`, returning those
    /// whose refcount dropped `1 -> 0` and must be cleaned up in `DetectTable`.
    fn unregister_blockers(
        edge_refs: &mut HashMap<(u64, TimeStamp, TimeStamp), EdgeRef>,
        may_have_uncovered_edges: &mut bool,
        key_hash: u64,
        start_ts: TimeStamp,
        blockers: impl IntoIterator<Item = TimeStamp>,
    ) -> SmallVec<[TimeStamp; 1]> {
        let mut to_cleanup = SmallVec::new();
        for blocker in blockers {
            let key = (key_hash, start_ts, blocker);
            let remove = match edge_refs.get_mut(&key) {
                Some(edge_ref) => {
                    debug_assert!(edge_ref.count > 0);
                    edge_ref.count -= 1;
                    edge_ref.count == 0
                }
                None => {
                    debug_assert!(false, "missing edge_ref for {:?}", key);
                    false
                }
            };
            if remove {
                edge_refs.remove(&key);
                to_cleanup.push(blocker);
            }
        }
        if edge_refs.is_empty() {
            *may_have_uncovered_edges = false;
        }
        to_cleanup
    }

    fn unregister_waiter_blockers(
        &mut self,
        start_ts: TimeStamp,
        key_hash: u64,
        registered_blockers: &mut HashSet<TimeStamp>,
    ) -> SmallVec<[TimeStamp; 1]> {
        let removed = if registered_blockers.is_empty() {
            SmallVec::new()
        } else {
            Self::unregister_blockers(
                &mut self.edge_refs,
                &mut self.may_have_uncovered_edges,
                key_hash,
                start_ts,
                registered_blockers.drain(),
            )
        };
        debug_assert!(
            !self.waiter_pool.is_empty() || self.edge_refs.is_empty(),
            "edge_refs leaked when waiter_pool became empty: {} entries left",
            self.edge_refs.len()
        );
        removed
    }

    fn update_waiter(
        &mut self,
        token: LockWaitToken,
        mut wait_info: KeyLockWaitInfo,
        now: Instant,
    ) -> Option<KeyLockWaitInfo> {
        let waiter = self.waiter_pool.get_mut(&token)?;
        waiter.last_updated_time = Some(now);
        assert_eq!(waiter.wait_info.key, wait_info.key);
        // Preserve the key hash under which `token` is indexed in `wait_table`
        // and `edge_refs` (same key, so the canonical hash cannot change).
        wait_info.lock_digest.hash = waiter.wait_info.lock_digest.hash;

        // Any transition involving a shared lock can change the real blocker set
        // even though the wrapper's digest still has the same timestamp.
        let involves_shared =
            waiter.wait_info.lock_info.is_shared_lock() || wait_info.lock_info.is_shared_lock();
        if !involves_shared && waiter.wait_info.lock_digest.ts == wait_info.lock_digest.ts {
            // Unchanged.
            return None;
        }

        Some(std::mem::replace(&mut waiter.wait_info, wait_info))
    }

    fn take_waiter_by_lock_digest(
        &mut self,
        lock: LockDigest,
        waiter_ts: TimeStamp,
    ) -> Option<Waiter> {
        let tokens = self.wait_table.get(&(lock.hash, waiter_ts))?;
        // A delayed detector response must still match a live blocker.
        let token = tokens.iter().rev().copied().find(|token| {
            self.waiter_pool[token]
                .wait_info
                .blocking_txns(waiter_ts)
                .any(|ts| ts == lock.ts)
        })?;
        self.take_waiter(token)
    }

    fn to_wait_for_entries(&self) -> Vec<WaitForEntry> {
        self.waiter_pool
            .values()
            .flat_map(|waiter| {
                waiter
                    .wait_info
                    .blocking_txns(waiter.start_ts)
                    .map(move |blocker| {
                        let mut entry = WaitForEntry::default();
                        entry.set_txn(waiter.start_ts.into_inner());
                        entry.set_wait_for_txn(blocker.into_inner());
                        entry.set_requested_lock_mode(waiter.diag_ctx.requested_lock_mode);
                        entry.set_key_hash(waiter.wait_info.lock_digest.hash);
                        entry.set_key(waiter.wait_info.key.to_raw().unwrap());
                        entry.set_resource_group_tag(waiter.diag_ctx.resource_group_tag.clone());
                        entry
                    })
            })
            .collect()
    }
}

#[derive(Clone)]
pub struct Scheduler(FutureScheduler<Task>);

impl Scheduler {
    pub fn new(scheduler: FutureScheduler<Task>) -> Self {
        Self(scheduler)
    }

    fn notify_scheduler(&self, task: Task) -> bool {
        if let Err(Stopped(task)) = self.0.schedule(task) {
            error!("failed to send task to waiter_manager"; "task" => %task);
            if let Task::WaitFor {
                cancel_callback, ..
            } = task
            {
                // TODO: Pass proper error for the scheduling error.
                cancel_callback(StorageError(Box::new(StorageErrorInner::SchedTooBusy)));
            }
            return false;
        }
        true
    }

    pub fn wait_for(
        &self,
        token: LockWaitToken,
        region_id: u64,
        region_epoch: RegionEpoch,
        term: u64,
        start_ts: TimeStamp,
        wait_info: KeyLockWaitInfo,
        timeout: WaitTimeout,
        cancel_callback: CancellationCallback,
        diag_ctx: DiagnosticContext,
        is_first_lock: bool,
    ) {
        self.notify_scheduler(Task::WaitFor {
            token,
            region_id,
            region_epoch,
            term,
            start_ts,
            wait_info,
            timeout,
            cancel_callback,
            diag_ctx,
            start_waiting_time: Instant::now(),
            is_first_lock,
        });
    }

    pub fn remove_lock_wait(&self, token: LockWaitToken) {
        self.notify_scheduler(Task::RemoveLockWait { token });
    }

    pub fn update_wait_for(&self, events: Vec<UpdateWaitForEvent>) {
        self.notify_scheduler(Task::UpdateWaitFor { events });
    }

    pub fn dump_wait_table(&self, cb: Callback) -> bool {
        self.notify_scheduler(Task::Dump { cb })
    }

    pub fn deadlock(
        &self,
        txn_ts: TimeStamp,
        key: Vec<u8>,
        lock: LockDigest,
        deadlock_key_hash: u64,
        wait_chain: Vec<WaitForEntry>,
    ) {
        self.notify_scheduler(Task::Deadlock {
            start_ts: txn_ts,
            key,
            lock,
            deadlock_key_hash,
            wait_chain,
        });
    }

    pub fn change_config(&self, timeout: Option<ReadableDuration>) {
        self.notify_scheduler(Task::ChangeConfig { timeout });
    }

    pub fn detector_reset(&self) {
        // Standalone detector tests may run without a started WaiterManager;
        // ignore `Stopped` quietly instead of emitting noisy error logs.
        let _ = self.0.schedule(Task::DetectorReset);
    }

    #[cfg(any(test, feature = "testexport"))]
    pub fn validate(&self, f: Box<dyn FnOnce(ReadableDuration) + Send>) {
        self.notify_scheduler(Task::Validate(f));
    }
}

/// WaiterManager handles lock waiting, cancels waiters when needed (due to
/// timeout or deadlock detected), and provide lock waiting information for
/// diagnosing.
pub struct WaiterManager {
    wait_table: Rc<RefCell<WaitTable>>,
    detector_scheduler: DetectorScheduler,
    /// It is the default and maximum timeout of waiter.
    default_wait_for_lock_timeout: ReadableDuration,
}

unsafe impl Send for WaiterManager {}

impl WaiterManager {
    pub fn new(
        waiter_count: Arc<AtomicUsize>,
        detector_scheduler: DetectorScheduler,
        cfg: &Config,
    ) -> Self {
        let wait_table = WaitTable::new(waiter_count);

        Self {
            wait_table: Rc::new(RefCell::new(wait_table)),
            detector_scheduler,
            default_wait_for_lock_timeout: cfg.wait_for_lock_timeout,
        }
    }

    pub fn normalize_deadline(&self, timeout: WaitTimeout) -> Instant {
        Instant::now()
            + timeout.into_duration_with_ceiling(self.default_wait_for_lock_timeout.as_millis())
    }

    fn handle_wait_for(&mut self, token: LockWaitToken, mut waiter: Waiter, is_first_lock: bool) {
        let wait_table = self.wait_table.clone();
        let detector_scheduler = self.detector_scheduler.clone();
        // Remove the waiter from wait table when it times out.
        let f = waiter.on_timeout(move || {
            let mut wait_table = wait_table.borrow_mut();
            if let Some(mut waiter) = wait_table.take_waiter(token) {
                let start_ts = waiter.start_ts;
                let lock_hash = waiter.wait_info.lock_digest.hash;
                let removed = wait_table.unregister_waiter_blockers(
                    start_ts,
                    lock_hash,
                    &mut waiter.registered_blockers,
                );
                let _wait_info = waiter.cancel_for_timeout();
                if !removed.is_empty() {
                    detector_scheduler.clean_up_wait_for(
                        start_ts,
                        LockWaitEdges {
                            lock_hash,
                            blockers: removed,
                        },
                    );
                }
            }
        });
        let to_detect = if is_first_lock {
            None
        } else {
            let start_ts = waiter.start_ts;
            let lock_hash = waiter.wait_info.lock_digest.hash;
            let deadline_coarse = waiter.deadline_coarse;
            let now_coarse = CoarseInstant::now_coarse();
            let detect_ttl: Duration = self.default_wait_for_lock_timeout.into();
            let blockers = {
                let mut wait_table = self.wait_table.borrow_mut();
                let WaitTable {
                    edge_refs,
                    may_have_uncovered_edges,
                    reset_generation,
                    ..
                } = &mut *wait_table;
                WaitTable::register_blockers(
                    edge_refs,
                    may_have_uncovered_edges,
                    *reset_generation,
                    lock_hash,
                    start_ts,
                    &mut waiter.registered_blockers,
                    waiter.wait_info.blocking_txns(start_ts),
                    now_coarse,
                    deadline_coarse,
                    detect_ttl,
                )
            };
            (!blockers.is_empty()).then(|| {
                (
                    start_ts,
                    LockWaitEdges {
                        lock_hash,
                        blockers,
                    },
                    waiter.diag_ctx.clone(),
                )
            })
        };
        self.wait_table.borrow_mut().add_waiter(token, waiter);
        spawn_local(f);
        if let Some((start_ts, edges, diag_ctx)) = to_detect {
            self.detector_scheduler.detect(start_ts, edges, diag_ctx);
        }
    }

    fn handle_remove_lock_wait(&mut self, token: LockWaitToken) {
        let mut wait_table = self.wait_table.borrow_mut();
        if wait_table.is_empty() {
            return;
        }
        let mut waiter = if let Some(w) = wait_table.take_waiter(token) {
            w
        } else {
            return;
        };
        let start_ts = waiter.start_ts;
        let lock_hash = waiter.wait_info.lock_digest.hash;
        let removed = wait_table.unregister_waiter_blockers(
            start_ts,
            lock_hash,
            &mut waiter.registered_blockers,
        );
        let _wait_info = waiter.cancel_for_finished();
        if !removed.is_empty() {
            self.detector_scheduler.clean_up_wait_for(
                start_ts,
                LockWaitEdges {
                    lock_hash,
                    blockers: removed,
                },
            );
        }
    }

    fn handle_update_wait_for(&mut self, events: Vec<UpdateWaitForEvent>) {
        let mut wait_table = self.wait_table.borrow_mut();
        let now = Instant::now();
        let now_coarse = CoarseInstant::now_coarse();
        let detect_ttl: Duration = self.default_wait_for_lock_timeout.into();
        let new_expires_at = add_ttl(now_coarse, detect_ttl);
        let mut new_blockers: HashSet<TimeStamp> = HashSet::default();
        for event in events {
            let Some(previous_wait_info) =
                wait_table.update_waiter(event.token, event.wait_info, now)
            else {
                continue;
            };

            if event.is_first_lock {
                continue;
            }

            let WaitTable {
                waiter_pool,
                edge_refs,
                may_have_uncovered_edges,
                reset_generation,
                ..
            } = &mut *wait_table;
            let reset_generation = *reset_generation;
            let waiter = waiter_pool.get_mut(&event.token).unwrap();
            let lock_hash = previous_wait_info.lock_digest.hash;
            let involves_shared = previous_wait_info.lock_info.is_shared_lock()
                || waiter.wait_info.lock_info.is_shared_lock();

            if involves_shared {
                new_blockers.clear();
                let mut to_add: SmallVec<[TimeStamp; 1]> = SmallVec::new();
                let mut to_refresh: SmallVec<[TimeStamp; 1]> = SmallVec::new();
                let check_retained = *may_have_uncovered_edges;
                let waiter_deadline = waiter.deadline_coarse;
                for blocker in waiter.wait_info.blocking_txns(event.start_ts) {
                    if !new_blockers.insert(blocker) {
                        continue;
                    }
                    if !waiter.registered_blockers.contains(&blocker) {
                        to_add.push(blocker);
                    } else if check_retained {
                        if let Some(edge_ref) =
                            edge_refs.get_mut(&(lock_hash, event.start_ts, blocker))
                        {
                            // Refresh retained blockers only when coverage was invalidated
                            // (e.g. DetectorReset) or expired on DetectTable's coarse clock,
                            // so updates refresh at most once per `detect_ttl`.
                            if edge_ref
                                .valid_expires_at(reset_generation)
                                .is_none_or(|exp| is_coarse_expired(exp, now_coarse))
                            {
                                edge_ref.last_detect_at = now_coarse;
                                edge_ref.expires_at = Some(new_expires_at);
                                edge_ref.generation = reset_generation;
                                to_refresh.push(blocker);
                            }
                        }
                    }
                }
                let mut to_remove: SmallVec<[TimeStamp; 1]> = SmallVec::new();
                waiter.registered_blockers.retain(|blocker| {
                    if new_blockers.contains(blocker) {
                        true
                    } else {
                        to_remove.push(*blocker);
                        false
                    }
                });

                if !to_remove.is_empty() {
                    let removed = WaitTable::unregister_blockers(
                        edge_refs,
                        may_have_uncovered_edges,
                        lock_hash,
                        event.start_ts,
                        to_remove,
                    );
                    if !removed.is_empty() {
                        self.detector_scheduler.clean_up_wait_for(
                            event.start_ts,
                            LockWaitEdges {
                                lock_hash,
                                blockers: removed,
                            },
                        );
                    }
                }

                let mut detect_blockers = if !to_add.is_empty() {
                    WaitTable::register_blockers(
                        edge_refs,
                        may_have_uncovered_edges,
                        reset_generation,
                        lock_hash,
                        event.start_ts,
                        &mut waiter.registered_blockers,
                        to_add,
                        now_coarse,
                        waiter_deadline,
                        detect_ttl,
                    )
                } else {
                    SmallVec::new()
                };
                detect_blockers.extend(to_refresh);
                if !detect_blockers.is_empty() {
                    self.detector_scheduler.detect(
                        event.start_ts,
                        LockWaitEdges {
                            lock_hash,
                            blockers: detect_blockers,
                        },
                        waiter.diag_ctx.clone(),
                    );
                }
            } else if previous_wait_info.allow_lock_with_conflict {
                // First owner change: clean up the registered edge and do
                // not Detect the new owner. Later changes are no-ops.
                // A cycle that needs the new edge is invisible until this
                // wait ends (capped by wait-for-lock-timeout) and retries.
                if !waiter.registered_blockers.is_empty() {
                    let removed = WaitTable::unregister_blockers(
                        edge_refs,
                        may_have_uncovered_edges,
                        lock_hash,
                        event.start_ts,
                        waiter.registered_blockers.drain(),
                    );
                    if !removed.is_empty() {
                        self.detector_scheduler.clean_up_wait_for(
                            event.start_ts,
                            LockWaitEdges {
                                lock_hash,
                                blockers: removed,
                            },
                        );
                    }
                    TASK_COUNTER_METRICS.drop_registered_edge.inc();
                }
            }
        }
    }

    fn handle_dump(&self, cb: Callback) {
        cb(self.wait_table.borrow().to_wait_for_entries());
    }

    fn handle_deadlock(
        &mut self,
        waiter_ts: TimeStamp,
        key: Vec<u8>,
        lock: LockDigest,
        deadlock_key_hash: u64,
        wait_chain: Vec<WaitForEntry>,
    ) {
        let (waiter, cleanup_edges, reissue_detect) = {
            let mut wait_table = self.wait_table.borrow_mut();
            match wait_table.take_waiter_by_lock_digest(lock, waiter_ts) {
                Some(mut waiter) => {
                    let lock_hash = waiter.wait_info.lock_digest.hash;
                    let removed = wait_table.unregister_waiter_blockers(
                        waiter_ts,
                        lock_hash,
                        &mut waiter.registered_blockers,
                    );
                    // Always emit idempotent CleanUpWaitFor for every final 1 -> 0
                    // reference so a delayed deadlock response selecting a newer
                    // token cannot strand the newer edge in DetectTable.
                    let cleanup_edges = (!removed.is_empty()).then_some(LockWaitEdges {
                        lock_hash,
                        blockers: removed,
                    });
                    // If another surviving token still owns `(lock_hash, waiter_ts, lock.ts)`,
                    // the rejected Detect was never inserted into DetectTable. Reissue Detect
                    // only if a survivor is still actively waiting on `lock.ts` (never reviving
                    // a former non-fair exclusive holder kept solely for cleanup); otherwise
                    // invalidate cached coverage so a future wait/update will re-Detect.
                    let reissue_detect = if wait_table
                        .edge_refs
                        .contains_key(&(lock_hash, waiter_ts, lock.ts))
                    {
                        let now_coarse = CoarseInstant::now_coarse();
                        let detect_ttl: Duration = self.default_wait_for_lock_timeout.into();
                        let new_expires_at = add_ttl(now_coarse, detect_ttl);
                        let WaitTable {
                            wait_table: by_key_txn,
                            waiter_pool,
                            edge_refs,
                            may_have_uncovered_edges,
                            reset_generation,
                            ..
                        } = &mut *wait_table;
                        let active_survivor =
                            by_key_txn.get(&(lock_hash, waiter_ts)).and_then(|tokens| {
                                tokens
                                    .iter()
                                    .filter_map(|token| {
                                        let survivor = &waiter_pool[token];
                                        (survivor.registered_blockers.contains(&lock.ts)
                                            && survivor.is_currently_waiting_on(lock.ts))
                                        .then_some(survivor)
                                    })
                                    .reduce(|best, s| {
                                        if s.deadline_coarse > best.deadline_coarse {
                                            s
                                        } else {
                                            best
                                        }
                                    })
                            });
                        let edge_ref = edge_refs.get_mut(&(lock_hash, waiter_ts, lock.ts)).unwrap();
                        if let Some(survivor) = active_survivor {
                            edge_ref.last_detect_at = now_coarse;
                            edge_ref.expires_at = Some(new_expires_at);
                            edge_ref.generation = *reset_generation;
                            if new_expires_at < survivor.deadline_coarse {
                                *may_have_uncovered_edges = true;
                            }
                            Some((
                                LockWaitEdges {
                                    lock_hash,
                                    blockers: smallvec![lock.ts],
                                },
                                survivor.diag_ctx.clone(),
                            ))
                        } else {
                            edge_ref.expires_at = None;
                            *may_have_uncovered_edges = true;
                            None
                        }
                    } else {
                        None
                    };
                    (Some(waiter), cleanup_edges, reissue_detect)
                }
                None => {
                    // Deadlock response was ignored (e.g. non-fair exclusive wait moved
                    // A -> B before response arrived): DetectTable rejected inserting
                    // `(lock.hash, waiter_ts, lock.ts)`, so invalidate any cached coverage.
                    if let Some(edge_ref) = wait_table
                        .edge_refs
                        .get_mut(&(lock.hash, waiter_ts, lock.ts))
                    {
                        edge_ref.expires_at = None;
                        wait_table.may_have_uncovered_edges = true;
                    }
                    (None, None, None)
                }
            }
        };
        if let Some(waiter) = waiter {
            if let Some(edges) = cleanup_edges {
                self.detector_scheduler.clean_up_wait_for(waiter_ts, edges);
            }
            if let Some((edges, diag_ctx)) = reissue_detect {
                self.detector_scheduler.detect(waiter_ts, edges, diag_ctx);
            }
            waiter.cancel_for_deadlock(lock, key, deadlock_key_hash, wait_chain);
        }
    }

    fn handle_config_change(&mut self, timeout: Option<ReadableDuration>) {
        if let Some(new_timeout) = timeout {
            let old_timeout = self.default_wait_for_lock_timeout;
            self.default_wait_for_lock_timeout = new_timeout;
            if new_timeout < old_timeout {
                let new_ttl: Duration = new_timeout.into();
                let now_coarse = CoarseInstant::now_coarse();
                let new_expires_at = add_ttl(now_coarse, new_ttl);
                let mut to_detect: Vec<(TimeStamp, LockWaitEdges, DiagnosticContext)> = Vec::new();
                {
                    let mut wait_table = self.wait_table.borrow_mut();
                    let WaitTable {
                        waiter_pool,
                        edge_refs,
                        may_have_uncovered_edges,
                        reset_generation,
                        ..
                    } = &mut *wait_table;
                    let reset_generation = *reset_generation;

                    if !edge_refs.is_empty() {
                        *may_have_uncovered_edges = true;
                    }
                    // Clamp every surviving edge under the smaller TTL (leaving
                    // already-invalidated or stale-generation entries intact);
                    // never inflate `expires_at` when TTL subsequently grows.
                    for edge_ref in edge_refs.values_mut() {
                        if let Some(exp) = edge_ref.valid_expires_at(reset_generation) {
                            let clamped = add_ttl(edge_ref.last_detect_at, new_ttl);
                            if clamped < exp {
                                edge_ref.expires_at = Some(clamped);
                            }
                        }
                    }
                    // Proactively renew surviving edges that are still actively
                    // awaited by a live waiter and whose clamped coverage no
                    // longer covers that waiter's deadline. Emit per-waiter so
                    // each waiter supplies its own `diag_ctx` only for blockers
                    // it currently waits on (never renewing former exclusive
                    // holders kept only for final cleanup).
                    let mut current_shared_blockers: HashSet<TimeStamp> = HashSet::default();
                    for waiter in waiter_pool.values() {
                        if waiter.registered_blockers.is_empty() {
                            continue;
                        }
                        let lock_hash = waiter.wait_info.lock_digest.hash;
                        let start_ts = waiter.start_ts;
                        let waiter_deadline = waiter.deadline_coarse;
                        let is_shared = waiter.wait_info.lock_info.is_shared_lock();
                        if is_shared {
                            current_shared_blockers.clear();
                            current_shared_blockers
                                .extend(waiter.wait_info.blocking_txns(start_ts));
                        }
                        let mut blockers: SmallVec<[TimeStamp; 1]> = SmallVec::new();
                        for &blocker in &waiter.registered_blockers {
                            let still_blocking = if is_shared {
                                current_shared_blockers.contains(&blocker)
                            } else {
                                waiter.wait_info.lock_digest.ts == blocker
                            };
                            if !still_blocking {
                                continue;
                            }
                            if let Some(edge_ref) =
                                edge_refs.get_mut(&(lock_hash, start_ts, blocker))
                            {
                                let needs_renewal = edge_ref
                                    .valid_expires_at(reset_generation)
                                    .is_none_or(|exp| {
                                        is_coarse_expired(exp, now_coarse)
                                            || (exp < waiter_deadline && exp < new_expires_at)
                                    });
                                if needs_renewal {
                                    edge_ref.last_detect_at = now_coarse;
                                    edge_ref.expires_at = Some(new_expires_at);
                                    edge_ref.generation = reset_generation;
                                    blockers.push(blocker);
                                }
                            }
                        }
                        if !blockers.is_empty() {
                            to_detect.push((
                                start_ts,
                                LockWaitEdges {
                                    lock_hash,
                                    blockers,
                                },
                                waiter.diag_ctx.clone(),
                            ));
                        }
                    }
                }
                for (start_ts, edges, diag_ctx) in to_detect {
                    self.detector_scheduler.detect(start_ts, edges, diag_ctx);
                }
            }
        }
        info!(
            "Waiter manager config changed";
            "default_wait_for_lock_timeout" => self.default_wait_for_lock_timeout.to_string(),
        );
    }

    fn handle_detector_reset(&mut self) {
        let mut wait_table = self.wait_table.borrow_mut();
        if !wait_table.edge_refs.is_empty() {
            wait_table.reset_generation = wait_table.reset_generation.wrapping_add(1);
            wait_table.may_have_uncovered_edges = true;
        }
    }
}

impl FutureRunnable<Task> for WaiterManager {
    fn run(&mut self, task: Task) {
        match task {
            Task::WaitFor {
                token,
                region_id,
                region_epoch,
                term,
                start_ts,
                wait_info,
                timeout,
                cancel_callback,
                diag_ctx,
                start_waiting_time,
                is_first_lock,
            } => {
                let waiter = Waiter::new(
                    region_id,
                    region_epoch,
                    term,
                    start_ts,
                    wait_info,
                    cancel_callback,
                    self.normalize_deadline(timeout),
                    diag_ctx,
                    start_waiting_time,
                );
                self.handle_wait_for(token, waiter, is_first_lock);
                TASK_COUNTER_METRICS.wait_for.inc();
            }
            Task::RemoveLockWait { token } => {
                self.handle_remove_lock_wait(token);
                TASK_COUNTER_METRICS.wake_up.inc();
            }
            Task::UpdateWaitFor { events } => {
                self.handle_update_wait_for(events);
                TASK_COUNTER_METRICS.update_wait_for.inc();
            }
            Task::Dump { cb } => {
                self.handle_dump(cb);
                TASK_COUNTER_METRICS.dump.inc();
            }
            Task::Deadlock {
                start_ts,
                key,
                lock,
                deadlock_key_hash,
                wait_chain,
            } => {
                self.handle_deadlock(start_ts, key, lock, deadlock_key_hash, wait_chain);
            }
            Task::ChangeConfig { timeout } => self.handle_config_change(timeout),
            Task::DetectorReset => self.handle_detector_reset(),
            #[cfg(any(test, feature = "testexport"))]
            Task::Validate(f) => f(
                self.default_wait_for_lock_timeout,
                // self.wake_up_delay_duration,
            ),
        }
    }
}

#[cfg(test)]
pub mod tests {
    use std::{
        sync::{Mutex, mpsc},
        thread::sleep,
        time::Duration,
    };

    use futures::{executor::block_on, future::FutureExt};
    use kvproto::kvrpcpb::LockInfo;
    use rand::prelude::*;
    use tikv_util::{
        config::ReadableDuration, future::paired_future_callback, time::InstantExt,
        worker::FutureWorker,
    };
    use txn_types::Key;

    use super::*;
    use crate::storage::txn::ErrorInner as TxnErrorInner;

    fn dummy_waiter(start_ts: TimeStamp, lock_ts: TimeStamp, hash: u64) -> Waiter {
        Waiter {
            start_ts,
            wait_info: KeyLockWaitInfo {
                key: Key::from_raw(b""),
                lock_digest: LockDigest { ts: lock_ts, hash },
                lock_info: Arc::new(Default::default()),
                allow_lock_with_conflict: false,
            },
            cancel_callback: Box::new(|_| ()),
            diag_ctx: DiagnosticContext::default(),
            delay: Delay::new(Instant::now()),
            deadline_coarse: CoarseInstant::now_coarse(),
            start_waiting_time: Instant::now(),
            last_updated_time: None,
            registered_blockers: HashSet::default(),
        }
    }

    pub(crate) fn assert_elapsed<F: FnOnce()>(f: F, min: u64, max: u64) {
        let now = Instant::now();
        f();
        let elapsed = now.saturating_elapsed();
        assert!(
            Duration::from_millis(min) <= elapsed && elapsed < Duration::from_millis(max),
            "elapsed: {:?}",
            elapsed
        );
    }

    #[test]
    fn test_delay() {
        let delay = Delay::new(Instant::now() + Duration::from_millis(100));
        assert_elapsed(
            || {
                block_on(delay.map(|not_cancelled| assert!(not_cancelled)));
            },
            50,
            200,
        );

        // Should reset timeout successfully with cloned delay.
        let delay = Delay::new(Instant::now() + Duration::from_millis(100));
        let delay_clone = delay.clone();
        delay_clone.reset(Instant::now() + Duration::from_millis(50));
        assert_elapsed(
            || {
                block_on(delay.map(|not_cancelled| assert!(not_cancelled)));
            },
            20,
            100,
        );

        // New deadline can't exceed the initial deadline.
        let delay = Delay::new(Instant::now() + Duration::from_millis(100));
        let delay_clone = delay.clone();
        delay_clone.reset(Instant::now() + Duration::from_millis(300));
        assert_elapsed(
            || {
                block_on(delay.map(|not_cancelled| assert!(not_cancelled)));
            },
            50,
            200,
        );

        // Cancel timer.
        let delay = Delay::new(Instant::now() + Duration::from_millis(100));
        let delay_clone = delay.clone();
        delay_clone.cancel();
        assert_elapsed(
            || {
                block_on(delay.map(|not_cancelled| assert!(!not_cancelled)));
            },
            0,
            200,
        );
    }

    // Make clippy happy.
    pub(crate) type WaiterCtx = (
        Waiter,
        LockInfo,
        futures::channel::oneshot::Receiver<StorageError>,
    );

    pub(crate) fn new_test_waiter(
        waiter_ts: TimeStamp,
        lock_ts: TimeStamp,
        lock_hash: u64,
    ) -> WaiterCtx {
        new_test_waiter_impl(waiter_ts, lock_ts, None, Some(lock_hash))
    }

    pub(crate) fn new_test_waiter_with_key(
        waiter_ts: TimeStamp,
        lock_ts: TimeStamp,
        key: &[u8],
    ) -> WaiterCtx {
        new_test_waiter_impl(waiter_ts, lock_ts, Some(key), None)
    }

    fn new_test_waiter_impl(
        waiter_ts: TimeStamp,
        lock_ts: TimeStamp,
        key: Option<&[u8]>,
        lock_hash: Option<u64>,
    ) -> WaiterCtx {
        let raw_key = key.unwrap_or(b"foo").to_vec();
        let lock_hash = lock_hash.unwrap_or_else(|| Key::from_raw(&raw_key).gen_hash());
        let primary = b"bar".to_vec();
        let mut info = LockInfo::default();
        info.set_key(raw_key.clone());
        info.set_lock_version(lock_ts.into_inner());
        info.set_primary_lock(primary);
        info.set_lock_ttl(3000);
        info.set_txn_size(16);
        let lock = LockDigest {
            ts: lock_ts,
            hash: lock_hash,
        };
        let (cb, f) = paired_future_callback();
        let waiter = Waiter::new(
            1,
            Default::default(),
            1,
            waiter_ts,
            KeyLockWaitInfo {
                key: Key::from_raw(&raw_key),
                lock_digest: lock,
                lock_info: Arc::new(info.clone()),
                allow_lock_with_conflict: false,
            },
            cb,
            Instant::now() + Duration::from_millis(3000),
            DiagnosticContext::default(),
            Instant::now(),
        );
        (waiter, info, f)
    }

    pub(crate) fn expect_key_is_locked(error: StorageError, lock_info: LockInfo) {
        match error {
            StorageError(box StorageErrorInner::Txn(TxnError(box TxnErrorInner::Mvcc(
                MvccError(box MvccErrorInner::KeyIsLocked(res)),
            )))) => assert_eq!(res, lock_info),
            e => panic!("unexpected error: {:?}", e),
        }
    }

    pub(crate) fn expect_deadlock(
        error: StorageError,
        waiter_ts: TimeStamp,
        mut lock_info: LockInfo,
        deadlock_hash: u64,
        expect_wait_chain: &[(u64, u64, &[u8], &[u8])], /* (waiter_ts, wait_for_ts, key,
                                                         * resource_group_tag) */
    ) {
        match error {
            StorageError(box StorageErrorInner::Txn(TxnError(box TxnErrorInner::Mvcc(
                MvccError(box MvccErrorInner::Deadlock {
                    start_ts,
                    lock_ts,
                    lock_key,
                    deadlock_key_hash,
                    wait_chain,
                }),
            )))) => {
                assert_eq!(start_ts, waiter_ts);
                assert_eq!(lock_ts, lock_info.get_lock_version().into());
                assert_eq!(lock_key, lock_info.take_key());
                assert_eq!(deadlock_key_hash, deadlock_hash);
                assert_eq!(
                    wait_chain.len(),
                    expect_wait_chain.len(),
                    "incorrect wait chain {:?}",
                    wait_chain
                );
                for (i, (entry, expect_entry)) in
                    wait_chain.iter().zip(expect_wait_chain.iter()).enumerate()
                {
                    assert_eq!(
                        entry.get_txn(),
                        expect_entry.0,
                        "item {} in wait chain mismatch",
                        i
                    );
                    assert_eq!(
                        entry.get_wait_for_txn(),
                        expect_entry.1,
                        "item {} in wait chain mismatch",
                        i
                    );
                    assert_eq!(
                        entry.get_key(),
                        expect_entry.2,
                        "item {} in wait chain mismatch",
                        i
                    );
                    assert_eq!(
                        entry.get_resource_group_tag(),
                        expect_entry.3,
                        "item {} in wait chain mismatch",
                        i
                    );
                }
            }
            e => panic!("unexpected error: {:?}", e),
        }
    }

    #[test]
    fn test_waiter_notify() {
        let (waiter, lock_info, f) = new_test_waiter(10.into(), 20.into(), 20);
        waiter.cancel_for_timeout();
        expect_key_is_locked(block_on(f).unwrap(), lock_info);

        // Deadlock
        let waiter_ts = TimeStamp::new(10);
        let (waiter, lock_info, f) = new_test_waiter(waiter_ts, 20.into(), 20);
        waiter.cancel_for_deadlock(
            LockDigest {
                ts: 20.into(),
                hash: 20,
            },
            b"foo".to_vec(),
            111,
            vec![],
        );
        expect_deadlock(block_on(f).unwrap(), waiter_ts, lock_info, 111, &[]);
    }

    #[test]
    fn test_waiter_on_timeout() {
        // The timeout handler should be invoked after timeout.
        let (waiter, ..) = new_test_waiter(10.into(), 20.into(), 20);
        waiter.reset_timeout(Instant::now() + Duration::from_millis(100));
        let (tx, rx) = mpsc::sync_channel(1);
        let f = waiter.on_timeout(move || tx.send(1).unwrap());
        assert_elapsed(|| block_on(f), 50, 200);
        rx.try_recv().unwrap();

        // The timeout handler shouldn't be invoked after waiter has been notified.
        let (waiter, ..) = new_test_waiter(10.into(), 20.into(), 20);
        waiter.reset_timeout(Instant::now() + Duration::from_millis(100));
        let (tx, rx) = mpsc::sync_channel(1);
        let f = waiter.on_timeout(move || tx.send(1).unwrap());
        waiter.cancel_for_timeout();
        assert_elapsed(|| block_on(f), 0, 200);
        rx.try_recv().unwrap_err();
    }

    #[test]
    fn test_wait_table_add_and_remove() {
        let mut wait_table = WaitTable::new(Arc::new(AtomicUsize::new(0)));
        let mut waiter_info = Vec::new();
        let mut rng = rand::thread_rng();
        for i in 0..20 {
            let waiter_ts = rng.gen::<u64>().into();
            let lock = LockDigest {
                ts: rng.gen::<u64>().into(),
                hash: rng.gen(),
            };
            wait_table.add_waiter(
                LockWaitToken(Some(i)),
                dummy_waiter(waiter_ts, lock.ts, lock.hash),
            );
            waiter_info.push((waiter_ts, lock));
        }
        assert_eq!(wait_table.count(), waiter_info.len());

        for (waiter_ts, lock) in waiter_info {
            let waiter = wait_table
                .take_waiter_by_lock_digest(lock, waiter_ts)
                .unwrap();
            assert_eq!(waiter.start_ts, waiter_ts);
            assert_eq!(waiter.wait_info.lock_digest, lock);
        }
        assert_eq!(wait_table.count(), 0);
        assert!(wait_table.wait_table.is_empty());
        assert!(
            wait_table
                .take_waiter_by_lock_digest(
                    LockDigest {
                        ts: TimeStamp::zero(),
                        hash: 0,
                    },
                    TimeStamp::zero(),
                )
                .is_none()
        );
    }

    #[test]
    fn test_delayed_deadlock_after_shared_to_exclusive_transition() {
        let mut table = WaitTable::new(Arc::new(AtomicUsize::new(1)));
        let token = LockWaitToken(Some(1));
        let mut waiter = dummy_waiter(10.into(), 0.into(), 123);
        let lock_info = Arc::make_mut(&mut waiter.wait_info.lock_info);
        lock_info.set_lock_type(kvproto::kvrpcpb::Op::SharedLock);
        for ts in [20, 30] {
            let mut member = LockInfo::default();
            member.set_lock_version(ts);
            lock_info.mut_shared_lock_infos().push(member);
        }
        let current = dummy_waiter(10.into(), 20.into(), 123).wait_info;
        table.add_waiter(token, waiter);
        table.update_waiter(token, current, Instant::now()).unwrap();
        assert!(
            table
                .take_waiter_by_lock_digest(
                    LockDigest {
                        ts: 30.into(),
                        hash: 123
                    },
                    10.into()
                )
                .is_none()
        );
        assert!(
            table
                .take_waiter_by_lock_digest(
                    LockDigest {
                        ts: 20.into(),
                        hash: 123
                    },
                    10.into()
                )
                .is_some()
        );
    }

    #[test]
    fn test_wait_table_is_empty() {
        let waiter_count = Arc::new(AtomicUsize::new(0));
        let mut wait_table = WaitTable::new(Arc::clone(&waiter_count));

        let lock = LockDigest {
            ts: 2.into(),
            hash: 2,
        };

        wait_table.add_waiter(
            LockWaitToken(Some(1)),
            dummy_waiter(1.into(), lock.ts, lock.hash),
        );
        // Increase waiter_count manually and assert the previous value is zero
        assert_eq!(waiter_count.fetch_add(1, Ordering::SeqCst), 0);
        wait_table
            .take_waiter_by_lock_digest(lock, 1.into())
            .unwrap();
        assert_eq!(waiter_count.load(Ordering::SeqCst), 0);
        // Removing a non-existed waiter shouldn't decrease waiter count.
        assert!(
            wait_table
                .take_waiter_by_lock_digest(lock, 1.into())
                .is_none()
        );
        assert_eq!(waiter_count.load(Ordering::SeqCst), 0);

        wait_table.add_waiter(
            LockWaitToken(Some(2)),
            dummy_waiter(1.into(), lock.ts, lock.hash),
        );
        wait_table.add_waiter(
            LockWaitToken(Some(3)),
            dummy_waiter(2.into(), lock.ts, lock.hash),
        );
        waiter_count.fetch_add(2, Ordering::SeqCst);
        wait_table.take_waiter(LockWaitToken(Some(3))).unwrap();
        assert_eq!(waiter_count.load(Ordering::SeqCst), 1);
        wait_table.take_waiter(LockWaitToken(Some(2))).unwrap();
        assert_eq!(waiter_count.load(Ordering::SeqCst), 0);
        // Removing a non-existed waiter shouldn't decrease waiter count.
        assert!(
            wait_table
                .take_waiter_by_lock_digest(lock, 1.into())
                .is_none()
        );
        assert_eq!(waiter_count.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn test_wait_table_to_wait_for_entries() {
        let mut wait_table = WaitTable::new(Arc::new(AtomicUsize::new(0)));
        assert!(wait_table.to_wait_for_entries().is_empty());

        for i in 1..5 {
            for j in 0..i {
                wait_table.add_waiter(
                    LockWaitToken(Some(i * 10 + j)),
                    dummy_waiter((i * 10 + j).into(), i.into(), j),
                );
            }
        }

        let mut wait_for_enties = wait_table.to_wait_for_entries();
        wait_for_enties.sort_by_key(|e| e.txn);
        wait_for_enties.reverse();
        for i in 1..5 {
            for j in 0..i {
                let e = wait_for_enties.pop().unwrap();
                assert_eq!(e.get_txn(), i * 10 + j);
                assert_eq!(e.get_wait_for_txn(), i);
                assert_eq!(e.get_key_hash(), j);
            }
        }
        assert!(wait_for_enties.is_empty());
    }

    #[test]
    fn test_shared_wait_diagnostics_include_mode_and_other_blockers() {
        let counter = Arc::new(AtomicUsize::new(1));
        let mut table = WaitTable::new(counter);
        let mut waiter = dummy_waiter(10.into(), 0.into(), 42);
        waiter.diag_ctx.requested_lock_mode = kvproto::deadlock::RequestedLockMode::Upgrade;
        let lock_info = Arc::make_mut(&mut waiter.wait_info.lock_info);
        lock_info.set_lock_type(kvproto::kvrpcpb::Op::SharedLock);
        lock_info.set_shared_lock_infos(
            [10, 20, 30]
                .into_iter()
                .map(|ts| LockInfo {
                    lock_version: ts,
                    ..Default::default()
                })
                .collect(),
        );
        table.add_waiter(LockWaitToken(Some(1)), waiter);
        let entries = table.to_wait_for_entries();
        assert_eq!(
            entries.iter().map(|e| e.wait_for_txn).collect::<Vec<_>>(),
            [20, 30]
        );
        assert!(
            entries
                .iter()
                .all(|e| e.get_requested_lock_mode()
                    == kvproto::deadlock::RequestedLockMode::Upgrade)
        );
        assert!(
            table
                .take_waiter_by_lock_digest(
                    LockDigest {
                        hash: 42,
                        ts: 40.into()
                    },
                    10.into()
                )
                .is_none()
        );
        assert!(
            table
                .take_waiter_by_lock_digest(
                    LockDigest {
                        hash: 42,
                        ts: 20.into()
                    },
                    10.into()
                )
                .is_some()
        );
    }

    fn start_waiter_manager(
        wait_for_lock_timeout: u64,
        wake_up_delay_duration: u64,
    ) -> (FutureWorker<Task>, Scheduler) {
        let detect_worker = FutureWorker::new("dummy-deadlock");
        let detector_scheduler = DetectorScheduler::new(detect_worker.scheduler());

        let cfg = Config {
            wait_for_lock_timeout: ReadableDuration::millis(wait_for_lock_timeout),
            wake_up_delay_duration: ReadableDuration::millis(wake_up_delay_duration),
            ..Default::default()
        };
        let mut waiter_mgr_worker = FutureWorker::new("test-waiter-manager");
        let waiter_mgr_runner =
            WaiterManager::new(Arc::new(AtomicUsize::new(0)), detector_scheduler, &cfg);
        let waiter_mgr_scheduler = Scheduler::new(waiter_mgr_worker.scheduler());
        waiter_mgr_worker.start(waiter_mgr_runner).unwrap();
        (waiter_mgr_worker, waiter_mgr_scheduler)
    }

    #[test]
    fn test_waiter_manager_timeout() {
        let (mut worker, scheduler) = start_waiter_manager(1000, 100);

        // Default timeout
        let (waiter, lock_info, f) = new_test_waiter(10.into(), 20.into(), 20);
        scheduler.wait_for(
            LockWaitToken(Some(1)),
            1,
            RegionEpoch::default(),
            1,
            waiter.start_ts,
            waiter.wait_info,
            WaitTimeout::Millis(1000),
            waiter.cancel_callback,
            DiagnosticContext::default(),
            false,
        );
        assert_elapsed(
            || expect_key_is_locked(block_on(f).unwrap(), lock_info),
            900,
            1200,
        );

        // Custom timeout
        let (waiter, lock_info, f) = new_test_waiter(20.into(), 30.into(), 30);
        scheduler.wait_for(
            LockWaitToken(Some(2)),
            1,
            RegionEpoch::default(),
            1,
            waiter.start_ts,
            waiter.wait_info,
            WaitTimeout::Millis(100),
            waiter.cancel_callback,
            DiagnosticContext::default(),
            false,
        );
        assert_elapsed(
            || expect_key_is_locked(block_on(f).unwrap(), lock_info),
            50,
            300,
        );

        // Timeout can't exceed wait_for_lock_timeout
        let (waiter, lock_info, f) = new_test_waiter(30.into(), 40.into(), 40);
        scheduler.wait_for(
            LockWaitToken(Some(3)),
            1,
            RegionEpoch::default(),
            1,
            waiter.start_ts,
            waiter.wait_info,
            WaitTimeout::Millis(3000),
            waiter.cancel_callback,
            DiagnosticContext::default(),
            false,
        );
        assert_elapsed(
            || expect_key_is_locked(block_on(f).unwrap(), lock_info),
            900,
            1200,
        );

        worker.stop().unwrap();
    }

    #[test]
    fn test_waiter_manager_deadlock() {
        let (mut worker, scheduler) = start_waiter_manager(1000, 100);
        let (waiter_ts, lock) = (
            10.into(),
            LockDigest {
                ts: 20.into(),
                hash: 20,
            },
        );
        let register = |token| {
            let (waiter, lock_info, f) = new_test_waiter(waiter_ts, lock.ts, lock.hash);
            scheduler.wait_for(
                token,
                1,
                RegionEpoch::default(),
                1,
                waiter.start_ts,
                waiter.wait_info,
                WaitTimeout::Millis(1000),
                waiter.cancel_callback,
                DiagnosticContext::default(),
                false,
            );
            (lock_info, f)
        };
        let (lock_info, f) = register(LockWaitToken(Some(1)));
        let duplicate = LockWaitToken(Some(2));
        let (_, evicted) = register(duplicate);
        scheduler.remove_lock_wait(duplicate);
        // Eviction finishes the newer wait without canceling the older request.
        block_on(evicted).unwrap_err();
        scheduler.deadlock(waiter_ts, b"foo".to_vec(), lock, 30, vec![]);
        assert_elapsed(
            || expect_deadlock(block_on(f).unwrap(), waiter_ts, lock_info, 30, &[]),
            0,
            200,
        );
        worker.stop().unwrap();
    }

    #[test]
    fn test_duration_to_last_update() {
        let (mut worker, scheduler) = start_waiter_manager(1000, 100);
        let key = Key::from_raw(b"foo");
        let (waiter_ts, lock) = (
            10.into(),
            LockDigest {
                ts: 20.into(),
                hash: key.gen_hash(),
            },
        );
        // waiter1 is updated when waiting, while waiter2(f2) is not.
        let (waiter1, ..) = new_test_waiter_with_key(waiter_ts, lock.ts, &key.to_raw().unwrap());
        let (waiter2, _, f2) = new_test_waiter_with_key(100.into(), 100.into(), "foo".as_bytes());
        scheduler.wait_for(
            LockWaitToken(Some(1)),
            1,
            RegionEpoch::default(),
            1,
            waiter1.start_ts,
            waiter1.wait_info,
            WaitTimeout::Millis(1000),
            waiter1.cancel_callback,
            DiagnosticContext::default(),
            false,
        );
        scheduler.wait_for(
            LockWaitToken(Some(2)),
            1,
            RegionEpoch::default(),
            1,
            waiter2.start_ts,
            waiter2.wait_info,
            WaitTimeout::Millis(1000),
            waiter2.cancel_callback,
            DiagnosticContext::default(),
            false,
        );

        // then update waiter
        sleep(Duration::from_millis(500));
        let event = UpdateWaitForEvent {
            token: LockWaitToken(Some(1)),
            start_ts: waiter1.start_ts,
            is_first_lock: false,
            wait_info: KeyLockWaitInfo {
                key: key.clone(),
                lock_digest: Default::default(),
                lock_info: Arc::new(LockInfo {
                    key: key.to_raw().unwrap(),
                    ..Default::default()
                }),
                allow_lock_with_conflict: false,
            },
        };
        scheduler.update_wait_for(vec![event]);

        assert_elapsed(
            || match block_on(f2).unwrap() {
                StorageError(box StorageErrorInner::Txn(TxnError(box TxnErrorInner::Mvcc(
                    MvccError(box MvccErrorInner::KeyIsLocked(res)),
                )))) => {
                    assert_eq!(res.duration_to_last_update_ms, 0);
                }
                e => panic!("unexpected error: {:?}", e),
            },
            400,
            600,
        );

        worker.stop().unwrap();
    }

    /// Counts Detect / CleanUpWaitFor tasks scheduled to the deadlock detector.
    /// Used to reproduce tikv#19846 (unbounded 2N fan-out per owner change)
    /// and to check that owner-change updates no longer grow with waiter count.
    struct CountingDetector {
        detect: Arc<AtomicUsize>,
        cleanup_wait_for: Arc<AtomicUsize>,
        detect_lock_ts: Arc<Mutex<Vec<u64>>>,
        cleanup_lock_ts: Arc<Mutex<Vec<u64>>>,
    }

    impl FutureRunnable<crate::server::lock_manager::deadlock::Task> for CountingDetector {
        fn run(&mut self, task: crate::server::lock_manager::deadlock::Task) {
            use crate::server::lock_manager::deadlock::{DetectType, Task as DetectorTask};
            match task {
                DetectorTask::Detect { tp, edges, .. } => {
                    let blockers: Vec<u64> = edges
                        .as_ref()
                        .map(|e| e.blockers.iter().map(|ts| ts.into_inner()).collect())
                        .unwrap_or_default();
                    match tp {
                        DetectType::Detect => {
                            self.detect.fetch_add(1, Ordering::SeqCst);
                            self.detect_lock_ts.lock().unwrap().extend(blockers);
                        }
                        DetectType::CleanUpWaitFor => {
                            self.cleanup_wait_for.fetch_add(1, Ordering::SeqCst);
                            self.cleanup_lock_ts.lock().unwrap().extend(blockers);
                        }
                        DetectType::CleanUp => {}
                    }
                }
                DetectorTask::Validate(f) => f(0),
                _ => {}
            }
        }
    }

    struct DetectorCounters {
        detect: Arc<AtomicUsize>,
        cleanup_wait_for: Arc<AtomicUsize>,
        detect_lock_ts: Arc<Mutex<Vec<u64>>>,
        cleanup_lock_ts: Arc<Mutex<Vec<u64>>>,
        detect_scheduler: DetectorScheduler,
        detect_worker: FutureWorker<crate::server::lock_manager::deadlock::Task>,
    }

    fn flush_detector_counting(counters: &DetectorCounters) {
        let (tx, rx) = mpsc::channel();
        counters.detect_scheduler.validate(Box::new(move |_| {
            tx.send(()).unwrap();
        }));
        rx.recv().unwrap();
    }

    fn start_waiter_manager_counting(
        wait_for_lock_timeout: u64,
    ) -> (FutureWorker<Task>, Scheduler, DetectorCounters) {
        let detect = Arc::new(AtomicUsize::new(0));
        let cleanup_wait_for = Arc::new(AtomicUsize::new(0));
        let detect_lock_ts = Arc::new(Mutex::new(Vec::new()));
        let cleanup_lock_ts = Arc::new(Mutex::new(Vec::new()));
        let mut detect_worker = FutureWorker::new("counting-deadlock");
        let detector_scheduler = DetectorScheduler::new(detect_worker.scheduler());
        detect_worker
            .start(CountingDetector {
                detect: detect.clone(),
                cleanup_wait_for: cleanup_wait_for.clone(),
                detect_lock_ts: detect_lock_ts.clone(),
                cleanup_lock_ts: cleanup_lock_ts.clone(),
            })
            .unwrap();

        let cfg = Config {
            wait_for_lock_timeout: ReadableDuration::millis(wait_for_lock_timeout),
            ..Default::default()
        };
        let mut waiter_mgr_worker = FutureWorker::new("test-waiter-manager");
        let waiter_mgr_runner = WaiterManager::new(
            Arc::new(AtomicUsize::new(0)),
            detector_scheduler.clone(),
            &cfg,
        );
        let waiter_mgr_scheduler = Scheduler::new(waiter_mgr_worker.scheduler());
        waiter_mgr_worker.start(waiter_mgr_runner).unwrap();
        (
            waiter_mgr_worker,
            waiter_mgr_scheduler,
            DetectorCounters {
                detect,
                cleanup_wait_for,
                detect_lock_ts,
                cleanup_lock_ts,
                detect_scheduler: detector_scheduler,
                detect_worker,
            },
        )
    }

    fn wait_for_counts(counters: &DetectorCounters, expect_detect: usize, expect_cleanup: usize) {
        for _ in 0..100 {
            if counters.detect.load(Ordering::SeqCst) == expect_detect
                && counters.cleanup_wait_for.load(Ordering::SeqCst) == expect_cleanup
            {
                return;
            }
            sleep(Duration::from_millis(10));
        }
        panic!(
            "timeout waiting for detect={}, cleanup={}; got detect={}, cleanup={}",
            expect_detect,
            expect_cleanup,
            counters.detect.load(Ordering::SeqCst),
            counters.cleanup_wait_for.load(Ordering::SeqCst)
        );
    }

    fn flush_waiter_mgr(scheduler: &Scheduler) {
        let (tx, rx) = mpsc::channel();
        scheduler.validate(Box::new(move |_| {
            tx.send(()).unwrap();
        }));
        rx.recv().unwrap();
    }

    fn new_fair_test_waiter(waiter_ts: TimeStamp, lock_ts: TimeStamp, key: &[u8]) -> WaiterCtx {
        let (mut waiter, info, f) = new_test_waiter_with_key(waiter_ts, lock_ts, key);
        waiter.wait_info.allow_lock_with_conflict = true;
        (waiter, info, f)
    }

    fn owner_update_event(
        token: u64,
        start_ts: TimeStamp,
        key: &Key,
        new_lock_ts: TimeStamp,
        fair: bool,
        is_first_lock: bool,
    ) -> UpdateWaitForEvent {
        let raw = key.to_raw().unwrap();
        UpdateWaitForEvent {
            token: LockWaitToken(Some(token)),
            start_ts,
            is_first_lock,
            wait_info: KeyLockWaitInfo {
                key: key.clone(),
                lock_digest: LockDigest {
                    ts: new_lock_ts,
                    hash: key.gen_hash(),
                },
                lock_info: Arc::new(LockInfo {
                    key: raw,
                    lock_version: new_lock_ts.into_inner(),
                    ..Default::default()
                }),
                allow_lock_with_conflict: fair,
            },
        }
    }

    /// N fair waiters × many owner changes produces N initial Detects, N
    /// Cleanups of the original edge, and zero Detects from update_wait_for.
    /// Message count does not grow with owner-change count (tikv#19846).
    #[test]
    fn test_fair_waiter_detector_rpc_bounded_across_owner_changes() {
        let (mut worker, scheduler, mut counters) = start_waiter_manager_counting(10_000);
        let raw_key = b"hot";
        let key = Key::from_raw(raw_key);
        let n = 20usize;
        let initial_lock_ts = 100u64;
        let owner_changes = 5usize;

        for i in 0..n {
            let waiter_ts = TimeStamp::new(1000 + i as u64);
            let (waiter, ..) = new_fair_test_waiter(waiter_ts, initial_lock_ts.into(), raw_key);
            scheduler.wait_for(
                LockWaitToken(Some(i as u64 + 1)),
                1,
                RegionEpoch::default(),
                1,
                waiter.start_ts,
                waiter.wait_info,
                WaitTimeout::Millis(10_000),
                waiter.cancel_callback,
                DiagnosticContext::default(),
                false,
            );
        }
        flush_waiter_mgr(&scheduler);
        // WaiterManager emits one initial Detect per distinct waiter on wait_for.
        wait_for_counts(&counters, n, 0);

        for step in 1..=owner_changes {
            let new_ts = TimeStamp::new(initial_lock_ts + step as u64);
            let events: Vec<_> = (0..n)
                .map(|i| {
                    owner_update_event(
                        i as u64 + 1,
                        TimeStamp::new(1000 + i as u64),
                        &key,
                        new_ts,
                        true,
                        false,
                    )
                })
                .collect();
            scheduler.update_wait_for(events);
            flush_waiter_mgr(&scheduler);
            // First owner change: one Cleanup of the registered edge per waiter.
            // Later changes: no more detector RPC.
            wait_for_counts(&counters, n, n);
        }

        assert_eq!(counters.detect.load(Ordering::SeqCst), n);
        assert_eq!(counters.cleanup_wait_for.load(Ordering::SeqCst), n);
        let cleaned = counters.cleanup_lock_ts.lock().unwrap().clone();
        assert_eq!(cleaned.len(), n);
        assert!(
            cleaned.iter().all(|ts| *ts == initial_lock_ts),
            "cleanup must use the registered edge, got {:?}",
            cleaned
        );

        // Edge already cleaned on the first owner change: leaving must not
        // emit another Cleanup of the updated owner.
        for i in 0..n {
            scheduler.remove_lock_wait(LockWaitToken(Some(i as u64 + 1)));
        }
        flush_waiter_mgr(&scheduler);
        wait_for_counts(&counters, n, n);

        worker.stop().unwrap();
        counters.detect_worker.stop().unwrap();
    }

    #[test]
    fn test_non_fair_waiter_skips_detector_on_owner_change() {
        let (mut worker, scheduler, mut counters) = start_waiter_manager_counting(10_000);
        let raw_key = b"hot";
        let key = Key::from_raw(raw_key);
        let (waiter, ..) = new_test_waiter_with_key(10.into(), 100.into(), raw_key);
        scheduler.wait_for(
            LockWaitToken(Some(1)),
            1,
            RegionEpoch::default(),
            1,
            waiter.start_ts,
            waiter.wait_info,
            WaitTimeout::Millis(10_000),
            waiter.cancel_callback,
            DiagnosticContext::default(),
            false,
        );
        flush_waiter_mgr(&scheduler);
        wait_for_counts(&counters, 1, 0);
        scheduler.update_wait_for(vec![owner_update_event(
            1,
            10.into(),
            &key,
            200.into(),
            false,
            false,
        )]);
        flush_waiter_mgr(&scheduler);
        wait_for_counts(&counters, 1, 0);
        // Leave must Cleanup the registered owner (100), not the updated 200.
        scheduler.remove_lock_wait(LockWaitToken(Some(1)));
        flush_waiter_mgr(&scheduler);
        wait_for_counts(&counters, 1, 1);
        assert_eq!(counters.cleanup_lock_ts.lock().unwrap().as_slice(), &[100]);
        worker.stop().unwrap();
        counters.detect_worker.stop().unwrap();
    }

    #[test]
    fn test_fair_waiter_cleanup_registered_edge_if_owner_never_changed() {
        let (mut worker, scheduler, mut counters) = start_waiter_manager_counting(10_000);
        let raw_key = b"hot";
        let (waiter, ..) = new_fair_test_waiter(10.into(), 100.into(), raw_key);
        scheduler.wait_for(
            LockWaitToken(Some(1)),
            1,
            RegionEpoch::default(),
            1,
            waiter.start_ts,
            waiter.wait_info,
            WaitTimeout::Millis(10_000),
            waiter.cancel_callback,
            DiagnosticContext::default(),
            false,
        );
        flush_waiter_mgr(&scheduler);
        scheduler.remove_lock_wait(LockWaitToken(Some(1)));
        flush_waiter_mgr(&scheduler);
        wait_for_counts(&counters, 1, 1);
        assert_eq!(counters.cleanup_lock_ts.lock().unwrap().as_slice(), &[100]);
        worker.stop().unwrap();
        counters.detect_worker.stop().unwrap();
    }

    #[test]
    fn test_first_lock_does_not_register_or_drop_edge() {
        let (mut worker, scheduler, mut counters) = start_waiter_manager_counting(10_000);
        let raw_key = b"hot";
        let key = Key::from_raw(raw_key);
        let (waiter, ..) = new_fair_test_waiter(10.into(), 100.into(), raw_key);
        scheduler.wait_for(
            LockWaitToken(Some(1)),
            1,
            RegionEpoch::default(),
            1,
            waiter.start_ts,
            waiter.wait_info,
            WaitTimeout::Millis(10_000),
            waiter.cancel_callback,
            DiagnosticContext::default(),
            true,
        );
        flush_waiter_mgr(&scheduler);
        scheduler.update_wait_for(vec![owner_update_event(
            1,
            10.into(),
            &key,
            200.into(),
            true,
            true,
        )]);
        flush_waiter_mgr(&scheduler);
        scheduler.remove_lock_wait(LockWaitToken(Some(1)));
        flush_waiter_mgr(&scheduler);
        wait_for_counts(&counters, 0, 0);
        worker.stop().unwrap();
        counters.detect_worker.stop().unwrap();
    }

    #[test]
    fn test_edge_refcount_preserves_shared_overlap_on_duplicate_wait_removal() {
        let mut table = WaitTable::new(Arc::new(AtomicUsize::new(2)));
        let now = CoarseInstant::now_coarse();
        let deadline = add_ttl(now, Duration::from_secs(10));
        let ttl = Duration::from_secs(10);
        let make_shared_waiter = |holders: &[u64]| {
            let mut waiter = dummy_waiter(10.into(), 0.into(), 42);
            let lock_info = Arc::make_mut(&mut waiter.wait_info.lock_info);
            lock_info.set_lock_type(kvproto::kvrpcpb::Op::SharedLock);
            lock_info.set_shared_lock_infos(
                holders
                    .iter()
                    .map(|&ts| LockInfo {
                        lock_version: ts,
                        ..Default::default()
                    })
                    .collect(),
            );
            waiter
        };
        let mut w1 = make_shared_waiter(&[20, 30, 20]); // duplicate holder 20 must deduplicate
        let det1 = WaitTable::register_blockers(
            &mut table.edge_refs,
            &mut table.may_have_uncovered_edges,
            table.reset_generation,
            42,
            10.into(),
            &mut w1.registered_blockers,
            w1.wait_info.blocking_txns(10.into()),
            now,
            deadline,
            ttl,
        );
        assert_eq!(det1.as_slice(), &[TimeStamp::new(20), TimeStamp::new(30)]);
        table.add_waiter(LockWaitToken(Some(1)), w1);

        let mut w2 = make_shared_waiter(&[20, 40]);
        let det2 = WaitTable::register_blockers(
            &mut table.edge_refs,
            &mut table.may_have_uncovered_edges,
            table.reset_generation,
            42,
            10.into(),
            &mut w2.registered_blockers,
            w2.wait_info.blocking_txns(10.into()),
            now,
            deadline,
            ttl,
        );
        // Edge 20 is already covered with identical deadline; only 40 is new.
        assert_eq!(det2.as_slice(), &[TimeStamp::new(40)]);
        table.add_waiter(LockWaitToken(Some(2)), w2);

        let mut removed = table.take_waiter(LockWaitToken(Some(2))).unwrap();
        let cleanup1 =
            table.unregister_waiter_blockers(10.into(), 42, &mut removed.registered_blockers);
        assert_eq!(cleanup1.as_slice(), &[TimeStamp::new(40)]);

        let mut last = table.take_waiter(LockWaitToken(Some(1))).unwrap();
        let mut cleanup2 =
            table.unregister_waiter_blockers(10.into(), 42, &mut last.registered_blockers);
        cleanup2.sort();
        assert_eq!(
            cleanup2.as_slice(),
            &[TimeStamp::new(20), TimeStamp::new(30)]
        );
        assert!(table.edge_refs.is_empty());
    }

    #[test]
    fn test_shared_lock_update_emits_delta_only() {
        let (mut worker, scheduler, mut counters) = start_waiter_manager_counting(60_000);
        let raw_key = b"hot_shared_delta";
        let h = 1024usize;
        let w = 16usize;
        let holders_full: Vec<u64> = (1..=(h as u64)).collect();
        let holders_minus_1: Vec<u64> = (1..=((h - 1) as u64)).collect();
        let wi_full = make_shared_wait_info_for_bench(raw_key, &holders_full);
        let wi_minus_1 = make_shared_wait_info_for_bench(raw_key, &holders_minus_1);

        for i in 0..w {
            scheduler.wait_for(
                LockWaitToken(Some(i as u64 + 1)),
                1,
                RegionEpoch::default(),
                1,
                TimeStamp::new(100_000 + i as u64),
                wi_full.clone(),
                WaitTimeout::Millis(60_000),
                Box::new(|_| ()),
                DiagnosticContext::default(),
                false,
            );
        }
        flush_waiter_mgr(&scheduler);
        flush_detector_counting(&counters);
        assert_eq!(counters.detect.load(Ordering::SeqCst), w);
        assert_eq!(counters.detect_lock_ts.lock().unwrap().len(), w * h);
        assert_eq!(counters.cleanup_wait_for.load(Ordering::SeqCst), 0);
        counters.detect_lock_ts.lock().unwrap().clear();

        let make_events = |wi: &KeyLockWaitInfo| -> Vec<UpdateWaitForEvent> {
            (0..w)
                .map(|i| UpdateWaitForEvent {
                    token: LockWaitToken(Some(i as u64 + 1)),
                    start_ts: TimeStamp::new(100_000 + i as u64),
                    is_first_lock: false,
                    wait_info: wi.clone(),
                })
                .collect()
        };

        // 1. No-op update with identical holder set emits 0 tasks.
        scheduler.update_wait_for(make_events(&wi_full));
        flush_waiter_mgr(&scheduler);
        flush_detector_counting(&counters);
        assert_eq!(counters.detect.load(Ordering::SeqCst), w);
        assert_eq!(counters.cleanup_wait_for.load(Ordering::SeqCst), 0);

        // 2. Single reader leaves (1024 -> 1023): emits w CleanUpWaitFor tasks of 1
        //    blocker each (16 edge ops, 0 Detects).
        scheduler.update_wait_for(make_events(&wi_minus_1));
        flush_waiter_mgr(&scheduler);
        flush_detector_counting(&counters);
        assert_eq!(counters.detect.load(Ordering::SeqCst), w);
        assert_eq!(counters.cleanup_wait_for.load(Ordering::SeqCst), w);
        {
            let mut cleaned = counters.cleanup_lock_ts.lock().unwrap();
            assert_eq!(cleaned.len(), w);
            assert!(cleaned.iter().all(|&ts| ts == h as u64));
            cleaned.clear();
        }

        // 3. Single reader joins (1023 -> 1024): emits w Detect tasks of 1 blocker each
        //    (16 edge ops, 0 CleanUps).
        scheduler.update_wait_for(make_events(&wi_full));
        flush_waiter_mgr(&scheduler);
        flush_detector_counting(&counters);
        assert_eq!(counters.detect.load(Ordering::SeqCst), 2 * w);
        assert_eq!(counters.cleanup_wait_for.load(Ordering::SeqCst), w);
        {
            let detected = counters.detect_lock_ts.lock().unwrap();
            assert_eq!(detected.len(), w);
            assert!(detected.iter().all(|&ts| ts == h as u64));
        }

        for i in 0..w {
            scheduler.remove_lock_wait(LockWaitToken(Some(i as u64 + 1)));
        }
        flush_waiter_mgr(&scheduler);
        flush_detector_counting(&counters);
        assert_eq!(counters.cleanup_wait_for.load(Ordering::SeqCst), 2 * w);

        worker.stop().unwrap();
        counters.detect_worker.stop().unwrap();
    }

    #[test]
    fn test_duplicate_waiter_ttl_refresh_on_later_deadline() {
        let (mut worker, scheduler, mut counters) = start_waiter_manager_counting(200);
        let raw_key = b"dup_ttl";
        let wi = make_shared_wait_info_for_bench(raw_key, &[20, 30]);

        // Token 1 registers edges [20, 30] with default 200ms timeout.
        scheduler.wait_for(
            LockWaitToken(Some(1)),
            1,
            RegionEpoch::default(),
            1,
            10.into(),
            wi.clone(),
            WaitTimeout::Default,
            Box::new(|_| ()),
            DiagnosticContext::default(),
            false,
        );
        flush_waiter_mgr(&scheduler);
        flush_detector_counting(&counters);
        assert_eq!(counters.detect.load(Ordering::SeqCst), 1);
        assert_eq!(counters.detect_lock_ts.lock().unwrap().len(), 2);

        // Wait so Token 2's deadline extends beyond Token 1's last_detect_at +
        // default_timeout.
        sleep(Duration::from_millis(50));
        scheduler.wait_for(
            LockWaitToken(Some(2)),
            1,
            RegionEpoch::default(),
            1,
            10.into(),
            wi.clone(),
            WaitTimeout::Default,
            Box::new(|_| ()),
            DiagnosticContext::default(),
            false,
        );
        flush_waiter_mgr(&scheduler);
        flush_detector_counting(&counters);
        // Token 2 must emit a TTL refresh Detect for [20, 30].
        assert_eq!(counters.detect.load(Ordering::SeqCst), 2);
        assert_eq!(counters.detect_lock_ts.lock().unwrap().len(), 4);

        // Token 3 arrives with a shorter deadline (50ms) covered by Token 2's TTL -> no
        // redundant Detect.
        scheduler.wait_for(
            LockWaitToken(Some(3)),
            1,
            RegionEpoch::default(),
            1,
            10.into(),
            wi,
            WaitTimeout::Millis(50),
            Box::new(|_| ()),
            DiagnosticContext::default(),
            false,
        );
        flush_waiter_mgr(&scheduler);
        flush_detector_counting(&counters);
        assert_eq!(counters.detect.load(Ordering::SeqCst), 2);

        // Removing Token 1 and Token 3 must preserve edges (refcount 3 -> 2 -> 1).
        scheduler.remove_lock_wait(LockWaitToken(Some(1)));
        scheduler.remove_lock_wait(LockWaitToken(Some(3)));
        flush_waiter_mgr(&scheduler);
        flush_detector_counting(&counters);
        assert_eq!(counters.cleanup_wait_for.load(Ordering::SeqCst), 0);

        // Removing the last surviving token (Token 2) cleans up [20, 30].
        scheduler.remove_lock_wait(LockWaitToken(Some(2)));
        flush_waiter_mgr(&scheduler);
        flush_detector_counting(&counters);
        assert_eq!(counters.cleanup_wait_for.load(Ordering::SeqCst), 1);
        let mut cleaned = counters.cleanup_lock_ts.lock().unwrap().clone();
        cleaned.sort();
        assert_eq!(cleaned, vec![20, 30]);

        worker.stop().unwrap();
        counters.detect_worker.stop().unwrap();
    }

    #[test]
    fn test_shared_and_exclusive_transitions_via_delta() {
        let (mut worker, scheduler, mut counters) = start_waiter_manager_counting(10_000);
        let raw_key = b"mode_switch";
        let key = Key::from_raw(raw_key);
        let wi_shared_20_30 = make_shared_wait_info_for_bench(raw_key, &[20, 30]);
        let wi_shared_20_40 = make_shared_wait_info_for_bench(raw_key, &[20, 40]);

        scheduler.wait_for(
            LockWaitToken(Some(1)),
            1,
            RegionEpoch::default(),
            1,
            10.into(),
            wi_shared_20_30,
            WaitTimeout::Millis(10_000),
            Box::new(|_| ()),
            DiagnosticContext::default(),
            false,
        );
        flush_waiter_mgr(&scheduler);
        flush_detector_counting(&counters);
        assert_eq!(counters.detect.load(Ordering::SeqCst), 1);
        counters.detect_lock_ts.lock().unwrap().clear();

        // Shared [20, 30] -> Exclusive 20: cleans up only 30, emits 0 Detects.
        scheduler.update_wait_for(vec![owner_update_event(
            1,
            10.into(),
            &key,
            20.into(),
            false,
            false,
        )]);
        flush_waiter_mgr(&scheduler);
        flush_detector_counting(&counters);
        assert_eq!(counters.detect.load(Ordering::SeqCst), 1);
        assert_eq!(counters.cleanup_wait_for.load(Ordering::SeqCst), 1);
        assert_eq!(counters.cleanup_lock_ts.lock().unwrap().as_slice(), &[30]);
        counters.cleanup_lock_ts.lock().unwrap().clear();

        // Exclusive 20 -> Shared [20, 40]: detects only 40, emits 0 CleanUps.
        scheduler.update_wait_for(vec![UpdateWaitForEvent {
            token: LockWaitToken(Some(1)),
            start_ts: 10.into(),
            is_first_lock: false,
            wait_info: wi_shared_20_40,
        }]);
        flush_waiter_mgr(&scheduler);
        flush_detector_counting(&counters);
        assert_eq!(counters.detect.load(Ordering::SeqCst), 2);
        assert_eq!(counters.detect_lock_ts.lock().unwrap().as_slice(), &[40]);
        assert_eq!(counters.cleanup_wait_for.load(Ordering::SeqCst), 1);
        counters.detect_lock_ts.lock().unwrap().clear();

        // Shared [20, 40] -> Exclusive 50: cleans up [20, 40], detects 50.
        scheduler.update_wait_for(vec![owner_update_event(
            1,
            10.into(),
            &key,
            50.into(),
            false,
            false,
        )]);
        flush_waiter_mgr(&scheduler);
        flush_detector_counting(&counters);
        assert_eq!(counters.detect.load(Ordering::SeqCst), 3);
        assert_eq!(counters.detect_lock_ts.lock().unwrap().as_slice(), &[50]);
        assert_eq!(counters.cleanup_wait_for.load(Ordering::SeqCst), 2);
        let mut cleaned = counters.cleanup_lock_ts.lock().unwrap().clone();
        cleaned.sort();
        assert_eq!(cleaned, vec![20, 40]);

        scheduler.remove_lock_wait(LockWaitToken(Some(1)));
        flush_waiter_mgr(&scheduler);
        flush_detector_counting(&counters);
        assert_eq!(counters.cleanup_wait_for.load(Ordering::SeqCst), 3);

        worker.stop().unwrap();
        counters.detect_worker.stop().unwrap();
    }

    #[test]
    fn test_handle_deadlock_cleans_edge_refs_without_leak() {
        let detect = Arc::new(AtomicUsize::new(0));
        let cleanup_wait_for = Arc::new(AtomicUsize::new(0));
        let detect_lock_ts = Arc::new(Mutex::new(Vec::new()));
        let cleanup_lock_ts = Arc::new(Mutex::new(Vec::new()));
        let mut detect_worker = FutureWorker::new("dl-counting-detector");
        let detector_scheduler = DetectorScheduler::new(detect_worker.scheduler());
        detect_worker
            .start(CountingDetector {
                detect: detect.clone(),
                cleanup_wait_for: cleanup_wait_for.clone(),
                detect_lock_ts: detect_lock_ts.clone(),
                cleanup_lock_ts: cleanup_lock_ts.clone(),
            })
            .unwrap();
        let cfg = Config {
            wait_for_lock_timeout: ReadableDuration::millis(10_000),
            ..Default::default()
        };
        let mut mgr = WaiterManager::new(
            Arc::new(AtomicUsize::new(3)),
            detector_scheduler.clone(),
            &cfg,
        );
        let flush_det = || {
            let (tx, rx) = mpsc::channel();
            detector_scheduler.validate(Box::new(move |_| {
                tx.send(()).unwrap();
            }));
            rx.recv().unwrap();
        };

        // 1. Exclusive deadlock: edge_refs must be decremented to empty AND idempotent
        //    CleanUpWaitFor must be sent for the final 1 -> 0 ref.
        let (mut excl_w, _, f_excl) = new_test_waiter_with_key(10.into(), 20.into(), b"k_excl");
        let excl_hash = excl_w.wait_info.lock_digest.hash;
        {
            let mut wt = mgr.wait_table.borrow_mut();
            let WaitTable {
                edge_refs,
                may_have_uncovered_edges,
                reset_generation,
                ..
            } = &mut *wt;
            let now_coarse = CoarseInstant::now_coarse();
            WaitTable::register_blockers(
                edge_refs,
                may_have_uncovered_edges,
                *reset_generation,
                excl_hash,
                10.into(),
                &mut excl_w.registered_blockers,
                excl_w.wait_info.blocking_txns(10.into()),
                now_coarse,
                add_ttl(now_coarse, Duration::from_secs(10)),
                Duration::from_secs(10),
            );
            wt.add_waiter(LockWaitToken(Some(1)), excl_w);
        }
        mgr.handle_deadlock(
            10.into(),
            b"k_excl".to_vec(),
            LockDigest {
                ts: 20.into(),
                hash: excl_hash,
            },
            999,
            vec![],
        );
        let _ = block_on(f_excl).unwrap();
        flush_det();
        assert_eq!(cleanup_wait_for.load(Ordering::SeqCst), 1);
        assert_eq!(cleanup_lock_ts.lock().unwrap().as_slice(), &[20]);
        assert_eq!(detect.load(Ordering::SeqCst), 0);
        assert!(mgr.wait_table.borrow().edge_refs.is_empty());
        cleanup_lock_ts.lock().unwrap().clear();

        // 2. Shared deadlock with duplicate token: deadlocking token 3 on blocker 20
        //    (still shared with surviving token 2) cleans unshared blocker 40, does NOT
        //    clean 20, and reissues Detect([20]) for the surviving token 2.
        let wi_20_30 = make_shared_wait_info_for_bench(b"k_sh", &[20, 30]);
        let wi_20_40 = make_shared_wait_info_for_bench(b"k_sh", &[20, 40]);
        let sh_hash = wi_20_30.lock_digest.hash;
        let now = Instant::now();
        let deadline = now + Duration::from_secs(10);
        let now_coarse = CoarseInstant::now_coarse();
        let ttl = Duration::from_secs(10);
        let mut w2 = Waiter::new(
            1,
            RegionEpoch::default(),
            1,
            10.into(),
            wi_20_30,
            Box::new(|_| ()),
            deadline,
            DiagnosticContext::default(),
            now,
        );
        {
            let mut wt = mgr.wait_table.borrow_mut();
            let WaitTable {
                edge_refs,
                may_have_uncovered_edges,
                reset_generation,
                ..
            } = &mut *wt;
            WaitTable::register_blockers(
                edge_refs,
                may_have_uncovered_edges,
                *reset_generation,
                sh_hash,
                10.into(),
                &mut w2.registered_blockers,
                w2.wait_info.blocking_txns(10.into()),
                now_coarse,
                w2.deadline_coarse,
                ttl,
            );
            wt.add_waiter(LockWaitToken(Some(2)), w2);
        }

        let (cb3, f3) = paired_future_callback();
        let mut w3 = Waiter::new(
            1,
            RegionEpoch::default(),
            1,
            10.into(),
            wi_20_40,
            cb3,
            deadline,
            DiagnosticContext::default(),
            now,
        );
        {
            let mut wt = mgr.wait_table.borrow_mut();
            let WaitTable {
                edge_refs,
                may_have_uncovered_edges,
                reset_generation,
                ..
            } = &mut *wt;
            WaitTable::register_blockers(
                edge_refs,
                may_have_uncovered_edges,
                *reset_generation,
                sh_hash,
                10.into(),
                &mut w3.registered_blockers,
                w3.wait_info.blocking_txns(10.into()),
                now_coarse,
                w3.deadline_coarse,
                ttl,
            );
            wt.add_waiter(LockWaitToken(Some(3)), w3);
        }

        mgr.handle_deadlock(
            10.into(),
            b"k_sh".to_vec(),
            LockDigest {
                ts: 20.into(),
                hash: sh_hash,
            },
            888,
            vec![],
        );
        let _ = block_on(f3).unwrap();
        flush_det();
        assert_eq!(cleanup_wait_for.load(Ordering::SeqCst), 2);
        assert_eq!(cleanup_lock_ts.lock().unwrap().as_slice(), &[40]);
        assert_eq!(detect.load(Ordering::SeqCst), 1);
        assert_eq!(detect_lock_ts.lock().unwrap().as_slice(), &[20]);
        assert_eq!(mgr.wait_table.borrow().edge_refs.len(), 2);

        mgr.handle_remove_lock_wait(LockWaitToken(Some(2)));
        flush_det();
        assert_eq!(cleanup_wait_for.load(Ordering::SeqCst), 3);
        assert!(mgr.wait_table.borrow().edge_refs.is_empty());

        detect_worker.stop().unwrap().join().unwrap();
    }

    #[test]
    fn test_config_change_ttl_shrink_renews_and_grow_does_not_inflate_coverage() {
        let (mut worker, scheduler, mut counters) = start_waiter_manager_counting(5_000);
        let wi_k1 = make_shared_wait_info_for_bench(b"ttl_k1", &[20, 30]);
        let wi_k2 = make_shared_wait_info_for_bench(b"ttl_k2", &[40, 50]);
        let wi_k2_shrink = make_shared_wait_info_for_bench(b"ttl_k2", &[40]);

        // Register two waiters at TTL = 5s (deadlines = t0 + 5s).
        scheduler.wait_for(
            LockWaitToken(Some(1)),
            1,
            RegionEpoch::default(),
            1,
            10.into(),
            wi_k1.clone(),
            WaitTimeout::Default,
            Box::new(|_| ()),
            DiagnosticContext::default(),
            false,
        );
        scheduler.wait_for(
            LockWaitToken(Some(2)),
            1,
            RegionEpoch::default(),
            1,
            11.into(),
            wi_k2,
            WaitTimeout::Default,
            Box::new(|_| ()),
            DiagnosticContext::default(),
            false,
        );
        flush_waiter_mgr(&scheduler);
        flush_detector_counting(&counters);
        assert_eq!(counters.detect.load(Ordering::SeqCst), 2);
        counters.detect_lock_ts.lock().unwrap().clear();

        // Advance past initial Detect instant, then shrink TTL 5s -> 50ms.
        // Clamped expires_at (t0 + 50ms) < now + 50ms and < deadline (t0 + 5s),
        // so WaiterManager must proactively emit renewal Detects for both waiters.
        sleep(Duration::from_millis(20));
        scheduler.change_config(Some(ReadableDuration::millis(50)));
        flush_waiter_mgr(&scheduler);
        flush_detector_counting(&counters);
        assert_eq!(counters.detect.load(Ordering::SeqCst), 4);
        {
            let mut renewed = counters.detect_lock_ts.lock().unwrap().clone();
            renewed.sort();
            assert_eq!(renewed, vec![20, 30, 40, 50]);
            counters.detect_lock_ts.lock().unwrap().clear();
        }

        // Wait past the 50ms clamped coverage, then grow TTL back to 5s.
        // Growth must NOT inflate the clamped expires_at.
        sleep(Duration::from_millis(60));
        scheduler.change_config(Some(ReadableDuration::millis(5_000)));
        flush_waiter_mgr(&scheduler);
        flush_detector_counting(&counters);
        assert_eq!(counters.detect.load(Ordering::SeqCst), 4);

        // 1. A short duplicate waiter on ttl_k1 (200ms timeout) MUST re-emit Detect
        //    because the clamped expires_at is already in the past.
        scheduler.wait_for(
            LockWaitToken(Some(3)),
            1,
            RegionEpoch::default(),
            1,
            10.into(),
            wi_k1,
            WaitTimeout::Millis(200),
            Box::new(|_| ()),
            DiagnosticContext::default(),
            false,
        );
        flush_waiter_mgr(&scheduler);
        flush_detector_counting(&counters);
        assert_eq!(counters.detect.load(Ordering::SeqCst), 5);
        {
            let mut det = counters.detect_lock_ts.lock().unwrap().clone();
            det.sort();
            assert_eq!(det, vec![20, 30]);
            counters.detect_lock_ts.lock().unwrap().clear();
        }

        // 2. A shared-lock update on ttl_k2 retaining blocker 40 (dropping 50) MUST
        //    refresh retained blocker 40 because its clamped expires_at < deadline.
        scheduler.update_wait_for(vec![UpdateWaitForEvent {
            token: LockWaitToken(Some(2)),
            start_ts: 11.into(),
            is_first_lock: false,
            wait_info: wi_k2_shrink,
        }]);
        flush_waiter_mgr(&scheduler);
        flush_detector_counting(&counters);
        assert_eq!(counters.detect.load(Ordering::SeqCst), 6);
        assert_eq!(counters.detect_lock_ts.lock().unwrap().as_slice(), &[40]);
        assert_eq!(counters.cleanup_wait_for.load(Ordering::SeqCst), 1);
        assert_eq!(counters.cleanup_lock_ts.lock().unwrap().as_slice(), &[50]);

        for id in [1, 2, 3] {
            scheduler.remove_lock_wait(LockWaitToken(Some(id)));
        }
        flush_waiter_mgr(&scheduler);
        flush_detector_counting(&counters);
        worker.stop().unwrap();
        counters.detect_worker.stop().unwrap();
    }

    #[test]
    fn test_config_change_shrink_does_not_renew_former_exclusive_holder() {
        let (mut worker, scheduler, mut counters) = start_waiter_manager_counting(5_000);
        let raw_key = b"excl_former_holder";
        let key = Key::from_raw(raw_key);
        let (waiter, ..) = new_test_waiter_with_key(10.into(), 100.into(), raw_key);

        // Non-fair exclusive waiter starts on A (100).
        scheduler.wait_for(
            LockWaitToken(Some(1)),
            1,
            RegionEpoch::default(),
            1,
            waiter.start_ts,
            waiter.wait_info,
            WaitTimeout::Default,
            waiter.cancel_callback,
            DiagnosticContext::default(),
            false,
        );
        flush_waiter_mgr(&scheduler);
        flush_detector_counting(&counters);
        assert_eq!(counters.detect.load(Ordering::SeqCst), 1);
        assert_eq!(counters.detect_lock_ts.lock().unwrap().as_slice(), &[100]);
        counters.detect_lock_ts.lock().unwrap().clear();

        // Owner moves A (100) -> B (200); wait_info becomes 200 while
        // registered_blockers keeps 100 only for final cleanup.
        scheduler.update_wait_for(vec![owner_update_event(
            1,
            10.into(),
            &key,
            200.into(),
            false,
            false,
        )]);
        flush_waiter_mgr(&scheduler);
        flush_detector_counting(&counters);
        assert_eq!(counters.detect.load(Ordering::SeqCst), 1);
        assert_eq!(counters.cleanup_wait_for.load(Ordering::SeqCst), 0);

        // Shrink TTL: must NOT renew former holder A (100).
        sleep(Duration::from_millis(20));
        scheduler.change_config(Some(ReadableDuration::millis(50)));
        flush_waiter_mgr(&scheduler);
        flush_detector_counting(&counters);
        assert_eq!(counters.detect.load(Ordering::SeqCst), 1);
        assert!(counters.detect_lock_ts.lock().unwrap().is_empty());

        // Final removal still cleans up the original registered holder A (100).
        scheduler.remove_lock_wait(LockWaitToken(Some(1)));
        flush_waiter_mgr(&scheduler);
        flush_detector_counting(&counters);
        assert_eq!(counters.cleanup_wait_for.load(Ordering::SeqCst), 1);
        assert_eq!(counters.cleanup_lock_ts.lock().unwrap().as_slice(), &[100]);

        worker.stop().unwrap();
        counters.detect_worker.stop().unwrap();
    }

    #[test]
    fn test_retained_blockers_not_spammed_after_ttl_shrink_until_expiry() {
        let (mut worker, scheduler, mut counters) = start_waiter_manager_counting(5_000);
        let raw_key = b"shrink_no_spam";
        let wi_20_30 = make_shared_wait_info_for_bench(raw_key, &[20, 30]);
        let wi_20_30_40 = make_shared_wait_info_for_bench(raw_key, &[20, 30, 40]);
        let wi_20_30_50 = make_shared_wait_info_for_bench(raw_key, &[20, 30, 50]);

        scheduler.wait_for(
            LockWaitToken(Some(1)),
            1,
            RegionEpoch::default(),
            1,
            10.into(),
            wi_20_30.clone(),
            WaitTimeout::Default,
            Box::new(|_| ()),
            DiagnosticContext::default(),
            false,
        );
        flush_waiter_mgr(&scheduler);
        flush_detector_counting(&counters);
        assert_eq!(counters.detect.load(Ordering::SeqCst), 1);
        counters.detect_lock_ts.lock().unwrap().clear();

        // Shrink TTL 5s -> 150ms: proactive renewal runs once for [20, 30].
        sleep(Duration::from_millis(20));
        scheduler.change_config(Some(ReadableDuration::millis(150)));
        flush_waiter_mgr(&scheduler);
        flush_detector_counting(&counters);
        assert_eq!(counters.detect.load(Ordering::SeqCst), 2);
        {
            let mut renewed = counters.detect_lock_ts.lock().unwrap().clone();
            renewed.sort();
            assert_eq!(renewed, vec![20, 30]);
            counters.detect_lock_ts.lock().unwrap().clear();
        }

        // Immediate update well before 150ms elapses: ONLY newly added 40 is
        // sent; retained 20, 30 must NOT be spammed while covered.
        scheduler.update_wait_for(vec![UpdateWaitForEvent {
            token: LockWaitToken(Some(1)),
            start_ts: 10.into(),
            is_first_lock: false,
            wait_info: wi_20_30_40,
        }]);
        flush_waiter_mgr(&scheduler);
        flush_detector_counting(&counters);
        assert_eq!(counters.detect.load(Ordering::SeqCst), 3);
        assert_eq!(counters.detect_lock_ts.lock().unwrap().as_slice(), &[40]);
        counters.detect_lock_ts.lock().unwrap().clear();

        // Wait past the 150ms TTL, then update [20, 30, 40] -> [20, 30]:
        // retained [20, 30] are now expired (`now >= exp`) and refreshed once.
        sleep(Duration::from_millis(180));
        scheduler.update_wait_for(vec![UpdateWaitForEvent {
            token: LockWaitToken(Some(1)),
            start_ts: 10.into(),
            is_first_lock: false,
            wait_info: wi_20_30,
        }]);
        flush_waiter_mgr(&scheduler);
        flush_detector_counting(&counters);
        assert_eq!(counters.detect.load(Ordering::SeqCst), 4);
        {
            let mut refreshed = counters.detect_lock_ts.lock().unwrap().clone();
            refreshed.sort();
            assert_eq!(refreshed, vec![20, 30]);
            counters.detect_lock_ts.lock().unwrap().clear();
        }
        assert_eq!(counters.cleanup_wait_for.load(Ordering::SeqCst), 1);
        assert_eq!(counters.cleanup_lock_ts.lock().unwrap().as_slice(), &[40]);

        // Immediate next update again sends ONLY new blocker 50 (not 20, 30).
        scheduler.update_wait_for(vec![UpdateWaitForEvent {
            token: LockWaitToken(Some(1)),
            start_ts: 10.into(),
            is_first_lock: false,
            wait_info: wi_20_30_50,
        }]);
        flush_waiter_mgr(&scheduler);
        flush_detector_counting(&counters);
        assert_eq!(counters.detect.load(Ordering::SeqCst), 5);
        assert_eq!(counters.detect_lock_ts.lock().unwrap().as_slice(), &[50]);

        scheduler.remove_lock_wait(LockWaitToken(Some(1)));
        flush_waiter_mgr(&scheduler);
        flush_detector_counting(&counters);
        worker.stop().unwrap();
        counters.detect_worker.stop().unwrap();
    }

    #[test]
    fn test_detector_reset_invalidates_coverage_once() {
        let (mut worker, scheduler, mut counters) = start_waiter_manager_counting(10_000);
        let raw_key = b"det_reset_once";
        let wi_20_30 = make_shared_wait_info_for_bench(raw_key, &[20, 30]);
        let wi_30 = make_shared_wait_info_for_bench(raw_key, &[30]);
        let wi_30_40 = make_shared_wait_info_for_bench(raw_key, &[30, 40]);

        scheduler.wait_for(
            LockWaitToken(Some(1)),
            1,
            RegionEpoch::default(),
            1,
            10.into(),
            wi_20_30,
            WaitTimeout::Default,
            Box::new(|_| ()),
            DiagnosticContext::default(),
            false,
        );
        flush_waiter_mgr(&scheduler);
        flush_detector_counting(&counters);
        assert_eq!(counters.detect.load(Ordering::SeqCst), 1);
        counters.detect_lock_ts.lock().unwrap().clear();

        // Simulate detector leader reset / reconnect.
        scheduler.detector_reset();
        flush_waiter_mgr(&scheduler);

        // First update after reset ([20, 30] -> [30]) cleans up 20 AND
        // re-registers retained blocker 30 once.
        scheduler.update_wait_for(vec![UpdateWaitForEvent {
            token: LockWaitToken(Some(1)),
            start_ts: 10.into(),
            is_first_lock: false,
            wait_info: wi_30,
        }]);
        flush_waiter_mgr(&scheduler);
        flush_detector_counting(&counters);
        assert_eq!(counters.cleanup_wait_for.load(Ordering::SeqCst), 1);
        assert_eq!(counters.cleanup_lock_ts.lock().unwrap().as_slice(), &[20]);
        assert_eq!(counters.detect.load(Ordering::SeqCst), 2);
        assert_eq!(counters.detect_lock_ts.lock().unwrap().as_slice(), &[30]);
        counters.detect_lock_ts.lock().unwrap().clear();

        // Second update immediately after re-registration ([30] -> [30, 40])
        // returns to strict delta: ONLY 40 is sent.
        scheduler.update_wait_for(vec![UpdateWaitForEvent {
            token: LockWaitToken(Some(1)),
            start_ts: 10.into(),
            is_first_lock: false,
            wait_info: wi_30_40,
        }]);
        flush_waiter_mgr(&scheduler);
        flush_detector_counting(&counters);
        assert_eq!(counters.detect.load(Ordering::SeqCst), 3);
        assert_eq!(counters.detect_lock_ts.lock().unwrap().as_slice(), &[40]);

        scheduler.remove_lock_wait(LockWaitToken(Some(1)));
        flush_waiter_mgr(&scheduler);
        flush_detector_counting(&counters);
        worker.stop().unwrap();
        counters.detect_worker.stop().unwrap();
    }

    #[test]
    fn test_handle_deadlock_no_phantom_reissue_and_ignored_deadlock_invalidates_coverage() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let local = tokio::task::LocalSet::new();
        local.block_on(&rt, async {
            let detect = Arc::new(AtomicUsize::new(0));
            let cleanup_wait_for = Arc::new(AtomicUsize::new(0));
            let detect_lock_ts = Arc::new(Mutex::new(Vec::new()));
            let cleanup_lock_ts = Arc::new(Mutex::new(Vec::new()));
            let mut detect_worker = FutureWorker::new("dl-nonfair-counting-detector");
            let detector_scheduler = DetectorScheduler::new(detect_worker.scheduler());
            detect_worker
                .start(CountingDetector {
                    detect: detect.clone(),
                    cleanup_wait_for: cleanup_wait_for.clone(),
                    detect_lock_ts: detect_lock_ts.clone(),
                    cleanup_lock_ts: cleanup_lock_ts.clone(),
                })
                .unwrap();
            let cfg = Config {
                wait_for_lock_timeout: ReadableDuration::millis(10_000),
                ..Default::default()
            };
            let mut mgr = WaiterManager::new(
                Arc::new(AtomicUsize::new(4)),
                detector_scheduler.clone(),
                &cfg,
            );
            let flush_det = || {
                let (tx, rx) = mpsc::channel();
                detector_scheduler.validate(Box::new(move |_| {
                    tx.send(()).unwrap();
                }));
                rx.recv().unwrap();
            };

            // 1. Cleanup-only non-fair sibling must NOT trigger a phantom Detect reissue:
            //    token2 starts on exclusive 100, then moves non-fairly to 200 (keeping 100
            //    only in registered_blockers for cleanup). token1 starts on exclusive 100.
            //    When Deadlock(100) cancels token1, token2 is not actively waiting on 100,
            //    so Detect(100) is NOT reissued and edge_refs[100].expires_at is
            //    invalidated.
            let now = Instant::now();
            let deadline = now + Duration::from_secs(10);
            let key_nf = Key::from_raw(b"k_nf_sibling");
            let hash_nf = key_nf.gen_hash();
            let wi_nf_100 = KeyLockWaitInfo {
                key: key_nf.clone(),
                lock_digest: LockDigest {
                    ts: 100.into(),
                    hash: hash_nf,
                },
                lock_info: Arc::new(LockInfo::default()),
                allow_lock_with_conflict: false,
            };
            let (cb1, f1) = paired_future_callback();
            mgr.handle_wait_for(
                LockWaitToken(Some(2)),
                Waiter::new(
                    1,
                    RegionEpoch::default(),
                    1,
                    10.into(),
                    wi_nf_100.clone(),
                    Box::new(|_| ()),
                    deadline,
                    DiagnosticContext::default(),
                    now,
                ),
                false,
            );
            mgr.handle_update_wait_for(vec![owner_update_event(
                2,
                10.into(),
                &key_nf,
                200.into(),
                false,
                false,
            )]);
            mgr.handle_wait_for(
                LockWaitToken(Some(1)),
                Waiter::new(
                    1,
                    RegionEpoch::default(),
                    1,
                    10.into(),
                    wi_nf_100,
                    cb1,
                    deadline,
                    DiagnosticContext::default(),
                    now,
                ),
                false,
            );
            flush_det();
            detect.store(0, Ordering::SeqCst);
            detect_lock_ts.lock().unwrap().clear();
            cleanup_wait_for.store(0, Ordering::SeqCst);
            cleanup_lock_ts.lock().unwrap().clear();

            mgr.handle_deadlock(
                10.into(),
                b"k_nf_sibling".to_vec(),
                LockDigest {
                    ts: 100.into(),
                    hash: hash_nf,
                },
                777,
                vec![],
            );
            let _ = f1.await.unwrap();
            flush_det();
            assert_eq!(detect.load(Ordering::SeqCst), 0);
            assert_eq!(cleanup_wait_for.load(Ordering::SeqCst), 0);
            {
                let wt = mgr.wait_table.borrow();
                assert!(
                    wt.edge_refs
                        .get(&(hash_nf, 10.into(), 100.into()))
                        .unwrap()
                        .expires_at
                        .is_none()
                );
                assert!(wt.may_have_uncovered_edges);
            }
            mgr.handle_remove_lock_wait(LockWaitToken(Some(2)));
            flush_det();
            assert_eq!(cleanup_lock_ts.lock().unwrap().as_slice(), &[100]);
            assert!(mgr.wait_table.borrow().edge_refs.is_empty());

            // 2. Ignored Deadlock(100) (waiter already moved non-fairly 100 -> 200) must
            //    invalidate cached expires_at for 100 so a subsequent shared update where
            //    100 rejoins emits Detect([100]).
            let key_ign = Key::from_raw(b"k_ign_dl");
            let hash_ign = key_ign.gen_hash();
            let wi_ign_100 = KeyLockWaitInfo {
                key: key_ign.clone(),
                lock_digest: LockDigest {
                    ts: 100.into(),
                    hash: hash_ign,
                },
                lock_info: Arc::new(LockInfo::default()),
                allow_lock_with_conflict: false,
            };
            mgr.handle_wait_for(
                LockWaitToken(Some(3)),
                Waiter::new(
                    1,
                    RegionEpoch::default(),
                    1,
                    11.into(),
                    wi_ign_100,
                    Box::new(|_| ()),
                    deadline,
                    DiagnosticContext::default(),
                    now,
                ),
                false,
            );
            mgr.handle_update_wait_for(vec![owner_update_event(
                3,
                11.into(),
                &key_ign,
                200.into(),
                false,
                false,
            )]);
            flush_det();
            assert!(
                mgr.wait_table
                    .borrow()
                    .edge_refs
                    .get(&(hash_ign, 11.into(), 100.into()))
                    .unwrap()
                    .expires_at
                    .is_some()
            );
            detect.store(0, Ordering::SeqCst);
            detect_lock_ts.lock().unwrap().clear();

            mgr.handle_deadlock(
                11.into(),
                b"k_ign_dl".to_vec(),
                LockDigest {
                    ts: 100.into(),
                    hash: hash_ign,
                },
                888,
                vec![],
            );
            {
                let wt = mgr.wait_table.borrow();
                assert!(
                    wt.edge_refs
                        .get(&(hash_ign, 11.into(), 100.into()))
                        .unwrap()
                        .expires_at
                        .is_none()
                );
                assert!(wt.may_have_uncovered_edges);
            }

            // Now 100 rejoins alongside 200 as a shared lock holder: Detect must
            // re-emit 100 (invalidated by the ignored deadlock) alongside new 200.
            let wi_ign_shared_100_200 = make_shared_wait_info_for_bench(b"k_ign_dl", &[100, 200]);
            mgr.handle_update_wait_for(vec![UpdateWaitForEvent {
                token: LockWaitToken(Some(3)),
                start_ts: 11.into(),
                is_first_lock: false,
                wait_info: wi_ign_shared_100_200,
            }]);
            flush_det();
            assert_eq!(detect.load(Ordering::SeqCst), 1);
            let mut detected = detect_lock_ts.lock().unwrap().clone();
            detected.sort();
            assert_eq!(detected, vec![100, 200]);

            mgr.handle_remove_lock_wait(LockWaitToken(Some(3)));
            flush_det();
            assert!(mgr.wait_table.borrow().edge_refs.is_empty());
            detect_worker.stop().unwrap().join().unwrap();
        });
    }

    #[test]
    fn test_detector_reset_generation_invalidates_in_o1_across_interleaved_admissions() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let local = tokio::task::LocalSet::new();
        local.block_on(&rt, async {
            let mut detect_worker = FutureWorker::new("noop-reset-gen");
            let detector_scheduler = DetectorScheduler::new(detect_worker.scheduler());
            detect_worker.start(NoopDetector).unwrap();
            let cfg = Config {
                wait_for_lock_timeout: ReadableDuration::millis(10_000),
                ..Default::default()
            };
            let mut mgr =
                WaiterManager::new(Arc::new(AtomicUsize::new(4)), detector_scheduler, &cfg);
            assert_eq!(mgr.wait_table.borrow().reset_generation, 0);

            // Reset while empty is a no-op and does not bump generation.
            mgr.handle_detector_reset();
            assert_eq!(mgr.wait_table.borrow().reset_generation, 0);
            assert!(!mgr.wait_table.borrow().may_have_uncovered_edges);

            let raw_key = b"k_reset_gen";
            let wi_20_30 = make_shared_wait_info_for_bench(raw_key, &[20, 30]);
            let wi_30 = make_shared_wait_info_for_bench(raw_key, &[30]);
            let wi_40 = make_shared_wait_info_for_bench(raw_key, &[40]);
            let hash = wi_20_30.lock_digest.hash;

            let now = Instant::now();
            let deadline = now + Duration::from_secs(10);
            mgr.handle_wait_for(
                LockWaitToken(Some(1)),
                Waiter::new(
                    1,
                    RegionEpoch::default(),
                    1,
                    10.into(),
                    wi_20_30,
                    Box::new(|_| ()),
                    deadline,
                    DiagnosticContext::default(),
                    now,
                ),
                false,
            );
            {
                let wt = mgr.wait_table.borrow();
                assert_eq!(wt.reset_generation, 0);
                assert!(
                    wt.edge_refs
                        .values()
                        .all(|e| e.valid_expires_at(wt.reset_generation).is_some())
                );
            }

            // First reset invalidates waiter 1's edges in O(1) by bumping generation 0 ->
            // 1.
            mgr.handle_detector_reset();
            {
                let wt = mgr.wait_table.borrow();
                assert_eq!(wt.reset_generation, 1);
                assert!(wt.may_have_uncovered_edges);
                assert!(
                    wt.edge_refs
                        .values()
                        .all(|e| e.valid_expires_at(wt.reset_generation).is_none())
                );
            }

            // Interleaved admission at generation 1: waiter 2's edge is valid at gen 1,
            // while waiter 1's pre-reset edges remain invalidated.
            mgr.handle_wait_for(
                LockWaitToken(Some(2)),
                Waiter::new(
                    1,
                    RegionEpoch::default(),
                    1,
                    11.into(),
                    wi_40,
                    Box::new(|_| ()),
                    deadline,
                    DiagnosticContext::default(),
                    now,
                ),
                false,
            );
            {
                let wt = mgr.wait_table.borrow();
                assert!(
                    wt.edge_refs
                        .get(&(hash, 11.into(), 40.into()))
                        .unwrap()
                        .valid_expires_at(wt.reset_generation)
                        .is_some()
                );
                assert!(
                    wt.edge_refs
                        .get(&(hash, 10.into(), 30.into()))
                        .unwrap()
                        .valid_expires_at(wt.reset_generation)
                        .is_none()
                );
            }

            // Second reset after interleaved admission bumps generation 1 -> 2 in O(1),
            // invalidating BOTH waiter 1's and waiter 2's edges without scanning.
            mgr.handle_detector_reset();
            {
                let wt = mgr.wait_table.borrow();
                assert_eq!(wt.reset_generation, 2);
                assert!(
                    wt.edge_refs
                        .values()
                        .all(|e| e.valid_expires_at(wt.reset_generation).is_none())
                );
            }

            // Refreshing waiter 1's retained edge 30 stamps it with generation 2.
            mgr.handle_update_wait_for(vec![UpdateWaitForEvent {
                token: LockWaitToken(Some(1)),
                start_ts: 10.into(),
                is_first_lock: false,
                wait_info: wi_30,
            }]);
            {
                let wt = mgr.wait_table.borrow();
                assert!(
                    wt.edge_refs
                        .get(&(hash, 10.into(), 30.into()))
                        .unwrap()
                        .valid_expires_at(wt.reset_generation)
                        .is_some()
                );
                assert!(
                    wt.edge_refs
                        .get(&(hash, 11.into(), 40.into()))
                        .unwrap()
                        .valid_expires_at(wt.reset_generation)
                        .is_none()
                );
            }

            mgr.handle_remove_lock_wait(LockWaitToken(Some(1)));
            mgr.handle_remove_lock_wait(LockWaitToken(Some(2)));
            assert!(mgr.wait_table.borrow().edge_refs.is_empty());
            assert!(!mgr.wait_table.borrow().may_have_uncovered_edges);

            detect_worker.stop().unwrap().join().unwrap();
        });
    }

    struct NoopDetector;

    impl FutureRunnable<crate::server::lock_manager::deadlock::Task> for NoopDetector {
        fn run(&mut self, task: crate::server::lock_manager::deadlock::Task) {
            if let crate::server::lock_manager::deadlock::Task::Validate(f) = task {
                f(0);
            }
        }
    }

    fn make_shared_wait_info_for_bench(raw_key: &[u8], holders: &[u64]) -> KeyLockWaitInfo {
        use kvproto::kvrpcpb::Op;
        let key = Key::from_raw(raw_key);
        let hash = key.gen_hash();
        let primary = vec![b'p'; 32];
        let mut info = LockInfo::default();
        info.set_lock_type(Op::SharedLock);
        info.set_key(raw_key.to_vec());
        let shared: Vec<LockInfo> = holders
            .iter()
            .map(|&ts| {
                let mut child = LockInfo::default();
                child.set_key(raw_key.to_vec());
                child.set_primary_lock(primary.clone());
                child.set_lock_version(ts);
                child.set_lock_for_update_ts(ts);
                child.set_lock_ttl(3000);
                child.set_lock_type(Op::PessimisticLock);
                child
            })
            .collect();
        info.set_shared_lock_infos(shared.into());
        KeyLockWaitInfo {
            key,
            lock_digest: LockDigest {
                ts: TimeStamp::zero(),
                hash,
            },
            lock_info: Arc::new(info),
            allow_lock_with_conflict: false,
        }
    }

    fn bench_waiter_mgr_shared_update_impl(
        b: &mut test::Bencher,
        holders: usize,
        waiters: usize,
        dup_per_txn: usize,
    ) {
        let raw_key = vec![b'k'; 32];
        let holders_full: Vec<u64> = (1..=(holders as u64)).collect();
        let holders_minus_1: Vec<u64> = (1..=((holders - 1) as u64)).collect();
        let wi_full = make_shared_wait_info_for_bench(&raw_key, &holders_full);
        let wi_minus_1 = make_shared_wait_info_for_bench(&raw_key, &holders_minus_1);

        let mut detect_worker = FutureWorker::new("bench-noop-detector");
        let detector_scheduler = DetectorScheduler::new(detect_worker.scheduler());
        detect_worker.start(NoopDetector).unwrap();

        let cfg = Config {
            wait_for_lock_timeout: ReadableDuration::millis(60_000),
            ..Default::default()
        };
        let mut waiter_mgr = WaiterManager::new(
            Arc::new(AtomicUsize::new(waiters)),
            detector_scheduler,
            &cfg,
        );

        let now = Instant::now();
        let deadline = now + Duration::from_secs(60);
        let now_coarse = CoarseInstant::now_coarse();
        let ttl = Duration::from_secs(60);
        let mut token_specs = Vec::with_capacity(waiters);
        for i in 0..waiters {
            let token = LockWaitToken(Some(i as u64 + 1));
            let start_ts = TimeStamp::new(100_000 + (i / dup_per_txn) as u64);
            let mut waiter = Waiter::new(
                1,
                RegionEpoch::default(),
                1,
                start_ts,
                wi_full.clone(),
                Box::new(|_| ()),
                deadline,
                DiagnosticContext {
                    key: raw_key.clone(),
                    resource_group_tag: b"tag".to_vec(),
                    ..Default::default()
                },
                now,
            );
            let mut wt = waiter_mgr.wait_table.borrow_mut();
            let lock_hash = waiter.wait_info.lock_digest.hash;
            {
                let WaitTable {
                    edge_refs,
                    may_have_uncovered_edges,
                    reset_generation,
                    ..
                } = &mut *wt;
                WaitTable::register_blockers(
                    edge_refs,
                    may_have_uncovered_edges,
                    *reset_generation,
                    lock_hash,
                    start_ts,
                    &mut waiter.registered_blockers,
                    waiter.wait_info.blocking_txns(start_ts),
                    now_coarse,
                    waiter.deadline_coarse,
                    ttl,
                );
            }
            wt.add_waiter(token, waiter);
            token_specs.push((token, start_ts));
        }

        let mut step = 0usize;
        b.iter(|| {
            let wi = if step.is_multiple_of(2) {
                &wi_minus_1
            } else {
                &wi_full
            };
            step = step.wrapping_add(1);
            let events: Vec<UpdateWaitForEvent> = token_specs
                .iter()
                .map(|&(token, start_ts)| UpdateWaitForEvent {
                    token,
                    start_ts,
                    is_first_lock: false,
                    wait_info: wi.clone(),
                })
                .collect();
            waiter_mgr.handle_update_wait_for(events);
        });

        detect_worker.stop().unwrap().join().unwrap();
    }

    #[bench]
    fn bench_waiter_mgr_shared_update_1024x16_d1(b: &mut test::Bencher) {
        bench_waiter_mgr_shared_update_impl(b, 1024, 16, 1);
    }

    #[bench]
    fn bench_waiter_mgr_shared_update_1024x16_d16(b: &mut test::Bencher) {
        bench_waiter_mgr_shared_update_impl(b, 1024, 16, 16);
    }
}
