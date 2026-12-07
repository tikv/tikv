// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Per-poll accounting and the longer-lived YATP dispatch context.

use std::{
    cell::RefCell,
    rc::Rc,
    sync::Arc,
    time::{Duration, Instant},
};

use cpu_time::ThreadTime;
use yatp::{
    queue::{Pop, TaskCell as _},
    task::future::TaskCell,
};

use super::{
    GroupPolicy, Shared,
    scheduler::{QueueKey, ScheduledTask, weighted_vt},
    task::TaskRecord,
};
use crate::{task_reschedule::PollRescheduleContextGuard, time::LazyInstant};

// The first mid-poll CPU sample becomes eligible after this much poll wall
// time. Later checkpoint calls in the same poll also sample; they do not reset
// this threshold or wait another interval since the previous checkpoint.
const CPU_CHECKPOINT_MIN_POLL_TIME: Duration = Duration::from_millis(1);

thread_local! {
    static PREPARED: RefCell<Option<Dispatch>> = const { RefCell::new(None) };
    static ACTIVE: RefCell<Option<Rc<RefCell<Dispatch>>>> = const { RefCell::new(None) };
}

#[cfg(test)]
pub(super) fn with_active_for_test<R>(
    f: impl FnOnce(&RefCell<Option<Rc<RefCell<Dispatch>>>>) -> R,
) -> R {
    ACTIVE.with(f)
}

// Exposed fields support white-box scheduler tests. Production code accesses
// dispatch state through this module's execution APIs.
pub(super) struct Dispatch {
    pub(super) policy: Arc<GroupPolicy>,
    pub(super) shared: Arc<Shared>,
    pub(super) record: Arc<TaskRecord>,
    pub(super) queue_key: QueueKey,
    // Capture the weight for one poll. Reservations are weighted VT, replaced
    // by weighted actual wall time at settlement; they do not charge CPU tokens.
    pub(super) weight: u64,
    pub(super) reserved_vt: u128,
    // Wall time charges group VT; thread CPU time charges the shared budget.
    wall_start: Instant,
    // Lazily initialized on `begin_poll` for wrapped tasks so we avoid a
    // redundant `CLOCK_THREAD_CPUTIME_ID` syscall in `prepare_dispatch`.
    // Internal (uncounted) tasks still sample eagerly at pop time.
    cpu_start: Option<ThreadTime>,
    // CPU already charged since cpu_start, excluding it from subsequent
    // checkpoints and the final tail charge.
    cpu_charged: Duration,
    // A poll or the pre-poll fallback still needs settlement.
    pub(super) needs_settlement: bool,
    // Final `(reserved_vt, actual_vt)` deferred from a completed poll so
    // `Dispatch::drop` can commit settlement, slot release, and record release
    // under a single scheduler lock.
    deferred_settlement: Option<(u128, u128)>,
    release_on_finish: bool,
}

pub(super) fn prepare_dispatch(shared: &Arc<Shared>, scheduled: ScheduledTask) -> Pop<TaskCell> {
    let mut entry = scheduled.entry;
    let schedule_time = entry
        .task_cell
        .mut_extras()
        .schedule_time()
        .unwrap_or_else(Instant::now);
    let cpu_start = (!entry.record.counted).then(ThreadTime::now);
    PREPARED.with(|p| {
        assert!(
            p.borrow().is_none(),
            "fair dispatch was not consumed by runner"
        );
        *p.borrow_mut() = Some(Dispatch {
            shared: shared.clone(),
            record: entry.record,
            policy: scheduled.policy,
            queue_key: scheduled.queue_key,
            weight: scheduled.weight,
            reserved_vt: scheduled.reserved_vt,
            // Account from pop when no PollChargeGuard starts: internal tasks or
            // early cancellation. begin_poll resets these fallback clocks at
            // the wrapped poll's accounting boundary.
            wall_start: Instant::now(),
            cpu_start,
            cpu_charged: Duration::ZERO,
            needs_settlement: true,
            deferred_settlement: None,
            release_on_finish: false,
        });
    });
    Pop {
        task_cell: entry.task_cell,
        schedule_time,
        from_local: false,
    }
}

impl Dispatch {
    fn take_cpu_delta(&mut self) -> Duration {
        let Some(cpu_start) = self.cpu_start else {
            return Duration::ZERO;
        };
        let elapsed = cpu_start.elapsed();
        let delta = elapsed.saturating_sub(self.cpu_charged);
        self.cpu_charged = elapsed;
        delta
    }
    fn charge_cpu(&mut self) {
        if self.cpu_start.is_none() {
            return;
        }
        let delta = self.take_cpu_delta();
        self.shared.cpu_budget.consume(delta);
    }
    fn sample_settlement(&mut self) -> Option<(u128, u128)> {
        if !self.needs_settlement {
            return None;
        }
        self.charge_cpu();
        let wall = self.wall_start.elapsed();
        self.shared
            .metrics
            .record_worker_poll(wall, self.cpu_charged);
        let settlement = (self.reserved_vt, weighted_vt(wall, self.weight));
        self.reserved_vt = 0;
        self.needs_settlement = false;
        Some(settlement)
    }
    pub(super) fn settle(&mut self) {
        if let Some((reserved_vt, actual_vt)) = self.sample_settlement() {
            self.shared
                .scheduler
                .settle(self.queue_key, reserved_vt, actual_vt);
        }
    }
    fn finish_poll_for_completion(&mut self) {
        if let Some(settlement) = self.sample_settlement() {
            self.deferred_settlement = Some(settlement);
        }
        self.release_on_finish = true;
    }
    pub(super) fn begin_poll(&mut self) -> (Instant, bool) {
        let is_inline_repoll = !self.needs_settlement;
        if is_inline_repoll {
            // FutureRunner can repoll inline. Capture a new slice weight while
            // retaining the dispatch group queue, including after a metadata update.
            self.weight = self.policy.weight();
            self.reserved_vt = weighted_vt(self.shared.config.slice_precharge, self.weight);
            self.shared
                .scheduler
                .reserve(self.queue_key, self.reserved_vt);
        }
        let now = Instant::now();
        self.wall_start = now;
        self.cpu_start = Some(ThreadTime::now());
        self.cpu_charged = Duration::ZERO;
        self.needs_settlement = true;
        (now, is_inline_repoll)
    }
}

impl Drop for Dispatch {
    fn drop(&mut self) {
        let settlement = self
            .sample_settlement()
            .or_else(|| self.deferred_settlement.take());
        let clear_waker = self.shared.scheduler.finish_dispatch(
            self.queue_key,
            settlement,
            &self.record,
            self.release_on_finish,
        );
        if clear_waker {
            drop(self.record.waker.take());
        }
    }
}

/// Owns one runner dispatch across inline repolls and synchronous re-enqueue,
/// so a cooperative yield is not mistaken for an idle-group wakeup.
/// PollChargeGuard settles each poll; Dispatch drop releases the
/// parallelism slot.
pub(in crate::yatp_pool) struct DispatchGuard {
    previous: Option<Rc<RefCell<Dispatch>>>,
    installed: bool,
}

impl DispatchGuard {
    pub(in crate::yatp_pool) fn install() -> Self {
        let dispatch = PREPARED.with(|p| p.borrow_mut().take());
        if let Some(dispatch) = dispatch {
            let previous = ACTIVE.with(|a| a.replace(Some(Rc::new(RefCell::new(dispatch)))));
            Self {
                previous,
                installed: true,
            }
        } else {
            Self {
                previous: None,
                installed: false,
            }
        }
    }
}

impl Drop for DispatchGuard {
    fn drop(&mut self) {
        if self.installed {
            let active = ACTIVE.with(|a| a.replace(self.previous.take()));
            drop(active);
        }
    }
}

/// Settles one synchronous wrapped poll, including Pending and unwinding.
/// Async waiting is outside this guard. Settlement retains the dispatch slot
/// for any inline repoll or re-enqueue still performed by the runner.
pub(super) struct PollChargeGuard {
    dispatch: Option<Rc<RefCell<Dispatch>>>,
    inline_repoll: bool,
    deferred_completion: bool,
    _slice: Option<PollRescheduleContextGuard>,
}

impl PollChargeGuard {
    pub(super) fn new(id: u64) -> Self {
        let dispatch = ACTIVE
            .with(|a| a.borrow().clone())
            .filter(|d| d.borrow().record.id == id);
        let mut inline_repoll = false;
        let slice = dispatch.as_ref().map(|d| {
            let mut dispatch = d.borrow_mut();
            let (poll_started_at, is_inline_repoll) = dispatch.begin_poll();
            inline_repoll = is_inline_repoll;
            PollRescheduleContextGuard::new(poll_started_at, dispatch.shared.config.max_time_slice)
        });
        Self {
            dispatch,
            inline_repoll,
            deferred_completion: false,
            _slice: slice,
        }
    }

    pub(super) fn is_inline_repoll(&self) -> bool {
        self.inline_repoll
    }

    pub(super) fn defer_completion(&mut self) -> bool {
        if self.dispatch.is_some() {
            self.deferred_completion = true;
            true
        } else {
            false
        }
    }
}

impl Drop for PollChargeGuard {
    fn drop(&mut self) {
        if let Some(dispatch) = &self.dispatch {
            if self.deferred_completion && !std::thread::panicking() {
                dispatch.borrow_mut().finish_poll_for_completion();
                return;
            }
            dispatch.borrow_mut().settle();
            if std::thread::panicking() {
                dispatch.borrow().record.cancel();
            }
        }
    }
}

pub fn is_fair_cpu_dispatch_active() -> bool {
    ACTIVE.with(|a| a.borrow().is_some())
}

pub async fn yield_if_fair_cpu_exhausted(now: &mut LazyInstant) -> bool {
    let exhausted = ACTIVE.with(|a| {
        let active = a.borrow();
        let Some(dispatch) = active.as_ref() else {
            return false;
        };
        let mut dispatch = dispatch.borrow_mut();
        if now.now().saturating_duration_since(dispatch.wall_start) < CPU_CHECKPOINT_MIN_POLL_TIME {
            return false;
        }
        let delta = dispatch.take_cpu_delta();
        dispatch
            .shared
            .cpu_budget
            .consume_and_retry_at(delta)
            .is_some()
    });
    if exhausted {
        yatp::task::future::yield_to_scheduler().await;
    }
    exhausted
}

/// Resolve only the task being requeued by this pool's current runner.
/// Release all TLS borrows before a caller drops a waker or consults history.
pub(super) fn continuation_record(shared: &Arc<Shared>, id: u64) -> Option<Arc<TaskRecord>> {
    ACTIVE.with(|active| {
        let active = active.borrow();
        let dispatch = active.as_ref()?.borrow();
        (dispatch.record.id == id && Arc::ptr_eq(&dispatch.shared, shared))
            .then(|| dispatch.record.clone())
    })
}

pub(super) fn cpu_exhausted() -> bool {
    ACTIVE.with(|active| {
        active
            .borrow()
            .as_ref()
            .is_some_and(|d| d.borrow().shared.cpu_budget.retry_at().is_some())
    })
}
