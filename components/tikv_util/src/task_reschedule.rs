// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Cooperative rescheduling for fairness-enabled storage tasks.

use std::{
    cell::Cell,
    marker::PhantomData,
    rc::Rc,
    time::{Duration, Instant},
};

use crate::time::LazyInstant;

/// The wall-time slice for cooperative read scheduling. Synchronous work
/// between checkpoints can exceed it.
pub const MAX_TIME_SLICE: Duration = Duration::from_millis(1);

thread_local! {
    static POLL_STARTED_AT: Cell<Option<Instant>> = const { Cell::new(None) };
}

/// Installs cooperative-rescheduling state for one future poll.
///
/// The guard must cover only the synchronous invocation of [`Future::poll`].
/// Dropping it restores an outer context, if any, so the state cannot follow a
/// future across a `Pending` boundary or to another worker thread.
///
/// [`Future::poll`]: std::future::Future::poll
#[must_use = "the guard must stay alive for the duration of the future poll"]
pub struct PollRescheduleContextGuard {
    previous: Option<Instant>,
    // A poll context is thread local and must be dropped on the installing
    // thread.
    _not_send: PhantomData<Rc<()>>,
}

impl PollRescheduleContextGuard {
    /// Installs the start time of the current poll.
    pub fn new(poll_started_at: Instant) -> Self {
        let previous = POLL_STARTED_AT.replace(Some(poll_started_at));
        Self {
            previous,
            _not_send: PhantomData,
        }
    }
}

impl Drop for PollRescheduleContextGuard {
    fn drop(&mut self) {
        let current = POLL_STARTED_AT.replace(self.previous);
        debug_assert!(
            current.is_some(),
            "cooperative reschedule context must remain installed"
        );
    }
}

/// Returns whether the current poll supports cooperative rescheduling.
#[inline]
pub fn is_reschedule_context_active() -> bool {
    POLL_STARTED_AT.get().is_some()
}

/// Reschedules the current future when its poll reaches the wall-time slice.
///
/// This function is a no-op outside a poll with an active reschedule context.
/// Callers own the cadence at which they invoke this check.
/// Use a fresh timestamp for checks after this call since it may resume in a
/// new poll.
#[inline]
pub(crate) async fn reschedule_if_time_slice_exhausted(now: &mut LazyInstant) {
    if is_time_slice_exhausted_with_now(|| now.now()) {
        yatp::task::future::reschedule().await;
    }
}

fn is_time_slice_exhausted_with_now(now: impl FnOnce() -> Instant) -> bool {
    POLL_STARTED_AT
        .get()
        .is_some_and(|start| now().saturating_duration_since(start) >= MAX_TIME_SLICE)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_context_scope_restores_after_unwind_and_no_context_is_inert() {
        assert!(!is_reschedule_context_active());
        assert!(!is_time_slice_exhausted_with_now(|| panic!(
            "a missing context must not sample time"
        )));

        let outer = PollRescheduleContextGuard::new(Instant::now());
        assert!(is_reschedule_context_active());

        let result = std::panic::catch_unwind(|| {
            let _inner = PollRescheduleContextGuard::new(Instant::now());
            assert!(is_reschedule_context_active());
            panic!("exercise context guard unwind");
        });

        assert!(result.is_err());
        assert!(is_reschedule_context_active());
        drop(outer);
        assert!(!is_reschedule_context_active());
    }

    #[test]
    fn test_yield_returns_pending_and_does_not_keep_poll_context() {
        use std::{
            future::Future,
            task::{Context, Poll},
        };

        let mut now = LazyInstant::default();
        let mut checkpoint = Box::pin(reschedule_if_time_slice_exhausted(&mut now));
        let mut cx = Context::from_waker(futures::task::noop_waker_ref());
        {
            let _guard = PollRescheduleContextGuard::new(Instant::now() - MAX_TIME_SLICE);
            assert!(checkpoint.as_mut().poll(&mut cx).is_pending());
        }
        assert!(!is_reschedule_context_active());
        {
            let resumed_at = Instant::now();
            let _guard = PollRescheduleContextGuard::new(resumed_at);
            assert_eq!(checkpoint.as_mut().poll(&mut cx), Poll::Ready(()));
            assert!(!is_time_slice_exhausted_with_now(|| resumed_at));
        }
        assert!(!is_reschedule_context_active());
    }

    #[test]
    fn test_poll_start_is_fixed_across_checks() {
        let poll_started_at = Instant::now();
        let _guard = PollRescheduleContextGuard::new(poll_started_at);

        assert!(!is_time_slice_exhausted_with_now(|| {
            poll_started_at + MAX_TIME_SLICE - Duration::from_nanos(1)
        }));
        assert!(is_time_slice_exhausted_with_now(|| {
            poll_started_at + MAX_TIME_SLICE
        }));
        // A check never resets the poll start time. The first awaited
        // reschedule returns `Pending`, and the read-pool wrapper installs a
        // fresh context for the next outer poll.
        assert!(is_time_slice_exhausted_with_now(|| {
            poll_started_at + MAX_TIME_SLICE + Duration::from_millis(1)
        }));
    }

    #[test]
    fn test_nested_context_restores_outer_poll_start() {
        let outer_start = Instant::now();
        let inner_start = outer_start + MAX_TIME_SLICE;
        let _outer = PollRescheduleContextGuard::new(outer_start);
        {
            let _inner = PollRescheduleContextGuard::new(inner_start);
            assert!(!is_time_slice_exhausted_with_now(|| inner_start));
        }
        assert!(is_time_slice_exhausted_with_now(|| inner_start));
    }
}
