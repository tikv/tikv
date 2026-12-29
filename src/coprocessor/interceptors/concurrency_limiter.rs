// Copyright 2020 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    future::Future,
    marker::PhantomData,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Poll},
    time::Duration,
};

use futures::future::FutureExt;
use pin_project::pin_project;
use prometheus::{Histogram, IntGauge};
use tikv_util::{deadline::Deadline, future::async_timeout, time::Instant};
use tokio::sync::{Semaphore, SemaphorePermit};

use crate::coprocessor::{Error, Result, metrics::*};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SemaphoreGroup {
    /// Ordinary coprocessor requests that contend on the shared heavy-task
    /// budget.
    Shared,
    /// Request classes that intentionally report quota samples to the
    /// background quota limiter and should not be fully blocked behind the
    /// shared heavy-task queue.
    BackgroundLimited,
}

impl SemaphoreGroup {
    fn waiting_metric(self) -> &'static IntGauge {
        match self {
            Self::Shared => &COPR_WAITING_FOR_SEMAPHORE.shared,
            Self::BackgroundLimited => &COPR_WAITING_FOR_SEMAPHORE.background_limited,
        }
    }

    fn wait_time_metric(self) -> &'static Histogram {
        match self {
            Self::Shared => &COPR_SEMAPHORE_WAIT_TIME.shared,
            Self::BackgroundLimited => &COPR_SEMAPHORE_WAIT_TIME.background_limited,
        }
    }
}

/// A heavy-task semaphore and its bounded budget for unary requests that have
/// not acquired a permit yet. Shared request classes must share this budget
/// too.
pub struct RequestSemaphore {
    semaphore: Arc<Semaphore>,
    max_concurrency: usize,
    fast_path_in_flight: AtomicUsize,
}

impl RequestSemaphore {
    pub fn new(max_concurrency: usize) -> Self {
        Self {
            semaphore: Arc::new(Semaphore::new(max_concurrency)),
            max_concurrency,
            fast_path_in_flight: AtomicUsize::new(0),
        }
    }

    pub fn semaphore(&self) -> &Semaphore {
        &self.semaphore
    }

    pub fn semaphore_arc(&self) -> Arc<Semaphore> {
        self.semaphore.clone()
    }

    pub fn max_concurrency(&self) -> usize {
        self.max_concurrency
    }

    pub fn try_acquire_fast_path(&self) -> Option<FastPathGuard<'_>> {
        let mut in_flight = self.fast_path_in_flight.load(Ordering::Relaxed);
        while in_flight < self.max_concurrency && self.semaphore.available_permits() > 0 {
            match self.fast_path_in_flight.compare_exchange_weak(
                in_flight,
                in_flight + 1,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => return Some(FastPathGuard { semaphore: self }),
                Err(current) => in_flight = current,
            }
        }
        None
    }

    pub async fn acquire_permit_with_deadline(
        &self,
        group: SemaphoreGroup,
        deadline: Deadline,
    ) -> Result<SemaphorePermit<'_>> {
        let remaining = deadline.remaining_duration();
        if remaining.is_zero() {
            return Err(Error::DeadlineExceeded);
        }
        // Match the limiter's metrics: only requests that actually wait enter
        // the waiting gauge and contribute a wait-time sample.
        if let Ok(permit) = self.semaphore.try_acquire() {
            COPR_ACQUIRE_SEMAPHORE_TYPE.acquired.inc();
            return Ok(permit);
        }
        let waiting = WaitingGuard::new(group);
        let permit = async_timeout(self.semaphore.acquire(), remaining)
            .await
            .map_err(|_| Error::DeadlineExceeded)?
            .expect("the semaphore never be closed");
        waiting.on_acquired();
        COPR_ACQUIRE_SEMAPHORE_TYPE.acquired.inc();
        Ok(permit)
    }
}

/// Reserves one snapshot-bearing unary request without a semaphore permit.
pub struct FastPathGuard<'a> {
    semaphore: &'a RequestSemaphore,
}

impl Drop for FastPathGuard<'_> {
    fn drop(&mut self) {
        self.semaphore
            .fast_path_in_flight
            .fetch_sub(1, Ordering::Relaxed);
    }
}

struct WaitingGuard {
    group: SemaphoreGroup,
    start: Instant,
}

impl WaitingGuard {
    fn new(group: SemaphoreGroup) -> Self {
        group.waiting_metric().inc();
        Self {
            group,
            start: Instant::now(),
        }
    }

    fn on_acquired(&self) {
        self.group
            .wait_time_metric()
            .observe(self.start.saturating_elapsed().as_secs_f64());
    }
}

impl Drop for WaitingGuard {
    fn drop(&mut self) {
        self.group.waiting_metric().dec();
    }
}

/// Limits the concurrency of heavy tasks by limiting the time spent on
/// executing `fut` before forcing to acquire a semaphore permit.
///
/// The future `fut` can always run for at least `time_limit_without_permit`,
/// but it needs to acquire a permit from the semaphore before it can continue.
pub fn limit_concurrency<'a, F: Future + 'a>(
    fut: F,
    semaphore: &'a Semaphore,
    semaphore_group: SemaphoreGroup,
    time_limit_without_permit: Duration,
    fast_path_guard: Option<FastPathGuard<'a>>,
) -> impl Future<Output = F::Output> + 'a {
    ConcurrencyLimiter::new(
        semaphore
            .acquire()
            .map(|permit| permit.expect("the semaphore never be closed")),
        fut,
        semaphore_group,
        time_limit_without_permit,
        fast_path_guard,
    )
}

#[pin_project]
struct ConcurrencyLimiter<'a, PF, F>
where
    PF: Future<Output = SemaphorePermit<'a>>,
    F: Future,
{
    #[pin]
    permit_fut: PF,
    #[pin]
    fut: F,
    semaphore_group: SemaphoreGroup,
    time_limit_without_permit: Duration,
    execution_time: Duration,
    state: LimitationState<'a>,
    fast_path_guard: Option<FastPathGuard<'a>>,
    _phantom: PhantomData<&'a ()>,
}

enum LimitationState<'a> {
    NotLimited,
    Acquiring(WaitingGuard),
    Acquired { _permit: SemaphorePermit<'a> },
}

impl<'a, PF, F> ConcurrencyLimiter<'a, PF, F>
where
    PF: Future<Output = SemaphorePermit<'a>>,
    F: Future,
{
    fn new(
        permit_fut: PF,
        fut: F,
        semaphore_group: SemaphoreGroup,
        time_limit_without_permit: Duration,
        fast_path_guard: Option<FastPathGuard<'a>>,
    ) -> Self {
        ConcurrencyLimiter {
            permit_fut,
            fut,
            semaphore_group,
            time_limit_without_permit,
            execution_time: Duration::default(),
            state: LimitationState::NotLimited,
            fast_path_guard,
            _phantom: PhantomData,
        }
    }
}

impl<'a, PF, F> Future for ConcurrencyLimiter<'a, PF, F>
where
    PF: Future<Output = SemaphorePermit<'a>>,
    F: Future,
{
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        match this.state {
            LimitationState::NotLimited if this.execution_time > this.time_limit_without_permit => {
                match this.permit_fut.poll(cx) {
                    Poll::Ready(permit) => {
                        this.fast_path_guard.take();
                        *this.state = LimitationState::Acquired { _permit: permit };
                        COPR_ACQUIRE_SEMAPHORE_TYPE.acquired.inc();
                    }
                    Poll::Pending => {
                        *this.state =
                            LimitationState::Acquiring(WaitingGuard::new(*this.semaphore_group));
                        return Poll::Pending;
                    }
                }
            }
            LimitationState::Acquiring(waiting) => match this.permit_fut.poll(cx) {
                Poll::Ready(permit) => {
                    waiting.on_acquired();
                    this.fast_path_guard.take();
                    COPR_ACQUIRE_SEMAPHORE_TYPE.acquired.inc();
                    *this.state = LimitationState::Acquired { _permit: permit };
                }
                Poll::Pending => {
                    return Poll::Pending;
                }
            },
            _ => {}
        }
        let now = Instant::now();
        match this.fut.poll(cx) {
            Poll::Ready(res) => {
                this.fast_path_guard.take();
                if let LimitationState::NotLimited = this.state {
                    COPR_ACQUIRE_SEMAPHORE_TYPE.unacquired.inc();
                }
                Poll::Ready(res)
            }
            Poll::Pending => {
                *this.execution_time += now.saturating_elapsed();
                Poll::Pending
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        sync::{
            Arc, Barrier,
            atomic::{AtomicBool, Ordering},
        },
        thread,
    };

    use futures::future::FutureExt;
    use prometheus::core::Collector;
    use tokio::{
        task::yield_now,
        time::{sleep, timeout},
    };

    use super::*;

    fn metric_group(collector: &impl Collector) -> String {
        collector.collect()[0].get_metric()[0]
            .get_label()
            .iter()
            .find(|label| label.get_name() == "group")
            .unwrap()
            .get_value()
            .to_owned()
    }

    #[test]
    fn test_semaphore_group_metric_mapping() {
        assert_eq!(
            metric_group(SemaphoreGroup::Shared.waiting_metric()),
            "shared"
        );
        assert_eq!(
            metric_group(SemaphoreGroup::Shared.wait_time_metric()),
            "shared"
        );
        assert_eq!(
            metric_group(SemaphoreGroup::BackgroundLimited.waiting_metric()),
            "background_limited"
        );
        assert_eq!(
            metric_group(SemaphoreGroup::BackgroundLimited.wait_time_metric()),
            "background_limited"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn test_fast_path_budget() {
        let semaphore = RequestSemaphore::new(1);
        let guard = semaphore.try_acquire_fast_path().unwrap();
        assert!(semaphore.try_acquire_fast_path().is_none());
        assert_eq!(semaphore.semaphore().available_permits(), 1);

        // A full fast-path budget requires a real permit before taking a snapshot,
        // even when that permit can be acquired immediately.
        let permit = semaphore
            .acquire_permit_with_deadline(
                SemaphoreGroup::Shared,
                Deadline::from_now(Duration::from_secs(1)),
            )
            .await
            .unwrap();
        assert_eq!(semaphore.semaphore().available_permits(), 0);
        drop(permit);

        let result = limit_concurrency(
            futures::future::ready(42),
            semaphore.semaphore(),
            SemaphoreGroup::Shared,
            Duration::from_millis(5),
            Some(guard),
        )
        .await;
        assert_eq!(result, 42);
        assert_eq!(semaphore.semaphore().available_permits(), 1);
        assert_eq!(semaphore.fast_path_in_flight.load(Ordering::Relaxed), 0);
        // Cancellation before execution also returns the slot.
        drop(semaphore.try_acquire_fast_path().unwrap());
        assert_eq!(semaphore.fast_path_in_flight.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn test_fast_path_burst_cap() {
        let semaphore = Arc::new(RequestSemaphore::new(3));
        let start = Arc::new(Barrier::new(17));
        let reserved = Arc::new(Barrier::new(17));
        let release = Arc::new(Barrier::new(17));
        let mut threads = Vec::new();
        for _ in 0..16 {
            let semaphore = semaphore.clone();
            let start = start.clone();
            let reserved = reserved.clone();
            let release = release.clone();
            threads.push(thread::spawn(move || {
                start.wait();
                let guard = semaphore.try_acquire_fast_path();
                reserved.wait();
                release.wait();
                drop(guard);
            }));
        }
        start.wait();
        reserved.wait();
        let in_flight = semaphore.fast_path_in_flight.load(Ordering::Relaxed);
        release.wait();
        for thread in threads {
            thread.join().unwrap();
        }
        assert_eq!(in_flight, 3);
        assert_eq!(semaphore.fast_path_in_flight.load(Ordering::Relaxed), 0);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn test_fast_path_released_on_acquisition() {
        let semaphore = RequestSemaphore::new(1);
        let guard = semaphore.try_acquire_fast_path().unwrap();
        let mut limiter = ConcurrencyLimiter::new(
            semaphore
                .semaphore()
                .acquire()
                .map(|permit| permit.unwrap()),
            futures::future::pending::<()>(),
            SemaphoreGroup::Shared,
            Duration::ZERO,
            Some(guard),
        );
        // Force the next poll to acquire a permit without relying on wall time.
        limiter.execution_time = Duration::from_nanos(1);
        let mut limiter = Box::pin(limiter);
        assert!(futures::poll!(limiter.as_mut()).is_pending());
        assert_eq!(semaphore.semaphore().available_permits(), 0);
        assert_eq!(semaphore.fast_path_in_flight.load(Ordering::Relaxed), 0);
        drop(limiter);
        assert_eq!(semaphore.semaphore().available_permits(), 1);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn test_waiting_timeout_and_cancellation() {
        // Keep all waiting-gauge assertions in one test, using the background
        // group so the shared-limiter tests can run concurrently.
        let group = SemaphoreGroup::BackgroundLimited;
        let waiting = group.waiting_metric();
        let initial = waiting.get();
        let semaphore = RequestSemaphore::new(1);
        let permit = semaphore.semaphore().acquire().await.unwrap();
        assert!(semaphore.try_acquire_fast_path().is_none());

        let proceeded = AtomicBool::new(false);
        let mut task = Box::pin(async {
            let _permit = semaphore
                .acquire_permit_with_deadline(group, Deadline::from_now(Duration::from_millis(50)))
                .await?;
            proceeded.store(true, Ordering::Relaxed);
            Ok::<_, Error>(())
        });
        assert!(futures::poll!(task.as_mut()).is_pending());
        assert_eq!(waiting.get(), initial + 1);
        assert!(matches!(
            timeout(Duration::from_secs(1), task).await.unwrap(),
            Err(Error::DeadlineExceeded)
        ));
        assert!(!proceeded.load(Ordering::Relaxed));
        assert_eq!(waiting.get(), initial);

        let mut task = Box::pin(
            semaphore
                .acquire_permit_with_deadline(group, Deadline::from_now(Duration::from_secs(1))),
        );
        assert!(futures::poll!(task.as_mut()).is_pending());
        assert_eq!(waiting.get(), initial + 1);
        drop(task);
        assert_eq!(waiting.get(), initial);

        let mut task = Box::pin(
            semaphore
                .acquire_permit_with_deadline(group, Deadline::from_now(Duration::from_secs(1))),
        );
        assert!(futures::poll!(task.as_mut()).is_pending());
        assert_eq!(waiting.get(), initial + 1);
        drop(permit);
        let permit = task.await.unwrap();
        assert_eq!(waiting.get(), initial);
        drop(permit);

        // An expired deadline must fail even if a permit is available.
        assert!(matches!(
            semaphore
                .acquire_permit_with_deadline(group, Deadline::from_now(Duration::ZERO))
                .await,
            Err(Error::DeadlineExceeded)
        ));
        assert_eq!(semaphore.semaphore().available_permits(), 1);

        // A fast-path task can lose the last real permit to another request.
        let guard = semaphore.try_acquire_fast_path().unwrap();
        let permit = semaphore.semaphore().acquire().await.unwrap();
        let mut limiter = ConcurrencyLimiter::new(
            semaphore
                .semaphore()
                .acquire()
                .map(|permit| permit.unwrap()),
            futures::future::pending::<()>(),
            group,
            Duration::ZERO,
            Some(guard),
        );
        limiter.execution_time = Duration::from_nanos(1);
        let mut limiter = Box::pin(limiter);
        assert!(futures::poll!(limiter.as_mut()).is_pending());
        assert_eq!(waiting.get(), initial + 1);
        drop(limiter);
        assert_eq!(waiting.get(), initial);
        assert_eq!(semaphore.fast_path_in_flight.load(Ordering::Relaxed), 0);

        // Match the endpoint's outer deadline wrapper: it must wake a parked
        // limiter without any permit being released, returning its fast-path slot.
        drop(permit);
        let guard = semaphore.try_acquire_fast_path().unwrap();
        let permit = semaphore.semaphore().acquire().await.unwrap();
        let mut limiter = ConcurrencyLimiter::new(
            semaphore
                .semaphore()
                .acquire()
                .map(|permit| permit.unwrap()),
            futures::future::pending::<()>(),
            group,
            Duration::ZERO,
            Some(guard),
        );
        limiter.execution_time = Duration::from_nanos(1);
        let deadline = Deadline::from_now(Duration::from_millis(50));
        let result = timeout(
            Duration::from_secs(1),
            async_timeout(
                super::super::check_deadline(limiter, deadline),
                deadline.remaining_duration(),
            ),
        )
        .await
        .unwrap();
        assert!(matches!(result, Err(_) | Ok(Err(_))));
        assert_eq!(waiting.get(), initial);
        assert_eq!(semaphore.fast_path_in_flight.load(Ordering::Relaxed), 0);
        drop(permit);
        assert_eq!(semaphore.semaphore().available_permits(), 1);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn test_limit_concurrency() {
        async fn work(iter: i32) {
            for i in 0..iter {
                thread::sleep(Duration::from_millis(50));
                if i < iter - 1 {
                    yield_now().await;
                }
            }
        }

        let smp = Arc::new(Semaphore::new(0));

        // Light tasks should run without any semaphore permit
        let smp2 = smp.clone();
        tokio::spawn(timeout(Duration::from_millis(250), async move {
            limit_concurrency(
                work(2),
                &smp2,
                SemaphoreGroup::Shared,
                Duration::from_millis(500),
                None,
            )
            .await
        }))
        .await
        .unwrap()
        .unwrap();

        // Both t1 and t2 need a semaphore permit to finish. Although t2 is much shorter
        // than t1, it starts with t1
        smp.add_permits(1);
        let smp2 = smp.clone();

        let t1_finished = Arc::new(AtomicBool::new(false));

        let t1_finished_cloned = t1_finished.clone();
        let mut t1 = tokio::spawn(async move {
            limit_concurrency(
                work(8),
                &smp2,
                SemaphoreGroup::Shared,
                Duration::default(),
                None,
            )
            .await;
            t1_finished_cloned.store(true, Ordering::Release);
        })
        .fuse();

        sleep(Duration::from_millis(100)).await;
        let smp2 = smp.clone();
        let mut t2 = tokio::spawn(async move {
            limit_concurrency(
                work(2),
                &smp2,
                SemaphoreGroup::Shared,
                Duration::default(),
                None,
            )
            .await
        })
        .fuse();

        let deadline = sleep(Duration::from_millis(1500)).fuse();
        futures::pin_mut!(deadline);
        loop {
            futures_util::select! {
                _ = t1 => {},
                _ = t2 => {
                    if t1_finished.load(Ordering::Acquire) {
                        return;
                    } else {
                        panic!("t2 should finish later than t1");
                    }
                },
                _ = deadline => {
                    panic!("test timeout");
                }
            }
        }
    }
}
