// Copyright 2020 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    convert::TryFrom,
    future::Future,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    time::Duration,
};

use file_system::{IoType, set_io_type};
use futures::{
    channel::oneshot,
    future::{BoxFuture, FutureExt, TryFutureExt},
};
use kvproto::{errorpb, kvrpcpb::CommandPri};
use online_config::{ConfigChange, ConfigManager, ConfigValue, Result as CfgResult};
use prometheus::{Histogram, IntCounter, IntGauge, core::Metric};
use resource_control::{
    AdmissionDecision, CONTROL_TICK, ControlledFuture, LEEWAY_FACTOR, LEEWAY_FRACTION,
    READ_POOL_CPU_VEC, ResourceController, ResourceGroupManager, ResourceLimiter, TaskPriority,
    with_resource_limiter,
};
use thiserror::Error;
use tikv_util::{
    deadline::Deadline,
    future::async_timeout,
    resource_control::{TaskMetadata, group_label, priority_from_task_meta},
    sys::{SysQuota, cpu_time::ProcessStat},
    thread_name_prefix::{UNIFIED_READ_POOL_THREAD, matches_thread_name_prefix},
    time::Instant,
    worker::{Runnable, RunnableWithTimer, Scheduler, Worker},
    yatp_pool::{self, CleanupMethod, FuturePool, PoolTicker, YatpPoolBuilder},
};
use tracker::{TlsTrackedFuture, get_tls_tracker_token, set_tls_tracker_token};
use yatp::{
    metrics::MULTILEVEL_LEVEL_ELAPSED,
    pool::Remote,
    queue::{Extras, TaskCell as TaskCellTrait},
    task::future::TaskCell,
};

use self::metrics::*;
use crate::{
    config::{UNIFIED_READPOOL_MIN_CONCURRENCY, UnifiedReadPoolConfig},
    storage::kv::{Engine, FlowStatsReporter, destroy_tls_engine, set_tls_engine},
};

// consider scale out read pool size if the average thread cpu usage is higher
// than this threshold.
const READ_POOL_THREAD_HIGH_THRESHOLD: f64 = 0.8;
// consider scale in read pool size if the average thread cpu usage is lower
// than this threshold.
const READ_POOL_THREAD_LOW_THRESHOLD: f64 = 0.7;
// avg running tasks per-thread that indicates read-pool is busy
const RUNNING_TASKS_PER_THREAD_THRESHOLD: i64 = 3;

pub enum ReadPool {
    FuturePools {
        read_pool_high: FuturePool,
        read_pool_normal: FuturePool,
        read_pool_low: FuturePool,
    },
    Yatp {
        pool: yatp::ThreadPool<TaskCell>,
        pool_thread_limit: (usize, usize),
        running_tasks: [IntGauge; TaskPriority::PRIORITY_COUNT],
        running_threads: IntGauge,
        max_tasks: Arc<AtomicUsize>,
        pool_size: Arc<AtomicUsize>,
        resource_ctl: Option<Arc<ResourceController>>,
        resource_manager: Option<Arc<ResourceGroupManager>>,
        time_slice_inspector: Arc<TimeSliceInspector>,
    },
}

impl ReadPool {
    pub fn handle(&self) -> ReadPoolHandle {
        match self {
            ReadPool::FuturePools {
                read_pool_high,
                read_pool_normal,
                read_pool_low,
            } => ReadPoolHandle::FuturePools {
                read_pool_high: read_pool_high.clone(),
                read_pool_normal: read_pool_normal.clone(),
                read_pool_low: read_pool_low.clone(),
            },
            ReadPool::Yatp {
                pool,
                pool_thread_limit,
                running_tasks,
                running_threads,
                max_tasks,
                pool_size,
                resource_ctl,
                resource_manager,
                time_slice_inspector,
            } => ReadPoolHandle::Yatp {
                remote: pool.remote().clone(),
                pool_thread_limit: *pool_thread_limit,
                running_tasks: running_tasks.clone(),
                running_threads: running_threads.clone(),
                max_tasks: max_tasks.clone(),
                pool_size: pool_size.clone(),
                resource_ctl: resource_ctl.clone(),
                resource_manager: resource_manager.clone(),
                time_slice_inspector: time_slice_inspector.clone(),
            },
        }
    }
}

#[derive(Clone)]
pub enum ReadPoolHandle {
    FuturePools {
        read_pool_high: FuturePool,
        read_pool_normal: FuturePool,
        read_pool_low: FuturePool,
    },
    Yatp {
        remote: Remote<TaskCell>,
        pool_thread_limit: (usize, usize),
        running_tasks: [IntGauge; TaskPriority::PRIORITY_COUNT],
        running_threads: IntGauge,
        max_tasks: Arc<AtomicUsize>,
        pool_size: Arc<AtomicUsize>,
        resource_ctl: Option<Arc<ResourceController>>,
        resource_manager: Option<Arc<ResourceGroupManager>>,
        time_slice_inspector: Arc<TimeSliceInspector>,
    },
}

/// Runs admission control then, if the task is allowed through, enqueues it.
/// Admission is checked before the capacity/eviction check so that a rejected
/// or timed-out delayed task never causes an already-queued task to be dropped.
async fn admission_and_enqueue(
    resource_manager: Option<Arc<ResourceGroupManager>>,
    resource_limiter: Option<Arc<ResourceLimiter>>,
    task_priority: TaskPriority,
    gauge: IntGauge,
    max_tasks: Arc<AtomicUsize>,
    remote: Remote<TaskCell>,
    mut task_cell: TaskCell,
    running_tasks: Vec<IntGauge>,
    resource_ctl: Option<Arc<ResourceController>>,
    estimated_priority: u64,
) -> Result<(), ReadPoolError> {
    // Admission control runs before any eviction so that a rejected or
    // timed-out delayed task never causes an already-queued task to be dropped.
    let delay = match (resource_manager.as_deref(), resource_limiter.as_deref()) {
        (Some(rm), Some(limiter)) => match rm.admission_decision(true, limiter) {
            AdmissionDecision::Reject => return Err(ReadPoolError::Rejected),
            AdmissionDecision::Delay(d) => {
                if task_priority == TaskPriority::High {
                    warn!("admission delay on high-priority read task";
                          "group" => limiter.name(),
                          "delay" => ?d);
                }
                Some(d)
            }
            AdmissionDecision::Allow => None,
        },
        _ => None,
    };
    if let Some(d) = delay {
        let mut _guard = resource_manager.as_ref().map(|rm| rm.delay_slot_guard());
        futures_timer::Delay::new(d).await;
        if let Some(guard) = _guard.as_mut() {
            guard.release();
        }
    }
    // After admission (and any sleep), check pool capacity and evict if needed.
    if gauge.get() as usize >= max_tasks.load(Ordering::Relaxed) {
        // Only computed when the request is actually being rejected.
        let evicted = if resource_ctl.is_some() {
            remote.try_evict_lowest(estimated_priority)
        } else {
            None
        };
        match evicted {
            Some(mut evicted) => {
                let evicted_prio = priority_from_task_meta(evicted.mut_extras().metadata());
                running_tasks[evicted_prio as usize].dec();
                UNIFIED_READ_POOL_EVICTED_TASKS.inc();
                drop(evicted);
            }
            None => {
                let meta = TaskMetadata::from(task_cell.mut_extras().metadata());
                let name = std::str::from_utf8(meta.group_name()).unwrap_or_default();
                UNIFIED_READ_POOL_FULL_REJECTED
                    .with_label_values(&[group_label(name)])
                    .inc();
                return Err(ReadPoolError::UnifiedReadPoolFull);
            }
        }
    }
    gauge.inc();
    remote.spawn(task_cell);
    Ok(())
}

impl ReadPoolHandle {
    /// Spawns `f` in the pool selected by `priority`.
    ///
    /// On both backends the task is admitted and enqueued only when the
    /// returned future is first polled, while the TLS tracker token the task
    /// observes is captured here, at call time.
    ///
    /// Two consequences bind callers. A returned future that is never polled
    /// never runs `f`. And the pool-full errors, `FuturePoolFull` and
    /// `UnifiedReadPoolFull`, surface at that first poll rather than at this
    /// call, so a caller that needs backpressure has to await the future
    /// instead of inspecting the call.
    pub fn spawn<F>(
        &self,
        f: F,
        priority: CommandPri,
        task_id: u64,
        metadata: TaskMetadata<'_>,
        resource_limiter: Option<Arc<ResourceLimiter>>,
    ) -> BoxFuture<'static, Result<(), ReadPoolError>>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        match self {
            ReadPoolHandle::FuturePools {
                read_pool_high,
                read_pool_normal,
                read_pool_low,
            } => {
                let pool = match priority {
                    CommandPri::High => read_pool_high,
                    CommandPri::Normal => read_pool_normal,
                    CommandPri::Low => read_pool_low,
                }
                .clone();
                // `FuturePool::spawn` wraps `f` in `TlsTrackedFuture`, which
                // captures whichever token is set at the moment of that call.
                // The token is therefore read here, at spawn time, and
                // reinstalled around that call below, so the task observes its
                // caller's tracker rather than the tracker of whoever polls
                // the submission. This is load bearing: if `FuturePool::spawn`
                // stopped wrapping the future, the task would silently lose
                // its tracker instead of failing to compile.
                //
                // Wrapping the submission itself in `TlsTrackedFuture` would
                // not work, because its `poll` resets the token to
                // `INVALID_TRACKER_TOKEN` rather than restoring the previous
                // value, clearing the poller's tracker. Wrapping `f` would
                // repeat, on every poll of the task, the switching that
                // `FuturePool::spawn` already does.
                let task_tracker = get_tls_tracker_token();
                async move {
                    let caller_tracker = get_tls_tracker_token();
                    set_tls_tracker_token(task_tracker);
                    // Restore the caller's token on unwinding as well as return.
                    tikv_util::defer!(set_tls_tracker_token(caller_tracker));
                    pool.spawn(f).map_err(ReadPoolError::from)
                }
                .boxed()
            }
            ReadPoolHandle::Yatp {
                remote,
                running_tasks,
                max_tasks,
                resource_ctl,
                resource_manager,
                ..
            } => {
                let task_priority = TaskPriority::from(metadata.override_priority());
                let running_task_gauge = running_tasks[task_priority as usize].clone();

                let is_background = resource_limiter.as_ref().is_some_and(|l| l.is_background());
                let fixed_level = if is_background {
                    // Background tasks always run at low priority in the pool.
                    Some(2)
                } else {
                    match priority {
                        CommandPri::High => Some(0),
                        CommandPri::Normal => None,
                        CommandPri::Low => Some(2),
                    }
                };
                let group_name = metadata.group_name().to_owned();
                let estimated_priority = resource_ctl
                    .as_ref()
                    .map_or(u64::MAX, |ctl| ctl.peek_priority_of(&metadata, priority));
                let mut extras = Extras::new_multilevel(task_id, fixed_level);
                extras.set_metadata(metadata.to_vec());
                // Clone gauge: one for inc (after admission), one inside the
                // future for dec (when the task completes).
                let gauge_for_spawn = running_task_gauge.clone();
                let task_cell = if let Some(resource_ctl) = resource_ctl {
                    let inner = ControlledFuture::new(
                        f.map(move |_| {
                            running_task_gauge.dec();
                        }),
                        resource_ctl.clone(),
                        group_name.clone(),
                    );
                    TaskCell::new(
                        TlsTrackedFuture::new(with_resource_limiter(
                            inner,
                            resource_limiter.clone(),
                            true, // skip compaction pressure for foreground jobs
                            true, // measure-only: build debt, never sleep inside pool
                            resource_manager.clone(),
                            0, // read path: no write bytes
                        )),
                        extras,
                    )
                } else {
                    TaskCell::new(
                        TlsTrackedFuture::new(f.map(move |_| {
                            running_task_gauge.dec();
                        })),
                        extras,
                    )
                };
                admission_and_enqueue(
                    resource_manager.clone(),
                    resource_limiter,
                    task_priority,
                    gauge_for_spawn,
                    max_tasks.clone(),
                    remote.clone(),
                    task_cell,
                    running_tasks.to_vec(),
                    resource_ctl.clone(),
                    estimated_priority,
                )
                .boxed()
            }
        }
    }

    /// Spawns `f` like `spawn` and resolves to its output.
    ///
    /// With `admission_deadline`, the admission and enqueue of the task, which
    /// can be delayed for as long as its resource limiter is in debt, fail
    /// with `ReadPoolError::DeadlineExceeded` once the deadline passes. The
    /// task is then dropped before it enters the pool, releasing its
    /// admission delay slot. A task that has entered the pool is not bounded.
    pub fn spawn_handle<F, T>(
        &self,
        f: F,
        priority: CommandPri,
        task_id: u64,
        metadata: TaskMetadata<'_>,
        resource_limiter: Option<Arc<ResourceLimiter>>,
        admission_deadline: Option<Deadline>,
    ) -> impl Future<Output = Result<T, ReadPoolError>>
    where
        F: Future<Output = T> + Send + 'static,
        T: Send + 'static,
    {
        let (tx, rx) = oneshot::channel::<T>();
        let spawn_fut = self.spawn(
            f.map(move |res| {
                let _ = tx.send(res);
            }),
            priority,
            task_id,
            metadata,
            resource_limiter,
        );
        async move {
            match admission_deadline {
                Some(deadline) => {
                    match async_timeout(spawn_fut, deadline.remaining_duration()).await {
                        Ok(res) => res?,
                        Err(_) => return Err(ReadPoolError::DeadlineExceeded),
                    }
                }
                None => spawn_fut.await?,
            }
            rx.map_err(ReadPoolError::from).await
        }
    }

    pub fn get_normal_pool_size(&self) -> usize {
        match self {
            ReadPoolHandle::FuturePools {
                read_pool_normal, ..
            } => read_pool_normal.get_pool_size(),
            ReadPoolHandle::Yatp { pool_size, .. } => pool_size.load(Ordering::Relaxed),
        }
    }

    pub fn get_queue_size_per_worker(&self) -> usize {
        match self {
            ReadPoolHandle::FuturePools {
                read_pool_normal, ..
            } => read_pool_normal.get_running_task_count() / read_pool_normal.get_pool_size(),
            ReadPoolHandle::Yatp {
                running_tasks,
                pool_size,
                ..
            } => {
                running_tasks.iter().map(|r| r.get()).sum::<i64>() as usize
                    / pool_size.load(Ordering::Relaxed)
            }
        }
    }

    fn clamp_thread_count(&self, requested: usize) -> usize {
        let ReadPoolHandle::Yatp {
            pool_thread_limit: (min, max),
            ..
        } = self
        else {
            unreachable!()
        };
        // YATP treats a request for zero workers as a request for the maximum.
        if requested == 0 {
            *max
        } else {
            requested.clamp(*min, *max)
        }
    }

    pub fn scale_pool_size(&mut self, max_thread_count: usize) -> usize {
        let effective = self.clamp_thread_count(max_thread_count);
        match self {
            ReadPoolHandle::FuturePools { .. } => {
                unreachable!()
            }
            ReadPoolHandle::Yatp {
                remote,
                running_threads,
                max_tasks,
                pool_size,
                ..
            } => {
                remote.scale_workers(effective);
                let prev_pool_size = pool_size.load(Ordering::Relaxed);
                let prev_max_tasks = max_tasks.load(Ordering::Relaxed);
                max_tasks.store(
                    prev_max_tasks
                        .saturating_div(prev_pool_size)
                        .saturating_mul(effective),
                    Ordering::Relaxed,
                );
                running_threads.set(effective as i64);
                pool_size.store(effective, Ordering::Relaxed);
                effective
            }
        }
    }

    pub fn set_max_tasks_per_worker(&mut self, tasks_per_thread: usize) {
        match self {
            ReadPoolHandle::FuturePools { .. } => {
                unreachable!()
            }
            ReadPoolHandle::Yatp {
                max_tasks,
                pool_size,
                ..
            } => {
                max_tasks.store(
                    tasks_per_thread.saturating_mul(pool_size.load(Ordering::Relaxed)),
                    Ordering::Relaxed,
                );
            }
        }
    }

    pub fn get_ewma_time_slice(&self) -> Option<Duration> {
        match self {
            ReadPoolHandle::FuturePools { .. } => None,
            ReadPoolHandle::Yatp {
                time_slice_inspector,
                ..
            } => Some(time_slice_inspector.get_ewma_time_slice()),
        }
    }

    pub fn update_ewma_time_slice(&self) {
        if let ReadPoolHandle::Yatp {
            time_slice_inspector,
            ..
        } = self
        {
            time_slice_inspector.update();
            UNIFIED_READ_POOL_EWMA_TIME_SLICE_US
                .set(time_slice_inspector.get_ewma_time_slice().as_micros() as i64);
        }
        // Sampled here so it reports even with no client threshold.
        if let Some(wait) = self.get_estimated_wait_duration() {
            UNIFIED_READ_POOL_ESTIMATED_WAIT_US.set(wait.as_micros() as i64);
        }
    }

    pub fn get_estimated_wait_duration(&self) -> Option<Duration> {
        self.get_ewma_time_slice()
            .map(|s| s * (self.get_queue_size_per_worker() as u32))
    }

    /// Whether an overload has been pinned on some group and the read pool is
    /// protecting the others from it. Only then does the busy threshold yield:
    /// a saturated queue is full of the noisy group's requests, so the
    /// estimated wait would turn every victim away to a follower while
    /// priority or admission control is already clearing its path here.
    fn overload_is_attributed(&self) -> bool {
        match self {
            ReadPoolHandle::Yatp {
                resource_manager: Some(rm),
                ..
            } => rm.protects_reads() && rm.has_noisy_groups(),
            _ => false,
        }
    }

    /// Bytes, not `&str`: most requests never need the name, so skip UTF-8.
    pub fn check_busy_threshold(
        &self,
        busy_threshold: Duration,
        resource_group: &[u8],
    ) -> Result<(), errorpb::ServerIsBusy> {
        if busy_threshold.is_zero() {
            return Ok(());
        }
        // This wait is the whole pool's, so attribution is the better answer.
        if self.overload_is_attributed() {
            let group = std::str::from_utf8(resource_group).unwrap_or_default();
            UNIFIED_READ_POOL_BUSY_THRESHOLD_SKIPPED
                .with_label_values(&[group_label(group)])
                .inc();
            return Ok(());
        }
        let estimated_wait = match self.get_estimated_wait_duration() {
            Some(estimated_wait) if estimated_wait > busy_threshold => estimated_wait,
            _ => return Ok(()),
        };
        // TODO: Get applied_index from the raftstore and check memory locks. Then, we
        // can skip read index in replica read. But now the difficulty is that we don't
        // have access to the the local reader in gRPC threads.
        let mut busy_err = errorpb::ServerIsBusy::default();
        busy_err.set_reason("estimated wait time exceeds threshold".to_owned());
        busy_err.estimated_wait_ms = u32::try_from(estimated_wait.as_millis()).unwrap_or(u32::MAX);
        let group = std::str::from_utf8(resource_group).unwrap_or_default();
        UNIFIED_READ_POOL_BUSY_THRESHOLD_REJECTED
            .with_label_values(&[group_label(group)])
            .inc();
        warn!("Already many pending tasks in the read queue, task is rejected";
            "busy_threshold" => ?&busy_threshold,
            "busy_err" => ?&busy_err,
        );
        Err(busy_err)
    }
}

pub const UPDATE_EWMA_TIME_SLICE_INTERVAL: Duration = Duration::from_millis(200);

pub struct TimeSliceInspector {
    // `atomic_ewma_nanos` is a mirror of `inner.ewma` provided for fast access. It is updated in
    // the `update` method.
    atomic_ewma_nanos: AtomicU64,
    inner: Mutex<TimeSliceInspectorInner>,
}

struct TimeSliceInspectorInner {
    time_slice_hist: [Histogram; 3],
    ewma: Duration,

    last_sum: Duration,
    last_count: u64,
}

impl TimeSliceInspector {
    pub fn new(name: &str) -> Self {
        let time_slice_hist = [
            yatp::metrics::TASK_POLL_DURATION.with_label_values(&[name, "0"]),
            yatp::metrics::TASK_POLL_DURATION.with_label_values(&[name, "1"]),
            yatp::metrics::TASK_POLL_DURATION.with_label_values(&[name, "2"]),
        ];
        let inner = TimeSliceInspectorInner {
            time_slice_hist,
            ewma: Duration::default(),
            last_sum: Duration::default(),
            last_count: 0,
        };
        Self {
            atomic_ewma_nanos: AtomicU64::default(),
            inner: Mutex::new(inner),
        }
    }

    pub fn update(&self) {
        // new_ewma = WEIGHT * new_val + (1 - WEIGHT) * old_ewma
        const WEIGHT: f64 = 0.3;
        // If the accumulated time slice is less than 100ms, the EWMA is not updated.
        const MIN_TIME_DIFF: Duration = Duration::from_millis(100);

        let mut inner = self.inner.lock().unwrap();
        let mut new_sum = Duration::default();
        let mut new_count = 0;
        // Now, we simplify the problem by merging samples from all levels. If we want
        // more accurate answer in the future, calculate for each level separately.
        for hist in &inner.time_slice_hist {
            // Call `metric` to get a consistent snapshot of sum and count.
            let metric_proto = hist.metric();
            let hist_proto = metric_proto.get_histogram();
            new_sum += Duration::from_secs_f64(hist_proto.get_sample_sum());
            new_count += hist_proto.get_sample_count();
        }
        let time_diff = new_sum.saturating_sub(inner.last_sum);
        let count_diff = new_count.saturating_sub(inner.last_count);
        if time_diff < MIN_TIME_DIFF || count_diff == 0 {
            return;
        }
        let new_val = time_diff / ((new_count - inner.last_count) as u32);
        let new_ewma = new_val.mul_f64(WEIGHT) + inner.ewma.mul_f64(1.0 - WEIGHT);
        inner.ewma = new_ewma;
        inner.last_sum = new_sum;
        inner.last_count = new_count;

        self.atomic_ewma_nanos
            .store(new_ewma.as_nanos() as u64, Ordering::Release);
    }

    pub fn get_ewma_time_slice(&self) -> Duration {
        Duration::from_nanos(self.atomic_ewma_nanos.load(Ordering::Acquire))
    }
}

#[derive(Clone)]
pub struct ReporterTicker<R: FlowStatsReporter> {
    reporter: R,
}

impl<R: FlowStatsReporter> PoolTicker for ReporterTicker<R> {
    fn on_tick(&mut self) {
        self.flush_metrics_on_tick();
    }
}

impl<R: FlowStatsReporter> ReporterTicker<R> {
    fn flush_metrics_on_tick(&mut self) {
        crate::storage::metrics::tls_flush(&self.reporter);
        crate::coprocessor::metrics::tls_flush(&self.reporter);
    }
}

#[cfg(test)]
fn get_unified_read_pool_name() -> String {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    format!(
        "unified-read-pool-test-{}",
        COUNTER.fetch_add(1, Ordering::Relaxed)
    )
}

#[cfg(not(test))]
fn get_unified_read_pool_name() -> String {
    UNIFIED_READ_POOL_THREAD.to_string()
}

#[inline]
pub fn build_yatp_read_pool<E: Engine, R: FlowStatsReporter>(
    config: &UnifiedReadPoolConfig,
    reporter: R,
    engine: E,
    resource_ctl: Option<Arc<ResourceController>>,
    resource_manager: Option<Arc<ResourceGroupManager>>,
    cleanup_method: CleanupMethod,
    enable_task_wait_metrics: bool,
) -> ReadPool {
    let unified_read_pool_name = get_unified_read_pool_name();
    build_yatp_read_pool_with_name(
        config,
        reporter,
        engine,
        resource_ctl,
        resource_manager,
        cleanup_method,
        unified_read_pool_name,
        enable_task_wait_metrics,
    )
}

pub fn build_yatp_read_pool_with_name<E: Engine, R: FlowStatsReporter>(
    config: &UnifiedReadPoolConfig,
    reporter: R,
    engine: E,
    resource_ctl: Option<Arc<ResourceController>>,
    resource_manager: Option<Arc<ResourceGroupManager>>,
    cleanup_method: CleanupMethod,
    unified_read_pool_name: String,
    enable_task_wait_metrics: bool,
) -> ReadPool {
    let raftkv = Arc::new(Mutex::new(engine));
    let builder = YatpPoolBuilder::new(ReporterTicker { reporter })
        .name_prefix(&unified_read_pool_name)
        .cleanup_method(cleanup_method)
        .stack_size(config.stack_size.0 as usize)
        .thread_count(
            1, // min_thread_count is controlled by readPoolConfigRunner
            config.max_thread_count,
            std::cmp::max(
                std::cmp::max(
                    UNIFIED_READPOOL_MIN_CONCURRENCY,
                    SysQuota::cpu_cores_quota() as usize,
                ),
                config.max_thread_count,
            ),
        )
        .after_start(move || {
            let engine = raftkv.lock().unwrap().clone();
            set_tls_engine(engine);
            set_io_type(IoType::ForegroundRead);
        })
        .before_stop(|| unsafe {
            destroy_tls_engine::<E>();
        })
        .enable_task_wait_metrics(enable_task_wait_metrics);

    let pool = if let Some(ref r) = resource_ctl {
        builder.build_priority_pool(r.clone())
    } else {
        builder.build_multi_level_pool()
    };
    let pool_thread_limit = pool.thread_count_limit();
    let time_slice_inspector = Arc::new(TimeSliceInspector::new(&unified_read_pool_name));
    ReadPool::Yatp {
        pool,
        pool_thread_limit,
        running_tasks: TaskPriority::priorities().map(|p| {
            UNIFIED_READ_POOL_RUNNING_TASKS
                .with_label_values(&[&unified_read_pool_name, p.as_str()])
        }),
        running_threads: {
            let running_threads =
                UNIFIED_READ_POOL_RUNNING_THREADS.with_label_values(&[&unified_read_pool_name]);
            running_threads.set(config.max_thread_count as _);
            running_threads
        },
        max_tasks: Arc::new(AtomicUsize::new(
            config
                .max_tasks_per_worker
                .saturating_mul(config.max_thread_count),
        )),
        pool_size: Arc::new(AtomicUsize::new(config.max_thread_count)),
        resource_ctl,
        resource_manager,
        time_slice_inspector,
    }
}

impl From<Vec<FuturePool>> for ReadPool {
    fn from(mut v: Vec<FuturePool>) -> ReadPool {
        assert_eq!(v.len(), 3);
        let read_pool_high = v.remove(2);
        let read_pool_normal = v.remove(1);
        let read_pool_low = v.remove(0);
        ReadPool::FuturePools {
            read_pool_high,
            read_pool_normal,
            read_pool_low,
        }
    }
}

struct ReadPoolCpuTimeTracker {
    yatp_total_time_elapsed: IntCounter,
    // the total time duration of each thread busy with handling tasks. This time also includes
    // the time when the threads are off-cpu, so it might be much higher than the actual cpu time.
    prev_total_task_handling_time_us: u64,
    prev_thread_check_time: Instant,
    prev_thread_usage_per_sec: f64,
    prev_total_cpu_time: u64,
    prev_cpu_check_time: Instant,
    prev_cpu_usage_per_second: f64,
}

impl ReadPoolCpuTimeTracker {
    fn new(pool_name: &str) -> Self {
        let now = Instant::now_coarse();
        let yatp_total_time_elapsed = MULTILEVEL_LEVEL_ELAPSED
            .get_metric_with_label_values(&[pool_name, "total"])
            .unwrap();
        let prev_total_task_handling_time_us = yatp_total_time_elapsed.get();

        Self {
            yatp_total_time_elapsed,
            prev_total_task_handling_time_us,
            prev_thread_check_time: now,
            prev_thread_usage_per_sec: 0.0,
            prev_total_cpu_time: 0,
            prev_cpu_check_time: now,
            prev_cpu_usage_per_second: 0.0,
        }
    }

    /// Get actual CPU usage of unified read pool threads using kernel thread
    /// stats.
    fn get_unified_read_pool_cpu(&mut self) -> f64 {
        #[cfg(test)]
        {
            // In test mode, return the manually set value if available
            if self.prev_cpu_usage_per_second > 0.0 {
                return self.prev_cpu_usage_per_second;
            }
        }
        use tikv_util::sys::thread::{full_thread_stat, ticks_per_second};

        let check_time = Instant::now_coarse();
        let duration = check_time.saturating_duration_since(self.prev_cpu_check_time);

        // Minimum duration check to avoid noise - if too soon, return prev value
        if duration < Duration::from_millis(500) {
            return self.prev_cpu_usage_per_second;
        }

        let mut current_total_cpu_time = 0i64;
        let pid = tikv_util::sys::thread::process_id();
        let tids: Vec<_> = tikv_util::sys::thread::thread_ids(pid).unwrap();
        // Collect CPU stats for each cached read pool worker thread
        for &tid in &tids {
            if let Ok(stat) = full_thread_stat(pid, tid) {
                // Look for unified read pool thread name pattern
                if matches_thread_name_prefix(&stat.command, UNIFIED_READ_POOL_THREAD) {
                    // Sum utime + stime (user + system time)
                    current_total_cpu_time += stat.utime + stat.stime;
                }
            }
        }

        // Calculate CPU time difference since last check
        let cpu_time_diff = current_total_cpu_time.saturating_sub(self.prev_total_cpu_time as i64);

        let cpu_utilization = if duration.as_secs_f64() > 0.0 && cpu_time_diff > 0 {
            // Convert CPU time to seconds using ticks_per_second
            let cpu_seconds = (cpu_time_diff as f64) / (ticks_per_second() as f64);
            let wall_seconds = duration.as_secs_f64();
            cpu_seconds / wall_seconds
        } else {
            0.0
        };

        self.prev_total_cpu_time = current_total_cpu_time as u64;
        self.prev_cpu_check_time = check_time;
        self.prev_cpu_usage_per_second = cpu_utilization;

        cpu_utilization
    }

    #[cfg(test)]
    fn set_test_cpu_utilization(&mut self, cpu: f64) {
        self.prev_cpu_usage_per_second = cpu;
    }

    /// Baseline thread usage measurement using yatp metrics (includes off-CPU
    /// time)
    fn prev_avg_thread_usage(&mut self) -> f64 {
        let check_time = Instant::now_coarse();
        let duration = check_time.saturating_duration_since(self.prev_thread_check_time);
        // if the check duration is too small, just return the latest cached value.
        if duration < Duration::from_millis(100) {
            return self.prev_thread_usage_per_sec;
        }
        let total_thread_time = self.yatp_total_time_elapsed.get();
        let total_thread_usage_per_sec = (total_thread_time - self.prev_total_task_handling_time_us)
            as f64
            / duration.as_micros() as f64;
        self.prev_total_task_handling_time_us = total_thread_time;
        self.prev_thread_check_time = check_time;
        self.prev_thread_usage_per_sec = total_thread_usage_per_sec;
        total_thread_usage_per_sec
    }
}
struct ReadPoolConfigRunner {
    // The period the timer last slept for, and so the window the tick's
    // measurements cover. `on_timeout` re-picks it after the adjustment, which
    // is what keeps it equal to the elapsed time rather than the next period.
    interval: Duration,
    // The value reflects the capacity already applied to the pool. Resize
    // transitions do not need to be queued because consumers only need the
    // current capacity.
    current_pool_size: Arc<AtomicUsize>,
    handle: ReadPoolHandle,
    cpu_time_tracker: ReadPoolCpuTimeTracker,
    process_stats: ProcessStat,
    min_thread_count: usize,
    // configed thread pool size, it's the min thread count to be scale. It is set to
    // max_thread_count
    core_thread_count: usize,
    // the max thread count can be scaled
    max_thread_count: usize,
    // the current active thread count
    cur_thread_count: usize,
    auto_adjust: bool,
    // CPU threshold from configuration (0 means disabled, RFC 0114)
    cpu_threshold: f64,
}

impl Runnable for ReadPoolConfigRunner {
    type Task = Task;
    fn run(&mut self, task: Self::Task) {
        match task {
            Task::PoolSize(requested) => {
                let effective = self.handle.clamp_thread_count(requested);
                if effective != requested {
                    warn!("read pool size clamped to YATP limits";
                          "requested" => requested, "effective" => effective);
                }
                self.core_thread_count = effective;
                self.max_thread_count = effective;
                self.set_thread_count(effective);
            }
            Task::AutoAdjust(s) => {
                self.auto_adjust = s;
            }
            Task::MaxTasksPerWorker(s) => {
                self.handle.set_max_tasks_per_worker(s);
            }
            Task::CpuThreshold(s) => {
                self.cpu_threshold = s;
            }
        }
    }
}

impl RunnableWithTimer for ReadPoolConfigRunner {
    fn get_interval(&self) -> Duration {
        self.interval
    }

    fn on_timeout(&mut self) {
        self.adjust_pool_size();
        // Re-picked every tick, and after the adjustment so a tick that has
        // just found the node loaded is followed by a fast one. Outside
        // adjust_pool_size because that returns early when auto_adjust is off,
        // and the period should not be frozen by it.
        self.interval = self.control_tick();
    }
}

impl ReadPoolConfigRunner {
    fn running_tasks(&self) -> i64 {
        match &self.handle {
            ReadPoolHandle::Yatp { running_tasks, .. } => {
                running_tasks.iter().map(|r| r.get()).sum()
            }
            _ => unreachable!(),
        }
    }

    // The period for the next tick, from the resource manager's last verdict:
    // shorter while the node is loaded. CONTROL_TICK when resource control is
    // off, which is the only case where there is no verdict to follow.
    fn control_tick(&self) -> Duration {
        match &self.handle {
            ReadPoolHandle::Yatp {
                resource_manager, ..
            } => resource_manager
                .as_ref()
                .map_or(CONTROL_TICK, |rm| rm.control_tick()),
            _ => CONTROL_TICK,
        }
    }

    // Adjust pool size using based on thread utilization or cpu utilization.
    fn adjust_pool_size(&mut self) {
        let resource_manager = match &self.handle {
            // The runner only exists for the unified (Yatp) pool; see
            // running_tasks(). `resource_manager` is None only when
            // resource-control.enabled is false, which is startup-only.
            ReadPoolHandle::Yatp {
                resource_manager, ..
            } => resource_manager.clone(),
            _ => unreachable!(),
        };

        // Pool sizing is gated entirely on auto_adjust: with it off the pool
        // stays at its configured size, exactly as before this change. Note
        // this also makes fair scheduling inert, since its release signal is
        // the pool recovering to core_thread_count — see
        // `Config::enable_fair_scheduling`.
        if !self.auto_adjust {
            self.reset_thread_count();
            // Release anything deprioritized while auto-adjustment was on, so
            // a stale flag can't outlive the pool movement that set it.
            if let Some(rm) = resource_manager.as_ref() {
                rm.reset_group_priorities();
            }
            return;
        }

        let read_pool_cpu = self.cpu_time_tracker.get_unified_read_pool_cpu();
        let thread_usage = self.cpu_time_tracker.prev_avg_thread_usage();
        let running_tasks = self.running_tasks();
        let process_cpu = match self.process_stats.cpu_usage() {
            Ok(p) => p,
            Err(e) => {
                warn!("fetch process cpu usage failed"; "err" => ?e);
                return;
            }
        };

        let mut target_cpu_cores = if self.cpu_threshold > 0.0 {
            self.cpu_threshold * SysQuota::cpu_cores_quota()
        } else {
            SysQuota::cpu_cores_quota()
        };

        // Fold the ResourceGroupManager's foreground-pressure-driven target
        // into the local ceiling — whichever is tighter wins. It returns no
        // ceiling when fair scheduling is off.
        if let Some(rm) = resource_manager.as_ref() {
            let rm_target_cpu =
                rm.compute_read_pool_target_cpu(read_pool_cpu, self.interval.as_secs_f64());
            target_cpu_cores = target_cpu_cores.min(rm_target_cpu);
        }
        READ_POOL_CPU_VEC
            .with_label_values(&["target"])
            .set(target_cpu_cores * 100.0);

        // Scaling out is otherwise a purely local decision (process CPU,
        // thread usage, task queue depth, or read_pool_cpu vs
        // target_cpu_cores). Additionally defer to the ResourceGroupManager's
        // idle signal so the pool doesn't grow while it's still trying to
        // protect foreground latency; it always allows scale-out when fair
        // scheduling is off.
        let scale_out_allowed = match resource_manager.as_ref() {
            Some(rm) => rm.read_pool_scale_up_allowed(),
            None => true,
        };

        // Thread-utilization ladder (process CPU, thread usage, queue depth).
        let busy_thread_scale_out = self.cur_thread_count < self.max_thread_count
            && scale_out_allowed
            && process_cpu * (self.cur_thread_count as f64 + 1.0) / (self.cur_thread_count as f64)
                < target_cpu_cores
            && thread_usage > self.cur_thread_count as f64 * READ_POOL_THREAD_HIGH_THRESHOLD
            && running_tasks > self.cur_thread_count as i64 * RUNNING_TASKS_PER_THREAD_THRESHOLD;

        let busy_thread_scale_in = self.cur_thread_count > self.min_thread_count
            && thread_usage < (self.cur_thread_count - 1) as f64 * READ_POOL_THREAD_LOW_THRESHOLD
            && running_tasks < self.cur_thread_count as i64 * RUNNING_TASKS_PER_THREAD_THRESHOLD;

        let busy_cpu_scale_in = read_pool_cpu > (1.0 + LEEWAY_FRACTION) * target_cpu_cores;
        let busy_cpu_scale_out = read_pool_cpu < LEEWAY_FACTOR * target_cpu_cores
            && self.cur_thread_count < self.core_thread_count
            && scale_out_allowed;

        let new_thread_count = if busy_cpu_scale_in {
            // CPU threshold takes precedence over busy thread scaling conditions
            std::cmp::max(
                std::cmp::max(
                    (target_cpu_cores).floor() as usize,
                    ((self.cur_thread_count as f64) * target_cpu_cores / read_pool_cpu).floor()
                        as usize,
                ),
                1, // minimum 1 running thread
            )
        } else if busy_cpu_scale_out {
            self.cur_thread_count + 1
        } else if busy_thread_scale_in {
            self.cur_thread_count - 1
        } else if busy_thread_scale_out {
            self.cur_thread_count + 1
        } else {
            self.cur_thread_count
        };

        self.set_thread_count(new_thread_count);

        // Only CPU pressure justifies penalizing a tenant, not an idle pool.
        if let Some(rm) = resource_manager.as_ref() {
            if busy_cpu_scale_in {
                rm.deprioritize_over_quota_groups();
            } else if self.cur_thread_count == self.core_thread_count {
                rm.reset_group_priorities();
            }
        }
    }

    /// Resizes the pool, no-op if it is already at `new_thread_count`.
    fn set_thread_count(&mut self, new_thread_count: usize) {
        let effective = self.handle.clamp_thread_count(new_thread_count);
        if effective != self.cur_thread_count {
            let effective = self.handle.scale_pool_size(effective);
            // Publish after the handle reflects the new capacity. A single atomic
            // value cannot lose the final state when several resizes happen before
            // the split controller refreshes.
            self.current_pool_size.store(effective, Ordering::Relaxed);
            self.cur_thread_count = effective;
        }
    }

    /// Restores the pool to its configured size, used when auto-adjustment is
    /// turned off and the ladder is no longer allowed to move it.
    fn reset_thread_count(&mut self) {
        self.set_thread_count(self.core_thread_count);
    }
}

enum Task {
    PoolSize(usize),
    AutoAdjust(bool),
    MaxTasksPerWorker(usize),
    CpuThreshold(f64),
}

impl std::fmt::Display for Task {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Task::PoolSize(s) => write!(f, "PoolSize({})", *s),
            Task::AutoAdjust(s) => write!(f, "AutoAdjust({})", *s),
            Task::MaxTasksPerWorker(s) => write!(f, "MaxTasksPerWorker({})", *s),
            Task::CpuThreshold(s) => write!(f, "CpuThreshold({})", *s),
        }
    }
}

pub struct ReadPoolConfigManager {
    scheduler: Scheduler<Task>,
}

impl ReadPoolConfigManager {
    pub fn new(
        handle: ReadPoolHandle,
        current_pool_size: Arc<AtomicUsize>,
        worker: &Worker,
        min_thread_count: usize,
        max_thread_count: usize,
        auto_adjust: bool,
        cpu_threshold: f64,
    ) -> Self {
        let max_thread_count = handle.clamp_thread_count(max_thread_count);
        let cur_thread_count = handle.get_normal_pool_size();
        current_pool_size.store(cur_thread_count, Ordering::Relaxed);
        let runner = ReadPoolConfigRunner {
            interval: CONTROL_TICK,
            current_pool_size,
            handle,
            cpu_time_tracker: ReadPoolCpuTimeTracker::new(&get_unified_read_pool_name()),
            process_stats: ProcessStat::cur_proc_stat().unwrap(),
            min_thread_count,
            core_thread_count: max_thread_count,
            cur_thread_count,
            max_thread_count,
            auto_adjust,
            cpu_threshold,
        };
        let scheduler = worker.start_with_timer("read-pool-config-worker", runner);

        Self { scheduler }
    }
}

impl Drop for ReadPoolConfigManager {
    fn drop(&mut self) {
        self.scheduler.stop();
    }
}

impl ConfigManager for ReadPoolConfigManager {
    fn dispatch(&mut self, change: ConfigChange) -> CfgResult<()> {
        if let Some(ConfigValue::Module(unified)) = change.get("unified") {
            if let Some(ConfigValue::Usize(max_thread_count)) = unified.get("max_thread_count") {
                self.scheduler.schedule(Task::PoolSize(*max_thread_count))?;
            }
            if let Some(ConfigValue::Bool(b)) = unified.get("auto_adjust_pool_size") {
                self.scheduler.schedule(Task::AutoAdjust(*b))?;
            }
            if let Some(ConfigValue::Usize(max_tasks)) = unified.get("max_tasks_per_worker") {
                self.scheduler
                    .schedule(Task::MaxTasksPerWorker(*max_tasks))?;
            }
            if let Some(ConfigValue::F64(cpu_threshold)) = unified.get("cpu_threshold") {
                self.scheduler
                    .schedule(Task::CpuThreshold(*cpu_threshold))?;
            }
        }
        info!(
            "readpool config changed";
            "change" => ?change,
        );
        Ok(())
    }
}

#[derive(Debug, Error)]
pub enum ReadPoolError {
    #[error("{0}")]
    FuturePoolFull(#[from] yatp_pool::Full),

    #[error("Unified read pool is full")]
    UnifiedReadPoolFull,

    #[error("Request rejected by admission control")]
    Rejected,

    #[error("Deadline exceeded before the task was admitted")]
    DeadlineExceeded,

    #[error("{0}")]
    Canceled(#[from] oneshot::Canceled),
}

mod metrics {
    use lazy_static::lazy_static;
    use prometheus::*;

    lazy_static! {
        pub static ref UNIFIED_READ_POOL_RUNNING_TASKS: IntGaugeVec = register_int_gauge_vec!(
            "tikv_unified_read_pool_running_tasks",
            "The number of running tasks in the unified read pool",
            &["name", "priority"]
        )
        .unwrap();
        pub static ref UNIFIED_READ_POOL_RUNNING_THREADS: IntGaugeVec = register_int_gauge_vec!(
            "tikv_unified_read_pool_thread_count",
            "The number of running threads in the unified read pool",
            &["name"]
        )
        .unwrap();
        pub static ref UNIFIED_READ_POOL_EVICTED_TASKS: IntCounter = register_int_counter!(
            "tikv_unified_read_pool_evicted_tasks",
            "Number of tasks evicted from the unified read pool by higher-priority tasks"
        )
        .unwrap();
        // Splits the two ServerIsBusy sources: wait gate and capacity gate.
        pub static ref UNIFIED_READ_POOL_BUSY_THRESHOLD_REJECTED: IntCounterVec =
            register_int_counter_vec!(
                "tikv_unified_read_pool_busy_threshold_rejected_total",
                "Requests rejected because the estimated read pool wait exceeded the client's busy threshold",
                &["resource_group"]
            )
            .unwrap();
        pub static ref UNIFIED_READ_POOL_BUSY_THRESHOLD_SKIPPED: IntCounterVec =
            register_int_counter_vec!(
                "tikv_unified_read_pool_busy_threshold_skipped_total",
                "Requests that skipped the estimated-wait gate because resource control manages the read queue",
                &["resource_group"]
            )
            .unwrap();
        pub static ref UNIFIED_READ_POOL_FULL_REJECTED: IntCounterVec =
            register_int_counter_vec!(
                "tikv_unified_read_pool_full_rejected_total",
                "Requests rejected because the unified read pool queue was at capacity",
                &["resource_group"]
            )
            .unwrap();
        pub static ref UNIFIED_READ_POOL_ESTIMATED_WAIT_US: IntGauge = register_int_gauge!(
            "tikv_unified_read_pool_estimated_wait_us",
            "Estimated queueing wait for a new unified read pool task, in microseconds"
        )
        .unwrap();
        pub static ref UNIFIED_READ_POOL_EWMA_TIME_SLICE_US: IntGauge = register_int_gauge!(
            "tikv_unified_read_pool_ewma_time_slice_us",
            "EWMA of a single task poll duration in the unified read pool, in microseconds"
        )
        .unwrap();
    }
}

#[cfg(test)]
mod tests {
    use std::{thread, time::Duration};

    use futures::channel::oneshot;
    use futures_executor::block_on;
    use kvproto::kvrpcpb::ResourceControlContext;
    use raftstore::store::{ReadStats, WriteStats};
    use resource_control::{ResourceGroupManager, config::Config as ResourceControlConfig};
    use tikv_util::resource_control::DEFAULT_RESOURCE_GROUP_NAME;

    use super::*;
    use crate::storage::TestEngineBuilder;

    #[derive(Clone)]
    struct DummyReporter;

    impl FlowStatsReporter for DummyReporter {
        fn report_read_stats(&self, _read_stats: ReadStats) {}
        fn report_write_stats(&self, _write_stats: WriteStats) {}
    }

    #[test]
    fn test_future_pools_spawn_submission_contract() {
        use std::sync::mpsc;

        use tracker::{GLOBAL_TRACKERS, RequestInfo, RequestType, Tracker, TrackerToken};

        fn new_tracker() -> TrackerToken {
            GLOBAL_TRACKERS.insert(Tracker::new(RequestInfo::new(
                &kvproto::kvrpcpb::Context::default(),
                RequestType::Unknown,
                0,
            )))
        }

        // Use one underlying pool for all priorities so the test focuses on lazy
        // submission and tracker propagation, not priority routing.
        let pool = YatpPoolBuilder::new(yatp_pool::DefaultTicker::default())
            .name_prefix("test-future-pools-spawn-contract")
            .build_future_pool();
        let handle = ReadPoolHandle::FuturePools {
            read_pool_high: pool.clone(),
            read_pool_normal: pool.clone(),
            read_pool_low: pool.clone(),
        };

        // Preserve the test thread's ambient tracker, then create distinct tokens
        // for the submitted task and the context that will poll its submission.
        let previous_tracker = get_tls_tracker_token();
        let task_tracker = new_tracker();
        let caller_tracker = new_tracker();
        set_tls_tracker_token(task_tracker);

        // `started` reports the token seen by the task, `release` keeps the task
        // pending so the running-task gauge is stable, and `finished` makes
        // teardown wait until the task reaches its end.
        let (started_tx, started_rx) = mpsc::channel();
        let (release_tx, release_rx) = oneshot::channel();
        let (finished_tx, finished_rx) = mpsc::channel();

        // Calling `spawn` must capture `task_tracker`, but must not enqueue the
        // task until the returned submission future is polled.
        let spawn_fut = handle.spawn(
            async move {
                started_tx.send(get_tls_tracker_token()).unwrap();
                release_rx.await.unwrap();
                finished_tx.send(()).unwrap();
            },
            CommandPri::Normal,
            1,
            TaskMetadata::default(),
            None,
        );

        // Poll the submission under a different tracker to ensure polling does
        // not overwrite the caller's TLS context.
        set_tls_tracker_token(caller_tracker);

        let running_tasks_before_poll = pool.get_running_task_count();
        // The first poll only admits and enqueues the task; it does not await the
        // task's completion.
        block_on(spawn_fut).unwrap();
        let observed_caller_tracker = get_tls_tracker_token();
        let running_tasks_after_poll = pool.get_running_task_count();
        let observed_task_tracker = started_rx.recv_timeout(Duration::from_secs(5)).unwrap();

        // The task reads its token while it runs, so let it reach the end
        // before removing the trackers it and the poller point at.
        release_tx.send(()).unwrap();
        finished_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        set_tls_tracker_token(previous_tracker);
        GLOBAL_TRACKERS.remove(task_tracker);
        GLOBAL_TRACKERS.remove(caller_tracker);

        assert_eq!(running_tasks_before_poll, 0);
        assert_eq!(running_tasks_after_poll, 1);
        // The task inherits its call-time tracker, while the poller's tracker is
        // preserved across submission.
        assert_eq!(observed_task_tracker, task_tracker);
        assert_eq!(observed_caller_tracker, caller_tracker);
    }

    #[test]
    fn test_yatp_full() {
        let config = UnifiedReadPoolConfig {
            min_thread_count: 1,
            max_thread_count: 2,
            max_tasks_per_worker: 1,
            ..Default::default()
        };
        // max running tasks number should be 2*1 = 2

        let engine = TestEngineBuilder::new().build().unwrap();
        let name = "test-yatp-full";
        let pool = build_yatp_read_pool_with_name(
            &config,
            DummyReporter,
            engine,
            None,
            None,
            CleanupMethod::InPlace,
            name.to_owned(),
            false,
        );

        let gen_task = || {
            let (tx, rx) = oneshot::channel::<()>();
            let task = async move {
                let _ = rx.await;
            };
            (task, tx)
        };

        let handle = pool.handle();
        let (task1, tx1) = gen_task();
        let (task2, _tx2) = gen_task();
        let (task3, _tx3) = gen_task();
        let (task4, _tx4) = gen_task();

        block_on(handle.spawn(task1, CommandPri::Normal, 1, TaskMetadata::default(), None))
            .unwrap();
        block_on(handle.spawn(task2, CommandPri::Normal, 2, TaskMetadata::default(), None))
            .unwrap();

        let full_rejected = || {
            UNIFIED_READ_POOL_FULL_REJECTED
                .with_label_values(&[DEFAULT_RESOURCE_GROUP_NAME])
                .get()
        };
        let before = full_rejected();

        thread::sleep(Duration::from_millis(300));
        match block_on(handle.spawn(task3, CommandPri::Normal, 3, TaskMetadata::default(), None)) {
            Err(ReadPoolError::UnifiedReadPoolFull) => {}
            _ => panic!("should return full error"),
        }
        // No resource group in the metadata, so the rejection is "default".
        assert!(
            full_rejected() > before,
            "the default group's full-pool rejection must be counted under \
             {DEFAULT_RESOURCE_GROUP_NAME}"
        );
        assert_eq!(
            UNIFIED_READ_POOL_FULL_REJECTED
                .with_label_values(&[""])
                .get(),
            0,
            "an empty group name must never reach the label"
        );
        tx1.send(()).unwrap();

        thread::sleep(Duration::from_millis(300));
        block_on(handle.spawn(task4, CommandPri::Normal, 4, TaskMetadata::default(), None))
            .unwrap();
        assert_eq!(
            UNIFIED_READ_POOL_RUNNING_TASKS
                .with_label_values(&[name, "medium"])
                .get(),
            2
        );
    }

    #[test]
    fn test_yatp_scale_up() {
        let config = UnifiedReadPoolConfig {
            min_thread_count: 1,
            max_thread_count: 2,
            max_tasks_per_worker: 1,
            ..Default::default()
        };
        // max running tasks number should be 2*1 = 2

        let engine = TestEngineBuilder::new().build().unwrap();
        let pool = build_yatp_read_pool(
            &config,
            DummyReporter,
            engine,
            None,
            None,
            CleanupMethod::InPlace,
            false,
        );

        let gen_task = || {
            let (tx, rx) = oneshot::channel::<()>();
            let task = async move {
                let _ = rx.await;
            };
            (task, tx)
        };

        let mut handle = pool.handle();
        let (task1, _tx1) = gen_task();
        let (task2, _tx2) = gen_task();
        let (task3, _tx3) = gen_task();
        let (task4, _tx4) = gen_task();
        let (task5, _tx5) = gen_task();

        block_on(handle.spawn(task1, CommandPri::Normal, 1, TaskMetadata::default(), None))
            .unwrap();
        block_on(handle.spawn(task2, CommandPri::Normal, 2, TaskMetadata::default(), None))
            .unwrap();

        thread::sleep(Duration::from_millis(300));
        match block_on(handle.spawn(task3, CommandPri::Normal, 3, TaskMetadata::default(), None)) {
            Err(ReadPoolError::UnifiedReadPoolFull) => {}
            _ => panic!("should return full error"),
        }

        handle.scale_pool_size(3);
        assert_eq!(handle.get_normal_pool_size(), 3);

        block_on(handle.spawn(task4, CommandPri::Normal, 4, TaskMetadata::default(), None))
            .unwrap();

        thread::sleep(Duration::from_millis(300));
        match block_on(handle.spawn(task5, CommandPri::Normal, 5, TaskMetadata::default(), None)) {
            Err(ReadPoolError::UnifiedReadPoolFull) => {}
            _ => panic!("should return full error"),
        }
    }

    #[test]
    fn test_online_resize_clamps_to_yatp_startup_limit() {
        use crossbeam::channel::{RecvTimeoutError, unbounded};

        let name = "test-yatp-online-resize";
        let config = UnifiedReadPoolConfig {
            min_thread_count: 1,
            max_thread_count: 2,
            max_tasks_per_worker: 2,
            auto_adjust_pool_size: true,
            ..Default::default()
        };
        let pool = build_yatp_read_pool_with_name(
            &config,
            DummyReporter,
            TestEngineBuilder::new().build().unwrap(),
            None,
            None,
            CleanupMethod::InPlace,
            name.to_owned(),
            false,
        );
        let ReadPool::Yatp {
            pool: yatp_pool, ..
        } = &pool
        else {
            unreachable!()
        };
        let (_, startup_limit) = yatp_pool.thread_count_limit();
        let handle = pool.handle();
        let storage_handle = handle.clone();
        let mut runner = ReadPoolConfigRunner {
            interval: CONTROL_TICK,
            current_pool_size: Arc::new(AtomicUsize::new(config.max_thread_count)),
            handle,
            cpu_time_tracker: ReadPoolCpuTimeTracker::new(name),
            process_stats: ProcessStat::cur_proc_stat().unwrap(),
            min_thread_count: config.min_thread_count,
            core_thread_count: config.max_thread_count,
            cur_thread_count: config.max_thread_count,
            max_thread_count: config.max_thread_count,
            auto_adjust: config.auto_adjust_pool_size,
            cpu_threshold: config.cpu_threshold,
        };

        runner.run(Task::MaxTasksPerWorker(3));
        runner.run(Task::PoolSize(startup_limit + 1));

        let published_size = runner.current_pool_size.load(Ordering::Relaxed);
        assert_eq!(published_size, startup_limit);
        assert_eq!(runner.core_thread_count, published_size);
        assert_eq!(runner.max_thread_count, published_size);
        assert_eq!(runner.cur_thread_count, published_size);
        assert_eq!(
            UNIFIED_READ_POOL_RUNNING_THREADS
                .with_label_values(&[name])
                .get(),
            published_size as i64
        );
        for handle in [&runner.handle, &storage_handle, &pool.handle()] {
            assert_eq!(handle.get_normal_pool_size(), published_size);
            let ReadPoolHandle::Yatp { max_tasks, .. } = handle else {
                unreachable!()
            };
            assert_eq!(max_tasks.load(Ordering::Relaxed), published_size * 3);
        }

        // Block inside each poll so an arrived task occupies a YATP worker.
        // Dropping release_tx also unblocks every task if an assertion fails.
        let active = Arc::new(AtomicUsize::new(0));
        let (arrived_tx, arrived_rx) = unbounded();
        let (release_tx, release_rx) = unbounded();
        let timeout = Duration::from_secs(5);
        for id in 0..published_size + 2 {
            let (active, arrived_tx, release_rx) =
                (active.clone(), arrived_tx.clone(), release_rx.clone());
            let task = async move {
                active.fetch_add(1, Ordering::SeqCst);
                let _ = arrived_tx.send(());
                let _ = release_rx.recv();
                active.fetch_sub(1, Ordering::SeqCst);
            };
            block_on(storage_handle.spawn(
                task,
                CommandPri::Normal,
                id as u64,
                TaskMetadata::default(),
                None,
            ))
            .unwrap();
        }
        for _ in 0..published_size {
            arrived_rx.recv_timeout(timeout).unwrap();
        }
        for _ in 0..2 {
            assert_eq!(
                arrived_rx.recv_timeout(Duration::from_millis(50)),
                Err(RecvTimeoutError::Timeout)
            );
            assert_eq!(active.load(Ordering::SeqCst), published_size);
            release_tx.send(()).unwrap();
            arrived_rx.recv_timeout(timeout).unwrap();
        }
        drop(release_tx);
        let drain_started = Instant::now();
        while runner.running_tasks() != 0 {
            assert!(drain_started.saturating_elapsed() < timeout);
            thread::sleep(Duration::from_millis(1));
        }

        runner.set_thread_count(1);
        assert_eq!(runner.cur_thread_count, 1);
        assert_eq!(runner.current_pool_size.load(Ordering::Relaxed), 1);
        assert_eq!(storage_handle.get_normal_pool_size(), 1);
        assert_eq!(runner.core_thread_count, startup_limit);
        assert_eq!(runner.max_thread_count, startup_limit);

        runner.run(Task::AutoAdjust(false));
        runner.adjust_pool_size();
        assert_eq!(runner.cur_thread_count, startup_limit);
        assert_eq!(
            runner.current_pool_size.load(Ordering::Relaxed),
            startup_limit
        );
        assert_eq!(storage_handle.get_normal_pool_size(), startup_limit);

        let pending_submission = storage_handle.spawn(
            async {},
            CommandPri::Normal,
            published_size as u64 + 2,
            TaskMetadata::default(),
            None,
        );
        runner.run(Task::PoolSize(1));
        runner.run(Task::MaxTasksPerWorker(1));
        assert_eq!(runner.core_thread_count, 1);
        assert_eq!(runner.max_thread_count, 1);
        assert_eq!(runner.cur_thread_count, 1);

        let (release_tx, release_rx) = oneshot::channel();
        block_on(storage_handle.spawn(
            async move {
                let _ = release_rx.await;
            },
            CommandPri::Normal,
            published_size as u64 + 3,
            TaskMetadata::default(),
            None,
        ))
        .unwrap();
        assert!(matches!(
            block_on(pending_submission),
            Err(ReadPoolError::UnifiedReadPoolFull)
        ));
        release_tx.send(()).unwrap();
    }

    #[test]
    fn test_yatp_scale_down() {
        let config = UnifiedReadPoolConfig {
            min_thread_count: 1,
            max_thread_count: 2,
            max_tasks_per_worker: 1,
            ..Default::default()
        };
        // max running tasks number for each priority should be 2*1 = 2

        let engine = TestEngineBuilder::new().build().unwrap();
        let pool = build_yatp_read_pool(
            &config,
            DummyReporter,
            engine,
            None,
            None,
            CleanupMethod::InPlace,
            false,
        );

        let gen_task = || {
            let (tx, rx) = oneshot::channel::<()>();
            let task = async move {
                let _ = rx.await;
            };
            (task, tx)
        };

        let mut handle = pool.handle();
        let (task1, tx1) = gen_task();
        let (task2, tx2) = gen_task();
        let (task3, _tx3) = gen_task();
        let (task4, _tx4) = gen_task();
        let (task5, _tx5) = gen_task();

        block_on(handle.spawn(task1, CommandPri::Normal, 1, TaskMetadata::default(), None))
            .unwrap();
        block_on(handle.spawn(task2, CommandPri::Normal, 2, TaskMetadata::default(), None))
            .unwrap();

        thread::sleep(Duration::from_millis(300));
        match block_on(handle.spawn(task3, CommandPri::Normal, 3, TaskMetadata::default(), None)) {
            Err(ReadPoolError::UnifiedReadPoolFull) => {}
            _ => panic!("should return full error"),
        }

        // spawn a high-priority task, should not return Full error.
        let (task_high, tx_h) = gen_task();
        let mut ctx = ResourceControlContext::default();
        ctx.override_priority = 16; // high priority
        let metadata = TaskMetadata::from_ctx(&ctx);
        let f = handle.spawn_handle(task_high, CommandPri::Normal, 6, metadata, None, None);
        tx_h.send(()).unwrap();
        block_on(f).unwrap();

        tx1.send(()).unwrap();
        tx2.send(()).unwrap();
        thread::sleep(Duration::from_millis(300));

        handle.scale_pool_size(1);
        assert_eq!(handle.get_normal_pool_size(), 1);

        block_on(handle.spawn(task4, CommandPri::Normal, 4, TaskMetadata::default(), None))
            .unwrap();

        thread::sleep(Duration::from_millis(300));
        match block_on(handle.spawn(task5, CommandPri::Normal, 5, TaskMetadata::default(), None)) {
            Err(ReadPoolError::UnifiedReadPoolFull) => {}
            _ => panic!("should return full error"),
        }
    }

    #[test]
    fn test_time_slice_inspector_ewma() {
        const MARGIN: f64 = 1e-5; // 10us

        let name = "test_time_slice_inspector_ewma";
        let inspector = TimeSliceInspector::new(name);
        let hist = yatp::metrics::TASK_POLL_DURATION.with_label_values(&[name, "0"]);

        // avg: 0.055, prev_ewma: 0 => new_ewma = 0.0165
        for i in 1..=10 {
            hist.observe(i as f64 * 0.01);
        }
        inspector.update();
        let ewma = inspector.get_ewma_time_slice().as_secs_f64();
        assert!((ewma - 0.0165).abs() < MARGIN);

        // avg: 0.0125, prev_ewma: 0.0165 => new_ewma = 0.0153
        for i in 5..=20 {
            hist.observe(i as f64 * 0.001);
        }
        inspector.update();
        let ewma = inspector.get_ewma_time_slice().as_secs_f64();
        assert!((ewma - 0.0153).abs() < MARGIN);

        // sum: 55ms, don't update ewma
        for i in 1..=10 {
            hist.observe(i as f64 * 0.001);
        }
        inspector.update();
        let ewma = inspector.get_ewma_time_slice().as_secs_f64();
        assert!((ewma - 0.0153).abs() < MARGIN);

        // avg: 0.00786, prev_ewma: 0.0153 => new_ewma = 0.01307
        for i in 5..=15 {
            hist.observe(i as f64 * 0.001);
        }
        inspector.update();
        let ewma = inspector.get_ewma_time_slice().as_secs_f64();
        assert!((ewma - 0.01307).abs() < MARGIN);
    }

    #[test]
    fn test_config_validation_cpu_threshold() {
        use tikv_util::config::ReadableSize;
        // Valid cpu_threshold
        let valid_config = UnifiedReadPoolConfig {
            min_thread_count: 1,
            max_thread_count: 2,
            stack_size: ReadableSize::mb(2),
            max_tasks_per_worker: 2,
            auto_adjust_pool_size: true,
            cpu_threshold: 0.7,
        };
        // Just verify config can be created
        assert_eq!(valid_config.cpu_threshold, 0.7);

        // Test disabled threshold (0.0)
        let disabled_config = UnifiedReadPoolConfig {
            cpu_threshold: 0.0,
            ..valid_config
        };
        assert_eq!(disabled_config.cpu_threshold, 0.0);
    }

    #[test]
    fn test_cpu_threshold_scale_down_and_up() {
        use tikv_util::worker::Worker;

        let min_thread_count = (0.8 * SysQuota::cpu_cores_quota()) as usize;
        let max_thread_count = SysQuota::cpu_cores_quota() as usize;
        let config = UnifiedReadPoolConfig {
            min_thread_count,
            max_thread_count,
            max_tasks_per_worker: 4,
            cpu_threshold: 0.6, // 60% threshold
            auto_adjust_pool_size: true,
            ..Default::default()
        };

        let engine = TestEngineBuilder::new().build().unwrap();
        let pool = build_yatp_read_pool(
            &config,
            DummyReporter,
            engine,
            None,
            None,
            CleanupMethod::InPlace,
            false,
        );

        let handle = pool.handle();
        let worker = Worker::new("test-worker");

        // Create ReadPoolConfigRunner with a real CPU tracker first
        let mut runner = ReadPoolConfigRunner {
            interval: Duration::from_secs(10),
            current_pool_size: Arc::new(AtomicUsize::new(config.min_thread_count)),
            handle: handle.clone(),
            cpu_time_tracker: ReadPoolCpuTimeTracker::new("test-pool"),
            process_stats: ProcessStat::cur_proc_stat().unwrap(),
            min_thread_count: config.min_thread_count,
            core_thread_count: config.min_thread_count,
            cur_thread_count: config.min_thread_count,
            max_thread_count: config.max_thread_count,
            auto_adjust: true,
            cpu_threshold: config.cpu_threshold,
        };

        assert_eq!(runner.cur_thread_count, min_thread_count);

        // Test 1: Set high CPU utilization using test helper
        runner
            .cpu_time_tracker
            .set_test_cpu_utilization(0.8 * SysQuota::cpu_cores_quota());

        let initial_threads = runner.cur_thread_count;
        runner.adjust_pool_size(); // Call the REAL adjust_pool_size method

        assert!(
            runner.cur_thread_count < initial_threads,
            "Thread count should decrease when CPU usage is high. Before: {}, After: {}",
            initial_threads,
            runner.cur_thread_count
        );

        // Test 2: Set low CPU utilization to test scale up
        runner
            .cpu_time_tracker
            .set_test_cpu_utilization(0.3 * num_cpus::get() as f64);
        let before_scale_up = runner.cur_thread_count;

        runner.adjust_pool_size();

        // Should not scale down further when CPU is low
        if before_scale_up < runner.core_thread_count {
            assert!(
                runner.cur_thread_count >= before_scale_up,
                "Thread count should not decrease further when CPU is low"
            );
        }

        worker.stop();
    }

    // A task whose admission is delayed by resource limiter debt gives up once
    // its admission deadline passes, instead of waiting out the whole debt,
    // and releases its admission delay slot.
    #[test]
    fn test_spawn_handle_admission_respects_deadline() {
        // One delayed request at a time, so a leaked delay slot would make the
        // next delayed request be rejected instead.
        let rm_config = resource_control::config::Config {
            admission_max_delayed_count: 1,
            ..Default::default()
        };
        let resource_manager = Arc::new(ResourceGroupManager::new(rm_config));
        let engine = TestEngineBuilder::new().build().unwrap();
        let pool = build_yatp_read_pool(
            &UnifiedReadPoolConfig::default(),
            DummyReporter,
            engine,
            None,
            Some(resource_manager),
            CleanupMethod::InPlace,
            false,
        );
        let handle = pool.handle();
        // About a minute of background egress debt at 1 KiB/s.
        let limiter = Arc::new(ResourceLimiter::new(
            "test-bg".to_owned(),
            f64::INFINITY,
            f64::INFINITY,
            0,
            true,
        ));
        limiter.set_egress_limit_for_test(1024.0);
        limiter.consume_egress(64 * 1024);
        assert!(limiter.admission_delay(true) > Duration::from_secs(30));

        let metadata = TaskMetadata::from_ctx(&ResourceControlContext::default());
        for _ in 0..2 {
            let started_at = Instant::now();
            let res = block_on(handle.spawn_handle(
                async { 42 },
                CommandPri::Normal,
                1,
                metadata.deep_clone(),
                Some(limiter.clone()),
                Some(Deadline::from_now(Duration::from_millis(100))),
            ));
            assert!(
                matches!(res, Err(ReadPoolError::DeadlineExceeded)),
                "{res:?}"
            );
            assert!(started_at.saturating_elapsed() < Duration::from_secs(10));
        }

        // Without a deadline, a task with no limiter is not delayed at all.
        let res = block_on(handle.spawn_handle(
            async { 42 },
            CommandPri::Normal,
            2,
            metadata,
            None,
            None,
        ));
        assert_eq!(res.unwrap(), 42);
    }

    #[test]
    fn test_read_pool_pressure_scale_down_with_resource_manager() {
        use tikv_util::worker::Worker;

        let config = UnifiedReadPoolConfig {
            min_thread_count: 1,
            max_thread_count: 8,
            max_tasks_per_worker: 4,
            // cpu_threshold left at its 0.0 default on purpose: covers the
            // default-config path.
            auto_adjust_pool_size: true,
            ..Default::default()
        };
        // Two-phase scheduling must be enabled for adjust_pool_size to fold
        // the ResourceGroupManager's target CPU into target_cpu_cores at all.
        let rm_config = resource_control::config::Config {
            enable_fair_scheduling: true,
            ..Default::default()
        };
        let resource_manager = Arc::new(ResourceGroupManager::new(rm_config));

        let engine = TestEngineBuilder::new().build().unwrap();
        let pool = build_yatp_read_pool(
            &config,
            DummyReporter,
            engine,
            None,
            Some(resource_manager.clone()),
            CleanupMethod::InPlace,
            false,
        );

        let handle = pool.handle();
        let worker = Worker::new("test-worker");
        let mut runner = ReadPoolConfigRunner {
            interval: Duration::from_secs(10),
            current_pool_size: Arc::new(AtomicUsize::new(config.max_thread_count)),
            handle: handle.clone(),
            cpu_time_tracker: ReadPoolCpuTimeTracker::new("test-pool"),
            process_stats: ProcessStat::cur_proc_stat().unwrap(),
            min_thread_count: config.min_thread_count,
            core_thread_count: 8,
            cur_thread_count: 8,
            max_thread_count: config.max_thread_count,
            auto_adjust: true,
            cpu_threshold: config.cpu_threshold,
        };

        // Drive online_adjust_resource_quota so read_pool_cpu_pressure() > 0,
        // matching how the real GroupQuotaAdjustWorker tick would set it.
        resource_manager.set_bg_cpu_at_floor(true);
        resource_manager.online_adjust_resource_quota(90.0);
        assert!(resource_manager.read_pool_cpu_pressure() > 0.0);

        runner.cpu_time_tracker.set_test_cpu_utilization(4.0);

        let before_first_tick = runner.cur_thread_count;
        runner.adjust_pool_size();

        assert!(
            runner.cur_thread_count < before_first_tick && runner.cur_thread_count > 1,
            "a single tick should reduce the pool gradually, not collapse it straight to the \
             minimum; before: {}, after: {}",
            before_first_tick,
            runner.cur_thread_count
        );

        // Repeated ticks settle at floor(0.85 * 4.0) = 3, the ceiling's floor.
        for _ in 0..20 {
            runner.adjust_pool_size();
        }
        assert_eq!(
            runner.cur_thread_count, 3,
            "sustained pressure should converge to and stabilize at the target ceiling's floor, got {}",
            runner.cur_thread_count
        );

        worker.stop();
    }

    #[test]
    fn test_read_pool_scale_out_blocked_until_resource_manager_allows_it() {
        use tikv_util::worker::Worker;

        let config = UnifiedReadPoolConfig {
            min_thread_count: 1,
            max_thread_count: 8,
            max_tasks_per_worker: 4,
            cpu_threshold: 0.0,
            auto_adjust_pool_size: true,
            ..Default::default()
        };
        // Two-phase scheduling must be enabled for adjust_pool_size to defer
        // to the resource manager's read_pool_scale_up_allowed() signal.
        let rm_config = resource_control::config::Config {
            enable_fair_scheduling: true,
            ..Default::default()
        };
        let resource_manager = Arc::new(ResourceGroupManager::new(rm_config));

        let engine = TestEngineBuilder::new().build().unwrap();
        let pool = build_yatp_read_pool(
            &config,
            DummyReporter,
            engine,
            None,
            Some(resource_manager.clone()),
            CleanupMethod::InPlace,
            false,
        );

        let handle = pool.handle();
        let worker = Worker::new("test-worker");
        let mut runner = ReadPoolConfigRunner {
            interval: Duration::from_secs(10),
            current_pool_size: Arc::new(AtomicUsize::new(2)),
            handle: handle.clone(),
            cpu_time_tracker: ReadPoolCpuTimeTracker::new("test-pool"),
            process_stats: ProcessStat::cur_proc_stat().unwrap(),
            // min_thread_count == cur_thread_count so busy_thread_scale_in
            // (unrelated to the resource manager) can't confound the result.
            min_thread_count: 2,
            core_thread_count: 8,
            cur_thread_count: 2,
            max_thread_count: config.max_thread_count,
            auto_adjust: true,
            cpu_threshold: config.cpu_threshold,
        };

        // Comfortably idle read-pool CPU: with no ResourceGroupManager, this
        // alone would trigger busy_cpu_scale_out. read_pool_scale_up_allowed()
        // defaults to false, so scheduling must block the grow.
        assert!(!resource_manager.read_pool_scale_up_allowed());
        runner.cpu_time_tracker.set_test_cpu_utilization(0.01);

        runner.adjust_pool_size();

        assert_eq!(
            runner.cur_thread_count, 2,
            "scheduling should block scale-out until the resource manager allows it, got {}",
            runner.cur_thread_count
        );

        // Once the resource manager reports the system is comfortably idle,
        // scale-out proceeds normally.
        resource_manager.online_adjust_resource_quota(0.0);
        assert!(resource_manager.read_pool_scale_up_allowed());

        runner.adjust_pool_size();

        assert_eq!(
            runner.cur_thread_count, 3,
            "scale-out should proceed once the resource manager allows it, got {}",
            runner.cur_thread_count
        );

        worker.stop();
    }

    // Runner with auto-adjust off. Every other read pool test enables it,
    // which is why the fair-scheduling coupling went unnoticed.
    fn test_runner(
        auto_adjust: bool,
        resource_manager: Option<Arc<ResourceGroupManager>>,
    ) -> (ReadPoolConfigRunner, tikv_util::worker::Worker) {
        let config = UnifiedReadPoolConfig {
            min_thread_count: 1,
            max_thread_count: 8,
            max_tasks_per_worker: 4,
            auto_adjust_pool_size: auto_adjust,
            ..Default::default()
        };
        let engine = TestEngineBuilder::new().build().unwrap();
        let pool = build_yatp_read_pool(
            &config,
            DummyReporter,
            engine,
            None,
            resource_manager,
            CleanupMethod::InPlace,
            false,
        );
        let handle = pool.handle();
        let worker = Worker::new("test-worker");
        let runner = ReadPoolConfigRunner {
            interval: Duration::from_secs(10),
            current_pool_size: Arc::new(AtomicUsize::new(config.max_thread_count)),
            handle,
            cpu_time_tracker: ReadPoolCpuTimeTracker::new("test-pool"),
            process_stats: ProcessStat::cur_proc_stat().unwrap(),
            min_thread_count: config.min_thread_count,
            core_thread_count: 8,
            cur_thread_count: 8,
            max_thread_count: config.max_thread_count,
            auto_adjust,
            cpu_threshold: config.cpu_threshold,
        };
        (runner, worker)
    }

    #[test]
    fn test_phase1_group_released_when_auto_adjust_is_off() {
        // Auto-adjust off makes fair scheduling inert, so a flag set while it
        // was on must not outlive it: the pool no longer moves, and pool
        // movement is what would otherwise release the group.
        let rm_config = resource_control::config::Config {
            enable_fair_scheduling: true,
            ..Default::default()
        };
        let resource_manager = Arc::new(ResourceGroupManager::new(rm_config));
        let ctl = resource_manager.derive_controller("read".into(), true);

        let group = tikv_util::resource_control::DEFAULT_RESOURCE_GROUP_NAME;
        resource_manager.record_ru_consumption(group, 1000);

        let phase0 = ctl.get_priority(group.as_bytes(), CommandPri::Normal);
        ctl.set_group_phase(group.as_bytes(), true);
        let phase1 = ctl.get_priority(group.as_bytes(), CommandPri::Normal);
        assert!(phase1 > phase0, "sanity: group should be in phase 1");

        let (mut runner, worker) = test_runner(false, Some(resource_manager.clone()));
        runner.adjust_pool_size();

        let after = ctl.get_priority(group.as_bytes(), CommandPri::Normal);
        assert!(
            after < phase1,
            "auto-adjust off should release phase 1; phase1: {}, after: {}",
            phase1,
            after
        );

        worker.stop();
    }

    #[test]
    fn test_raw_auto_scaling_without_resource_manager() {
        // Auto-adjust on with no resource manager still runs the original
        // thread-utilization ladder; with it off the pool must not move. Same
        // conditions either way, so the only variable is the gate itself.
        let (mut runner, worker) = test_runner(true, None);
        let before = runner.cur_thread_count;
        runner.adjust_pool_size();
        assert_eq!(
            runner.cur_thread_count,
            before - 1,
            "an idle pool should scale in by one step"
        );
        worker.stop();

        let (mut runner, worker) = test_runner(false, None);
        let before = runner.cur_thread_count;
        runner.adjust_pool_size();
        assert_eq!(
            runner.cur_thread_count, before,
            "auto-adjust off must leave the pool at its configured size"
        );
        worker.stop();
    }

    #[test]
    fn test_no_scaling_when_both_fair_scheduling_and_auto_adjust_are_off() {
        // Control: with both off there is nothing to maintain, so the pool
        // must stay put.
        let rm_config = resource_control::config::Config {
            enable_fair_scheduling: false,
            ..Default::default()
        };
        let resource_manager = Arc::new(ResourceGroupManager::new(rm_config));
        let (mut runner, worker) = test_runner(false, Some(resource_manager));

        runner.cpu_time_tracker.set_test_cpu_utilization(4.0);
        let before = runner.cur_thread_count;

        runner.adjust_pool_size();

        assert_eq!(
            runner.cur_thread_count, before,
            "pool must not scale when both fair scheduling and auto-adjust are off"
        );

        worker.stop();
    }

    #[test]
    fn test_auto_adjust_off_pins_thread_count_with_fair_scheduling_on() {
        // The thread ladder is bounded (min == max == core_thread_count) rather
        // than gated on auto_adjust, so an idle pool must not drift. Without
        // that bound the idle thread usage here trips busy_thread_scale_in.
        let rm_config = resource_control::config::Config {
            enable_fair_scheduling: true,
            ..Default::default()
        };
        let resource_manager = Arc::new(ResourceGroupManager::new(rm_config));
        let (mut runner, worker) = test_runner(false, Some(resource_manager));
        // A wider configured range than core: only the effective bound stops
        // the ladder from using it.
        runner.min_thread_count = 1;
        runner.max_thread_count = 16;

        // No foreground pressure, so there is no CPU ceiling and the thread
        // ladder is the only thing that could move the pool.
        let before = runner.cur_thread_count;
        for _ in 0..5 {
            runner.adjust_pool_size();
        }

        assert_eq!(
            runner.cur_thread_count, before,
            "auto-adjust off must pin the pool at core_thread_count, got {}",
            runner.cur_thread_count
        );

        worker.stop();
    }

    #[test]
    fn test_phase1_group_released_when_fair_scheduling_is_disabled() {
        // With auto-adjust off too the tick returns early, so the release has
        // to happen on that path or the flag goes live again on re-enable.
        let rm_config = resource_control::config::Config {
            enable_fair_scheduling: true,
            ..Default::default()
        };
        let resource_manager = Arc::new(ResourceGroupManager::new(rm_config));
        let ctl = resource_manager.derive_controller("read".into(), true);

        let group = tikv_util::resource_control::DEFAULT_RESOURCE_GROUP_NAME;
        resource_manager.record_ru_consumption(group, 1000);

        let phase0 = ctl.get_priority(group.as_bytes(), CommandPri::Normal);
        ctl.set_group_phase(group.as_bytes(), true);
        let phase1 = ctl.get_priority(group.as_bytes(), CommandPri::Normal);
        assert!(phase1 > phase0, "sanity: group should be in phase 1");

        // Disable fair scheduling, as an online config update would.
        resource_manager
            .get_config()
            .update(|c| -> Result<(), ()> {
                c.enable_fair_scheduling = false;
                Ok(())
            })
            .unwrap();

        let (mut runner, worker) = test_runner(true, Some(resource_manager.clone()));
        // Pin the thread ladder so it can't shrink the pool and send the tick
        // down the deprioritize branch instead of the release one.
        runner.min_thread_count = runner.core_thread_count;
        runner.adjust_pool_size();

        // Re-enable: a stale flag would come back deprioritized here.
        resource_manager
            .get_config()
            .update(|c| -> Result<(), ()> {
                c.enable_fair_scheduling = true;
                Ok(())
            })
            .unwrap();

        let after = ctl.get_priority(group.as_bytes(), CommandPri::Normal);
        assert!(
            after < phase1,
            "disabling fair scheduling should clear phase 1; phase1: {}, after: {}",
            phase1,
            after
        );

        worker.stop();
    }

    #[test]
    fn test_phase1_group_released_when_pool_recovers() {
        // A group deprioritized while the pool was scaled in must be released
        // once the pool is back at core_thread_count.
        let rm_config = resource_control::config::Config {
            enable_fair_scheduling: true,
            ..Default::default()
        };
        let resource_manager = Arc::new(ResourceGroupManager::new(rm_config));
        let ctl = resource_manager.derive_controller("read".into(), true);

        // set_group_phase only touches already-registered groups; the default
        // one always is. record_ru_consumption puts it in the RU trackers,
        // which reset_group_priorities iterates.
        let group = tikv_util::resource_control::DEFAULT_RESOURCE_GROUP_NAME;
        resource_manager.record_ru_consumption(group, 1000);

        let before_phase1 = ctl.get_priority(group.as_bytes(), CommandPri::Normal);
        ctl.set_group_phase(group.as_bytes(), true);
        let phase1_priority = ctl.get_priority(group.as_bytes(), CommandPri::Normal);
        // The phase bit sits well above the virtual-time tag, so it dominates
        // any drift between reads.
        assert!(
            phase1_priority > before_phase1,
            "sanity: entering phase 1 should raise the encoded priority; \
             phase0: {}, phase1: {}",
            before_phase1,
            phase1_priority
        );

        let (mut runner, worker) = test_runner(true, Some(resource_manager.clone()));
        // Pin the thread ladder so the pool stays at core_thread_count and the
        // tick takes the release branch.
        runner.min_thread_count = runner.core_thread_count;
        assert_eq!(runner.cur_thread_count, runner.core_thread_count);

        runner.adjust_pool_size();

        let released_priority = ctl.get_priority(group.as_bytes(), CommandPri::Normal);
        assert!(
            released_priority < phase1_priority,
            "group should be released from phase 1 once the pool is back at \
             core_thread_count; phase1: {}, after: {}",
            phase1_priority,
            released_priority
        );

        worker.stop();
    }

    #[test]
    fn test_yatp_task_poll_duration_metric() {
        let count_metric = |name: &str| -> u64 {
            let mut sum = 0;
            for i in 0..=2 {
                let hist =
                    yatp::metrics::TASK_POLL_DURATION.with_label_values(&[name, &format!("{}", i)]);
                sum += hist.get_sample_count();
            }
            sum
        };

        for control in [false, true] {
            let name = format!("test_yatp_task_poll_duration_metric_{}", control);
            let (resource_ctl, resource_manager) = if control {
                let rm = Arc::new(ResourceGroupManager::default());
                let ctl = rm.derive_controller(name.clone(), true);
                (Some(ctl), Some(rm))
            } else {
                (None, None)
            };
            let config = UnifiedReadPoolConfig {
                min_thread_count: 1,
                max_thread_count: 2,
                max_tasks_per_worker: 1,
                ..Default::default()
            };

            let engine = TestEngineBuilder::new().build().unwrap();

            let pool = build_yatp_read_pool_with_name(
                &config,
                DummyReporter,
                engine,
                resource_ctl,
                resource_manager,
                CleanupMethod::InPlace,
                name.clone(),
                false,
            );

            let gen_task = || {
                let (tx, rx) = oneshot::channel::<()>();
                let task = async move {
                    // sleep the thread 100ms to trigger flushing the metrics.
                    std::thread::sleep(std::time::Duration::from_millis(100));
                    let _ = rx.await;
                };
                (task, tx)
            };

            let handle = pool.handle();
            let (task1, tx1) = gen_task();
            let (task2, tx2) = gen_task();

            block_on(handle.spawn(task1, CommandPri::Normal, 1, TaskMetadata::default(), None))
                .unwrap();
            block_on(handle.spawn(task2, CommandPri::Normal, 2, TaskMetadata::default(), None))
                .unwrap();

            tx1.send(()).unwrap();
            tx2.send(()).unwrap();

            thread::sleep(Duration::from_millis(300));
            assert_eq!(count_metric(&name), 2);
            drop(pool);
        }
    }

    // Duplicated from resource_control::resource_group::tests which is
    // #[cfg(test)] pub(crate) and not accessible from this crate.
    fn new_resource_group_ru(
        name: String,
        ru: u64,
        group_priority: u32,
    ) -> kvproto::resource_manager::ResourceGroup {
        use kvproto::resource_manager::{GroupMode, GroupRequestUnitSettings, ResourceGroup};
        let mut group = ResourceGroup::new();
        group.set_name(name);
        group.set_mode(GroupMode::RuMode);
        group.set_priority(group_priority);
        let mut ru_setting = GroupRequestUnitSettings::new();
        ru_setting.mut_r_u().mut_settings().set_fill_rate(ru);
        group.set_r_u_settings(ru_setting);
        group
    }

    #[test]
    fn test_yatp_eviction() {
        // Test that when the read pool is full, a higher-priority incoming task
        // can evict the lowest-priority queued task.
        //
        // Strategy: Use 1 worker thread and max_tasks_per_worker=4 (total=4).
        // Spawn 1 blocking task to occupy the only worker thread, then spawn
        // 3 low-priority tasks that will sit in the queue. The pool is now
        // "full" (4 running_tasks). A high-priority task should evict one of
        // the queued low-priority tasks.
        //
        // Note on the two priority systems:
        // - `override_priority` (in ResourceControlContext) determines the TaskPriority
        //   bucket (High/Medium/Low) used for running_tasks counters. Both groups use 0
        //   here, so all tasks are "medium".
        // - Resource group priority (1 vs 16) is what peek_priority_of uses for the
        //   eviction comparison. "high_group" (priority=16) produces a numerically
        //   smaller value than "low_group" (priority=1), meaning it is scheduled first
        //   and can evict low_group tasks.
        let resource_manager = Arc::new(ResourceGroupManager::default());
        let low_group = new_resource_group_ru("low_group".into(), 5000, 1);
        resource_manager.add_resource_group(low_group);
        let high_group = new_resource_group_ru("high_group".into(), 5000, 16);
        resource_manager.add_resource_group(high_group);

        let name = "test-yatp-eviction";
        let resource_ctl = resource_manager.derive_controller(name.into(), true);

        let config = UnifiedReadPoolConfig {
            min_thread_count: 1,
            max_thread_count: 1,
            max_tasks_per_worker: 4,
            ..Default::default()
        };

        let engine = TestEngineBuilder::new().build().unwrap();
        let pool = build_yatp_read_pool_with_name(
            &config,
            DummyReporter,
            engine,
            Some(resource_ctl),
            Some(resource_manager),
            CleanupMethod::InPlace,
            name.to_owned(),
            false,
        );

        let gen_task = || {
            let (tx, rx) = oneshot::channel::<()>();
            let task = async move {
                let _ = rx.await;
            };
            (task, tx)
        };

        let handle = pool.handle();

        let low_ctx = ResourceControlContext {
            resource_group_name: "low_group".to_string(),
            override_priority: 0,
            ..Default::default()
        };

        // Task 1: synchronously blocks the only worker thread so that it
        // cannot pop any further tasks from the global priority queue. An
        // async-only future (oneshot::channel::await) would return Pending
        // immediately, letting the worker loop back and drain tasks 2-4 from
        // the queue before the eviction attempt — causing a race.
        let (block_tx, block_rx) = std::sync::mpsc::channel::<()>();
        let task1 = async move {
            let _ = block_rx.recv();
        };
        block_on(handle.spawn(
            task1,
            CommandPri::Normal,
            1,
            TaskMetadata::from_ctx(&low_ctx),
            None,
        ))
        .unwrap();

        // Wait for task1 to be picked up and block the worker.
        thread::sleep(Duration::from_millis(300));

        // Tasks 2-4: these will sit in the global queue since the worker is
        // blocked by task1.
        let (task2, _tx2) = gen_task();
        let (task3, _tx3) = gen_task();
        let (task4, _tx4) = gen_task();

        block_on(handle.spawn(
            task2,
            CommandPri::Normal,
            2,
            TaskMetadata::from_ctx(&low_ctx),
            None,
        ))
        .unwrap();
        block_on(handle.spawn(
            task3,
            CommandPri::Normal,
            3,
            TaskMetadata::from_ctx(&low_ctx),
            None,
        ))
        .unwrap();
        block_on(handle.spawn(
            task4,
            CommandPri::Normal,
            4,
            TaskMetadata::from_ctx(&low_ctx),
            None,
        ))
        .unwrap();

        // Verify pool is full: spawning another low-priority task should fail.
        let (task_low5, _tx_low5) = gen_task();
        match block_on(handle.spawn(
            task_low5,
            CommandPri::Normal,
            5,
            TaskMetadata::from_ctx(&low_ctx),
            None,
        )) {
            Err(ReadPoolError::UnifiedReadPoolFull) => {}
            other => panic!(
                "expected UnifiedReadPoolFull for low-priority task, got {:?}",
                other.err()
            ),
        }

        // Now spawn a high-priority task — should succeed via eviction of a
        // queued low-priority task.
        let (task_high, _tx_high) = gen_task();
        let high_ctx = ResourceControlContext {
            resource_group_name: "high_group".to_string(),
            override_priority: 0,
            ..Default::default()
        };

        block_on(handle.spawn(
            task_high,
            CommandPri::High,
            6,
            TaskMetadata::from_ctx(&high_ctx),
            None,
        ))
        .expect("high-priority task should succeed via eviction");

        // The eviction metric should have been incremented.
        assert!(
            UNIFIED_READ_POOL_EVICTED_TASKS.get() >= 1,
            "eviction counter should be incremented"
        );

        // Unblock task1 so the worker thread can resume and the pool can
        // shut down cleanly.
        let _ = block_tx.send(());
        thread::sleep(Duration::from_millis(300));
    }

    #[test]
    fn test_busy_threshold_rejection_is_counted() {
        let config = UnifiedReadPoolConfig {
            min_thread_count: 1,
            max_thread_count: 1,
            max_tasks_per_worker: 100,
            ..Default::default()
        };
        let resource_manager = Arc::new(ResourceGroupManager::default());
        resource_manager.add_resource_group(new_resource_group_ru("noisy".into(), 5000, 1));
        let engine = TestEngineBuilder::new().build().unwrap();
        let pool = build_yatp_read_pool_with_name(
            &config,
            DummyReporter,
            engine,
            None,
            Some(resource_manager.clone()),
            CleanupMethod::InPlace,
            "test-busy-threshold".to_owned(),
            false,
        );
        let handle = pool.handle();

        // Both the poll duration and the queue must be non-zero to gate.
        let (inspector, running_tasks) = match &handle {
            ReadPoolHandle::Yatp {
                time_slice_inspector,
                running_tasks,
                ..
            } => (time_slice_inspector, running_tasks),
            _ => panic!("expected a yatp pool"),
        };
        inspector.atomic_ewma_nanos.store(
            Duration::from_millis(1).as_nanos() as u64,
            std::sync::atomic::Ordering::Release,
        );
        running_tasks[0].add(500);
        assert_eq!(
            handle.get_estimated_wait_duration(),
            Some(Duration::from_millis(500)),
            "500 queued tasks on one worker at 1ms per poll"
        );

        let counter = |g: &str| {
            UNIFIED_READ_POOL_BUSY_THRESHOLD_REJECTED
                .with_label_values(&[g])
                .get()
        };
        let before = counter("noisy");
        // 0 means no gate; 1s is above the estimate. Neither rejects.
        handle
            .check_busy_threshold(Duration::ZERO, b"noisy")
            .expect("a zero threshold disables the gate");
        handle
            .check_busy_threshold(Duration::from_secs(1), b"noisy")
            .expect("1s is above the 500ms estimate");
        assert_eq!(counter("noisy"), before);

        let err = handle
            .check_busy_threshold(Duration::from_millis(100), b"noisy")
            .expect_err("the estimate is over the threshold");
        assert_eq!(err.estimated_wait_ms, 500);
        assert_eq!(counter("noisy"), before + 1, "rejection must be counted");
        assert_eq!(
            counter("quiet"),
            0,
            "rejection must be attributed to its own group"
        );

        // No name means the default group, not an empty label.
        let default_before = counter(DEFAULT_RESOURCE_GROUP_NAME);
        handle
            .check_busy_threshold(Duration::from_millis(100), b"")
            .expect_err("the estimate is over the threshold");
        assert_eq!(counter(""), 0, "an unset group must not become a label");
        assert_eq!(counter(DEFAULT_RESOURCE_GROUP_NAME), default_before + 1);

        running_tasks[0].sub(500);
    }

    #[test]
    fn test_busy_threshold_yields_to_an_attributed_overload() {
        let config = UnifiedReadPoolConfig {
            min_thread_count: 1,
            max_thread_count: 1,
            max_tasks_per_worker: 100,
            ..Default::default()
        };
        let resource_manager =
            Arc::new(ResourceGroupManager::new(ResourceControlConfig::default()));
        resource_manager.add_resource_group(new_resource_group_ru("rc".into(), 5000, 1));
        let _ctl = resource_manager.derive_controller("read".into(), true);
        let engine = TestEngineBuilder::new().build().unwrap();
        let pool = build_yatp_read_pool_with_name(
            &config,
            DummyReporter,
            engine,
            None,
            Some(resource_manager.clone()),
            CleanupMethod::InPlace,
            "test-busy-threshold-rc".to_owned(),
            false,
        );
        let handle = pool.handle();
        let (inspector, running_tasks) = match &handle {
            ReadPoolHandle::Yatp {
                time_slice_inspector,
                running_tasks,
                ..
            } => (time_slice_inspector, running_tasks),
            _ => panic!("expected a yatp pool"),
        };
        inspector.atomic_ewma_nanos.store(
            Duration::from_millis(1).as_nanos() as u64,
            std::sync::atomic::Ordering::Release,
        );
        running_tasks[0].add(500);
        let threshold = Duration::from_millis(100);
        assert_eq!(
            handle.get_estimated_wait_duration(),
            Some(Duration::from_millis(500)),
            "the wait is still measured, and still reported as a metric"
        );

        // Nobody named yet, so the gate behaves as it always has.
        assert!(!resource_manager.has_noisy_groups());
        handle
            .check_busy_threshold(threshold, b"rc")
            .expect_err("with no attribution the advisory applies");

        // A loaded node with background at its floor is what the detector acts on.
        resource_manager.record_ru_consumption("rc", 10_000_000);
        resource_manager.set_bg_cpu_at_floor(true);
        // Two ticks: blame needs `MIN_ENGAGE_TICKS` of sustained overshoot.
        resource_manager.online_adjust_resource_quota(90.0);
        resource_manager.online_adjust_resource_quota(90.0);
        assert!(
            resource_manager.has_noisy_groups(),
            "the overload is attributed"
        );
        assert!(!resource_manager.reports_noisy_groups());
        handle
            .check_busy_threshold(threshold, b"rc")
            .expect_err("with reporting disabled the advisory still applies");

        // Write admission reports noisy groups but leaves reads unprotected,
        // so victims keep their replica fallback.
        resource_manager
            .get_config()
            .update(|c| -> Result<(), ()> {
                c.enable_write_admission_control = true;
                Ok(())
            })
            .unwrap();
        resource_manager.refresh_cached_config();
        assert!(resource_manager.reports_noisy_groups());
        assert!(!resource_manager.protects_reads());
        handle
            .check_busy_threshold(threshold, b"rc")
            .expect_err("write-side control alone does not lift the advisory");

        resource_manager
            .get_config()
            .update(|c| -> Result<(), ()> {
                c.enable_write_admission_control = false;
                c.enable_read_admission_control = true;
                Ok(())
            })
            .unwrap();
        resource_manager.refresh_cached_config();

        let skipped = UNIFIED_READ_POOL_BUSY_THRESHOLD_SKIPPED.with_label_values(&["rc"]);
        let before = skipped.get();
        handle
            .check_busy_threshold(threshold, b"rc")
            .expect("attribution supersedes the whole-pool advisory");
        assert_eq!(skipped.get(), before + 1);

        // Releasing the scheduler alone is not enough while the throttle holds.
        resource_manager.reset_group_priorities();
        assert!(resource_manager.has_noisy_groups(), "still throttled");
        handle
            .check_busy_threshold(threshold, b"rc")
            .expect("and so the gate stays out of the way");

        resource_manager
            .get_config()
            .update(|c| -> Result<(), ()> {
                c.enable_read_admission_control = false;
                Ok(())
            })
            .unwrap();
        resource_manager.refresh_cached_config();
        assert!(resource_manager.has_noisy_groups(), "still throttled");
        handle
            .check_busy_threshold(threshold, b"rc")
            .expect_err("disabling read-side control online restores the advisory");

        // A quiet node ramps the limit back, then release finds nothing held.
        for _ in 0..100 {
            resource_manager.online_adjust_resource_quota(0.0);
        }
        resource_manager.reset_group_priorities();
        assert!(!resource_manager.has_noisy_groups());
        handle
            .check_busy_threshold(threshold, b"rc")
            .expect_err("with nobody named the advisory applies again");

        running_tasks[0].sub(500);
    }

    #[test]
    fn test_auto_adjust_disable_updates_pool_size() {
        let config = UnifiedReadPoolConfig {
            min_thread_count: 2,
            max_thread_count: 8,
            max_tasks_per_worker: 10,
            ..Default::default()
        };

        let engine = TestEngineBuilder::new().build().unwrap();
        let pool = build_yatp_read_pool(
            &config,
            DummyReporter,
            engine,
            None,
            None,
            CleanupMethod::InPlace,
            false,
        );
        let handle = pool.handle();

        let core_thread_count = config.max_thread_count;
        let max_thread_count = config.max_thread_count;
        let process_stats = match tikv_util::sys::cpu_time::ProcessStat::cur_proc_stat() {
            Ok(process_stats) => process_stats,
            Err(_) => return,
        };

        let mut runner = ReadPoolConfigRunner {
            interval: CONTROL_TICK,
            current_pool_size: Arc::new(AtomicUsize::new(5)),
            handle,
            cpu_time_tracker: ReadPoolCpuTimeTracker::new("test"),
            process_stats,
            min_thread_count: core_thread_count,
            core_thread_count,
            max_thread_count,
            cur_thread_count: core_thread_count,
            auto_adjust: true,
            cpu_threshold: READ_POOL_THREAD_HIGH_THRESHOLD,
        };

        runner.cur_thread_count = 5;
        runner.run(Task::AutoAdjust(false));

        // The config task only changes the gate. The timer owns pool sizing.
        assert_eq!(runner.cur_thread_count, 5);
        assert_eq!(runner.current_pool_size.load(Ordering::Relaxed), 5);

        // The next timer tick restores the configured size and publishes it to
        // the split controller.
        runner.adjust_pool_size();
        assert_eq!(runner.cur_thread_count, core_thread_count);
        assert_eq!(
            runner.current_pool_size.load(Ordering::Relaxed),
            core_thread_count
        );
    }
}
