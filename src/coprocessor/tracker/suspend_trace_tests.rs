// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    future::Future,
    sync::{Arc, mpsc},
    time::Duration,
};

use ::tracker::track;
use futures::channel::oneshot;
use tikv_kv::RocksEngine;
use yatp::{
    ThreadPool,
    queue::Extras,
    task::future::{TaskCell, TaskWaitTrace},
};

use super::{
    COPR_SAMPLED_SUSPEND_EVENTS, COPR_SAMPLED_SUSPEND_SECONDS, ReqContext, ReqTag, Tracker,
};

const TIMEOUT: Duration = Duration::from_secs(10);

fn test_pool() -> ThreadPool<TaskCell> {
    use resource_control::ResourceGroupManager;
    use tikv_util::yatp_pool::{
        DefaultTicker, YatpPoolBuilder,
        fair_queue::{FairQueue, FairQueueConfig},
    };

    let queue = FairQueue::new(
        Arc::new(ResourceGroupManager::new(Default::default())),
        FairQueueConfig {
            max_tasks: 8,
            max_tasks_per_group: 8,
            cpu_cores: 1.0,
            cpu_ratio: 1.0,
            cpu_refill_interval: Duration::from_millis(1),
            slice_precharge: Duration::from_micros(500),
            max_idle_service_lag: Duration::from_secs(1),
            max_time_slice: Duration::from_millis(1),
        },
    );
    YatpPoolBuilder::new(DefaultTicker::default())
        .name_prefix("test-cop-suspend-read-queue")
        .thread_count(1, 1, 1)
        .build_fair_pool(queue)
}

fn spawn_sample(
    pool: &ThreadPool<TaskCell>,
    group: &'static str,
    handler: impl Future<Output = ()> + Send + 'static,
) -> (Arc<TaskWaitTrace>, mpsc::Receiver<Duration>) {
    let mut tracker = Tracker::<RocksEngine>::new(
        ReqContext::default_for_test(),
        ReqTag::select,
        Duration::MAX,
        group.to_owned(),
    );
    let trace = tracker.start_suspend_sample();
    let (done, result) = mpsc::channel();
    let task = async move {
        tracker.on_scheduled();
        tracker.on_snapshot_finished();
        tracker.on_begin_all_items();
        track(handler, &mut tracker).await;
        tracker.report_unary_suspend();
        tracker.on_finish_all_items();
        super::tls_flush_suspend();
        done.send(tracker.total_suspend_time).unwrap();
    };
    pool.spawn(TaskCell::new_with_wait_trace(
        task,
        Extras::multilevel_default(),
        Some(trace.clone()),
    ));
    (trace, result)
}

fn seconds(group: &str, stage: &str) -> f64 {
    COPR_SAMPLED_SUSPEND_SECONDS
        .with_label_values(&[group, stage])
        .get()
}

fn events(group: &str, event: &str) -> u64 {
    COPR_SAMPLED_SUSPEND_EVENTS
        .with_label_values(&[group, event])
        .get()
}

#[test]
fn test_sampled_suspend_counters_flush_once() {
    use super::{TaskWaitSnapshot, tls_collect_suspend, tls_flush_suspend};

    const GROUP: &str = "test_suspend_counter_batch";
    let millis = Duration::from_millis;
    let waits = TaskWaitSnapshot {
        idle: millis(1),
        queued: millis(2),
        enqueues: 1,
        inline_repolls: 2,
    };
    tls_collect_suspend(GROUP, millis(5), waits, 3);
    // The second sample is over-accounted by 1ms. The residual in the first
    // sample must not conceal that discrepancy in the aggregate.
    tls_collect_suspend(GROUP, millis(2), waits, 3);
    assert_eq!(events(GROUP, "request"), 0);
    tls_flush_suspend();
    assert_eq!(events(GROUP, "request"), 2);
    assert_eq!(events(GROUP, "gap"), 6);
    assert_eq!(events(GROUP, "requeue"), 2);
    assert_eq!(events(GROUP, "inline_repoll"), 4);
    assert_eq!(events(GROUP, "over_accounted"), 1);
    for (stage, ms) in [("idle", 2), ("queued", 4), ("other", 2), ("total", 7)] {
        assert_eq!(seconds(GROUP, stage), millis(ms).as_secs_f64());
    }
    tls_flush_suspend();
    assert_eq!(events(GROUP, "request"), 2);
    assert_eq!(seconds(GROUP, "total"), millis(7).as_secs_f64());
}

#[test]
fn test_sampled_cop_suspend_on_read_queue() {
    const GROUP: &str = "test_cop_suspend_on_read_queue";
    let pool = test_pool();
    let (entered, entered_rx) = mpsc::channel();
    let (wake, ready) = oneshot::channel::<()>();
    let (trace, result) = spawn_sample(&pool, GROUP, async move {
        entered.send(()).unwrap();
        ready.await.unwrap();
    });
    entered_rx.recv_timeout(TIMEOUT).unwrap();

    // Getting the only worker proves the Cop has returned Pending and reached IDLE.
    let (occupied, occupied_rx) = mpsc::channel();
    let (release, released) = mpsc::channel();
    pool.spawn(async move {
        occupied.send(()).unwrap();
        released.recv_timeout(TIMEOUT).unwrap();
    });
    occupied_rx.recv_timeout(TIMEOUT).unwrap();
    let first = trace.snapshot();
    assert_eq!(first.enqueues, 1);
    assert_eq!(first.idle, Duration::ZERO);
    wake.send(()).unwrap();
    let notified = trace.snapshot();
    assert!(notified.idle > Duration::ZERO);
    // The wake enqueued the Cop, but the worker cannot take it yet.
    assert_eq!(notified.enqueues, first.enqueues);
    release.send(()).unwrap();

    let total = result.recv_timeout(TIMEOUT).unwrap().as_secs_f64();
    let dispatched = trace.snapshot();
    assert_eq!(events(GROUP, "request"), 1);
    assert_eq!(events(GROUP, "gap"), 1);
    assert_eq!(events(GROUP, "requeue"), 1);
    assert_eq!(events(GROUP, "over_accounted"), 0);
    assert_eq!(seconds(GROUP, "idle"), notified.idle.as_secs_f64());
    let queued = dispatched.queued - first.queued;
    assert!(queued > Duration::ZERO);
    assert_eq!(seconds(GROUP, "queued"), queued.as_secs_f64());
    assert_eq!(seconds(GROUP, "total"), total);
    let sum = seconds(GROUP, "idle") + seconds(GROUP, "queued") + seconds(GROUP, "other");
    assert!((sum - total).abs() < 1e-9);

    // A handler that completes in its first poll counts in the denominator;
    // time spent in its initial queue must contribute zero to every stage.
    const IMMEDIATE: &str = "test_cop_suspend_immediate";
    let (_, done) = spawn_sample(&pool, IMMEDIATE, async {});
    assert_eq!(done.recv_timeout(TIMEOUT).unwrap(), Duration::ZERO);
    assert_eq!(events(IMMEDIATE, "request"), 1);
    assert_eq!(events(IMMEDIATE, "gap"), 0);
    assert_eq!(events(IMMEDIATE, "requeue"), 0);
    for stage in ["idle", "queued", "other", "total"] {
        assert_eq!(seconds(IMMEDIATE, stage), 0.0);
    }
}
