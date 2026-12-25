// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    any::Any,
    fmt,
    marker::PhantomData,
    mem::ManuallyDrop,
    sync::{Arc, Mutex},
    time::Duration,
};

use concurrency_manager::ConcurrencyManager;
use encryption::BackupEncryptionManager;
use engine_traits::KvEngine;
use futures::TryFutureExt;
use grpcio::{RpcStatus, RpcStatusCode};
use kvproto::metapb::{Region, RegionEpoch};
use pd_client::PdClient;
use raftstore::{
    coprocessor::{CmdBatch, ObserveId, RegionInfoProvider},
    router::CdcHandle,
};
use resolved_ts::{LeadershipResolver, resolve_by_raft};
use tikv::{
    config::{BackupStreamConfig, ResolvedTsConfig},
    storage::txn::txn_status_cache::TxnStatusCache,
};
use tikv_util::{
    debug, defer, info,
    memory::MemoryQuota,
    sys::thread::ThreadBuildWrapper,
    thread_name_prefix::BACKUP_STREAM_THREAD,
    time::{Instant, Limiter},
    worker::{Runnable, Scheduler},
};
use tokio::{
    io::Result as TokioResult,
    runtime::Runtime,
    sync::{Semaphore, mpsc::Sender},
};
use tracing_active_tree::root;
use txn_types::TimeStamp;

use super::metrics::HANDLE_EVENT_DURATION_HISTOGRAM;
pub use crate::checkpoint_manager::RegionSet;
use crate::{
    checkpoint_manager::{CheckpointManager, GetCheckpointResult, Subscription},
    collector::{Event, FlushResult},
    errors::{Error, Result},
    event_loader::{InitialDataLoader, ScanData},
    future,
    metadata::{MetadataClient, StreamTask, store::MetaStore},
    metrics,
    observer::BackupStreamObserver,
    router::{self, ApplyEvents, Router, TaskInstanceId, TaskSelector},
    subscription_manager::{RegionSubscriptionManager, ResolvedRegions, check_leadership},
    subscription_track::SubscriptionTracer,
    task_observer::TaskObserver,
    try_send,
    utils::{self, StopWatch},
};

mod subscription;
pub(crate) use subscription::RegionSubscriptionHandle;

pub struct Endpoint<S, R, E: KvEngine, PDC> {
    pub task_observer: TaskObserver<S, R, PDC>,
    pub(crate) scheduler: Scheduler<Task>,
    pub(crate) store_id: u64,
    pub(crate) engine: PhantomData<E>,
    pub(crate) pd_client: Arc<PDC>,
    pub(crate) concurrency_manager: ConcurrencyManager,

    // Note: some of the fields are public so test cases are able to access them.
    pub range_router: Router,
    pool: ManuallyDrop<Runtime>,
    scan_pool: ManuallyDrop<Runtime>,
    failover_time: Option<Instant>,
    pub initial_scan_semaphore: Arc<Semaphore>,
}

impl<S, R, E: KvEngine, PDC> Drop for Endpoint<S, R, E, PDC> {
    fn drop(&mut self) {
        // SAFETY: Both runtimes are initialized in new, taken exactly once
        // here, and never accessed through Endpoint after being taken.
        unsafe {
            ManuallyDrop::take(&mut self.scan_pool).shutdown_background();
            ManuallyDrop::take(&mut self.pool).shutdown_background();
        }
    }
}

impl<S, R, E, PDC> Endpoint<S, R, E, PDC>
where
    R: RegionInfoProvider + 'static + Clone,
    E: KvEngine,
    PDC: PdClient + 'static,
    S: MetaStore + 'static,
{
    pub fn new<RT: CdcHandle<E> + 'static>(
        store_id: u64,
        store: S,
        config: BackupStreamConfig,
        resolved_ts_config: ResolvedTsConfig,
        scheduler: Scheduler<Task>,
        observer: BackupStreamObserver,
        accessor: R,
        router: RT,
        pd_client: Arc<PDC>,
        concurrency_manager: ConcurrencyManager,
        resolver: BackupStreamResolver<RT, E>,
        backup_encryption_manager: BackupEncryptionManager,
        txn_status_cache: Arc<TxnStatusCache>,
    ) -> Self {
        crate::metrics::STREAM_ENABLED.inc();
        let pool = create_tokio_runtime((config.num_threads / 2).max(1), BACKUP_STREAM_THREAD)
            .expect("failed to create tokio runtime for backup stream worker.");

        let meta_client = MetadataClient::new(store, store_id);
        let conf = router::Config::from_backup_stream_config(&config);
        let range_router = Router::new(conf, backup_encryption_manager);

        let initial_scan_memory_quota = Arc::new(MemoryQuota::new(
            config.initial_scan_pending_memory_quota.0 as _,
        ));
        let limit = if config.initial_scan_rate_limit.0 > 0 {
            config.initial_scan_rate_limit.0 as f64
        } else {
            f64::INFINITY
        };
        let initial_scan_throughput_quota = Limiter::new(limit);
        info!("the endpoint of stream backup started"; "path" => %config.temp_path);

        let initial_scan_semaphore = Arc::new(Semaphore::new(config.initial_scan_concurrency));
        let (leadership, checks) = tokio::sync::mpsc::unbounded_channel();
        let worker = check_leadership(
            resolver,
            checks,
            scheduler.clone(),
            resolved_ts_config.advance_ts_interval.0,
        );
        pool.spawn(root!("check_leadership"; worker));
        let scan_pool = subscription::create_scan_pool(config.num_threads.div_ceil(2).max(1));
        let subscriptions = RegionSubscriptionHandle::new(
            observer,
            accessor,
            RegionSubscriptionManager::new(leadership),
            InitialDataLoader::new(
                scheduler.clone(),
                initial_scan_memory_quota.clone(),
                initial_scan_throughput_quota,
                // NOTE: in fact we can get rid of the `Arc`. Just need to warp the router when the
                // scanner pool is created. But at that time the handle has been sealed in the
                // `InitialScan` trait -- we cannot do that.
                Arc::new(Mutex::new(router)),
                Arc::clone(&initial_scan_semaphore),
            ),
            scheduler.clone(),
            initial_scan_memory_quota,
            txn_status_cache,
            pool.handle().clone(),
            scan_pool.handle().clone(),
        );
        let task_observer = TaskObserver {
            meta_client,
            scheduler: scheduler.clone(),
            store_id,
            pd_client: pd_client.clone(),
            pool: pool.handle().clone(),
            subscriptions,
            config,
            collector: None,
            last_flush_ts: Default::default(),
        };
        task_observer.start();
        let ep = Endpoint {
            initial_scan_semaphore,
            task_observer,
            range_router,
            scheduler,
            pool: ManuallyDrop::new(pool),
            scan_pool: ManuallyDrop::new(scan_pool),
            store_id,
            engine: PhantomData,
            pd_client,
            concurrency_manager,
            failover_time: None,
        };
        ep.pool.spawn(root!(ep.min_ts_worker()));
        ep
    }
}

impl<S, R, E, PDC> Endpoint<S, R, E, PDC>
where
    S: MetaStore + 'static,
    R: RegionInfoProvider + Clone + 'static,
    E: KvEngine,
    PDC: PdClient + 'static,
{
    /// Convert a batch of events to the cmd batch, and update the resolver
    /// status.
    fn record_batch(subs: &mut SubscriptionTracer, batch: CmdBatch) -> Result<ApplyEvents> {
        let region_id = batch.region_id;
        let resolver = match subs.get_subscription_of(region_id) {
            Some(rts) => rts,
            None => {
                debug!("the region isn't registered (no resolver found) but sent to backup_batch, maybe stale."; "region_id" => %region_id);
                // Sadly, we know nothing about the epoch in this context. Thankfully this is a
                // local error and won't be sent to outside.
                return Err(Error::ObserveCanceled(region_id, RegionEpoch::new()));
            }
        };
        // Stale data is acceptable, while stale locks may block the checkpoint
        // advancing.
        // ```text
        // Let L be the instant some key locked, U be the instant it unlocked,
        // +---------*-------L-----------U--*-------------+
        //           ^   ^----(1)----^      ^ We get the snapshot for initial scanning at here.
        //           +- If we issue refresh resolver at here, and the cmd batch (1) is the last cmd batch of the first observing.
        //              ...the background initial scanning may keep running, and the lock would be sent to the scanning.
        //              ...note that (1) is the last cmd batch of first observing, so the unlock event would never be sent to us.
        //              ...then the lock would get an eternal life in the resolver :|
        //                 (Before we refreshing the resolver for this region again)
        // ```
        if batch.pitr_id != resolver.handle.id {
            debug!("stale command"; "region_id" => %region_id, "now" => ?resolver.handle.id, "remote" => ?batch.pitr_id);
            return Err(Error::ObserveCanceled(region_id, RegionEpoch::new()));
        }

        let kvs = ApplyEvents::from_cmd_batch(batch, resolver.resolver())?;
        Ok(kvs)
    }

    fn backup_batch(&mut self, batch: CmdBatch, instance_id: &TaskInstanceId) {
        let mut sw = StopWatch::by_now();
        let region_id = batch.region_id;
        let id = batch.pitr_id;
        let subscriptions = &mut self.task_observer.subscriptions;
        let kvs = match Self::record_batch(&mut subscriptions.manager.subs, batch) {
            Err(Error::OutOfQuota { region_id }) => {
                subscriptions.on_high_memory_usage(region_id, id);
                return;
            }
            Err(Error::ObserveCanceled(..)) => return,
            Err(err) => {
                err.report(format_args!(
                    "unexpected error during handling region event for {}.",
                    region_id
                ));
                return;
            }
            Ok(batch) if batch.is_empty() => return,
            Ok(batch) => batch,
        };
        HANDLE_EVENT_DURATION_HISTOGRAM
            .with_label_values(&["to_stream_event"])
            .observe(sw.lap().as_secs_f64());
        let metrics = metrics::DataMetrics::new(kvs.size(), Some((sw, region_id, kvs.len())));
        fail::fail_point!("log_backup_batch_delay");
        self.range_router.on_data(instance_id, kvs, None, metrics);
    }

    fn on_scan_data(&mut self, data: ScanData) {
        let ScanData {
            id,
            mut events,
            quota,
            metrics,
            barrier,
        } = data;
        let subscriptions = &mut self.task_observer.subscriptions;
        let Some(sub) = subscriptions
            .manager
            .subs
            .get_subscription_of(events.region_id)
        else {
            return;
        };
        // A Stop, split or task replacement can overtake a queued scan batch.
        if sub.handle.id != id {
            return;
        }
        if let Err(err) = events.track_scan_locks(sub.resolver()) {
            // Invalidate this scan before a queued ScanDone can advance it.
            let region = sub.meta.clone();
            subscriptions.on_observe_result(region, id, Err(Box::new(err)));
            return;
        }
        let Some(collector) = &self.task_observer.collector else {
            return;
        };
        self.range_router.on_data(
            &collector.handle.instance_id(),
            events,
            Some(quota),
            metrics,
        );
        if let Some(done) = barrier {
            // The entire batch might have been filtered out. Still wait for
            // earlier batches in the same Collector FIFO to release quota.
            collector.handle.send(Event::ScanBarrier(done));
        }
    }

    /// Obtain the current `min_ts` and `pd_tso` from PD.
    ///
    /// Returns `Err` when PD is unreachable — callers must decide whether to
    /// skip the operation or propagate the error.
    fn prepare_min_ts(&self) -> future![Result<(TimeStamp, TimeStamp)>] {
        let pd_cli = self.pd_client.clone();
        let cm = self.concurrency_manager.clone();
        async move {
            let pd_tso = pd_cli.get_tso().await.map_err(Error::from)?;
            cm.update_max_ts(pd_tso, "backup-stream").unwrap();
            let min_ts = cm.global_min_lock_ts().unwrap_or(TimeStamp::max());
            Ok((Ord::min(pd_tso, min_ts), pd_tso))
        }
    }

    fn on_update_change_config(&mut self, cfg: BackupStreamConfig) {
        let concurrency_diff = cfg.initial_scan_concurrency as isize
            - self.task_observer.config.initial_scan_concurrency as isize;
        info!(
            "update log backup config";
             "config" => ?cfg,
             "concurrency_diff" => concurrency_diff,
        );
        if let Some(collector) = &self.task_observer.collector {
            collector.handle.send(Event::ChangeConfig {
                file_size_limit: cfg.file_size_limit.0,
                cache_size: cfg.temp_file_memory_quota.0 as usize,
                max_flush_interval: cfg.max_flush_interval.0,
            });
        }
        self.update_semaphore_capacity(&self.initial_scan_semaphore, concurrency_diff);

        self.task_observer.config = cfg;
    }

    pub fn on_modify_observe(&mut self, op: ObserveOp) {
        self.task_observer.subscriptions.handle(op);
    }

    /// Used by tests that need to flush all initial data.
    pub fn initial_scan_finished(&self) -> bool {
        self.task_observer.subscriptions.manager.subs.is_ready()
    }

    fn update_semaphore_capacity(&self, sema: &Arc<Semaphore>, diff: isize) {
        use std::cmp::Ordering::*;
        match diff.cmp(&0) {
            Less => {
                self.pool.spawn(root!(
                    Arc::clone(sema)
                    .acquire_many_owned(-diff as _)
                    // It is OK to trivially ignore the Error case (semaphore has been closed, we are shutting down the server.)
                    .map_ok(|p| p.forget())
                ));
            }
            Equal => {}
            Greater => {
                sema.add_permits(diff as _);
            }
        }
    }

    pub fn run_task(&mut self, task: Task) {
        debug!("run backup stream task"; "task" => ?task, "store_id" => %self.store_id);
        let now = Instant::now_coarse();
        let label = task.label();
        defer! {
            metrics::INTERNAL_ACTOR_MESSAGE_HANDLE_DURATION.with_label_values(&[label])
                .observe(now.saturating_elapsed_secs())
        }
        match task {
            Task::WatchTask(op) => self
                .task_observer
                .handle_watch_task(op, &mut self.range_router),
            Task::BatchEvent(events) => self.do_backup(events),
            Task::ScanData(data) => self.on_scan_data(data),
            // Forward the RPC after all preceding apply batches have enqueued Data.
            Task::ForceFlush(sel, cb) => {
                for handler in self.range_router.select_task_handler(sel.reference()) {
                    handler.send(Event::ForceFlush(cb.clone()));
                }
            }
            Task::ModifyObserve(op) => self.on_modify_observe(op),
            Task::FatalError(instance_id, err) => {
                if let Some(handler) = self.range_router.handler_if_registered(&instance_id) {
                    self.task_observer
                        .on_fatal_error(&handler, &err, &mut self.range_router);
                }
            }
            Task::ChangeConfig(cfg) => {
                self.on_update_change_config(cfg);
            }
            Task::Sync(cb, mut cond) => {
                if cond(self) {
                    cb()
                } else {
                    let sched = self.scheduler.clone();
                    self.pool.spawn(root!(async move {
                        tokio::time::sleep(Duration::from_millis(500)).await;
                        sched.schedule(Task::Sync(cb, cond)).unwrap();
                    }));
                }
            }
            Task::MarkFailover(t) => self.failover_time = Some(t),
            Task::CleanupFlushSafePoint(task) => self
                .task_observer
                .on_cleanup_flush_safe_point(&task, &self.range_router),
            Task::RegionCheckpointsOp(s) => self.handle_region_checkpoints_op(s),
        }
    }

    fn min_ts_worker(&self) -> future![()] {
        let sched = self.scheduler.clone();
        let interval = self.task_observer.config.min_ts_interval.0;
        async move {
            loop {
                tokio::time::sleep(interval).await;
                try_send!(
                    sched,
                    Task::RegionCheckpointsOp(RegionCheckpointOperation::PrepareMinTsForResolve)
                );
            }
        }
    }

    pub fn handle_region_checkpoints_op(&mut self, op: RegionCheckpointOperation) {
        match op {
            RegionCheckpointOperation::Resolved {
                instance_id,
                resolved,
                start_time,
            } => {
                let Some(collector) = self.range_router.handler_if_registered(&instance_id) else {
                    return;
                };
                collector.send(Event::ResolvedTs(resolved));
                metrics::MIN_TS_RESOLVE_DURATION.observe(start_time.saturating_elapsed_secs());
            }
            RegionCheckpointOperation::Get(regions, reply) => {
                if let Some(collector) = &self.task_observer.collector {
                    collector.handle.send(Event::Get(regions, reply));
                } else {
                    let _guard = self.pool.enter();
                    reply(CheckpointManager::default().get(&regions));
                }
            }
            RegionCheckpointOperation::Subscribe(sink) => {
                if let Some(collector) = &self.task_observer.collector {
                    collector.handle.send(Event::Subscribe(sink));
                    return;
                }
                self.pool.spawn(async move {
                    let status = RpcStatus::with_message(
                        RpcStatusCode::UNAVAILABLE,
                        "no active log backup task".to_owned(),
                    );
                    if let Err(err) = sink.fail(status).await {
                        Error::from(err).report("rejecting subscription");
                    }
                });
            }
            RegionCheckpointOperation::PrepareMinTsForResolve => {
                if self.task_observer.subscriptions.observer.is_hibernating() {
                    metrics::MISC_EVENTS.skip_resolve_no_subscription.inc();
                    return;
                }
                let (min_ts, _) = match self.pool.block_on(self.prepare_min_ts()) {
                    Ok(v) => v,
                    Err(err) => {
                        err.report("failed to get TSO for min_ts resolution");
                        return;
                    }
                };
                let start_time = Instant::now();
                // We need to reschedule the `Resolve` task to queue, because the subscription
                // is asynchronous -- there may be transactions committed before
                // the min_ts we prepared but haven't been observed yet.
                try_send!(
                    self.scheduler,
                    Task::RegionCheckpointsOp(RegionCheckpointOperation::Resolve {
                        min_ts,
                        start_time
                    })
                );
            }
            RegionCheckpointOperation::Resolve { min_ts, start_time } => {
                let Some(collector) = &self.task_observer.collector else {
                    return;
                };
                let instance_id = collector.handle.instance_id();
                let sched = self.scheduler.clone();
                try_send!(
                    self.scheduler,
                    Task::ModifyObserve(ObserveOp::ResolveRegions {
                        callback: Box::new(move |resolved| {
                            let t =
                                Task::RegionCheckpointsOp(RegionCheckpointOperation::Resolved {
                                    instance_id,
                                    resolved,
                                    start_time,
                                });
                            try_send!(sched, t);
                        }),
                        min_ts
                    })
                );
            }
        }
    }

    pub fn do_backup(&mut self, events: Vec<CmdBatch>) {
        let Some(collector) = &self.task_observer.collector else {
            return;
        };
        let instance_id = collector.handle.instance_id();
        for batch in events {
            self.backup_batch(batch, &instance_id);
        }
    }
}

/// Create a standard tokio runtime
/// (which allows io and time reactor, involve thread memory accessor),
fn create_tokio_runtime(thread_count: usize, thread_name: &str) -> TokioResult<Runtime> {
    info!("create tokio runtime for backup stream"; "thread_name" => thread_name, "thread_count" => thread_count);

    tokio::runtime::Builder::new_multi_thread()
        .thread_name(thread_name)
        // Maybe make it more configurable?
        // currently, blocking threads would be used for tokio local I/O.
        // (`File` API in `tokio::io` would use this pool.)
        .max_blocking_threads(thread_count * 8)
        .worker_threads(thread_count)
        .with_sys_hooks()
        .enable_io()
        .enable_time()
        .build()
}

pub enum BackupStreamResolver<RT, EK> {
    // for raftstore-v1, we use LeadershipResolver to check leadership of a region.
    V1(LeadershipResolver),
    // for raftstore-v2, it has less regions. we use CDCHandler to check leadership of a region.
    V2(RT, PhantomData<EK>),
}

impl<RT, EK> BackupStreamResolver<RT, EK>
where
    RT: CdcHandle<EK> + 'static,
    EK: KvEngine,
{
    pub async fn resolve(
        &mut self,
        regions: Vec<u64>,
        min_ts: TimeStamp,
        timeout: Option<Duration>,
    ) -> Vec<u64> {
        match self {
            BackupStreamResolver::V1(x) => x.resolve(regions, min_ts, timeout).await,
            BackupStreamResolver::V2(x, _) => {
                let x = x.clone();
                resolve_by_raft(regions, min_ts, x).await
            }
        }
    }
}

pub enum RegionCheckpointOperation {
    Get(RegionSet, Box<dyn FnOnce(Vec<GetCheckpointResult>) + Send>),
    Subscribe(Subscription),
    PrepareMinTsForResolve,
    Resolve {
        min_ts: TimeStamp,
        start_time: Instant,
    },
    Resolved {
        instance_id: TaskInstanceId,
        resolved: ResolvedRegions,
        start_time: Instant,
    },
}

impl fmt::Debug for RegionCheckpointOperation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Get(g, _) => f.debug_tuple("Get").field(g).finish(),
            Self::Subscribe(_) => f.debug_tuple("Subscription").finish(),
            Self::Resolved { resolved, .. } => f
                .debug_tuple("Resolved")
                .field(&resolved.resolve_results())
                .finish(),
            Self::PrepareMinTsForResolve => f.debug_tuple("PrepareMinTsForResolve").finish(),
            Self::Resolve { min_ts, .. } => {
                f.debug_struct("Resolve").field("min_ts", min_ts).finish()
            }
        }
    }
}

pub enum Task {
    WatchTask(TaskOp),
    BatchEvent(Vec<CmdBatch>),
    ScanData(ScanData),
    ChangeConfig(BackupStreamConfig),
    /// Change the observe status of some region.
    ModifyObserve(ObserveOp),
    /// Forward the request to the selected collectors in apply order.
    ForceFlush(TaskSelector, Sender<FlushResult>),
    /// Pause only the instance that encountered the error, including on retry.
    FatalError(TaskInstanceId, Box<Error>),
    /// Run the callback when see this message.
    Sync(
        // Run the closure if ...
        Box<dyn FnOnce() + Send>,
        // This returns `true`.
        // The argument should be `self`, but there are too many generic argument for `self`...
        // So let the caller downcast this to the type they need manually...
        Box<dyn FnMut(&mut dyn Any) -> bool + Send>,
    ),
    /// Mark the store as a failover store.
    /// This would prevent store from updating its checkpoint ts for a while.
    /// Because we are not sure whether the regions in the store have new leader
    /// -- we keep a safe checkpoint so they can choose a safe `from_ts` for
    /// initial scanning.
    MarkFailover(Instant),
    /// Remove the flush safe point if the task is still absent in the endpoint
    /// actor.
    CleanupFlushSafePoint(String),
    /// The command for getting region checkpoints.
    RegionCheckpointsOp(RegionCheckpointOperation),
}

#[derive(Debug)]
pub enum TaskOp {
    AddTask(StreamTask),
    RemoveTask(String),
    PauseTask(String),
    ResumeTask(String),
}

/// The callback for resolving region.
pub(crate) type ResolveRegionsCallback = Box<dyn FnOnce(ResolvedRegions) + 'static + Send>;

pub enum ObserveOp {
    /// Raftstore and initial range discovery only report leadership.
    BecomeLeader {
        region: Region,
    },
    /// The starting point is ready for this observation.
    Start {
        region: Region,
        id: ObserveId,
        start_ts: TimeStamp,
    },
    Stop {
        region: Region,
    },
    /// Destroy the region subscription.
    /// Unlike `Stop`, this will assume the region would never go back.
    /// For now, the effect of "never go back" is that we won't try to hint
    /// other store the checkpoint ts of this region.
    Destroy {
        region: Region,
    },
    RefreshResolver {
        region: Region,
    },
    /// None means the Region is no longer a local leader in the task range.
    PrepareFailed {
        region: Region,
        id: ObserveId,
        err: Option<Box<Error>>,
    },
    ScanDone {
        region: Region,
        id: ObserveId,
        result: std::result::Result<(), Box<Error>>,
    },
    RetryObserve {
        region_id: u64,
        id: ObserveId,
    },
    ResolveRegions {
        callback: ResolveRegionsCallback,
        min_ts: TimeStamp,
    },
    LeadershipChecked {
        callback: ResolveRegionsCallback,
        min_ts: TimeStamp,
        regions: Vec<(u64, ObserveId)>,
    },
}

impl std::fmt::Debug for ObserveOp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::BecomeLeader { region } => f
                .debug_struct("BecomeLeader")
                .field("region", &utils::debug_region(region))
                .finish(),
            Self::Start {
                region,
                id,
                start_ts,
            } => f
                .debug_struct("Start")
                .field("id", id)
                .field("start_ts", start_ts)
                .field("region", &utils::debug_region(region))
                .finish(),
            Self::Stop { region } => f
                .debug_struct("Stop")
                .field("region", &utils::debug_region(region))
                .finish(),
            Self::Destroy { region } => f
                .debug_struct("Destroy")
                .field("region", &utils::debug_region(region))
                .finish(),
            Self::RefreshResolver { region } => f
                .debug_struct("RefreshResolver")
                .field("region", &utils::debug_region(region))
                .finish(),
            Self::PrepareFailed { region, id, err } => f
                .debug_struct("PrepareFailed")
                .field("region", &utils::debug_region(region))
                .field("id", id)
                .field("err", err)
                .finish(),
            Self::ScanDone { region, id, result } => f
                .debug_struct("ScanDone")
                .field("region", &utils::debug_region(region))
                .field("id", id)
                .field("err", &result.as_ref().err())
                .finish(),
            Self::RetryObserve { region_id, id } => f
                .debug_tuple("RetryObserve")
                .field(region_id)
                .field(id)
                .finish(),
            Self::LeadershipChecked {
                regions, min_ts, ..
            } => f
                .debug_struct("LeadershipChecked")
                .field("count", &regions.len())
                .field("min_ts", min_ts)
                .finish(),
            Self::ResolveRegions { min_ts, .. } => f
                .debug_struct("ResolveRegions")
                .field("min_ts", min_ts)
                .field("callback", &format_args!("fn {{ .. }}"))
                .finish(),
        }
    }
}

impl fmt::Debug for Task {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::WatchTask(arg0) => f.debug_tuple("WatchTask").field(arg0).finish(),
            Self::BatchEvent(arg0) => f
                .debug_tuple("BatchEvent")
                .field(&format!("[{} events...]", arg0.len()))
                .finish(),
            Self::ScanData(data) => f
                .debug_struct("ScanData")
                .field("region", &data.events.region_id)
                .field("id", &data.id)
                .field("len", &data.events.len())
                .finish(),
            Self::ChangeConfig(arg0) => f.debug_tuple("ChangeConfig").field(arg0).finish(),
            Self::ModifyObserve(op) => f.debug_tuple("ModifyObserve").field(op).finish(),
            Self::ForceFlush(sel, _) => f.debug_tuple("ForceFlush").field(sel).finish(),
            Self::FatalError(task, err) => {
                f.debug_tuple("FatalError").field(task).field(err).finish()
            }
            Self::Sync(..) => f.debug_tuple("Sync").finish(),
            Self::MarkFailover(t) => f
                .debug_tuple("MarkFailover")
                .field(&format_args!("{:?} ago", t.saturating_elapsed()))
                .finish(),
            Self::CleanupFlushSafePoint(task) => {
                f.debug_tuple("CleanupFlushSafePoint").field(task).finish()
            }
            Self::RegionCheckpointsOp(s) => f.debug_tuple("GetRegionCheckpoints").field(s).finish(),
        }
    }
}

impl fmt::Display for Task {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:?}", self)
    }
}

impl Task {
    fn label(&self) -> &'static str {
        match self {
            Task::WatchTask(w) => match w {
                TaskOp::AddTask(_) => "watch_task.add",
                TaskOp::RemoveTask(_) => "watch_task.remove",
                TaskOp::PauseTask(_) => "watch_task.pause",
                TaskOp::ResumeTask(_) => "watch_task.resume",
            },
            Task::BatchEvent(_) => "batch_event",
            Task::ScanData(_) => "scan_data",
            Task::ChangeConfig(_) => "change_config",
            Task::ModifyObserve(o) => match o {
                ObserveOp::BecomeLeader { .. } => "modify_observe.become_leader",
                ObserveOp::Start { .. } => "modify_observe.start",
                ObserveOp::Stop { .. } => "modify_observe.stop",
                ObserveOp::Destroy { .. } => "modify_observe.destroy",
                ObserveOp::RefreshResolver { .. } => "modify_observe.refresh_resolver",
                ObserveOp::ScanDone { .. } => "modify_observe.scan_result",
                ObserveOp::ResolveRegions { .. } => "modify_observe.resolve",
                ObserveOp::PrepareFailed { .. } => "modify_observe.prepare_failed",
                ObserveOp::RetryObserve { .. } => "modify_observe.retry",
                ObserveOp::LeadershipChecked { .. } => "modify_observe.leadership_checked",
            },
            Task::ForceFlush(..) => "force_flush",
            Task::FatalError(..) => "fatal_error",
            Task::Sync(..) => "sync",
            Task::MarkFailover(_) => "mark_failover",
            Task::CleanupFlushSafePoint(_) => "cleanup_flush_safe_point",
            Task::RegionCheckpointsOp(..) => "get_checkpoints",
        }
    }
}

impl<S, R, E, PDC> Runnable for Endpoint<S, R, E, PDC>
where
    S: MetaStore + 'static,
    R: RegionInfoProvider + Clone + 'static,
    E: KvEngine,
    PDC: PdClient + 'static,
{
    type Task = Task;

    fn run(&mut self, task: Task) {
        self.run_task(task)
    }
}
