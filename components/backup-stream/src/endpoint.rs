// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    any::Any,
    collections::{HashMap, HashSet},
    fmt,
    marker::PhantomData,
    mem::ManuallyDrop,
    sync::{Arc, Mutex},
    time::Duration,
};

use concurrency_manager::ConcurrencyManager;
use dashmap::DashMap;
use encryption::BackupEncryptionManager;
use engine_traits::KvEngine;
use error_code::ErrorCodeExt;
use futures::{FutureExt, TryFutureExt, stream::AbortHandle};
use kvproto::{
    brpb::{StreamBackupError, StreamBackupTaskInfo},
    metapb::{Region, RegionEpoch},
};
use pd_client::PdClient;
use raft::StateRole;
use raftstore::{
    coprocessor::{CmdBatch, ObserveHandle, RegionInfoProvider},
    router::CdcHandle,
};
use resolved_ts::{LeadershipResolver, resolve_by_raft};
use tikv::{
    config::{BackupStreamConfig, ResolvedTsConfig},
    storage::txn::txn_status_cache::TxnStatusCache,
};
use tikv_util::{
    HandyRwLock, box_err,
    config::ReadableDuration,
    debug, defer, error, info,
    memory::MemoryQuota,
    sys::thread::ThreadBuildWrapper,
    thread_name_prefix::BACKUP_STREAM_THREAD,
    time::{Instant, Limiter},
    warn,
    worker::{Runnable, Scheduler},
};
use tokio::{
    io::Result as TokioResult,
    runtime::Runtime,
    sync::{Semaphore, mpsc::Sender},
};
use tokio_stream::StreamExt;
use tracing::instrument;
use tracing_active_tree::root;
use txn_types::TimeStamp;

use super::metrics::HANDLE_EVENT_DURATION_HISTOGRAM;
use crate::{
    annotate,
    checkpoint_manager::{
        CheckpointManager, GetCheckpointResult, RegionCheckpoints, RegionIdWithVersion,
        Subscription, remove_flush_safe_point, update_flush_safe_point,
    },
    errors::{Error, ReportableResult, Result},
    event_loader::InitialDataLoader,
    future,
    metadata::{
        CheckpointProvider, MetadataClient, MetadataEvent, StreamTask,
        store::{BoxFuture, MetaStore},
    },
    metrics::{self, TaskStatus},
    observer::BackupStreamObserver,
    router::{
        self, ApplyEvents, FlushContext, FlushRequest, FlushState, Router, StreamTaskHandler,
        TaskInstanceId, TaskSelector, TaskSelectorRef,
    },
    subscription_manager::{RegionSubscriptionManager, ResolvedRegions},
    subscription_track::{Ref, RefMut, ResolveResult, SubscriptionTracer},
    try_send,
    utils::{self, FutureWaitGroup, StopWatch, Work},
};

const SLOW_EVENT_THRESHOLD: f64 = 120.0;
/// CHECKPOINT_SAFEPOINT_TTL_IF_ERROR specifies the safe point TTL(24 hour) if
/// task has fatal error.
const CHECKPOINT_SAFEPOINT_TTL_IF_ERROR: u64 = 24;

#[allow(dead_code)]
#[derive(Debug)]
enum SampleCheckpoint {
    NotFound {
        region_id: u64,
        region_epoch_version: u64,
    },
    EpochNotMatch {
        region_id: u64,
        region_epoch_version: u64,
    },
}

impl SampleCheckpoint {
    fn from_checkpoint_result(checkpoint: &GetCheckpointResult) -> Option<Self> {
        match checkpoint {
            GetCheckpointResult::EpochNotMatch { region, .. } => Some(Self::EpochNotMatch {
                region_id: region.id,
                region_epoch_version: region.get_region_epoch().get_version(),
            }),
            GetCheckpointResult::NotFound { id, .. } => Some(Self::NotFound {
                region_id: id.region_id,
                region_epoch_version: id.region_epoch_version,
            }),
            _ => None,
        }
    }
}
pub struct Endpoint<S, R, E: KvEngine, PDC> {
    // Note: those fields are more like a shared context between components.
    // For now, we copied them everywhere, maybe we'd better extract them into a
    // context type.
    pub(crate) meta_client: MetadataClient<S>,
    pub(crate) scheduler: Scheduler<Task>,
    pub(crate) store_id: u64,
    pub(crate) regions: R,
    pub(crate) engine: PhantomData<E>,
    pub(crate) pd_client: Arc<PDC>,
    pub(crate) subs: SubscriptionTracer,
    pub(crate) concurrency_manager: ConcurrencyManager,

    // Note: some of the fields are public so test cases are able to access them.
    pub range_router: Router,
    observer: BackupStreamObserver,
    pool: ManuallyDrop<Runtime>,
    region_operator: Sender<ObserveOp>,
    failover_time: Option<Instant>,
    config: BackupStreamConfig,
    pub checkpoint_mgr: CheckpointManager,

    // Runtime status:
    /// The handle to abort last save storage safe point.
    /// This is used for simulating an asynchronous background worker.
    /// Each time we spawn a task, once time goes by, we abort that task.
    pub abort_last_storage_save: Option<AbortHandle>,
    pub initial_scan_semaphore: Arc<Semaphore>,
    flush_done_subscribers: HashMap<String, (TaskInstanceId, Sender<FlushResult>)>,
    /// Tracks the last issued `flush_ts` to guarantee monotonicity across
    last_flush_ts: u64,
}

impl<S, R, E: KvEngine, PDC> Drop for Endpoint<S, R, E, PDC> {
    fn drop(&mut self) {
        // SAFETY: won't access thread pool after dropping.
        unsafe { ManuallyDrop::take(&mut self.pool).shutdown_background() }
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
        let conf = router::Config::from_backup_stream_config(config.clone());
        let range_router = Router::new(scheduler.clone(), conf, backup_encryption_manager.clone());

        // spawn a worker to watch task changes from etcd periodically.
        let meta_client_clone = meta_client.clone();
        let scheduler_clone = scheduler.clone();
        // TODO build a error handle mechanism #error 2
        pool.spawn(root!("flush_ticker"; Self::starts_flush_ticks(range_router.clone())));
        pool.spawn(root!("start_watch_tasks"; async {
            if let Err(err) = Self::start_and_watch_tasks(meta_client_clone, scheduler_clone).await
            {
                err.report("failed to start watch tasks");
            }
        }));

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
        let subs = SubscriptionTracer(Arc::new(DashMap::new()), txn_status_cache.clone());

        let initial_scan_semaphore = Arc::new(Semaphore::new(config.initial_scan_concurrency));
        let (region_operator, op_loop) = RegionSubscriptionManager::start(
            InitialDataLoader::new(
                range_router.clone(),
                subs.clone(),
                scheduler.clone(),
                initial_scan_memory_quota,
                initial_scan_throughput_quota,
                // NOTE: in fact we can get rid of the `Arc`. Just need to warp the router when the
                // scanner pool is created. But at that time the handle has been sealed in the
                // `InitialScan` trait -- we cannot do that.
                Arc::new(Mutex::new(router)),
                Arc::clone(&initial_scan_semaphore),
            ),
            accessor.clone(),
            meta_client.clone(),
            (config.num_threads.div_ceil(2)).max(1),
            resolver,
            resolved_ts_config.advance_ts_interval.0,
        );
        pool.spawn(root!(op_loop));
        let mut checkpoint_mgr = CheckpointManager::default();
        pool.spawn(root!(checkpoint_mgr.spawn_subscription_mgr()));
        let ep = Endpoint {
            initial_scan_semaphore,
            meta_client,
            range_router,
            scheduler,
            observer,
            pool: ManuallyDrop::new(pool),
            store_id,
            regions: accessor,
            engine: PhantomData,
            pd_client,
            subs,
            concurrency_manager,
            region_operator,
            failover_time: None,
            config,
            checkpoint_mgr,
            abort_last_storage_save: None,
            flush_done_subscribers: Default::default(),
            last_flush_ts: 0,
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
    fn get_meta_client(&self) -> MetadataClient<S> {
        self.meta_client.clone()
    }

    fn on_fatal_error_of_task(
        &self,
        task: &str,
        instance_id: Option<TaskInstanceId>,
        err: &Error,
    ) -> future![bool] {
        metrics::update_task_status(TaskStatus::Error, task);
        error!(?err; "Task encounters fatal error, will pause this task."; "task" => %task,);

        let meta_cli = self.get_meta_client();
        let pdc = self.pd_client.clone();
        let store_id = self.store_id;
        let sched = self.scheduler.clone();
        let safepoint_name = self.pause_guard_id_for_task(task);
        let safepoint_ttl = self.pause_guard_duration();
        let code = err.error_code().code.to_owned();
        let msg = format!("[store = {}] {}", store_id, err);
        let t = task.to_owned();
        let f = async move {
            let err_fut = async {
                #[cfg(feature = "failpoints")]
                fail::fail_point!("log-backup-upload-error", |v| {
                    info!("injected error."; "value" => ?v);
                    Result::Err(Error::Other(box_err!("injected error: {:?}", v)))
                });

                let safepoint = meta_cli.global_progress_of_task(&t).await?;
                pdc.update_service_safe_point(
                    safepoint_name,
                    TimeStamp::new(safepoint.saturating_sub(1)),
                    safepoint_ttl,
                )
                .await
                .or_else(|err| match err {
                    pd_client::Error::UnsafeServiceGcSafePoint { .. } => {
                        warn!("gc safe point exceeds the task checkpoint. skipping uploading"; "err" => %err);
                        Ok(())
                    }
                    _ => Err(err),
                })?;
                let mut last_error = StreamBackupError::new();
                last_error.set_error_code(code);
                last_error.set_error_message(msg.clone());
                last_error.set_store_id(store_id);
                last_error.set_happen_at(TimeStamp::physical_now());
                meta_cli.pause_with_err(&t, last_error.clone()).await?;
                meta_cli.report_last_error(&t, last_error).await?;

                Result::Ok(())
            };
            let res = err_fut.await;
            let paused = res.is_ok();

            if let Err(err_report) = res {
                err_report.report(format_args!("failed to upload error {}", err_report));
                // Registration can fail before a handler exists. A future
                // registration under the same name must not inherit this error.
                let Some(instance_id) = instance_id else {
                    return false;
                };
                // Let's retry reporting after 5s.
                tokio::task::spawn(async move {
                    tokio::time::sleep(Duration::from_secs(5)).await;
                    try_send!(
                        sched,
                        Task::FatalError(
                            instance_id,
                            Box::new(annotate!(err_report, "origin error: {}", msg))
                        )
                    );
                });
            }
            paused
        };
        tracing_active_tree::frame!("on_fatal_error_of_task"; f; %err, %task)
    }

    fn on_fatal_error(&mut self, handler: &Arc<StreamTaskHandler>, err: &Error) {
        err.report_fatal();
        let task = &handler.task.info.name;
        // Keep the instance registered until the pause is visible to other stores.
        if self
            .pool
            .block_on(self.on_fatal_error_of_task(task, Some(handler.instance_id()), err))
        {
            self.unload_task(task);
        }
    }

    async fn starts_flush_ticks(router: Router) {
        loop {
            // check every 5s.
            // TODO: maybe use global timer handle in the `tikv_utils::timer` (instead of
            // enabling timing in the current runtime)?
            tokio::time::sleep(Duration::from_secs(5)).await;
            debug!("backup stream trigger flush tick");
            router.tick().await;
        }
    }

    /// Load the tasks, then keep following their changes.
    ///
    /// Every round reads the whole task list and watches tasks and pauses from
    /// its revision. A broken watch may have lost events, so the next round
    /// reads the list again instead of skipping to a newer revision.
    // TODO find a proper way to exit watch tasks
    #[instrument(skip_all)]
    async fn start_and_watch_tasks(
        meta_client: MetadataClient<S>,
        scheduler: Scheduler<Task>,
    ) -> Result<()> {
        let mut is_startup = true;
        loop {
            let tasks = match meta_client.get_tasks().await {
                Ok(t) => t,
                Err(e) => {
                    e.report("failed to get backup stream task");
                    tokio::time::sleep(Duration::from_secs(5)).await;
                    continue;
                }
            };
            let revision = tasks.revision;

            if is_startup {
                for task in tasks.inner {
                    info!("backup stream watch task"; "task" => ?task);
                    if task.is_paused {
                        continue;
                    }
                    // move task to schedule
                    scheduler.schedule(Task::WatchTask(TaskOp::AddTask(task)))?;
                }
                info!("started task watcher!");
                is_startup = false;
            } else {
                scheduler.schedule(Task::WatchTask(TaskOp::SyncTasks(tasks.inner)))?;
            }

            Self::watch_tasks(&meta_client, &scheduler, revision).await?;
        }
    }

    /// Forward the task and pause changes after `revision` to the endpoint,
    /// until either watch breaks.
    async fn watch_tasks(
        meta_client: &MetadataClient<S>,
        scheduler: &Scheduler<Task>,
        revision: i64,
    ) -> Result<()> {
        let mut task_watcher = match meta_client.events_from(revision).await {
            Ok(w) => w,
            Err(e) => {
                e.report("failed to start watch task");
                tokio::time::sleep(Duration::from_secs(5)).await;
                return Ok(());
            }
        };
        info!("start watching the task changes."; "from_rev" => %revision);
        let mut pause_watcher = match meta_client.events_from_pause(revision).await {
            Ok(w) => w,
            Err(e) => {
                e.report("failed to start watch pause");
                Self::cancel_watch(task_watcher.cancel).await;
                tokio::time::sleep(Duration::from_secs(2)).await;
                return Ok(());
            }
        };
        info!("start watching the pausing events."; "from_rev" => %revision);

        let backoff = loop {
            let event = tokio::select! {
                event = task_watcher.stream.next() => {
                    info!("backup stream watch task from etcd"; "event" => ?event);
                    event
                }
                event = pause_watcher.stream.next() => {
                    info!("backup stream watch pause from etcd"; "event" => ?event);
                    event
                }
            };
            let op = match event {
                Some(MetadataEvent::AddTask { task }) => TaskOp::AddTask(task),
                Some(MetadataEvent::RemoveTask { task }) => TaskOp::RemoveTask(task),
                Some(MetadataEvent::PauseTask { task }) => TaskOp::PauseTask(task),
                Some(MetadataEvent::ResumeTask { task }) => TaskOp::ResumeTask(task),
                Some(MetadataEvent::Error { err }) => {
                    err.report("metadata client watch meet error");
                    break Duration::from_secs(2);
                }
                None => break Duration::from_secs(1),
            };
            scheduler.schedule(Task::WatchTask(op))?;
        };

        tokio::join!(
            Self::cancel_watch(task_watcher.cancel),
            Self::cancel_watch(pause_watcher.cancel)
        );
        tokio::time::sleep(backoff).await;
        Ok(())
    }

    /// Cancel a watch, giving up after a while. `MetaStore` doesn't promise
    /// that the future completes, and waiting on it forever would leave nothing
    /// watching.
    async fn cancel_watch(cancel: BoxFuture<()>) {
        if tokio::time::timeout(Duration::from_secs(5), cancel)
            .await
            .is_err()
        {
            warn!("timed out cancelling a metadata watch");
        }
    }

    /// Convert a batch of events to the cmd batch, and update the resolver
    /// status.
    fn record_batch(subs: SubscriptionTracer, batch: CmdBatch) -> Result<ApplyEvents> {
        let region_id = batch.region_id;
        let mut resolver = match subs.get_subscription_of(region_id) {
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
        if batch.pitr_id != resolver.value().handle.id {
            debug!("stale command"; "region_id" => %region_id, "now" => ?resolver.value().handle.id, "remote" => ?batch.pitr_id);
            return Err(Error::ObserveCanceled(region_id, RegionEpoch::new()));
        }

        let kvs = ApplyEvents::from_cmd_batch(batch, resolver.value_mut().resolver())?;
        Ok(kvs)
    }

    fn backup_batch(&self, batch: CmdBatch, work: Work) {
        let mut sw = StopWatch::by_now();

        let router = self.range_router.clone();
        let subs = self.subs.clone();
        let region_op = self.region_operator.clone();
        let region = batch.region_id;
        let from_idx = batch.cmds.first().map(|c| c.index).unwrap_or(0);
        let (to_idx, term) = batch
            .cmds
            .last()
            .map(|c| (c.index, c.term))
            .unwrap_or((0, 0));
        self.pool.spawn(root!("backup_batch"; async move {
            let region_id = batch.region_id;
            let kvs = Self::record_batch(subs, batch);
            let kvs = match kvs {
                Err(Error::OutOfQuota { region_id }) => {
                    region_op.send(ObserveOp::HighMemUsageWarning { region_id }).await
                        .map_err(|err| Error::Other(box_err!("failed to send, are we shutting down? {}", err)))
                        .report_if_err("");
                    return
                }
                Err(Error::ObserveCanceled(..)) => {
                    return;
                }
                Err(err) => {
                    err.report(format_args!("unexpected error during handing region event for {}.", region_id));
                    return;
                }
                Ok(batch) => {
                    if batch.is_empty() {
                        return
                    }
                    batch
                }
            };

            HANDLE_EVENT_DURATION_HISTOGRAM
                .with_label_values(&["to_stream_event"])
                .observe(sw.lap().as_secs_f64());
            let kv_count = kvs.len();
            let total_size = kvs.size();
            metrics::HEAP_MEMORY
                .add(total_size as _);
            #[cfg(feature = "failpoints")]
            tokio::time::sleep(Duration::from_millis((|| {
                fail::fail_point!("log_backup_batch_delay", |val| val.and_then( |x| x.parse::<u64>().ok()).unwrap_or(0));
                0
            })())).await;
            router.on_events(kvs).await;
            metrics::HEAP_MEMORY
                .sub(total_size as _);
            let time_cost = sw.lap().as_secs_f64();
            if time_cost > SLOW_EVENT_THRESHOLD {
                warn!("write to temp file too slow."; "time_cost" => ?time_cost, "region_id" => %region_id, "len" => %kv_count);
            }
            HANDLE_EVENT_DURATION_HISTOGRAM
                .with_label_values(&["save_to_temp_file"])
                .observe(time_cost);
            drop(work)
        }; from_idx, to_idx, region, current_term = term));
    }

    pub fn handle_watch_task(&mut self, op: TaskOp) {
        match op {
            TaskOp::AddTask(task) => {
                self.on_register(task);
            }
            TaskOp::RemoveTask(task_name) => {
                self.on_unregister(&task_name);
            }
            TaskOp::PauseTask(task_name) => {
                self.on_pause(&task_name);
            }
            TaskOp::ResumeTask(task) => {
                self.on_resume(task);
            }
            TaskOp::SyncTasks(tasks) => {
                self.on_sync_tasks(tasks);
            }
        }
    }

    /// Bring the loaded tasks in line with a full listing from the metadata
    /// store, to make up for changes the watchers may have missed.
    fn on_sync_tasks(&mut self, tasks: Vec<StreamTask>) {
        // Unload first: only one task can be active at a time.
        for name in self.range_router.select_task(TaskSelector::All.reference()) {
            match tasks.iter().find(|t| t.info.name == name) {
                None => {
                    self.on_unregister(&name);
                }
                Some(t) if t.is_paused => self.on_pause(&name),
                Some(_) => {}
            }
        }

        for task in tasks.into_iter().filter(|t| !t.is_paused) {
            if self.range_router.has_task(&task.info.name) {
                // Replaces the handler only if the definition changed.
                self.on_register(task);
            } else {
                // The listing can be older than a pause made by a fatal error
                // here, so let `on_resume` read the current state.
                self.on_resume(task.info.name);
            }
        }
    }

    async fn observe_regions_in_range(
        &self,
        task: &StreamTask,
        start_key: Vec<u8>,
        end_key: Vec<u8>,
    ) {
        let start = Instant::now_coarse();
        let success = self
            .observer
            .ranges
            .wl()
            .add((start_key.clone(), end_key.clone()));
        if !success {
            warn!("backup stream task ranges overlapped, which hasn't been supported for now";
                "task" => ?task,
                "start_key" => utils::redact(&start_key),
                "end_key" => utils::redact(&end_key),
            );
        }
        // Assuming the `region info provider` would read region info form `StoreMeta`
        // directly and this would be fast. If this gets slow, maybe make it async
        // again. (Will that bring race conditions? say `Start` handled after
        // `ResfreshResolver` of some region.)
        let range_init_result = self
            .initialize_range(start_key.clone(), end_key.clone())
            .await;
        match range_init_result {
            Ok(()) => {
                info!("backup stream success to initialize";
                        "start_key" => utils::redact(&start_key),
                        "end_key" => utils::redact(&end_key),
                        "take" => ?start.saturating_elapsed(),)
            }
            Err(e) => {
                e.report("backup stream initialize failed");
            }
        }
    }

    /// initialize a range: it simply scan the regions with leader role and send
    /// them to [`initialize_region`].
    pub async fn initialize_range(&self, start_key: Vec<u8>, end_key: Vec<u8>) -> Result<()> {
        // Generally we will be very very fast to consume. However `region-collector`
        // might be blocked then deadlocking happens, see #19615. Making it unbounded to
        // avoid that.
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        self.regions
            .seek_region(
                &start_key,
                Box::new(move |i| {
                    // Ignore the error, this can only happen while the server is shutting down, the
                    // future has been canceled.
                    let _ = i
                        .filter(|r| r.role == StateRole::Leader)
                        .take_while(|r| r.region.start_key < end_key)
                        .try_for_each(|r| {
                            tx.send(ObserveOp::Start {
                                region: r.region.clone(),
                            })
                        });
                }),
            )
            .map_err(|err| {
                Error::Other(box_err!(
                    "failed to seek region for start key {}: {}",
                    utils::redact(&start_key),
                    err
                ))
            })?;
        // Don't reschedule this command: or once the endpoint's mailbox gets
        // full, the system might deadlock.
        while let Some(cmd) = rx.recv().await {
            self.region_op(cmd).await;
        }
        Ok(())
    }

    /// send an operation request to the manager.
    /// the returned future would be resolved after send is success.
    /// the operation would be executed asynchronously.
    async fn region_op(&self, cmd: ObserveOp) {
        self.region_operator
            .send(cmd)
            .await
            .map_err(|err| {
                Error::Other(
                    format!("cannot send to region operator, are we shutting down? ({err})").into(),
                )
            })
            .report_if_err("send region cmd")
    }

    // register task ranges
    pub fn on_register(&mut self, task: StreamTask) {
        let name = task.info.name.clone();
        if self.range_router.has_task(&name) {
            // A metadata put can replay an AddTask or replace its definition.
            // A replacement must discard the old subscriptions and progress.
            if self
                .range_router
                .get_task_handler(&name)
                .is_ok_and(|h| h.task.info == task.info)
            {
                return;
            }
            self.unload_task(&name);
        }
        let start_ts = task.info.start_ts;
        self.register_stream_task(task);

        metrics::STORE_CHECKPOINT_TS
            .with_label_values(&[name.as_str()])
            .set(start_ts as _);
    }

    /// Load the task into memory: this would make the endpoint start to
    /// observe.
    fn register_stream_task(&self, task: StreamTask) {
        let cli = self.meta_client.clone();
        let range_router = self.range_router.clone();

        info!(
            "register backup stream task";
            "task" => ?task,
        );

        let task_name = task.info.get_name().to_owned();
        self.clean_pause_guard_id_for_task(&task_name);
        self.pool.block_on(async move {
            let task_name_clone = task.info.get_name().to_owned();
            let run = async move {
                let ranges = cli.ranges_of_task(task.info.get_name()).await?;
                fail::fail_point!("load_task::error_when_fetching_ranges", |_| {
                    Err(Error::Other("what range? no such thing, go away.".into()))
                });
                info!(
                    "register backup stream ranges";
                    "task" => ?task,
                    "ranges_count" => ranges.inner.len(),
                );
                let ranges = ranges
                    .inner
                    .into_iter()
                    .map(|(start_key, end_key)| {
                        (utils::wrap_key(start_key), utils::wrap_key(end_key))
                    })
                    .collect::<Vec<_>>();
                range_router
                    .register_task(task.clone(), ranges.clone(), self.config.file_size_limit.0)
                    .await?;

                for (start_key, end_key) in ranges {
                    self.observe_regions_in_range(&task, start_key, end_key)
                        .await
                }
                info!(
                    "finish register backup stream ranges";
                    "task" => ?task,
                );
                Ok(())
            };
            if let Err(e) = run.await {
                self.on_fatal_error_of_task(&task_name_clone, None, &e)
                    .await;
            }
        });
        metrics::update_task_status(TaskStatus::Running, &task_name);
    }

    // clean the safepoint created at pause(if there is)
    fn clean_pause_guard_id_for_task(&self, task_name: &str) {
        self.pool.spawn(root!("unregister_task";
        self.pd_client
            .update_service_safe_point(
                self.pause_guard_id_for_task(task_name),
                TimeStamp::zero(),
                Duration::new(0, 0),
            )
            .map(|r| {
                r.map_err(|err| Error::from(err).report("removing safe point for pausing"))
            })
        ));
    }

    fn pause_guard_id_for_task(&self, task: &str) -> String {
        format!("{}-{}-pause-guard", task, self.store_id)
    }

    fn pause_guard_duration(&self) -> Duration {
        ReadableDuration::hours(CHECKPOINT_SAFEPOINT_TTL_IF_ERROR).0
    }

    pub fn on_pause(&mut self, task: &str) {
        self.unload_task(task);

        metrics::update_task_status(TaskStatus::Paused, task);
    }

    pub fn on_resume(&self, task_name: String) {
        // A delayed retry can arrive after another resume has already loaded
        // the task. Replacing that handler would discard its unflushed files.
        if self.range_router.has_task(&task_name) {
            return;
        }
        let task = self.pool.block_on(self.meta_client.get_task(&task_name));
        match task {
            // A newer pause can also precede the retry.
            Ok(Some(task)) if task.is_paused => (),
            Ok(Some(stream_task)) => self.register_stream_task(stream_task),
            Ok(None) => {
                info!("backup stream task not existed"; "task" => %task_name);
            }
            Err(err) => {
                err.report(format!("failed to resume backup stream task {}", task_name));
                let sched = self.scheduler.clone();
                self.pool.spawn(root!("retry_resume"; async move {
                    tokio::time::sleep(Duration::from_secs(5)).await;
                    sched
                        .schedule(Task::WatchTask(TaskOp::ResumeTask(task_name)))
                        .unwrap();
                }));
            }
        }
    }

    pub fn on_unregister(&mut self, task_name: &str) -> Option<StreamBackupTaskInfo> {
        let info = self.unload_task(task_name);
        self.clean_pause_guard_id_for_task(task_name);
        self.pool.block_on(remove_flush_safe_point(
            self.pd_client.as_ref(),
            self.store_id,
            task_name,
        ));
        self.remove_metrics_after_unregister(task_name);
        info
    }

    fn remove_metrics_after_unregister(&self, task: &str) {
        // remove metrics of the task so it won't mislead the metrics.
        let _ = metrics::STORE_CHECKPOINT_TS
            .remove_label_values(&[task])
            .map_err(
                |err| info!("failed to remove checkpoint ts metric"; "task" => task, "err" => %err),
            );
        let _ = metrics::remove_task_status_metric(task).map_err(
            |err| info!("failed to remove checkpoint ts metric"; "task" => task, "err" => %err),
        );
    }

    /// unload a task from memory: this would stop observe the changes required
    /// by the task temporarily.
    fn unload_task(&mut self, task: &str) -> Option<StreamBackupTaskInfo> {
        // A delayed pause or removal for another task must not clear the
        // current task's subscriptions or pending progress.
        if !self.range_router.has_task(task) {
            return None;
        }
        self.observer.ranges.wl().clear();
        // Remove the ranges first so begin_observe cannot add a pending
        // subscription for this task after clear has passed its region.
        let info = self.range_router.unregister_task(task);
        // Only one task can be active at a time.
        self.subs.clear();
        // Periodic resolves may cover files discarded with this task. Keep
        // only the checkpoints already published by a completed flush.
        drop(self.checkpoint_mgr.freeze());
        self.flush_done_subscribers.remove(task);
        info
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

    /// Advance `last_flush_ts` and return a strictly increasing `flush_ts`.
    ///
    /// When `pd_tso` is zero, this generates a local synthetic `flush_ts`.
    fn next_flush_ts(&mut self, pd_tso: TimeStamp) -> TimeStamp {
        let next = std::cmp::max(
            pd_tso.into_inner(),
            self.last_flush_ts.checked_add(1).expect("tso overflow"),
        );
        self.last_flush_ts = next;
        TimeStamp::new(next)
    }

    fn prepare_min_ts_and_flush_ts(&mut self) -> Result<(TimeStamp, TimeStamp)> {
        let hnd = self.pool.handle().clone();
        match hnd.block_on(self.prepare_min_ts()) {
            Ok((min_ts, pd_tso)) => Ok((min_ts, self.next_flush_ts(pd_tso))),
            Err(err) => {
                if self.last_flush_ts == 0 {
                    return Err(err);
                }
                err.report("failed to get TSO for flushing, fallback to local monotonic ts");
                let flush_ts = self.next_flush_ts(TimeStamp::zero());
                // Don't use synthetical tso to advance resolved_ts.
                Ok((TimeStamp::zero(), flush_ts))
            }
        }
    }

    /// A retry already has the metadata timestamp frozen with its files.
    async fn prepare_flush_checkpoint(
        meta_client: &MetadataClient<S>,
        task: &str,
        request: &mut FlushRequest,
    ) -> Option<u64> {
        let FlushRequest::New(cx) = request else {
            return None;
        };
        let cp = meta_client
            .global_checkpoint_of_task(task)
            .await
            .inspect_err(|err| err.report("failed to get resolved ts for rewriting"))
            .ok()?;
        if cp.provider == CheckpointProvider::Global {
            cx.resolved_ts = cx.resolved_ts.min(cp.ts);
        }
        Some(cp.ts.into_inner())
    }

    fn spawn_flush(&self, handler: Arc<StreamTaskHandler>, mut request: FlushRequest) {
        let router = self.range_router.clone();
        let sched = self.scheduler.clone();
        let meta_client = self.meta_client.clone();
        let pd_client = self.pd_client.clone();
        let store_id = self.store_id;
        self.pool.spawn(root!("flush"; async move {
            let task = handler.task.info.name.clone();
            let instance_id = handler.instance_id();
            fail::fail_point!("delay_on_flush");
            let global_checkpoint = Self::prepare_flush_checkpoint(&meta_client, &task, &mut request).await;
            // The endpoint checked registration before spawning this flush.
            // Recheck after the lookup because a task with the same name can
            // replace this handler while we await the global checkpoint.
            if router.handler_if_registered(&instance_id).is_none() {
                return;
            }
            let (checkpoints, error) = match handler.do_flush(request).await {
                Err(err) => (None, Some(Box::new(err))),
                Ok((0, _)) => (None, None),
                Ok((_, checkpoints)) => {
                    fail::fail_point!("before_update_flush_safe_point");
                    // A retry or a failed pre-upload lookup needs a fresh read.
                    // Report lookup failures here because on_flushed still publishes
                    // the durable batch and an automatic retry may have no waiter.
                    let checkpoint = match global_checkpoint {
                        Some(ts) => Ok(ts),
                        None => meta_client
                            .global_progress_of_task(&task)
                            .await
                            .inspect_err(|err| {
                                err.report("failed to get global checkpoint for flush safe point")
                            }),
                    };
                    if let Ok(ts) = checkpoint {
                        update_flush_safe_point(pd_client.as_ref(), store_id, &task, ts).await;
                    }
                    if !router.has_task(&task) {
                        // Unregister can race with the safe point update. Recheck on
                        // the endpoint to order cleanup with same-name registration.
                        fail::fail_point!("before_schedule_cleanup_flush_safe_point");
                        try_send!(sched, Task::CleanupFlushSafePoint(task.clone()));
                    }
                    (Some(checkpoints), checkpoint.err().map(Box::new))
                }
            };
            let result = FlushResult { task, error };
            try_send!(sched, Task::Flushed(instance_id, result, checkpoints));
        }));
    }

    fn subscribe_flush_done(
        &mut self,
        handler: &Arc<StreamTaskHandler>,
        mailbox: Sender<FlushResult>,
    ) {
        let task = &handler.task.info.name;
        if let Some((_, old_one)) = self
            .flush_done_subscribers
            .insert(task.clone(), (handler.instance_id(), mailbox))
        {
            let res = FlushResult {
                task: task.to_owned(),
                error: Some(Box::new(Error::Other(box_err!(
                    "another waiter enters and this one was aborted: try again later"
                )))),
            };
            let _ = old_one.try_send(res);
        }
    }

    pub fn on_force_flush(&mut self, task: TaskSelectorRef<'_>, sender: Sender<FlushResult>) {
        let handlers: Vec<_> = self.range_router.select_task_handler(task).collect();
        for handler in handlers {
            let admission = handler.try_start_flush();
            if admission == Err(FlushState::PendingPause) {
                // A fatal flush has already completed, so no waiter can be notified.
                let _ = sender.try_send(FlushResult {
                    task: handler.task.info.name.clone(),
                    error: Some(Box::new(Error::Other(box_err!(
                        "flush failed and the task is waiting to be paused"
                    )))),
                });
                continue;
            }
            self.subscribe_flush_done(&handler, sender.clone());
            if admission.is_ok() {
                self.start_flush(handler);
            }
        }
    }

    fn start_flush(&mut self, handler: Arc<StreamTaskHandler>) {
        // Retry before requesting a TSO or resolving again. Periodic resolves
        // and new files continue accumulating for the next batch.
        if let Some(batch) = handler.take_retry() {
            self.spawn_flush(handler, FlushRequest::Retry(batch));
            return;
        }
        let (min_ts, flush_ts) = match self.prepare_min_ts_and_flush_ts() {
            Ok(v) => v,
            Err(err) => {
                err.report("failed to get TSO for flushing, skipping this flush");
                let result = FlushResult {
                    task: handler.task.info.name.clone(),
                    error: Some(Box::new(err.context(format_args!(
                        "failed to get TSO for flushing task {}",
                        handler.task.info.name
                    )))),
                };
                handler.finish_flush();
                let waiter = self.take_flush_waiter(&handler.instance_id(), &result.task);
                self.notify_flush_done(waiter, result);
                return;
            }
        };
        let instance_id = handler.instance_id();
        let sched = self.scheduler.clone();
        self.pool
            .block_on(self.region_op(ObserveOp::ResolveRegions {
                callback: Box::new(move |res| {
                    try_send!(sched, Task::ExecFlush(instance_id, res, flush_ts));
                }),
                min_ts,
            }))
    }

    fn on_exec_flush(
        &mut self,
        instance_id: TaskInstanceId,
        resolved: ResolvedRegions,
        flush_ts: TimeStamp,
    ) {
        let Some(handler) = self.range_router.handler_if_registered(&instance_id) else {
            // Registration can replace a handler without an intervening unload.
            // No completion will follow for the old instance.
            self.flush_done_subscribers
                .retain(|_, (waiting, _)| *waiting != instance_id);
            return;
        };
        let cx = FlushContext {
            store_id: self.store_id,
            resolved_ts: resolved.global_checkpoint(),
            resolved_regions: resolved,
            flush_ts,
            checkpoints: self.checkpoint_mgr.freeze(),
        };
        self.spawn_flush(handler, FlushRequest::New(cx));
    }

    fn update_global_checkpoint(&self, task: String) -> future![()] {
        let meta_client = self.meta_client.clone();
        let router = self.range_router.clone();
        let store_id = self.store_id;
        async move {
            #[cfg(feature = "failpoints")]
            {
                // fail-rs doesn't support async code blocks now.
                // let's borrow the feature name and do it ourselves :3
                if std::env::var("LOG_BACKUP_UGC_SLEEP_AND_RETURN").is_ok() {
                    tokio::time::sleep(Duration::from_secs(100)).await;
                    return;
                }
            }
            let ts = meta_client.global_progress_of_task(&task).await;
            match ts {
                Ok(global_checkpoint) => {
                    let r = router
                        .update_global_checkpoint(&task, global_checkpoint, store_id)
                        .await;
                    match r {
                        Ok(true) => {
                            if let Err(err) = meta_client
                                .set_storage_checkpoint(&task, global_checkpoint)
                                .await
                            {
                                warn!("backup stream failed to set global checkpoint.";
                                    "task" => ?task,
                                    "global_checkpoint" => global_checkpoint,
                                    "err" => ?err,
                                );
                            }
                        }
                        Ok(false) => {
                            debug!("backup stream no need update global checkpoint.";
                                "task" => ?task,
                                "global_checkpoint" => global_checkpoint,
                            );
                        }
                        Err(e) => {
                            warn!("backup stream failed to update global checkpoint.";
                                "task" => ?task,
                                "err" => ?e
                            );
                        }
                    }
                }
                Err(e) => {
                    warn!("backup stream failed to get global checkpoint.";
                        "task" => ?task,
                        "err" => ?e
                    );
                }
            }
        }
    }

    fn on_update_global_checkpoint(&mut self, task: String) {
        if let Some(handle) = self.abort_last_storage_save.take() {
            handle.abort();
        }
        let (fut, handle) = futures::future::abortable(self.update_global_checkpoint(task));
        self.pool.spawn(root!("update_global_checkpoint"; fut));
        self.abort_last_storage_save = Some(handle);
    }

    fn on_update_change_config(&mut self, cfg: BackupStreamConfig) {
        let concurrency_diff =
            cfg.initial_scan_concurrency as isize - self.config.initial_scan_concurrency as isize;
        info!(
            "update log backup config";
             "config" => ?cfg,
             "concurrency_diff" => concurrency_diff,
        );
        self.range_router.update_config(&cfg);
        self.update_semaphore_capacity(&self.initial_scan_semaphore, concurrency_diff);

        self.config = cfg;
    }

    /// Modify observe over some region.
    /// This would register the region to the RaftStore.
    pub fn on_modify_observe(&self, op: ObserveOp) {
        self.pool
            .block_on(self.region_operator.send(op))
            .map_err(|err| {
                Error::Other(box_err!(
                    "cannot send to region operator, are we shutting down? ({})",
                    err
                ))
            })
            .report_if_err("during on_modify_observe");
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
            Task::WatchTask(op) => self.handle_watch_task(op),
            Task::BatchEvent(events) => self.do_backup(events),
            Task::Flush(instance_id) => {
                if let Some(handler) = self.range_router.handler_if_registered(&instance_id) {
                    self.start_flush(handler);
                }
            }
            Task::ModifyObserve(op) => self.on_modify_observe(op),
            Task::ForceFlush(sel, cb) => self.on_force_flush(sel.reference(), cb),
            Task::FatalError(instance_id, err) => {
                if let Some(handler) = self.range_router.handler_if_registered(&instance_id) {
                    self.on_fatal_error(&handler, &err);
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
            Task::ExecFlush(instance_id, resolved, flush_ts) => {
                self.on_exec_flush(instance_id, resolved, flush_ts)
            }
            Task::CleanupFlushSafePoint(task) => self.on_cleanup_flush_safe_point(&task),
            Task::RegionCheckpointsOp(s) => self.handle_region_checkpoints_op(s),
            Task::UpdateGlobalCheckpoint(task) => self.on_update_global_checkpoint(task),
            Task::Flushed(instance_id, result, checkpoints) => {
                self.on_flushed(instance_id, result, checkpoints)
            }
        }
    }

    fn on_cleanup_flush_safe_point(&self, task: &str) {
        if self.range_router.has_task(task) {
            return;
        }
        self.pool.block_on(remove_flush_safe_point(
            self.pd_client.as_ref(),
            self.store_id,
            task,
        ));
    }

    fn on_flushed(
        &mut self,
        instance_id: TaskInstanceId,
        result: FlushResult,
        checkpoints: Option<RegionCheckpoints>,
    ) {
        // A fatal error may unload the task below. Preserve the result for
        // the waiter of the flush that actually completed.
        let waiter = self.take_flush_waiter(&instance_id, &result.task);
        if let Some(handler) = self.range_router.handler_if_registered(&instance_id) {
            if let Some(checkpoints) = checkpoints {
                self.checkpoint_mgr.flush_and_notify(checkpoints);
            } else if let Some(error) = &result.error {
                error.report("failed to flush task");
                if handler.should_pause_after_failure() {
                    // Keep admission closed even if reporting the fatal error
                    // fails and the endpoint must retry pausing the task.
                    handler.mark_pending_pause();
                    self.on_fatal_error(&handler, error);
                    return self.notify_flush_done(waiter, result);
                }
            }
            // Keep admission closed until this batch has been published.
            handler.finish_flush();
        }
        self.notify_flush_done(waiter, result);
    }

    fn take_flush_waiter(
        &mut self,
        instance_id: &TaskInstanceId,
        task: &str,
    ) -> Option<Sender<FlushResult>> {
        let (waiting, _) = self.flush_done_subscribers.get(task)?;
        if waiting != instance_id {
            return None;
        }
        self.flush_done_subscribers.remove(task).map(|(_, tx)| tx)
    }

    fn notify_flush_done(&mut self, waiter: Option<Sender<FlushResult>>, result: FlushResult) {
        let Some(sender) = waiter else { return };
        // Notify the waiter after subscribers have been offered the checkpoint.
        self.checkpoint_mgr.sync_with_subs_mgr(move |_| {
            if let Err(err) = sender.try_send(result) {
                let message = err.to_string();
                info!("failed to send flush result, waiter is gone or channel blocked"; "err" => %message, "result" => ?err.into_inner());
            }
        })
    }

    fn min_ts_worker(&self) -> future![()] {
        let sched = self.scheduler.clone();
        let interval = self.config.min_ts_interval.0;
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
                checkpoints,
                start_time,
            } => {
                // A periodic resolve can arrive after unload, even after a
                // task with the same name has resumed.
                if self
                    .range_router
                    .handler_if_registered(&instance_id)
                    .is_none()
                {
                    return;
                }
                self.checkpoint_mgr.resolve_regions(checkpoints);
                metrics::MIN_TS_RESOLVE_DURATION.observe(start_time.saturating_elapsed_secs());
            }
            RegionCheckpointOperation::Get(g, cb) => {
                let _guard = self.pool.handle().enter();
                match g {
                    RegionSet::Universal => cb(self
                        .checkpoint_mgr
                        .get_all()
                        .into_iter()
                        .map(|c| GetCheckpointResult::ok(c.region.clone(), c.checkpoint))
                        .collect()),
                    RegionSet::Regions(rs) => {
                        const SAMPLE_COUNT: usize = 3;
                        let mut samples = Vec::with_capacity(SAMPLE_COUNT);
                        let checkpoints = rs
                            .iter()
                            .map(|(id, version)| {
                                let checkpoint = self
                                    .checkpoint_mgr
                                    .get_from_region(RegionIdWithVersion::new(*id, *version));
                                if samples.len() < SAMPLE_COUNT {
                                    if let Some(sample) =
                                        SampleCheckpoint::from_checkpoint_result(&checkpoint)
                                    {
                                        samples.push(sample);
                                    }
                                }
                                checkpoint
                            })
                            .collect::<Vec<_>>();
                        if !samples.is_empty() {
                            warn!("log backup get region checkpoints has failed regions";
                                "requested" => rs.len(),
                                "checkpoint_count" => self.checkpoint_mgr.checkpoint_count(),
                                "samples" => ?samples,
                            );
                        }
                        cb(checkpoints);
                    }
                }
            }
            RegionCheckpointOperation::Subscribe(sub) => {
                let fut = self.checkpoint_mgr.add_subscriber(sub);
                self.pool.spawn(root!(async move {
                    if let Err(err) = fut.await {
                        err.report("adding subscription");
                    }
                }));
            }
            RegionCheckpointOperation::PrepareMinTsForResolve => {
                if self.observer.is_hibernating() {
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
            #[allow(clippy::blocks_in_conditions)]
            RegionCheckpointOperation::Resolve { min_ts, start_time } => {
                // Periodic resolves cover the single active task.
                let Some(handler) = self
                    .range_router
                    .select_task_handler(TaskSelectorRef::All)
                    .next()
                else {
                    return;
                };
                let instance_id = handler.instance_id();
                let sched = self.scheduler.clone();
                try_send!(
                    self.scheduler,
                    Task::ModifyObserve(ObserveOp::ResolveRegions {
                        callback: Box::new(move |mut resolved| {
                            let t =
                                Task::RegionCheckpointsOp(RegionCheckpointOperation::Resolved {
                                    instance_id,
                                    checkpoints: resolved.take_resolve_result(),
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

    pub fn do_backup(&self, events: Vec<CmdBatch>) {
        let wg = FutureWaitGroup::new();
        for batch in events {
            self.backup_batch(batch, wg.clone().work());
        }
        self.pool.block_on(wg.wait())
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
    #[cfg(test)]
    // for some test cases, it is OK to don't check leader.
    Nop,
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
            #[cfg(test)]
            BackupStreamResolver::Nop => regions,
        }
    }
}

#[derive(Debug)]
pub enum RegionSet {
    /// The universal set.
    Universal,
    /// A subset.
    Regions(HashSet<(u64, u64)>),
}

pub enum RegionCheckpointOperation {
    PrepareMinTsForResolve,
    Resolve {
        min_ts: TimeStamp,
        start_time: Instant,
    },
    Resolved {
        instance_id: TaskInstanceId,
        checkpoints: Vec<ResolveResult>,
        start_time: Instant,
    },
    Get(RegionSet, Box<dyn FnOnce(Vec<GetCheckpointResult>) + Send>),
    Subscribe(Subscription),
}

impl fmt::Debug for RegionCheckpointOperation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Get(arg0, _) => f.debug_tuple("Get").field(arg0).finish(),

            Self::Subscribe(_) => f.debug_tuple("Subscription").finish(),
            Self::Resolved { checkpoints, .. } => {
                f.debug_tuple("Resolved").field(checkpoints).finish()
            }
            Self::PrepareMinTsForResolve => f.debug_tuple("PrepareMinTsForResolve").finish(),
            Self::Resolve { min_ts, .. } => {
                f.debug_struct("Resolve").field("min_ts", min_ts).finish()
            }
        }
    }
}

#[derive(Debug)]
pub struct FlushResult {
    pub task: String,
    pub error: Option<Box<Error>>,
}

pub enum Task {
    WatchTask(TaskOp),
    BatchEvent(Vec<CmdBatch>),
    ChangeConfig(BackupStreamConfig),
    /// Change the observe status of some region.
    ModifyObserve(ObserveOp),
    /// Convert status of some task into `flushing` and do flush then.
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
    /// Flush the task instance that acquired the flushing flag.
    Flush(TaskInstanceId),
    /// The task was flushed.
    Flushed(TaskInstanceId, FlushResult, Option<RegionCheckpoints>),
    /// Execute the flush with the calculated resolved result.
    /// This is an internal command only issued by the `Flush` task.
    ExecFlush(TaskInstanceId, ResolvedRegions, TimeStamp),
    /// Remove the flush safe point if the task is still absent in the endpoint
    /// actor.
    CleanupFlushSafePoint(String),
    /// The command for getting region checkpoints.
    RegionCheckpointsOp(RegionCheckpointOperation),
    /// update global-checkpoint-ts to storage.
    UpdateGlobalCheckpoint(String),
}

#[derive(Debug)]
pub enum TaskOp {
    AddTask(StreamTask),
    RemoveTask(String),
    PauseTask(String),
    ResumeTask(String),
    /// Every task in the metadata store, sent after a watch was broken.
    SyncTasks(Vec<StreamTask>),
}

/// The callback for resolving region.
type ResolveRegionsCallback = Box<dyn FnOnce(ResolvedRegions) + 'static + Send>;

pub enum ObserveOp {
    Start {
        region: Region,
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
    NotifyStartObserveResult {
        region: Region,
        handle: ObserveHandle,
        err: Option<Box<Error>>,
    },
    ResolveRegions {
        callback: ResolveRegionsCallback,
        min_ts: TimeStamp,
    },
    HighMemUsageWarning {
        region_id: u64,
    },
}

impl std::fmt::Debug for ObserveOp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Start { region } => f
                .debug_struct("Start")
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
            Self::NotifyStartObserveResult {
                region,
                handle,
                err,
            } => f
                .debug_struct("NotifyStartObserveResult")
                .field("region", &utils::debug_region(region))
                .field("handle", handle)
                .field("err", err)
                .finish(),
            Self::ResolveRegions { min_ts, .. } => f
                .debug_struct("ResolveRegions")
                .field("min_ts", min_ts)
                .field("callback", &format_args!("fn {{ .. }}"))
                .finish(),
            Self::HighMemUsageWarning {
                region_id: inconsistent_region_id,
            } => f
                .debug_struct("HighMemUsageWarning")
                .field("inconsistent_region", &inconsistent_region_id)
                .finish(),
        }
    }
}

impl fmt::Debug for Task {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Flushed(_, task, _) => f.debug_tuple("Flushed").field(task).finish(),
            Self::WatchTask(arg0) => f.debug_tuple("WatchTask").field(arg0).finish(),
            Self::BatchEvent(arg0) => f
                .debug_tuple("BatchEvent")
                .field(&format!("[{} events...]", arg0.len()))
                .finish(),
            Self::ChangeConfig(arg0) => f.debug_tuple("ChangeConfig").field(arg0).finish(),
            Self::Flush(arg0) => f.debug_tuple("Flush").field(arg0).finish(),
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
            Self::ExecFlush(arg0, arg1, arg2) => f
                .debug_tuple("ExecFlush")
                .field(arg0)
                .field(&arg1.global_checkpoint())
                .field(&arg2)
                .finish(),
            Self::CleanupFlushSafePoint(task) => {
                f.debug_tuple("CleanupFlushSafePoint").field(task).finish()
            }
            Self::RegionCheckpointsOp(s) => f.debug_tuple("GetRegionCheckpoints").field(s).finish(),
            Self::UpdateGlobalCheckpoint(task) => {
                f.debug_tuple("UpdateGlobalCheckpoint").field(task).finish()
            }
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
            Task::Flushed(..) => "flushed",
            Task::WatchTask(w) => match w {
                TaskOp::AddTask(_) => "watch_task.add",
                TaskOp::RemoveTask(_) => "watch_task.remove",
                TaskOp::PauseTask(_) => "watch_task.pause",
                TaskOp::ResumeTask(_) => "watch_task.resume",
                TaskOp::SyncTasks(_) => "watch_task.sync",
            },
            Task::BatchEvent(_) => "batch_event",
            Task::ChangeConfig(_) => "change_config",
            Task::Flush(_) => "flush",
            Task::ModifyObserve(o) => match o {
                ObserveOp::Start { .. } => "modify_observe.start",
                ObserveOp::Stop { .. } => "modify_observe.stop",
                ObserveOp::Destroy { .. } => "modify_observe.destroy",
                ObserveOp::RefreshResolver { .. } => "modify_observe.refresh_resolver",
                ObserveOp::NotifyStartObserveResult { .. } => "modify_observe.retry",
                ObserveOp::ResolveRegions { .. } => "modify_observe.resolve",
                ObserveOp::HighMemUsageWarning { .. } => "modify_observe.high_mem",
            },
            Task::ForceFlush(..) => "force_flush",
            Task::FatalError(..) => "fatal_error",
            Task::Sync(..) => "sync",
            Task::MarkFailover(_) => "mark_failover",
            Task::ExecFlush(..) => "flush_with_min_ts",
            Task::CleanupFlushSafePoint(_) => "cleanup_flush_safe_point",
            Task::RegionCheckpointsOp(..) => "get_checkpoints",
            Task::UpdateGlobalCheckpoint(..) => "update_global_checkpoint",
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

#[cfg(test)]
mod tests {
    use std::{
        sync::{
            Arc, Mutex,
            atomic::{AtomicBool, AtomicI64, Ordering},
            mpsc,
        },
        thread,
        time::{Duration, Instant},
    };

    use async_trait::async_trait;
    use engine_test::kv::KvTestEngine;
    use raftstore::coprocessor::region_info_accessor::MockRegionInfoProvider;
    use test_pd_client::TestPdClient;
    use tikv_util::worker::{Scheduler, dummy_scheduler};
    use tokio::sync::mpsc::{UnboundedSender, unbounded_channel};
    use tokio_stream::{StreamExt, wrappers::UnboundedReceiverStream};

    use super::{Endpoint, Task, TaskOp};
    use crate::{
        errors::{Error, Result},
        metadata::{
            MetadataClient, StreamTask,
            store::{
                CondTransaction, Keys, KvChangeSubscription, KvEvent, MetaStore, SlashEtcStore,
                Subscription, Transaction,
            },
        },
    };

    struct Watch {
        cut: Arc<AtomicBool>,
        tx: UnboundedSender<Result<KvEvent>>,
    }

    /// `SlashEtcStore` with watches that can be broken. It also keeps replayed
    /// events inside the watched range, and keeps reading a watch until it is
    /// cancelled, because the fake panics on writing to a dropped one.
    #[derive(Clone, Default)]
    struct FlakyStore {
        inner: SlashEtcStore,
        watches: Arc<Mutex<Vec<Watch>>>,
        /// Watches starting at or before this revision are rejected.
        compacted: Arc<AtomicI64>,
        hang_cancel: Arc<AtomicBool>,
    }

    impl FlakyStore {
        /// Silently drop everything the current watches would deliver.
        fn cut(&self) {
            for w in self.watches.lock().unwrap().iter() {
                w.cut.store(true, Ordering::SeqCst);
            }
        }

        fn fail(&self) {
            for w in self.watches.lock().unwrap().drain(..) {
                let _ = w.tx.send(Err(Error::Other("watch broken".into())));
            }
        }

        fn wait_for_watches(&self) {
            let start = Instant::now();
            while self.watches.lock().unwrap().len() < 2 {
                assert!(start.elapsed() < Duration::from_secs(20), "not watching");
                thread::sleep(Duration::from_millis(10));
            }
        }
    }

    #[async_trait]
    impl MetaStore for FlakyStore {
        type Snap = <SlashEtcStore as MetaStore>::Snap;

        async fn snapshot(&self) -> Result<Self::Snap> {
            self.inner.snapshot().await
        }

        async fn watch(&self, keys: Keys, start_rev: i64) -> Result<KvChangeSubscription> {
            if start_rev <= self.compacted.load(Ordering::SeqCst) {
                return Err(Error::Other("revision has been compacted".into()));
            }
            let (start, end) = keys.clone().into_bound();
            let Subscription { mut stream, cancel } = self.inner.watch(keys, start_rev).await?;
            let (tx, rx) = unbounded_channel();
            let cut = Arc::new(AtomicBool::new(false));
            self.watches.lock().unwrap().push(Watch {
                cut: cut.clone(),
                tx: tx.clone(),
            });
            tokio::spawn(async move {
                while let Some(event) = stream.next().await {
                    let watched = event.as_ref().map_or(true, |e| {
                        e.pair.key() >= start.as_slice() && e.pair.key() < end.as_slice()
                    });
                    if watched && !cut.load(Ordering::SeqCst) {
                        let _ = tx.send(event);
                    }
                }
            });
            let cancel = if self.hang_cancel.load(Ordering::SeqCst) {
                Box::pin(std::future::pending())
            } else {
                cancel
            };
            Ok(Subscription {
                stream: Box::pin(UnboundedReceiverStream::new(rx)),
                cancel,
            })
        }

        async fn txn(&self, txn: Transaction) -> Result<()> {
            self.inner.txn(txn).await
        }

        async fn txn_cond(&self, txn: CondTransaction) -> Result<()> {
            self.inner.txn_cond(txn).await
        }
    }

    type TestEndpoint = Endpoint<FlakyStore, MockRegionInfoProvider, KvTestEngine, TestPdClient>;

    struct Watcher {
        rt: tokio::runtime::Runtime,
        store: FlakyStore,
        cli: MetadataClient<FlakyStore>,
        ops: mpsc::Receiver<TaskOp>,
    }

    impl Watcher {
        fn start(tasks: &[&str]) -> Self {
            Self::start_with(FlakyStore::default(), tasks)
        }

        fn start_with(store: FlakyStore, tasks: &[&str]) -> Self {
            let rt = tokio::runtime::Runtime::new().unwrap();
            let cli = MetadataClient::new(store.clone(), 1);
            for name in tasks {
                rt.block_on(cli.insert_task_with_range(&task(name), &[]))
                    .unwrap();
            }
            let (scheduler, mut receiver): (Scheduler<Task>, _) = dummy_scheduler();
            let (tx, ops) = mpsc::channel();
            thread::spawn(move || {
                while let Some(t) = receiver.recv() {
                    if let Task::WatchTask(op) = t {
                        if tx.send(op).is_err() {
                            break;
                        }
                    }
                }
            });
            rt.spawn(TestEndpoint::start_and_watch_tasks(cli.clone(), scheduler));
            store.wait_for_watches();
            let watcher = Watcher {
                rt,
                store,
                cli,
                ops,
            };
            for name in tasks {
                assert!(matches!(watcher.next_op(), TaskOp::AddTask(t) if t.info.name == *name));
            }
            watcher
        }

        fn next_op(&self) -> TaskOp {
            self.ops
                .recv_timeout(Duration::from_secs(20))
                .expect("no task operation scheduled")
        }

        fn add_task(&self, name: &str) {
            self.rt
                .block_on(self.cli.insert_task_with_range(&task(name), &[]))
                .unwrap();
        }

        /// The tasks carried by the next operation, as (name, is_paused).
        fn next_listing(&self) -> Vec<(String, bool)> {
            let tasks = match self.next_op() {
                TaskOp::AddTask(task) => vec![task],
                TaskOp::SyncTasks(tasks) => tasks,
                op => panic!("unexpected operation {:?}", op),
            };
            tasks
                .into_iter()
                .map(|t| (t.info.name.clone(), t.is_paused))
                .collect()
        }
    }

    fn task(name: &str) -> StreamTask {
        let mut task = StreamTask::default();
        task.info.set_name(name.to_owned());
        task
    }

    #[test]
    fn test_task_added_while_watch_is_broken() {
        let w = Watcher::start(&[]);
        w.store.cut();
        w.add_task("missed");
        w.store.fail();

        assert_eq!(w.next_listing(), [("missed".to_owned(), false)]);
    }

    #[test]
    fn test_task_removed_and_paused_while_watch_is_broken() {
        let w = Watcher::start(&["paused", "removed"]);
        w.store.cut();
        w.rt.block_on(w.cli.pause("paused")).unwrap();
        w.rt.block_on(w.cli.remove_task("removed")).unwrap();
        w.store.fail();

        assert_eq!(w.next_listing(), [("paused".to_owned(), true)]);
    }

    #[test]
    fn test_resync_when_cancel_never_completes() {
        let store = FlakyStore::default();
        store.hang_cancel.store(true, Ordering::SeqCst);
        let w = Watcher::start_with(store, &[]);
        w.store.cut();
        w.add_task("missed");
        w.store.fail();

        assert_eq!(w.next_listing(), [("missed".to_owned(), false)]);
    }

    #[test]
    fn test_watch_recovers_from_compaction() {
        let w = Watcher::start(&[]);
        w.store.cut();
        w.add_task("compacted");
        let revision = w.rt.block_on(w.cli.get_reversion()).unwrap();
        w.store.compacted.store(revision, Ordering::SeqCst);
        w.store.fail();

        assert_eq!(w.next_listing(), [("compacted".to_owned(), false)]);
        w.store.wait_for_watches();
        w.add_task("live");
        assert!(matches!(w.next_op(), TaskOp::AddTask(t) if t.info.name == "live"));
    }
}
