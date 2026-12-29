// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::HashMap,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use futures::stream::AbortHandle;
use pd_client::PdClient;
use tikv_util::{
    box_err, debug, info, memory::OwnedAllocated, time::Instant, warn, worker::Scheduler,
};
use tokio::{
    runtime::Handle,
    sync::{
        mpsc::{Sender, UnboundedReceiver},
        oneshot,
    },
    task::{Id, JoinSet},
};
use tokio_util::sync::{CancellationToken, DropGuard};
use tracing_active_tree::root;
use txn_types::TimeStamp;

use crate::{
    checkpoint_manager::{
        CheckpointManager, GetCheckpointResult, Notification, RegionCheckpoints, RegionSet,
        Subscriber, Subscription, notify_subscribers, update_flush_safe_point,
    },
    endpoint::Task,
    errors::Error,
    future,
    metadata::{CheckpointProvider, MetadataClient, store::MetaStore},
    metrics::DataMetrics,
    router::{
        ApplyEvents, CollectorHandle, FlushBatch, FlushContext, FlushState, Registration,
        StreamTaskHandler,
    },
    subscription_manager::ResolvedRegions,
    task_observer::TaskObserver,
    try_send,
};

#[derive(Debug)]
pub struct FlushResult {
    pub task: String,
    pub error: Option<Box<Error>>,
}

/// Upload success and safe point update success are independent. Keep the
/// upload timestamp and durable checkpoints even when the latter fails.
pub(crate) enum FlushOutcome {
    Uploaded {
        at: Instant,
        checkpoints: Option<RegionCheckpoints>,
    },
    Failed {
        retry: Option<Box<FlushBatch>>,
    },
}

pub(crate) enum Event {
    Data {
        events: ApplyEvents,
        quota: Option<OwnedAllocated>,
        metrics: DataMetrics,
    },
    ScanBarrier(oneshot::Sender<()>),
    ResolvedTs(ResolvedRegions),
    Get(RegionSet, Box<dyn FnOnce(Vec<GetCheckpointResult>) + Send>),
    Subscribe(Subscription),
    ForceFlush(Sender<FlushResult>),
    Flushed(FlushResult, FlushOutcome),
    ChangeConfig {
        file_size_limit: u64,
        cache_size: usize,
        max_flush_interval: Duration,
    },
    Inspect(std::sync::mpsc::Sender<(FlushState, Option<TimeStamp>, bool)>),
}

/// Only TaskObserver owns the guard. Dropping it cancels this registration
/// even while an upload still holds its mailbox.
pub(crate) struct CollectorGuard {
    pub handle: Arc<CollectorHandle>,
    _stop: DropGuard,
}

pub(crate) struct Collector<S, PDC> {
    handle: Arc<CollectorHandle>,
    handler: StreamTaskHandler,
    flush_state: FlushState,
    file_size_limit: u64,
    // None means there has been no resolve since the last seal. A data-only
    // flush uses the last region bounds but leaves published progress intact.
    resolved: Option<RegionCheckpoints>,
    latest: ResolvedRegions,
    checkpoints: CheckpointManager,
    subscribers: HashMap<Id, Sender<Notification>>,
    // Dropping the JoinSet aborts even a Subscriber blocked on its gRPC sink.
    subscriber_tasks: JoinSet<()>,
    last_flush_ts: Arc<AtomicU64>,
    max_flush_interval: Duration,
    pending_retry: Option<Box<FlushBatch>>,
    last_flush_time: Instant,
    waiter: Option<Sender<FlushResult>>,
    abort_last_storage_save: Option<AbortHandle>,
    pool: Handle,
    store_id: u64,
    scheduler: Scheduler<Task>,
    meta_client: MetadataClient<S>,
    pd_client: Arc<PDC>,
    cancel: CancellationToken,
}

impl<S, PDC> Drop for Collector<S, PDC> {
    fn drop(&mut self) {
        if let Some(handle) = self.abort_last_storage_save.take() {
            handle.abort();
        }
    }
}

impl<S: MetaStore + 'static, PDC: PdClient + 'static> Collector<S, PDC> {
    pub(crate) fn start<R>(
        Registration {
            handler,
            handle,
            rx,
        }: Registration,
        observer: &TaskObserver<S, R, PDC>,
    ) -> CollectorGuard {
        let cancel = CancellationToken::new();
        let collector = Self {
            handler,
            handle: handle.clone(),
            flush_state: FlushState::Idle,
            file_size_limit: observer.config.file_size_limit.0,
            resolved: None,
            latest: ResolvedRegions::new(TimeStamp::zero(), vec![]),
            checkpoints: CheckpointManager::default(),
            subscribers: HashMap::new(),
            subscriber_tasks: JoinSet::new(),
            last_flush_ts: observer.last_flush_ts.clone(),
            max_flush_interval: observer.config.max_flush_interval.0,
            pending_retry: None,
            last_flush_time: Instant::now(),
            waiter: None,
            abort_last_storage_save: None,
            pool: observer.pool.clone(),
            store_id: observer.store_id,
            scheduler: observer.scheduler.clone(),
            meta_client: observer.meta_client.clone(),
            pd_client: observer.pd_client.clone(),
            cancel: cancel.clone(),
        };
        observer.pool.spawn(root!("collector"; collector.run(rx)));
        CollectorGuard {
            handle,
            _stop: cancel.drop_guard(),
        }
    }

    async fn run(mut self, mut rx: UnboundedReceiver<Event>) {
        let period = Duration::from_secs(5);
        let mut ticks = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
        ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            // Finish the current write before dropping its writers. On unload
            // discard the backlog even if an old producer is still running.
            let event = tokio::select! {
                biased;
                _ = self.cancel.cancelled() => return,
                _ = ticks.tick() => {
                    self.on_tick().await;
                    continue;
                }
                Some(result) = self.subscriber_tasks.join_next_with_id() => {
                    let id = match result {
                        Ok((id, ())) => id,
                        Err(err) => {
                            warn!("subscriber task failed"; "err" => %err);
                            err.id()
                        }
                    };
                    self.subscribers.remove(&id);
                    continue;
                }
                Some(event) = rx.recv() => event,
            };
            match event {
                Event::Data {
                    events,
                    quota,
                    metrics,
                } => {
                    self.on_data(events).await;
                    drop((quota, metrics));
                }
                Event::ScanBarrier(done) => {
                    let _ = done.send(());
                }
                Event::ResolvedTs(resolved) => self.on_resolved_ts(resolved),
                Event::Get(regions, reply) => {
                    reply(self.checkpoints.get(&regions));
                }
                Event::Subscribe(sink) => {
                    let (tx, subscriber) = Subscriber::new(sink);
                    let snapshot = self.checkpoints.events();
                    let id = self.subscriber_tasks.spawn(subscriber.run(snapshot)).id();
                    self.subscribers.insert(id, tx);
                }
                Event::ForceFlush(sender) => self.on_force_flush(sender).await,
                Event::Flushed(result, outcome) => self.on_flushed(result, outcome),
                Event::ChangeConfig {
                    file_size_limit,
                    cache_size,
                    max_flush_interval,
                } => {
                    self.max_flush_interval = max_flush_interval;
                    self.file_size_limit = file_size_limit;
                    self.handler.change_cache_size(cache_size);
                }
                Event::Inspect(tx) => {
                    let ts = self.resolved.as_ref().and_then(|earlier| {
                        earlier
                            .values()
                            .map(|x| x.checkpoint)
                            .chain(self.latest.resolve_results().iter().map(|x| x.checkpoint))
                            .min()
                    });
                    let _ = tx.send((self.flush_state, ts, self.abort_last_storage_save.is_some()));
                }
            }
        }
    }

    async fn on_data(&mut self, events: ApplyEvents) {
        // A failed pause report can leave this registration active. It can
        // never flush again, and resume will rescan from the last checkpoint.
        if self.flush_state == FlushState::PendingPause {
            return;
        }
        if let Err(err) = self.handler.on_events(events).await {
            // A partial write must never be covered by a later checkpoint.
            self.flush_state = FlushState::PendingPause;
            try_send!(
                self.scheduler,
                Task::FatalError(
                    self.handle.instance_id(),
                    Box::new(err.context("failed to record event to local temporary files"))
                )
            );
            // A pending resolve will be discarded and unloading drops the mailbox.
            if let Some(waiter) = self.waiter.take() {
                self.reject_flush(waiter);
            }
            return;
        }
        // Failed uploads still count toward the size trigger on the next write.
        let retained = self.pending_retry.as_ref().map_or(0, |batch| batch.size);
        if self.handler.total_size + retained > self.file_size_limit {
            self.schedule_flush().await;
        }
    }

    fn on_resolved_ts(&mut self, resolved: ResolvedRegions) {
        // Retain earlier leaders' progress too. The latest resolve supplies
        // the region bounds for the metadata, including on a data-only flush.
        if let Some(earlier) = &mut self.resolved {
            CheckpointManager::merge_resolved(earlier, self.latest.take_resolve_result());
        } else {
            self.resolved = Some(RegionCheckpoints::new());
        }
        self.latest = resolved;
    }

    /// The timestamp identifies the metadata file. It never advances a
    /// resolver.
    async fn next_flush_ts(&self) -> Result<TimeStamp, Error> {
        let ts = match self.pd_client.get_tso().await {
            Ok(ts) => ts.into_inner(),
            Err(err) if self.last_flush_ts.load(Ordering::Relaxed) != 0 => {
                Error::from(err)
                    .report("failed to get TSO for flushing, fallback to local monotonic ts");
                0
            }
            Err(err) => return Err(err.into()),
        };
        let next = |last: u64| ts.max(last.checked_add(1).expect("tso overflow"));
        let last = self
            .last_flush_ts
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |last| {
                Some(next(last))
            })
            .unwrap();
        Ok(TimeStamp::new(next(last)))
    }

    async fn schedule_flush(&mut self) {
        if self.flush_state != FlushState::Idle {
            return;
        }
        self.flush_state = FlushState::Flushing;
        if let Some(batch) = self.pending_retry.take() {
            self.spawn_flush(batch);
            return;
        }
        info!("try flushing task"; "task" => %self.handle.task.info.name, "size" => %self.handler.total_size);
        let flush_ts = match self.next_flush_ts().await {
            Ok(ts) => ts,
            Err(err) => {
                err.report("failed to get TSO for flushing, skipping this flush");
                return self.on_tso_error(err);
            }
        };
        let cx = FlushContext {
            store_id: self.store_id,
            resolved_ts: self.latest.global_checkpoint(),
            resolved_regions: self.latest.clone(),
            flush_ts,
            checkpoints: self.resolved.take(),
        };
        match self.handler.seal(cx).await {
            Ok(batch) => self.spawn_flush(Box::new(batch)),
            Err(err) => self.on_flushed(
                FlushResult {
                    task: self.handle.task.info.name.clone(),
                    error: Some(Box::new(err)),
                },
                FlushOutcome::Failed { retry: None },
            ),
        }
    }

    async fn prepare_flush_checkpoint(
        meta_client: &MetadataClient<S>,
        task: &str,
        cx: &mut FlushContext,
    ) -> Option<u64> {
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

    fn spawn_flush(&self, mut batch: Box<FlushBatch>) {
        let handle = self.handle.clone();
        let uploader = self.handler.uploader.clone();
        let cancel = self.cancel.clone();
        let sched = self.scheduler.clone();
        let meta_client = self.meta_client.clone();
        let pd_client = self.pd_client.clone();
        let store_id = self.store_id;
        self.pool.spawn(root!("flush"; async move {
            let task = handle.task.info.name.clone();
            fail::fail_point!("delay_on_flush");
            // A retry already has its metadata timestamp frozen with the files.
            let global_checkpoint = if batch.is_retry() { None } else {
                Self::prepare_flush_checkpoint(&meta_client, &task, &mut batch.cx).await
            };
            // A task can be unloaded during the lookup. Once upload starts,
            // let it finish so the batch can publish its metadata.
            if cancel.is_cancelled() {
                return;
            }
            let (outcome, error) = match uploader.do_flush(batch).await {
                Err((err, retry)) => (FlushOutcome::Failed { retry: Some(retry) }, Some(Box::new(err))),
                Ok((0, _)) => (FlushOutcome::Uploaded { at: Instant::now(), checkpoints: None }, None),
                Ok((_, checkpoints)) => {
                    let at = Instant::now();
                    fail::fail_point!("before_update_flush_safe_point");
                    // A retry or a failed pre-upload lookup needs a fresh read.
                    // Report lookup failures here because the collector still publishes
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
                    if cancel.is_cancelled() {
                        // Unload can race with the safe point update. Endpoint
                        // checks for a same-name replacement before cleanup.
                        fail::fail_point!("before_schedule_cleanup_flush_safe_point");
                        try_send!(sched, Task::CleanupFlushSafePoint(task.clone()));
                    }
                    (FlushOutcome::Uploaded { at, checkpoints }, checkpoint.err().map(Box::new))
                }
            };
            let result = FlushResult { task, error };
            handle.send(Event::Flushed(result, outcome));
        }));
    }

    fn reject_flush(&self, sender: Sender<FlushResult>) {
        let _ = sender.try_send(FlushResult {
            task: self.handle.task.info.name.clone(),
            error: Some(Box::new(Error::Other(box_err!(
                "cannot flush while the task is waiting to be paused"
            )))),
        });
    }

    async fn on_force_flush(&mut self, sender: Sender<FlushResult>) {
        if self.flush_state == FlushState::PendingPause {
            return self.reject_flush(sender);
        }
        if let Some(old_one) = self.waiter.replace(sender) {
            let res = FlushResult {
                task: self.handle.task.info.name.clone(),
                error: Some(Box::new(Error::Other(box_err!(
                    "another waiter enters and this one was aborted: try again later"
                )))),
            };
            let _ = old_one.try_send(res);
        }
        self.schedule_flush().await;
    }

    fn on_tso_error(&mut self, err: Error) {
        let task = self.handle.task.info.name.clone();
        let error = err.context(format_args!("failed to get TSO for flushing task {}", task));
        self.finish_flush(
            FlushResult {
                task,
                error: Some(Box::new(error)),
            },
            None,
        );
    }

    fn on_flushed(&mut self, mut result: FlushResult, outcome: FlushOutcome) {
        match outcome {
            FlushOutcome::Uploaded { at, checkpoints } => {
                self.last_flush_time = at;
                self.finish_flush(result, checkpoints);
            }
            FlushOutcome::Failed { retry } => {
                let err = result
                    .error
                    .as_deref()
                    .expect("failed flush carries an error");
                err.report("failed to flush task");
                // Seal consumes the writer. Only a complete batch can be retried.
                self.pending_retry = retry;
                if self
                    .pending_retry
                    .as_ref()
                    .is_some_and(|batch| !batch.should_pause_after_failure())
                {
                    return self.finish_flush(result, None);
                }
                self.flush_state = FlushState::PendingPause;
                let err = result.error.take().unwrap();
                if let Some(waiter) = self.waiter.take() {
                    result.error = Some(Box::new(Error::Other(err.to_string().into())));
                    let _ = waiter.try_send(result);
                }
                try_send!(
                    self.scheduler,
                    Task::FatalError(self.handle.instance_id(), err)
                );
            }
        }
    }

    fn finish_flush(&mut self, result: FlushResult, checkpoints: Option<RegionCheckpoints>) {
        if self.flush_state != FlushState::PendingPause {
            self.flush_state = FlushState::Idle;
        }
        if let Some(checkpoints) = checkpoints {
            self.checkpoints.publish(checkpoints);
            if !self.subscribers.is_empty() {
                let reply = self.waiter.take().map(|sender| (sender, result));
                notify_subscribers(self.subscribers.values(), self.checkpoints.events(), reply);
                return;
            }
        }
        if let Some(waiter) = self.waiter.take() {
            let _ = waiter.try_send(result);
        }
    }

    fn update_global_checkpoint(&self, task: String) -> future![()] {
        let meta_client = self.meta_client.clone();
        let uploader = self.handler.uploader.clone();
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
                    let r = uploader
                        .update_global_checkpoint(global_checkpoint, store_id)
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

    async fn on_tick(&mut self) {
        self.on_update_global_checkpoint();
        // Leave 20% of the interval for the upload itself.
        if self.last_flush_time.saturating_elapsed_secs()
            >= self.max_flush_interval.as_secs_f64() * 0.8
        {
            self.schedule_flush().await;
        }
    }

    fn on_update_global_checkpoint(&mut self) {
        let task = self.handle.task.info.name.clone();
        if let Some(handle) = self.abort_last_storage_save.take() {
            handle.abort();
        }
        let (fut, handle) = futures::future::abortable(self.update_global_checkpoint(task));
        self.pool.spawn(root!("update_global_checkpoint"; fut));
        self.abort_last_storage_save = Some(handle);
    }
}
