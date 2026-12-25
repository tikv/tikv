// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    sync::{Arc, atomic::AtomicU64},
    time::Duration,
};

use error_code::ErrorCodeExt;
use futures::FutureExt;
use kvproto::brpb::{StreamBackupError, StreamBackupTaskInfo};
use pd_client::PdClient;
use raftstore::coprocessor::RegionInfoProvider;
use tikv::config::BackupStreamConfig;
use tikv_util::{config::ReadableDuration, error, info, warn, worker::Scheduler};
use tokio::runtime::Handle;
use tokio_stream::StreamExt;
use tracing::instrument;
use tracing_active_tree::root;
use txn_types::TimeStamp;

use crate::{
    annotate,
    checkpoint_manager::remove_flush_safe_point,
    collector::{Collector, CollectorGuard},
    endpoint::{RegionSubscriptionHandle, Task, TaskOp},
    errors::{Error, Result},
    future,
    metadata::{MetadataClient, MetadataEvent, StreamTask, store::MetaStore},
    metrics::{self, TaskStatus},
    router::{CollectorHandle, Router, TaskInstanceId},
    try_send, utils,
};

/// CHECKPOINT_SAFEPOINT_TTL_IF_ERROR specifies the safe point TTL(24 hour) if
/// task has fatal error.
const CHECKPOINT_SAFEPOINT_TTL_IF_ERROR: u64 = 24;

/// Owns the local registration, including the subscription and its collector.
/// Task changes run on the endpoint worker.
pub struct TaskObserver<S, R, PDC> {
    pub(crate) meta_client: MetadataClient<S>,
    pub(crate) scheduler: Scheduler<Task>,
    pub(crate) store_id: u64,
    pub(crate) pd_client: Arc<PDC>,
    pub(crate) pool: Handle,
    pub(crate) subscriptions: RegionSubscriptionHandle<R>,
    pub(crate) config: BackupStreamConfig,
    // Only one backup task can be active on a store at a time.
    pub(crate) collector: Option<CollectorGuard>,
    // Metadata paths must be unique across collector replacement on this store.
    pub(crate) last_flush_ts: Arc<AtomicU64>,
}

impl<S, R, PDC> TaskObserver<S, R, PDC>
where
    S: MetaStore + 'static,
    R: RegionInfoProvider + Clone + 'static,
    PDC: PdClient + 'static,
{
    pub(crate) fn start(&self) {
        let meta_client_clone = self.meta_client.clone();
        let scheduler_clone = self.scheduler.clone();
        self.pool.spawn(root!("start_watch_tasks"; async {
            if let Err(err) = Self::start_and_watch_tasks(meta_client_clone, scheduler_clone).await
            {
                err.report("failed to start watch tasks");
            }
            info!("started task watcher!");
        }));
    }

    fn on_fatal_error_of_task(
        &self,
        task: &str,
        instance_id: Option<TaskInstanceId>,
        err: &Error,
    ) -> future![bool] {
        metrics::update_task_status(TaskStatus::Error, task);
        error!(?err; "Task encounters fatal error, will pause this task."; "task" => %task,);

        let meta_cli = self.meta_client.clone();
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
                    Result::Err(Error::Other(tikv_util::box_err!("injected error: {:?}", v)))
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

    pub(crate) fn on_fatal_error(
        &mut self,
        handler: &Arc<CollectorHandle>,
        err: &Error,
        router: &mut Router,
    ) {
        err.report_fatal();
        let task = &handler.task.info.name;
        // Keep the instance registered until the pause is visible to other stores.
        if self
            .pool
            .block_on(self.on_fatal_error_of_task(task, Some(handler.instance_id()), err))
        {
            self.unload_task(task, router);
        }
    }

    // TODO find a proper way to exit watch tasks
    #[instrument(skip_all)]
    async fn start_and_watch_tasks(
        meta_client: MetadataClient<S>,
        scheduler: Scheduler<Task>,
    ) -> Result<()> {
        let tasks;
        loop {
            let r = meta_client.get_tasks().await;
            match r {
                Ok(t) => {
                    tasks = t;
                    break;
                }
                Err(e) => {
                    e.report("failed to get backup stream task");
                    tokio::time::sleep(Duration::from_secs(5)).await;
                    continue;
                }
            }
        }

        for task in tasks.inner {
            info!("backup stream watch task"; "task" => ?task);
            if task.is_paused {
                continue;
            }
            // move task to schedule
            scheduler.schedule(Task::WatchTask(TaskOp::AddTask(task)))?;
        }

        let revision = tasks.revision;
        let meta_client_clone = meta_client.clone();
        let scheduler_clone = scheduler.clone();

        Handle::current().spawn(root!("task_watcher"; async move {
            if let Err(err) =
                Self::starts_watch_task(meta_client_clone, scheduler_clone, revision).await
            {
                err.report("failed to start watch tasks");
            }
        }));

        Handle::current().spawn(root!("pause_watcher"; async move {
            if let Err(err) = Self::starts_watch_pause(meta_client, scheduler, revision).await {
                err.report("failed to start watch pause");
            }
        }));

        Ok(())
    }

    async fn starts_watch_task(
        meta_client: MetadataClient<S>,
        scheduler: Scheduler<Task>,
        revision: i64,
    ) -> Result<()> {
        let mut revision_new = revision;
        loop {
            let watcher = meta_client.events_from(revision_new).await;
            let mut watcher = match watcher {
                Ok(w) => w,
                Err(e) => {
                    e.report("failed to start watch task");
                    tokio::time::sleep(Duration::from_secs(5)).await;
                    continue;
                }
            };
            info!("start watching the task changes."; "from_rev" => %revision_new);

            loop {
                if let Some(event) = watcher.stream.next().await {
                    info!("backup stream watch task from etcd"; "event" => ?event);

                    let revision = meta_client.get_reversion().await;
                    if let Ok(r) = revision {
                        revision_new = r;
                        info!("update the revision"; "revision" => revision_new);
                    }

                    match event {
                        MetadataEvent::AddTask { task } => {
                            scheduler.schedule(Task::WatchTask(TaskOp::AddTask(task)))?;
                        }
                        MetadataEvent::RemoveTask { task } => {
                            scheduler.schedule(Task::WatchTask(TaskOp::RemoveTask(task)))?;
                        }
                        MetadataEvent::Error { err } => {
                            err.report("metadata client watch meet error");
                            tokio::time::sleep(Duration::from_secs(2)).await;
                            break;
                        }
                        _ => warn!("BUG: invalid event"; "event" => ?event),
                    }
                } else {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    break;
                }
            }
        }
    }

    async fn starts_watch_pause(
        meta_client: MetadataClient<S>,
        scheduler: Scheduler<Task>,
        revision: i64,
    ) -> Result<()> {
        let mut revision_new = revision;

        loop {
            let watcher = meta_client.events_from_pause(revision_new).await;
            let mut watcher = match watcher {
                Ok(w) => w,
                Err(e) => {
                    e.report("failed to start watch pause");
                    tokio::time::sleep(Duration::from_secs(2)).await;
                    continue;
                }
            };
            info!("start watching the pausing events."; "from_rev" => %revision_new);

            loop {
                if let Some(event) = watcher.stream.next().await {
                    info!("backup stream watch pause from etcd"; "event" => ?event);
                    let revision = meta_client.get_reversion().await;
                    if let Ok(r) = revision {
                        revision_new = r;
                        info!("update the revision"; "revision" => revision_new);
                    }

                    match event {
                        MetadataEvent::PauseTask { task } => {
                            scheduler.schedule(Task::WatchTask(TaskOp::PauseTask(task)))?;
                        }
                        MetadataEvent::ResumeTask { task } => {
                            scheduler.schedule(Task::WatchTask(TaskOp::ResumeTask(task)))?;
                        }
                        MetadataEvent::Error { err } => {
                            err.report("metadata client watch meet error");
                            tokio::time::sleep(Duration::from_secs(2)).await;
                            break;
                        }
                        _ => warn!("BUG: invalid event"; "event" => ?event),
                    }
                } else {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    break;
                }
            }
        }
    }

    pub fn handle_watch_task(&mut self, op: TaskOp, router: &mut Router) {
        match op {
            TaskOp::AddTask(task) => {
                self.on_register(task, router);
            }
            TaskOp::RemoveTask(task_name) => {
                self.on_unregister(&task_name, router);
            }
            TaskOp::PauseTask(task_name) => {
                self.on_pause(&task_name, router);
            }
            TaskOp::ResumeTask(task) => {
                self.on_resume(task, router);
            }
        }
    }

    // register task ranges
    pub fn on_register(&mut self, task: StreamTask, router: &mut Router) {
        let name = task.info.name.clone();
        if router.has_task(&name) {
            // A metadata put can replay an AddTask or replace its definition.
            // A replacement must discard the old subscriptions and progress.
            if router
                .get_task_handler(&name)
                .is_ok_and(|h| h.task.info == task.info)
            {
                return;
            }
            self.unload_task(&name, router);
        }
        let start_ts = task.info.start_ts;
        self.register_stream_task(task, router);

        metrics::STORE_CHECKPOINT_TS
            .with_label_values(&[name.as_str()])
            .set(start_ts as _);
    }

    /// Load the task into memory: this would make the endpoint start to
    /// observe.
    fn register_stream_task(&mut self, task: StreamTask, router: &mut Router) {
        info!(
            "register backup stream task";
            "task" => ?task,
        );

        let task_name = task.info.get_name().to_owned();
        self.clean_pause_guard_id_for_task(&task_name);
        let pool = self.pool.clone();
        if let Err(err) = pool.block_on(self.load_task(task, router)) {
            pool.block_on(self.on_fatal_error_of_task(&task_name, None, &err));
            return;
        }
        metrics::update_task_status(TaskStatus::Running, &task_name);
    }

    async fn load_task(&mut self, task: StreamTask, router: &mut Router) -> Result<()> {
        let ranges = self
            .meta_client
            .ranges_of_task(task.info.get_name())
            .await?;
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
            .map(|(start_key, end_key)| (utils::wrap_key(start_key), utils::wrap_key(end_key)))
            .collect::<Vec<_>>();
        let registration = router
            .register_task(task.clone(), ranges.clone(), &self.config)
            .await?;
        let collector = Collector::start(registration, self);
        self.subscriptions
            .subscribe(&collector.handle, self.meta_client.clone());
        self.collector = Some(collector);
        for (start_key, end_key) in ranges {
            self.subscriptions
                .observe_regions_in_range(&task, start_key, end_key)
                .await;
        }
        info!("finish register backup stream ranges"; "task" => ?task);
        Ok(())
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

    pub fn on_pause(&mut self, task: &str, router: &mut Router) {
        self.unload_task(task, router);

        metrics::update_task_status(TaskStatus::Paused, task);
    }

    pub fn on_resume(&mut self, task_name: String, router: &mut Router) {
        // A delayed retry can arrive after another resume has already loaded
        // the task. Replacing that handler would discard its unflushed files.
        if router.has_task(&task_name) {
            return;
        }
        let task = self.pool.block_on(self.meta_client.get_task(&task_name));
        match task {
            // A newer pause can also precede the retry.
            Ok(Some(task)) if task.is_paused => (),
            Ok(Some(stream_task)) => self.register_stream_task(stream_task, router),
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

    pub fn on_unregister(
        &mut self,
        task_name: &str,
        router: &mut Router,
    ) -> Option<StreamBackupTaskInfo> {
        let info = self.unload_task(task_name, router);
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
    fn unload_task(&mut self, task: &str, router: &mut Router) -> Option<StreamBackupTaskInfo> {
        // A delayed pause or removal for another task must not clear the
        // current task's subscriptions or pending progress.
        if !router.has_task(task) {
            return None;
        }
        // Signal background uploads before removing the registration.
        self.collector = None;
        let info = router.unregister_task(task);
        self.subscriptions.unsubscribe();
        info
    }

    pub(crate) fn on_cleanup_flush_safe_point(&self, task: &str, router: &Router) {
        if router.has_task(task) {
            return;
        }
        self.pool.block_on(remove_flush_safe_point(
            self.pd_client.as_ref(),
            self.store_id,
            task,
        ));
    }

    pub fn get_resolved_ts(&self) -> Option<TimeStamp> {
        self.collector.as_ref()?.handle.status()?.1
    }

    pub fn has_checkpoint_upload(&self) -> bool {
        self.collector
            .as_ref()
            .and_then(|c| c.handle.status())
            .is_some_and(|s| s.2)
    }
}
