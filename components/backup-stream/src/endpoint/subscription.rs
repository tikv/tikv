// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.

use std::{collections::HashMap, sync::Arc, time::Duration};

use engine_traits::KvEngine;
use kvproto::metapb::Region;
use raft::StateRole;
use raftstore::{
    coprocessor::{ObserveHandle, ObserveId, RegionInfoProvider},
    router::CdcHandle,
};
use rand::Rng;
use tikv::storage::{Statistics, txn::txn_status_cache::TxnStatusCache};
use tikv_util::{
    HandyRwLock, box_err, debug, info, memory::MemoryQuota, sys::thread::ThreadBuildWrapper,
    thread_name_prefix::LOG_BACKUP_SCAN_THREAD, time::Instant, warn, worker::Scheduler,
};
use tokio::{
    runtime::Handle,
    sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel},
};
use tracing::instrument;
use tracing_active_tree::root;
use txn_types::TimeStamp;

use crate::{
    Task, annotate,
    endpoint::ObserveOp,
    errors::{Error, Result},
    event_loader::InitialDataLoader,
    metadata::{CheckpointCache, CheckpointProvider, MetadataClient, StreamTask, store::MetaStore},
    metrics,
    observer::BackupStreamObserver,
    router::{CollectorHandle, TaskInstanceId},
    subscription_manager::{RegionSubscriptionManager, ScanCmd},
    try_send, utils,
};

type ScanPool = tokio::runtime::Runtime;

// The retry parameters for failed to get last checkpoint ts.
// When PD is temporarily disconnected, we may need this retry.
// The total duration of retrying is about 345s ( 20 * 16 + 15 ),
// which is longer than the RPO promise.
const TRY_START_OBSERVE_MAX_RETRY_TIME: u8 = 24;
const RETRY_AWAIT_BASIC_DURATION: Duration = Duration::from_secs(1);
const RETRY_AWAIT_MAX_DURATION: Duration = Duration::from_secs(16);
const OOM_BACKOFF_BASE: Duration = Duration::from_secs(60);
const OOM_BACKOFF_JITTER_SECS: u64 = 60;

fn backoff_for_start_observe(failed_for: u8) -> Duration {
    let res = Ord::min(
        RETRY_AWAIT_BASIC_DURATION * (1 << failed_for),
        RETRY_AWAIT_MAX_DURATION,
    );
    fail::fail_point!("subscribe_mgr_retry_start_observe_delay", |v| {
        v.and_then(|x| x.parse::<u64>().ok())
            .map(Duration::from_millis)
            .unwrap_or(res)
    });
    res
}

/// returns whether the error should be retried.
/// for some errors, like `epoch not match` or `not leader`,
/// implies that the region is drifting, and no more need to be observed by us.
fn should_retry(err: &Error) -> bool {
    match err.without_context() {
        Error::RaftRequest(pbe) => {
            !(pbe.has_epoch_not_match()
                || pbe.has_not_leader()
                || pbe.get_message().contains("stale observe id")
                || pbe.has_region_not_found())
        }
        Error::RaftStore(raftstore::Error::RegionNotFound(_))
        | Error::RaftStore(raftstore::Error::NotLeader(..))
        | Error::ObserveCanceled(..)
        | Error::RaftStore(raftstore::Error::EpochNotMatch(..)) => false,
        _ => true,
    }
}

/// the abstraction over a "DB" which provides the initial scanning.
#[async_trait::async_trait]
pub(super) trait InitialScan: Sync + Send + 'static {
    async fn do_initial_scan(
        &self,
        region: &Region,
        start_ts: TimeStamp,
        handle: ObserveHandle,
    ) -> Result<Statistics>;
}

#[async_trait::async_trait]
impl<E, RT> InitialScan for InitialDataLoader<E, RT>
where
    E: KvEngine,
    RT: CdcHandle<E> + Sync + 'static,
{
    async fn do_initial_scan(
        &self,
        region: &Region,
        start_ts: TimeStamp,
        handle: ObserveHandle,
    ) -> Result<Statistics> {
        let snap = self.observe_over_with_retry(region, &handle).await?;
        #[cfg(feature = "failpoints")]
        fail::fail_point!("scan_after_get_snapshot");
        self.do_initial_scan(region, handle, start_ts, snap).await
    }
}

#[instrument(skip_all)]
async fn exec_initial_scan(cmd: &ScanCmd, initial_scan: &dyn InitialScan) -> Result<()> {
    let region = &cmd.region;
    let start_ts = cmd.start_ts;
    let begin = Instant::now_coarse();
    let stat = initial_scan
        .do_initial_scan(region, start_ts, cmd.handle.clone())
        .await?;
    info!("initial scanning finished!"; "takes" => ?begin.saturating_elapsed(), "from_ts" => %start_ts, utils::slog_region(region));
    utils::record_cf_stat("lock", &stat.lock);
    utils::record_cf_stat("write", &stat.write);
    utils::record_cf_stat("default", &stat.data);
    Ok(())
}

/// Each registration has its own queue and cache. A lookup finishing after
/// unsubscribe cannot populate the next registration's cache.
struct ScanPreparation<S, R> {
    regions: R,
    meta_cli: MetadataClient<S>,
    observer: BackupStreamObserver,
    scheduler: Scheduler<Task>,
    task: String,
    checkpoint_cache: CheckpointCache,
}

impl<S: MetaStore + 'static, R: RegionInfoProvider + 'static> ScanPreparation<S, R> {
    async fn run(mut self, mut cmds: UnboundedReceiver<(Region, ObserveHandle)>) {
        while let Some((mut region, handle)) = cmds.recv().await {
            metrics::PENDING_INITIAL_SCAN_LEN
                .with_label_values(&["queuing"])
                .dec();
            if !handle.is_observing() {
                continue;
            }
            let checkpoint = self.prepare(&mut region, &handle).await;
            if !handle.is_observing() {
                continue;
            }
            let id = handle.id;
            let op = match checkpoint {
                Ok(Some(start_ts)) => ObserveOp::Start {
                    region,
                    id,
                    start_ts,
                },
                other => ObserveOp::PrepareFailed {
                    region,
                    id,
                    err: other.err().map(Box::new),
                },
            };
            if !try_send!(self.scheduler, Task::ModifyObserve(op)) {
                return;
            }
        }
    }

    async fn prepare(
        &mut self,
        region: &mut Region,
        handle: &ObserveHandle,
    ) -> Result<Option<TimeStamp>> {
        fail::fail_point!("delay_on_start_observe");
        let Some(leader) = self.current_leader(region).await? else {
            return Ok(None);
        };
        *region = leader;
        if !handle.is_observing() || !self.observer.should_register_region(region) {
            return Ok(None);
        }
        fail::fail_point!("try_start_observe0");
        fail::fail_point!("try_start_observe", |_| {
            Err(Error::Other(tikv_util::box_err!("Nature is boring")))
        });
        self.get_last_checkpoint_of(region).await.map(Some)
    }

    #[instrument(skip_all)]
    async fn current_leader(&self, region: &Region) -> Result<Option<Region>> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.regions
            .find_region_by_id(
                region.get_id(),
                Box::new(move |item| {
                    // Endpoint shutdown can drop the scan pool while this callback is queued.
                    let _ = tx.send(item);
                }),
            )
            .map_err(|err| {
                annotate!(
                    err,
                    "failed to send request to region info accessor, server maybe too too too busy. (region id = {})",
                    region.get_id()
                )
            })?;
        let new_region_info = rx
            .await
            .map_err(|err| annotate!(err, "BUG?: unexpected channel message dropped."))?;
        let Some(new_region_info) = new_region_info else {
            metrics::SKIP_RETRY
                .with_label_values(&["region-absent"])
                .inc();
            return Ok(None);
        };
        if new_region_info.role != StateRole::Leader {
            metrics::SKIP_RETRY.with_label_values(&["not-leader"]).inc();
            return Ok(None);
        }
        Ok(Some(new_region_info.region))
    }

    #[instrument(skip_all)]
    async fn get_last_checkpoint_of(&mut self, region: &Region) -> Result<TimeStamp> {
        let task = self.task.as_str();
        fail::fail_point!("get_last_checkpoint_of", |hint| Err(Error::Other(
            tikv_util::box_err!(
                "get_last_checkpoint_of({}, {:?}) failed because {:?}",
                task,
                region,
                hint
            )
        )));
        let cache = &mut self.checkpoint_cache;
        if let Some(ts) = cache.get() {
            metrics::STORE_CHECKPOINT_TS
                .with_label_values(&[task])
                .set(ts.into_inner() as _);
            return Ok(ts);
        }
        let cp = self.meta_cli.get_region_checkpoint(task, region).await?;
        cache.update(cp.ts);
        debug!("got region checkpoint"; "region_id" => %region.get_id(), "checkpoint" => ?cp);
        if matches!(cp.provider, CheckpointProvider::Global) {
            metrics::STORE_CHECKPOINT_TS
                .with_label_values(&[task])
                .set(cp.ts.into_inner() as _);
        }
        Ok(cp.ts)
    }
}

/// Create a pool for doing initial scanning.
pub(super) fn create_scan_pool(num_threads: usize) -> ScanPool {
    tokio::runtime::Builder::new_multi_thread()
        .with_sys_and_custom_hooks(
            move || {
                file_system::set_io_type(file_system::IoType::Replication);
            },
            || {},
        )
        .thread_name(LOG_BACKUP_SCAN_THREAD)
        .enable_time()
        .worker_threads(num_threads)
        .build()
        .unwrap()
}

struct Subscription {
    instance_id: TaskInstanceId,
    prepare: UnboundedSender<(Region, ObserveHandle)>,
}

/// Only Endpoint mutates this state. The scan pool returns messages via its
/// scheduler.
pub(crate) struct RegionSubscriptionHandle<R> {
    pub(super) observer: BackupStreamObserver,
    regions: R,
    pub(super) manager: RegionSubscriptionManager,
    scheduler: Scheduler<Task>,
    runtime: Handle,
    scan_pool: Handle,
    initial_scan: Arc<dyn InitialScan>,
    txn_status_cache: Arc<TxnStatusCache>,
    memory_manager: Arc<MemoryQuota>,
    active: Option<Subscription>,
    failure_count: HashMap<u64, (u64, u8)>,
}

impl<R: RegionInfoProvider + Clone + 'static> RegionSubscriptionHandle<R> {
    pub(super) fn new(
        observer: BackupStreamObserver,
        regions: R,
        manager: RegionSubscriptionManager,
        initial_scan: impl InitialScan,
        scheduler: Scheduler<Task>,
        memory_manager: Arc<MemoryQuota>,
        txn_status_cache: Arc<TxnStatusCache>,
        runtime: Handle,
        scan_pool: Handle,
    ) -> Self {
        Self {
            observer,
            regions,
            manager,
            scheduler,
            runtime,
            scan_pool,
            initial_scan: Arc::new(initial_scan),
            txn_status_cache,
            memory_manager,
            active: None,
            failure_count: Default::default(),
        }
    }

    pub(crate) fn subscribe<S: MetaStore + 'static>(
        &mut self,
        collector: &Arc<CollectorHandle>,
        meta_cli: MetadataClient<S>,
    ) {
        let (prepare, cmds) = unbounded_channel();
        let worker = ScanPreparation {
            regions: self.regions.clone(),
            observer: self.observer.clone(),
            scheduler: self.scheduler.clone(),
            task: collector.task.info.name.clone(),
            meta_cli,
            checkpoint_cache: CheckpointCache::default(),
        };
        self.scan_pool.spawn(worker.run(cmds));
        self.active = Some(Subscription {
            instance_id: collector.instance_id(),
            prepare,
        });
    }

    pub(crate) fn unsubscribe(&mut self) {
        // The only active task has already been removed from the router.
        self.observer.ranges.wl().clear();
        self.manager.subs.clear();
        self.active = None;
        self.failure_count.clear();
    }

    pub(crate) async fn observe_regions_in_range(
        &mut self,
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

    /// Subscribe local leaders through the same handler as role changes.
    async fn initialize_range(&mut self, start_key: Vec<u8>, end_key: Vec<u8>) -> Result<()> {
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
                            tx.send(ObserveOp::BecomeLeader {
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
        while let Some(cmd) = rx.recv().await {
            self.handle(cmd);
        }
        Ok(())
    }

    pub(crate) fn handle(&mut self, op: ObserveOp) {
        match op {
            ObserveOp::BecomeLeader { region } => {
                self.prepare_observe(&region);
                metrics::INITIAL_SCAN_REASON
                    .with_label_values(&["leader-changed"])
                    .inc();
            }
            ObserveOp::Stop { ref region } => {
                self.manager.subs.deregister_region_if(region, |_, _| true);
            }
            ObserveOp::Destroy { ref region } => {
                self.manager.subs.deregister_region_if(region, |old, new| {
                        raftstore::store::util::compare_region_epoch(
                            old.meta.get_region_epoch(),
                            new,
                            true,
                            true,
                            false,
                        )
                        .map_err(|err| warn!("check epoch and stop failed."; utils::slog_region(region), "err" => %err))
                        .is_ok()
                    });
            }
            ObserveOp::RefreshResolver { ref region } => self.refresh_resolver(region),
            ObserveOp::Start {
                region,
                id,
                start_ts,
            } => self.start_observe(region, id, start_ts),
            ObserveOp::PrepareFailed { region, id, err } => {
                if let Some(err) = err {
                    self.retry_observe(&region, id, *err);
                } else {
                    self.manager.subs.take_pending(region.id, id);
                }
            }
            ObserveOp::RetryObserve { region_id, id } => {
                if let Some(region) = self.manager.subs.take_pending(region_id, id) {
                    self.prepare_observe(&region);
                }
            }
            ObserveOp::ScanDone { region, id, result } => {
                self.on_observe_result(region, id, result);
            }
            ObserveOp::ResolveRegions { callback, min_ts } => {
                self.manager.resolve_regions(min_ts, callback)
            }
            ObserveOp::LeadershipChecked {
                regions,
                min_ts,
                callback,
            } => self.manager.leadership_checked(regions, min_ts, callback),
        }
    }

    fn start_observe(&mut self, region: Region, id: ObserveId, start_ts: TimeStamp) {
        // Start only if the reservation is still current. Install the resolver
        // before capture_change can generate live apply events.
        let Some(cmd) =
            self.manager
                .start_observe(region, id, start_ts, self.txn_status_cache.clone())
        else {
            return;
        };
        let init = self.initial_scan.clone();
        let scheduler = self.scheduler.clone();
        let region_id = cmd.region.id;
        self.scan_pool.spawn(root!("exec_initial_scan"; async move {
            metrics::PENDING_INITIAL_SCAN_LEN.with_label_values(&["executing"]).inc();
            let result = exec_initial_scan(&cmd, init.as_ref()).await.map_err(Box::new);
            try_send!(scheduler, Task::ModifyObserve(ObserveOp::ScanDone {
                region: cmd.region, id, result,
            }));
            metrics::PENDING_INITIAL_SCAN_LEN.with_label_values(&["executing"]).dec();
        }; region = region_id, handle = ?id));
    }

    pub(super) fn on_observe_result(
        &mut self,
        region: Region,
        id: ObserveId,
        result: std::result::Result<(), Box<Error>>,
    ) {
        let err = match result {
            Ok(()) => {
                if self.manager.finish_scan(region.id, id) {
                    self.failure_count.remove(&region.id);
                }
                return;
            }
            Err(err) => {
                if !self.manager.subs.set_pending_if(region.id, id) {
                    return;
                }
                if !should_retry(&err) {
                    // A topology update may already have been processed. Recheck
                    // leadership after backoff without charging a transient failure.
                    self.failure_count.remove(&region.id);
                    self.schedule_start_observe(RETRY_AWAIT_BASIC_DURATION, region.id, id);
                    return;
                }
                err
            }
        };
        self.retry_observe(&region, id, *err);
    }

    pub(crate) fn on_high_memory_usage(&mut self, inconsistent_region_id: u64, id: ObserveId) {
        if !self.manager.subs.set_pending_if(inconsistent_region_id, id) {
            return;
        }
        let delay = OOM_BACKOFF_BASE
            + Duration::from_secs(rand::thread_rng().gen_range(0..OOM_BACKOFF_JITTER_SECS));
        info!("log backup triggering high memory usage.";
            "region" => %inconsistent_region_id,
            "mem_usage" => %self.memory_manager.used_ratio(),
            "mem_max" => %self.memory_manager.capacity());
        self.schedule_start_observe(delay, inconsistent_region_id, id);
    }

    fn schedule_start_observe(&self, backoff: Duration, region_id: u64, id: ObserveId) {
        let scheduler = self.scheduler.clone();
        let start = tokio::time::Instant::now();
        debug!("Scheduling subscription."; "region_id" => %region_id, "after" => ?backoff);
        self.runtime.spawn(root!("scheduled_subscription"; async move {
            tokio::time::sleep_until(start + backoff).await;
            try_send!(scheduler, Task::ModifyObserve(ObserveOp::RetryObserve { region_id, id }));
        }));
    }

    fn refresh_resolver(&mut self, region: &Region) {
        if self.manager.subs.try_update_region(region) {
            return;
        }
        self.manager.subs.deregister_region_if(region, |_, _| true);
        if self.prepare_observe(region) {
            metrics::INITIAL_SCAN_REASON
                .with_label_values(&["region-changed"])
                .inc();
        }
    }

    fn prepare_observe(&mut self, region: &Region) -> bool {
        let Some(active) = &self.active else {
            return false;
        };
        // RefreshResolver may arrive for any Region on this store.
        if !self.observer.should_register_region(region) {
            return false;
        }
        let handle = ObserveHandle::new();
        if !self.manager.subs.add_pending_region(region, &handle) {
            return false;
        }
        metrics::PENDING_INITIAL_SCAN_LEN
            .with_label_values(&["queuing"])
            .inc();
        let id = handle.id;
        if active.prepare.send((region.clone(), handle)).is_err() {
            metrics::PENDING_INITIAL_SCAN_LEN
                .with_label_values(&["queuing"])
                .dec();
            self.manager.subs.take_pending(region.id, id);
            warn!("backup stream scan pool stopped"; "region_id"=>region.id);
            return false;
        }
        true
    }

    fn retry_observe(&mut self, region: &Region, id: ObserveId, err: Error) {
        let Some(active) = &self.active else {
            return;
        };
        if !self.manager.subs.is_pending(region.id, id) {
            return;
        }
        // A split reuses the region ID for a different range. Give it a fresh budget.
        let current = region.get_region_epoch().version;
        let (owner, failures) = self.failure_count.entry(region.id).or_insert((current, 0));
        if *owner != current {
            *owner = current;
            *failures = 0;
        }
        *failures += 1;
        let failure_count = *failures;
        info!("retry observe region"; "region" => %region.get_id(), "failure_count" => %failure_count, "err" => %err);
        if failure_count > TRY_START_OBSERVE_MAX_RETRY_TIME {
            self.failure_count.remove(&region.id);
            let err = err.context(format_args!("retry time exceeds for region {}", region.id));
            try_send!(
                self.scheduler,
                Task::FatalError(active.instance_id.clone(), Box::new(err))
            );
            return;
        }
        self.schedule_start_observe(backoff_for_start_observe(failure_count), region.id, id);
        metrics::INITIAL_SCAN_REASON
            .with_label_values(&["retry"])
            .inc();
    }
}

#[cfg(test)]
mod test {
    use std::{
        collections::HashMap,
        sync::{
            Arc, Mutex,
            atomic::{AtomicBool, Ordering},
        },
        time::Duration,
    };

    use encryption::BackupEncryptionManager;
    use kvproto::{
        brpb::{Noop, StorageBackend, StreamBackupTaskInfo},
        metapb::{Region, RegionEpoch},
    };
    use raftstore::{
        RegionInfo,
        coprocessor::{ObserveHandle, RegionInfoCallback, RegionInfoProvider},
    };
    use tikv::{
        config::BackupStreamConfig,
        storage::{Statistics, txn::txn_status_cache::TxnStatusCache},
    };
    use tikv_util::{
        HandyRwLock,
        memory::MemoryQuota,
        worker::{ReceiverWrapper, dummy_scheduler},
    };
    use tokio::sync::mpsc::unbounded_channel;
    use txn_types::TimeStamp;

    use super::{
        InitialScan, OOM_BACKOFF_BASE, OOM_BACKOFF_JITTER_SECS, RegionSubscriptionHandle,
        RegionSubscriptionManager,
    };
    use crate::{
        ObserveOp, Task,
        errors::Error,
        metadata::{MetadataClient, StreamTask, store::SlashEtcStore},
        observer::BackupStreamObserver,
        router::Router,
    };

    struct FuncInitialScan<F>(F)
    where
        F: Fn(&Region, TimeStamp, ObserveHandle) -> crate::errors::Result<Statistics>
            + Sync
            + Send
            + 'static;

    #[async_trait::async_trait]
    impl<F> InitialScan for FuncInitialScan<F>
    where
        F: Fn(&Region, TimeStamp, ObserveHandle) -> crate::errors::Result<Statistics>
            + Sync
            + Send
            + 'static,
    {
        async fn do_initial_scan(
            &self,
            region: &Region,
            start_ts: TimeStamp,
            handle: ObserveHandle,
        ) -> crate::errors::Result<Statistics> {
            (self.0)(region, start_ts, handle)
        }
    }

    #[test]
    fn stop_before_start() {
        let (tx, rx) = std::sync::mpsc::channel();
        let mut suite = Suite::new(FuncInitialScan(move |_, ts, handle| {
            tx.send((ts, handle.id)).unwrap();
            Ok(Statistics::default())
        }));
        suite
            .rt
            .block_on(suite.meta_cli.set_local_task_checkpoint("test", 42))
            .unwrap();
        let region = suite.region(1, 1, 1, b"a", b"b");
        suite.insert_and_start_region(region.clone());
        suite.rt.block_on(tokio::task::yield_now());
        let Task::ModifyObserve(start @ ObserveOp::Start { id, .. }) = suite
            .output
            .recv_timeout(Duration::from_secs(1))
            .unwrap()
            .unwrap()
        else {
            panic!("expected Start");
        };
        suite.run(ObserveOp::Stop {
            region: region.clone(),
        });
        suite.start_region(region);
        suite.run(start);
        suite.wait_initial_scan_all_finish(1);
        let scans: Vec<_> = rx.try_iter().collect();
        assert_eq!(scans.len(), 1);
        assert_eq!(scans[0].0, TimeStamp::new(42));
        assert_ne!(scans[0].1, id);
    }

    #[test]
    fn start_uses_current_region_checkpoint_for_scan_and_resolver() {
        use crate::metadata::{
            keys::{KeyValue, MetaKey},
            store::MetaStore,
        };

        let (tx, rx) = std::sync::mpsc::channel();
        let mut suite = Suite::new(FuncInitialScan(move |r, ts, _| {
            tx.send((r.clone(), ts)).unwrap();
            Ok(Statistics::default())
        }));
        // The Region split between the leadership notification and lookup.
        let leader = suite.region(1, 2, 1, b"a", b"az");
        suite.insert_region(leader.clone());
        let checkpoint = TimeStamp::new(72);
        suite
            .rt
            .block_on(suite.meta_cli.meta_store.set(KeyValue(
                MetaKey::next_bakcup_ts_of_region("test", &leader),
                checkpoint.into_inner().to_be_bytes().to_vec(),
            )))
            .unwrap();
        suite.start_region(suite.region(1, 1, 1, b"a", b"b"));
        suite.rt.block_on(tokio::task::yield_now());
        let Task::ModifyObserve(start @ ObserveOp::Start { .. }) = suite
            .output
            .recv_timeout(Duration::from_secs(1))
            .unwrap()
            .unwrap()
        else {
            panic!("expected Start");
        };
        suite.run(start);
        // Resolve before the scan can run on the paused current-thread runtime.
        let subs = &mut suite.subscriptions.manager.subs;
        let resolved = subs.resolve_with(checkpoint.next(), subs.current_regions());
        assert_eq!(resolved[0].checkpoint, checkpoint);
        suite.wait_initial_scan_all_finish(1);
        assert_eq!(rx.try_recv().unwrap(), (leader, checkpoint));
    }

    #[test]
    fn retry_prepares_a_new_start_ts() {
        let (tx, rx) = std::sync::mpsc::channel();
        let mut suite = Suite::new(FuncInitialScan(move |region, ts, _| {
            tx.send(ts).unwrap();
            if ts.is_zero() {
                return Err(Error::OutOfQuota {
                    region_id: region.id,
                });
            }
            Ok(Statistics::default())
        }));
        suite.insert_and_start_region(suite.region(1, 1, 1, b"a", b"b"));
        suite.sync();
        // A zero start timestamp is never cached. Advance the checkpoint
        // during backoff to distinguish a fresh lookup from replaying Start.
        suite
            .rt
            .block_on(suite.meta_cli.set_local_task_checkpoint("test", 80))
            .unwrap();
        suite.wait_initial_scan_all_finish(1);
        assert_eq!(
            rx.try_iter().collect::<Vec<_>>(),
            [TimeStamp::zero(), TimeStamp::new(80)]
        );
    }

    #[test]
    fn test_backoff_for_start_observe() {
        assert_eq!(
            super::backoff_for_start_observe(0),
            super::RETRY_AWAIT_BASIC_DURATION
        );
        assert_eq!(
            super::backoff_for_start_observe(1),
            super::RETRY_AWAIT_BASIC_DURATION * 2
        );
        assert_eq!(
            super::backoff_for_start_observe(2),
            super::RETRY_AWAIT_BASIC_DURATION * 4
        );
        assert_eq!(
            super::backoff_for_start_observe(3),
            super::RETRY_AWAIT_BASIC_DURATION * 8
        );
        assert_eq!(
            super::backoff_for_start_observe(4),
            super::RETRY_AWAIT_MAX_DURATION
        );
        assert_eq!(
            super::backoff_for_start_observe(5),
            super::RETRY_AWAIT_MAX_DURATION
        );
    }

    struct Suite {
        rt: tokio::runtime::Runtime,
        subscriptions: RegionSubscriptionHandle<RegionMem>,
        output: ReceiverWrapper<Task>,
        events: Vec<ObserveEvent>,
        regions: RegionMem,
        meta_cli: MetadataClient<SlashEtcStore>,
        _tmp: tempfile::TempDir,
    }

    #[derive(Debug, Eq, PartialEq)]
    enum ObserveEvent {
        Start(u64),
        RefreshObs(u64),
        Stop(u64),
        StartResult(u64, bool),
    }

    impl ObserveEvent {
        fn of(op: &ObserveOp) -> Option<Self> {
            match op {
                ObserveOp::BecomeLeader { region, .. } => Some(Self::Start(region.id)),
                ObserveOp::Stop { region } => Some(Self::Stop(region.id)),
                ObserveOp::ScanDone { region, result, .. } => {
                    Some(Self::StartResult(region.id, result.is_ok()))
                }
                ObserveOp::RetryObserve { region_id, .. } => Some(Self::Start(*region_id)),
                ObserveOp::RefreshResolver { region } => Some(Self::RefreshObs(region.id)),

                _ => None,
            }
        }
    }

    #[derive(Clone, Default)]
    struct RegionMem {
        regions: Arc<Mutex<HashMap<u64, RegionInfo>>>,
    }

    impl RegionInfoProvider for RegionMem {
        fn find_region_by_id(
            &self,
            region_id: u64,
            callback: RegionInfoCallback<Option<RegionInfo>>,
        ) -> raftstore::coprocessor::Result<()> {
            let rs = self.regions.lock().unwrap();
            let info = rs.get(&region_id).cloned();
            drop(rs);
            callback(info);
            Ok(())
        }
    }

    impl Suite {
        fn new(init: impl InitialScan) -> Self {
            let task_name = "test";
            let task_start_ts = TimeStamp::zero();
            let pool = tokio::runtime::Builder::new_current_thread()
                .start_paused(true)
                .enable_all()
                .build()
                .unwrap();
            let regions = RegionMem::default();
            let meta_cli = SlashEtcStore::default();
            let meta_cli = MetadataClient::new(meta_cli, 1);
            let (scheduler, output) = dummy_scheduler();
            let memory_manager = Arc::new(MemoryQuota::new(1024));
            let tmp = tempfile::tempdir().unwrap();
            let mut bs_cfg = BackupStreamConfig::default();
            bs_cfg.temp_path = tmp.path().to_string_lossy().into_owned();
            bs_cfg.gcp_v2_enable = true;
            bs_cfg.file_size_limit = tikv_util::config::ReadableSize::mb(1);
            let mut router = Router::new(
                crate::router::Config::from_backup_stream_config(&bs_cfg),
                BackupEncryptionManager::default(),
            );
            let mut task = StreamBackupTaskInfo::new();
            task.set_name(task_name.to_owned());
            task.set_storage({
                let nop = Noop::new();
                let mut backend = StorageBackend::default();
                backend.set_noop(nop);
                backend
            });
            task.set_start_ts(task_start_ts.into_inner());
            let mut task_wrapped = StreamTask::default();
            task_wrapped.info = task;
            pool.block_on(meta_cli.insert_task_with_range(&task_wrapped, &[(b"", b"\xFF\xFF")]))
                .unwrap();
            let registered = pool
                .block_on(router.register_task(
                    task_wrapped,
                    vec![(vec![], vec![0xff, 0xff])],
                    &bs_cfg,
                ))
                .unwrap();
            let (leadership, _) = unbounded_channel();
            let observer = BackupStreamObserver::new(scheduler.clone());
            observer.ranges.wl().add((vec![], vec![0xff, 0xff]));
            let mut subscriptions = RegionSubscriptionHandle::new(
                observer,
                regions.clone(),
                RegionSubscriptionManager::new(leadership),
                init,
                scheduler,
                memory_manager,
                Arc::new(TxnStatusCache::new_for_test()),
                pool.handle().clone(),
                pool.handle().clone(),
            );
            subscriptions.subscribe(&registered.handle, meta_cli.clone());
            Self {
                meta_cli,
                rt: pool,
                events: vec![],
                regions,
                output,
                subscriptions,
                _tmp: tmp,
            }
        }

        fn run(&mut self, op: ObserveOp) {
            let _guard = self.rt.enter();
            if let Some(event) = ObserveEvent::of(&op) {
                self.events.push(event);
            }
            self.subscriptions.handle(op);
        }

        fn insert_and_start_region(&mut self, region: Region) {
            self.insert_region(region.clone());
            self.start_region(region)
        }

        fn start_region(&mut self, region: Region) {
            self.run(ObserveOp::BecomeLeader { region })
        }

        fn insert_region(&self, region: Region) {
            self.regions.regions.lock().unwrap().insert(
                region.id,
                RegionInfo {
                    region,
                    role: raft::StateRole::Leader,
                    buckets: 0,
                },
            );
        }

        fn region(
            &self,
            id: u64,
            version: u64,
            conf_ver: u64,
            start_key: &[u8],
            end_key: &[u8],
        ) -> Region {
            let mut region = Region::default();
            region.set_id(id);
            region.set_region_epoch({
                let mut rp = RegionEpoch::new();
                rp.set_conf_ver(conf_ver);
                rp.set_version(version);
                rp
            });
            region.set_start_key(start_key.to_vec());
            region.set_end_key(end_key.to_vec());
            region
        }

        fn sync(&mut self) {
            loop {
                self.rt.block_on(tokio::task::yield_now());
                let Ok(Some(task)) = self.output.recv_timeout(Duration::from_millis(1)) else {
                    return;
                };
                let Task::ModifyObserve(op) = task else {
                    panic!("unexpected task {task}");
                };
                self.run(op);
            }
        }

        #[track_caller]
        fn wait_initial_scan_all_finish(&mut self, expected_region: usize) {
            for _ in 0..200 {
                self.sync();
                if self.subscriptions.manager.subs.is_ready()
                    && self.subscriptions.manager.subs.current_regions().len() == expected_region
                {
                    return;
                }
                self.advance_ms(16_000);
            }
            panic!(
                "wait initial scan takes too long! events = {:?}",
                self.events
            );
        }

        fn advance_ms(&self, n: u64) {
            self.rt
                .block_on(tokio::time::advance(Duration::from_millis(n)))
        }
    }

    #[test]
    fn test_basic_retry() {
        use ObserveEvent::*;
        let failed = Arc::new(AtomicBool::new(false));
        let mut suite = Suite::new(FuncInitialScan(move |r, _, _| {
            if r.id != 1 || failed.load(Ordering::SeqCst) {
                return Ok(Statistics::default());
            }
            failed.store(true, Ordering::SeqCst);
            Err(Error::OutOfQuota { region_id: r.id })
        }));
        suite.insert_and_start_region(suite.region(1, 1, 1, b"a", b"b"));
        suite.insert_and_start_region(suite.region(2, 1, 1, b"b", b"c"));
        suite.wait_initial_scan_all_finish(2);
        assert_eq!(
            &suite.events,
            &[
                Start(1),
                Start(2),
                StartResult(1, false),
                StartResult(2, true),
                Start(1),
                StartResult(1, true)
            ]
        );
    }

    #[test]
    fn test_on_high_mem() {
        let mut suite = Suite::new(FuncInitialScan(|_, _, _| Ok(Statistics::default())));
        suite.insert_and_start_region(suite.region(1, 1, 1, b"a", b"b"));
        suite.insert_and_start_region(suite.region(2, 1, 1, b"b", b"c"));
        suite.sync();
        let mut rs: Vec<_> = suite
            .subscriptions
            .manager
            .subs
            .current_regions()
            .into_iter()
            .map(|(id, _)| id)
            .collect();
        rs.sort();
        assert_eq!(rs, [1, 2]);
        suite.wait_initial_scan_all_finish(2);
        let id = suite
            .subscriptions
            .manager
            .subs
            .get_subscription_of(1)
            .unwrap()
            .handle
            .id;
        suite.subscriptions.on_high_memory_usage(1, id);
        suite.advance_ms(0);
        assert!(!suite.subscriptions.manager.subs.is_observing(1));
        suite.insert_region(suite.region(1, 1, 2, b"a", b"b"));
        suite.advance_ms(
            (OOM_BACKOFF_BASE + Duration::from_secs(OOM_BACKOFF_JITTER_SECS + 1)).as_millis() as _,
        );
        suite.wait_initial_scan_all_finish(2);
        // A second batch from the old scan can report memory pressure late.
        suite.subscriptions.on_high_memory_usage(1, id);
        let mut rs: Vec<_> = suite
            .subscriptions
            .manager
            .subs
            .current_regions()
            .into_iter()
            .map(|(id, _)| id)
            .collect();
        rs.sort();
        assert_eq!(rs, [1, 2]);

        use ObserveEvent::*;
        assert_eq!(
            &suite.events,
            &[
                Start(1),
                Start(2),
                StartResult(1, true),
                StartResult(2, true),
                Start(1),
                StartResult(1, true),
            ]
        );
    }

    #[test]
    fn test_region_split_inflight() {
        let mut suite = Suite::new(FuncInitialScan(|_, _, _| Ok(Statistics::default())));
        suite.insert_region(suite.region(1, 1, 1, b"a", b"b"));
        // Region split..?
        suite.insert_region(suite.region(1, 2, 1, b"a", b"az"));
        suite.start_region(suite.region(1, 1, 1, b"a", b"b"));
        suite.run(ObserveOp::RefreshResolver {
            region: suite.region(1, 2, 1, b"a", b"az"),
        });
        suite.wait_initial_scan_all_finish(1);
        use ObserveEvent::*;
        assert_eq!(
            &suite.events,
            &[Start(1), RefreshObs(1), StartResult(1, true)]
        );
    }

    #[test]
    fn test_region_split_during_observe_retry_backoff() {
        let mut suite = Suite::new(FuncInitialScan(|region, _, _| {
            if region.get_region_epoch().conf_ver == 1 {
                return Err(Error::Other(tikv_util::box_err!("transient scan failure")));
            }
            Ok(Statistics::default())
        }));
        suite.insert_and_start_region(suite.region(1, 1, 1, b"a", b"b"));
        suite.sync();
        // A split and ChangePeer invalidate the outstanding retry. Only a
        // scan using the new peer configuration can succeed.
        let split = suite.region(1, 2, 1, b"a", b"az");
        suite.insert_region(split.clone());
        suite.run(ObserveOp::RefreshResolver { region: split });
        let split_region = suite.region(1, 2, 2, b"a", b"az");
        suite.run(ObserveOp::RefreshResolver {
            region: split_region.clone(),
        });
        suite.sync();
        suite.insert_region(split_region.clone());
        suite.wait_initial_scan_all_finish(1);
        let sub = suite
            .subscriptions
            .manager
            .subs
            .get_subscription_of(1)
            .unwrap();
        assert_eq!(sub.meta, split_region);
    }

    #[test]
    fn test_unretryable_failure() {
        let mut suite = Suite::new(FuncInitialScan(move |region, _, _| {
            if region.get_region_epoch().get_version() != 2 {
                let mut r2 = region.clone();
                r2.mut_region_epoch().version = 2;
                *r2.mut_end_key() = b"az".to_vec();
                Err(Error::RaftStore(raftstore::Error::EpochNotMatch(
                    "Testing Testing".to_string(),
                    vec![r2],
                )))
            } else {
                Ok(Statistics::default())
            }
        }));
        suite.insert_and_start_region(suite.region(1, 1, 1, b"a", b"b"));
        suite.sync();
        // The region has been updated!
        suite.insert_region(suite.region(1, 2, 1, b"a", b"az"));
        suite.run(ObserveOp::RefreshResolver {
            region: suite.region(1, 2, 1, b"a", b"az"),
        });
        suite.wait_initial_scan_all_finish(1);
        use ObserveEvent::*;
        assert_eq!(
            suite.events,
            [
                Start(1),
                StartResult(1, false),
                RefreshObs(1),
                StartResult(1, true)
            ]
        );
    }

    #[test]
    fn test_always_failure_initial_scan() {
        let start_time = tokio::time::Instant::now();
        let target = start_time + Duration::from_secs(300);
        let init = FuncInitialScan(move |_, _, _| {
            let now = tokio::time::Instant::now();
            if now < target {
                return Err(Error::Other(tikv_util::box_err!(
                    "work in progress now... please wait more {:?}",
                    target - now
                )));
            }
            Ok(Statistics::default())
        });
        let mut suite = Suite::new(init);
        suite.insert_region(suite.region(1, 1, 1, b"a", b"b"));
        suite.start_region(suite.region(1, 1, 1, b"a", b"b"));
        suite.wait_initial_scan_all_finish(1);
        fn consume_many<'a, T: Eq>(mut slice: &'a [T], pat: &[T]) -> (&'a [T], usize) {
            assert!(!pat.is_empty());
            let mut n = 0;
            while slice.starts_with(pat) {
                slice = &slice[pat.len()..];
                n += 1;
            }
            (slice, n)
        }
        let events = suite.events.as_slice();
        use ObserveEvent::*;
        let (rem, count) = consume_many(events, &[Start(1), StartResult(1, false)]);
        assert!(count > 0);
        assert_eq!(rem, [Start(1), StartResult(1, true)]);
    }
}
