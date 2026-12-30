// Copyright 2016 TiKV Project Authors. Licensed under Apache-2.0.

// #[PerformanceCriticalPath]
use std::{
    cell::Cell,
    cmp::{self, Ord, Ordering as CmpOrdering},
    collections::{
        BTreeMap,
        Bound::{Excluded, Unbounded},
    },
    mem,
    ops::{Deref, DerefMut},
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, Instant, SystemTime},
};

use batch_system::{
    BasicMailbox, BatchRouter, BatchSystem, Config as BatchSystemConfig, Fsm, FsmType,
    HandleResult, HandlerBuilder, PollHandler, Priority,
};
use causal_ts::CausalTsProviderImpl;
use collections::{HashMap, HashMapEntry, HashSet};
use concurrency_manager::ConcurrencyManager;
use crossbeam::channel::{TryRecvError, TrySendError};
use engine_traits::{
    CF_LOCK, CF_RAFT, DeleteStrategy, Engines, KvEngine, Mutable, PerfContextKind, RaftEngine,
    RaftLogBatch, Range, WriteBatch, WriteOptions,
};
use fail::fail_point;
use file_system::{IoType, WithIoType};
use futures::{FutureExt, compat::Future01CompatExt};
use health_controller::{
    HealthController,
    types::{InspectFactor, LatencyInspector},
};
use itertools::Itertools;
use keys::{self, data_end_key, data_key, enc_end_key, enc_start_key};
use kvproto::{
    metapb::{self, Region, RegionEpoch},
    pdpb::{self, QueryStats, StoreStats},
    raft_cmdpb::{AdminCmdType, AdminRequest},
    raft_serverpb::{ExtraMessage, ExtraMessageType, PeerState, RaftMessage, RegionLocalState},
    replication_modepb::{ReplicationMode, ReplicationStatus},
};
use pd_client::{Feature, FeatureGate, PdClient};
use protobuf::Message;
use raft::StateRole;
use resource_control::{ResourceGroupManager, channel::unbounded};
use resource_metering::CollectorRegHandle;
use service::service_manager::GrpcServiceManager;
use sst_importer::SstImporter;
use strum::{EnumCount, VariantNames};
use tikv_alloc::trace::TraceEvent;
use tikv_util::{
    Either, GLOBAL_SERVER_READINESS, RingQueue, box_try,
    config::{Tracker, VersionTrack},
    debug, defer, error,
    future::poll_future_notify,
    info, is_zero_duration,
    mpsc::{self, LooseBoundedSender, Receiver},
    set_panic_context, slow_log,
    store::{find_peer, region_on_stores},
    sys::{
        self as sys_util,
        cpu_time::ProcessStat,
        disk::{DiskUsage, get_disk_status},
    },
    thread_name_prefix::{
        APPLY_WORKER_THREAD, CLEANUP_WORKER_THREAD, PURGE_WORKER_THREAD,
        RAFTLOG_FETCH_WORKER_THREAD, RAFTSTORE_THREAD, REFRESH_CONFIG_WORKER_THREAD,
        REGION_WORKER_THREAD, SNAP_GENERATOR_THREAD, STORE_WRITER_THREAD,
    },
    time::{
        Instant as TiInstant, SlowTimer, Timespec, duration_to_sec, get_time, monotonic_raw_now,
    },
    timer::SteadyTimer,
    warn,
    worker::{Builder as WorkerBuilder, LazyWorker, Scheduler, Worker},
    yatp_pool::FuturePool,
};
use time;

use crate::{
    Error, Result, bytes_capacity,
    coprocessor::{CoprocessorHost, RegionChangeEvent, RegionChangeReason},
    store::{
        Callback, CasualMessage, FullCompactController, GlobalReplicationState,
        InspectedRaftMessage, MergeResultKind, PdTask, PeerMsg, PeerTick, RaftCommand,
        SignificantMsg, SnapManager, StoreMsg, StoreTick,
        async_io::{
            read::{ReadRunner, ReadTask},
            write::{StoreWriters, StoreWritersContext, Worker as WriteWorker, WriteMsg},
            write_router::WriteSenders,
        },
        config::Config,
        fsm::{
            ApplyBatchSystem, ApplyNotifier, ApplyPollerBuilder, ApplyRes, ApplyRouter,
            ApplyTaskRes, create_apply_batch_system,
            life::handle_tombstone_message_on_learner,
            metrics::*,
            peer::{
                PeerFsm, PeerFsmDelegate, SenderFsmPair, maybe_destroy_source, new_admin_request,
            },
        },
        local_metrics::{IoType as InspectIoType, RaftMetrics},
        memory::*,
        metrics::*,
        peer_storage,
        ptp::PtpClock,
        transport::Transport,
        util,
        util::{RegionReadProgressRegistry, is_initial_msg},
        worker::{
            AutoSplitController, CleanupRunner, CleanupSstRunner, CleanupSstTask, CleanupTask,
            CompactRunner, CompactTask, ConsistencyCheckRunner, ConsistencyCheckTask,
            DiskCheckRunner, DiskCheckTask, GcSnapshotRunner, GcSnapshotTask, PdRunner,
            RaftlogGcRunner, RaftlogGcTask, ReadDelegate, RefreshConfigRunner, RefreshConfigTask,
            RegionRunner, RegionTask, SNAP_GENERATOR_MAX_POOL_SIZE, SnapGenRunner, SnapGenTask,
            SplitCheckTask,
        },
        worker_metrics::PROCESS_STAT_CPU_USAGE,
    },
};

pub const PENDING_MSG_CAP: usize = 100;
pub const ENTRY_CACHE_EVICT_TICK_DURATION: Duration = Duration::from_secs(1);
pub const MULTI_FILES_SNAPSHOT_FEATURE: Feature = Feature::require(6, 1, 0); // it only makes sense for large region

// Every 30 minutes, check if we can run full compaction. This allows the config
// setting `periodic_full_compact_start_times` to be changed dynamically.
const PERIODIC_FULL_COMPACT_TICK_INTERVAL_DURATION: Duration = Duration::from_secs(30 * 60);
// If periodic full compaction is enabled (`periodic_full_compact_start_times`
// is set), sample load metrics every 10 minutes.
const LOAD_STATS_WINDOW_DURATION: Duration = Duration::from_secs(10 * 60);
// When the store is started, it will take some time for applying pending
// snapshots and delayed raft logs. Before the store is ready, it will report
// `is_busy` to PD, so PD will not schedule operators to the store.
const STORE_CHECK_PENDING_APPLY_DURATION: Duration = Duration::from_secs(5 * 60);
// The minimal percent of region finishing applying pending logs.
// Only when the count of regions which finish applying logs exceed
// the threshold, can the raftstore supply service.
const STORE_CHECK_COMPLETE_APPLY_REGIONS_PERCENT: u64 = 99;
// Keep store-to-peer broadcasts small enough to avoid monopolizing the
// raftstore thread when a store has a large number of regions.
const PEER_BROADCAST_REGION_BATCH_SIZE: usize = 4096;

#[derive(Clone, Copy)]
enum PeerBroadcast {
    StoreUnreachable { store_id: u64 },
    StoreResolved { store_id: u64, group_id: u64 },
    UpdateReplicationMode,
}

impl PeerBroadcast {
    fn to_peer_msg<EK: KvEngine>(self) -> PeerMsg<EK> {
        match self {
            PeerBroadcast::StoreUnreachable { store_id } => {
                PeerMsg::SignificantMsg(Box::new(SignificantMsg::StoreUnreachable { store_id }))
            }
            PeerBroadcast::StoreResolved { store_id, group_id } => {
                PeerMsg::SignificantMsg(Box::new(SignificantMsg::StoreResolved {
                    store_id,
                    group_id,
                }))
            }
            PeerBroadcast::UpdateReplicationMode => PeerMsg::UpdateReplicationMode,
        }
    }

    fn into_store_msg<EK: KvEngine>(self, region_ids: Arc<[u64]>, offset: usize) -> StoreMsg<EK> {
        match self {
            PeerBroadcast::StoreUnreachable { store_id } => StoreMsg::StoreUnreachableBatch {
                store_id,
                region_ids,
                offset,
            },
            PeerBroadcast::StoreResolved { store_id, group_id } => StoreMsg::StoreResolvedBatch {
                store_id,
                group_id,
                region_ids,
                offset,
            },
            PeerBroadcast::UpdateReplicationMode => {
                StoreMsg::UpdateReplicationModeBatch { region_ids, offset }
            }
        }
    }
}

/// A trait that provide the meta information that can be accessed outside
/// of raftstore.
pub trait StoreRegionMeta: Send {
    fn store_id(&self) -> u64;
    fn reader(&self, region_id: u64) -> Option<&ReadDelegate>;
    fn region_read_progress(&self) -> &RegionReadProgressRegistry;
    fn search_region(&self, start_key: &[u8], end_key: &[u8], visitor: impl FnMut(&Region));
}

pub struct StoreMeta {
    pub store_id: Option<u64>,
    /// region_end_key -> region_id
    pub region_ranges: BTreeMap<Vec<u8>, u64>,
    /// region_id -> region
    pub regions: HashMap<u64, Region>,
    /// region_id -> reader
    pub readers: HashMap<u64, ReadDelegate>,
    /// `MsgRequestPreVote`, `MsgRequestVote` or `MsgAppend` messages from newly
    /// split Regions shouldn't be dropped if there is no such Region in this
    /// store now. So the messages are recorded temporarily and will be handled
    /// later.
    pub pending_msgs: RingQueue<RaftMessage>,
    /// The regions with pending snapshots.
    pub pending_snapshot_regions: Vec<Region>,
    /// A marker used to indicate the peer of a Region has received a merge
    /// target message and waits to be destroyed. target_region_id ->
    /// (source_region_id -> merge_target_region)
    pub pending_merge_targets: HashMap<u64, HashMap<u64, metapb::Region>>,
    /// An inverse mapping of `pending_merge_targets` used to let source peer
    /// help target peer to clean up related entry. source_region_id ->
    /// target_region_id
    pub targets_map: HashMap<u64, u64>,
    /// `atomic_snap_regions` and `destroyed_region_for_snap` are used for
    /// making destroy overlapped regions and apply snapshot atomically.
    /// region_id -> wait_destroy_regions_map(source_region_id -> is_ready)
    /// A target peer must wait for all source peer to ready before applying
    /// snapshot.
    pub atomic_snap_regions: HashMap<u64, HashMap<u64, bool>>,
    /// source_region_id -> need_atomic
    /// Used for reminding the source peer to switch to ready in
    /// `atomic_snap_regions`.
    pub destroyed_region_for_snap: HashMap<u64, bool>,
    /// region_id -> `RegionReadProgress`
    pub region_read_progress: RegionReadProgressRegistry,
    /// record sst_file_name -> (sst_smallest_key, sst_largest_key)
    pub damaged_ranges: HashMap<String, (Vec<u8>, Vec<u8>)>,
    /// Record regions are damaged on some corner cases, the relative peer must
    /// be safely removed from the store, such as applying snapshot or
    /// compacting raft logs.
    pub damaged_regions: HashSet<u64>,
    /// Record peers are busy with applying logs
    /// (applied_index <= last_idx - leader_transfer_max_log_lag).
    /// `busy_apply_peers` and `completed_apply_peers_count` are used
    /// to record the accurate count of busy apply peers and peers complete
    /// applying logs
    pub busy_apply_peers: HashSet<u64>,
    /// Record the number of peers done for applying logs.
    /// Without `completed_apply_peers_count`, it's hard to know whether all
    /// peers are ready for applying logs.
    /// If None, it means the store is start from empty, no need to check and
    /// update it anymore.
    pub completed_apply_peers_count: Option<u64>,
}

impl StoreRegionMeta for StoreMeta {
    #[inline]
    fn store_id(&self) -> u64 {
        self.store_id.unwrap()
    }

    #[inline]
    fn search_region(&self, start_key: &[u8], end_key: &[u8], mut visitor: impl FnMut(&Region)) {
        let start_key = data_key(start_key);
        for (_, id) in self
            .region_ranges
            .range((Excluded(start_key), Unbounded::<Vec<u8>>))
        {
            let region = &self.regions[id];
            if end_key.is_empty() || end_key > region.get_start_key() {
                visitor(region);
            } else {
                break;
            }
        }
    }

    #[inline]
    fn region_read_progress(&self) -> &RegionReadProgressRegistry {
        &self.region_read_progress
    }

    #[inline]
    fn reader(&self, region_id: u64) -> Option<&ReadDelegate> {
        self.readers.get(&region_id)
    }
}

impl StoreMeta {
    pub fn new(vote_capacity: usize) -> StoreMeta {
        StoreMeta {
            store_id: None,
            region_ranges: BTreeMap::default(),
            regions: HashMap::default(),
            readers: HashMap::default(),
            pending_msgs: RingQueue::with_capacity(vote_capacity),
            pending_snapshot_regions: Vec::default(),
            pending_merge_targets: HashMap::default(),
            targets_map: HashMap::default(),
            atomic_snap_regions: HashMap::default(),
            destroyed_region_for_snap: HashMap::default(),
            region_read_progress: RegionReadProgressRegistry::new(),
            damaged_ranges: HashMap::default(),
            damaged_regions: HashSet::default(),
            busy_apply_peers: HashSet::default(),
            completed_apply_peers_count: Some(0),
        }
    }

    /// Release a completed source's dependency on a target snapshot.
    pub(super) fn remove_destroyed_region_from_snapshot(
        &mut self,
        region_id: u64,
        merged_by_target: bool,
    ) -> Option<u64> {
        let need_atomic = *self.destroyed_region_for_snap.get(&region_id)?;
        let target_region_id = *self.targets_map.get(&region_id).unwrap();
        let sources = self.atomic_snap_regions.get_mut(&target_region_id).unwrap();
        let is_ready = *sources.get(&region_id).unwrap();
        if need_atomic {
            // Step1 can be queued behind the independent cleanup completion.
            // A false readiness flag guarantees the target has not included
            // this source in its snapshot's destroy_regions. Once ready, the
            // source must finish through the atomic snapshot protocol instead.
            assert!(
                !merged_by_target && !is_ready,
                "[region {}] should destroy with target region atomically",
                region_id,
            );
        }
        sources.remove(&region_id);
        self.destroyed_region_for_snap.remove(&region_id);
        Some(target_region_id)
    }

    #[inline]
    pub fn set_region<EK: KvEngine, ER: RaftEngine>(
        &mut self,
        host: &CoprocessorHost<EK>,
        region: Region,
        peer: &mut crate::store::Peer<EK, ER>,
        reason: RegionChangeReason,
    ) {
        let prev = self.regions.insert(region.get_id(), region.clone());
        if prev.is_none_or(|r| r.get_id() != region.get_id()) {
            // TODO: may not be a good idea to panic when holding a lock.
            panic!("{} region corrupted", peer.tag);
        }
        let reader = self.readers.get_mut(&region.get_id()).unwrap();
        peer.set_region(host, reader, region, reason);
    }

    /// Update damaged ranges and return true if overlap exists.
    ///
    /// Condition:
    /// end_key > file.smallestkey
    /// start_key <= file.largestkey
    pub fn update_overlap_damaged_ranges(&mut self, fname: &str, start: &[u8], end: &[u8]) -> bool {
        // `region_ranges` is promised to have no overlap so just check the first
        // region.
        if let Some((_, id)) = self
            .region_ranges
            .range((Excluded(start.to_owned()), Unbounded::<Vec<u8>>))
            .next()
        {
            let region = &self.regions[id];
            if keys::enc_start_key(region).as_slice() <= end {
                if let HashMapEntry::Vacant(v) = self.damaged_ranges.entry(fname.to_owned()) {
                    v.insert((start.to_owned(), end.to_owned()));
                }
                return true;
            }
        }

        // It's OK to remove the range here before deleting real file.
        let _ = self.damaged_ranges.remove(fname);
        false
    }

    /// Get all region ids overlapping damaged ranges.
    pub fn get_all_damaged_region_ids(&self) -> HashSet<u64> {
        let mut ids = HashSet::default();
        for (_fname, (start, end)) in self.damaged_ranges.iter() {
            for (_, id) in self
                .region_ranges
                .range((Excluded(start.clone()), Unbounded::<Vec<u8>>))
            {
                let region = &self.regions[id];
                if &keys::enc_start_key(region) <= end {
                    ids.insert(*id);
                } else {
                    // `region_ranges` is promised to have no overlap.
                    break;
                }
            }
        }
        if !ids.is_empty() {
            warn!(
                "detected damaged regions overlapping damaged file ranges";
                "id" => ?&ids,
            );
        }
        ids
    }

    fn overlap_damaged_range(&self, start_key: &Vec<u8>, end_key: &Vec<u8>) -> bool {
        for (_fname, (file_start, file_end)) in self.damaged_ranges.iter() {
            if file_end >= start_key && file_start < end_key {
                return true;
            }
        }
        false
    }
}

pub struct RaftRouter<EK, ER>
where
    EK: KvEngine,
    ER: RaftEngine,
{
    pub router: BatchRouter<PeerFsm<EK, ER>, StoreFsm<EK>>,
}

impl<EK, ER> Clone for RaftRouter<EK, ER>
where
    EK: KvEngine,
    ER: RaftEngine,
{
    fn clone(&self) -> Self {
        RaftRouter {
            router: self.router.clone(),
        }
    }
}

impl<EK, ER> Deref for RaftRouter<EK, ER>
where
    EK: KvEngine,
    ER: RaftEngine,
{
    type Target = BatchRouter<PeerFsm<EK, ER>, StoreFsm<EK>>;

    fn deref(&self) -> &BatchRouter<PeerFsm<EK, ER>, StoreFsm<EK>> {
        &self.router
    }
}

impl<EK, ER> ApplyNotifier<EK> for RaftRouter<EK, ER>
where
    EK: KvEngine,
    ER: RaftEngine,
{
    fn notify(&self, apply_res: Vec<ApplyRes<EK::Snapshot>>) {
        for r in apply_res {
            let region_id = r.region_id;
            if let Err(e) = self.router.force_send(
                region_id,
                PeerMsg::ApplyRes(Box::new(ApplyTaskRes::Apply(r))),
            ) {
                error!("failed to send apply result"; "region_id" => region_id, "err" => ?e);
            }
        }
    }
    fn notify_one(&self, region_id: u64, msg: PeerMsg<EK>) {
        if let Err(e) = self.router.force_send(region_id, msg) {
            error!("failed to notify apply msg"; "region_id" => region_id, "err" => ?e);
        }
    }

    fn clone_box(&self) -> Box<dyn ApplyNotifier<EK>> {
        Box::new(self.clone())
    }
}

impl<EK, ER> RaftRouter<EK, ER>
where
    EK: KvEngine,
    ER: RaftEngine,
{
    pub fn send_raft_message(
        &self,
        msg: RaftMessage,
    ) -> std::result::Result<(), TrySendError<RaftMessage>> {
        fail_point!("send_raft_message_full", |_| Err(TrySendError::Full(
            RaftMessage::default()
        )));

        let id = msg.get_region_id();

        let mut heap_size = 0;
        for e in msg.get_message().get_entries() {
            heap_size += bytes_capacity(&e.data) + bytes_capacity(&e.context);
        }
        let peer_msg = PeerMsg::RaftMessage(
            Box::new(InspectedRaftMessage { heap_size, msg }),
            Some(TiInstant::now()),
        );
        let event = TraceEvent::Add(heap_size);
        let send_failed = Cell::new(true);

        MEMTRACE_RAFT_MESSAGES.trace(event);
        defer!(if send_failed.get() {
            MEMTRACE_RAFT_MESSAGES.trace(TraceEvent::Sub(heap_size));
        });

        let store_msg = match self.try_send(id, peer_msg) {
            Either::Left(Ok(())) => {
                fail_point!("memtrace_raft_messages_overflow_check_send");
                send_failed.set(false);
                return Ok(());
            }
            Either::Left(Err(TrySendError::Full(PeerMsg::RaftMessage(im, _)))) => {
                return Err(TrySendError::Full(im.msg));
            }
            Either::Left(Err(TrySendError::Disconnected(PeerMsg::RaftMessage(im, _)))) => {
                return Err(TrySendError::Disconnected(im.msg));
            }
            Either::Right(PeerMsg::RaftMessage(im, _)) => StoreMsg::RaftMessage(im),
            _ => unreachable!(),
        };
        match self.send_control(store_msg) {
            Ok(()) => {
                send_failed.set(false);
                Ok(())
            }
            Err(TrySendError::Full(StoreMsg::RaftMessage(im))) => Err(TrySendError::Full(im.msg)),
            Err(TrySendError::Disconnected(StoreMsg::RaftMessage(im))) => {
                Err(TrySendError::Disconnected(im.msg))
            }
            _ => unreachable!(),
        }
    }

    #[inline]
    pub fn send_raft_command(
        &self,
        cmd: RaftCommand<EK::Snapshot>,
    ) -> std::result::Result<(), TrySendError<RaftCommand<EK::Snapshot>>> {
        let region_id = cmd.request.get_header().get_region_id();
        match self.send(region_id, PeerMsg::RaftCommand(Box::new(cmd))) {
            Ok(()) => Ok(()),
            Err(TrySendError::Full(PeerMsg::RaftCommand(box cmd))) => Err(TrySendError::Full(cmd)),
            Err(TrySendError::Disconnected(PeerMsg::RaftCommand(box cmd))) => {
                Err(TrySendError::Disconnected(cmd))
            }
            _ => unreachable!(),
        }
    }

    fn send_peer_broadcast(&self, msg: PeerBroadcast, region_ids: &[u64]) {
        for region_id in region_ids {
            let _ = self.force_send(*region_id, msg.to_peer_msg());
        }
    }

    fn schedule_peer_broadcast(&self, msg: PeerBroadcast, region_ids: Arc<[u64]>) {
        if region_ids.is_empty() {
            return;
        }
        let _ = self.force_send_control(msg.into_store_msg(region_ids, 0));
    }

    fn report_status_update(&self) {
        self.schedule_peer_broadcast(
            PeerBroadcast::UpdateReplicationMode,
            Arc::from(self.normal_ids()),
        );
    }

    /// Broadcasts resolved result to all regions.
    pub fn report_resolved(&self, store_id: u64, group_id: u64) {
        self.schedule_peer_broadcast(
            PeerBroadcast::StoreResolved { store_id, group_id },
            Arc::from(self.normal_ids()),
        );
    }

    pub fn register(&self, region_id: u64, mailbox: BasicMailbox<PeerFsm<EK, ER>>) {
        self.router.register(region_id, mailbox);
        self.update_trace();
    }

    pub fn register_all(&self, mailboxes: Vec<(u64, BasicMailbox<PeerFsm<EK, ER>>)>) {
        self.router.register_all(mailboxes);
        self.update_trace();
    }

    pub fn close(&self, region_id: u64) {
        self.router.close(region_id);
        self.update_trace();
    }

    fn update_trace(&self) {
        let router_trace = self.router.trace();
        MEMTRACE_RAFT_ROUTER_ALIVE.trace(TraceEvent::Reset(router_trace.alive));
        MEMTRACE_RAFT_ROUTER_LEAK.trace(TraceEvent::Reset(router_trace.leak));
    }
}

#[derive(Default)]
pub struct PeerTickBatch {
    pub ticks: Vec<Box<dyn FnOnce() + Send>>,
    pub wait_duration: Duration,
}

impl PeerTickBatch {
    #[inline]
    pub fn schedule(&mut self, timer: &SteadyTimer) {
        if self.ticks.is_empty() {
            return;
        }
        let peer_ticks = mem::take(&mut self.ticks);
        let f = timer.delay(self.wait_duration).compat().map(move |_| {
            for tick in peer_ticks {
                tick();
            }
        });
        poll_future_notify(f);
    }
}

impl Clone for PeerTickBatch {
    fn clone(&self) -> PeerTickBatch {
        PeerTickBatch {
            ticks: vec![],
            wait_duration: self.wait_duration,
        }
    }
}

const EXTRA_MESSAGE_FULL_LOG_INTERVAL: Duration = Duration::from_secs(1);

#[derive(Clone, Copy, Hash, PartialEq, Eq)]
struct ExtraMessageFullLogKey {
    target_store_id: u64,
    msg_type: ExtraMessageType,
}

struct ExtraMessageFullLogState {
    last_log_time: Instant,
    suppressed_count: u64,
}

#[derive(Default)]
pub struct ExtraMessageFullLogLimiter {
    states: HashMap<ExtraMessageFullLogKey, ExtraMessageFullLogState>,
}

impl ExtraMessageFullLogLimiter {
    pub fn record(&mut self, target_store_id: u64, msg_type: ExtraMessageType) -> Option<u64> {
        self.record_at(target_store_id, msg_type, Instant::now())
    }

    fn record_at(
        &mut self,
        target_store_id: u64,
        msg_type: ExtraMessageType,
        now: Instant,
    ) -> Option<u64> {
        let key = ExtraMessageFullLogKey {
            target_store_id,
            msg_type,
        };
        match self.states.entry(key) {
            HashMapEntry::Vacant(entry) => {
                entry.insert(ExtraMessageFullLogState {
                    last_log_time: now,
                    suppressed_count: 0,
                });
                Some(0)
            }
            HashMapEntry::Occupied(mut entry) => {
                let state = entry.get_mut();
                if now.saturating_duration_since(state.last_log_time)
                    < EXTRA_MESSAGE_FULL_LOG_INTERVAL
                {
                    state.suppressed_count = state.suppressed_count.saturating_add(1);
                    return None;
                }

                let suppressed_count = state.suppressed_count;
                state.last_log_time = now;
                state.suppressed_count = 0;
                Some(suppressed_count)
            }
        }
    }
}

pub struct PollContext<EK, ER, T>
where
    EK: KvEngine,
    ER: RaftEngine,
{
    pub cfg: Config,
    pub(in crate::store) ptp_clock: Option<Arc<PtpClock>>,
    pub store: metapb::Store,
    pub pd_scheduler: Scheduler<PdTask<EK>>,
    pub consistency_check_scheduler: Scheduler<ConsistencyCheckTask<EK::Snapshot>>,
    pub split_check_scheduler: Scheduler<SplitCheckTask<EK>>,
    // handle Compact, CleanupSst task
    pub cleanup_scheduler: Scheduler<CleanupTask>,
    pub raftlog_gc_scheduler: Scheduler<RaftlogGcTask>,
    pub raftlog_fetch_scheduler: Scheduler<ReadTask<EK>>,
    pub region_scheduler: Scheduler<RegionTask>,
    pub disk_check_scheduler: Scheduler<DiskCheckTask>,
    pub apply_router: ApplyRouter<EK>,
    pub router: RaftRouter<EK, ER>,
    pub importer: Arc<SstImporter<EK>>,
    pub store_meta: Arc<Mutex<StoreMeta>>,
    pub feature_gate: FeatureGate,
    /// region_id -> (peer_id, is_splitting)
    /// Used for handling race between splitting and creating new peer.
    /// An uninitialized peer can be replaced to the one from splitting iff they
    /// are exactly the same peer.
    ///
    /// WARNING:
    /// To avoid deadlock, if you want to use `store_meta` and
    /// `pending_create_peers` together, the lock sequence MUST BE:
    /// 1. lock the store_meta.
    /// 2. lock the pending_create_peers.
    pub pending_create_peers: Arc<Mutex<HashMap<u64, (u64, bool)>>>,
    pub raft_metrics: RaftMetrics,
    pub snap_mgr: SnapManager,
    pub coprocessor_host: CoprocessorHost<EK>,
    pub timer: SteadyTimer,
    pub trans: T,
    /// WARNING:
    /// To avoid deadlock, if you want to use `store_meta` and
    /// `global_replication_state` together, the lock sequence MUST BE:
    /// 1. lock the store_meta.
    /// 2. lock the global_replication_state.
    pub global_replication_state: Arc<Mutex<GlobalReplicationState>>,
    pub global_stat: GlobalStoreStat,
    pub store_stat: LocalStoreStat,
    pub engines: Engines<EK, ER>,
    pub pending_count: usize,
    pub ready_count: usize,
    pub has_ready: bool,
    /// current_time from monotonic_raw_now.
    pub current_time: Option<Timespec>,
    /// unsafe_vote_deadline from monotonic_raw_now.
    pub unsafe_vote_deadline: Option<Timespec>,
    pub raft_perf_context: ER::PerfContext,
    pub kv_perf_context: EK::PerfContext,
    pub tick_batch: Vec<PeerTickBatch>,
    /// Disk usage for the store itself.
    pub self_disk_usage: DiskUsage,

    // TODO: how to remove offlined stores?
    /// Disk usage for other stores. The store itself is not included.
    /// Only contains items which is not `DiskUsage::Normal`.
    pub store_disk_usages: HashMap<u64, DiskUsage>,
    pub write_senders: WriteSenders<EK, ER>,
    pub sync_write_worker: Option<WriteWorker<EK, ER, RaftRouter<EK, ER>, T>>,
    pub pending_latency_inspect: Vec<LatencyInspector>,

    pub gc_safe_point: Arc<AtomicU64>,

    pub process_stat: Option<ProcessStat>,
    pub extra_message_full_log_limiter: ExtraMessageFullLogLimiter,

    /// Attributes proposals to noisy groups. `None` without resource control.
    pub resource_manager: Option<Arc<ResourceGroupManager>>,
}

impl<EK, ER, T> PollContext<EK, ER, T>
where
    EK: KvEngine,
    ER: RaftEngine,
{
    #[inline]
    pub fn store_id(&self) -> u64 {
        self.store.get_id()
    }

    pub fn update_ticks_timeout(&mut self) {
        self.tick_batch[PeerTick::Raft as usize].wait_duration = self.cfg.raft_base_tick_interval.0;
        self.tick_batch[PeerTick::RaftLogGc as usize].wait_duration =
            self.cfg.raft_log_gc_tick_interval.0;
        self.tick_batch[PeerTick::EntryCacheEvict as usize].wait_duration =
            ENTRY_CACHE_EVICT_TICK_DURATION;
        self.tick_batch[PeerTick::PdHeartbeat as usize].wait_duration =
            self.cfg.pd_heartbeat_tick_interval.0;
        self.tick_batch[PeerTick::SplitRegionCheck as usize].wait_duration =
            self.cfg.split_region_check_tick_interval.0;
        self.tick_batch[PeerTick::CheckPeerStaleState as usize].wait_duration =
            self.cfg.peer_stale_state_check_interval.0;
        self.tick_batch[PeerTick::CheckMerge as usize].wait_duration =
            self.cfg.merge_check_tick_interval.0;
        self.tick_batch[PeerTick::CheckLeaderLease as usize].wait_duration =
            self.cfg.check_leader_lease_interval.0;
        self.tick_batch[PeerTick::ReactivateMemoryLock as usize].wait_duration =
            self.cfg.reactive_memory_lock_tick_interval.0;
        self.tick_batch[PeerTick::ReportBuckets as usize].wait_duration =
            self.cfg.report_region_buckets_tick_interval.0;
        self.tick_batch[PeerTick::CheckLongUncommitted as usize].wait_duration =
            self.cfg.check_long_uncommitted_interval.0;
        self.tick_batch[PeerTick::CheckPeersAvailability as usize].wait_duration =
            self.cfg.check_peers_availability_interval.0;
        self.tick_batch[PeerTick::RequestSnapshot as usize].wait_duration =
            self.cfg.check_request_snapshot_interval.0;
        // TODO: make it reasonable
        self.tick_batch[PeerTick::RequestVoterReplicatedIndex as usize].wait_duration =
            self.cfg.raft_log_gc_tick_interval.0 * 2;
    }

    // Return None means it has passed unsafe vote period.
    pub fn maybe_in_unsafe_vote_period(&mut self) -> Option<Duration> {
        if self.cfg.allow_unsafe_vote_after_start {
            return None;
        }
        take_unsafe_vote_remain(&mut self.unsafe_vote_deadline, || {
            *self.current_time.get_or_insert_with(monotonic_raw_now)
        })
    }
}

/// Returns the remaining unsafe-vote period, or `None` once the deadline has
/// passed.
///
/// The deadline is one election timeout after the node starts, so it normally
/// passes while the store is running. That is not a backward jump of the
/// monotonic clock, and must not be reported as one:
/// `saturating_duration_since` logs an error whenever its receiver is earlier
/// than its argument.
///
/// Both `deadline` and `now` come from `monotonic_raw_now()`
/// (`CLOCK_MONOTONIC_RAW`), so compare `Timespec` directly rather than wrapping
/// them in `TiInstant::Monotonic`. `now` is evaluated lazily only while a
/// deadline is still set so callers avoid reading the clock or populating a
/// cached batch timestamp after the window has expired.
pub fn take_unsafe_vote_remain(
    deadline: &mut Option<Timespec>,
    now: impl FnOnce() -> Timespec,
) -> Option<Duration> {
    let current_deadline = (*deadline)?;
    let current_time = now();
    if current_deadline > current_time {
        if let Some(remain) = Duration::try_from(current_deadline - current_time)
            .ok()
            .filter(|remain| !remain.is_zero())
        {
            return Some(remain);
        }
    }
    *deadline = None;
    None
}

impl<EK, ER, T: Transport> PollContext<EK, ER, T>
where
    EK: KvEngine,
    ER: RaftEngine,
{
    #[inline]
    fn schedule_store_tick(&self, tick: StoreTick, timeout: Duration) {
        if !is_zero_duration(&timeout) {
            let mb = self.router.control_mailbox();
            let delay = self.timer.delay(timeout).compat().map(move |_| {
                if let Err(e) = mb.force_send(StoreMsg::Tick(tick)) {
                    info!(
                        "failed to schedule store tick, are we shutting down?";
                        "tick" => ?tick,
                        "err" => ?e
                    );
                }
            });
            poll_future_notify(delay);
        }
    }

    pub fn handle_stale_msg(
        &mut self,
        msg: &RaftMessage,
        cur_epoch: RegionEpoch,
        target_region: Option<metapb::Region>,
    ) {
        let region_id = msg.get_region_id();
        let from_peer = msg.get_from_peer();
        let to_peer = msg.get_to_peer();

        info!(
            "raft message is stale, tell to gc";
            "region_id" => region_id,
            "current_region_epoch" => ?cur_epoch,
            "msg_region_epoch" => ?msg.get_region_epoch(),
            "msg_type" => %util::MsgType(msg),
            "to_peer" => ?from_peer
        );

        self.raft_metrics.message_dropped.stale_msg.inc();

        let mut gc_msg = RaftMessage::default();
        gc_msg.set_region_id(region_id);
        gc_msg.set_from_peer(to_peer.clone());
        gc_msg.set_to_peer(from_peer.clone());
        gc_msg.set_region_epoch(cur_epoch);
        if let Some(r) = target_region {
            gc_msg.set_merge_target(r);
        } else {
            gc_msg.set_is_tombstone(true);
        }
        if let Err(e) = self.trans.send(gc_msg) {
            warn!(
                "send gc message failed";
                "err" => ?e,
                "region_id" => region_id,
                "to_peer_id" => ?from_peer.get_id(),
                "to_peer_store_id" => ?from_peer.get_store_id(),
            );
        }
    }
}

struct Store {
    // store id, before start the id is 0.
    id: u64,
    stopped: bool,
    start_time: Option<Timespec>,
    consistency_check_time: HashMap<u64, Instant>,
    store_reachability: HashMap<u64, StoreReachability>,
}

struct StoreReachability {
    last_broadcast: Instant,
    received_message_count: u64,
}

pub struct StoreFsm<EK>
where
    EK: KvEngine,
{
    store: Store,
    receiver: Receiver<StoreMsg<EK>>,
}

impl<EK> StoreFsm<EK>
where
    EK: KvEngine,
{
    pub fn new(cfg: &Config) -> (LooseBoundedSender<StoreMsg<EK>>, Box<StoreFsm<EK>>) {
        let (tx, rx) = mpsc::loose_bounded(cfg.notify_capacity);
        let fsm = Box::new(StoreFsm {
            store: Store {
                id: 0,
                stopped: false,
                start_time: None,
                consistency_check_time: HashMap::default(),
                store_reachability: HashMap::default(),
            },
            receiver: rx,
        });
        (tx, fsm)
    }
}

impl<EK> Fsm for StoreFsm<EK>
where
    EK: KvEngine,
{
    type Message = StoreMsg<EK>;

    const FSM_TYPE: FsmType = FsmType::store;

    #[inline]
    fn is_stopped(&self) -> bool {
        self.store.stopped
    }
}

struct StoreFsmDelegate<'a, EK: KvEngine + 'static, ER: RaftEngine + 'static, T: 'static> {
    fsm: &'a mut StoreFsm<EK>,
    ctx: &'a mut PollContext<EK, ER, T>,
}

impl<EK: KvEngine + 'static, ER: RaftEngine + 'static, T: Transport>
    StoreFsmDelegate<'_, EK, ER, T>
{
    fn on_tick(&mut self, tick: StoreTick) {
        let timer = TiInstant::now_coarse();
        match tick {
            StoreTick::PdStoreHeartbeat => self.on_pd_store_heartbeat_tick(),
            StoreTick::SnapGc => self.on_snap_mgr_gc(),
            StoreTick::CompactLockCf => self.on_compact_lock_cf(),
            StoreTick::CompactCheck => {
                // Disabled: replaced by GC worker auto compaction
                debug!("CompactCheck tick disabled, using GC worker auto compaction instead");
            }
            StoreTick::PeriodicFullCompact => self.on_full_compact_tick(),
            StoreTick::LoadMetricsWindow => self.on_load_metrics_window_tick(),
            StoreTick::ConsistencyCheck => self.on_consistency_check_tick(),
            StoreTick::CleanupImportSst => self.on_cleanup_import_sst_tick(),
            StoreTick::PdReportMinResolvedTs => self.on_pd_report_min_resolved_ts_tick(),
        }
        let elapsed = timer.saturating_elapsed();
        self.ctx
            .raft_metrics
            .event_time
            .get(tick.tag())
            .observe(duration_to_sec(elapsed));
        slow_log!(
            elapsed,
            "[store {}] handle tick {:?}",
            self.fsm.store.id,
            tick
        );
    }

    fn handle_msgs(&mut self, msgs: &mut Vec<StoreMsg<EK>>) {
        let timer = SlowTimer::from_millis(100);
        let count = msgs.len();
        let mut region_ids = None;
        #[allow(const_evaluatable_unchecked)]
        let mut distribution = [0; StoreMsg::<EK>::COUNT];

        for m in msgs.drain(..) {
            distribution[m.discriminant()] += 1;
            match m {
                StoreMsg::Tick(tick) => self.on_tick(tick),
                StoreMsg::RaftMessage(msg) => {
                    if !self.ctx.coprocessor_host.on_raft_message(&msg.msg) {
                        continue;
                    }
                    if let Err(e) = self.on_raft_message(msg) {
                        if matches!(&e, Error::RegionNotRegistered { .. }) {
                            // This may happen in normal cases when add-peer runs slowly
                            // occasionally after a region split. Avoid printing error
                            // log here, which may confuse users.
                            info!("handle raft message failed";
                                "err" => ?e,
                                "store_id" => self.fsm.store.id,
                            );
                        } else {
                            error!(?e;
                                "handle raft message failed";
                                "store_id" => self.fsm.store.id,
                            );
                        }
                    }
                }
                StoreMsg::CompactedEvent(event) => self.on_compaction_finished(event),
                StoreMsg::ClearRegionSizeInRange { start_key, end_key } => {
                    self.clear_region_size_in_range(&start_key, &end_key)
                }
                StoreMsg::StoreUnreachable { store_id } => {
                    self.on_store_unreachable(store_id, &mut region_ids);
                }
                StoreMsg::Start { store } => self.start(store),
                StoreMsg::UpdateReplicationMode(status) => self.on_update_replication_mode(status),
                #[cfg(any(test, feature = "testexport"))]
                StoreMsg::Validate(f) => f(&self.ctx.cfg),
                StoreMsg::LatencyInspect {
                    factor,
                    send_time,
                    mut inspector,
                } => {
                    match factor {
                        InspectFactor::RaftDisk => {
                            inspector.record_store_wait(send_time.saturating_elapsed());
                            inspector.record_store_commit(
                                self.ctx
                                    .raft_metrics
                                    .health_stats
                                    .avg(InspectIoType::Network),
                            );
                            // Reset the health_stats and wait it to be refreshed in the next tick.
                            self.ctx.raft_metrics.health_stats.reset();
                            self.ctx.pending_latency_inspect.push(inspector);
                        }
                        InspectFactor::KvDisk => {
                            // Send LatencyInspector to disk_check_scheduler to inspect latency.
                            if let Err(e) = self
                                .ctx
                                .disk_check_scheduler
                                .schedule(DiskCheckTask::InspectLatency { inspector })
                            {
                                warn!(
                                    "Failed to schedule disk check task";
                                    "error" => ?e,
                                    "store_id" => self.fsm.store.id
                                );
                            }
                        }
                        _ => unimplemented!(),
                    }
                }
                StoreMsg::UnsafeRecoveryReport(report) => self.store_heartbeat_pd(Some(report)),
                StoreMsg::UnsafeRecoveryCreatePeer { syncer, create } => {
                    self.on_unsafe_recovery_create_peer(create);
                    drop(syncer);
                }
                StoreMsg::GcSnapshotFinish => self.register_snap_mgr_gc_tick(),
                StoreMsg::AwakenRegions {
                    abnormal_stores,
                    region_ids,
                } => {
                    self.on_wake_up_regions(abnormal_stores, region_ids);
                }
                StoreMsg::StoreUnreachableBatch {
                    store_id,
                    region_ids,
                    offset,
                } => self.on_peer_broadcast(
                    PeerBroadcast::StoreUnreachable { store_id },
                    region_ids,
                    offset,
                ),
                StoreMsg::StoreResolvedBatch {
                    store_id,
                    group_id,
                    region_ids,
                    offset,
                } => self.on_peer_broadcast(
                    PeerBroadcast::StoreResolved { store_id, group_id },
                    region_ids,
                    offset,
                ),
                StoreMsg::UpdateReplicationModeBatch { region_ids, offset } => {
                    self.on_peer_broadcast(PeerBroadcast::UpdateReplicationMode, region_ids, offset)
                }
            }
        }
        slow_log!(
            T timer,
            "[store {}] handle {} store messages {:?}",
            self.fsm.store.id,
            count,
            StoreMsg::<EK>::VARIANTS.iter().zip(distribution).filter(|(_, c)| *c > 0).format(", "),
        );
        self.ctx
            .raft_metrics
            .event_time
            .store_msg
            .observe(timer.saturating_elapsed().as_secs_f64());
    }

    fn start(&mut self, store: metapb::Store) {
        if self.fsm.store.start_time.is_some() {
            panic!(
                "[store {}] unable to start again with meta {:?}",
                self.fsm.store.id, store
            );
        }
        self.fsm.store.id = store.get_id();
        self.fsm.store.start_time = Some(get_time());
        self.register_cleanup_import_sst_tick();
        self.register_full_compact_tick();
        self.register_load_metrics_window_tick();
        self.register_pd_store_heartbeat_tick();
        self.register_pd_report_min_resolved_ts_tick();
        self.register_compact_lock_cf_tick();
        self.register_snap_mgr_gc_tick();
        self.register_consistency_check_tick();
    }
}

pub struct RaftPoller<EK: KvEngine + 'static, ER: RaftEngine + 'static, T: 'static> {
    tag: String,
    store_msg_buf: Vec<StoreMsg<EK>>,
    peer_msg_buf: Vec<PeerMsg<EK>>,
    timer: TiInstant,
    poll_ctx: PollContext<EK, ER, T>,
    messages_per_tick: usize,
    cfg_tracker: Tracker<Config>,
    trace_event: TraceEvent,
    last_flush_time: TiInstant,
    need_flush_events: bool,
    /// This poller's pool. Without it a demoted FSM reschedules forever.
    priority: Priority,

    // previous metrics count
    previous_append: u64,
    previous_message: u64,
    previous_snapshot: u64,
}

impl<EK: KvEngine, ER: RaftEngine, T: Transport> RaftPoller<EK, ER, T> {
    fn flush_events(&mut self) {
        self.flush_ticks();
        self.poll_ctx.raft_metrics.maybe_flush();
        self.poll_ctx.store_stat.flush();

        MEMTRACE_PEERS.trace(mem::take(&mut self.trace_event));
    }

    fn flush_ticks(&mut self) {
        for t in PeerTick::get_all_ticks() {
            let idx = *t as usize;
            self.poll_ctx.tick_batch[idx].schedule(&self.poll_ctx.timer);
        }
    }
}

impl<EK: KvEngine, ER: RaftEngine, T: Transport> PollHandler<PeerFsm<EK, ER>, StoreFsm<EK>>
    for RaftPoller<EK, ER, T>
{
    fn begin<F>(&mut self, _batch_size: usize, update_cfg: F)
    where
        for<'a> F: FnOnce(&'a BatchSystemConfig),
    {
        fail_point!("begin_raft_poller");
        self.previous_append = self.poll_ctx.raft_metrics.ready.append.get();
        self.previous_message = self.poll_ctx.raft_metrics.ready.message.get();
        self.previous_snapshot = self.poll_ctx.raft_metrics.ready.snapshot.get();
        self.poll_ctx.pending_count = 0;
        self.poll_ctx.ready_count = 0;
        self.poll_ctx.has_ready = false;
        self.poll_ctx.self_disk_usage = get_disk_status(self.poll_ctx.store.get_id());
        self.timer = TiInstant::now();
        // update config
        if let Some(incoming) = self.cfg_tracker.any_new() {
            match Ord::cmp(
                &incoming.messages_per_tick,
                &self.poll_ctx.cfg.messages_per_tick,
            ) {
                CmpOrdering::Greater => {
                    self.store_msg_buf.reserve(incoming.messages_per_tick);
                    self.peer_msg_buf.reserve(incoming.messages_per_tick);
                    self.messages_per_tick = incoming.messages_per_tick;
                }
                CmpOrdering::Less => {
                    self.store_msg_buf.shrink_to(incoming.messages_per_tick);
                    self.peer_msg_buf.shrink_to(incoming.messages_per_tick);
                    self.messages_per_tick = incoming.messages_per_tick;
                }
                _ => {}
            }
            self.poll_ctx
                .snap_mgr
                .set_max_per_file_size(incoming.max_snapshot_file_raw_size.0);
            self.poll_ctx.cfg = incoming.clone();
            self.poll_ctx.raft_metrics.waterfall_metrics = self.poll_ctx.cfg.waterfall_metrics;
            self.poll_ctx.update_ticks_timeout();
            update_cfg(&incoming.store_batch_system);
        }
        // update store writers if necessary
        self.poll_ctx.write_senders.refresh();
    }

    fn handle_control(&mut self, store: &mut StoreFsm<EK>) -> Option<usize> {
        let mut expected_msg_count = None;
        while self.store_msg_buf.len() < self.messages_per_tick {
            match store.receiver.try_recv() {
                Ok(msg) => self.store_msg_buf.push(msg),
                Err(TryRecvError::Empty) => {
                    expected_msg_count = Some(0);
                    break;
                }
                Err(TryRecvError::Disconnected) => {
                    store.store.stopped = true;
                    expected_msg_count = Some(0);
                    break;
                }
            }
        }
        let mut delegate = StoreFsmDelegate {
            fsm: store,
            ctx: &mut self.poll_ctx,
        };
        delegate.handle_msgs(&mut self.store_msg_buf);
        expected_msg_count
    }

    fn handle_normal(
        &mut self,
        peer: &mut impl DerefMut<Target = PeerFsm<EK, ER>>,
    ) -> HandleResult {
        let _guard = set_panic_context! {
            "region_id" => peer.region_id(),
            "peer_id" => peer.peer_id(),
        };
        let mut handle_result = HandleResult::KeepProcessing;

        fail_point!(
            "pause_on_peer_collect_message",
            peer.peer_id() == 1,
            |_| unreachable!()
        );

        fail_point!(
            "on_peer_collect_message_2",
            peer.peer_id() == 2,
            |_| unreachable!()
        );

        // Test hook: park *only* on the round whose pending Raft tick is about to start
        // an election, so a test can let a follower campaign on its own timer and still
        // control which messages that single round handles together.
        fail_point!(
            "pause_before_collect_peer_msg_on_election",
            (self.poll_ctx.store_id() == 2 || self.poll_ctx.store_id() == 3)
                && peer.region_id() == 1
                && peer.peer.raft_group.raft.state == StateRole::Follower
                && peer.peer.raft_group.raft.election_elapsed + 1
                    >= peer.peer.raft_group.raft.randomized_election_timeout(),
            |_| panic!("should not use return")
        );

        peer.refresh_noisy_priority(
            self.poll_ctx.resource_manager.as_ref(),
            self.poll_ctx.cfg.enable_noisy_tenant_demotion,
        );

        while self.peer_msg_buf.len() < self.messages_per_tick {
            match peer.receiver.try_recv() {
                // TODO: we may need a way to optimize the message copy.
                Ok(msg) => {
                    fail_point!(
                        "pause_on_peer_destroy_res",
                        peer.peer_id() == 1
                            && matches!(msg, PeerMsg::ApplyRes(box ApplyTaskRes::Destroy { .. })),
                        |_| unreachable!()
                    );
                    self.peer_msg_buf.push(msg);
                }
                Err(TryRecvError::Empty) => {
                    handle_result = HandleResult::stop_at(0, false);
                    break;
                }
                Err(TryRecvError::Disconnected) => {
                    peer.stop();
                    handle_result = HandleResult::stop_at(0, false);
                    break;
                }
            }
        }

        if !self.peer_msg_buf.is_empty() {
            // Thread-local and auto-flushed, like the other per-poller counters.
            let msgs = self.peer_msg_buf.len() as u64;
            match self.priority {
                Priority::Normal => STORE_POOL_MSGS.normal.inc_by(msgs),
                Priority::Low => STORE_POOL_MSGS.low.inc_by(msgs),
            }
        }

        let mut delegate = PeerFsmDelegate::new(peer, &mut self.poll_ctx);
        delegate.handle_msgs(&mut self.peer_msg_buf);
        // No readiness is generated and using sync write, skipping calling ready and
        // release early.
        if !delegate.collect_ready() && self.poll_ctx.sync_write_worker.is_some() {
            if let HandleResult::StopAt { skip_end, .. } = &mut handle_result {
                *skip_end = true;
            }
        }

        handle_result
    }

    fn light_end(&mut self, peers: &mut [Option<impl DerefMut<Target = PeerFsm<EK, ER>>>]) {
        for peer in peers.iter_mut().flatten() {
            peer.update_memory_trace(&mut self.trace_event);
        }

        if let Some(write_worker) = &mut self.poll_ctx.sync_write_worker {
            if self.poll_ctx.trans.need_flush() && !write_worker.is_empty() {
                self.poll_ctx.trans.flush();
            }

            self.flush_events();
        } else {
            let now = TiInstant::now();

            if self.poll_ctx.trans.need_flush() {
                self.poll_ctx.trans.flush();
            }

            if now.saturating_duration_since(self.last_flush_time) >= Duration::from_millis(1) {
                self.last_flush_time = now;
                self.need_flush_events = false;
                self.flush_events();
            } else {
                self.need_flush_events = true;
            }
        }
    }

    fn end(&mut self, peers: &mut [Option<impl DerefMut<Target = PeerFsm<EK, ER>>>]) {
        if self.poll_ctx.has_ready {
            // Only enable the fail point when the store id is equal to 3, which is
            // the id of slow store in tests.
            fail_point!("on_raft_ready", self.poll_ctx.store_id() == 3, |_| {});
        }
        let mut latency_inspect = std::mem::take(&mut self.poll_ctx.pending_latency_inspect);
        let mut dur = self.timer.saturating_elapsed();

        for inspector in &mut latency_inspect {
            inspector.record_store_process(dur);
        }
        let write_begin = TiInstant::now();
        if let Some(write_worker) = &mut self.poll_ctx.sync_write_worker {
            if self.poll_ctx.has_ready {
                write_worker.write_to_db(false);

                for mut inspector in latency_inspect {
                    inspector.record_store_write(write_begin.saturating_elapsed());
                    inspector.finish();
                }

                for peer in peers.iter_mut().flatten() {
                    PeerFsmDelegate::new(peer, &mut self.poll_ctx).post_raft_ready_append();
                }
            } else {
                for inspector in latency_inspect {
                    inspector.finish();
                }
            }
        } else {
            // Use the valid size of async-ios for generating `writer_id` when the local
            // senders haven't been updated by `poller.begin().
            let writer_id = rand::random::<usize>()
                % std::cmp::min(
                    self.poll_ctx.cfg.store_io_pool_size,
                    self.poll_ctx.write_senders.size(),
                );
            if let Err(err) = self.poll_ctx.write_senders[writer_id].try_send(
                WriteMsg::LatencyInspect {
                    send_time: write_begin,
                    inspector: latency_inspect,
                },
                None,
            ) {
                warn!("send latency inspecting to write workers failed"; "err" => ?err);
            }
        }
        dur = self.timer.saturating_elapsed();
        if self.poll_ctx.has_ready {
            if !self.poll_ctx.store_stat.is_busy {
                let election_timeout = Duration::from_millis(
                    self.poll_ctx.cfg.raft_base_tick_interval.as_millis()
                        * self.poll_ctx.cfg.raft_election_timeout_ticks as u64,
                );
                if dur >= election_timeout {
                    self.poll_ctx.store_stat.is_busy = true;
                }
            }

            slow_log!(
                dur,
                "{} handle {} pending peers include {} ready, {} entries, {} messages and {} \
                 snapshots",
                self.tag,
                self.poll_ctx.pending_count,
                self.poll_ctx.ready_count,
                self.poll_ctx
                    .raft_metrics
                    .ready
                    .append
                    .get()
                    .saturating_sub(self.previous_append),
                self.poll_ctx
                    .raft_metrics
                    .ready
                    .message
                    .get()
                    .saturating_sub(self.previous_message),
                self.poll_ctx
                    .raft_metrics
                    .ready
                    .snapshot
                    .get()
                    .saturating_sub(self.previous_snapshot),
            );
        }

        self.poll_ctx.current_time = None;
        self.poll_ctx
            .raft_metrics
            .process_ready
            .observe(duration_to_sec(dur));
    }

    fn pause(&mut self) {
        if self.poll_ctx.sync_write_worker.is_some() {
            if self.poll_ctx.trans.need_flush() {
                self.poll_ctx.trans.flush();
            }
        } else {
            if self.poll_ctx.trans.need_flush() {
                self.poll_ctx.trans.flush();
            }
            if self.need_flush_events {
                self.last_flush_time = TiInstant::now();
                self.need_flush_events = false;
                self.flush_events();
            }
        }
    }

    fn get_priority(&self) -> Priority {
        self.priority
    }
}

pub struct RaftPollerBuilder<EK: KvEngine, ER: RaftEngine, T> {
    pub cfg: Arc<VersionTrack<Config>>,
    ptp_clock: Option<Arc<PtpClock>>,
    pub store: metapb::Store,
    pd_scheduler: Scheduler<PdTask<EK>>,
    consistency_check_scheduler: Scheduler<ConsistencyCheckTask<EK::Snapshot>>,
    split_check_scheduler: Scheduler<SplitCheckTask<EK>>,
    cleanup_scheduler: Scheduler<CleanupTask>,
    raftlog_gc_scheduler: Scheduler<RaftlogGcTask>,
    raftlog_fetch_scheduler: Scheduler<ReadTask<EK>>,
    pub snap_gen_scheduler: Scheduler<SnapGenTask<EK::Snapshot>>,
    disk_check_scheduler: Scheduler<DiskCheckTask>,
    pub region_scheduler: Scheduler<RegionTask>,
    apply_router: ApplyRouter<EK>,
    pub router: RaftRouter<EK, ER>,
    pub importer: Arc<SstImporter<EK>>,
    pub store_meta: Arc<Mutex<StoreMeta>>,
    pub pending_create_peers: Arc<Mutex<HashMap<u64, (u64, bool)>>>,
    snap_mgr: SnapManager,
    pub coprocessor_host: CoprocessorHost<EK>,
    trans: T,
    global_stat: GlobalStoreStat,
    pub engines: Engines<EK, ER>,
    global_replication_state: Arc<Mutex<GlobalReplicationState>>,
    feature_gate: FeatureGate,
    write_senders: WriteSenders<EK, ER>,
    node_start_time: Timespec, // monotonic_raw_now
    gc_safe_point: Arc<AtomicU64>,
    // These timestamps feed fail-fast's recent real disk-progress vetoes for
    // raft and kv respectively.
    pub(crate) last_raft_append_success_at_millis: Arc<AtomicU64>,
    pub(crate) last_kv_sync_success_at_millis: Arc<AtomicU64>,
    resource_manager: Option<Arc<ResourceGroupManager>>,
}

impl<EK: KvEngine, ER: RaftEngine, T> RaftPollerBuilder<EK, ER, T> {
    /// Initialize this store. It scans the db engine, loads all regions
    /// and their peers from it, and schedules snapshot worker if necessary.
    /// WARN: This store should not be used before initialized.
    fn init(&mut self) -> Result<Vec<SenderFsmPair<EK, ER>>> {
        // Scan region meta to get saved regions.
        let start_key = keys::REGION_META_MIN_KEY;
        let end_key = keys::REGION_META_MAX_KEY;
        let kv_engine = self.engines.kv.clone();
        let store_id = self.store.get_id();
        let mut total_count = 0;
        let mut tombstone_count = 0;
        let mut applying_count = 0;
        let mut region_peers = vec![];

        let t = TiInstant::now();
        let mut kv_wb = self.engines.kv.write_batch();
        let mut raft_wb = self.engines.raft.log_batch(4 * 1024);
        let mut applying_regions = vec![];
        let mut merging_count = 0;
        let mut meta = self.store_meta.lock().unwrap();
        let mut replication_state = self.global_replication_state.lock().unwrap();
        let mut raft_metrics = RaftMetrics::new(false);
        kv_engine.scan(CF_RAFT, start_key, end_key, false, |key, value| {
            let (region_id, suffix) = box_try!(keys::decode_region_meta_key(key));
            if suffix != keys::REGION_STATE_SUFFIX {
                return Ok(true);
            }

            total_count += 1;

            let mut local_state = RegionLocalState::default();
            local_state.merge_from_bytes(value)?;

            let region = local_state.get_region();
            if local_state.get_state() == PeerState::Tombstone {
                tombstone_count += 1;
                debug!("region is tombstone"; "region" => ?region, "store_id" => store_id);
                self.clear_stale_meta(&mut kv_wb, &mut raft_wb, &local_state);
                return Ok(true);
            }
            if local_state.get_state() == PeerState::Applying {
                // in case of restart happen when we just write region state to Applying,
                // but not write raft_local_state to raft rocksdb in time.
                box_try!(peer_storage::recover_from_applying_state(
                    &self.engines,
                    &mut raft_wb,
                    region_id
                ));
                applying_count += 1;
                applying_regions.push(region.clone());
                return Ok(true);
            }

            let (tx, mut peer) = box_try!(PeerFsm::create(
                store_id,
                &self.cfg.value(),
                self.region_scheduler.clone(),
                self.raftlog_fetch_scheduler.clone(),
                self.engines.clone(),
                region,
                local_state.get_state() == PeerState::Unavailable,
                &raft_metrics,
            ));
            peer.peer.init_replication_mode(&mut replication_state);
            if local_state.get_state() == PeerState::Merging {
                info!("region is merging"; "region" => ?region, "store_id" => store_id);
                merging_count += 1;
                peer.set_pending_merge_state(local_state.get_merge_state().to_owned());
            }
            meta.region_ranges.insert(enc_end_key(region), region_id);
            meta.regions.insert(region_id, region.clone());
            meta.region_read_progress
                .insert(region_id, peer.peer.read_progress.clone());
            // No need to check duplicated here, because we use region id as the key
            // in DB.
            region_peers.push((tx, peer));
            self.coprocessor_host.on_region_changed(
                region,
                RegionChangeEvent::Create,
                StateRole::Follower,
            );
            Ok(true)
        })?;

        if !kv_wb.is_empty() {
            kv_wb.write().unwrap();
            self.engines.kv.sync_wal().unwrap();
        }
        if !raft_wb.is_empty() {
            self.engines.raft.consume(&mut raft_wb, true).unwrap();
        }

        // schedule applying snapshot after raft writebatch were written.
        for region in applying_regions {
            info!("region is applying snapshot"; "region" => ?region, "store_id" => store_id);
            let (tx, mut peer) = PeerFsm::create(
                store_id,
                &self.cfg.value(),
                self.region_scheduler.clone(),
                self.raftlog_fetch_scheduler.clone(),
                self.engines.clone(),
                &region,
                false,
                &raft_metrics,
            )?;
            peer.peer.init_replication_mode(&mut replication_state);
            peer.schedule_applying_snapshot();
            meta.region_ranges
                .insert(enc_end_key(&region), region.get_id());
            meta.region_read_progress
                .insert(region.get_id(), peer.peer.read_progress.clone());
            meta.regions.insert(region.get_id(), region);
            region_peers.push((tx, peer));
        }
        raft_metrics.maybe_flush();

        info!(
            "start store";
            "store_id" => store_id,
            "region_count" => total_count,
            "tombstone_count" => tombstone_count,
            "applying_count" =>  applying_count,
            "merge_count" => merging_count,
            "takes" => ?t.saturating_elapsed(),
        );

        self.clear_stale_data(&meta)?;

        Ok(region_peers)
    }

    fn clear_stale_meta(
        &self,
        kv_wb: &mut EK::WriteBatch,
        raft_wb: &mut ER::LogBatch,
        origin_state: &RegionLocalState,
    ) {
        let rid = origin_state.get_region().get_id();
        let raft_state = match self.engines.raft.get_raft_state(rid).unwrap() {
            // it has been cleaned up.
            None => return,
            Some(value) => value,
        };
        peer_storage::clear_meta(&self.engines, kv_wb, raft_wb, rid, 0, &raft_state).unwrap();
        let key = keys::region_state_key(rid);
        kv_wb.put_msg_cf(CF_RAFT, &key, origin_state).unwrap();
    }

    /// `clear_stale_data` clean up all possible garbage data.
    fn clear_stale_data(&self, meta: &StoreMeta) -> Result<()> {
        let t = TiInstant::now();

        let mut ranges = Vec::new();
        let mut last_start_key = keys::data_key(b"");
        for region_id in meta.region_ranges.values() {
            let region = &meta.regions[region_id];
            let start_key = keys::enc_start_key(region);
            ranges.push((last_start_key, start_key));
            last_start_key = keys::enc_end_key(region);
        }
        ranges.push((last_start_key, keys::DATA_MAX_KEY.to_vec()));
        let ranges: Vec<_> = ranges
            .iter()
            .map(|(start, end)| Range::new(start, end))
            .collect();

        self.engines.kv.delete_ranges_cfs(
            &WriteOptions::default(),
            DeleteStrategy::DeleteFiles,
            &ranges,
        )?;

        info!(
            "cleans up garbage data";
            "store_id" => self.store.get_id(),
            "garbage_range_count" => ranges.len(),
            "takes" => ?t.saturating_elapsed()
        );

        Ok(())
    }
}

impl<EK, ER, T> HandlerBuilder<PeerFsm<EK, ER>, StoreFsm<EK>> for RaftPollerBuilder<EK, ER, T>
where
    EK: KvEngine + 'static,
    ER: RaftEngine + 'static,
    T: Transport + 'static,
{
    type Handler = RaftPoller<EK, ER, T>;

    fn build(&mut self, priority: Priority) -> RaftPoller<EK, ER, T> {
        let sync_write_worker = if self.write_senders.is_empty() {
            let (_, rx) = unbounded(None);
            Some(WriteWorker::new(
                self.store.get_id(),
                "sync-writer".to_string(),
                self.engines.raft.clone(),
                Some(self.engines.kv.clone()),
                rx,
                self.router.clone(),
                self.trans.clone(),
                &self.cfg,
                self.last_raft_append_success_at_millis.clone(),
                self.last_kv_sync_success_at_millis.clone(),
            ))
        } else {
            None
        };
        let election_timeout = self.cfg.value().raft_base_tick_interval.0
            * if self.cfg.value().raft_min_election_timeout_ticks != 0 {
                self.cfg.value().raft_min_election_timeout_ticks as u32
            } else {
                self.cfg.value().raft_election_timeout_ticks as u32
            };
        let unsafe_vote_deadline =
            Some(self.node_start_time + time::Duration::try_from(election_timeout).unwrap());
        let mut ctx = PollContext {
            ptp_clock: self.ptp_clock.clone(),
            cfg: self.cfg.value().clone(),
            store: self.store.clone(),
            pd_scheduler: self.pd_scheduler.clone(),
            consistency_check_scheduler: self.consistency_check_scheduler.clone(),
            disk_check_scheduler: self.disk_check_scheduler.clone(),
            split_check_scheduler: self.split_check_scheduler.clone(),
            region_scheduler: self.region_scheduler.clone(),
            apply_router: self.apply_router.clone(),
            router: self.router.clone(),
            cleanup_scheduler: self.cleanup_scheduler.clone(),
            raftlog_fetch_scheduler: self.raftlog_fetch_scheduler.clone(),
            raftlog_gc_scheduler: self.raftlog_gc_scheduler.clone(),
            importer: self.importer.clone(),
            store_meta: self.store_meta.clone(),
            pending_create_peers: self.pending_create_peers.clone(),
            raft_metrics: RaftMetrics::new(self.cfg.value().waterfall_metrics),
            snap_mgr: self.snap_mgr.clone(),
            coprocessor_host: self.coprocessor_host.clone(),
            timer: SteadyTimer::default(),
            trans: self.trans.clone(),
            global_replication_state: self.global_replication_state.clone(),
            global_stat: self.global_stat.clone(),
            store_stat: self.global_stat.local(),
            engines: self.engines.clone(),
            pending_count: 0,
            ready_count: 0,
            has_ready: false,
            current_time: None,
            unsafe_vote_deadline,
            raft_perf_context: ER::get_perf_context(
                self.cfg.value().perf_level,
                PerfContextKind::RaftstoreStore,
            ),
            kv_perf_context: EK::get_perf_context(
                self.cfg.value().perf_level,
                PerfContextKind::RaftstoreStore,
            ),
            tick_batch: vec![PeerTickBatch::default(); PeerTick::VARIANT_COUNT],
            feature_gate: self.feature_gate.clone(),
            self_disk_usage: DiskUsage::Normal,
            store_disk_usages: Default::default(),
            write_senders: self.write_senders.clone(),
            sync_write_worker,
            pending_latency_inspect: vec![],
            gc_safe_point: self.gc_safe_point.clone(),
            process_stat: None,
            extra_message_full_log_limiter: ExtraMessageFullLogLimiter::default(),
            resource_manager: self.resource_manager.clone(),
        };
        ctx.update_ticks_timeout();
        let tag = format!("[store {}]", ctx.store.get_id());
        RaftPoller {
            tag: tag.clone(),
            store_msg_buf: Vec::with_capacity(ctx.cfg.messages_per_tick),
            peer_msg_buf: Vec::with_capacity(ctx.cfg.messages_per_tick),
            timer: TiInstant::now(),
            messages_per_tick: ctx.cfg.messages_per_tick,
            poll_ctx: ctx,
            cfg_tracker: self.cfg.clone().tracker(tag),
            trace_event: TraceEvent::default(),
            last_flush_time: TiInstant::now(),
            need_flush_events: false,
            previous_append: 0,
            previous_message: 0,
            previous_snapshot: 0,
            priority,
        }
    }
}

impl<EK, ER, T> Clone for RaftPollerBuilder<EK, ER, T>
where
    EK: KvEngine,
    ER: RaftEngine,
    T: Clone,
{
    fn clone(&self) -> Self {
        RaftPollerBuilder {
            ptp_clock: self.ptp_clock.clone(),
            cfg: self.cfg.clone(),
            store: self.store.clone(),
            pd_scheduler: self.pd_scheduler.clone(),
            consistency_check_scheduler: self.consistency_check_scheduler.clone(),
            split_check_scheduler: self.split_check_scheduler.clone(),
            cleanup_scheduler: self.cleanup_scheduler.clone(),
            raftlog_gc_scheduler: self.raftlog_gc_scheduler.clone(),
            raftlog_fetch_scheduler: self.raftlog_fetch_scheduler.clone(),
            snap_gen_scheduler: self.snap_gen_scheduler.clone(),
            disk_check_scheduler: self.disk_check_scheduler.clone(),
            region_scheduler: self.region_scheduler.clone(),
            apply_router: self.apply_router.clone(),
            router: self.router.clone(),
            importer: self.importer.clone(),
            store_meta: self.store_meta.clone(),
            pending_create_peers: self.pending_create_peers.clone(),
            snap_mgr: self.snap_mgr.clone(),
            coprocessor_host: self.coprocessor_host.clone(),
            trans: self.trans.clone(),
            global_stat: self.global_stat.clone(),
            engines: self.engines.clone(),
            global_replication_state: self.global_replication_state.clone(),
            feature_gate: self.feature_gate.clone(),
            write_senders: self.write_senders.clone(),
            node_start_time: self.node_start_time,
            gc_safe_point: self.gc_safe_point.clone(),
            last_raft_append_success_at_millis: self.last_raft_append_success_at_millis.clone(),
            last_kv_sync_success_at_millis: self.last_kv_sync_success_at_millis.clone(),
            resource_manager: self.resource_manager.clone(),
        }
    }
}

struct Workers<EK: KvEngine> {
    pd_worker: LazyWorker<PdTask<EK>>,
    background_worker: Worker,
    fail_fast_check_worker: Worker,

    // Both of cleanup tasks and region tasks get their own workers, instead of reusing
    // background_workers. This is because the underlying compact_range call is a
    // blocking operation, which can take an extensive amount of time.
    cleanup_worker: Worker,
    // The worker dedicated to handling snapshot generation tasks.
    snap_gen_worker: Worker,
    region_worker: Worker,
    // Used for calling `manual_purge` if the specific engine implementation requires it
    // (`need_manual_purge`).
    purge_worker: Option<Worker>,

    raftlog_fetch_worker: Worker,

    coprocessor_host: CoprocessorHost<EK>,

    refresh_config_worker: LazyWorker<RefreshConfigTask>,

    on_stop_hooks: Vec<Box<dyn FnOnce() + Send>>,
}

pub struct RaftBatchSystem<EK: KvEngine, ER: RaftEngine> {
    system: BatchSystem<PeerFsm<EK, ER>, StoreFsm<EK>>,
    apply_router: ApplyRouter<EK>,
    apply_system: ApplyBatchSystem<EK>,
    router: RaftRouter<EK, ER>,
    workers: Option<Workers<EK>>,
    store_writers: StoreWriters<EK, ER>,
    node_start_time: Timespec, // monotonic_raw_now
    resource_manager: Option<Arc<ResourceGroupManager>>,
}

impl<EK: KvEngine, ER: RaftEngine> RaftBatchSystem<EK, ER> {
    pub fn router(&self) -> RaftRouter<EK, ER> {
        self.router.clone()
    }

    pub fn apply_router(&self) -> ApplyRouter<EK> {
        self.apply_router.clone()
    }

    pub fn refresh_config_scheduler(&mut self) -> Scheduler<RefreshConfigTask> {
        assert!(self.workers.is_some());
        self.workers
            .as_ref()
            .unwrap()
            .refresh_config_worker
            .scheduler()
    }

    pub fn pd_scheduler(&self) -> Scheduler<PdTask<EK>> {
        assert!(self.workers.is_some());
        self.workers.as_ref().unwrap().pd_worker.scheduler()
    }

    // TODO: reduce arguments
    pub fn spawn<T: Transport + 'static, C: PdClient + 'static>(
        &mut self,
        meta: metapb::Store,
        cfg: Arc<VersionTrack<Config>>,
        engines: Engines<EK, ER>,
        trans: T,
        pd_client: Arc<C>,
        mgr: SnapManager,
        pd_worker: LazyWorker<PdTask<EK>>,
        store_meta: Arc<Mutex<StoreMeta>>,
        coprocessor_host: CoprocessorHost<EK>,
        importer: Arc<SstImporter<EK>>,
        split_check_scheduler: Scheduler<SplitCheckTask<EK>>,
        background_worker: Worker,
        auto_split_controller: AutoSplitController,
        global_replication_state: Arc<Mutex<GlobalReplicationState>>,
        concurrency_manager: ConcurrencyManager,
        collector_reg_handle: CollectorRegHandle,
        health_controller: HealthController,
        causal_ts_provider: Option<Arc<CausalTsProviderImpl>>, // used for rawkv apiv2
        mut disk_check_runner: DiskCheckRunner,
        grpc_service_mgr: GrpcServiceManager,
        gc_safe_point: Arc<AtomicU64>,
    ) -> Result<()> {
        assert!(self.workers.is_none());
        // TODO: we can get cluster meta regularly too later.
        let purge_worker = if engines.raft.need_manual_purge()
            && !cfg.value().raft_engine_purge_interval.0.is_zero()
        {
            let worker = Worker::new(PURGE_WORKER_THREAD);
            let raft_clone = engines.raft.clone();
            let router_clone = self.router();
            worker.spawn_interval_task(cfg.value().raft_engine_purge_interval.0, move || {
                let _guard = WithIoType::new(IoType::RewriteLog);
                match raft_clone.manual_purge() {
                    Ok(regions) => {
                        for region_id in regions {
                            let _ = router_clone.send(
                                region_id,
                                PeerMsg::CasualMessage(Box::new(
                                    CasualMessage::ForceCompactRaftLogs,
                                )),
                            );
                        }
                    }
                    Err(e) => {
                        warn!("purge expired files"; "err" => %e);
                    }
                };
            });
            Some(worker)
        } else {
            None
        };
        let bgworker_remote = background_worker.remote();
        let last_raft_append_success_at_millis = Arc::new(AtomicU64::new(0));
        let last_kv_sync_success_at_millis = Arc::new(AtomicU64::new(0));
        let snap_gen_worker = WorkerBuilder::new(SNAP_GENERATOR_THREAD)
            .thread_count(cfg.value().snap_generator_pool_size)
            .thread_count_limits(1, SNAP_GENERATOR_MAX_POOL_SIZE)
            .create();
        let mut workers = Workers {
            pd_worker,
            background_worker,
            fail_fast_check_worker: WorkerBuilder::new("fail-fast-check")
                .thread_count(1)
                .create(),
            cleanup_worker: Worker::new(CLEANUP_WORKER_THREAD),
            snap_gen_worker,
            region_worker: Worker::new(REGION_WORKER_THREAD),
            purge_worker,
            raftlog_fetch_worker: Worker::new(RAFTLOG_FETCH_WORKER_THREAD),
            coprocessor_host: coprocessor_host.clone(),
            refresh_config_worker: LazyWorker::new(REFRESH_CONFIG_WORKER_THREAD),
            on_stop_hooks: vec![],
        };
        // Ideally, we should not stop split_check_scheduler when Workers stop, since
        // Workers do not own it. But, no body owns it, it is shared. And, since the
        // split check worker internally runs a infinite loop, it will not stop
        // when shutting down the threadpool, causing the reference to the kv
        // engine inside the scheduler to be dangle, so that the kv engine never
        // closes until the process exits. If we want to restart engines in the same
        // process, e.g. in a test that requires restarting the engines, we need to stop
        // the scheduler first.
        let split_check_scheduler_clone = split_check_scheduler.clone();
        workers.on_stop_hooks.push(Box::new(move || {
            split_check_scheduler_clone.stop();
        }));
        mgr.init()?;

        let snap_gen_runner = SnapGenRunner::new(
            engines.kv.clone(),
            mgr.clone(),
            self.router(),
            Some(Arc::clone(&pd_client)),
            workers.snap_gen_worker.pool(), // Reuse the worker's FuturePool
        );

        let region_runner = RegionRunner::new(
            engines.clone(),
            store_meta.clone(),
            mgr.clone(),
            cfg.clone(),
            workers.coprocessor_host.clone(),
            self.router(),
        );
        let snap_generator_pool = workers.snap_gen_worker.pool();
        let snap_gen_scheduler: Scheduler<SnapGenTask<<EK as KvEngine>::Snapshot>> = workers
            .snap_gen_worker
            .start(SNAP_GENERATOR_THREAD, snap_gen_runner);
        let region_scheduler = workers
            .region_worker
            .start_with_timer(REGION_WORKER_THREAD, region_runner);
        // Same as split_check_scheduler, region worker also runs a infinite
        // loop, that will not stop when shutting down the threadpool, causing the
        // reference to the kv engine inside the scheduler to be dangle. So we need
        // to stop the scheduler before shutting down the threadpool.
        let region_scheduler_clone = region_scheduler.clone();
        workers.on_stop_hooks.push(Box::new(move || {
            region_scheduler_clone.stop();
        }));
        let raftlog_gc_runner = RaftlogGcRunner::new(
            engines.clone(),
            cfg.value().raft_log_compact_sync_interval.0,
        );
        let raftlog_gc_scheduler = workers
            .background_worker
            .start_with_timer("raft-gc-worker", raftlog_gc_runner);
        // Same as split_check_scheduler, raftlog_gc_scheduler also runs a infinite
        // loop, that will not stop when shutting down the threadpool, causing the
        // reference to the raft engine inside the scheduler to be dangle. So we need
        // to stop the scheduler before shutting down the threadpool.
        let raftlog_gc_scheduler_clone = raftlog_gc_scheduler.clone();
        workers.on_stop_hooks.push(Box::new(move || {
            raftlog_gc_scheduler_clone.stop();
        }));

        let raftlog_fetch_scheduler = workers.raftlog_fetch_worker.start(
            RAFTLOG_FETCH_WORKER_THREAD,
            ReadRunner::new(self.router.clone(), engines.raft.clone()),
        );

        let compact_runner = CompactRunner::new(engines.kv.clone(), bgworker_remote);
        let cleanup_sst_runner = CleanupSstRunner::new(Arc::clone(&importer));
        let gc_snapshot_runner = GcSnapshotRunner::new(
            meta.get_id(),
            self.router.clone(), // RaftRouter
            mgr.clone(),
        );
        let cleanup_runner =
            CleanupRunner::new(compact_runner, cleanup_sst_runner, gc_snapshot_runner);
        let cleanup_scheduler: Scheduler<CleanupTask> = workers
            .cleanup_worker
            .start(CLEANUP_WORKER_THREAD, cleanup_runner);
        let consistency_check_runner =
            ConsistencyCheckRunner::<EK, _>::new(self.router.clone(), coprocessor_host.clone());
        let consistency_check_scheduler = workers
            .background_worker
            .start("consistency-check", consistency_check_runner);
        // The scheduler dedicated to health checking the KvEngine disk when it's using
        // a separate disk from RaftEngine.
        disk_check_runner.bind_background_worker(workers.background_worker.clone());
        let disk_check_scheduler = workers
            .background_worker
            .start("disk-check-worker", disk_check_runner);

        let separated_raft_mount_path =
            sys_util::path_in_diff_mount_point(engines.kv.path(), engines.raft.get_engine_path());
        let fail_fast_monitor = crate::store::FailFastMonitor::new(
            cfg.clone(),
            health_controller.clone(),
            PathBuf::from(engines.raft.get_engine_path()),
            separated_raft_mount_path.then(|| PathBuf::from(engines.kv.path())),
            workers.fail_fast_check_worker.clone(),
            last_raft_append_success_at_millis.clone(),
            last_kv_sync_success_at_millis.clone(),
        )?;
        workers.on_stop_hooks.push(Box::new(move || {
            fail_fast_monitor.stop();
        }));

        self.store_writers.spawn(
            meta.get_id(),
            engines.raft.clone(),
            Some(engines.kv.clone()),
            &self.router,
            &trans,
            &cfg,
            last_raft_append_success_at_millis.clone(),
            last_kv_sync_success_at_millis.clone(),
        )?;

        let ptp_clock = PtpClock::start(&cfg.value(), &mut workers.on_stop_hooks);
        let mut builder = RaftPollerBuilder {
            ptp_clock,
            cfg,
            store: meta,
            engines,
            router: self.router.clone(),
            split_check_scheduler,
            region_scheduler,
            snap_gen_scheduler,
            disk_check_scheduler,
            pd_scheduler: workers.pd_worker.scheduler(),
            consistency_check_scheduler,
            cleanup_scheduler,
            raftlog_gc_scheduler,
            raftlog_fetch_scheduler,
            apply_router: self.apply_router.clone(),
            trans,
            coprocessor_host,
            importer,
            snap_mgr: mgr.clone(),
            global_replication_state,
            global_stat: GlobalStoreStat::default(),
            store_meta,
            pending_create_peers: Arc::new(Mutex::new(HashMap::default())),
            feature_gate: pd_client.feature_gate().clone(),
            write_senders: self.store_writers.senders(),
            last_raft_append_success_at_millis,
            last_kv_sync_success_at_millis,
            node_start_time: self.node_start_time,
            gc_safe_point,
            resource_manager: self.resource_manager.clone(),
        };
        let region_peers = builder.init()?;
        self.start_system::<T, C>(
            workers,
            region_peers,
            builder,
            auto_split_controller,
            concurrency_manager,
            mgr,
            pd_client,
            collector_reg_handle,
            health_controller,
            causal_ts_provider,
            snap_generator_pool,
            grpc_service_mgr,
        )?;
        Ok(())
    }

    fn start_system<T: Transport + 'static, C: PdClient + 'static>(
        &mut self,
        mut workers: Workers<EK>,
        region_peers: Vec<SenderFsmPair<EK, ER>>,
        builder: RaftPollerBuilder<EK, ER, T>,
        auto_split_controller: AutoSplitController,
        concurrency_manager: ConcurrencyManager,
        snap_mgr: SnapManager,
        pd_client: Arc<C>,
        collector_reg_handle: CollectorRegHandle,
        health_controller: HealthController,
        causal_ts_provider: Option<Arc<CausalTsProviderImpl>>, // used for rawkv apiv2
        snap_generator_pool: FuturePool,
        grpc_service_mgr: GrpcServiceManager,
    ) -> Result<()> {
        let cfg = builder.cfg.value().clone();
        let store = builder.store.clone();

        let apply_poller_builder = ApplyPollerBuilder::<EK>::new(
            &builder,
            Box::new(self.router.clone()),
            self.apply_router.clone(),
        );
        self.apply_system
            .schedule_all(region_peers.iter().map(|pair| pair.1.get_peer()));

        {
            let mut meta = builder.store_meta.lock().unwrap();
            for (_, peer_fsm) in &region_peers {
                let peer = peer_fsm.get_peer();
                meta.readers
                    .insert(peer_fsm.region_id(), ReadDelegate::from_peer(peer));
            }
        }

        let router = Mutex::new(self.router.clone());
        pd_client.handle_reconnect(move || {
            router
                .lock()
                .unwrap()
                .broadcast_normal(|| PeerMsg::HeartbeatPd);
        });

        let (raft_builder, apply_builder) = (builder.clone(), apply_poller_builder.clone());

        let tag = format!("{}-{}", RAFTSTORE_THREAD, store.get_id());
        let coprocessor_host = builder.coprocessor_host.clone();
        // The nice value is per thread, so it has to be set by every raftstore
        // poller itself rather than by the thread starting the system.
        self.system.set_thread_priority(sys_util::HIGH_PRI);
        self.system.spawn(tag, builder);
        let mut mailboxes = Vec::with_capacity(region_peers.len());
        let mut address = Vec::with_capacity(region_peers.len());
        for (tx, fsm) in region_peers {
            address.push(fsm.region_id());
            mailboxes.push((
                fsm.region_id(),
                BasicMailbox::new(tx, fsm, self.router.state_cnt().clone()),
            ));
        }
        self.router.register_all(mailboxes);

        // Make sure Msg::Start is the first message each FSM received.
        for addr in address {
            self.router.force_send(addr, PeerMsg::Start).unwrap();
        }
        self.router
            .send_control(StoreMsg::Start {
                store: store.clone(),
            })
            .unwrap();

        self.apply_system
            .spawn(APPLY_WORKER_THREAD.to_owned(), apply_poller_builder);

        let refresh_config_runner = RefreshConfigRunner::new(
            StoreWritersContext {
                store_id: store.get_id(),
                notifier: self.router.clone(),
                raft_engine: raft_builder.engines.raft.clone(),
                kv_engine: Some(raft_builder.engines.kv.clone()),
                transfer: raft_builder.trans.clone(),
                cfg: raft_builder.cfg.clone(),
                last_raft_append_success_at_millis: raft_builder
                    .last_raft_append_success_at_millis
                    .clone(),
                last_kv_sync_success_at_millis: raft_builder.last_kv_sync_success_at_millis.clone(),
            },
            self.store_writers.clone(),
            self.apply_router.router.clone(),
            self.router.router.clone(),
            self.apply_system.build_pool_state(apply_builder),
            self.system.build_pool_state(raft_builder),
            snap_generator_pool,
        );
        assert!(workers.refresh_config_worker.start(refresh_config_runner));

        let pd_runner = PdRunner::new(
            &cfg,
            store.get_id(),
            Arc::clone(&pd_client),
            self.router.clone(),
            workers.pd_worker.scheduler(),
            auto_split_controller,
            concurrency_manager,
            snap_mgr,
            workers.pd_worker.remote(),
            collector_reg_handle,
            health_controller,
            coprocessor_host,
            causal_ts_provider,
            grpc_service_mgr,
            Arc::new(AtomicBool::new(false)),
        );
        assert!(workers.pd_worker.start(pd_runner));

        self.workers = Some(workers);
        Ok(())
    }

    pub fn shutdown(&mut self) {
        if self.workers.is_none() {
            return;
        }
        let mut workers = self.workers.take().unwrap();
        for hook in workers.on_stop_hooks.drain(..) {
            hook();
        }
        // Wait all workers finish.
        workers.pd_worker.stop();

        self.apply_system.shutdown();
        MEMTRACE_APPLY_ROUTER_ALIVE.trace(TraceEvent::Reset(0));
        MEMTRACE_APPLY_ROUTER_LEAK.trace(TraceEvent::Reset(0));

        fail_point!("after_shutdown_apply");

        self.system.shutdown();
        self.store_writers.shutdown();
        MEMTRACE_RAFT_ROUTER_ALIVE.trace(TraceEvent::Reset(0));
        MEMTRACE_RAFT_ROUTER_LEAK.trace(TraceEvent::Reset(0));

        workers.coprocessor_host.shutdown();
        workers.cleanup_worker.stop();
        workers.region_worker.stop();
        workers.background_worker.stop();
        workers.fail_fast_check_worker.stop();
        if let Some(w) = workers.purge_worker {
            w.stop();
        }
        workers.refresh_config_worker.stop();
        workers.raftlog_fetch_worker.stop();
    }
}

pub fn create_raft_batch_system<EK: KvEngine, ER: RaftEngine>(
    cfg: &Config,
    resource_manager: &Option<Arc<ResourceGroupManager>>,
) -> (RaftRouter<EK, ER>, RaftBatchSystem<EK, ER>) {
    let (store_tx, store_fsm) = StoreFsm::new(cfg);
    let (apply_router, apply_system) = create_apply_batch_system(
        cfg,
        resource_manager
            .as_ref()
            .map(|m| m.derive_controller(APPLY_WORKER_THREAD.to_owned(), false)),
    );
    let (router, system) = batch_system::create_system(
        &cfg.store_batch_system,
        store_tx,
        store_fsm,
        None, // Do not do priority scheduling for store batch system
    );
    let raft_router = RaftRouter { router };
    let system = RaftBatchSystem {
        system,
        workers: None,
        apply_router,
        apply_system,
        router: raft_router.clone(),
        store_writers: StoreWriters::new(
            resource_manager
                .as_ref()
                .map(|m| m.derive_controller(STORE_WRITER_THREAD.to_owned(), false)),
        ),
        node_start_time: monotonic_raw_now(),
        resource_manager: resource_manager.clone(),
    };
    (raft_router, system)
}

#[derive(Debug, PartialEq)]
enum CheckMsgStatus {
    // The message is the first message to an existing peer.
    FirstRequest,
    // The message can be dropped silently
    DropMsg,
    // Try to create the peer
    NewPeer,
    // Try to create the peer which is the first one of this region on local store.
    NewPeerFirst,
}

impl<EK: KvEngine, ER: RaftEngine, T: Transport> StoreFsmDelegate<'_, EK, ER, T> {
    /// Checks if the message is targeting a stale peer.
    fn check_msg(&mut self, msg: &RaftMessage) -> Result<CheckMsgStatus> {
        let region_id = msg.get_region_id();
        let from_epoch = msg.get_region_epoch();
        let from_store_id = msg.get_from_peer().get_store_id();
        let to_peer_id = msg.get_to_peer().get_id();

        // Check if the target peer is tombstone.
        let state_key = keys::region_state_key(region_id);
        let timer = self.ctx.raft_metrics.io_read_store_check_msg.start_timer();
        let local_state: RegionLocalState =
            match self.ctx.engines.kv.get_msg_cf(CF_RAFT, &state_key)? {
                Some(state) => {
                    drop(timer);
                    state
                }
                None => return Ok(CheckMsgStatus::NewPeerFirst),
            };

        if local_state.get_state() != PeerState::Tombstone {
            // Maybe split, but not registered yet.
            if !util::is_first_message(msg.get_message()) {
                self.ctx
                    .raft_metrics
                    .message_dropped
                    .region_nonexistent
                    .inc();
                return Err(Error::RegionNotRegistered {
                    region_id,
                    local_state,
                });
            }
            info!(
                "region doesn't exist yet, wait for it to be split";
                "region_id" => region_id,
                "to_peer_id" => msg.get_to_peer().get_id(),
            );
            return Ok(CheckMsgStatus::FirstRequest);
        }
        debug!(
            "region is in tombstone state";
            "region_id" => region_id,
            "region_local_state" => ?local_state,
        );
        let region = local_state.get_region();
        let region_epoch = region.get_region_epoch();
        if local_state.has_merge_state() {
            info!(
                "merged peer receives a stale message";
                "region_id" => region_id,
                "current_region_epoch" => ?region_epoch,
                "msg_type" => %util::MsgType(msg),
            );

            let merge_target = if let Some(peer) = find_peer(region, from_store_id) {
                // Maybe the target is promoted from learner to voter, but the follower
                // doesn't know it. So we only compare peer id.
                if peer.get_id() < msg.get_from_peer().get_id() {
                    panic!(
                        "peer id increased after region is merged, message peer id {}, local peer id {}, region {:?}",
                        msg.get_from_peer().get_id(),
                        peer.get_id(),
                        region
                    );
                }
                // Let stale peer decides whether it should wait for merging or just remove
                // itself.
                Some(local_state.get_merge_state().get_target().to_owned())
            } else {
                // If a peer is isolated before prepare_merge and conf remove, it should just
                // remove itself.
                None
            };
            self.ctx
                .handle_stale_msg(msg, region_epoch.clone(), merge_target);
            return Ok(CheckMsgStatus::DropMsg);
        }
        // The region in this peer is already destroyed
        if util::is_epoch_stale(from_epoch, region_epoch) {
            self.ctx
                .raft_metrics
                .message_dropped
                .region_tombstone_peer
                .inc();
            info!(
                "tombstone peer receives a stale message";
                "region_id" => region_id,
                "from_region_epoch" => ?from_epoch,
                "current_region_epoch" => ?region_epoch,
                "msg_type" => %util::MsgType(msg),
            );
            if find_peer(region, from_store_id).is_none() {
                self.ctx.handle_stale_msg(msg, region_epoch.clone(), None);
            } else {
                let mut need_gc_msg = util::is_vote_msg(msg.get_message());
                if msg.has_extra_msg() {
                    // A learner can't vote so it sends the check-stale-peer msg to others to find
                    // out whether it is removed due to conf change or merge.
                    need_gc_msg |=
                        msg.get_extra_msg().get_type() == ExtraMessageType::MsgCheckStalePeer;
                    // For backward compatibility
                    need_gc_msg |=
                        msg.get_extra_msg().get_type() == ExtraMessageType::MsgRegionWakeUp;
                }
                if need_gc_msg {
                    let mut send_msg = RaftMessage::default();
                    send_msg.set_region_id(region_id);
                    send_msg.set_from_peer(msg.get_to_peer().clone());
                    send_msg.set_to_peer(msg.get_from_peer().clone());
                    send_msg.set_region_epoch(region_epoch.clone());
                    let extra_msg = send_msg.mut_extra_msg();
                    extra_msg.set_type(ExtraMessageType::MsgCheckStalePeerResponse);
                    extra_msg.set_check_peers(region.get_peers().into());
                    if let Err(e) = self.ctx.trans.send(send_msg) {
                        warn!(
                            "send check stale peer response message failed";
                            "err" => ?e,
                            "region_id" => region_id,
                        );
                    }
                }
            }

            return Ok(CheckMsgStatus::DropMsg);
        }
        // A tombstone peer may not apply the conf change log which removes itself.
        // In this case, the local epoch is stale and the local peer can be found from
        // region. We can compare the local peer id with to_peer_id to verify whether it
        // is correct to create a new peer.
        if let Some(local_peer_id) = find_peer(region, self.ctx.store_id()).map(|r| r.get_id()) {
            if to_peer_id <= local_peer_id {
                self.ctx
                    .raft_metrics
                    .message_dropped
                    .region_tombstone_peer
                    .inc();
                info!(
                    "tombstone peer receives a stale message, local_peer_id >= to_peer_id in msg";
                    "region_id" => region_id,
                    "local_peer_id" => local_peer_id,
                    "to_peer_id" => to_peer_id,
                    "msg_type" => %util::MsgType(msg),
                );
                return Ok(CheckMsgStatus::DropMsg);
            }
        }
        Ok(CheckMsgStatus::NewPeer)
    }

    fn on_raft_message(&mut self, msg: Box<InspectedRaftMessage>) -> Result<()> {
        let (heap_size, forwarded) = (msg.heap_size, Cell::new(false));
        defer!(if !forwarded.get() {
            MEMTRACE_RAFT_MESSAGES.trace(TraceEvent::Sub(heap_size));
        });

        let region_id = msg.msg.get_region_id();
        let msg = match self
            .ctx
            .router
            .send(region_id, PeerMsg::RaftMessage(msg, None))
        {
            Ok(()) => {
                forwarded.set(true);
                return Ok(());
            }
            Err(TrySendError::Full(_)) => return Ok(()),
            Err(TrySendError::Disconnected(_)) if self.ctx.router.is_shutdown() => return Ok(()),
            Err(TrySendError::Disconnected(PeerMsg::RaftMessage(im, None))) => im.msg,
            Err(_) => unreachable!(),
        };

        debug!(
            "handle raft message";
            "from_peer_id" => msg.get_from_peer().get_id(),
            "to_peer_id" => msg.get_to_peer().get_id(),
            "store_id" => self.fsm.store.id,
            "region_id" => region_id,
            "msg_type" => %util::MsgType(&msg),
        );

        if msg.get_to_peer().get_store_id() != self.ctx.store_id() {
            warn!(
                "store not match, ignore it";
                "store_id" => self.ctx.store_id(),
                "to_store_id" => msg.get_to_peer().get_store_id(),
                "region_id" => region_id,
                "msg_type" => %util::MsgType(&msg),
            );
            self.ctx
                .raft_metrics
                .message_dropped
                .mismatch_store_id
                .inc();
            return Ok(());
        }

        if !msg.has_region_epoch() {
            warn!(
                "missing epoch in raft message, ignore it";
                "region_id" => region_id,
            );
            self.ctx
                .raft_metrics
                .message_dropped
                .mismatch_region_epoch
                .inc();
            return Ok(());
        }

        // To make learner (e.g. tiflash engine) compatiable with raftstore v2,
        // it needs to response GcPeerResponse.
        if msg.get_is_tombstone() && self.ctx.cfg.enable_v2_compatible_learner {
            let _timer = self
                .ctx
                .raft_metrics
                .io_read_v2_compatible_learner
                .start_timer();
            if let Some(msg) =
                handle_tombstone_message_on_learner(&self.ctx.engines.kv, self.fsm.store.id, msg)
            {
                let _ = self.ctx.trans.send(msg);
            }
            // else {
            // TODO: we should create the peer and destroy immediately to leave
            //       a tombstone record, otherwise it leaks removed_record
            //       and merged_record.
            // }
            return Ok(());
        }

        if msg.get_is_tombstone() || msg.has_merge_target() {
            // Target tombstone peer doesn't exist, so ignore it.
            return Ok(());
        }
        let check_msg_status = self.check_msg(&msg)?;
        let is_first_request = match check_msg_status {
            CheckMsgStatus::DropMsg => return Ok(()),
            CheckMsgStatus::FirstRequest => true,
            CheckMsgStatus::NewPeer | CheckMsgStatus::NewPeerFirst => {
                if self.maybe_create_peer(
                    region_id,
                    &msg,
                    check_msg_status == CheckMsgStatus::NewPeerFirst,
                )? {
                    // Peer created, send the message again.
                    let peer_msg = PeerMsg::RaftMessage(
                        Box::new(InspectedRaftMessage { heap_size, msg }),
                        None,
                    );
                    if self.ctx.router.send(region_id, peer_msg).is_ok() {
                        forwarded.set(true);
                    }
                    return Ok(());
                }
                // Can't create peer, see if we should keep this message
                util::is_first_message(msg.get_message())
            }
        };
        if is_first_request {
            // To void losing messages, either put it to pending_msg or force send.
            let mut store_meta = self.ctx.store_meta.lock().unwrap();
            if !store_meta.regions.contains_key(&region_id) {
                // Save one pending message for a peer is enough, remove
                // the previous pending message of this peer
                store_meta
                    .pending_msgs
                    .swap_remove_front(|m| m.get_to_peer() == msg.get_to_peer());

                store_meta.pending_msgs.push(msg);
            } else {
                drop(store_meta);
                let peer_msg =
                    PeerMsg::RaftMessage(Box::new(InspectedRaftMessage { heap_size, msg }), None);
                if let Err(e) = self.ctx.router.force_send(region_id, peer_msg) {
                    warn!("handle first request failed"; "region_id" => region_id, "error" => ?e);
                } else {
                    forwarded.set(true);
                }
            }
        }
        Ok(())
    }

    /// If target peer doesn't exist, create it.
    ///
    /// return false to indicate that target peer is in invalid state or
    /// doesn't exist and can't be created.
    fn maybe_create_peer(
        &mut self,
        region_id: u64,
        msg: &RaftMessage,
        is_local_first: bool,
    ) -> Result<bool> {
        if !is_initial_msg(msg.get_message()) {
            debug!(
                "target peer doesn't exist, stale message";
                "target_peer" => ?msg.get_to_peer(),
                "region_id" => region_id,
                "msg_type" => %util::MsgType(msg),
            );
            self.ctx.raft_metrics.message_dropped.stale_msg.inc();
            return Ok(false);
        }

        if is_local_first {
            let mut pending_create_peers = self.ctx.pending_create_peers.lock().unwrap();
            if pending_create_peers.contains_key(&region_id) {
                return Ok(false);
            }
            pending_create_peers.insert(region_id, (msg.get_to_peer().get_id(), false));
        }

        let res = self.maybe_create_peer_internal(region_id, msg, is_local_first);
        // If failed, i.e. Err or Ok(false), remove this peer data from
        // `pending_create_peers`.
        if res.as_ref().map_or(true, |b| !*b) && is_local_first {
            let mut pending_create_peers = self.ctx.pending_create_peers.lock().unwrap();
            if let Some(status) = pending_create_peers.get(&region_id) {
                if *status == (msg.get_to_peer().get_id(), false) {
                    pending_create_peers.remove(&region_id);
                }
            }
        }
        res
    }

    fn maybe_create_peer_internal(
        &mut self,
        region_id: u64,
        msg: &RaftMessage,
        is_local_first: bool,
    ) -> Result<bool> {
        if is_local_first {
            let _timer = self
                .ctx
                .raft_metrics
                .io_read_peer_maybe_create
                .start_timer();
            if self
                .ctx
                .engines
                .kv
                .get_value_cf(CF_RAFT, &keys::region_state_key(region_id))?
                .is_some()
            {
                return Ok(false);
            }
        }

        let target = msg.get_to_peer();

        let mut meta = self.ctx.store_meta.lock().unwrap();
        if meta.regions.contains_key(&region_id) {
            return Ok(true);
        }
        fail_point!("after_acquire_store_meta_on_maybe_create_peer_internal");

        if is_local_first {
            let pending_create_peers = self.ctx.pending_create_peers.lock().unwrap();
            match pending_create_peers.get(&region_id) {
                Some(status) if *status == (msg.get_to_peer().get_id(), false) => (),
                // If changed, it means this peer has been/will be replaced from the new one from
                // splitting.
                _ => return Ok(false),
            }
            // Note that `StoreMeta` lock is held and status is (peer_id, false)
            // in `pending_create_peers` now. If this peer is created from
            // splitting latter and then status in `pending_create_peers` is
            // changed, that peer creation in `on_ready_split_region` must be
            // executed **after** current peer creation because of the
            // `StoreMeta` lock.
        }

        if meta.overlap_damaged_range(
            &data_key(msg.get_start_key()),
            &data_end_key(msg.get_end_key()),
        ) {
            warn!(
                "Damaged region overlapped and reject to create peer";
                "peer_id" => ?target,
                "region_id" => &region_id,
            );
            return Ok(false);
        }

        let mut is_overlapped = false;
        let mut regions_to_destroy = vec![];
        for (key, id) in meta.region_ranges.range((
            Excluded(data_key(msg.get_start_key())),
            Unbounded::<Vec<u8>>,
        )) {
            let exist_region = match meta.regions.get(id) {
                Some(r) => r,
                None => panic!(
                    "meta corrupted: no region for {} {} when creating {} {:?}",
                    id,
                    log_wrappers::Value::key(key),
                    region_id,
                    msg,
                ),
            };
            if enc_start_key(exist_region) >= data_end_key(msg.get_end_key()) {
                break;
            }

            info!(
                "msg is overlapped with exist region";
                "region_id" => region_id,
                "msg" => ?msg,
                "exist_region" => ?exist_region,
            );
            let (can_destroy, merge_to_this_peer) = maybe_destroy_source(
                &meta,
                region_id,
                target.get_id(),
                exist_region.get_id(),
                msg.get_region_epoch().to_owned(),
            );
            if can_destroy {
                if !merge_to_this_peer {
                    regions_to_destroy.push(exist_region.get_id());
                } else {
                    error!(
                        "A new peer has a merge source peer";
                        "region_id" => region_id,
                        "peer_id" => target.get_id(),
                        "source_region" => ?exist_region,
                    );
                    if self.ctx.cfg.dev_assert {
                        panic!(
                            "something is wrong, maybe PD do not ensure all target peers exist before merging"
                        );
                    }
                }
                continue;
            }
            is_overlapped = true;
            if msg.get_region_epoch().get_version() > exist_region.get_region_epoch().get_version()
            {
                // If new region's epoch version is greater than exist region's, the exist
                // region may has been merged/splitted already.
                let _ = self.ctx.router.force_send(
                    exist_region.get_id(),
                    PeerMsg::CasualMessage(Box::new(CasualMessage::RegionOverlapped)),
                );
            }
        }

        if is_overlapped {
            self.ctx.raft_metrics.message_dropped.region_overlap.inc();
            return Ok(false);
        }

        for id in regions_to_destroy {
            self.ctx
                .router
                .force_send(
                    id,
                    PeerMsg::SignificantMsg(Box::new(SignificantMsg::MergeResult {
                        target_region_id: region_id,
                        target: target.clone(),
                        result: MergeResultKind::Stale,
                    })),
                )
                .unwrap();
        }

        // New created peers should know it's learner or not.
        let (tx, mut peer) = PeerFsm::replicate(
            self.ctx.store_id(),
            &self.ctx.cfg,
            self.ctx.region_scheduler.clone(),
            self.ctx.raftlog_fetch_scheduler.clone(),
            self.ctx.engines.clone(),
            region_id,
            target.clone(),
            msg.get_from_peer().clone(),
            &self.ctx.raft_metrics,
        )?;

        // WARNING: The checking code must be above this line.
        // Now all checking passed

        let mut replication_state = self.ctx.global_replication_state.lock().unwrap();
        peer.peer.init_replication_mode(&mut replication_state);
        drop(replication_state);

        peer.peer.local_first_replicate = is_local_first;

        // Following snapshot may overlap, should insert into region_ranges after
        // snapshot is applied.
        meta.regions
            .insert(region_id, peer.get_peer().region().to_owned());
        meta.region_read_progress
            .insert(region_id, peer.peer.read_progress.clone());

        let mailbox = BasicMailbox::new(tx, peer, self.ctx.router.state_cnt().clone());
        self.ctx.router.register(region_id, mailbox);
        self.ctx
            .router
            .force_send(region_id, PeerMsg::Start)
            .unwrap();
        Ok(true)
    }

    fn on_compaction_finished(&mut self, event: EK::CompactedEvent) {
        if let Err(e) = self
            .ctx
            .split_check_scheduler
            .schedule(SplitCheckTask::CompactedEvent {
                event,
                region_split_check_diff: self.ctx.cfg.region_split_check_diff().0,
            })
        {
            error!(
                "failed to schedule split check for compaction finished event";
                "err" => %e,
            );
        }
    }

    fn register_load_metrics_window_tick(&self) {
        // For now, we will only gather these metrics is periodic full compaction is
        // enabled.
        if !self.ctx.cfg.periodic_full_compact_start_times.is_empty() {
            self.ctx
                .schedule_store_tick(StoreTick::LoadMetricsWindow, LOAD_STATS_WINDOW_DURATION)
        }
    }

    fn on_load_metrics_window_tick(&mut self) {
        self.register_load_metrics_window_tick();

        let proc_stat = self
            .ctx
            .process_stat
            .get_or_insert_with(|| ProcessStat::cur_proc_stat().unwrap());
        let cpu_usage: f64 = proc_stat.cpu_usage().unwrap();
        PROCESS_STAT_CPU_USAGE.set(cpu_usage);
    }

    fn register_full_compact_tick(&self) {
        if !self.ctx.cfg.periodic_full_compact_start_times.is_empty() {
            self.ctx.schedule_store_tick(
                StoreTick::PeriodicFullCompact,
                PERIODIC_FULL_COMPACT_TICK_INTERVAL_DURATION,
            )
        }
    }

    fn on_full_compact_tick(&mut self) {
        self.register_full_compact_tick();

        let local_time = chrono::Local::now();
        if !self
            .ctx
            .cfg
            .periodic_full_compact_start_times
            .is_scheduled_this_hour(&local_time)
        {
            debug!(
                "full compaction may not run at this time";
                "local_time" => ?local_time,
                "periodic_full_compact_start_times" => ?self.ctx.cfg.periodic_full_compact_start_times,
            );
            return;
        }

        let compact_predicate_fn = self.is_low_load_for_full_compact();
        // Do not start if the load is high.
        if !compact_predicate_fn() {
            return;
        }

        let Some(ranges) = self.ranges_for_full_compact() else {
            debug!("no initialized region to compact, skip full compaction");
            return;
        };

        let compact_load_controller =
            FullCompactController::new(1, 15 * 60, Box::new(compact_predicate_fn));

        // Attempt executing a periodic full compaction.
        // Note that full compaction will not run if another full compact tasks has
        // started.
        if let Err(e) = self.ctx.cleanup_scheduler.schedule(CleanupTask::Compact(
            CompactTask::PeriodicFullCompact {
                ranges,
                compact_load_controller,
            },
        )) {
            error!(
                "failed to schedule a periodic full compaction";
                "store_id" => self.fsm.store.id,
                "err" => ?e
            );
        }
    }

    /// Use ranges assigned to each region as increments for full compaction.
    fn ranges_for_full_compact(&self) -> Option<Vec<(Vec<u8>, Vec<u8>)>> {
        let meta = self.ctx.store_meta.lock().unwrap();
        full_compact_ranges(meta.regions.values())
    }

    /// Returns a predicate `Fn` which is evaluated:
    /// 1. Before full compaction runs: if  `false`, we return and wait for the
    ///    next full compaction tick
    ///    (`PERIODIC_FULL_COMPACT_TICK_INTERVAL_DURATION`) before starting. If
    ///    true, we begin full compaction, which means the first incremental
    ///    range will be compactecd. See:
    ///    ``StoreFsmDelegate::on_full_compact_tick`` in this file.
    ///
    /// 2. After each incremental range finishes and before next one (if any)
    ///    starts. If `false`, we pause compaction and wait. See:
    ///    `CompactRunner::full_compact` in `worker/compact.rs`.
    fn is_low_load_for_full_compact(&self) -> impl Fn() -> bool {
        let max_start_cpu_usage = self.ctx.cfg.periodic_full_compact_start_max_cpu;
        let global_stat = self.ctx.global_stat.clone();
        move || {
            if global_stat.stat.is_busy.load(Ordering::SeqCst) {
                warn!("full compaction may not run at this time, `is_busy` flag is true",);
                return false;
            }

            let cpu_usage = PROCESS_STAT_CPU_USAGE.get();
            if cpu_usage > max_start_cpu_usage {
                warn!(
                    "full compaction may not run at this time, cpu usage is above max";
                    "cpu_usage" => cpu_usage,
                    "threshold" => max_start_cpu_usage,
                );
                return false;
            }
            true
        }
    }

    fn report_min_resolved_ts(&self) {
        let read_progress = {
            let meta = self.ctx.store_meta.lock().unwrap();
            meta.region_read_progress().clone()
        };
        let min_resolved_ts = read_progress.get_min_resolved_ts();

        let task = PdTask::ReportMinResolvedTs {
            store_id: self.fsm.store.id,
            min_resolved_ts,
        };
        if let Err(e) = self.ctx.pd_scheduler.schedule(task) {
            warn!("failed to send min resolved ts to pd worker";
                "store_id" => self.fsm.store.id,
                "err" => ?e
            );
        }
    }

    fn check_store_is_busy_on_apply(
        &self,
        start_ts_sec: u32,
        region_count: u64,
        busy_apply_peers_count: u64,
        completed_apply_peers_count: Option<u64>,
    ) -> bool {
        STORE_BUSY_ON_APPLY_REGIONS_GAUGE_VEC
            .busy_apply_peers
            .set(busy_apply_peers_count as i64);
        STORE_BUSY_ON_APPLY_REGIONS_GAUGE_VEC
            .completed_apply_peers
            .set(completed_apply_peers_count.unwrap_or_default() as i64);
        // No need to check busy status if there are no regions.
        if completed_apply_peers_count.is_none() || region_count == 0 {
            return false;
        }

        let completed_apply_peers_count = completed_apply_peers_count.unwrap();
        let during_starting_stage = {
            (get_time().sec as u32).saturating_sub(start_ts_sec)
                <= STORE_CHECK_PENDING_APPLY_DURATION.as_secs() as u32
        };
        // If the store is busy in handling applying logs when starting, it should not
        // be treated as a normal store for balance. Only when the store is
        // almost idle (no more pending regions on applying logs), it can be
        // regarded as the candidate for balancing leaders.
        if during_starting_stage {
            let completed_target_count = (|| {
                fail_point!("on_mock_store_completed_target_count", |_| 0);
                std::cmp::max(
                    1,
                    STORE_CHECK_COMPLETE_APPLY_REGIONS_PERCENT * region_count / 100,
                )
            })();
            // If the number of regions on completing applying logs does not occupy the
            // majority of regions, the store is regarded as busy.
            if completed_apply_peers_count < completed_target_count {
                debug!("check store is busy on apply";
                    "region_count" => region_count,
                    "completed_apply_peers_count" => completed_apply_peers_count,
                    "completed_target_count" => completed_target_count);
                true
            } else {
                let pending_target_count = std::cmp::min(
                    self.ctx.cfg.min_pending_apply_region_count,
                    region_count.saturating_sub(completed_target_count),
                );
                debug!("check store is busy on apply, has pending peers";
                    "region_count" => region_count,
                    "completed_apply_peers_count" => completed_apply_peers_count,
                    "completed_target_count" => completed_target_count,
                    "pending_target_count" => pending_target_count,
                    "busy_apply_peers_count" => busy_apply_peers_count);
                pending_target_count > 0 && busy_apply_peers_count >= pending_target_count
            }
        } else {
            // Already started for a fairy long time.
            false
        }
    }

    fn store_heartbeat_pd(&mut self, report: Option<pdpb::StoreReport>) {
        let mut stats = StoreStats::default();

        stats.set_store_id(self.ctx.store_id());

        let completed_apply_peers_count: Option<u64>;
        let busy_apply_peers_count: u64;
        {
            let meta = self.ctx.store_meta.lock().unwrap();
            stats.set_region_count(meta.regions.len() as u32);

            if !meta.damaged_ranges.is_empty() {
                let damaged_regions_id = meta.get_all_damaged_region_ids().into_iter().collect();
                stats.set_damaged_regions_id(damaged_regions_id);
            }
            if !meta.damaged_regions.is_empty() {
                // Note: no need to filter overlapped regions, since the regions in
                // `damaged_ranges` are already non-overlapping.
                stats
                    .mut_damaged_regions_id()
                    .extend(meta.damaged_regions.iter());
            }
            completed_apply_peers_count = meta.completed_apply_peers_count;
            busy_apply_peers_count = meta.busy_apply_peers.len() as u64;
        }

        let snap_stats = self.ctx.snap_mgr.stats();
        stats.set_sending_snap_count(snap_stats.sending_count as u32);
        stats.set_receiving_snap_count(snap_stats.receiving_count as u32);
        stats.set_snapshot_stats(snap_stats.stats.into());

        STORE_SNAPSHOT_TRAFFIC_GAUGE_VEC
            .with_label_values(&["sending"])
            .set(snap_stats.sending_count as i64);
        STORE_SNAPSHOT_TRAFFIC_GAUGE_VEC
            .with_label_values(&["receiving"])
            .set(snap_stats.receiving_count as i64);

        let start_time = self.fsm.store.start_time.unwrap().sec as u32;
        stats.set_start_time(start_time);

        // report store write flow to pd
        stats.set_bytes_written(
            self.ctx
                .global_stat
                .stat
                .engine_total_bytes_written
                .swap(0, Ordering::Relaxed),
        );
        stats.set_keys_written(
            self.ctx
                .global_stat
                .stat
                .engine_total_keys_written
                .swap(0, Ordering::Relaxed),
        );

        let busy_on_apply = self.check_store_is_busy_on_apply(
            start_time,
            stats.get_region_count() as u64,
            busy_apply_peers_count,
            completed_apply_peers_count,
        );

        if !busy_on_apply {
            // If the store already passes the check, it should clear the
            // `completed_apply_peers_count` to skip the check next time.
            if completed_apply_peers_count.is_some() {
                let mut meta = self.ctx.store_meta.lock().unwrap();
                meta.completed_apply_peers_count = None;
                meta.busy_apply_peers.clear();
            }

            if GLOBAL_SERVER_READINESS
                .raft_peers_caught_up
                .compare_exchange(false, true, Ordering::Relaxed, Ordering::Relaxed)
                .is_ok()
            {
                // Log when the server readiness condition changes.
                info!("ServerReadiness: Raft pending peers have caught up applying logs");
            }
        }

        let store_is_busy = self
            .ctx
            .global_stat
            .stat
            .is_busy
            .swap(false, Ordering::Relaxed);
        stats.set_is_busy(store_is_busy || busy_on_apply);
        STORE_PROCESS_BUSY_GAUGE_VEC
            .applystore_busy
            .set(busy_on_apply as i64);
        STORE_PROCESS_BUSY_GAUGE_VEC
            .raftstore_busy
            .set(store_is_busy as i64);

        let mut query_stats = QueryStats::default();
        query_stats.set_put(
            self.ctx
                .global_stat
                .stat
                .engine_total_query_put
                .swap(0, Ordering::Relaxed),
        );
        query_stats.set_delete(
            self.ctx
                .global_stat
                .stat
                .engine_total_query_delete
                .swap(0, Ordering::Relaxed),
        );
        query_stats.set_delete_range(
            self.ctx
                .global_stat
                .stat
                .engine_total_query_delete_range
                .swap(0, Ordering::Relaxed),
        );
        stats.set_query_stats(query_stats);

        let task = PdTask::StoreHeartbeat {
            stats,
            report,
            dr_autosync_status: self
                .ctx
                .global_replication_state
                .lock()
                .unwrap()
                .store_dr_autosync_status(),
        };
        if let Err(e) = self.ctx.pd_scheduler.schedule(task) {
            error!("notify pd failed";
                "store_id" => self.fsm.store.id,
                "err" => ?e
            );
        }
    }

    fn on_pd_store_heartbeat_tick(&mut self) {
        self.store_heartbeat_pd(None);
        self.register_pd_store_heartbeat_tick();
    }

    fn on_pd_report_min_resolved_ts_tick(&mut self) {
        self.report_min_resolved_ts();
        self.register_pd_report_min_resolved_ts_tick();
    }

    fn on_snap_mgr_gc(&mut self) {
        // refresh multi_snapshot_files enable flag
        self.ctx.snap_mgr.set_enable_multi_snapshot_files(
            self.ctx
                .feature_gate
                .can_enable(MULTI_FILES_SNAPSHOT_FEATURE),
        );

        if let Err(e) = self
            .ctx
            .cleanup_scheduler
            .schedule(CleanupTask::GcSnapshot(GcSnapshotTask::GcSnapshot))
        {
            error!(
                "schedule to delete ssts failed";
                "store_id" => self.fsm.store.id,
                "err" => ?e,
            );
        }
    }

    fn on_compact_lock_cf(&mut self) {
        // Create a compact lock cf task(compact whole range) and schedule directly.
        let lock_cf_bytes_written = self
            .ctx
            .global_stat
            .stat
            .lock_cf_bytes_written
            .load(Ordering::SeqCst);
        if lock_cf_bytes_written > self.ctx.cfg.lock_cf_compact_bytes_threshold.0 {
            self.ctx
                .global_stat
                .stat
                .lock_cf_bytes_written
                .fetch_sub(lock_cf_bytes_written, Ordering::SeqCst);

            let task = CompactTask::Compact {
                cf_name: String::from(CF_LOCK),
                start_key: None,
                end_key: None,
                bottommost_level_force: false,
            };
            if let Err(e) = self
                .ctx
                .cleanup_scheduler
                .schedule(CleanupTask::Compact(task))
            {
                error!(
                    "schedule compact lock cf task failed";
                    "store_id" => self.fsm.store.id,
                    "err" => ?e,
                );
            }
        }

        self.register_compact_lock_cf_tick();
    }

    fn on_wake_up_regions(&self, abnormal_stores: Vec<u64>, region_ids: Vec<u64>) {
        info!("try to wake up all hibernated regions in this store";
            "to_all" => abnormal_stores.is_empty());
        let store_id = self.ctx.store_id();
        let meta = self.ctx.store_meta.lock().unwrap();

        for region_id in region_ids {
            let region = {
                match meta.regions.get(&region_id) {
                    None => {
                        // The region has been merged or removed from this store; skip processing.
                        continue;
                    }
                    Some(r) => r,
                }
            };
            // Check whether the current region is not found on abnormal stores. If so,
            // this region is not the target to be awaken.
            if !region_on_stores(region, &abnormal_stores) {
                continue;
            }
            let peer = {
                match find_peer(region, store_id) {
                    None => continue,
                    Some(p) => p.clone(),
                }
            };
            {
                // Send MsgRegionWakeUp to Peer for awakening hibernated regions.
                let mut message = RaftMessage::default();
                message.set_region_id(region_id);
                message.set_from_peer(peer.clone());
                message.set_to_peer(peer);
                message.set_region_epoch(region.get_region_epoch().clone());
                let mut msg = ExtraMessage::default();
                msg.set_type(ExtraMessageType::MsgRegionWakeUp);
                msg.forcely_awaken = true;
                message.set_extra_msg(msg);
                if let Err(e) = self.ctx.router.send_raft_message(message) {
                    error!(
                        "send awaken region message failed";
                        "region_id" => region_id,
                        "err" => ?e
                    );
                }
            }
        }
    }

    fn register_pd_store_heartbeat_tick(&self) {
        self.ctx.schedule_store_tick(
            StoreTick::PdStoreHeartbeat,
            self.ctx.cfg.pd_store_heartbeat_tick_interval.0,
        );
    }

    fn register_pd_report_min_resolved_ts_tick(&self) {
        self.ctx.schedule_store_tick(
            StoreTick::PdReportMinResolvedTs,
            self.ctx.cfg.pd_report_min_resolved_ts_interval.0,
        );
    }

    fn register_snap_mgr_gc_tick(&self) {
        self.ctx
            .schedule_store_tick(StoreTick::SnapGc, self.ctx.cfg.snap_mgr_gc_tick_interval.0)
    }

    fn register_compact_lock_cf_tick(&self) {
        self.ctx.schedule_store_tick(
            StoreTick::CompactLockCf,
            self.ctx.cfg.lock_cf_compact_interval.0,
        )
    }
}

// we will remove 1-week old version 1 SST files.
const VERSION_1_SST_CLEANUP_DURATION: Duration = Duration::from_secs(7 * 24 * 60 * 60);

impl<EK: KvEngine, ER: RaftEngine, T: Transport> StoreFsmDelegate<'_, EK, ER, T> {
    fn on_cleanup_import_sst(&mut self) -> Result<()> {
        let mut delete_ssts = Vec::new();

        let ssts = box_try!(self.ctx.importer.list_ssts());
        if ssts.is_empty() {
            return Ok(());
        }
        let now = SystemTime::now();
        {
            let meta = self.ctx.store_meta.lock().unwrap();
            for sst in ssts {
                if let Some(r) = meta.regions.get(&sst.0.get_region_id()) {
                    let region_epoch = r.get_region_epoch();
                    if util::is_epoch_stale(sst.0.get_region_epoch(), region_epoch) {
                        // If the SST epoch is stale, it will not be ingested anymore.
                        delete_ssts.push(sst.0);
                    }
                } else if sst.1 >= sst_importer::API_VERSION_2 {
                    // The write RPC of import sst service have make sure the region do exist at
                    // the write time, and now the region is not found,
                    // sst can be deleted because it won't be used by
                    // ingest in future.
                    delete_ssts.push(sst.0);
                } else {
                    // in the old protocol, we can't easily know if the SST will be used in the
                    // committed raft log, so we only delete the SST
                    // files that has not be modified for 1 week.
                    if let Ok(duration) = now.duration_since(sst.2) {
                        if duration > VERSION_1_SST_CLEANUP_DURATION {
                            warn!(
                                "found 1-week old SST file of version 1, will delete it";
                                "sst_meta" => ?sst.0,
                                "last_modified" => ?sst.2
                            );
                            delete_ssts.push(sst.0);
                        }
                    }
                }
            }
        }

        if !delete_ssts.is_empty() {
            let task = CleanupSstTask::DeleteSst { ssts: delete_ssts };
            if let Err(e) = self
                .ctx
                .cleanup_scheduler
                .schedule(CleanupTask::CleanupSst(task))
            {
                error!(
                    "schedule to delete ssts failed";
                    "store_id" => self.fsm.store.id,
                    "err" => ?e
                );
            }
        }

        Ok(())
    }

    fn register_consistency_check_tick(&mut self) {
        self.ctx.schedule_store_tick(
            StoreTick::ConsistencyCheck,
            self.ctx.cfg.consistency_check_interval.0,
        )
    }

    fn on_consistency_check_tick(&mut self) {
        self.register_consistency_check_tick();
        if self.ctx.consistency_check_scheduler.is_busy() {
            return;
        }
        let (mut target_region_id, mut oldest) = (0, Instant::now());
        let target_peer = {
            let meta = self.ctx.store_meta.lock().unwrap();
            for region_id in meta.regions.keys() {
                match self.fsm.store.consistency_check_time.get(region_id) {
                    Some(time) => {
                        if *time < oldest {
                            oldest = *time;
                            target_region_id = *region_id;
                        }
                    }
                    None => {
                        target_region_id = *region_id;
                        break;
                    }
                }
            }
            if target_region_id == 0 {
                return;
            }
            match find_peer(&meta.regions[&target_region_id], self.ctx.store_id()) {
                None => return,
                Some(p) => p.clone(),
            }
        };
        info!(
            "scheduling consistency check for region";
            "store_id" => self.fsm.store.id,
            "region_id" => target_region_id,
        );
        self.fsm
            .store
            .consistency_check_time
            .insert(target_region_id, Instant::now());
        let mut request = new_admin_request(target_region_id, target_peer);
        let mut admin = AdminRequest::default();
        admin.set_cmd_type(AdminCmdType::ComputeHash);
        self.ctx
            .coprocessor_host
            .on_prepropose_compute_hash(admin.mut_compute_hash());
        request.set_admin_request(admin);

        let _ = self.ctx.router.send(
            target_region_id,
            PeerMsg::RaftCommand(Box::new(RaftCommand::new(request, Callback::None))),
        );
    }

    fn on_cleanup_import_sst_tick(&mut self) {
        if let Err(e) = self.on_cleanup_import_sst() {
            warn!(
                "cleanup import sst failed";
                "store_id" => self.fsm.store.id,
                "err" => ?e,
            );
        }
        self.register_cleanup_import_sst_tick();
    }

    fn register_cleanup_import_sst_tick(&self) {
        self.ctx.schedule_store_tick(
            StoreTick::CleanupImportSst,
            self.ctx.cfg.cleanup_import_sst_interval.0,
        )
    }

    fn clear_region_size_in_range(&mut self, start_key: &[u8], end_key: &[u8]) {
        let mut regions = vec![];
        {
            let meta = self.ctx.store_meta.lock().unwrap();
            // Include the Region containing `end_key`. Its boundaries may have
            // changed since the caller looked up the range, e.g. by a merge, so
            // it can extend past `end_key` while still covering changed data.
            meta.search_region(start_key, end_key, |region| regions.push(region.get_id()));
        }
        for region_id in regions {
            let _ = self.ctx.router.send(
                region_id,
                PeerMsg::CasualMessage(Box::new(CasualMessage::ClearRegionSize)),
            );
        }
    }

    fn on_store_unreachable(&mut self, store_id: u64, region_ids: &mut Option<Arc<[u64]>>) {
        let now = Instant::now();
        let unreachable_backoff = self.ctx.cfg.unreachable_backoff.0;
        let new_messages = MESSAGE_RECV_BY_STORE
            .with_label_values(&[&format!("{}", store_id)])
            .get();
        match self.fsm.store.store_reachability.entry(store_id) {
            HashMapEntry::Vacant(x) => {
                x.insert(StoreReachability {
                    last_broadcast: now,
                    received_message_count: new_messages,
                });
            }
            HashMapEntry::Occupied(x) => {
                let ob = x.into_mut();
                if now.saturating_duration_since(ob.last_broadcast) < unreachable_backoff
                    // If there are no new messages come from `store_id`, it's not
                    // necessary to do redundant broadcasts.
                    || (new_messages <= ob.received_message_count && new_messages > 0)
                {
                    return;
                }
                ob.last_broadcast = now;
                ob.received_message_count = new_messages;
            }
        };

        info!(
            "broadcasting unreachable";
            "store_id" => self.fsm.store.id,
            "unreachable_store_id" => store_id,
        );
        let region_ids =
            region_ids.get_or_insert_with(|| Arc::<[u64]>::from(self.ctx.router.normal_ids()));
        self.ctx.router.schedule_peer_broadcast(
            PeerBroadcast::StoreUnreachable { store_id },
            Arc::clone(region_ids),
        );
    }

    fn on_peer_broadcast(&mut self, msg: PeerBroadcast, region_ids: Arc<[u64]>, offset: usize) {
        if offset >= region_ids.len() {
            return;
        }
        let next_offset = cmp::min(offset + PEER_BROADCAST_REGION_BATCH_SIZE, region_ids.len());
        self.ctx
            .router
            .send_peer_broadcast(msg, &region_ids[offset..next_offset]);
        if next_offset < region_ids.len() {
            let _ = self
                .ctx
                .router
                .force_send_control(msg.into_store_msg(region_ids, next_offset));
        }
    }

    fn on_update_replication_mode(&mut self, status: ReplicationStatus) {
        let mut state = self.ctx.global_replication_state.lock().unwrap();
        if state.status().mode == status.mode {
            if status.get_mode() == ReplicationMode::Majority {
                return;
            }
            let exist_dr = state.status().get_dr_auto_sync();
            let dr = status.get_dr_auto_sync();
            if exist_dr.state_id == dr.state_id && exist_dr.state == dr.state {
                return;
            }
        }
        let store_allowlist = match status.get_mode() {
            ReplicationMode::DrAutoSync => {
                status.get_dr_auto_sync().get_available_stores().to_vec()
            }
            _ => vec![],
        };

        info!("updating replication mode"; "status" => ?status);
        state.set_status(status);
        drop(state);
        self.ctx.trans.set_store_allowlist(store_allowlist);
        self.ctx.router.report_status_update()
    }

    fn on_unsafe_recovery_create_peer(&self, region: Region) {
        info!("Unsafe recovery, creating a peer"; "peer" => ?region);
        let mut meta = self.ctx.store_meta.lock().unwrap();
        if let Some((_, id)) = meta
            .region_ranges
            .range((
                Excluded(data_key(region.get_start_key())),
                Unbounded::<Vec<u8>>,
            ))
            .next()
        {
            let exist_region = &meta.regions[id];
            if enc_start_key(exist_region) < data_end_key(region.get_end_key()) {
                if exist_region.get_id() == region.get_id() {
                    warn!(
                        "Unsafe recovery, region has already been created.";
                        "region" => ?region,
                        "exist_region" => ?exist_region,
                    );
                    return;
                } else {
                    error!(
                        "Unsafe recovery, region to be created overlaps with an existing region";
                        "region" => ?region,
                        "exist_region" => ?exist_region,
                    );
                    return;
                }
            }
        }
        let (sender, mut peer) = match PeerFsm::create(
            self.ctx.store.get_id(),
            &self.ctx.cfg,
            self.ctx.region_scheduler.clone(),
            self.ctx.raftlog_fetch_scheduler.clone(),
            self.ctx.engines.clone(),
            &region,
            false,
            &self.ctx.raft_metrics,
        ) {
            Ok((sender, peer)) => (sender, peer),
            Err(e) => {
                error!(
                    "Unsafe recovery, fail to create peer fsm";
                    "region" => ?region,
                    "err" => ?e,
                );
                return;
            }
        };
        let mut replication_state = self.ctx.global_replication_state.lock().unwrap();
        peer.peer.init_replication_mode(&mut replication_state);
        drop(replication_state);
        peer.peer.activate(self.ctx);

        let start_key = keys::enc_start_key(&region);
        let end_key = keys::enc_end_key(&region);
        if meta
            .regions
            .insert(region.get_id(), region.clone())
            .is_some()
            || meta
                .region_ranges
                .insert(end_key.clone(), region.get_id())
                .is_some()
            || meta
                .readers
                .insert(region.get_id(), ReadDelegate::from_peer(peer.get_peer()))
                .is_some()
            || meta
                .region_read_progress
                .insert(region.get_id(), peer.peer.read_progress.clone())
                .is_some()
        {
            panic!(
                "Unsafe recovery, key conflicts while inserting region {:?} into store meta",
                region,
            );
        }
        drop(meta);

        if let Err(e) = self.ctx.engines.kv.delete_ranges_cfs(
            &WriteOptions::default(),
            DeleteStrategy::DeleteByKey,
            &[Range::new(&start_key, &end_key)],
        ) {
            panic!(
                "Unsafe recovery, fail to clean up stale data while creating the new region {:?}, the error is {:?}",
                region, e,
            );
        }
        let mut kv_wb = self.ctx.engines.kv.write_batch();
        if let Err(e) = peer_storage::write_peer_state(&mut kv_wb, &region, PeerState::Normal, None)
        {
            panic!(
                "Unsafe recovery, fail to add peer state for {:?} into write batch, the error is {:?}",
                region, e,
            );
        }
        let mut write_opts = WriteOptions::new();
        write_opts.set_sync(true);
        if let Err(e) = kv_wb.write_opt(&write_opts) {
            panic!(
                "Unsafe recovery, fail to write to disk while creating peer {:?}, the error is {:?}",
                region, e,
            );
        }

        let mailbox = BasicMailbox::new(sender, peer, self.ctx.router.state_cnt().clone());
        self.ctx.router.register(region.get_id(), mailbox);
        self.ctx
            .router
            .force_send(region.get_id(), PeerMsg::Start)
            .unwrap();
    }
}

/// Returns the encoded key ranges of the regions to compact in a periodic full
/// compaction, or `None` if there is nothing to compact.
///
/// `StoreMeta::regions` also holds uninitialized regions: a peer created by a
/// raft message is registered there before its snapshot is applied, with no
/// peers and no key range yet. They have no data to compact, and
/// `keys::enc_start_key` asserts on them, so they are skipped.
///
/// An empty list of ranges makes the compaction cover the whole engine. This is
/// kept for a store with no region at all, but a store whose regions are all
/// uninitialized has nothing to compact.
fn full_compact_ranges<'a>(
    regions: impl IntoIterator<Item = &'a metapb::Region>,
) -> Option<Vec<(Vec<u8>, Vec<u8>)>> {
    let mut has_regions = false;
    let ranges: Vec<_> = regions
        .into_iter()
        .inspect(|_| has_regions = true)
        .filter(|region| util::is_region_initialized(region))
        .map(|region| (keys::enc_start_key(region), keys::enc_end_key(region)))
        .collect();
    if has_regions && ranges.is_empty() {
        return None;
    }
    Some(ranges)
}

#[cfg(test)]
mod tests {
    use std::{
        collections::BTreeMap,
        sync::{Arc, Mutex, MutexGuard},
        thread::ThreadId,
        time::Duration,
    };

    use engine_rocks::{RangeOffsets, RangeProperties, RocksCompactedEvent};
    use engine_traits::CompactedEvent;
    use kvproto::raft_serverpb::ExtraMessageType;
    use tikv_util::time::{Instant as TiInstant, Timespec};

    use super::{
        ExtraMessageFullLogLimiter, StoreMeta, full_compact_ranges, take_unsafe_vote_remain,
    };

    static GLOBAL_LOG_CAPTURE_LOCK: Mutex<()> = Mutex::new(());

    struct ThreadLogCapture {
        thread_id: ThreadId,
        records: Arc<Mutex<Vec<(slog::Level, String)>>>,
        prev: Arc<slog::Logger>,
    }

    impl slog::Drain for ThreadLogCapture {
        type Ok = ();
        type Err = slog::Never;

        fn log(
            &self,
            record: &slog::Record<'_>,
            values: &slog::OwnedKVList,
        ) -> std::result::Result<Self::Ok, Self::Err> {
            if std::thread::current().id() == self.thread_id {
                self.records
                    .lock()
                    .unwrap()
                    .push((record.level(), record.msg().to_string()));
                return Ok(());
            }
            slog::Drain::log(&*self.prev, record, values)
        }
    }

    struct GlobalLogCaptureGuard {
        _lock: MutexGuard<'static, ()>,
        prev: Arc<slog::Logger>,
        records: Arc<Mutex<Vec<(slog::Level, String)>>>,
    }

    impl GlobalLogCaptureGuard {
        fn new() -> Self {
            let _lock = GLOBAL_LOG_CAPTURE_LOCK
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let prev = slog_global::get_global();
            let records = Arc::new(Mutex::new(Vec::new()));
            let drain = ThreadLogCapture {
                thread_id: std::thread::current().id(),
                records: Arc::clone(&records),
                prev: Arc::clone(&prev),
            };
            slog_global::set_global(slog::Logger::root(drain, slog::o!()));
            Self {
                _lock,
                prev,
                records,
            }
        }

        fn take_records(&self) -> Vec<(slog::Level, String)> {
            std::mem::take(&mut *self.records.lock().unwrap())
        }
    }

    impl Drop for GlobalLogCaptureGuard {
        fn drop(&mut self) {
            slog_global::set_global((*self.prev).clone());
        }
    }

    fn ts(sec: i64) -> Timespec {
        Timespec::new(sec, 0)
    }

    #[test]
    fn test_unsafe_vote_deadline_in_the_past_is_not_a_clock_jump() {
        let capture = GlobalLogCaptureGuard::new();

        // Guard that this capture observes the error emitted by the old
        // saturating_duration_since path, so reverting to it fails this test.
        let _ =
            TiInstant::Monotonic(ts(100)).saturating_duration_since(TiInstant::Monotonic(ts(110)));
        let old_records = capture.take_records();
        assert!(
            old_records.iter().any(|(level, msg)| {
                *level == slog::Level::Error && msg.contains("monotonic time jumped back")
            }),
            "expected capture to observe monotonic clock jump error, got: {old_records:?}"
        );

        let mut deadline = Some(ts(100));
        assert_eq!(take_unsafe_vote_remain(&mut deadline, || ts(110)), None);
        assert_eq!(deadline, None);
        let records = capture.take_records();
        assert!(
            records.is_empty(),
            "expired unsafe-vote deadline must not log errors, got: {records:?}"
        );
    }

    #[test]
    fn test_unsafe_vote_deadline_counts_down_and_then_expires() {
        let mut deadline = Some(Timespec::new(100, 500_000_000));
        assert_eq!(
            take_unsafe_vote_remain(&mut deadline, || Timespec::new(99, 750_000_000)),
            Some(Duration::from_millis(750))
        );
        assert_eq!(deadline, Some(Timespec::new(100, 500_000_000)));
        assert_eq!(
            take_unsafe_vote_remain(&mut deadline, || Timespec::new(100, 500_000_000)),
            None
        );
        assert_eq!(deadline, None);

        // Once expired, subsequent checks must not read the clock or populate
        // a per-batch cached timestamp.
        let mut current_time = None;
        let mut clock_reads = 0;
        assert_eq!(
            take_unsafe_vote_remain(&mut deadline, || {
                clock_reads += 1;
                *current_time.get_or_insert_with(|| ts(110))
            }),
            None
        );
        assert_eq!(clock_reads, 0);
        assert_eq!(current_time, None);
    }

    #[test]
    fn test_unsafe_vote_deadline_absent_does_not_read_clock() {
        let mut deadline = None;
        let mut current_time = None;
        let mut clock_reads = 0;
        assert_eq!(
            take_unsafe_vote_remain(&mut deadline, || {
                clock_reads += 1;
                *current_time.get_or_insert_with(|| ts(110))
            }),
            None
        );
        assert_eq!(deadline, None);
        assert_eq!(clock_reads, 0);
        assert_eq!(current_time, None);
    }

    fn snapshot_source_meta(is_ready: bool) -> StoreMeta {
        let mut meta = StoreMeta::new(0);
        meta.targets_map.insert(1, 2);
        meta.destroyed_region_for_snap.insert(1, true);
        meta.atomic_snap_regions
            .entry(2)
            .or_default()
            .insert(1, is_ready);
        meta
    }

    #[test]
    fn test_remove_destroyed_region_from_snapshot() {
        let mut meta = snapshot_source_meta(false);
        // Another source can already be ready for atomic destruction. Removing
        // the independently destroyed source must preserve that dependency.
        meta.atomic_snap_regions
            .get_mut(&2)
            .unwrap()
            .insert(3, true);
        assert_eq!(
            meta.remove_destroyed_region_from_snapshot(1, false),
            Some(2)
        );
        assert!(!meta.destroyed_region_for_snap.contains_key(&1));
        assert_eq!(meta.atomic_snap_regions[&2].len(), 1);
        assert_eq!(meta.atomic_snap_regions[&2].get(&3), Some(&true));
        assert_eq!(meta.remove_destroyed_region_from_snapshot(1, false), None);
    }

    #[test]
    #[should_panic(expected = "should destroy with target region atomically")]
    fn test_remove_destroyed_region_from_snapshot_rejects_ready_source() {
        let mut meta = snapshot_source_meta(true);
        meta.remove_destroyed_region_from_snapshot(1, false);
    }

    #[test]
    #[should_panic(expected = "should destroy with target region atomically")]
    fn test_remove_destroyed_region_from_snapshot_rejects_atomic_cleanup() {
        let mut meta = snapshot_source_meta(false);
        meta.remove_destroyed_region_from_snapshot(1, true);
    }

    #[test]
    #[should_panic]
    fn test_remove_destroyed_region_from_snapshot_requires_source_dependency() {
        let mut meta = snapshot_source_meta(false);
        meta.atomic_snap_regions.get_mut(&2).unwrap().remove(&1);
        meta.remove_destroyed_region_from_snapshot(1, false);
    }

    #[test]
    fn test_extra_message_full_log_limiter() {
        let mut limiter = ExtraMessageFullLogLimiter::default();
        let now = std::time::Instant::now();

        assert_eq!(
            limiter.record_at(2, ExtraMessageType::MsgHibernateRequest, now),
            Some(0)
        );
        assert_eq!(
            limiter.record_at(
                2,
                ExtraMessageType::MsgHibernateRequest,
                now + Duration::from_millis(500)
            ),
            None
        );
        assert_eq!(
            limiter.record_at(
                2,
                ExtraMessageType::MsgHibernateRequest,
                now + Duration::from_secs(1)
            ),
            Some(1)
        );
        assert_eq!(
            limiter.record_at(
                2,
                ExtraMessageType::MsgHibernateRequest,
                now + Duration::from_millis(1500)
            ),
            None
        );
        assert_eq!(
            limiter.record_at(
                3,
                ExtraMessageType::MsgHibernateRequest,
                now + Duration::from_millis(1500)
            ),
            Some(0)
        );
        assert_eq!(
            limiter.record_at(
                2,
                ExtraMessageType::MsgHibernateResponse,
                now + Duration::from_millis(1500)
            ),
            Some(0)
        );
    }

    #[test]
    fn test_calc_region_declined_bytes() {
        let prop = RangeProperties {
            offsets: vec![
                (
                    b"a".to_vec(),
                    RangeOffsets {
                        size: 4 * 1024,
                        keys: 1,
                    },
                ),
                (
                    b"b".to_vec(),
                    RangeOffsets {
                        size: 8 * 1024,
                        keys: 2,
                    },
                ),
                (
                    b"c".to_vec(),
                    RangeOffsets {
                        size: 12 * 1024,
                        keys: 3,
                    },
                ),
            ],
        };
        let (prop_start_key, prop_end_key) =
            (prop.smallest_key().unwrap(), prop.largest_key().unwrap());
        let event = RocksCompactedEvent {
            cf: "default".to_owned(),
            output_level: 3,
            total_input_bytes: 12 * 1024,
            total_output_bytes: 0,
            start_key: prop.smallest_key().unwrap(),
            end_key: prop.largest_key().unwrap(),
            input_props: vec![prop],
            output_props: vec![],
        };
        let (start_key, end_key) = event.get_key_range();
        assert_eq!((start_key, end_key), (prop_start_key, prop_end_key));

        let mut region_ranges = BTreeMap::new();
        region_ranges.insert(b"a".to_vec(), 1);
        region_ranges.insert(b"b".to_vec(), 2);
        region_ranges.insert(b"c".to_vec(), 3);

        let declined_bytes = event.calc_ranges_declined_bytes(&region_ranges, 1024);
        let expected_declined_bytes = vec![(2, 8192), (3, 4096)];
        assert_eq!(declined_bytes, expected_declined_bytes);
    }

    #[test]
    fn test_full_compact_ranges_skip_uninitialized_regions() {
        let mut initialized = kvproto::metapb::Region::default();
        initialized.set_id(1);
        initialized.set_start_key(b"a".to_vec());
        initialized.set_end_key(b"z".to_vec());
        initialized
            .mut_peers()
            .push(tikv_util::store::new_peer(1, 1));

        // A peer created by a raft message, before its snapshot is applied:
        // only the region id is known.
        let mut uninitialized = kvproto::metapb::Region::default();
        uninitialized.set_id(2);

        let ranges = full_compact_ranges([&uninitialized, &initialized]);
        assert_eq!(
            ranges,
            Some(vec![(keys::data_key(b"a"), keys::data_end_key(b"z"))])
        );
        // Only uninitialized regions: nothing to compact.
        assert_eq!(full_compact_ranges([&uninitialized]), None);
        // No region at all: compact the whole engine, as before.
        assert_eq!(full_compact_ranges(std::iter::empty()), Some(vec![]));
    }
}
