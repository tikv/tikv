// Copyright 2018 TiKV Project Authors. Licensed under Apache-2.0.

use std::{cell::RefCell, marker::PhantomData};

use ::tracker::{FutureTrack, get_tls_tracker_token, with_tls_tracker};
use engine_traits::{PerfContext, PerfContextExt, PerfContextKind};
use kvproto::{kvrpcpb, kvrpcpb::ScanDetailV2};
use pd_client::BucketMeta;
use protobuf::Message;
use resource_metering::record_rocksdb_block_read_count;
use tikv_kv::Engine;
use tikv_util::{
    memory::HeapSize,
    time::{self, Duration, Instant},
    yatp_pool::fair_queue::{CopQueueSample, CopQueueSummary},
};
use tipb::ResourceGroupTag;
use txn_types::Key;
use yatp::task::future::{TaskWaitSnapshot, TaskWaitTrace};

use super::metrics::*;
use crate::{coprocessor::*, storage::Statistics};

#[derive(Debug, Clone, Copy, PartialEq)]
enum TrackerState {
    /// The tracker is initialized.
    Initialized,

    /// The tracker is notified that the task is scheduled on a thread pool and
    /// start running.
    Scheduled(Instant),

    /// The tracker is notified that the snapshot needed by the task is ready.
    SnapshotRetrieved(Instant),

    /// The tracker is notified that all items just began.
    AllItemsBegan,

    /// The tracker is notified that a single item just began.
    ItemBegan(Instant),

    /// The tracker is notified that a single item just finished.
    ItemFinished(Instant),

    /// The tracker is notified that all items just finished.
    AllItemFinished,

    /// The tracker has finished all tracking and there will be no future
    /// operations.
    Tracked,
}

// Sampling is per unary request, independent of its group and SQL start
// timestamp.
const SUSPEND_SAMPLE_RATE: u32 = 128;

#[derive(Debug)]
struct SuspendSample {
    trace: Arc<TaskWaitTrace>,
    first_poll: TaskWaitSnapshot,
    gaps: u64,
}

impl SuspendSample {
    fn report(&self, group: &str, total: Duration) {
        let last = self.trace.snapshot();
        let waits = TaskWaitSnapshot {
            idle: last.idle - self.first_poll.idle,
            queued: last.queued - self.first_poll.queued,
            enqueues: last.enqueues - self.first_poll.enqueues,
            inline_repolls: last.inline_repolls - self.first_poll.inline_repolls,
        };
        tls_collect_suspend(group, total, waits, self.gaps);
    }
}

/// Track coprocessor requests to update statistics and provide slow logs.
#[derive(Debug)]
pub struct Tracker<E: Engine> {
    request_begin_at: Instant,

    // Intermediate results
    current_stage: TrackerState,
    wait_time: Duration, /* Total wait time, including schedule_wait_time, snapshot_wait_time,
                          * and total_suspend_time. */
    schedule_wait_time: Duration, // Wait time spent on waiting for scheduling
    snapshot_wait_time: Duration, // Wait time spent on waiting for a snapshot
    handler_build_time: Duration, /* Time spent on building the handler (not included in total
                                   * wait time) */
    req_lifetime: Duration,

    // Suspend time between processing two items
    //
    // In a cooperative environment, a copr task may suspend itself at finishing an item,
    // and be resumed by the runtime later. That will raise a considerable suspend time.
    item_suspend_time: Duration,
    total_suspend_time: Duration,
    suspend_sample: Option<Box<SuspendSample>>,
    pub(super) queue_sample: Option<CopQueueSample>,

    item_process_time: Duration,
    total_process_time: Duration,
    total_storage_stats: Statistics,
    slow_log_threshold: Duration,
    scan_process_time_ns: u64,

    pub buckets: Option<Arc<BucketMeta>>,

    // Request info, used to print slow log.
    pub req_ctx: ReqContext,

    req_tag: ReqTag,

    // Already bounded to a configured group by the caller, so it is safe to use
    // directly as a metric label.
    resource_group: String,

    _phantom: PhantomData<fn() -> E>,
}

impl<E: Engine> Tracker<E> {
    /// Initialize the tracker. Normally it is called outside future pool's
    /// factory context, because the future pool might be full and we need
    /// to wait it. This kind of wait time has to be recorded.
    pub fn new(
        req_ctx: ReqContext,
        req_tag: ReqTag,
        slow_log_threshold: Duration,
        resource_group: String,
    ) -> Self {
        let now = Instant::now();
        Tracker {
            request_begin_at: now,
            current_stage: TrackerState::Initialized,
            wait_time: Duration::default(),
            schedule_wait_time: Duration::default(),
            snapshot_wait_time: Duration::default(),
            handler_build_time: Duration::default(),
            req_lifetime: Duration::default(),
            item_process_time: Duration::default(),
            item_suspend_time: Duration::default(),
            total_suspend_time: Duration::default(),
            suspend_sample: None,
            queue_sample: None,
            total_process_time: Duration::default(),
            total_storage_stats: Statistics::default(),
            scan_process_time_ns: 0,
            slow_log_threshold,
            req_ctx,
            req_tag,
            resource_group,
            buckets: None,
            _phantom: PhantomData,
        }
    }

    pub(super) fn sample_unary_suspend(&mut self) -> Option<Arc<TaskWaitTrace>> {
        if !rand::random::<u32>().is_multiple_of(SUSPEND_SAMPLE_RATE) {
            return None;
        }
        Some(self.start_suspend_sample())
    }

    fn start_suspend_sample(&mut self) -> Arc<TaskWaitTrace> {
        let trace = Arc::new(TaskWaitTrace::default());
        self.suspend_sample = Some(Box::new(SuspendSample {
            trace: trace.clone(),
            first_poll: TaskWaitSnapshot::default(),
            gaps: 0,
        }));
        trace
    }

    // Called synchronously when the tracked handler returns Ready. Dropping a
    // cancelled handler or failing before its first poll does not report a sample.
    pub(super) fn report_unary_suspend(&mut self) {
        if let Some(sample) = self.suspend_sample.take() {
            sample.report(&self.resource_group, self.total_suspend_time);
        }
    }

    pub fn adjust_snapshot_type(&mut self, region_cache_engine: bool) {
        if region_cache_engine {
            if self.req_tag == ReqTag::select {
                self.req_tag = ReqTag::select_by_in_memory_engine;
            } else if self.req_tag == ReqTag::index {
                self.req_tag = ReqTag::index_by_in_memory_engine;
            }
        }
    }

    pub fn on_scheduled(&mut self) {
        assert_eq!(self.current_stage, TrackerState::Initialized);
        let now = Instant::now();
        self.schedule_wait_time = now - self.request_begin_at;
        with_tls_tracker(|tracker| {
            tracker.metrics.read_pool_schedule_wait_nanos =
                self.schedule_wait_time.as_nanos() as u64;
        });
        self.current_stage = TrackerState::Scheduled(now);
    }

    pub fn on_snapshot_finished(&mut self) {
        if let TrackerState::Scheduled(at) = self.current_stage {
            let now = Instant::now();
            self.snapshot_wait_time = now - at;
            self.wait_time = now - self.request_begin_at;
            self.current_stage = TrackerState::SnapshotRetrieved(now);
        } else {
            unreachable!()
        }
    }

    pub fn on_begin_all_items(&mut self) {
        if let TrackerState::SnapshotRetrieved(at) = self.current_stage {
            let now = Instant::now();
            self.handler_build_time = now - at;
            self.current_stage = TrackerState::AllItemsBegan;
        } else {
            unreachable!()
        }
    }

    pub fn on_begin_item(&mut self) {
        let now = Instant::now();
        match self.current_stage {
            TrackerState::AllItemsBegan => {
                if let Some(sample) = &mut self.suspend_sample {
                    // Between the first and final handler polls, the task can
                    // only wait for a wake or a worker during a handler gap.
                    // Subtract the first snapshot to exclude initial dispatch
                    // and any waits for the snapshot or permit before this poll.
                    sample.first_poll = sample.trace.snapshot();
                }
            }
            TrackerState::ItemFinished(at) => {
                if let Some(sample) = &mut self.suspend_sample {
                    sample.gaps += 1;
                }
                self.item_suspend_time = now - at;
                self.total_suspend_time += self.item_suspend_time;
                self.wait_time += self.item_suspend_time;
            }
            _ => unreachable!(),
        }

        self.current_stage = TrackerState::ItemBegan(now);
    }

    pub fn on_finish_item(&mut self, some_storage_stats: Option<Statistics>) {
        if let TrackerState::ItemBegan(at) = self.current_stage {
            let now = Instant::now();
            self.item_process_time = now - at;
            self.total_process_time += self.item_process_time;
            if let Some(storage_stats) = some_storage_stats {
                self.total_storage_stats.add(&storage_stats);
            }
            self.current_stage = TrackerState::ItemFinished(now);
        } else {
            unreachable!()
        }
    }

    fn on_poll_begin(&mut self) {
        self.with_perf_context(|perf_context| {
            perf_context.start_observe();
        });
    }

    fn on_poll_finish(&mut self) {
        let delta = self.with_perf_context(|perf_context| {
            perf_context.report_metrics(&[get_tls_tracker_token()])
        });
        record_rocksdb_block_read_count(delta.block_read_count);
    }

    pub fn poll_perf_context_tracker(&mut self) -> impl FutureTrack + '_ {
        PollPerfContextTracker { tracker: self }
    }

    pub fn collect_storage_statistics(&mut self, storage_stats: Statistics) {
        self.total_storage_stats.add(&storage_stats);
    }

    pub fn collect_scan_process_time(&mut self, exec_summary: ExecSummary) {
        self.scan_process_time_ns = exec_summary.time_processed_ns as u64;
    }

    /// Get current item's ExecDetail according to previous collected metrics.
    /// TiDB asks for ExecDetail to be printed in its log.
    /// WARN: TRY BEST NOT TO USE THIS FUNCTION.
    pub fn get_item_exec_details(&self) -> (kvrpcpb::ExecDetails, kvrpcpb::ExecDetailsV2) {
        if let TrackerState::ItemFinished(_) = self.current_stage {
            self.exec_details(self.item_process_time, self.item_suspend_time)
        } else {
            unreachable!()
        }
    }

    /// Get ExecDetail according to previous collected metrics.
    /// TiDB asks for ExecDetail to be printed in its log.
    pub fn get_exec_details(&self) -> (kvrpcpb::ExecDetails, kvrpcpb::ExecDetailsV2) {
        if let TrackerState::ItemFinished(_) = self.current_stage {
            // TODO: Separate process time and suspend time
            self.exec_details(self.total_process_time, self.total_suspend_time)
        } else {
            unreachable!()
        }
    }

    fn exec_details(
        &self,
        process_time: Duration,
        suspend_time: Duration,
    ) -> (kvrpcpb::ExecDetails, kvrpcpb::ExecDetailsV2) {
        // For compatibility, ExecDetails field is still filled.
        let mut exec_details = kvrpcpb::ExecDetails::default();

        // TimeDetail is deprecated, we only keep it for backward compatibility.
        let mut td = kvrpcpb::TimeDetail::default();
        td.set_process_wall_time_ms(time::duration_to_ms(process_time));
        td.set_wait_wall_time_ms(time::duration_to_ms(self.wait_time));
        td.set_kv_read_wall_time_ms(self.scan_process_time_ns / 1_000_000);
        exec_details.set_time_detail(td.clone());

        let detail = self.total_storage_stats.scan_detail();
        exec_details.set_scan_detail(detail);

        let mut td_v2 = kvrpcpb::TimeDetailV2::default();
        td_v2.set_process_wall_time_ns(process_time.as_nanos() as u64);
        td_v2.set_process_suspend_wall_time_ns(suspend_time.as_nanos() as u64);
        td_v2.set_wait_wall_time_ns(self.wait_time.as_nanos() as u64);
        td_v2.set_kv_read_wall_time_ns(self.scan_process_time_ns);

        let mut exec_details_v2 = kvrpcpb::ExecDetailsV2::default();
        exec_details_v2.set_time_detail(td);
        exec_details_v2.set_time_detail_v2(td_v2);

        let mut detail_v2 = ScanDetailV2::default();
        detail_v2.set_processed_versions(self.total_storage_stats.write.processed_keys as u64);
        detail_v2.set_processed_versions_size(self.total_storage_stats.processed_size as u64);
        detail_v2.set_total_versions(self.total_storage_stats.write.total_op_count() as u64);
        with_tls_tracker(|tracker| tracker.write_scan_detail(&mut detail_v2));
        exec_details_v2.set_scan_detail_v2(detail_v2);
        with_tls_tracker(|tracker| tracker.write_ru_v2(exec_details_v2.mut_ru_v2()));

        (exec_details, exec_details_v2)
    }

    pub fn on_finish_all_items(&mut self) {
        match self.current_stage {
            TrackerState::AllItemsBegan => {}
            TrackerState::ItemFinished(_) => {}
            _ => unreachable!(),
        }

        self.req_lifetime = Instant::now() - self.request_begin_at;
        self.current_stage = TrackerState::AllItemFinished;
        self.track();
    }

    fn track(&mut self) {
        if self.current_stage != TrackerState::AllItemFinished {
            return;
        }

        let total_storage_stats = std::mem::take(&mut self.total_storage_stats);
        if let Some(sample) = self.queue_sample.take() {
            let ctx = &self.req_ctx.context;
            let stmt = ctx.get_source_stmt();
            sample.finish(CopQueueSummary {
                read_ts: self.req_ctx.txn_start_ts.into_inner(),
                source_ts: stmt.get_start_ts(),
                connection: stmt.get_connection_id(),
                statement: stmt.get_stmt_id(),
                store: ctx.get_peer().get_store_id(),
                region: ctx.get_region_id(),
                rg: ctx
                    .get_resource_control_context()
                    .get_resource_group_name()
                    .to_owned(),
                lifetime: self.req_lifetime,
                snapshot_wait: self.snapshot_wait_time,
                process: self.total_process_time,
            });
        }

        if (self.total_process_time + self.total_suspend_time) > self.slow_log_threshold {
            let first_range = self.req_ctx.ranges.first();
            let some_table_id = first_range.as_ref().map(|range| {
                tidb_query_datatype::codec::table::decode_table_id(range.get_start())
                    .unwrap_or_default()
            });

            let source_stmt = self.req_ctx.context.get_source_stmt();
            with_tls_tracker(|tracker| {
                let mut req_tag = ResourceGroupTag::new();
                req_tag
                    .merge_from_bytes(&tracker.req_info.resource_group_tag)
                    .unwrap_or_default();
                info!(#"slow_log", "slow-query";
                    "connection_id" => source_stmt.get_connection_id(),
                    "session_alias" => source_stmt.get_session_alias(),
                    "query_digest" => hex::encode(req_tag.get_sql_digest()),
                    "region_id" => &self.req_ctx.context.get_region_id(),
                    "remote_host" => &self.req_ctx.peer,
                    "total_lifetime" => ?self.req_lifetime,
                    "wait_time" => ?self.wait_time,
                    "wait_time.schedule" => ?self.schedule_wait_time,
                    "wait_time.snapshot" => ?self.snapshot_wait_time,
                    "wait_time.suspend" => ?self.total_suspend_time,
                    "handler_build_time" => ?self.handler_build_time,
                    "total_process_time" => ?self.total_process_time,
                    "txn_start_ts" => self.req_ctx.txn_start_ts,
                    "table_id" => some_table_id,
                    "tag" => self.req_tag.get_str(),
                    "scan.is_desc" => self.req_ctx.is_desc_scan,
                    "scan.processed" => total_storage_stats.write.processed_keys,
                    "scan.processed_size" => total_storage_stats.processed_size,
                    "scan.total" => total_storage_stats.write.total_op_count(),
                    "scan.ranges" => self.req_ctx.ranges.len(),
                    "scan.range.first" => ?first_range,
                    "perf_stats.block_cache_hit_count" => tracker.metrics.block_cache_hit_count,
                    "perf_stats.block_read_count" => tracker.metrics.block_read_count,
                    "perf_stats.block_read_byte" => tracker.metrics.block_read_byte,
                    "perf_stats.internal_key_skipped_count"
                        => tracker.metrics.internal_key_skipped_count,
                    "perf_stats.internal_delete_skipped_count"
                        => tracker.metrics.deleted_key_skipped_count,
                )
            });
        }

        // req time
        COPR_REQ_HISTOGRAM_STATIC
            .get(self.req_tag)
            .observe(time::duration_to_sec(self.req_lifetime));

        // total wait time
        COPR_REQ_WAIT_TIME_STATIC
            .get(self.req_tag)
            .all
            .observe(time::duration_to_sec(self.wait_time));
        // Only `schedule` and `snapshot` are split out per group: they are the
        // two waits a co-tenant can inflict, `all` is their sum plus suspend.
        COPR_REQ_WAIT_TIME_BY_GROUP
            .with_label_values(&[&self.resource_group, WaitType::all.get_str()])
            .observe(time::duration_to_sec(self.wait_time));

        // schedule wait time
        COPR_REQ_WAIT_TIME_STATIC
            .get(self.req_tag)
            .schedule
            .observe(time::duration_to_sec(self.schedule_wait_time));
        COPR_REQ_WAIT_TIME_BY_GROUP
            .with_label_values(&[&self.resource_group, WaitType::schedule.get_str()])
            .observe(time::duration_to_sec(self.schedule_wait_time));

        // snapshot wait time
        COPR_REQ_WAIT_TIME_STATIC
            .get(self.req_tag)
            .snapshot
            .observe(time::duration_to_sec(self.snapshot_wait_time));
        COPR_REQ_WAIT_TIME_BY_GROUP
            .with_label_values(&[&self.resource_group, WaitType::snapshot.get_str()])
            .observe(time::duration_to_sec(self.snapshot_wait_time));

        // suspend wait time
        COPR_REQ_WAIT_TIME_STATIC
            .get(self.req_tag)
            .suspend
            .observe(time::duration_to_sec(self.total_suspend_time));

        // handler build time
        COPR_REQ_HANDLER_BUILD_TIME_STATIC
            .get(self.req_tag)
            .observe(time::duration_to_sec(self.handler_build_time));

        // handle time
        COPR_REQ_HANDLE_TIME_STATIC
            .get(self.req_tag)
            .observe(time::duration_to_sec(self.total_process_time));

        // scan keys
        COPR_SCAN_KEYS_STATIC
            .get(self.req_tag)
            .total
            .observe(total_storage_stats.write.total_op_count() as f64);
        COPR_SCAN_KEYS_STATIC
            .get(self.req_tag)
            .processed_keys
            .observe(total_storage_stats.write.processed_keys as f64);

        tls_collect_scan_details(self.req_tag, &total_storage_stats);

        let peer = self.req_ctx.context.get_peer();
        let region_id = self.req_ctx.context.get_region_id();
        let start_key = Key::from_raw(&self.req_ctx.lower_bound);
        let end_key = Key::from_raw(&self.req_ctx.upper_bound);
        let reverse_scan = self.req_ctx.is_desc_scan.unwrap_or(false);

        // only collect metrics for select and index, exclude transient read flow such
        // like analyze and checksum.
        if self.req_tag == ReqTag::select
            || self.req_tag == ReqTag::index
            || self.req_tag == ReqTag::select_by_in_memory_engine
            || self.req_tag == ReqTag::index_by_in_memory_engine
        {
            tls_collect_query(
                region_id,
                peer,
                start_key.as_encoded(),
                end_key.as_encoded(),
                reverse_scan,
            );
            tls_collect_read_flow(
                self.req_ctx.context.get_region_id(),
                Some(start_key.as_encoded()),
                Some(end_key.as_encoded()),
                &total_storage_stats,
                self.buckets.as_ref(),
            );
        }

        // Track MVCC read activity for compaction prioritization
        // Use internal_key_skipped_count + internal_delete_skipped_count as proxy for
        // MVCC versions scanned
        with_tls_tracker(|tracker| {
            let versions_scanned = tracker.metrics.internal_key_skipped_count
                + tracker.metrics.deleted_key_skipped_count;
            if versions_scanned > 0 {
                use crate::storage::mvcc::mvcc_read_tracker::MVCC_READ_TRACKER;
                if let Some(tracker) = MVCC_READ_TRACKER.get() {
                    tracker.record_read(region_id, versions_scanned);
                }
            }
        });

        self.current_stage = TrackerState::Tracked;
    }

    fn with_perf_context<F, T>(&self, f: F) -> T
    where
        F: FnOnce(&mut Box<dyn PerfContext>) -> T,
    {
        thread_local! {
            static SELECT: RefCell<Option<Box<dyn PerfContext>>> = RefCell::new(None);
            static SELECT_BY_IN_MEMORY_ENGINE: RefCell<Option<Box<dyn PerfContext>>> = RefCell::new(None);
            static INDEX: RefCell<Option<Box<dyn PerfContext>>> = RefCell::new(None);
            static INDEX_BY_IN_MEMORY_ENGINE: RefCell<Option<Box<dyn PerfContext>>> = RefCell::new(None);
            static ANALYZE_TABLE: RefCell<Option<Box<dyn PerfContext>>> = RefCell::new(None);
            static ANALYZE_INDEX: RefCell<Option<Box<dyn PerfContext>>> = RefCell::new(None);
            static ANALYZE_FULL_SAMPLING: RefCell<Option<Box<dyn PerfContext>>> = RefCell::new(None);
            static CHECKSUM_TABLE: RefCell<Option<Box<dyn PerfContext>>> = RefCell::new(None);
            static CHECKSUM_INDEX: RefCell<Option<Box<dyn PerfContext>>> = RefCell::new(None);
            static TEST: RefCell<Option<Box<dyn PerfContext>>> = RefCell::new(None);
        }
        let tls_cell = match self.req_tag {
            ReqTag::select => &SELECT,
            ReqTag::select_by_in_memory_engine => &SELECT_BY_IN_MEMORY_ENGINE,
            ReqTag::index => &INDEX,
            ReqTag::index_by_in_memory_engine => &INDEX_BY_IN_MEMORY_ENGINE,
            ReqTag::analyze_table => &ANALYZE_TABLE,
            ReqTag::analyze_index => &ANALYZE_INDEX,
            ReqTag::analyze_full_sampling => &ANALYZE_FULL_SAMPLING,
            ReqTag::checksum_table => &CHECKSUM_TABLE,
            ReqTag::checksum_index => &CHECKSUM_INDEX,
            ReqTag::test => &TEST,
        };
        tls_cell.with(|c| {
            let mut c = c.borrow_mut();
            let perf_context: &mut Box<dyn PerfContext> = c.get_or_insert_with(|| {
                Box::new(E::Local::get_perf_context(
                    PerfLevel::Uninitialized,
                    PerfContextKind::Coprocessor(self.req_tag.get_str()),
                )) as Box<dyn PerfContext>
            });
            f(perf_context)
        })
    }
}

impl<E: Engine> FutureTrack for &mut Tracker<E> {
    fn on_poll_begin(&mut self) {
        self.on_begin_item();
        Tracker::on_poll_begin(self);
    }

    fn on_poll_finish(&mut self) {
        Tracker::on_poll_finish(self);
        self.on_finish_item(None);
    }
}

struct PollPerfContextTracker<'a, E: Engine> {
    tracker: &'a mut Tracker<E>,
}

impl<E: Engine> FutureTrack for PollPerfContextTracker<'_, E> {
    fn on_poll_begin(&mut self) {
        self.tracker.on_poll_begin();
    }

    fn on_poll_finish(&mut self) {
        self.tracker.on_poll_finish();
    }
}

impl<E: Engine> Drop for Tracker<E> {
    /// `Tracker` may be dropped without even calling `on_begin_all_items`. For
    /// example, if get snapshot failed. So we fast-forward if some steps
    /// are missing.
    fn drop(&mut self) {
        if self.current_stage == TrackerState::Initialized {
            self.on_scheduled();
        }
        if let TrackerState::Scheduled(_) = self.current_stage {
            self.on_snapshot_finished();
        }
        if let TrackerState::SnapshotRetrieved(_) = self.current_stage {
            self.on_begin_all_items();
        }
        if let TrackerState::ItemBegan(_) = self.current_stage {
            self.on_finish_item(None);
        }
        if self.current_stage == TrackerState::AllItemsBegan {
            self.on_finish_all_items();
        }
        if let TrackerState::ItemFinished(_) = self.current_stage {
            self.on_finish_all_items();
        }

        if self.current_stage != TrackerState::AllItemFinished
            && self.req_ctx.deadline.check().is_err()
        {
            // record deadline exceeded error log.
            let total_lifetime = self.request_begin_at.saturating_elapsed();
            let source_stmt = self.req_ctx.context.get_source_stmt();
            let first_range = self.req_ctx.ranges.first();
            let some_table_id = first_range.as_ref().map(|range| {
                tidb_query_datatype::codec::table::decode_table_id(range.get_start())
                    .unwrap_or_default()
            });
            warn!("query deadline exceeded";
                "current_stage" => ?self.current_stage,
                "connection_id" => source_stmt.get_connection_id(),
                "session_alias" => source_stmt.get_session_alias(),
                "region_id" => &self.req_ctx.context.get_region_id(),
                "remote_host" => &self.req_ctx.peer,
                "total_lifetime" => ?total_lifetime,
                "wait_time" => ?self.wait_time,
                "wait_time.schedule" => ?self.schedule_wait_time,
                "wait_time.snapshot" => ?self.snapshot_wait_time,
                "wait_time.suspend" => ?self.total_suspend_time,
                "handler_build_time" => ?self.handler_build_time,
                "total_process_time" => ?self.total_process_time,
                "txn_start_ts" => self.req_ctx.txn_start_ts,
                "table_id" => some_table_id,
                "tag" => self.req_tag.get_str(),
            );
        }
    }
}

impl<E: Engine> HeapSize for Tracker<E> {
    fn approximate_heap_size(&self) -> usize {
        self.req_ctx.approximate_heap_size()
            + self.suspend_sample.as_ref().map_or(0, |_| {
                size_of::<SuspendSample>() + size_of::<TaskWaitTrace>() + 2 * size_of::<usize>()
            })
            + self
                .buckets
                .as_ref()
                .map_or(0, |b| b.approximate_heap_size())
    }
}

#[cfg(test)]
mod suspend_trace_tests;

#[cfg(test)]
mod tests {
    use std::{
        future::Future,
        pin::Pin,
        sync::Arc,
        task::{Context as TaskContext, Poll},
        thread,
        time::Duration,
        vec,
    };

    use futures::executor::block_on;
    use kvproto::kvrpcpb;
    use pd_client::BucketMeta;
    use tikv_kv::{RocksEngine, destroy_tls_engine, set_tls_engine};
    use tikv_util::resource_control::DEFAULT_RESOURCE_GROUP_NAME;
    use tracker::track;

    use super::{PerfLevel, ReqTag, TLS_COP_METRICS, TimeStamp, Tracker};
    use crate::{
        coprocessor::ReqContextInner,
        storage::{Statistics, TestEngineBuilder},
    };

    struct TwoPollFuture {
        first_poll: bool,
    }

    impl Future for TwoPollFuture {
        type Output = ();

        fn poll(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Self::Output> {
            thread::sleep(Duration::from_millis(20));
            if self.first_poll {
                self.first_poll = false;
                cx.waker().wake_by_ref();
                Poll::Pending
            } else {
                Poll::Ready(())
            }
        }
    }

    #[test]
    fn test_dropped_handler_does_not_report_suspend_sample() {
        let group = "cop_suspend_trace_cancelled";
        let requests = super::COPR_SAMPLED_SUSPEND_EVENTS.with_label_values(&[group, "request"]);
        let before = requests.get();
        let mut tracker = Tracker::<RocksEngine>::new(
            ReqContextInner::default_for_test().into(),
            ReqTag::test,
            Duration::from_secs(60),
            group.to_owned(),
        );
        let _trace = tracker.start_suspend_sample();
        tracker.on_scheduled();
        tracker.on_snapshot_finished();
        tracker.on_begin_all_items();
        tracker.on_begin_item();
        tracker.on_finish_item(None);
        drop(tracker);
        super::tls_flush_suspend();
        assert_eq!(requests.get(), before);
    }

    #[test]
    fn test_streaming_item_process_time_spans_multiple_polls() {
        set_tls_engine(TestEngineBuilder::new().build().unwrap());

        let req_ctx_inner = ReqContextInner::new(
            kvrpcpb::Context::default(),
            vec![],
            Duration::from_secs(0),
            None,
            None,
            TimeStamp::max(),
            None,
            PerfLevel::EnableCount,
            false,
        );
        let mut tracker: Tracker<RocksEngine> = Tracker::new(
            req_ctx_inner.into(),
            ReqTag::select,
            Duration::default(),
            DEFAULT_RESOURCE_GROUP_NAME.to_owned(),
        );
        tracker.on_scheduled();
        tracker.on_snapshot_finished();
        tracker.on_begin_all_items();
        tracker.on_begin_item();

        block_on(track(
            TwoPollFuture { first_poll: true },
            tracker.poll_perf_context_tracker(),
        ));
        tracker.on_finish_item(None);

        assert!(tracker.item_process_time >= Duration::from_millis(35));
        assert_eq!(tracker.total_process_time, tracker.item_process_time);

        tracker.on_finish_all_items();
        drop(tracker);
        unsafe { destroy_tls_engine::<RocksEngine>() };
    }

    #[test]
    fn test_track() {
        let check = move |tag: ReqTag, flow: u64| {
            let mut context = kvrpcpb::Context::default();
            context.set_region_id(1);
            let mut req_ctx_inner = ReqContextInner::new(
                context,
                vec![],
                Duration::from_secs(0),
                None,
                None,
                TimeStamp::max(),
                None,
                PerfLevel::EnableCount,
                false,
            );

            req_ctx_inner.lower_bound = vec![
                116, 128, 0, 0, 0, 0, 0, 0, 184, 95, 114, 128, 0, 0, 0, 0, 0, 70, 67,
            ];
            req_ctx_inner.upper_bound = vec![
                116, 128, 0, 0, 0, 0, 0, 0, 184, 95, 114, 128, 0, 0, 0, 0, 0, 70, 167,
            ];
            let mut track: Tracker<RocksEngine> = Tracker::new(
                req_ctx_inner.into(),
                tag,
                Duration::default(),
                DEFAULT_RESOURCE_GROUP_NAME.to_owned(),
            );
            let mut bucket = BucketMeta::default();
            bucket.region_id = 1;
            bucket.version = 1;
            bucket.keys = vec![
                vec![
                    116, 128, 0, 0, 0, 0, 0, 0, 255, 179, 95, 114, 128, 0, 0, 0, 0, 255, 0, 175,
                    155, 0, 0, 0, 0, 0, 250,
                ],
                vec![
                    116, 128, 0, 255, 255, 255, 255, 255, 255, 254, 0, 0, 0, 0, 0, 0, 0, 248,
                ],
            ];
            bucket.sizes = vec![10];
            track.buckets = Some(Arc::new(bucket));

            let mut stat = Statistics::default();
            stat.write.flow_stats.read_keys = 10;
            track.total_storage_stats = stat;

            track.track();
            drop(track);
            TLS_COP_METRICS.with(|m| {
                if flow > 0 {
                    assert_eq!(
                        flow as usize,
                        m.borrow()
                            .local_read_stats()
                            .region_infos
                            .get(&1)
                            .unwrap()
                            .flow
                            .read_keys
                    );
                    assert_eq!(
                        flow,
                        m.borrow()
                            .local_read_stats()
                            .region_buckets
                            .get(&1)
                            .unwrap()
                            .stats
                            .read_keys[0]
                    );
                } else {
                    assert!(!m.borrow().local_read_stats().region_infos.contains_key(&1));
                    assert!(
                        !m.borrow()
                            .local_read_stats()
                            .region_buckets
                            .contains_key(&1)
                    );
                }

                m.borrow_mut().clear();
            });
        };
        check(ReqTag::select, 10);
        check(ReqTag::analyze_full_sampling, 0);
    }
}
