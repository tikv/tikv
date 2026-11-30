// Copyright 2016 TiKV Project Authors. Licensed under Apache-2.0.

use std::{cell::RefCell, mem, sync::Arc, time::Duration};

use ::tracker::{GLOBAL_TRACKERS, TrackerToken};
use collections::HashMap;
use kvproto::{metapb, pdpb::QueryKind};
use lazy_static::lazy_static;
use pd_client::{BucketMeta, RegionWriteCfCopDetail};
use prometheus::*;
use prometheus_static_metric::*;
use raftstore::store::{ReadStats, util::build_key_range};
use resource_metering::record_network_out_bytes;
use tikv_util::memory::MemoryQuota;
use yatp::task::future::TaskWaitSnapshot;

use crate::{
    server::metrics::{GcKeysCF, GcKeysDetail},
    storage::{FlowStatsReporter, Statistics},
};

make_auto_flush_static_metric! {
    pub label_enum ReqTag {
        select,
        select_by_in_memory_engine,
        index,
        index_by_in_memory_engine,
        // For AnalyzeType::{TypeColumn,TypeMixed}.
        analyze_table,
        // For AnalyzeType::{TypeIndex,TypeCommonHandle}.
        analyze_index,
        // For AnalyzeType::TypeFullSampling.
        analyze_full_sampling,
        checksum_table,
        checksum_index,
        test,
    }

    pub label_enum CF {
        default,
        lock,
        write,
    }

    pub label_enum ScanKeysKind {
        processed_keys,
        total,
    }

    pub label_enum ScanKind {
        processed_keys,
        get,
        next,
        prev,
        seek,
        seek_for_prev,
        over_seek_bound,
        next_tombstone,
        prev_tombstone,
        seek_tombstone,
        seek_for_prev_tombstone,
        raw_value_tombstone,
        hit_missing_range,
        cache_missing_range,
    }

    pub label_enum WaitType {
        all,
        schedule,
        snapshot,
        suspend,
    }

    pub label_enum MemLockCheckResult {
        unlocked,
        locked,
    }

    pub struct CoprReqHistogram: LocalHistogram {
        "req" => ReqTag,
    }

    pub struct ReqWaitHistogram: LocalHistogram {
        "req" => ReqTag,
        "type" => WaitType,
    }

    pub struct CoprScanKeysHistogram: LocalHistogram {
        "req" => ReqTag,
        "kind" => ScanKeysKind,
    }

    pub struct CoprScanDetails : LocalIntCounter {
        "req" => ReqTag,
        "cf" => CF,
        "tag" => ScanKind,
    }

    pub label_enum AnalyzeMetricKind {
        read_iops,
        read_total_op_count,
        next_batch_count,
    }

    pub struct AnalyzeLocalCounters: LocalIntCounter {
        "metric" => AnalyzeMetricKind,
    }

    pub struct MemLockCheckHistogramVec: LocalHistogram {
        "result" => MemLockCheckResult,
    }
}

lazy_static! {
    pub static ref COPR_REQ_HISTOGRAM_VEC: HistogramVec = register_histogram_vec!(
        "tikv_coprocessor_request_duration_seconds",
        "Bucketed histogram of coprocessor request duration",
        &["req"],
        exponential_buckets(0.00001, 2.0, 26).unwrap()
    )
    .unwrap();
    pub static ref COPR_REQ_HISTOGRAM_STATIC: CoprReqHistogram =
        auto_flush_from!(COPR_REQ_HISTOGRAM_VEC, CoprReqHistogram);
    pub static ref COPR_REQ_HANDLE_TIME: HistogramVec = register_histogram_vec!(
        "tikv_coprocessor_request_handle_seconds",
        "Bucketed histogram of coprocessor handle request duration",
        &["req"],
        exponential_buckets(0.00001, 2.0, 26).unwrap()
    )
    .unwrap();
    pub static ref COPR_REQ_HANDLE_TIME_STATIC: CoprReqHistogram =
        auto_flush_from!(COPR_REQ_HANDLE_TIME, CoprReqHistogram);
    pub static ref COPR_REQ_WAIT_TIME: HistogramVec = register_histogram_vec!(
        "tikv_coprocessor_request_wait_seconds",
        "Bucketed histogram of coprocessor request wait duration",
        &["req", "type"],
        exponential_buckets(0.00001, 2.0, 26).unwrap()
    )
    .unwrap();
    pub static ref COPR_REQ_WAIT_TIME_STATIC: ReqWaitHistogram =
        auto_flush_from!(COPR_REQ_WAIT_TIME, ReqWaitHistogram);
    // Per-group companion to `COPR_REQ_WAIT_TIME`, which is a static metric and
    // so cannot carry a client-supplied group name. The `req` breakdown is dropped to keep the cross product small; `type` is
    // kept because separating schedule from snapshot wait is the whole point.
    // There is no per-group handle-time companion: end-to-end latency per group
    // is already in `tikv_grpc_msg_duration_seconds_by_group`.
    pub static ref COPR_REQ_WAIT_TIME_BY_GROUP: HistogramVec = register_histogram_vec!(
        "tikv_coprocessor_request_wait_seconds_by_group",
        "Bucketed histogram of coprocessor request wait duration per resource group",
        &["resource_group", "type"],
        crate::server::metrics::by_group_wait_buckets()
    )
    .unwrap();
    pub static ref COPR_SAMPLED_SUSPEND_SECONDS: CounterVec = register_counter_vec!(
        "tikv_coprocessor_sampled_suspend_seconds_total",
        "Cumulative handler suspend time for sampled completed unary Cop requests",
        &["resource_group", "stage"]
    )
    .unwrap();
    pub static ref COPR_SAMPLED_SUSPEND_EVENTS: IntCounterVec = register_int_counter_vec!(
        "tikv_coprocessor_sampled_suspend_events_total",
        "Handler suspensions and scheduler events for sampled completed unary Cop requests",
        &["resource_group", "event"]
    )
    .unwrap();
    pub static ref COPR_REQ_HANDLER_BUILD_TIME: HistogramVec = register_histogram_vec!(
        "tikv_coprocessor_request_handler_build_seconds",
        "Bucketed histogram of coprocessor request handler build duration",
        &["req"],
        exponential_buckets(0.00001, 2.0, 26).unwrap()
    )
    .unwrap();
    pub static ref COPR_REQ_HANDLER_BUILD_TIME_STATIC: CoprReqHistogram =
        auto_flush_from!(COPR_REQ_HANDLER_BUILD_TIME, CoprReqHistogram);
    pub static ref COPR_REQ_ERROR: IntCounterVec = register_int_counter_vec!(
        "tikv_coprocessor_request_error",
        "Total number of push down request error.",
        &["reason"]
    )
    .unwrap();
    pub static ref COPR_SCAN_KEYS: HistogramVec = register_histogram_vec!(
        "tikv_coprocessor_scan_keys",
        "Bucketed histogram of coprocessor per request scan keys",
        &["req", "kind"],
        exponential_buckets(1.0, 2.0, 20).unwrap()
    )
    .unwrap();
    pub static ref COPR_SCAN_KEYS_STATIC: CoprScanKeysHistogram =
        auto_flush_from!(COPR_SCAN_KEYS, CoprScanKeysHistogram);
    pub static ref COPR_SCAN_DETAILS: IntCounterVec = register_int_counter_vec!(
        "tikv_coprocessor_scan_details",
        "Bucketed counter of coprocessor scan details for each CF",
        &["req", "cf", "tag"]
    )
    .unwrap();
    pub static ref COPR_SCAN_DETAILS_STATIC: CoprScanDetails =
        auto_flush_from!(COPR_SCAN_DETAILS, CoprScanDetails);
    pub static ref COPR_DAG_REQ_COUNT: IntCounterVec = register_int_counter_vec!(
        "tikv_coprocessor_dag_request_count",
        "Total number of DAG requests",
        &["vec_type"]
    )
    .unwrap();
    pub static ref COPR_RESP_SIZE: IntCounter = register_int_counter!(
        "tikv_coprocessor_response_bytes",
        "Total bytes of response body"
    )
    .unwrap();
    pub static ref COPR_ACQUIRE_SEMAPHORE_TYPE: CoprAcquireSemaphoreTypeCounterVec =
        register_static_int_counter_vec!(
            CoprAcquireSemaphoreTypeCounterVec,
            "tikv_coprocessor_acquire_semaphore_type",
            "The acquire type of the coprocessor semaphore",
            &["type"],
        )
        .unwrap();
    pub static ref COPR_WAITING_FOR_SEMAPHORE: CoprWaitingForSemaphoreGaugeVec =
        register_static_int_gauge_vec!(
            CoprWaitingForSemaphoreGaugeVec,
            "tikv_coprocessor_waiting_for_semaphore",
            "The number of tasks waiting for the semaphore",
            &["group"],
        )
        .unwrap();
    pub static ref COPR_SEMAPHORE_WAIT_TIME: CoprSemaphoreWaitTimeHistogramVec =
        register_static_histogram_vec!(
            CoprSemaphoreWaitTimeHistogramVec,
            "tikv_coprocessor_semaphore_wait_time_duration_seconds",
            "The duration of heavy tasks waiting for the semaphore",
            &["group"],
            exponential_buckets(0.00001, 2.0, 26).unwrap(),
        )
        .unwrap();
    pub static ref MEM_LOCK_CHECK_HISTOGRAM_VEC: HistogramVec =
        register_histogram_vec!(
            "tikv_coprocessor_mem_lock_check_duration_seconds",
            "Duration of memory lock checking for coprocessor",
            &["result"],
            exponential_buckets(1e-6f64, 4f64, 10).unwrap() // 1us ~ 262ms
        )
        .unwrap();
    pub static ref MEM_LOCK_CHECK_HISTOGRAM_VEC_STATIC: MemLockCheckHistogramVec =
        auto_flush_from!(MEM_LOCK_CHECK_HISTOGRAM_VEC, MemLockCheckHistogramVec);
    pub static ref ANALYZE_METRICS_VEC: IntCounterVec = register_int_counter_vec!(
        "tikv_analyze_metrics_total",
        "Analyze execution metrics (read_iops, read_total_op_count, next_batch_count)",
        &["metric"]
    )
    .unwrap();
    pub static ref ANALYZE_METRICS_STATIC: AnalyzeLocalCounters =
        auto_flush_from!(ANALYZE_METRICS_VEC, AnalyzeLocalCounters);
    pub static ref ANALYZE_IOPS_PER_TOTAL_OP_HISTOGRAM: Histogram = register_histogram!(
        "tikv_analyze_iops_per_total_op",
        "Per-batch ratio of analyze block reads to total storage ops",
        exponential_buckets(0.001, 2.0, 16).unwrap()
    )
    .unwrap();
}

make_static_metric! {
    pub label_enum AcquireSemaphoreType {
        unacquired,
        acquired,
    }

    pub label_enum SemaphoreGroupLabel {
        shared,
        background_limited,
    }

    pub struct CoprAcquireSemaphoreTypeCounterVec: IntCounter {
        "type" => AcquireSemaphoreType,
    }

    pub struct CoprWaitingForSemaphoreGaugeVec: IntGauge {
        "group" => SemaphoreGroupLabel,
    }

    pub struct CoprSemaphoreWaitTimeHistogramVec: Histogram {
        "group" => SemaphoreGroupLabel,
    }
}

// Only groups with completed samples since the last flush occupy a worker
// entry.
#[derive(Default)]
struct SuspendCounters {
    idle: Duration,
    queued: Duration,
    other: Duration,
    total: Duration,
    requests: u64,
    gaps: u64,
    requeues: u64,
    inline_repolls: u64,
    over_accounted: u64,
}

impl SuspendCounters {
    fn flush(self, group: &str) {
        for (stage, duration) in [
            ("idle", self.idle),
            ("queued", self.queued),
            ("other", self.other),
            ("total", self.total),
        ] {
            COPR_SAMPLED_SUSPEND_SECONDS
                .with_label_values(&[group, stage])
                .inc_by(duration.as_secs_f64());
        }
        for (event, count) in [
            ("request", self.requests),
            ("gap", self.gaps),
            ("requeue", self.requeues),
            ("inline_repoll", self.inline_repolls),
            ("over_accounted", self.over_accounted),
        ] {
            COPR_SAMPLED_SUSPEND_EVENTS
                .with_label_values(&[group, event])
                .inc_by(count);
        }
    }
}

pub struct CopLocalMetrics {
    suspend: HashMap<String, SuspendCounters>,
    local_scan_details: HashMap<ReqTag, Statistics>,
    local_read_stats: ReadStats,
}

impl CopLocalMetrics {
    fn flush_suspend(&mut self) {
        if !self.suspend.is_empty() {
            for (group, counters) in self.suspend.drain() {
                counters.flush(&group);
            }
        }
    }

    #[cfg(test)]
    pub fn local_read_stats(&self) -> &ReadStats {
        &self.local_read_stats
    }

    #[cfg(test)]
    pub fn clear(&mut self) {
        self.local_read_stats.region_infos.clear();
        self.local_read_stats.region_buckets.clear();
    }
}

thread_local! {
    pub static TLS_COP_METRICS: RefCell<CopLocalMetrics> = RefCell::new(
        CopLocalMetrics {
            suspend: HashMap::default(),
            local_scan_details: HashMap::default(),
            local_read_stats: ReadStats::default(),
        }
    );
}

impl From<GcKeysCF> for CF {
    fn from(cf: GcKeysCF) -> CF {
        match cf {
            GcKeysCF::default => CF::default,
            GcKeysCF::lock => CF::lock,
            GcKeysCF::write => CF::write,
        }
    }
}

impl From<GcKeysDetail> for ScanKind {
    fn from(detail: GcKeysDetail) -> ScanKind {
        match detail {
            GcKeysDetail::processed_keys => ScanKind::processed_keys,
            GcKeysDetail::get => ScanKind::get,
            GcKeysDetail::next => ScanKind::next,
            GcKeysDetail::prev => ScanKind::prev,
            GcKeysDetail::seek => ScanKind::seek,
            GcKeysDetail::seek_for_prev => ScanKind::seek_for_prev,
            GcKeysDetail::over_seek_bound => ScanKind::over_seek_bound,
            GcKeysDetail::next_tombstone => ScanKind::next_tombstone,
            GcKeysDetail::prev_tombstone => ScanKind::prev_tombstone,
            GcKeysDetail::seek_tombstone => ScanKind::seek_tombstone,
            GcKeysDetail::seek_for_prev_tombstone => ScanKind::seek_for_prev_tombstone,
            GcKeysDetail::raw_value_tombstone => ScanKind::raw_value_tombstone,
            GcKeysDetail::hit_missing_range => ScanKind::hit_missing_range,
            GcKeysDetail::cache_missing_range => ScanKind::cache_missing_range,
        }
    }
}

/// Records response data against the coprocessor metrics and request identified
/// by `tracker`.
pub fn record_coprocessor_response_size(resp_size: u64, tracker: TrackerToken) {
    COPR_RESP_SIZE.inc_by(resp_size);
    record_network_out_bytes(resp_size);
    GLOBAL_TRACKERS.with_tracker(tracker, |tracker| {
        tracker.metrics.coprocessor_response_bytes = tracker
            .metrics
            .coprocessor_response_bytes
            .saturating_add(resp_size);
    });
}

pub fn tls_flush<R: FlowStatsReporter>(reporter: &R) {
    TLS_COP_METRICS.with(|m| {
        // Flush Prometheus metrics
        let mut m = m.borrow_mut();
        m.flush_suspend();

        for (req_tag, stat) in m.local_scan_details.drain() {
            for (cf, cf_details) in stat.details_enum().iter() {
                for (tag, count) in cf_details.iter() {
                    COPR_SCAN_DETAILS_STATIC
                        .get(req_tag)
                        .get((*cf).into())
                        .get((*tag).into())
                        .inc_by(*count as u64);
                }
            }
        }

        // Report PD metrics
        if !m.local_read_stats.is_empty() {
            let mut read_stats = ReadStats::default();
            mem::swap(&mut read_stats, &mut m.local_read_stats);
            reporter.report_read_stats(read_stats);
        }
    });
}

pub(crate) fn tls_flush_suspend() {
    TLS_COP_METRICS.with(|m| m.borrow_mut().flush_suspend());
}

pub(super) fn tls_collect_suspend(
    group: &str,
    total: Duration,
    waits: TaskWaitSnapshot,
    gaps: u64,
) {
    TLS_COP_METRICS.with(|m| {
        let mut m = m.borrow_mut();
        let counter = match m.suspend.get_mut(group) {
            Some(counter) => counter,
            None => m.suspend.entry(group.to_owned()).or_default(),
        };
        counter.requests += 1;
        counter.gaps += gaps;
        counter.requeues += waits.enqueues;
        counter.inline_repolls += waits.inline_repolls;
        counter.idle += waits.idle;
        counter.queued += waits.queued;
        counter.total += total;
        // Preserve a discrepancy per request even when other requests have
        // enough residual time to mask it in the worker's aggregate.
        if let Some(other) = total.checked_sub(waits.idle + waits.queued) {
            counter.other += other;
        } else {
            counter.over_accounted += 1;
        }
    });
}

pub fn tls_collect_scan_details(cmd: ReqTag, stats: &Statistics) {
    TLS_COP_METRICS.with(|m| {
        m.borrow_mut()
            .local_scan_details
            .entry(cmd)
            .or_default()
            .add(stats);
    });
}

pub fn tls_collect_read_flow(
    region_id: u64,
    start: Option<&[u8]>,
    end: Option<&[u8]>,
    statistics: &Statistics,
    buckets: Option<&Arc<BucketMeta>>,
) {
    TLS_COP_METRICS.with(|m| {
        let mut m = m.borrow_mut();
        m.local_read_stats.add_flow(
            region_id,
            buckets,
            start,
            end,
            &statistics.write.flow_stats,
            &statistics.data.flow_stats,
            &RegionWriteCfCopDetail::new(
                statistics.write.next,
                statistics.write.prev,
                statistics.write.processed_keys,
            ),
        );
    });
}

pub fn tls_collect_query(
    region_id: u64,
    peer: &metapb::Peer,
    start_key: &[u8],
    end_key: &[u8],
    reverse_scan: bool,
) {
    TLS_COP_METRICS.with(|m| {
        let mut m = m.borrow_mut();
        let key_range = build_key_range(start_key, end_key, reverse_scan);
        m.local_read_stats
            .add_query_num(region_id, peer, key_range, QueryKind::Coprocessor);
    });
}

pub fn register_coprocessor_memory_quota_metrics(source: Arc<MemoryQuota>) {
    struct MemoryQuotaCollector {
        gauges: IntGaugeVec,
        source: Arc<MemoryQuota>,
    }
    impl prometheus::core::Collector for MemoryQuotaCollector {
        fn desc(&self) -> Vec<&prometheus::core::Desc> {
            self.gauges.desc()
        }
        fn collect(&self) -> Vec<prometheus::proto::MetricFamily> {
            self.gauges
                .with_label_values(&["capacity"])
                .set(self.source.capacity() as _);
            self.gauges
                .with_label_values(&["in_use"])
                .set(self.source.in_use() as _);
            self.gauges.collect()
        }
    }
    let gauges = IntGaugeVec::new(
        Opts::new(
            "tikv_coprocessor_memory_quota",
            "Statistics of in_use and capacity of coprocessor memory quota",
        ),
        &["type"],
    )
    .unwrap();
    if let Err(e) =
        prometheus::default_registry().register(Box::new(MemoryQuotaCollector { gauges, source }))
    {
        warn!("register memory quota metrics failed"; "error" => ?e);
    }
}
