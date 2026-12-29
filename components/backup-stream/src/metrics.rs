// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.

use lazy_static::lazy_static;
use prometheus::*;
use prometheus_static_metric::*;
use tikv_util::warn;

use crate::utils::StopWatch;

const SLOW_EVENT_THRESHOLD: f64 = 120.0;

/// Keep queued data charged until the collector writes or discards it.
pub(crate) struct DataMetrics {
    bytes: i64,
    apply: Option<(StopWatch, u64, usize)>,
}

impl DataMetrics {
    pub fn new(bytes: usize, apply: Option<(StopWatch, u64, usize)>) -> Self {
        HEAP_MEMORY.add(bytes as _);
        Self {
            bytes: bytes as _,
            apply,
        }
    }
}

impl Drop for DataMetrics {
    fn drop(&mut self) {
        HEAP_MEMORY.sub(self.bytes);
        let Some((mut sw, region_id, kv_count)) = self.apply.take() else {
            return;
        };
        let time_cost = sw.lap().as_secs_f64();
        if time_cost > SLOW_EVENT_THRESHOLD {
            warn!("write to temp file too slow."; "time_cost" => ?time_cost, "region_id" => %region_id, "len" => %kv_count);
        }
        HANDLE_EVENT_DURATION_HISTOGRAM
            .with_label_values(&["save_to_temp_file"])
            .observe(time_cost);
    }
}

/// The status of a task.
/// The ordering of this imples the priority for presenting to the user.
/// max(TASK_STATUS) of all stores would be probably the state of the task.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum TaskStatus {
    Running = 0,
    Paused,
    Error,
}

pub fn update_task_status(status: TaskStatus, task: &str) {
    let g = TASK_STATUS.with_label_values(&[task]);
    // The state transform graph:
    // ┌─────────┐      ┌────────┐      ┌───────┐
    // │ RUNNING ├──────► PAUSED ├──────► ERROR │
    // └────▲────┘      └───┬────┘      └───┬───┘
    //      └───────────────┴───────────────┘
    if g.get() < status as _ || status == TaskStatus::Running {
        g.set(status as _);
    }
}

pub fn remove_task_status_metric(task: &str) -> Result<()> {
    TASK_STATUS.remove_label_values(&[task])
}

// When adding new metrics, remember to update in the grafana dashboard, for
// example update the tikv_details.dashboard.py.
lazy_static! {
    pub static ref INTERNAL_ACTOR_MESSAGE_HANDLE_DURATION: HistogramVec = register_histogram_vec!(
        "tikv_log_backup_internal_actor_acting_duration_sec",
        "The internal actor message handling duration.",
        &["message"],
        exponential_buckets(0.001, 2.0, 16).unwrap()
    )
    .unwrap();
    pub static ref INITIAL_SCAN_REASON: IntCounterVec = register_int_counter_vec!(
        "tikv_log_backup_initial_scan_reason",
        "The reason of doing initial scanning",
        &["reason"]
    )
    .unwrap();
    pub static ref HANDLE_EVENT_DURATION_HISTOGRAM: HistogramVec = register_histogram_vec!(
        "tikv_log_backup_event_handle_duration_sec",
        "The duration of handling an cmd batch.",
        &["stage"],
        exponential_buckets(0.001, 2.0, 16).unwrap()
    )
    .unwrap();
    pub static ref HANDLE_KV_HISTOGRAM: Histogram = register_histogram!(
        "tikv_log_backup_handle_kv_batch",
        "The total kv pair change handle by the stream backup",
        exponential_buckets(1.0, 2.0, 16).unwrap()
    )
    .unwrap();
    pub static ref INCREMENTAL_SCAN_DISK_READ: Counter = register_counter!(
        "tikv_log_backup_initial_scan_disk_read",
        "The total count of disk read bytes."
    )
    .unwrap();
    pub static ref INCREMENTAL_SCAN_SIZE: Histogram = register_histogram!(
        "tikv_log_backup_incremental_scan_bytes",
        "The size of scanning.",
        exponential_buckets(64.0, 2.0, 16).unwrap()
    )
    .unwrap();
    pub static ref SKIP_KV_COUNTER: Counter = register_counter!(
        "tikv_log_backup_skip_kv_count",
        "The total kv size skipped by the streaming",
    )
    .unwrap();
    pub static ref STREAM_ERROR: IntCounterVec = register_int_counter_vec!(
        "tikv_log_backup_errors",
        "The errors during stream backup.",
        &["type"]
    )
    .unwrap();
    pub static ref STREAM_FATAL_ERROR: IntCounterVec = register_int_counter_vec!(
        "tikv_log_backup_fatal_errors",
        "The errors during stream backup.",
        &["type"]
    )
    .unwrap();
    pub static ref HEAP_MEMORY: IntGauge = register_int_gauge!(
        "tikv_log_backup_heap_memory",
        "The heap memory allocating by stream backup."
    )
    .unwrap();
    pub static ref ON_EVENT_COST_HISTOGRAM: HistogramVec = register_histogram_vec!(
        "tikv_log_backup_on_event_duration_seconds",
        "The time cost of handling events.",
        &["stage"],
        exponential_buckets(0.001, 2.0, 16).unwrap()
    )
    .unwrap();
    pub static ref STORE_CHECKPOINT_TS: IntGaugeVec = register_int_gauge_vec!(
        "tikv_log_backup_store_checkpoint_ts",
        "The checkpoint ts (next backup ts) of task",
        &["task"],
    )
    .unwrap();
    pub static ref FLUSH_DURATION: HistogramVec = register_histogram_vec!(
        "tikv_log_backup_flush_duration_sec",
        "The time cost of flushing a task.",
        &["stage"],
        exponential_buckets(1.0, 2.0, 16).unwrap()
    )
    .unwrap();
    pub static ref FLUSH_FILE_SIZE: Histogram = register_histogram!(
        "tikv_log_backup_flush_file_size",
        "Some statistics of flushing of this run.",
        exponential_buckets(1024.0, 2.0, 16).unwrap()
    )
    .unwrap();
    pub static ref UPLOAD_FILE_SIZE: CounterVec = register_counter_vec!(
        "tikv_log_backup_upload_file_size_bytes",
        "The total size in bytes of files uploaded by log backup.",
        &["type"],
    )
    .unwrap();
    pub static ref INITIAL_SCAN_DURATION: Histogram = register_histogram!(
        "tikv_log_backup_initial_scan_duration_sec",
        "The duration of initial scanning.",
        exponential_buckets(0.001, 2.0, 16).unwrap()
    )
    .unwrap();
    pub static ref SKIP_RETRY: IntCounterVec = register_int_counter_vec!(
        "tikv_log_backup_skip_retry_observe",
        "The reason of giving up observing region when meeting error.",
        &["reason"],
    )
    .unwrap();
    pub static ref INITIAL_SCAN_STAT: IntCounterVec = register_int_counter_vec!(
        "tikv_log_backup_initial_scan_operations",
        "The operations over rocksdb during initial scanning.",
        &["cf", "op"],
    )
    .unwrap();
    pub static ref STREAM_ENABLED: IntCounter = register_int_counter!(
        "tikv_log_backup_enabled",
        "When gt 0, this node enabled streaming."
    )
    .unwrap();
    pub static ref TRACK_REGION: IntGauge = register_int_gauge!(
        "tikv_log_backup_observed_region",
        "the region being observed by the current store.",
    )
    .unwrap();
    static ref TASK_STATUS: IntGaugeVec = register_int_gauge_vec!(
        "tikv_log_backup_task_status",
        "The status of tasks",
        &["task"]
    )
    .unwrap();
    pub static ref PENDING_INITIAL_SCAN_LEN: IntGaugeVec = register_int_gauge_vec!(
        "tikv_log_backup_pending_initial_scan",
        "The pending initial scan",
        &["stage"]
    )
    .unwrap();
    pub static ref MISC_EVENTS: MiscEvents = register_static_int_counter_vec!(
        MiscEvents,
        "tikv_log_backup_misc_events",
        "Events counter, including 'plain' events(i.e. events without extra information).",
        &["name"]
    )
    .unwrap();
    pub static ref MIN_TS_RESOLVE_DURATION: Histogram = register_histogram!(
        "tikv_log_backup_resolve_duration_sec",
        "The duration of resolving.",
        exponential_buckets(0.001, 2.0, 16).unwrap()
    )
    .unwrap();
    pub static ref TEMP_FILE_MEMORY_USAGE: IntGauge = register_int_gauge!(
        "tikv_log_backup_temp_file_memory_usage",
        "The total memory usage of temporary files.",
    )
    .unwrap();
    pub static ref TEMP_FILE_COUNT: IntGauge = register_int_gauge!(
        "tikv_log_backup_temp_file_count",
        "The number of temporary files."
    )
    .unwrap();
    pub static ref TEMP_FILE_SWAP_OUT_BYTES: IntCounter = register_int_counter!(
        "tikv_log_backup_temp_file_swap_out_bytes",
        "The number of total bytes being swapped out to disk."
    )
    .unwrap();
    pub static ref IN_DISK_TEMP_FILE_SIZE: Histogram = register_histogram!(
        "tikv_log_backup_in_disk_temp_file_size",
        "The histogram of the size of the temp files get swapped out in bytes.",
        // The default minimal size of a file being able to be swapped out is 1M.
        exponential_buckets((1024 * 1024) as f64, 2.0, 8).unwrap()
    ).unwrap();
    pub static ref TEMP_FILE_READ_POLL_DURATION: Histogram = register_histogram!(
        "tikv_log_backup_in_disk_temp_file_poll_duration",
        "The duration of polling read temp file.",
        exponential_buckets(0.001, 2.0, 10).unwrap()
    ).unwrap();

    pub static ref STORE_SMALLEST_CHECKPOINT_REGION_ID: IntGauge = register_int_gauge!(
        "tikv_log_backup_store_last_checkpoint_region_id",
        "ID of the region with the smallest checkpoint ts in the store."
    ).unwrap();

    pub static ref STORE_SMALLEST_CHECKPOINT_TS: IntGauge = register_int_gauge!(
        "tikv_log_backup_store_last_checkpoint_ts",
        "The smallest checkpoint ts in the store."
    ).unwrap();

    pub static ref ACTIVE_SUBSCRIPTION_NUMBER: IntGauge = register_int_gauge!(
        "tikv_log_backup_active_subscription_number",
        "The number of active subscriptions from advancer in the store."
    ).unwrap();
}

make_static_metric! {
    pub label_enum MiscEventsName {
        skip_resolve_non_leader,
        skip_resolve_no_subscription,
    }

    pub struct MiscEvents: IntCounter {
        "name" => {
            skip_resolve_non_leader,
            skip_resolve_no_subscription,
        }
    }
}
