// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

#[cfg(any(test, feature = "failpoints"))]
use std::sync::atomic::{AtomicU64, Ordering};
use std::{
    cmp::Reverse,
    collections::BinaryHeap,
    sync::{Arc, Condvar, Mutex, mpsc},
    thread::{Builder as ThreadBuilder, JoinHandle},
    time::{Duration, Instant},
    vec::Vec,
};

use collections::HashMap;
use engine_traits::{
    CF_DEFAULT, CF_WRITE, KvEngine, ManualCompactionOptions, MvccProperties, Range,
    TableProperties, TablePropertiesCollection, UserCollectedProperties,
};
use keys::{enc_end_key, enc_start_key};
use kvproto::metapb::Region;
use prometheus::*;
use prometheus_static_metric::*;
use raftstore::coprocessor::{RegionInfoProvider, split_observer::NoValidSplitKeyNotifier};
use tikv_util::{
    box_err, debug, error, info, sys::thread::StdThreadBuildWrapper,
    thread_name_prefix::COMPACTION_RUNNER_THREAD, warn,
};
use txn_types::TimeStamp;

use super::{
    Error, Result,
    config::{GcConfig, GcWorkerConfigManager},
    gc_worker::GcSafePointProvider,
};

make_static_metric! {
    pub label_enum AutoCompactionDurationType {
        initial_evaluation,
        re_evaluation,
        compact,
    }

    pub struct AutoCompactionDurationHistogramVec: Histogram {
        "type" => AutoCompactionDurationType,
    }


}

// Global variable for testing: stores the region_id of the first candidate
// selected for compaction Used by failpoint tests to verify MVCC-aware
// prioritization
#[cfg(any(test, feature = "failpoints"))]
pub static FIRST_COMPACTION_CANDIDATE_REGION: AtomicU64 = AtomicU64::new(0);

lazy_static::lazy_static! {
    pub static ref AUTO_COMPACTION_DURATION_HISTOGRAM_VEC: AutoCompactionDurationHistogramVec = register_static_histogram_vec!(
        AutoCompactionDurationHistogramVec,
        "tikv_auto_compaction_duration_seconds",
        "Time spent on auto compaction operations",
        &["type"],
        exponential_buckets(0.0001, 2.0, 26).unwrap()
    ).unwrap();

    pub static ref AUTO_COMPACTION_REGIONS_MEET_THRESHOLD_GAUGE: IntGauge = register_int_gauge!(
        "tikv_auto_compaction_regions_meet_threshold",
        "Number of regions that meet the compaction threshold"
    ).unwrap();

    pub static ref AUTO_COMPACTION_PENDING_CANDIDATES_GAUGE: IntGauge = register_int_gauge!(
        "tikv_auto_compaction_pending_candidates",
        "Number of pending compaction candidates"
    ).unwrap();

    pub static ref AUTO_COMPACTION_NUM_TOMBSTONES_HISTOGRAM: Histogram = register_histogram!(
        "tikv_auto_compaction_num_tombstones",
        "Histogram of number of tombstones in compaction candidates",
        exponential_buckets(1.0, 2.0, 20).unwrap()
    ).unwrap();

    pub static ref AUTO_COMPACTION_NUM_DISCARDABLE_HISTOGRAM: Histogram = register_histogram!(
        "tikv_auto_compaction_num_discardable",
        "Histogram of number of discardable MVCC versions in compaction candidates",
        exponential_buckets(1.0, 2.0, 20).unwrap()
    ).unwrap();

    pub static ref AUTO_COMPACTION_MVCC_VERSIONS_SCANNED_HISTOGRAM: Histogram = register_histogram!(
        "tikv_auto_compaction_mvcc_versions_scanned",
        "Histogram of average MVCC versions scanned per request for compaction candidates",
        exponential_buckets(1.0, 2.0, 20).unwrap()
    ).unwrap();

    pub static ref AUTO_COMPACTION_SCORE_HISTOGRAM: Histogram = register_histogram!(
        "tikv_auto_compaction_score",
        "Histogram of compaction scores for candidates",
        exponential_buckets(0.1, 2.0, 20).unwrap()
    ).unwrap();

    pub static ref AUTO_COMPACTION_RECLAIMABLE_BYTES_HISTOGRAM: Histogram = register_histogram!(
        "tikv_auto_compaction_reclaimable_bytes",
        "Histogram of estimated reclaimable bytes in compaction candidates",
        exponential_buckets(1024.0 * 1024.0, 2.0, 20).unwrap()
    ).unwrap();

    pub static ref AUTO_COMPACTION_NO_PROGRESS_TOTAL: IntCounter = register_int_counter!(
        "tikv_auto_compaction_no_progress_total",
        "Number of auto compactions that left the Region's score almost unchanged"
    ).unwrap();

    pub static ref AUTO_COMPACTION_SPLIT_FAILURE_HINTS_TOTAL: IntCounter = register_int_counter!(
        "tikv_auto_compaction_split_failure_hints_total",
        "Number of no-valid-split-key hints received by auto compaction"
    ).unwrap();

    pub static ref AUTO_COMPACTION_SPLIT_FAILURE_HINTS_COALESCED_TOTAL: IntCounter = register_int_counter!(
        "tikv_auto_compaction_split_failure_hints_coalesced_total",
        "Number of no-valid-split-key hints coalesced with an existing hint"
    ).unwrap();

    pub static ref AUTO_COMPACTION_SPLIT_FAILURE_HINTS_DROPPED_TOTAL: IntCounter = register_int_counter!(
        "tikv_auto_compaction_split_failure_hints_dropped_total",
        "Number of no-valid-split-key hints dropped by bounded auto-compaction admission"
    ).unwrap();

    pub static ref AUTO_COMPACTION_SPLIT_FAILURE_TRIGGERED_ROUNDS_TOTAL: IntCounter = register_int_counter!(
        "tikv_auto_compaction_split_failure_triggered_rounds_total",
        "Number of auto-compaction scan rounds woken by no-valid-split-key hints"
    ).unwrap();

}

/// A candidate for compaction with its priority score
#[derive(Debug, Clone)]
pub struct CompactionCandidate {
    pub score: f64,
    pub num_tombstones: u64,  // RocksDB tombstones
    pub num_discardable: u64, // Estimated discardable TiKV MVCC versions
    pub num_total_entries: u64,
    pub num_rows: u64, // TiKV rows
    pub estimated_reclaimable_bytes: u64,
    pub mvcc_versions_scanned: u64, /* Average MVCC versions scanned per request from online
                                     * traffic (indicates read overhead) */
    pub region: Region,
    /// Breaks score ties randomly. Many Regions can share a score, such as
    /// `UNMEASURED_RECLAIMABLE_SCORE`, and without this the bounded heap would
    /// keep the same first Regions in key order every round.
    pub tiebreak: u64,
}

/// Converts estimated reclaimable bytes to MiB-sized score units. Keeping the
/// score near the scale of the existing row-based score allows the optional
/// MVCC read-activity score to remain meaningful when the two are combined.
const RECLAIMABLE_BYTES_PER_SCORE: f64 = 1024.0 * 1024.0;

/// Base score of an admitted candidate whose range properties show no
/// reclaimable bytes, e.g. a Region smaller than one range-properties sample.
/// It equals the score of one reclaimable byte, so the Region stays a candidate
/// but ranks below every Region with a larger measured estimate.
const UNMEASURED_RECLAIMABLE_SCORE: f64 = 1.0 / RECLAIMABLE_BYTES_PER_SCORE;

/// A compaction that leaves a candidate with at least this fraction of its
/// score made no progress.
const NO_PROGRESS_SCORE_RATIO: f64 = 0.8;

/// Longest time a Region that makes no progress is skipped, unless the check
/// interval is longer.
const MAX_NO_PROGRESS_BACKOFF: Duration = Duration::from_secs(60 * 60);

/// Minimum interval between split-failure-triggered full-store scans. Hints are
/// coalesced, but this cooldown still bounds the metadata work caused by a
/// burst of `NO_VALID_SPLIT_KEY` results.
const MIN_GAP_BETWEEN_SPLIT_FAILURE_ROUNDS: Duration = Duration::from_secs(30);

#[derive(Default)]
struct CompactionControlState {
    stopped: bool,
    split_failure_pending: bool,
    gc_safe_point: u64,
    last_triggered_safe_point: Option<u64>,
}

#[derive(Default)]
pub(super) struct CompactionControl {
    state: Mutex<CompactionControlState>,
    /// Wakes the runner when a coalesced split-failure hint or stop request is
    /// available. The associated state mutex is always checked in a loop to
    /// handle spurious wake-ups.
    wake_up: Condvar,
}

impl CompactionControl {
    /// Initializes metrics before this control is exposed to the raftstore
    /// request path. Counter increments after initialization are lock-free.
    pub(super) fn initialize_metrics() {
        lazy_static::initialize(&AUTO_COMPACTION_SPLIT_FAILURE_HINTS_TOTAL);
        lazy_static::initialize(&AUTO_COMPACTION_SPLIT_FAILURE_HINTS_COALESCED_TOTAL);
        lazy_static::initialize(&AUTO_COMPACTION_SPLIT_FAILURE_HINTS_DROPPED_TOTAL);
        lazy_static::initialize(&AUTO_COMPACTION_SPLIT_FAILURE_TRIGGERED_ROUNDS_TOTAL);
    }

    /// Waits until the periodic interval expires, a split-failure hint arrives,
    /// or the runner is stopped. Returns `true` only for stop.
    fn wait(&self, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        let mut state = self.state.lock().unwrap();
        loop {
            if state.stopped {
                return true;
            }
            if state.split_failure_pending {
                return false;
            }
            let now = Instant::now();
            if now >= deadline {
                return false;
            }
            state = self.wake_up.wait_timeout(state, deadline - now).unwrap().0;
        }
    }

    /// Waits for a cooldown while ignoring additional coalesced hints. Stop
    /// still wakes the runner immediately.
    fn wait_for_stop(&self, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        let mut state = self.state.lock().unwrap();
        loop {
            if state.stopped {
                return true;
            }
            let now = Instant::now();
            if now >= deadline {
                return false;
            }
            state = self.wake_up.wait_timeout(state, deadline - now).unwrap().0;
        }
    }

    fn consume_split_failure_hint(&self, gc_safe_point: u64) -> bool {
        let mut state = self.state.lock().unwrap();
        if std::mem::take(&mut state.split_failure_pending) {
            state.last_triggered_safe_point = Some(gc_safe_point);
            true
        } else {
            false
        }
    }

    fn update_gc_safe_point(&self, gc_safe_point: u64) {
        self.state.lock().unwrap().gc_safe_point = gc_safe_point;
    }

    fn stop(&self) {
        let mut state = self.state.lock().unwrap();
        state.stopped = true;
        self.wake_up.notify_one();
    }

    fn is_stopped(&self) -> bool {
        self.state.lock().unwrap().stopped
    }
}

impl NoValidSplitKeyNotifier for CompactionControl {
    fn notify(&self, _region_id: u64) {
        AUTO_COMPACTION_SPLIT_FAILURE_HINTS_TOTAL.inc();

        // Never wait on the raftstore request path. A dropped hint is safe
        // because periodic scanning remains the source of truth.
        let Ok(mut state) = self.state.try_lock() else {
            AUTO_COMPACTION_SPLIT_FAILURE_HINTS_DROPPED_TOTAL.inc();
            return;
        };
        if state.stopped {
            AUTO_COMPACTION_SPLIT_FAILURE_HINTS_DROPPED_TOTAL.inc();
            return;
        }

        // One triggered round scans the entire store, so all failures observed
        // at the same GC safe point are covered by that round. A periodic scan
        // still runs if the cached safe point lags behind PD.
        if state.gc_safe_point > 0 && state.last_triggered_safe_point == Some(state.gc_safe_point) {
            AUTO_COMPACTION_SPLIT_FAILURE_HINTS_COALESCED_TOTAL.inc();
            return;
        }
        if std::mem::replace(&mut state.split_failure_pending, true) {
            AUTO_COMPACTION_SPLIT_FAILURE_HINTS_COALESCED_TOTAL.inc();
            return;
        }
        self.wake_up.notify_one();
    }
}

fn meets_redundant_bytes_threshold(estimated_bytes: u64, threshold_bytes: u64) -> bool {
    threshold_bytes > 0 && estimated_bytes >= threshold_bytes
}

fn proportional_bytes(total_bytes: u64, part_entries: u64, total_entries: u64) -> u64 {
    if total_bytes == 0 || part_entries == 0 || total_entries == 0 {
        return 0;
    }
    let bytes = (total_bytes as u128).saturating_mul(part_entries.min(total_entries) as u128)
        / total_entries as u128;
    bytes.min(u64::MAX as u128) as u64
}

/// Estimates discardable MVCC entries from their timestamp range and GC safe
/// point.
fn estimate_discardable_entries(
    num_entries: u64,
    oldest_ts: TimeStamp,
    newest_ts: TimeStamp,
    gc_safe_point: u64,
) -> u64 {
    if num_entries == 0 || oldest_ts > newest_ts {
        return 0;
    }
    let oldest_ts = oldest_ts.into_inner();
    let newest_ts = newest_ts.into_inner();

    // A zero-width timestamp range is valid when multiple entries share the
    // same timestamp. It does not require proportional estimation.
    if oldest_ts == newest_ts {
        return if gc_safe_point >= newest_ts {
            num_entries
        } else {
            0
        };
    }

    if gc_safe_point >= newest_ts {
        return num_entries;
    }
    if gc_safe_point < oldest_ts {
        return 0;
    }

    // The equality case above guarantees that the denominator is non-zero.
    let total_range = newest_ts - oldest_ts;
    let discardable_range = gc_safe_point - oldest_ts;
    let portion = (discardable_range as f64) / (total_range as f64);
    (num_entries as f64 * portion).round() as u64
}

#[derive(Debug, PartialEq)]
struct MvccDiscardableStats {
    write_versions: u64,
    default_value_versions: u64,
}

fn estimate_mvcc_discardable_stats(
    properties: &MvccProperties,
    gc_safe_point: u64,
) -> MvccDiscardableStats {
    let delete_versions = estimate_discardable_entries(
        properties.num_deletes,
        properties.oldest_delete_ts,
        properties.newest_delete_ts,
        gc_safe_point,
    );
    let stale_versions = estimate_discardable_entries(
        properties.num_versions.saturating_sub(properties.num_rows),
        properties.oldest_stale_version_ts,
        properties.newest_stale_version_ts,
        gc_safe_point,
    );
    let stale_deletes = estimate_discardable_entries(
        properties.num_stale_deletes,
        properties.oldest_stale_version_ts,
        properties.newest_stale_version_ts,
        gc_safe_point,
    );
    let default_value_versions = estimate_discardable_entries(
        properties.num_stale_default_puts,
        properties.oldest_stale_version_ts,
        properties.newest_stale_version_ts,
        gc_safe_point,
    );

    MvccDiscardableStats {
        write_versions: delete_versions
            .saturating_add(stale_versions.saturating_sub(stale_deletes)),
        default_value_versions,
    }
}

fn estimate_reclaimable_bytes(
    write_cf_bytes: u64,
    default_cf_bytes: u64,
    num_tombstones: u64,
    num_discardable: u64,
    num_total_entries: u64,
    num_discardable_value_versions: u64,
    num_total_default_puts: u64,
    compaction_filter_enabled: bool,
) -> u64 {
    let write_discardable = if compaction_filter_enabled {
        num_tombstones.saturating_add(num_discardable)
    } else {
        num_tombstones
    };
    let write_bytes = proportional_bytes(write_cf_bytes, write_discardable, num_total_entries);
    let default_bytes = if compaction_filter_enabled {
        // RocksDB tombstones and MVCC Delete records do not have corresponding
        // default-CF values. Only use stale MVCC versions for this estimate.
        proportional_bytes(
            default_cf_bytes,
            num_discardable_value_versions,
            num_total_default_puts,
        )
    } else {
        0
    };
    write_bytes.saturating_add(default_bytes)
}

impl CompactionCandidate {
    /// Whether the score is in reclaimable-byte units. Without measured bytes
    /// the score is a version count taken from whole SSTs, which includes keys
    /// outside the Region and is in different units.
    fn is_measured(&self) -> bool {
        self.estimated_reclaimable_bytes > 0
    }
}

impl PartialEq for CompactionCandidate {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == std::cmp::Ordering::Equal
    }
}

impl Eq for CompactionCandidate {}

impl PartialOrd for CompactionCandidate {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for CompactionCandidate {
    /// Measured candidates rank above unmeasured ones whatever their scores.
    /// A version-count score is orders of magnitude larger than a byte score
    /// for the same garbage, so comparing them directly lets unmeasured Regions
    /// fill the bounded heap and starve the measured ones.
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.is_measured()
            .cmp(&other.is_measured())
            .then_with(|| {
                self.score
                    .partial_cmp(&other.score)
                    .unwrap_or(std::cmp::Ordering::Equal)
            })
            .then_with(|| self.tiebreak.cmp(&other.tiebreak))
    }
}

/// Skips a Region whose compactions keep leaving its score almost unchanged.
/// Its garbage is then out of the compaction's reach, e.g. counted from keys
/// that other Regions own in a shared SST, and compacting it every round would
/// take a slot from Regions that can be cleaned.
struct NoProgressBackoff {
    /// Consecutive compactions without progress.
    strikes: u32,
    retry_at: Instant,
}

/// Whether a compaction left a candidate about as dirty as it was. A change of
/// score units counts as progress, because the two scores can't be compared.
fn compaction_made_no_progress(before: &CompactionCandidate, after: &CompactionCandidate) -> bool {
    before.is_measured() == after.is_measured()
        && after.score >= before.score * NO_PROGRESS_SCORE_RATIO
}

/// The first strike skips one round and each further strike doubles the wait.
fn no_progress_backoff(strikes: u32, check_interval: Duration) -> Duration {
    check_interval
        .saturating_mul(1u32 << strikes.saturating_sub(1).min(16))
        .min(MAX_NO_PROGRESS_BACKOFF.max(check_interval))
}

/// Keeps the `capacity` highest-ranked candidates in `heap`.
fn push_bounded_candidate(
    heap: &mut BinaryHeap<Reverse<CompactionCandidate>>,
    candidate: CompactionCandidate,
    capacity: usize,
) {
    if heap.len() < capacity {
        heap.push(Reverse(candidate));
    } else if heap.peek().is_some_and(|lowest| candidate > lowest.0) {
        heap.pop();
        heap.push(Reverse(candidate));
    }
}

/// Whether an SST's write-CF bytes in a Region can't be estimated. Range
/// properties size only Puts, so a tombstone-only SST has no bytes.
fn sst_bytes_unmeasurable(
    num_entries: u64,
    has_range_properties: bool,
    num_mvcc_versions: Option<u64>,
) -> bool {
    !has_range_properties || (num_entries > 0 && num_mvcc_versions == Some(0))
}

/// Handle for managing compaction runner
pub struct CompactionRunnerHandle {
    join_handle: JoinHandle<()>,
    control: Arc<CompactionControl>,
}

impl CompactionRunnerHandle {
    pub fn stop(self) -> Result<()> {
        self.control.stop();
        self.join_handle
            .join()
            .map_err(|e| box_err!("failed to join compaction runner thread: {:?}", e))
    }
}

/// Tells raftstore that data in the Region key range `[start_key, end_key)`
/// changed outside the Raft write path, so cached Region sizes there are stale.
pub type RegionSizeChangeHint = Box<dyn Fn(Vec<u8>, Vec<u8>) + Send>;

/// Runs automatic compaction on TiKV
/// Runs in a dedicated thread and continuously evaluates compaction candidates
pub struct CompactionRunner<S: GcSafePointProvider, R: RegionInfoProvider, E: KvEngine> {
    safe_point_provider: S,
    region_info_provider: R,
    engine: E,
    control: Arc<CompactionControl>,
    cfg_tracker: GcWorkerConfigManager,
    region_size_change_hint: RegionSizeChangeHint,
    /// Keyed by Region ID.
    no_progress: HashMap<u64, NoProgressBackoff>,
}

/// Calculates compaction score based on tombstones, estimated reclaimable
/// bytes, and MVCC read intensity.
///
/// `missing_range_properties` is true when an SST in the Region has no range
/// properties or holds only tombstones, or the default-CF size is unavailable,
/// so its bytes can't be estimated. Only then does an admitted candidate with
/// no measured bytes fall back to a version-count score; otherwise it gets
/// `UNMEASURED_RECLAIMABLE_SCORE`. A positive estimate is used even when it
/// misses some SSTs: it is a lower bound in the same units as other Regions,
/// while the version count is SST-wide and would outrank them.
///
/// Known limitation: tombstones have no size in range properties, so their
/// bytes count only through the SST-wide share of measured Put bytes. With the
/// compaction filter disabled, a Region whose keys are all deleted inside SSTs
/// that also hold Puts for other keys measures no bytes and gets
/// `UNMEASURED_RECLAIMABLE_SCORE`, however many tombstones it has.
fn calculate_compaction_score(
    num_tombstones: u64,
    num_discardable: u64,
    num_total_entries: u64,
    estimated_reclaimable_bytes: u64,
    missing_range_properties: bool,
    mvcc_versions_scanned: u64,
    config: &GcConfig,
) -> f64 {
    if num_total_entries == 0 || num_total_entries < num_discardable {
        return 0.0;
    }

    let meets_bytes_threshold = meets_redundant_bytes_threshold(
        estimated_reclaimable_bytes,
        config.auto_compaction.redundant_bytes_threshold.0,
    );
    let base_score = if !config.enable_compaction_filter {
        // Only consider deletes (tombstones).
        let ratio = num_tombstones as f64 / num_total_entries as f64;
        if num_tombstones < config.auto_compaction.tombstones_num_threshold
            && ratio < config.auto_compaction.tombstones_percent_threshold as f64 / 100.0
            && !meets_bytes_threshold
        {
            0.0
        } else if estimated_reclaimable_bytes > 0 {
            estimated_reclaimable_bytes as f64 / RECLAIMABLE_BYTES_PER_SCORE
        } else if num_tombstones == 0 {
            // Zero thresholds admit every Region; one with no garbage stays at zero.
            0.0
        } else if !missing_range_properties {
            UNMEASURED_RECLAIMABLE_SCORE
        } else {
            // Keep candidates visible when old SSTs do not have range properties.
            num_tombstones as f64 * ratio
        }
    } else {
        // When compaction filter is enabled, ignore tombstone threshold,
        // just add deletes to redundant keys for admission.
        let ratio = (num_tombstones + num_discardable) as f64 / num_total_entries as f64;
        if num_discardable < config.auto_compaction.redundant_rows_threshold
            && ratio < config.auto_compaction.redundant_rows_percent_threshold as f64 / 100.0
            && !meets_bytes_threshold
        {
            0.0
        } else if estimated_reclaimable_bytes > 0 {
            // Rank admitted candidates by physical impact instead of version count.
            // Use MiB-sized units so the additive MVCC-read score remains useful.
            estimated_reclaimable_bytes as f64 / RECLAIMABLE_BYTES_PER_SCORE
        } else if num_discardable == 0 {
            // Tombstones only admit the Region here, and they can come from keys
            // outside it in a shared SST. Like the version-count fallback, rank only
            // by discardable versions, so a Region with none stays at zero. This also
            // keeps clean Regions at zero when zero thresholds admit every Region.
            0.0
        } else if !missing_range_properties {
            // The Region's counts come from whole SSTs and may include keys outside
            // it, so they can't rank it. The version-count fallback is in different
            // units and would outrank every byte-scored Region.
            UNMEASURED_RECLAIMABLE_SCORE
        } else {
            // Keep candidates visible when old SSTs do not have range properties.
            // Known limitation: one unmeasurable SST, such as a tombstone-only one,
            // switches the whole Region to this fallback, and `num_discardable` still
            // includes SST-wide counts from its measurable SSTs.
            num_discardable as f64 * ratio
        }
    };

    // If MVCC-read-aware compaction is disabled, return base score.
    if !config.auto_compaction.mvcc_read_aware_enabled
        || (num_discardable == 0 && num_tombstones == 0)
    {
        return base_score;
    }

    // Calculate MVCC read score based on throughput. Regions with high
    // mvcc_versions_scanned benefit from compaction even if their base score is
    // low, because compaction improves read performance.
    let mvcc_read_weight = config.auto_compaction.mvcc_read_weight;
    let mvcc_score = (mvcc_versions_scanned as f64) * mvcc_read_weight;

    // Use an additive formula so regions with high MVCC overhead get compacted
    // even when base_score is zero.
    base_score + mvcc_score
}

impl<S: GcSafePointProvider, R: RegionInfoProvider + 'static, E: KvEngine>
    CompactionRunner<S, R, E>
{
    pub fn new(
        safe_point_provider: S,
        region_info_provider: R,
        engine: E,
        cfg_tracker: GcWorkerConfigManager,
    ) -> Self {
        Self::new_with_control(
            safe_point_provider,
            region_info_provider,
            engine,
            cfg_tracker,
            Arc::new(CompactionControl::default()),
            Box::new(|_: Vec<u8>, _: Vec<u8>| {}),
        )
    }

    pub(super) fn new_with_control(
        safe_point_provider: S,
        region_info_provider: R,
        engine: E,
        cfg_tracker: GcWorkerConfigManager,
        control: Arc<CompactionControl>,
        region_size_change_hint: RegionSizeChangeHint,
    ) -> Self {
        Self {
            safe_point_provider,
            region_info_provider,
            engine,
            control,
            cfg_tracker,
            region_size_change_hint,
            no_progress: HashMap::default(),
        }
    }

    fn curr_safe_point(&self) -> TimeStamp {
        self.safe_point_provider
            .get_safe_point()
            .unwrap_or(TimeStamp::zero())
    }

    /// Starts the compaction runner in a separate thread
    pub fn start(mut self) -> Result<CompactionRunnerHandle> {
        fail_point!("gc_worker_auto_compaction_thread_start");
        let control = self.control.clone();

        let props = tikv_util::thread_group::current_properties();
        let res: Result<_> = ThreadBuilder::new()
            .name(tikv_util::thd_name!(COMPACTION_RUNNER_THREAD))
            .spawn_wrapper(move || {
                tikv_util::thread_group::set_properties(props);
                self.run();
            })
            .map_err(|e| box_err!("failed to start compaction runner: {:?}", e));

        res.map(|join_handle| CompactionRunnerHandle {
            join_handle,
            control,
        })
    }

    /// Main loop for the compaction runner
    fn run(&mut self) {
        info!("compaction-runner started");
        fail_point!("gc_worker_auto_compaction_start");
        let mut last_split_failure_round = None;
        loop {
            if self.check_stopped() {
                break;
            }

            // Get consistent config snapshot for this run
            let config = self.cfg_tracker.value().clone();
            let check_interval = config.auto_compaction.check_interval.0;

            // Get current safe point and publish it for best-effort hint
            // deduplication. The runner remains the source of truth.
            let gc_safe_point = self.curr_safe_point().into_inner();
            self.control.update_gc_safe_point(gc_safe_point);

            // Keep a pending split-failure hint until GC has a usable safe
            // point. Compaction cannot reclaim MVCC versions before then, and
            // consuming it here would turn a useful hint into a no-op.
            if gc_safe_point == 0 {
                info!("skipping compaction: GC safe point is zero");
                if self.control.wait_for_stop(check_interval) {
                    break;
                }
                continue;
            }

            if self.control.consume_split_failure_hint(gc_safe_point) {
                if let Some(last_round) = last_split_failure_round {
                    let elapsed = Instant::now().saturating_duration_since(last_round);
                    if elapsed < MIN_GAP_BETWEEN_SPLIT_FAILURE_ROUNDS {
                        // Never let the anti-storm cooldown delay a normal
                        // periodic round beyond its configured interval.
                        let cooldown =
                            (MIN_GAP_BETWEEN_SPLIT_FAILURE_ROUNDS - elapsed).min(check_interval);
                        if self.control.wait_for_stop(cooldown) {
                            break;
                        }
                    }
                }
                // Hints accumulated during the cooldown or the scan are
                // covered by this full-store round. A later GC safe point can
                // request another bounded round.
                self.control.consume_split_failure_hint(gc_safe_point);
                last_split_failure_round = Some(Instant::now());
                AUTO_COMPACTION_SPLIT_FAILURE_TRIGGERED_ROUNDS_TOTAL.inc();
            }

            // Collect and rank compaction candidates
            let candidates = match self.collect_compaction_candidates(gc_safe_point, &config) {
                Ok(candidates) => {
                    // Add failpoints to check specific candidates (using compact_top_n pattern)
                    fail_point!(
                        "gc_worker_auto_compaction_candidate_k05_k10",
                        candidates
                            .iter()
                            .any(|c| c.num_total_entries == 10 && c.num_discardable == 5),
                        |_| {}
                    );
                    fail_point!(
                        "gc_worker_auto_compaction_candidate_k10_k15",
                        candidates
                            .iter()
                            .any(|c| c.num_total_entries == 15 && c.num_discardable == 2),
                        |_| {}
                    );
                    fail_point!(
                        "gc_worker_auto_compaction_candidate_k15_k20",
                        candidates
                            .iter()
                            .any(|c| c.num_total_entries == 20 && c.num_discardable == 7),
                        |_| {}
                    );
                    fail_point!(
                        "gc_worker_auto_compaction_candidate_k20_k35",
                        candidates
                            .iter()
                            .any(|c| c.num_total_entries == 30 && c.num_discardable == 10),
                        |_| {}
                    );
                    candidates
                }
                Err(e) => {
                    error!("failed to collect compaction candidates: {:?}", e);
                    if self.sleep_or_stop(check_interval) {
                        break;
                    }
                    continue;
                }
            };

            if candidates.is_empty() {
                info!("no compaction candidates found, sleeping");
                if self.sleep_or_stop(check_interval) {
                    break;
                }
                continue;
            }

            // Compact the candidates
            let elapsed = match self.compact_candidates(candidates, &config) {
                Some(elapsed) => elapsed,
                None => {
                    break;
                }
            };
            // Reset MVCC read tracker if time window has elapsed
            use crate::storage::mvcc::mvcc_read_tracker::MVCC_READ_TRACKER;
            if let Some(tracker) = MVCC_READ_TRACKER.get() {
                tracker.reset_if_needed();
            }

            // Sleep for remaining time in check interval, or start next round
            // immediately. When MVCC-read-aware scoring is enabled, enforce a
            // minimum gap so the tracker can accumulate meaningful stats after
            // the reset.
            const MIN_GAP_BETWEEN_ROUNDS: Duration = Duration::from_secs(20);
            let remaining_sleep = if elapsed < check_interval {
                check_interval - elapsed
            } else {
                Duration::ZERO
            };
            let sleep_duration = if config.auto_compaction.mvcc_read_aware_enabled {
                remaining_sleep.max(MIN_GAP_BETWEEN_ROUNDS)
            } else {
                remaining_sleep
            };
            if sleep_duration > Duration::ZERO && self.sleep_or_stop(sleep_duration) {
                break;
            }
        }
        debug!("compaction-runner stopped");
    }

    /// Collects all compaction candidates from all regions
    fn collect_compaction_candidates(
        &mut self,
        gc_safe_point: u64,
        config: &GcConfig,
    ) -> Result<Vec<CompactionCandidate>> {
        // Calculate heap capacity based on check duration (assuming 1 sec per
        // compaction)
        let check_duration_secs = config.auto_compaction.check_interval.as_secs() as usize;
        let heap_capacity = check_duration_secs.max(10); // At least 10 candidates

        debug!(
            "collecting compaction candidates with heap capacity: {}",
            heap_capacity
        );

        // Use a min-heap to keep top candidates (using Reverse for min-heap behavior)
        // We use a heap to retain only the top candidates, which helps limit memory
        // usage in case we need to track compaction scores for all regions.
        // This module assumes that each compaction takes at least 1 second, ensuring
        // full utilization of the time window between check intervals.
        let mut candidates_heap: BinaryHeap<Reverse<CompactionCandidate>> =
            BinaryHeap::with_capacity(heap_capacity);
        let mut current_key = b"".to_vec();
        let mut regions_meeting_threshold = 0;
        // Rebuilt from the Regions that are still candidates, which drops
        // Regions that were cleaned or no longer exist.
        let mut no_progress = HashMap::default();
        let mut backed_off = 0;
        let now = Instant::now();

        while let Some(region) = self.get_next_region_context(&current_key)? {
            // Evaluate this region as a compaction candidate
            let evaluation_start = Instant::now();
            match self.evaluate_range_candidate(&region, gc_safe_point, config) {
                Ok(Some(candidate)) => {
                    regions_meeting_threshold += 1;
                    let region_id = candidate.region.get_id();
                    let retry_at = self.no_progress.remove(&region_id).map(|backoff| {
                        let retry_at = backoff.retry_at;
                        no_progress.insert(region_id, backoff);
                        retry_at
                    });
                    if retry_at.is_some_and(|retry_at| now < retry_at) {
                        backed_off += 1;
                    } else {
                        push_bounded_candidate(&mut candidates_heap, candidate, heap_capacity);
                    }
                }
                Ok(None) => {} // No compaction needed
                Err(e) => {
                    warn!(
                        "failed to evaluate region {} as compaction candidate: {:?}",
                        region.get_id(),
                        e
                    );
                }
            }

            // Record initial evaluation duration
            AUTO_COMPACTION_DURATION_HISTOGRAM_VEC
                .initial_evaluation
                .observe(evaluation_start.elapsed().as_secs_f64());

            if region.get_end_key().is_empty() {
                // Reached the end of regions, stop seeking
                break;
            } else {
                current_key = region.get_end_key().to_vec();
            }
        }

        // Convert heap to sorted vector (highest score first)
        let candidates: Vec<CompactionCandidate> = candidates_heap
            .into_sorted_vec()
            .into_iter()
            .map(|reverse| reverse.0)
            .collect();

        // Log details for top 10 candidates
        for (rank, candidate) in candidates.iter().take(10).enumerate() {
            info!("top compaction candidate";
                "rank" => rank + 1,
                "region_id" => candidate.region.get_id(),
                "score" => candidate.score,
                "total_entries" => candidate.num_total_entries,
                "tikv_estimated_discardable" => candidate.num_discardable,
                "rocksdb_tombstones" => candidate.num_tombstones,
                "tikv_rows" => candidate.num_rows,
                "estimated_reclaimable_bytes" => candidate.estimated_reclaimable_bytes,
                "mvcc_versions_scanned" => candidate.mvcc_versions_scanned
            );
        }

        // Update gauge metrics
        AUTO_COMPACTION_REGIONS_MEET_THRESHOLD_GAUGE.set(regions_meeting_threshold as i64);
        AUTO_COMPACTION_PENDING_CANDIDATES_GAUGE.set(candidates.len() as i64);

        self.no_progress = no_progress;
        if backed_off > 0 {
            info!("skipped compaction candidates that made no progress"; "count" => backed_off);
        }
        info!("collected {} compaction candidates", candidates.len());
        fail_point!("gc_worker_auto_compaction_candidates_collected");
        Ok(candidates)
    }

    /// Compact candidates and return elapsed time
    fn compact_candidates(
        &mut self,
        candidates: Vec<CompactionCandidate>,
        config: &GcConfig,
    ) -> Option<Duration> {
        let start_time = Instant::now();
        let mut processed_count = 0;
        let total_candidates = candidates.len();
        let check_interval = config.auto_compaction.check_interval.0;

        for (index, candidate) in candidates.into_iter().enumerate() {
            if self.check_stopped() {
                return None; // Stopped
            }

            // Failpoint for testing: capture first candidate selected for compaction
            // Log the region_id so test can verify which region was prioritized
            #[cfg(any(test, feature = "failpoints"))]
            if index == 0 {
                let region_id = candidate.region.get_id();
                info!("first compaction candidate selected"; "region_id" => region_id, "score" => candidate.score);

                // Store region_id for test verification
                FIRST_COMPACTION_CANDIDATE_REGION.store(region_id, Ordering::Relaxed);
                fail_point!("gc_worker_auto_compaction_first_candidate");
            }

            // Check if we've exceeded the check interval, return to start next round
            let elapsed = start_time.elapsed();
            if elapsed >= check_interval {
                debug!("check interval exceeded, returning to start next round");
                return Some(elapsed);
            }

            // Update pending candidates gauge (remaining candidates)
            AUTO_COMPACTION_PENDING_CANDIDATES_GAUGE.set((total_candidates - index) as i64);

            // Get current safe point for this candidate (might have advanced)
            let current_gc_safe_point = self.curr_safe_point().into_inner();

            // Recheck candidate before compacting in case it's been resolved
            let re_evaluation_start = Instant::now();
            let current_candidate = match self.evaluate_range_candidate(
                &candidate.region,
                current_gc_safe_point,
                config,
            ) {
                Ok(Some(updated_candidate)) => updated_candidate,
                Ok(None) => {
                    info!(
                        "candidate region {} no longer needs compaction, skipping",
                        candidate.region.get_id()
                    );
                    continue;
                }
                Err(e) => {
                    warn!(
                        "failed to recheck candidate region {}: {:?}, proceeding with original",
                        candidate.region.get_id(),
                        e
                    );
                    candidate
                }
            };

            // Record re-evaluation duration
            AUTO_COMPACTION_DURATION_HISTOGRAM_VEC
                .re_evaluation
                .observe(re_evaluation_start.elapsed().as_secs_f64());

            // Compact this candidate
            let compact_start = Instant::now();
            if let Err(e) = self.compact_candidate(&current_candidate, config) {
                error!("failed to compact candidate: {:?}", e);
                continue;
            }
            let compact_duration = compact_start.elapsed();
            AUTO_COMPACTION_DURATION_HISTOGRAM_VEC
                .compact
                .observe(compact_duration.as_secs_f64());

            processed_count += 1;
            info!("compacted candidate";
                  "region_id" => current_candidate.region.get_id(),
                  "score" => current_candidate.score,
                  "estimated_reclaimable_bytes" => current_candidate.estimated_reclaimable_bytes,
                  "tikv_estimated_discardable" => current_candidate.num_discardable,
                  "rocksdb_tombstones" => current_candidate.num_tombstones,
                  "processed_count" => processed_count,
                  "duration_ms" => compact_duration.as_millis());

            self.update_no_progress_backoff(&current_candidate, current_gc_safe_point, config);
        }

        Some(start_time.elapsed())
    }

    /// Scores a Region again after its compaction and backs it off when the
    /// score barely moved.
    fn update_no_progress_backoff(
        &mut self,
        before: &CompactionCandidate,
        gc_safe_point: u64,
        config: &GcConfig,
    ) {
        let region_id = before.region.get_id();
        let after = match self.evaluate_range_candidate(&before.region, gc_safe_point, config) {
            Ok(Some(after)) if compaction_made_no_progress(before, &after) => after,
            Ok(_) => {
                self.no_progress.remove(&region_id);
                return;
            }
            Err(e) => {
                warn!(
                    "failed to score region {} after compaction: {:?}",
                    region_id, e
                );
                return;
            }
        };

        let strikes = self
            .no_progress
            .get(&region_id)
            .map_or(1, |backoff| backoff.strikes.saturating_add(1));
        let backoff = no_progress_backoff(strikes, config.auto_compaction.check_interval.0);
        self.no_progress.insert(
            region_id,
            NoProgressBackoff {
                strikes,
                retry_at: Instant::now() + backoff,
            },
        );
        AUTO_COMPACTION_NO_PROGRESS_TOTAL.inc();
        info!("compaction made no progress, backing off region";
              "region_id" => region_id,
              "score_before" => before.score,
              "score_after" => after.score,
              "strikes" => strikes,
              "backoff_secs" => backoff.as_secs());
    }

    /// Compacts a single candidate
    fn compact_candidate(&self, candidate: &CompactionCandidate, config: &GcConfig) -> Result<()> {
        // Large stale values can already reside at the bottommost level. Force
        // that level for candidates admitted by the byte threshold; otherwise
        // the compaction can finish without reclaiming the bytes that made the
        // region oversized (see #16493).
        let bottommost_level_force = config.auto_compaction.bottommost_level_force
            || meets_redundant_bytes_threshold(
                candidate.estimated_reclaimable_bytes,
                config.auto_compaction.redundant_bytes_threshold.0,
            );
        let start_key = enc_start_key(&candidate.region);
        let end_key = enc_end_key(&candidate.region);

        // Compact write CF first (most important for GC)
        let write_result = self.compact_range_cf(
            CF_WRITE,
            Some(&start_key),
            Some(&end_key),
            bottommost_level_force,
        );

        // Then compact default CF
        let default_result = self.compact_range_cf(
            CF_DEFAULT,
            Some(&start_key),
            Some(&end_key),
            bottommost_level_force,
        );

        // GC reclaims space during these compactions without going through
        // Raft, so neither `size_diff_hint` nor compaction-declined bytes
        // reliably trigger a size recheck. Without one, PD keeps the stale
        // size and never merges the Region. Either CF may have reclaimed space.
        if write_result.is_ok() || default_result.is_ok() {
            (self.region_size_change_hint)(
                candidate.region.get_start_key().to_vec(),
                candidate.region.get_end_key().to_vec(),
            );
        }

        write_result.and(default_result)
    }

    /// Compacts a range in a specific column family
    fn compact_range_cf(
        &self,
        cf_name: &str,
        start_key: Option<&[u8]>,
        end_key: Option<&[u8]>,
        bottommost_level_force: bool,
    ) -> Result<()> {
        let compact_options = ManualCompactionOptions::new(false, 1, bottommost_level_force);
        self.engine
            .compact_range_cf(cf_name, start_key, end_key, compact_options)
            .map_err(|e: engine_traits::Error| -> Error {
                box_err!("compact range failed: {:?}", e)
            })?;
        Ok(())
    }

    /// Gets the next region for compaction evaluation
    fn get_next_region_context(&self, key: &[u8]) -> Result<Option<Region>> {
        let (tx, rx) = mpsc::channel();

        let res = self.region_info_provider.seek_region(
            key,
            Box::new(move |iter| {
                if let Some(info) = iter.next() {
                    // Assume any region returned by seek_region has a peer on this store
                    let _ = tx.send(Some(info.region.clone()));
                    return;
                }
                let _ = tx.send(None);
            }),
        );

        if let Err(e) = res {
            return Err(box_err!("failed to get next region information: {:?}", e));
        }

        match rx.recv() {
            Ok(Some(region)) => Ok(Some(region)),
            Ok(None) => Ok(None),
            Err(e) => Err(box_err!("failed to receive region information: {:?}", e)),
        }
    }

    /// Evaluates a key range as a compaction candidate using MVCC-aware scoring
    fn evaluate_range_candidate(
        &self,
        region: &Region,
        gc_safe_point: u64,
        config: &GcConfig,
    ) -> Result<Option<CompactionCandidate>> {
        let start_key = enc_start_key(region);
        let end_key = enc_end_key(region);

        let mut num_tombstones = 0;
        let mut num_discardable = 0;
        let mut num_total_entries = 0;
        let mut num_total_default_puts = 0;
        let mut num_rows = 0;
        let mut num_discardable_value_versions = 0;
        let mut write_cf_bytes: u64 = 0;

        let collection = self
            .engine
            .table_properties_collection(CF_WRITE, &[Range::new(&start_key, &end_key)])
            .map_err(|e: engine_traits::Error| -> Error {
                box_err!("failed to get table properties: {:?}", e)
            })?;

        // Whether the byte estimate is blind to part of this Region. Table and MVCC
        // properties describe whole SSTs, so a Region's counts include keys outside
        // it; only the range-limited byte estimate is safe to rank by.
        let mut missing_range_properties = false;
        collection.iter_table_properties(|table_prop| {
            let num_entries = table_prop.get_num_entries();
            num_total_entries += num_entries;
            let user_properties = table_prop.get_user_collected_properties();

            let range_size = user_properties
                .approximate_size_and_keys(&start_key, &end_key)
                .map(|(size, _)| size as u64);
            let mvcc_properties = user_properties.get_mvcc_properties();
            if sst_bytes_unmeasurable(
                num_entries,
                range_size.is_some(),
                mvcc_properties.as_ref().map(|p| p.num_versions),
            ) {
                missing_range_properties = true;
            }
            write_cf_bytes = write_cf_bytes.saturating_add(range_size.unwrap_or(0));

            if let Some(mvcc_properties) = mvcc_properties {
                // Collect MVCC stats
                num_rows += mvcc_properties.num_rows;
                num_total_default_puts += mvcc_properties.num_default_puts;

                // RocksDB tombstones are guaranteed to be discardable
                num_tombstones += num_entries.saturating_sub(mvcc_properties.num_versions);
                if config.enable_compaction_filter {
                    let discardable =
                        estimate_mvcc_discardable_stats(&mvcc_properties, gc_safe_point);
                    num_discardable += discardable.write_versions;
                    num_discardable_value_versions += discardable.default_value_versions;
                }
            }
            true
        });

        // Large values are stored in default CF, while the MVCC properties used above
        // come from write CF. Include default CF bytes so large-value regions are not
        // starved by small-value regions with many more write-CF entries.
        let mut default_cf_bytes: u64 = 0;
        if config.enable_compaction_filter && num_discardable_value_versions > 0 {
            match self
                .engine
                .table_properties_collection(CF_DEFAULT, &[Range::new(&start_key, &end_key)])
            {
                Ok(collection) => collection.iter_table_properties(|table_prop| {
                    match table_prop
                        .get_user_collected_properties()
                        .approximate_size_and_keys(&start_key, &end_key)
                    {
                        Some((size, _)) => {
                            default_cf_bytes = default_cf_bytes.saturating_add(size as u64)
                        }
                        None => missing_range_properties = true,
                    }
                    true
                }),
                Err(e) => {
                    missing_range_properties = true;
                    warn!(
                        "failed to get default CF table properties, scoring with write CF only";
                        "region_id" => region.get_id(),
                        "err" => ?e,
                    );
                }
            }
        }

        // Get average mvcc_versions_scanned per request from actual online read traffic
        let mvcc_versions_scanned = if config.auto_compaction.mvcc_read_aware_enabled {
            use crate::storage::mvcc::mvcc_read_tracker::MVCC_READ_TRACKER;
            MVCC_READ_TRACKER
                .get()
                .map(|tracker| tracker.get_mvcc_versions_scanned(region.get_id()))
                .unwrap_or(0)
        } else {
            0
        };

        let estimated_reclaimable_bytes = estimate_reclaimable_bytes(
            write_cf_bytes,
            default_cf_bytes,
            num_tombstones,
            num_discardable,
            num_total_entries,
            num_discardable_value_versions,
            num_total_default_puts,
            config.enable_compaction_filter,
        );
        let score = calculate_compaction_score(
            num_tombstones,
            num_discardable,
            num_total_entries,
            estimated_reclaimable_bytes,
            missing_range_properties,
            mvcc_versions_scanned,
            config,
        );

        if score > 0.0 {
            fail_point!("gc_worker_auto_compaction_candidate_found");

            // Record metrics for this compaction candidate
            AUTO_COMPACTION_NUM_TOMBSTONES_HISTOGRAM.observe(num_tombstones as f64);
            AUTO_COMPACTION_NUM_DISCARDABLE_HISTOGRAM.observe(num_discardable as f64);
            AUTO_COMPACTION_RECLAIMABLE_BYTES_HISTOGRAM.observe(estimated_reclaimable_bytes as f64);
            AUTO_COMPACTION_MVCC_VERSIONS_SCANNED_HISTOGRAM.observe(mvcc_versions_scanned as f64);
            AUTO_COMPACTION_SCORE_HISTOGRAM.observe(score);

            Ok(Some(CompactionCandidate {
                score,
                num_tombstones,
                num_discardable,
                num_total_entries,
                num_rows,
                estimated_reclaimable_bytes,
                mvcc_versions_scanned,
                region: region.clone(),
                tiebreak: rand::random(),
            }))
        } else {
            Ok(None)
        }
    }

    fn sleep_or_stop(&mut self, timeout: Duration) -> bool {
        self.control.wait(timeout)
    }

    fn check_stopped(&mut self) -> bool {
        self.control.is_stopped()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_split_failure_hints_are_coalesced() {
        let control = CompactionControl::default();
        control.update_gc_safe_point(10);

        control.notify(1);
        control.notify(1);
        control.notify(2);
        assert!(control.consume_split_failure_hint(10));
        assert!(!control.consume_split_failure_hint(10));

        // One full-store round covers all Regions at the same safe point.
        control.notify(3);
        assert!(!control.consume_split_failure_hint(10));

        // A later safe point may make additional versions reclaimable.
        control.update_gc_safe_point(11);
        control.notify(3);
        assert!(control.consume_split_failure_hint(11));
    }

    #[test]
    fn test_split_failure_wait_wakes_on_hint_and_stop() {
        let control = Arc::new(CompactionControl::default());
        let waiter = control.clone();
        let thread = std::thread::spawn(move || waiter.wait(Duration::from_secs(10)));
        std::thread::sleep(Duration::from_millis(10));
        control.notify(1);
        assert!(!thread.join().unwrap());

        assert!(control.consume_split_failure_hint(0));
        let waiter = control.clone();
        let thread = std::thread::spawn(move || waiter.wait_for_stop(Duration::from_secs(10)));
        std::thread::sleep(Duration::from_millis(10));
        control.stop();
        assert!(thread.join().unwrap());
    }

    #[test]
    fn test_redundant_bytes_threshold() {
        assert!(!meets_redundant_bytes_threshold(1, 0));
        assert!(!meets_redundant_bytes_threshold(127, 128));
        assert!(meets_redundant_bytes_threshold(128, 128));
    }

    #[test]
    fn test_large_region_has_higher_compaction_score() {
        let config = GcConfig::default();

        // The large region has fewer redundant versions, but those versions
        // carry much larger values. Its physical reclaim opportunity should
        // therefore give it a higher score than the small-value region.
        let large_region_score = calculate_compaction_score(
            0,                  // tombstones
            1,                  // discardable versions
            10,                 // total entries
            1024 * 1024 * 1024, // estimated reclaimable bytes: 1 GiB
            false,              // missing range properties
            0,                  // MVCC versions scanned per request
            &config,
        );
        let small_region_score = calculate_compaction_score(
            0,                 // tombstones
            30,                // discardable versions
            100,               // total entries
            100 * 1024 * 1024, // estimated reclaimable bytes: 100 MiB
            false,             // missing range properties
            0,                 // MVCC versions scanned per request
            &config,
        );

        assert!(large_region_score > small_region_score);
        assert_eq!(large_region_score, 1024.0);
        assert_eq!(small_region_score, 100.0);
    }

    #[test]
    fn test_version_count_fallback_requires_missing_range_properties() {
        let mut config = GcConfig::default();
        let one_mib_score = calculate_compaction_score(0, 30, 100, 1024 * 1024, false, 0, &config);
        assert_eq!(one_mib_score, 1.0);

        // 30 of 100 entries are discardable, so the candidate passes the 20%
        // admission gate, but it has no measurable reclaimable bytes. With range
        // properties it stays a candidate and ranks below any measured Region; the
        // version-count fallback would otherwise outrank every byte-scored Region.
        assert_eq!(
            calculate_compaction_score(0, 30, 100, 0, false, 0, &config),
            UNMEASURED_RECLAIMABLE_SCORE
        );
        assert!(UNMEASURED_RECLAIMABLE_SCORE < one_mib_score);
        // Without range properties, the version count keeps the Region visible.
        assert_eq!(
            calculate_compaction_score(0, 30, 100, 0, true, 0, &config),
            9.0
        );
        // A positive estimate that misses some SSTs still ranks by bytes.
        assert_eq!(
            calculate_compaction_score(0, 30, 100, 2 * 1024 * 1024, true, 0, &config),
            2.0
        );

        // Same with the compaction filter disabled, where 40 of 100 tombstones pass
        // the 30% tombstone gate.
        config.enable_compaction_filter = false;
        assert_eq!(
            calculate_compaction_score(40, 0, 100, 0, false, 0, &config),
            UNMEASURED_RECLAIMABLE_SCORE
        );
        assert_eq!(
            calculate_compaction_score(40, 0, 100, 0, true, 0, &config),
            16.0
        );
    }

    #[test]
    fn test_zero_thresholds_keep_clean_regions_at_zero() {
        let mut config = GcConfig::default();
        config.auto_compaction.redundant_rows_threshold = 0;
        config.auto_compaction.redundant_rows_percent_threshold = 0;
        config.auto_compaction.tombstones_num_threshold = 0;
        config.auto_compaction.tombstones_percent_threshold = 0;

        // Zero thresholds admit every Region, but one with no garbage must not
        // take the one-byte score and occupy a candidate slot.
        for missing_range_properties in [false, true] {
            assert_eq!(
                calculate_compaction_score(0, 0, 100, 0, missing_range_properties, 0, &config),
                0.0
            );
        }
        assert_eq!(
            calculate_compaction_score(0, 1, 100, 0, false, 0, &config),
            UNMEASURED_RECLAIMABLE_SCORE
        );

        config.enable_compaction_filter = false;
        for missing_range_properties in [false, true] {
            assert_eq!(
                calculate_compaction_score(0, 0, 100, 0, missing_range_properties, 0, &config),
                0.0
            );
        }
        assert_eq!(
            calculate_compaction_score(1, 0, 100, 0, false, 0, &config),
            UNMEASURED_RECLAIMABLE_SCORE
        );
    }

    #[test]
    fn test_sst_wide_tombstones_alone_keep_zero_score_with_compaction_filter() {
        let config = GcConfig::default();
        assert!(config.enable_compaction_filter);

        // 25 of 100 entries are tombstones and none are discardable versions. The
        // tombstones can belong to keys outside the Region in a shared SST, but they
        // still pass the default 20% admission gate. With no measured bytes, the
        // Region must stay at zero instead of taking the one-byte score.
        for missing_range_properties in [false, true] {
            assert_eq!(
                calculate_compaction_score(25, 0, 100, 0, missing_range_properties, 0, &config),
                0.0
            );
        }
        // Measured reclaimable bytes still rank the Region.
        assert_eq!(
            calculate_compaction_score(25, 0, 100, 1024 * 1024, false, 0, &config),
            1.0
        );
        // One discardable version still gets the one-byte score.
        assert_eq!(
            calculate_compaction_score(25, 1, 100, 0, false, 0, &config),
            UNMEASURED_RECLAIMABLE_SCORE
        );
    }

    #[test]
    fn test_equal_timestamp_versions_are_discardable() {
        let ts = TimeStamp::new(10);

        assert_eq!(estimate_discardable_entries(2, ts, ts, 9), 0);
        let discardable = estimate_discardable_entries(2, ts, ts, 10);
        assert_eq!(discardable, 2);

        // Equal-timestamp stale Put versions must enable proportional default-CF
        // sizing instead of making the large-value estimate disappear.
        assert_eq!(
            estimate_reclaimable_bytes(0, 1024, 0, discardable, 4, discardable, 4, true),
            512
        );
    }

    #[test]
    fn test_consecutive_deletes_do_not_overflow_candidate_entries() {
        let config = GcConfig::default();
        let mut properties = MvccProperties::default();
        properties.num_rows = 1;
        properties.num_versions = 2;
        properties.num_deletes = 2;
        properties.num_stale_deletes = 1;
        properties.oldest_delete_ts = TimeStamp::new(10);
        properties.newest_delete_ts = TimeStamp::new(20);
        properties.oldest_stale_version_ts = TimeStamp::new(10);
        properties.newest_stale_version_ts = TimeStamp::new(10);

        let discardable = estimate_mvcc_discardable_stats(&properties, 20);
        assert_eq!(
            discardable,
            MvccDiscardableStats {
                write_versions: 2,
                default_value_versions: 0,
            }
        );
        let reclaimable_bytes = estimate_reclaimable_bytes(
            1024 * 1024 * 1024,
            0,
            0,
            discardable.write_versions,
            properties.num_versions,
            discardable.default_value_versions,
            properties.num_default_puts,
            true,
        );
        let score = calculate_compaction_score(
            0,
            discardable.write_versions,
            properties.num_versions,
            reclaimable_bytes,
            false,
            0,
            &config,
        );
        assert!(score > 0.0);
    }

    #[test]
    fn test_short_values_do_not_dilute_default_cf_estimate() {
        let config = GcConfig::default();
        let mut properties = MvccProperties::default();
        // One key has 800 long-value versions and 10,000 other keys have one
        // short-value Put each. Only the long values own default-CF entries.
        properties.num_rows = 10_001;
        properties.num_versions = 10_800;
        properties.num_puts = 10_800;
        properties.num_default_puts = 800;
        properties.num_stale_default_puts = 799;
        properties.oldest_stale_version_ts = TimeStamp::new(1);
        properties.newest_stale_version_ts = TimeStamp::new(799);

        let discardable = estimate_mvcc_discardable_stats(&properties, 799);
        assert_eq!(discardable.write_versions, 799);
        assert_eq!(discardable.default_value_versions, 799);
        let reclaimable_bytes = estimate_reclaimable_bytes(
            0,
            800 * 1024 * 1024,
            0,
            discardable.write_versions,
            properties.num_versions,
            discardable.default_value_versions,
            properties.num_default_puts,
            true,
        );
        assert_eq!(reclaimable_bytes, 799 * 1024 * 1024);
        assert!(
            calculate_compaction_score(
                0,
                discardable.write_versions,
                properties.num_versions,
                reclaimable_bytes,
                false,
                0,
                &config,
            ) > 0.0
        );
    }

    #[test]
    fn test_put_then_delete_keeps_old_default_value_reclaimable() {
        let config = GcConfig::default();
        let mut properties = MvccProperties::default();
        // 1,000 rows contain a large Put followed by Delete, and 10,000 rows
        // contain a single short-value Put. The old large Puts remain stale
        // default-CF values even though num_puts == num_rows.
        properties.num_rows = 11_000;
        properties.num_versions = 12_000;
        properties.num_puts = 11_000;
        properties.num_deletes = 1_000;
        properties.num_default_puts = 1_000;
        properties.num_stale_default_puts = 1_000;
        properties.oldest_delete_ts = TimeStamp::new(20);
        properties.newest_delete_ts = TimeStamp::new(20);
        properties.oldest_stale_version_ts = TimeStamp::new(10);
        properties.newest_stale_version_ts = TimeStamp::new(10);

        let discardable = estimate_mvcc_discardable_stats(&properties, 20);
        assert_eq!(discardable.write_versions, 2_000);
        assert_eq!(discardable.default_value_versions, 1_000);
        let reclaimable_bytes = estimate_reclaimable_bytes(
            0,
            1_000 * 1024 * 1024,
            0,
            discardable.write_versions,
            properties.num_versions,
            discardable.default_value_versions,
            properties.num_default_puts,
            true,
        );
        assert_eq!(reclaimable_bytes, 1_000 * 1024 * 1024);
        assert!(
            calculate_compaction_score(
                0,
                discardable.write_versions,
                properties.num_versions,
                reclaimable_bytes,
                false,
                0,
                &config,
            ) > 0.0
        );
    }

    #[test]
    fn test_estimate_reclaimable_bytes_includes_large_values() {
        // Ten default-CF-backed versions are stale while short-value Puts are
        // excluded from the denominator. The write-CF part is small, but
        // default CF contains 1 GiB of values.
        let bytes = estimate_reclaimable_bytes(
            10 * 1024 * 1024,
            1024 * 1024 * 1024,
            0,
            10,
            100,
            10,
            10,
            true,
        );
        assert_eq!(bytes, 1025 * 1024 * 1024);
    }

    #[test]
    fn test_estimate_reclaimable_bytes_excludes_deletes_from_default_cf() {
        // MVCC Delete records have no default-CF values. Counting all
        // discardable records against default-CF bytes would overestimate the
        // reclaimable bytes of delete-heavy index regions.
        let bytes = estimate_reclaimable_bytes(1000, 10_000, 10, 40, 100, 0, 90, true);
        assert_eq!(bytes, 500);
    }

    #[test]
    fn test_estimate_reclaimable_bytes_saturates() {
        assert_eq!(proportional_bytes(u64::MAX, u64::MAX, u64::MAX), u64::MAX);
        assert_eq!(
            estimate_reclaimable_bytes(
                u64::MAX,
                u64::MAX,
                u64::MAX,
                u64::MAX,
                u64::MAX,
                u64::MAX,
                u64::MAX,
                true,
            ),
            u64::MAX
        );
    }

    fn test_candidate(region_id: u64, score: f64, tiebreak: u64) -> CompactionCandidate {
        let mut region = Region::default();
        region.set_id(region_id);
        CompactionCandidate {
            score,
            num_tombstones: 0,
            num_discardable: 0,
            num_total_entries: 0,
            num_rows: 0,
            estimated_reclaimable_bytes: 0,
            mvcc_versions_scanned: 0,
            region,
            tiebreak,
        }
    }

    #[test]
    fn test_bounded_heap_breaks_score_ties_by_tiebreak() {
        // Region 1 comes first in key order but must not hold its slot against
        // a later Region with the same score.
        let mut heap = BinaryHeap::new();
        for (region_id, tiebreak) in [(1, 10), (2, 30), (3, 20)] {
            push_bounded_candidate(
                &mut heap,
                test_candidate(region_id, UNMEASURED_RECLAIMABLE_SCORE, tiebreak),
                1,
            );
        }
        assert_eq!(heap.peek().unwrap().0.region.get_id(), 2);

        // A higher score still wins over any tiebreak.
        push_bounded_candidate(&mut heap, test_candidate(4, 1.0, 0), 1);
        assert_eq!(heap.peek().unwrap().0.region.get_id(), 4);
        push_bounded_candidate(&mut heap, test_candidate(5, 0.5, u64::MAX), 1);
        assert_eq!(heap.peek().unwrap().0.region.get_id(), 4);
    }

    #[test]
    fn test_measured_candidates_rank_above_unmeasured() {
        // Region 1 is scored by a version count and Region 2 by MiB. The count
        // is far larger, but only the byte score describes the Region itself.
        let unmeasured = test_candidate(1, 300_000.0, u64::MAX);
        let mut measured = test_candidate(2, 60.0, 0);
        measured.estimated_reclaimable_bytes = 60 * 1024 * 1024;
        assert!(measured > unmeasured);

        let mut heap = BinaryHeap::new();
        for candidate in [
            unmeasured,
            measured.clone(),
            test_candidate(3, 400_000.0, 0),
        ] {
            push_bounded_candidate(&mut heap, candidate, 1);
        }
        assert_eq!(heap.peek().unwrap().0.region.get_id(), 2);

        // Between two measured candidates the score still decides.
        let mut larger = test_candidate(4, 61.0, 0);
        larger.estimated_reclaimable_bytes = 61 * 1024 * 1024;
        assert!(larger > measured);
    }

    #[test]
    fn test_compaction_made_no_progress() {
        let before = test_candidate(1, 100.0, 0);
        assert!(compaction_made_no_progress(
            &before,
            &test_candidate(1, 100.0, 0)
        ));
        // New garbage can raise the score between the two evaluations.
        assert!(compaction_made_no_progress(
            &before,
            &test_candidate(1, 250.0, 0)
        ));
        assert!(compaction_made_no_progress(
            &before,
            &test_candidate(1, 90.0, 0)
        ));
        assert!(!compaction_made_no_progress(
            &before,
            &test_candidate(1, 70.0, 0)
        ));

        // A version count can't be compared with a byte score.
        let mut measured = test_candidate(1, 100.0, 0);
        measured.estimated_reclaimable_bytes = 100 * 1024 * 1024;
        assert!(!compaction_made_no_progress(&before, &measured));
        assert!(!compaction_made_no_progress(&measured, &before));
    }

    #[test]
    fn test_no_progress_backoff() {
        let check_interval = Duration::from_secs(300);
        assert_eq!(no_progress_backoff(1, check_interval), check_interval);
        assert_eq!(no_progress_backoff(2, check_interval), check_interval * 2);
        assert_eq!(no_progress_backoff(3, check_interval), check_interval * 4);
        assert_eq!(
            no_progress_backoff(5, check_interval),
            MAX_NO_PROGRESS_BACKOFF
        );
        assert_eq!(
            no_progress_backoff(u32::MAX, check_interval),
            MAX_NO_PROGRESS_BACKOFF
        );

        // A check interval above the cap still skips one round.
        let check_interval = MAX_NO_PROGRESS_BACKOFF * 2;
        assert_eq!(no_progress_backoff(1, check_interval), check_interval);
        assert_eq!(no_progress_backoff(4, check_interval), check_interval);
    }

    #[test]
    fn test_sst_bytes_unmeasurable() {
        // An SST with Puts and range properties can be measured.
        assert!(!sst_bytes_unmeasurable(10, true, Some(4)));
        // Range properties are missing, e.g. in an SST written by an old version.
        assert!(sst_bytes_unmeasurable(10, false, Some(4)));
        assert!(sst_bytes_unmeasurable(10, false, None));
        // Every entry is a RocksDB tombstone, which range properties don't size.
        assert!(sst_bytes_unmeasurable(10, true, Some(0)));
        // An empty SST or one without MVCC properties has nothing unmeasured.
        assert!(!sst_bytes_unmeasurable(0, true, Some(0)));
        assert!(!sst_bytes_unmeasurable(10, true, None));
    }
}
