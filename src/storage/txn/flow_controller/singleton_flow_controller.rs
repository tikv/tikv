// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.

// #[PerformanceCriticalPath]
use std::{
    sync::{
        Arc,
        atomic::{AtomicU32, Ordering},
        mpsc::{self, Receiver, RecvTimeoutError, SyncSender},
    },
    thread::{Builder, JoinHandle},
    time::Duration,
};

use collections::HashMap;
use engine_rocks::FlowInfo;
use engine_traits::{CfNamesExt, FlowControlFactorsExt};
use getset::{CopyGetters, Setters};
use online_config::{ConfigChange, OnlineConfig};
use rand::Rng;
use tikv_util::{
    config::VersionTrack,
    smoother::{SMOOTHER_STALE_RECORD_THRESHOLD, SMOOTHER_TIME_RANGE_THRESHOLD, Smoother, Trend},
    sys::thread::StdThreadBuildWrapper,
    time::{Instant, Limiter},
};

use crate::storage::{config::FlowControlConfig, metrics::*};

pub(super) const TICK_DURATION: Duration = Duration::from_millis(1000);

pub(super) const RATIO_SCALE_FACTOR: u32 = 10_000_000;
const K_INC_SLOWDOWN_RATIO: f64 = 0.8;
const K_DEC_SLOWDOWN_RATIO: f64 = 1.0 / K_INC_SLOWDOWN_RATIO;
const MIN_THROTTLE_SPEED: f64 = 16.0 * 1024.0; // 16KB
const MAX_THROTTLE_SPEED: f64 = 200.0 * 1024.0 * 1024.0; // 200MB

const EMA_FACTOR: f64 = 0.6; // EMA stands for Exponential Moving Average

/// Flow controller is used to throttle the write rate at scheduler level,
/// aiming to substitute the write stall mechanism of RocksDB. It features in
/// two points:
///   * throttle at scheduler, so raftstore and apply won't be blocked anymore
///   * better control on the throttle rate to avoid QPS drop under heavy write
///
/// When write stall happens, the max speed of write rate max_delayed_write_rate
/// is limited to 16MB/s by default which doesn't take real disk ability into
/// account. It may underestimate the disk's throughout that 16MB/s is too small
/// at once, causing a very large jitter on the write duration.
/// Also, it decreases the delayed write rate further if the factors still
/// exceed the threshold. So under heavy write load, the write rate may be
/// throttled to a very low rate from time to time, causing QPS drop eventually.
///
/// For compaction pending bytes, we use discardable ratio to do flow control
/// which is separated mechanism from throttle speed. Compaction pending bytes
/// is a approximate value, usually, changes up and down dramatically, so it's
/// unwise to map compaction pending bytes to a specified throttle speed.
/// Instead, mapping it from soft limit to hard limit as 0% to 100% discardable
/// ratio. With this, there must be a point that foreground write rate is equal
/// to the background compaction pending bytes consuming rate so that compaction
/// pending bytes is kept around a steady level.
///
/// Here is a brief flow showing where the mechanism works:
/// grpc -> check should drop(discardable ratio) -> limiter -> async write to
/// raftstore
pub struct EngineFlowController {
    discard_ratio: Arc<AtomicU32>,
    limiter: Arc<Limiter>,
    tx: Option<SyncSender<Msg>>,
    handle: Option<std::thread::JoinHandle<()>>,
    config_tracker: Arc<VersionTrack<FlowControlConfig>>,
}

pub(super) enum Msg {
    Close,
    Enable,
    Disable,
}

impl Drop for EngineFlowController {
    fn drop(&mut self) {
        let h = self.handle.take();
        if h.is_none() {
            return;
        }

        if let Some(Err(e)) = self.tx.as_ref().map(|tx| tx.send(Msg::Close)) {
            error!("send quit message for flow controller failed"; "err" => ?e);
            return;
        }

        if let Err(e) = h.unwrap().join() {
            error!("join flow controller failed"; "err" => ?e);
        }
    }
}

impl EngineFlowController {
    // only for test
    pub fn empty() -> Self {
        Self {
            discard_ratio: Arc::new(AtomicU32::new(0)),
            limiter: Arc::new(Limiter::new(f64::INFINITY)),
            tx: None,
            handle: None,
            config_tracker: Arc::new(VersionTrack::default()),
        }
    }

    pub fn new<E: CfNamesExt + FlowControlFactorsExt + Send + 'static>(
        config: &FlowControlConfig,
        engine: E,
        flow_info_receiver: Receiver<FlowInfo>,
    ) -> Self {
        let limiter = Arc::new(
            <Limiter>::builder(f64::INFINITY)
                .refill(Duration::from_millis(1))
                // `min_wait` is used in the `consume_duration` method of `Limiter`. The final delay
                // duration is calculated in the `consume` method of `Bucket`. The formula is:
                //     self.min_wait - self.value / self.speed_limit.
                // where `self.value`` represents the current byte quota for write operations; it is
                // initialized to the maximum allowed value and is decreased by the size of each 
                // write. When the value becomes negative, write requests will be delayed.
                // 
                // By setting min_wait to 1, we can ensure flow control more smooth while avoid the
                // overhead caused by many short sleep calls.
                .min_wait(Duration::from_millis(1))
                .build(),
        );
        let discard_ratio = Arc::new(AtomicU32::new(0));
        let config_tracker = Arc::new(VersionTrack::new(config.clone()));
        let checker = FlowChecker::new(
            config_tracker.clone(),
            engine,
            discard_ratio.clone(),
            limiter.clone(),
        );
        let (tx, rx) = mpsc::sync_channel(5);

        Self {
            discard_ratio,
            limiter,
            tx: Some(tx),
            handle: Some(checker.start(rx, flow_info_receiver)),
            config_tracker,
        }
    }
}

impl EngineFlowController {
    pub fn should_drop(&self, _region_id: u64) -> bool {
        let ratio = self.discard_ratio.load(Ordering::Relaxed);
        let mut rng = rand::thread_rng();
        rng.gen_ratio(ratio, RATIO_SCALE_FACTOR)
    }

    #[cfg(test)]
    pub fn discard_ratio(&self, _region_id: u64) -> f64 {
        self.discard_ratio.load(Ordering::Relaxed) as f64 / RATIO_SCALE_FACTOR as f64
    }

    pub fn consume(&self, _region_id: u64, bytes: usize) -> Duration {
        self.limiter.consume_duration(bytes)
    }

    pub fn unconsume(&self, _region_id: u64, bytes: usize) {
        self.limiter.unconsume(bytes);
    }

    #[cfg(test)]
    pub fn total_bytes_consumed(&self, _region_id: u64) -> usize {
        self.limiter.total_bytes_consumed()
    }

    pub fn enable(&self, enable: bool) {
        if let Some(tx) = &self.tx {
            if enable {
                tx.send(Msg::Enable).unwrap();
            } else {
                tx.send(Msg::Disable).unwrap();
            }
        }
    }

    pub fn enabled(&self) -> bool {
        self.config_tracker.value().enable
    }

    pub fn update_config(&self, config_change: ConfigChange) -> online_config::Result<()> {
        self.config_tracker.update(|cfg| cfg.update(config_change))
    }

    #[cfg(test)]
    pub fn set_speed_limit(&self, _region_id: u64, speed_limit: f64) {
        self.limiter.set_speed_limit(speed_limit);
    }

    pub fn is_unlimited(&self, _region_id: u64) -> bool {
        self.limiter.speed_limit() == f64::INFINITY
    }
}

// CfFlowChecker records some statistics and states related to one CF.
// These statistics fall into five categories:
//   * memtable
//   * L0 files
//   * L0 production flow (flush flow)
//   * L0 consumption flow (compaction read flow of L0)
//   * pending compaction bytes
// And all of them are collected from the hook of RocksDB's event listener.
struct CfFlowChecker {
    // Memtable related
    last_num_memtables: Smoother<u64, 20, SMOOTHER_STALE_RECORD_THRESHOLD, 0>,
    memtable_debt: f64,
    memtable_init_speed: bool,

    // L0 files related
    // a few records of number of L0 files right after flush or L0 compaction
    // As we know, after flush the number of L0 files must increase by 1,
    // whereas, after L0 compaction the number of L0 files must decrease a lot
    // considering L0 compactions nearly includes all L0 files in a round.
    // So to evaluate the accumulation of L0 files, here only records the number
    // of L0 files right after L0 compactions.
    long_term_num_l0_files: Smoother<u64, 20, SMOOTHER_STALE_RECORD_THRESHOLD, 0>,

    // L0 production flow related
    last_flush_bytes: u64,
    last_flush_bytes_time: Instant,
    short_term_l0_production_flow: Smoother<u64, 10, SMOOTHER_STALE_RECORD_THRESHOLD, 0>,

    // L0 consumption flow related
    last_l0_bytes: u64,
    last_l0_bytes_time: Instant,
    short_term_l0_consumption_flow: Smoother<u64, 3, SMOOTHER_STALE_RECORD_THRESHOLD, 0>,

    // Pending compaction bytes related
    // When the write flow is about 100MB/s, we observed that the compaction ops
    // is about 2.5, it means there are 750 compaction events in 5 minutes.
    long_term_pending_bytes:
        Option<Smoother<f64, 1024, SMOOTHER_STALE_RECORD_THRESHOLD, SMOOTHER_TIME_RANGE_THRESHOLD>>,
    pending_bytes_before_unsafe_destroy_range: Option<f64>,
    // Candidate avg pending-bytes baseline captured before a base-level
    // increase. It is promoted to the active guard only if the first
    // post-change raw pending-bytes sample crosses the soft limit.
    base_level_jump_candidate_baseline_log2: Option<f64>,
    // Active baseline for a base-level pending-bytes jump guard. While this is
    // set, pending-bytes flow control is suppressed until both avg and recent
    // samples are below the soft limit.
    base_level_jump_guard_baseline_log2: Option<f64>,
    last_base_level: Option<u64>,

    // On start related markers. Because after restart, the memtable, l0 files
    // and compaction pending bytes may be high on start. If throttle on start
    // at once, it may get a low throttle speed as initialization cause it may
    // has no write flow after restart. So use the markers to make sure only
    // throttled after the the memtable, l0 files and compaction pending bytes
    // go beyond the threshold again.
    on_start_memtable: bool,
    on_start_l0_files: bool,
    on_start_pending_bytes: bool,
}

#[derive(Clone, Copy)]
enum PendingBytesJumpSource {
    UnsafeDestroyRange,
    BaseLevelChange,
}

impl PendingBytesJumpSource {
    fn as_str(self) -> &'static str {
        match self {
            PendingBytesJumpSource::UnsafeDestroyRange => "unsafe_destroy_range",
            PendingBytesJumpSource::BaseLevelChange => "base_level_change",
        }
    }

    fn ignored_sample_counter_label(self) -> Option<&'static str> {
        match self {
            // Unsafe destroy range records the jump once when the destroy range
            // finishes. Do not turn that counter into a per-sample metric.
            PendingBytesJumpSource::UnsafeDestroyRange => None,
            PendingBytesJumpSource::BaseLevelChange => Some("pending_bytes_base_level_jump"),
        }
    }
}

impl Default for CfFlowChecker {
    fn default() -> Self {
        CfFlowChecker::new(true)
    }
}

impl CfFlowChecker {
    pub fn new(include_pending_bytes: bool) -> Self {
        Self {
            last_num_memtables: Smoother::default(),
            memtable_debt: 0.0,
            memtable_init_speed: false,
            long_term_num_l0_files: Smoother::default(),
            last_flush_bytes: 0,
            last_flush_bytes_time: Instant::now_coarse(),
            short_term_l0_production_flow: Smoother::default(),
            last_l0_bytes: 0,
            last_l0_bytes_time: Instant::now_coarse(),
            short_term_l0_consumption_flow: Smoother::default(),
            long_term_pending_bytes: if include_pending_bytes {
                Some(Smoother::default())
            } else {
                None
            },
            pending_bytes_before_unsafe_destroy_range: None,
            base_level_jump_candidate_baseline_log2: None,
            base_level_jump_guard_baseline_log2: None,
            last_base_level: None,
            on_start_memtable: true,
            on_start_l0_files: true,
            on_start_pending_bytes: true,
        }
    }
}

pub trait FlowControlFactorStore {
    fn num_files_at_level(&self, region_id: u64, cf: &str, level: usize) -> u64;
    fn num_immutable_mem_table(&self, region_id: u64, cf: &str) -> u64;
    fn pending_compaction_bytes(&self, region_id: u64, cf: &str) -> u64;
    fn base_level(&self, _region_id: u64, _cf: &str) -> Option<u64> {
        None
    }
    fn cf_names(&self, region_id: u64) -> Vec<String>;
}

impl<E: FlowControlFactorsExt + CfNamesExt> FlowControlFactorStore for E {
    fn cf_names(&self, _region_id: u64) -> Vec<String> {
        CfNamesExt::cf_names(self)
            .iter()
            .map(|v| v.to_string())
            .collect()
    }

    fn num_files_at_level(&self, _region_id: u64, cf: &str, level: usize) -> u64 {
        match self.get_cf_num_files_at_level(cf, level) {
            Ok(Some(n)) => n,
            _ => 0,
        }
    }
    fn num_immutable_mem_table(&self, _region_id: u64, cf: &str) -> u64 {
        match self.get_cf_num_immutable_mem_table(cf) {
            Ok(Some(n)) => n,
            _ => 0,
        }
    }
    fn pending_compaction_bytes(&self, _region_id: u64, cf: &str) -> u64 {
        match self.get_cf_pending_compaction_bytes(cf) {
            Ok(Some(n)) => n,
            _ => 0,
        }
    }
    fn base_level(&self, _region_id: u64, cf: &str) -> Option<u64> {
        self.get_cf_base_level(cf).unwrap_or_default()
    }
}

#[derive(CopyGetters, Setters)]
pub(super) struct FlowChecker<E: FlowControlFactorStore + Send + 'static> {
    config_tracker: Arc<VersionTrack<FlowControlConfig>>,

    // CfFlowChecker for each CF.
    cf_checkers: HashMap<String, CfFlowChecker>,
    // Record which CF is taking control of throttling, the throttle speed is
    // decided based on the statistics of the throttle CF. If the multiple CFs
    // exceed the threshold, choose the larger one.
    throttle_cf: Option<String>,
    // Discard ratio is decided by pending compaction bytes, it's the ratio to
    // drop write requests(return ServerIsBusy to TiDB) randomly.
    discard_ratio: Arc<AtomicU32>,

    #[getset(set = "pub")]
    engine: E,
    limiter: Arc<Limiter>,
    // Records the foreground write flow at scheduler level of last few seconds.
    write_flow_recorder: Smoother<u64, 30, SMOOTHER_STALE_RECORD_THRESHOLD, 0>,

    last_record_time: Instant,
    last_speed: f64,
    // Tracks the L0-only baseline speed while L0 owns throttling so L0
    // slowdowns are preserved even if memtable pressure clamps the effective
    // limiter down to MIN_THROTTLE_SPEED.
    l0_speed_limit: Option<f64>,
    wait_for_destroy_range_finish: bool,

    region_id: u64,
    rc: AtomicU32,
}

impl<E: FlowControlFactorStore + Send + 'static> FlowChecker<E> {
    pub fn new(
        config: Arc<VersionTrack<FlowControlConfig>>,
        engine: E,
        discard_ratio: Arc<AtomicU32>,
        limiter: Arc<Limiter>,
    ) -> Self {
        Self::new_with_region_id(0, config, engine, discard_ratio, limiter)
    }

    pub fn new_with_region_id(
        region_id: u64,
        config_tracker: Arc<VersionTrack<FlowControlConfig>>,
        engine: E,
        discard_ratio: Arc<AtomicU32>,
        limiter: Arc<Limiter>,
    ) -> Self {
        let include_pending_bytes = region_id == 0;
        let cf_checkers = engine
            .cf_names(region_id)
            .into_iter()
            .map(|cf_name| (cf_name, CfFlowChecker::new(include_pending_bytes)))
            .collect();

        Self {
            region_id,
            config_tracker,
            engine,
            discard_ratio,
            limiter,
            write_flow_recorder: Smoother::default(),
            cf_checkers,
            throttle_cf: None,
            last_record_time: Instant::now_coarse(),
            last_speed: 0.0,
            l0_speed_limit: None,
            wait_for_destroy_range_finish: false,
            rc: AtomicU32::new(1),
        }
    }

    pub fn on_flow_info_msg(&mut self, flow_info: Result<FlowInfo, RecvTimeoutError>) {
        let current_cfg = self.config_tracker.value().clone();
        match flow_info {
            Ok(FlowInfo::L0(cf, l0_bytes, ..)) => {
                self.collect_l0_consumption_stats(&cf, l0_bytes);
                if current_cfg.enable {
                    self.on_l0_change(cf)
                }
            }
            Ok(FlowInfo::L0Intra(cf, diff_bytes, ..)) => {
                if diff_bytes > 0 {
                    // Intra L0 merges some deletion records, so regard it as a L0 compaction.
                    self.collect_l0_consumption_stats(&cf, diff_bytes);
                    if current_cfg.enable {
                        self.on_l0_change(cf);
                    }
                } else if current_cfg.enable {
                    self.maybe_recover_l0_throttle_on_zero_byte_intra(&cf);
                }
            }
            Ok(FlowInfo::Flush(cf, flush_bytes, ..)) => {
                self.collect_l0_production_stats(&cf, flush_bytes);
                if current_cfg.enable {
                    self.on_memtable_change(&cf);
                    self.on_l0_change(cf)
                }
            }
            Ok(FlowInfo::Compaction(cf, ..)) => {
                if current_cfg.enable {
                    self.on_pending_compaction_bytes_change(cf);
                }
            }
            Ok(FlowInfo::BeforeUnsafeDestroyRange(..)) => {
                if !current_cfg.enable {
                    return;
                }
                if self.wait_for_destroy_range_finish {
                    // Concurrent unsafe destroy range, ignore the second one
                    info!("concurrent unsafe destroy range, ignore");
                    return;
                }
                self.wait_for_destroy_range_finish = true;
                let soft = (current_cfg.soft_pending_compaction_bytes_limit.0 as f64).log2();
                for (cf, cf_checker) in &mut self.cf_checkers {
                    if let Some(long_term_pending_bytes) =
                        cf_checker.long_term_pending_bytes.as_ref()
                    {
                        let v = long_term_pending_bytes.get_avg();
                        if v <= soft {
                            // Bookkeeping only: record the baseline for the later
                            // jump check. Downgraded to DEBUG to avoid a log storm
                            // when UDR is triggered at very high frequency.
                            debug!(
                                "before unsafe destroy range";
                                "cf" => cf,
                                "pending_bytes_log2" => v
                            );
                            cf_checker.pending_bytes_before_unsafe_destroy_range = Some(v);
                        }
                    }
                }
            }
            Ok(FlowInfo::AfterUnsafeDestroyRange(..)) => {
                if !current_cfg.enable {
                    return;
                }
                self.wait_for_destroy_range_finish = false;
                for (cf, cf_checker) in &mut self.cf_checkers {
                    if let Some(before) = cf_checker.pending_bytes_before_unsafe_destroy_range {
                        let soft =
                            (current_cfg.soft_pending_compaction_bytes_limit.0 as f64).log2();
                        let current_pending_bytes =
                            (self.engine.pending_compaction_bytes(self.region_id, cf) as f64)
                                .log2();

                        let avg_pending_bytes = if let Some(long_term_pending_bytes) =
                            cf_checker.long_term_pending_bytes.as_ref()
                        {
                            long_term_pending_bytes.get_avg()
                        } else {
                            current_pending_bytes
                        };

                        assert!(before < soft);
                        if current_pending_bytes >= soft || avg_pending_bytes >= soft {
                            // There is a pending bytes jump. Flow control for
                            // compaction bytes won't be re-enabled until the
                            // pending bytes drop below the soft limit. This is the
                            // abnormal path that deserves a visible log line.
                            SCHED_THROTTLE_ACTION_COUNTER
                                .with_label_values(&[cf, "pending_bytes_jump"])
                                .inc();
                            info!(
                                "pending compaction bytes jump after unsafe destroy range";
                                "cf" => cf,
                                "before_log2" => before,
                                "current_pending_bytes_log2" => current_pending_bytes,
                                "avg_pending_bytes_log2" => avg_pending_bytes,
                                "soft_limit_log2" => soft,
                            );
                        } else {
                            // Normal path: pending bytes were cleared or dropped,
                            // which is the vast majority of UDR events. Keep it out
                            // of the default log and only track it with a metric to
                            // avoid a log storm; downgrade the state-change log to
                            // DEBUG.
                            cf_checker.pending_bytes_before_unsafe_destroy_range = None;
                            SCHED_THROTTLE_ACTION_COUNTER
                                .with_label_values(&[cf, "pending_bytes_no_jump"])
                                .inc();
                            debug!(
                                "re-enabled compaction pending bytes flow control";
                                "cf" => cf,
                            );
                        }
                    }
                }
            }
            Ok(FlowInfo::Created(..)) => {}
            Ok(FlowInfo::Destroyed(..)) => {}
            Err(e) => {
                error!("failed to receive compaction info {:?}", e);
            }
        }
    }

    fn poll_once(
        &mut self,
        flow_info_receiver: &Receiver<FlowInfo>,
        deadline: &mut std::time::Instant,
    ) {
        let msg = flow_info_receiver.recv_deadline(*deadline);
        let timed_out = matches!(msg, Err(RecvTimeoutError::Timeout));
        if !timed_out {
            self.on_flow_info_msg(msg);
        }
        if timed_out || std::time::Instant::now() >= *deadline {
            self.maybe_recover_memtable_throttle();
            let (rate, cf_throttle_flags) = self.update_statistics();
            for (cf, val) in cf_throttle_flags {
                SCHED_THROTTLE_CF_GAUGE.with_label_values(&[cf]).set(val);
            }
            SCHED_WRITE_FLOW_GAUGE.set(rate as i64);
            *deadline = std::time::Instant::now() + TICK_DURATION;
        }
    }

    fn start(self, rx: Receiver<Msg>, flow_info_receiver: Receiver<FlowInfo>) -> JoinHandle<()> {
        Builder::new()
            .name(thd_name!("flow-checker"))
            .spawn_wrapper(move || {
                let mut checker = self;
                let mut deadline = std::time::Instant::now();
                loop {
                    match rx.try_recv() {
                        Ok(Msg::Close) => break,
                        Ok(Msg::Disable) => {
                            checker.reset_statistics();
                        }
                        Ok(Msg::Enable) => {}
                        Err(_) => {}
                    }

                    checker.poll_once(&flow_info_receiver, &mut deadline);
                }
            })
            .unwrap()
    }

    fn has_memtable_pressure(num_memtables: u64, memtables_threshold: u64) -> bool {
        num_memtables > 0 && num_memtables >= memtables_threshold
    }

    fn clear_throttle_state(&mut self) {
        self.throttle_cf = None;
        self.l0_speed_limit = None;
        for cf_checker in self.cf_checkers.values_mut() {
            cf_checker.memtable_init_speed = false;
            cf_checker.memtable_debt = 0.0;
        }
    }

    fn active_memtable_throttle_cf(&self) -> Option<&str> {
        if self.limiter.speed_limit() == f64::INFINITY {
            return None;
        }
        self.throttle_cf.as_deref().filter(|cf| {
            self.cf_checkers
                .get(*cf)
                .is_some_and(|c| c.memtable_init_speed)
        })
    }

    fn find_memtable_pressure_cf(&self, exclude_cf: Option<&str>) -> Option<String> {
        let memtables_threshold = self.config_tracker.value().memtables_threshold;
        self.cf_checkers
            .iter()
            .filter(|(cf, c)| Some(cf.as_str()) != exclude_cf && !c.on_start_memtable)
            .filter_map(|(cf, _)| {
                let n = self.engine.num_immutable_mem_table(self.region_id, cf);
                Self::has_memtable_pressure(n, memtables_threshold).then(|| (cf.clone(), n))
            })
            .max_by(|a, b| a.1.cmp(&b.1).then_with(|| a.0.cmp(&b.0)))
            .map(|(cf, _)| cf)
    }

    fn find_l0_pressure_cf(&self, exclude_cf: Option<&str>) -> Option<String> {
        let l0_files_threshold = self.config_tracker.value().l0_files_threshold;
        self.cf_checkers
            .iter()
            .filter(|(cf, c)| Some(cf.as_str()) != exclude_cf && !c.on_start_l0_files)
            .filter_map(|(cf, _)| {
                let n = self.engine.num_files_at_level(self.region_id, cf, 0);
                (n > l0_files_threshold).then(|| (cf.clone(), n))
            })
            .max_by(|a, b| a.1.cmp(&b.1).then_with(|| a.0.cmp(&b.0)))
            .map(|(cf, _)| cf)
    }

    fn l0_init_speed(&mut self) -> f64 {
        if self.last_speed < f64::EPSILON {
            self.write_flow_recorder.get_percentile_90() as f64
        } else {
            self.last_speed
        }
    }

    /// Transitions an active `memtable_init`-owned limiter to L0 ownership on
    /// `l0_cf`, initializing `l0_speed_limit` from the standard L0 startup rule
    /// (`last_speed`, or foreground write-flow p90) rather than inheriting a
    /// memtable-clamped rate as the L0 baseline.
    ///
    /// When `retain_active_memtable_restriction` is true and a startup-eligible
    /// CF still has live memtable pressure with a stricter effective rate than
    /// the initialized L0 baseline, the difference is recorded as
    /// `memtable_debt` on that CF so protection stays in effect until memtable
    /// pressure clears.
    fn transition_memtable_to_l0(
        &mut self,
        l0_cf: String,
        retain_active_memtable_restriction: bool,
    ) {
        let old_effective = self
            .limiter
            .speed_limit()
            .clamp(MIN_THROTTLE_SPEED, MAX_THROTTLE_SPEED);
        let active_memtable_cf = if retain_active_memtable_restriction {
            self.find_memtable_pressure_cf(None)
        } else {
            None
        };

        for cf_checker in self.cf_checkers.values_mut() {
            cf_checker.memtable_init_speed = false;
            cf_checker.memtable_debt = 0.0;
        }

        let x = self.l0_init_speed();
        if let Some(memtable_cf) = active_memtable_cf {
            let l0_base = if x < f64::EPSILON {
                old_effective
            } else {
                x.clamp(MIN_THROTTLE_SPEED, MAX_THROTTLE_SPEED)
            };
            self.throttle_cf = Some(l0_cf);
            self.l0_speed_limit = Some(l0_base);
            if old_effective < l0_base {
                self.cf_checkers
                    .get_mut(&memtable_cf)
                    .unwrap()
                    .memtable_debt = (l0_base - old_effective) / (1024.0 * 1024.0);
                self.update_speed_limit(old_effective);
            } else {
                self.update_speed_limit(l0_base);
            }
            return;
        }

        if !(f64::EPSILON..=MAX_THROTTLE_SPEED).contains(&x) {
            self.update_speed_limit(f64::INFINITY);
            return;
        }

        let l0_base = x.max(MIN_THROTTLE_SPEED);
        self.throttle_cf = Some(l0_cf);
        self.l0_speed_limit = Some(l0_base);
        self.update_speed_limit(l0_base);
    }

    fn recover_from_memtable_throttle(&mut self, recovered_cf: &str) {
        if let Some(cf_checker) = self.cf_checkers.get_mut(recovered_cf) {
            cf_checker.memtable_init_speed = false;
            cf_checker.memtable_debt = 0.0;
        }

        // Check live immutable memtable counts on other CFs so a stale sample
        // cannot block recovery, while genuine pressure on another CF can take
        // over throttling.
        if let Some(next_cf) = self.find_memtable_pressure_cf(Some(recovered_cf)) {
            self.throttle_cf = Some(next_cf.clone());
            self.cf_checkers
                .get_mut(&next_cf)
                .unwrap()
                .memtable_init_speed = true;
            return;
        }

        // If any CF (including the recovering CF whose memtables just flushed)
        // has live L0 pressure, hand off the shared limiter to L0 throttling
        // using the standard L0 startup rate rather than inheriting a
        // memtable-clamped rate as the L0 baseline.
        if let Some(l0_cf) = self.find_l0_pressure_cf(None) {
            self.transition_memtable_to_l0(l0_cf, false);
            return;
        }

        self.update_speed_limit(f64::INFINITY);
    }

    fn recover_from_l0_throttle(&mut self, recovered_cf: &str) {
        let l0_files_threshold = self.config_tracker.value().l0_files_threshold;
        // Re-check live L0 count so we never release an active L0 owner while
        // its live L0 count still exceeds the threshold (for example, when a
        // new L0 file became visible between collect_l0_production_stats and
        // memtable-to-L0 handoff).
        let live_l0_files = self
            .engine
            .num_files_at_level(self.region_id, recovered_cf, 0);
        SCHED_L0_GAUGE
            .with_label_values(&[recovered_cf])
            .set(live_l0_files as i64);
        if live_l0_files > l0_files_threshold {
            return;
        }

        // Prefer handing off to another CF with live L0 pressure first so an
        // L0-owned limiter stays L0-owned and preserves any refundable L0-mode
        // memtable_debt on other CFs.
        if let Some(l0_cf) = self.find_l0_pressure_cf(Some(recovered_cf)) {
            self.throttle_cf = Some(l0_cf);
            return;
        }

        // No CF has live L0 pressure anymore: save last_speed from the tracked
        // L0 baseline (falling back to effective limit plus outstanding
        // positive memtable_debt) before either handing off to memtable or
        // releasing to unlimited, so prolonged memtable throttling cannot
        // decay p90 and drag down the next L0 episode's starting rate.
        let pending_memtable_debt_bytes: f64 = self
            .cf_checkers
            .values()
            .map(|c| c.memtable_debt.max(0.0) * 1024.0 * 1024.0)
            .sum();
        let l0_baseline_speed = self
            .l0_speed_limit
            .unwrap_or_else(|| self.limiter.speed_limit() + pending_memtable_debt_bytes)
            .min(MAX_THROTTLE_SPEED);
        self.last_speed = (l0_baseline_speed * K_DEC_SLOWDOWN_RATIO).min(MAX_THROTTLE_SPEED);

        if let Some(memtable_cf) = self.find_memtable_pressure_cf(None) {
            self.throttle_cf = Some(memtable_cf.clone());
            self.l0_speed_limit = None;
            self.cf_checkers
                .get_mut(&memtable_cf)
                .unwrap()
                .memtable_init_speed = true;
            return;
        }

        self.update_speed_limit(f64::INFINITY);
    }

    fn maybe_recover_l0_throttle_on_zero_byte_intra(&mut self, cf: &str) {
        if self.limiter.speed_limit() == f64::INFINITY || self.throttle_cf.as_deref() != Some(cf) {
            return;
        }
        if self
            .cf_checkers
            .get(cf)
            .is_none_or(|c| c.memtable_init_speed || c.on_start_l0_files)
        {
            return;
        }
        self.recover_from_l0_throttle(cf);
    }

    /// Refunds outstanding positive `memtable_debt` back into an active
    /// L0-owned limiter once no startup-eligible CF has live memtable pressure.
    /// Does nothing (and performs zero engine queries) when no CF holds
    /// positive debt or when the limiter is idle or `memtable_init`-owned.
    fn maybe_refund_l0_memtable_debt(&mut self) {
        if self.limiter.speed_limit() == f64::INFINITY
            || self.active_memtable_throttle_cf().is_some()
        {
            return;
        }
        let total_debt: f64 = self
            .cf_checkers
            .values()
            .map(|c| c.memtable_debt.max(0.0))
            .sum();
        if total_debt <= 0.0 {
            return;
        }
        if self.find_memtable_pressure_cf(None).is_some() {
            return;
        }
        for cf_checker in self.cf_checkers.values_mut() {
            if cf_checker.memtable_debt > 0.0 {
                cf_checker.memtable_debt = 0.0;
            }
        }
        let speed = self
            .l0_speed_limit
            .unwrap_or_else(|| self.limiter.speed_limit() + total_debt * 1024.0 * 1024.0)
            .clamp(MIN_THROTTLE_SPEED, MAX_THROTTLE_SPEED);
        self.update_speed_limit(speed);
    }

    /// Actively checks for recovery on the periodic tick when throttling is
    /// active:
    /// - For `memtable_init`-owned limiters, polls live immutable memtables on
    ///   the owner CF and releases/hands off once pressure clears.
    /// - For L0-owned limiters, checks live memtable pressure only when
    ///   positive `memtable_debt` is pending, refunding it once no eligible CF
    ///   has live memtable pressure (otherwise performing zero engine queries).
    pub(super) fn maybe_recover_memtable_throttle(&mut self) {
        let control_cfg = self.config_tracker.value().clone();
        if !control_cfg.enable || self.limiter.speed_limit() == f64::INFINITY {
            return;
        }

        let memtables_threshold = control_cfg.memtables_threshold;
        if let Some(owner_cf) = self.active_memtable_throttle_cf().map(str::to_owned) {
            let num_memtables = self
                .engine
                .num_immutable_mem_table(self.region_id, &owner_cf);
            SCHED_MEMTABLE_GAUGE
                .with_label_values(&[&owner_cf])
                .set(num_memtables as i64);
            if !Self::has_memtable_pressure(num_memtables, memtables_threshold) {
                self.recover_from_memtable_throttle(&owner_cf);
            }
        } else {
            self.maybe_refund_l0_memtable_debt();
        }
    }

    pub fn reset_statistics(&mut self) {
        SCHED_L0_TARGET_FLOW_GAUGE.set(0);
        for cf in self.cf_checkers.keys() {
            SCHED_THROTTLE_CF_GAUGE.with_label_values(&[cf]).set(0);
            SCHED_PENDING_COMPACTION_BYTES_GAUGE
                .with_label_values(&[cf])
                .set(0);
            SCHED_MEMTABLE_GAUGE.with_label_values(&[cf]).set(0);
            SCHED_L0_GAUGE.with_label_values(&[cf]).set(0);
            SCHED_L0_AVG_GAUGE.with_label_values(&[cf]).set(0);
            SCHED_L0_FLOW_GAUGE.with_label_values(&[cf]).set(0);
            SCHED_FLUSH_FLOW_GAUGE.with_label_values(&[cf]).set(0);
        }
        SCHED_WRITE_FLOW_GAUGE.set(0);
        SCHED_THROTTLE_FLOW_GAUGE.set(0);
        self.limiter.set_speed_limit(f64::INFINITY);
        SCHED_DISCARD_RATIO_GAUGE.set(0);
        self.discard_ratio.store(0, Ordering::Relaxed);
        self.wait_for_destroy_range_finish = false;
        self.clear_throttle_state();
        self.last_speed = 0.0;
        for cf_checker in self.cf_checkers.values_mut() {
            cf_checker.last_num_memtables = Smoother::default();
            cf_checker.pending_bytes_before_unsafe_destroy_range = None;
            cf_checker.base_level_jump_candidate_baseline_log2 = None;
            cf_checker.base_level_jump_guard_baseline_log2 = None;
            cf_checker.last_base_level = None;
        }
    }

    pub fn update_statistics(&mut self) -> (f64, HashMap<&str, i64>) {
        let mut cf_throttle_flags = HashMap::default();
        if let Some(throttle_cf) = self.throttle_cf.as_ref() {
            cf_throttle_flags.insert(throttle_cf.as_str(), 1);
            for cf in self.cf_checkers.keys() {
                if cf != throttle_cf {
                    cf_throttle_flags.insert(cf.as_str(), 0);
                }
            }
        } else {
            for cf in self.cf_checkers.keys() {
                cf_throttle_flags.insert(cf.as_str(), 0);
            }
        }

        // calculate foreground write flow
        let dur = self.last_record_time.saturating_elapsed_secs();
        if dur < f64::EPSILON {
            return (0.0, cf_throttle_flags);
        }
        let rate = self.limiter.total_bytes_consumed() as f64 / dur;
        // don't record those write rate of 0.
        // For closed loop system, if all the requests are delayed(assume > 1s),
        // then in the next second, the write rate would be 0. But it doesn't
        // reflect the real write rate, so just ignore it.
        if self.limiter.total_bytes_consumed() != 0 {
            self.write_flow_recorder.observe(rate as u64);
        }

        self.last_record_time = Instant::now_coarse();

        self.limiter.reset_statistics();
        (rate, cf_throttle_flags)
    }

    pub(super) fn pending_compaction_bytes(&self, cf: &str) -> u64 {
        self.engine.pending_compaction_bytes(self.region_id, cf)
    }

    pub(super) fn on_pending_compaction_bytes_change(&mut self, cf: String) -> u64 {
        // Check the base level around pending bytes so a RocksDB version switch
        // during the pending bytes read is not missed.
        let mut base_level_increased = self.detect_base_level_increase(&cf);
        let mut pending_compaction_bytes = self.pending_compaction_bytes(&cf);
        if self.detect_base_level_increase(&cf) {
            base_level_increased = true;
            pending_compaction_bytes = self.pending_compaction_bytes(&cf);
        }
        if base_level_increased {
            // Try to arm the guard with the first pending-bytes sample read after
            // the base-level increase, before that sample is observed by the
            // smoother.
            self.try_arm_base_level_pending_bytes_jump_guard(&cf, pending_compaction_bytes);
        }
        self.on_pending_compaction_bytes_change_cf(pending_compaction_bytes, cf);
        pending_compaction_bytes
    }

    fn log2_or_zero(value: u64) -> f64 {
        let log2 = (value as f64).log2();
        if log2.is_finite() {
            log2
        } else {
            // The input is u64, so the only non-finite case is 0.log2() == -inf.
            // Treat it as no pending bytes; this also keeps the smoother sum finite.
            0.0
        }
    }

    pub fn on_pending_compaction_bytes_change_cf(
        &mut self,
        pending_compaction_bytes: u64,
        cf: String,
    ) {
        let control_cfg = self.config_tracker.value().clone();
        let hard_limit_log2 = (control_cfg.hard_pending_compaction_bytes_limit.0 as f64).log2();
        let soft_limit_log2 = (control_cfg.soft_pending_compaction_bytes_limit.0 as f64).log2();
        // Because pending compaction bytes changes dramatically, take the
        // logarithm of pending compaction bytes to make the values fall into
        // a relative small range
        let recent_pending_compaction_bytes_log2 = Self::log2_or_zero(pending_compaction_bytes);

        let checker = self.cf_checkers.get_mut(&cf).unwrap();
        // only be called by v1
        if let Some(long_term_pending_bytes) = checker.long_term_pending_bytes.as_mut() {
            long_term_pending_bytes.observe(recent_pending_compaction_bytes_log2);
            SCHED_PENDING_COMPACTION_BYTES_GAUGE
                .with_label_values(&[&cf])
                .set((long_term_pending_bytes.get_avg() * RATIO_SCALE_FACTOR as f64) as i64);

            // do special check on start, see the comment of the variable definition for
            // detail.
            if checker.on_start_pending_bytes {
                if recent_pending_compaction_bytes_log2 < soft_limit_log2
                    || long_term_pending_bytes.trend() == Trend::Increasing
                {
                    // the write is accumulating, still need to throttle
                    checker.on_start_pending_bytes = false;
                } else {
                    // still on start, should not throttle now
                    return;
                }
            }

            let avg_pending_compaction_bytes_log2 = long_term_pending_bytes.get_avg();
            // Unsafe destroy range has a begin/end event pair. While the range
            // deletion is still running, keep the guard armed even if the current
            // samples look normal; the delete-files phase may still make RocksDB's
            // pending bytes estimate unstable. Once the end event arrives, the
            // source is finished and the normal recovery rule can clear the guard.
            let unsafe_destroy_range_finished = !self.wait_for_destroy_range_finish;
            let ignore = [
                (
                    PendingBytesJumpSource::UnsafeDestroyRange,
                    unsafe_destroy_range_finished,
                ),
                (PendingBytesJumpSource::BaseLevelChange, true),
            ]
            .into_iter()
            .any(|(source, source_finished)| {
                Self::should_ignore_pending_bytes_jump(
                    checker,
                    &cf,
                    avg_pending_compaction_bytes_log2,
                    recent_pending_compaction_bytes_log2,
                    soft_limit_log2,
                    source_finished,
                    source,
                )
            });

            // The discard ratio is global. Let the CF with the largest recent
            // pending bytes sample update it, so a less pressured CF does not
            // overwrite the ratio chosen by the current bottleneck.
            for checker in self.cf_checkers.values() {
                if let Some(long_term_pending_bytes) = checker.long_term_pending_bytes.as_ref() {
                    if recent_pending_compaction_bytes_log2 < long_term_pending_bytes.get_recent() {
                        return;
                    }
                }
            }

            let mut ratio = if avg_pending_compaction_bytes_log2 < soft_limit_log2 || ignore {
                0
            } else {
                let new_ratio = (avg_pending_compaction_bytes_log2 - soft_limit_log2)
                    / (hard_limit_log2 - soft_limit_log2);
                let old_ratio = self.discard_ratio.load(Ordering::Relaxed);

                // Because pending compaction bytes changes up and down, so using
                // EMA(Exponential Moving Average) to smooth it.
                (if old_ratio != 0 {
                    EMA_FACTOR * (old_ratio as f64 / RATIO_SCALE_FACTOR as f64)
                        + (1.0 - EMA_FACTOR) * new_ratio
                } else if new_ratio > 0.01 {
                    0.01
                } else {
                    new_ratio
                } * RATIO_SCALE_FACTOR as f64) as u32
            };
            SCHED_DISCARD_RATIO_GAUGE.set(ratio as i64);
            if ratio > RATIO_SCALE_FACTOR {
                ratio = RATIO_SCALE_FACTOR;
            }
            self.discard_ratio.store(ratio, Ordering::Relaxed);
        }
    }

    pub(super) fn detect_base_level_increase(&mut self, cf: &str) -> bool {
        let current_base_level = self.engine.base_level(self.region_id, cf);
        let checker = self.cf_checkers.get_mut(cf).unwrap();
        let previous_base_level = checker.last_base_level;
        checker.last_base_level = current_base_level;
        if let (Some(last), Some(current)) = (previous_base_level, current_base_level) {
            if last != current {
                // With dynamic level bytes, RocksDB starts an empty CF with the base
                // level at the last level. In TiKV's usual L0..L6 layout, the base
                // level begins at L6, then moves toward lower-numbered levels as
                // data grows: 6 -> 5 -> 4 -> 3 -> 2 -> 1.
                //
                // A base-level decrease is usually not the problematic direction.
                // It makes more levels active and lets RocksDB spread the LSM over
                // a wider target-size ladder. The suspicious direction is a
                // base-level increase, such as 1 -> 2. It means the active LSM has
                // one fewer level, so level targets around the old base can be
                // recomputed downward. That can make RocksDB's estimated pending
                // compaction bytes jump even when raw bytes did not really grow.
                let base_level_increased = current > last;
                if base_level_increased {
                    self.record_base_level_change_baseline(cf);
                }
                info!(
                    "rocksdb base level changed";
                    "cf" => cf,
                    "last_base_level" => last,
                    "current_base_level" => current,
                    "base_level_increased" => base_level_increased,
                );
                return base_level_increased;
            }
        }
        false
    }

    pub(super) fn record_base_level_change_baseline(&mut self, cf: &str) {
        let soft_limit_log2 = (self
            .config_tracker
            .value()
            .soft_pending_compaction_bytes_limit
            .0 as f64)
            .log2();
        let checker = self.cf_checkers.get_mut(cf).unwrap();
        if checker.on_start_pending_bytes
            || checker.base_level_jump_guard_baseline_log2.is_some()
            || checker.base_level_jump_candidate_baseline_log2.is_some()
        {
            return;
        }
        if let Some(long_term_pending_bytes) = checker.long_term_pending_bytes.as_ref() {
            let avg_pending_compaction_bytes_log2 = long_term_pending_bytes.get_avg();
            let last_observed_pending_compaction_bytes_log2 = long_term_pending_bytes.get_recent();
            if long_term_pending_bytes.get_count() > 0
                && avg_pending_compaction_bytes_log2 < soft_limit_log2
                && last_observed_pending_compaction_bytes_log2 < soft_limit_log2
            {
                checker.base_level_jump_candidate_baseline_log2 =
                    Some(avg_pending_compaction_bytes_log2);
                checker.base_level_jump_guard_baseline_log2 = None;
            }
        }
    }

    // A candidate baseline is recorded before the base-level increase. This
    // function consumes that candidate and arms the active guard only when the
    // first post-change raw pending-bytes sample is already above soft.
    fn try_arm_base_level_pending_bytes_jump_guard(
        &mut self,
        cf: &str,
        pending_compaction_bytes: u64,
    ) {
        let soft_limit_log2 = (self
            .config_tracker
            .value()
            .soft_pending_compaction_bytes_limit
            .0 as f64)
            .log2();
        let recent_pending_compaction_bytes_log2 = Self::log2_or_zero(pending_compaction_bytes);

        let checker = self.cf_checkers.get_mut(cf).unwrap();
        let Some(baseline_log2) = checker.base_level_jump_candidate_baseline_log2.take() else {
            return;
        };
        // The pre-change baseline is recorded only when both avg and recent
        // samples are below soft. If this first post-change raw sample is still
        // below soft, the new average cannot cross soft either, so later jumps
        // should not be attributed to this base-level transition.
        if recent_pending_compaction_bytes_log2 < soft_limit_log2 {
            return;
        }

        if checker.base_level_jump_guard_baseline_log2.is_some() {
            return;
        }
        checker.base_level_jump_guard_baseline_log2 = Some(baseline_log2);
        SCHED_THROTTLE_ACTION_COUNTER
            .with_label_values(&[cf, "pending_bytes_base_level_jump"])
            .inc();
        info!(
            "start pending compaction bytes jump control after base level change";
            "cf" => cf,
            "recent_pending_compaction_bytes_log2" => recent_pending_compaction_bytes_log2,
            "baseline_log2" => baseline_log2,
            "soft_limit_log2" => soft_limit_log2,
        );
    }

    fn should_ignore_pending_bytes_jump(
        checker: &mut CfFlowChecker,
        cf: &str,
        avg_pending_compaction_bytes_log2: f64,
        recent_pending_compaction_bytes_log2: f64,
        soft_limit_log2: f64,
        source_finished: bool,
        source: PendingBytesJumpSource,
    ) -> bool {
        let guard_baseline_log2 = match source {
            PendingBytesJumpSource::UnsafeDestroyRange => {
                &mut checker.pending_bytes_before_unsafe_destroy_range
            }
            PendingBytesJumpSource::BaseLevelChange => {
                &mut checker.base_level_jump_guard_baseline_log2
            }
        };
        let Some(baseline_log2) = *guard_baseline_log2 else {
            return false;
        };

        // This only checks an already armed guard. The arm condition is
        // source-specific and handled by the trigger path before this point:
        // unsafe destroy range arms after its end event observes a jump, while
        // base-level change arms before the post-change pending bytes sample is
        // observed by the smoother.
        //
        // source_finished gates only the finish path:
        // - unsafe destroy range is not finished while the range deletion is running;
        // - unsafe destroy range is finished after the end event;
        // - base-level change is always finished because there is no separate external
        //   "operation finished" event to wait for.
        //
        // Even when clearing is allowed, the average alone is not enough to
        // prove recovery. A small number of high recent samples can still be
        // hidden by old low samples in the smoother and would raise the average
        // later after the guard is cleared. However, requiring avg to return to
        // the old baseline can keep the guard armed forever when the baseline
        // was zero or very low. Once both avg and recent are below soft, clearing
        // the guard cannot expose pending-bytes flow control pressure.
        if source_finished
            && avg_pending_compaction_bytes_log2 < soft_limit_log2
            && recent_pending_compaction_bytes_log2 < soft_limit_log2
        {
            info!(
                "pending compaction bytes jump guard finished";
                "cf" => cf,
                "source" => source.as_str(),
                "avg_pending_compaction_bytes_log2" => avg_pending_compaction_bytes_log2,
                "recent_pending_compaction_bytes_log2" => recent_pending_compaction_bytes_log2,
                "baseline_log2" => baseline_log2,
                "soft_limit_log2" => soft_limit_log2,
            );
            *guard_baseline_log2 = None;
            return false;
        }

        if let Some(label) = source.ignored_sample_counter_label() {
            SCHED_THROTTLE_ACTION_COUNTER
                .with_label_values(&[cf, label])
                .inc();
        }
        true
    }

    fn on_memtable_change(&mut self, cf: &str) {
        let num_memtables = self.engine.num_immutable_mem_table(self.region_id, cf);
        let checker = self.cf_checkers.get_mut(cf).unwrap();
        SCHED_MEMTABLE_GAUGE
            .with_label_values(&[cf])
            .set(num_memtables as i64);
        let prev = checker.last_num_memtables.get_recent();
        checker.last_num_memtables.observe(num_memtables);

        let memtables_threshold = self.config_tracker.value().memtables_threshold;
        // do special check on start, see the comment of the variable definition for
        // detail.
        if checker.on_start_memtable {
            if num_memtables < memtables_threshold
                || checker.last_num_memtables.trend() == Trend::Increasing
            {
                // the write is accumulating, still need to throttle
                checker.on_start_memtable = false;
            } else {
                // still on start, should not throttle now
                return;
            }
        }

        let has_memtable_pressure = Self::has_memtable_pressure(num_memtables, memtables_threshold);
        let should_start_throttle = has_memtable_pressure
            && checker.last_num_memtables.get_avg() > memtables_threshold as f64;
        let is_throttled = self.limiter.speed_limit() != f64::INFINITY;

        if !is_throttled && should_start_throttle {
            SCHED_THROTTLE_ACTION_COUNTER
                .with_label_values(&[cf, "memtable_init"])
                .inc();
            let x = self.write_flow_recorder.get_percentile_90();
            let throttle = if x == 0 {
                f64::INFINITY
            } else {
                self.cf_checkers.get_mut(cf).unwrap().memtable_init_speed = true;
                self.throttle_cf = Some(cf.to_string());
                x as f64
            };
            self.update_speed_limit(throttle);
        } else if is_throttled && !has_memtable_pressure {
            // Unified with the tick recovery condition: release only when live
            // memtable pressure has dropped below the threshold.
            if self.cf_checkers[cf].memtable_init_speed {
                self.recover_from_memtable_throttle(cf);
                return;
            }
            if let Some(owner_cf) = self.active_memtable_throttle_cf().map(str::to_owned) {
                let owner_num_memtables = self
                    .engine
                    .num_immutable_mem_table(self.region_id, &owner_cf);
                if !Self::has_memtable_pressure(owner_num_memtables, memtables_threshold) {
                    self.recover_from_memtable_throttle(&owner_cf);
                    return;
                }
            }
            let debt = self.cf_checkers[cf].memtable_debt;
            if debt > 0.0 {
                if let Some(other_cf) = self.find_memtable_pressure_cf(Some(cf)) {
                    // Another CF still has live memtable pressure; defer refund by
                    // transferring debt to it so protection is not relaxed prematurely
                    // and the debt is refunded once that CF recovers.
                    self.cf_checkers.get_mut(cf).unwrap().memtable_debt = 0.0;
                    self.cf_checkers.get_mut(&other_cf).unwrap().memtable_debt += debt;
                    return;
                }
            } else if debt < 0.0 {
                self.cf_checkers.get_mut(cf).unwrap().memtable_debt = 0.0;
                let speed =
                    (self.limiter.speed_limit() + debt * 1024.0 * 1024.0).min(MAX_THROTTLE_SPEED);
                self.update_speed_limit(speed);
                return;
            }
            // Under L0-owned throttling, recheck any outstanding positive debt
            // across all CFs (including debt previously transferred to another CF)
            // and refund it once no eligible CF has live memtable pressure.
            self.maybe_refund_l0_memtable_debt();
        } else if is_throttled
            && (self.cf_checkers[cf].memtable_init_speed || should_start_throttle)
        {
            for (other_cf, other_checker) in &self.cf_checkers {
                if other_cf != cf
                    && !other_checker.on_start_memtable
                    && num_memtables
                        < self
                            .engine
                            .num_immutable_mem_table(self.region_id, other_cf)
                {
                    return;
                }
            }
            // should throttle
            let old_speed = self.limiter.speed_limit();
            let is_memtable_owner = self.cf_checkers[cf].memtable_init_speed;
            let diff = match num_memtables.cmp(&prev) {
                std::cmp::Ordering::Greater => -1.0,
                std::cmp::Ordering::Less => {
                    if is_memtable_owner {
                        1.0
                    } else {
                        let debt = self.cf_checkers[cf].memtable_debt;
                        if debt > 0.0 && self.find_memtable_pressure_cf(Some(cf)).is_none() {
                            // Under L0-owned throttling, never speed up by more than the
                            // outstanding memtable debt, and do not consume debt while
                            // another startup-eligible CF still has live memtable pressure.
                            debt.clamp(0.0, 1.0)
                        } else {
                            0.0
                        }
                    }
                }
                std::cmp::Ordering::Equal => 0.0,
            };
            let max_speed = if is_memtable_owner {
                MAX_THROTTLE_SPEED
            } else {
                self.l0_speed_limit.unwrap_or(MAX_THROTTLE_SPEED)
            };
            // Clamp finite memtable adjustments to [MIN_THROTTLE_SPEED, max_speed]
            // before recording debt and updating the limiter so a speedup at the
            // maximum rate does not clear throttle ownership or exceed the L0
            // baseline, while recording only the effective delta actually applied.
            let applied_speed =
                (old_speed + diff * 1024.0 * 1024.0).clamp(MIN_THROTTLE_SPEED, max_speed);
            let actual_delta_mb = (old_speed - applied_speed) / (1024.0 * 1024.0);
            let checker = self.cf_checkers.get_mut(cf).unwrap();
            if is_memtable_owner {
                checker.memtable_debt += actual_delta_mb;
            } else {
                checker.memtable_debt = (checker.memtable_debt + actual_delta_mb).max(0.0);
            }
            self.update_speed_limit(applied_speed);
        } else if !is_throttled {
            self.update_speed_limit(f64::INFINITY);
        }
    }

    fn collect_l0_consumption_stats(&mut self, cf: &str, l0_bytes: u64) {
        let num_l0_files = self.engine.num_files_at_level(self.region_id, cf, 0);
        let checker = self.cf_checkers.get_mut(cf).unwrap();
        checker.last_l0_bytes += l0_bytes;
        checker.long_term_num_l0_files.observe(num_l0_files);
        SCHED_L0_GAUGE
            .with_label_values(&[cf])
            .set(num_l0_files as i64);
        SCHED_L0_AVG_GAUGE
            .with_label_values(&[cf])
            .set(checker.long_term_num_l0_files.get_avg() as i64);
    }

    fn collect_l0_production_stats(&mut self, cf: &str, flush_bytes: u64) {
        let num_l0_files = self.engine.num_files_at_level(self.region_id, cf, 0);

        let checker = self.cf_checkers.get_mut(cf).unwrap();
        checker.last_flush_bytes += flush_bytes;
        checker.long_term_num_l0_files.observe(num_l0_files);
        SCHED_L0_GAUGE
            .with_label_values(&[cf])
            .set(num_l0_files as i64);
        SCHED_L0_AVG_GAUGE
            .with_label_values(&[cf])
            .set(checker.long_term_num_l0_files.get_avg() as i64);

        if checker.last_flush_bytes_time.saturating_elapsed_secs() > 5.0 {
            // update flush flow
            let flush_flow = checker.last_flush_bytes as f64
                / checker.last_flush_bytes_time.saturating_elapsed_secs();
            checker
                .short_term_l0_production_flow
                .observe(flush_flow as u64);
            SCHED_FLUSH_FLOW_GAUGE
                .with_label_values(&[cf])
                .set(checker.short_term_l0_production_flow.get_avg() as i64);

            // update l0 flow
            if checker.last_l0_bytes != 0 {
                let l0_flow = checker.last_l0_bytes as f64
                    / checker.last_l0_bytes_time.saturating_elapsed_secs();
                checker.last_l0_bytes_time = Instant::now_coarse();
                checker
                    .short_term_l0_consumption_flow
                    .observe(l0_flow as u64);
                SCHED_L0_FLOW_GAUGE
                    .with_label_values(&[cf])
                    .set(checker.short_term_l0_consumption_flow.get_avg() as i64);
            }

            checker.last_flush_bytes_time = Instant::now_coarse();
            checker.last_l0_bytes = 0;
            checker.last_flush_bytes = 0;
        }
    }

    // Check the number of l0 files to decide whether need to adjust target flow
    fn on_l0_change(&mut self, cf: String) {
        let checker = self.cf_checkers.get_mut(&cf).unwrap();
        let num_l0_files = checker.long_term_num_l0_files.get_recent();
        let l0_files_threshold = self.config_tracker.value().l0_files_threshold;

        // do special check on start, see the comment of the variable definition for
        // detail.
        if checker.on_start_l0_files {
            if num_l0_files < l0_files_threshold
                || checker.long_term_num_l0_files.trend() == Trend::Increasing
            {
                // the write is accumulating, still need to throttle
                checker.on_start_l0_files = false;
            } else {
                // still on start, should not throttle now
                return;
            }
        }

        if let Some(old_cf) = self.throttle_cf.as_ref().cloned() {
            if cf != old_cf {
                // to avoid throttle cf changes back and forth, only change it
                // when the other is much higher and exceeds the L0 threshold.
                if num_l0_files > l0_files_threshold
                    && num_l0_files > self.cf_checkers[&old_cf].long_term_num_l0_files.get_max() + 4
                {
                    SCHED_THROTTLE_ACTION_COUNTER
                        .with_label_values(&[&cf, "change_throttle_cf"])
                        .inc();
                    if self
                        .cf_checkers
                        .get(&old_cf)
                        .is_some_and(|c| c.memtable_init_speed)
                    {
                        // Taking over from a memtable_init-owned throttle: initialize
                        // L0 ownership from the standard L0 startup rate while
                        // retaining any still-active memtable restriction separately,
                        // whereas L0-to-L0 handoffs preserve pending L0-mode debt.
                        self.transition_memtable_to_l0(cf, true);
                        return;
                    }
                    self.throttle_cf = Some(cf.clone());
                } else {
                    return;
                }
            }
        }

        let checker = self.cf_checkers.get_mut(&cf).unwrap();
        if checker.memtable_init_speed {
            return;
        }

        let is_throttled = self.limiter.speed_limit() != f64::INFINITY;
        let should_throttle = checker.long_term_num_l0_files.get_recent() > l0_files_threshold;

        let throttle = if !is_throttled && should_throttle {
            SCHED_THROTTLE_ACTION_COUNTER
                .with_label_values(&[&cf, "init"])
                .inc();
            self.throttle_cf = Some(cf.clone());
            let x = self.l0_init_speed();
            if x < f64::EPSILON {
                f64::INFINITY
            } else {
                if x <= MAX_THROTTLE_SPEED {
                    self.l0_speed_limit = Some(x.max(MIN_THROTTLE_SPEED));
                }
                x
            }
        } else if is_throttled && should_throttle {
            self.maybe_refund_l0_memtable_debt();
            let l0_base = self
                .l0_speed_limit
                .unwrap_or_else(|| self.limiter.speed_limit());
            let new_l0_base =
                (l0_base * K_INC_SLOWDOWN_RATIO).clamp(MIN_THROTTLE_SPEED, MAX_THROTTLE_SPEED);
            self.l0_speed_limit = Some(new_l0_base);

            let total_debt: f64 = self
                .cf_checkers
                .values()
                .map(|c| c.memtable_debt.max(0.0))
                .sum();
            if total_debt > 0.0 {
                let effective = (new_l0_base - total_debt * 1024.0 * 1024.0)
                    .clamp(MIN_THROTTLE_SPEED, new_l0_base);
                let max_debt_mb = ((new_l0_base - effective) / (1024.0 * 1024.0)).max(0.0);
                if total_debt > max_debt_mb {
                    let scale = max_debt_mb / total_debt;
                    for cf_checker in self.cf_checkers.values_mut() {
                        if cf_checker.memtable_debt > 0.0 {
                            cf_checker.memtable_debt *= scale;
                        }
                    }
                }
                effective
            } else {
                new_l0_base
            }
        } else if is_throttled && !should_throttle {
            self.recover_from_l0_throttle(&cf);
            return;
        } else {
            f64::INFINITY
        };

        self.update_speed_limit(throttle)
    }

    fn update_speed_limit(&mut self, mut throttle: f64) {
        if throttle < MIN_THROTTLE_SPEED {
            throttle = MIN_THROTTLE_SPEED;
        }
        if throttle > MAX_THROTTLE_SPEED {
            self.clear_throttle_state();
            throttle = f64::INFINITY;
        }
        SCHED_THROTTLE_FLOW_GAUGE.set(if throttle == f64::INFINITY {
            0
        } else {
            throttle as i64
        });
        self.limiter.set_speed_limit(throttle)
    }

    pub fn inc(&self) -> u32 {
        self.rc.fetch_add(1, Ordering::SeqCst)
    }

    pub fn dec(&self) -> u32 {
        self.rc.fetch_sub(1, Ordering::SeqCst)
    }

    #[cfg(test)]
    pub(super) fn observe_write_flow_for_test(&mut self, rate: u64) {
        self.write_flow_recorder.observe(rate);
    }
}

#[cfg(test)]
pub(super) mod tests {
    use std::sync::atomic::AtomicU64;

    use engine_rocks::RocksCfOptions;
    use engine_traits::{CfOptionsExt, Result};
    use online_config::ConfigValue;

    use super::{super::FlowController, *};

    #[derive(Clone)]
    pub struct EngineStub(pub Arc<EngineStubInner>);

    pub struct EngineStubInner {
        pub pending_compaction_bytes: AtomicU64,
        pub num_l0_files: AtomicU64,
        pub base_level: AtomicU64,
        pub num_memtables: AtomicU64,
    }

    impl EngineStub {
        pub fn new() -> Self {
            Self(Arc::new(EngineStubInner {
                pending_compaction_bytes: AtomicU64::new(0),
                num_l0_files: AtomicU64::new(0),
                base_level: AtomicU64::new(0),
                num_memtables: AtomicU64::new(0),
            }))
        }
    }

    impl CfNamesExt for EngineStub {
        fn cf_names(&self) -> Vec<&str> {
            vec!["default"]
        }
    }

    impl CfOptionsExt for EngineStub {
        type CfOptions = RocksCfOptions;
        fn get_options_cf(&self, _cf: &str) -> Result<Self::CfOptions> {
            unimplemented!();
        }

        fn set_options_cf(&self, _cf: &str, _options: &[(&str, &str)]) -> Result<()> {
            unimplemented!();
        }
    }

    impl FlowControlFactorsExt for EngineStub {
        fn get_cf_num_files_at_level(&self, _cf: &str, _level: usize) -> Result<Option<u64>> {
            Ok(Some(self.0.num_l0_files.load(Ordering::Relaxed)))
        }

        fn get_cf_num_immutable_mem_table(&self, _cf: &str) -> Result<Option<u64>> {
            Ok(Some(self.0.num_memtables.load(Ordering::Relaxed)))
        }

        fn get_cf_pending_compaction_bytes(&self, _cf: &str) -> Result<Option<u64>> {
            Ok(Some(
                self.0.pending_compaction_bytes.load(Ordering::Relaxed),
            ))
        }

        fn get_cf_base_level(&self, _cf: &str) -> Result<Option<u64>> {
            match self.0.base_level.load(Ordering::Relaxed) {
                0 => Ok(None),
                n => Ok(Some(n)),
            }
        }
    }

    pub fn send_flow_info(tx: &mpsc::SyncSender<FlowInfo>, region_id: u64) {
        tx.send(FlowInfo::Flush("default".to_string(), 0, region_id))
            .unwrap();
        tx.send(FlowInfo::Compaction("default".to_string(), region_id))
            .unwrap();
        tx.send(FlowInfo::L0Intra("default".to_string(), 0, region_id))
            .unwrap();
    }

    pub fn test_flow_controller_basic_impl(flow_controller: &FlowController, region_id: u64) {
        // enable flow controller
        assert_eq!(flow_controller.enabled(), true);
        assert_eq!(flow_controller.should_drop(region_id), false);
        assert_eq!(flow_controller.is_unlimited(region_id), true);
        assert_eq!(flow_controller.consume(region_id, 0), Duration::ZERO);
        assert_eq!(flow_controller.consume(region_id, 1000), Duration::ZERO);

        // disable flow controller
        let change = std::collections::HashMap::from_iter([(
            "enable".to_string(),
            ConfigValue::Bool(false),
        )]);
        flow_controller.update_config(change).unwrap();
        assert_eq!(flow_controller.enabled(), false);
        // re-enable flow controller
        let change =
            std::collections::HashMap::from_iter([("enable".to_string(), ConfigValue::Bool(true))]);
        flow_controller.update_config(change).unwrap();
        assert_eq!(flow_controller.enabled(), true);
        assert_eq!(flow_controller.should_drop(region_id), false);
        assert_eq!(flow_controller.is_unlimited(region_id), true);
        assert_eq!(flow_controller.consume(region_id, 1), Duration::ZERO);
    }

    #[test]
    fn test_flow_controller_basic() {
        let stub = EngineStub::new();
        let (_tx, rx) = mpsc::channel();
        let flow_controller = EngineFlowController::new(&FlowControlConfig::default(), stub, rx);
        let flow_controller = FlowController::Singleton(flow_controller);
        test_flow_controller_basic_impl(&flow_controller, 0);
    }

    pub fn test_flow_controller_memtable_impl(
        flow_controller: &FlowController,
        stub: &EngineStub,
        tx: &mpsc::SyncSender<FlowInfo>,
        region_id: u64,
    ) {
        assert_eq!(flow_controller.consume(0, 2000), Duration::ZERO);
        loop {
            if flow_controller.total_bytes_consumed(0) == 0 {
                break;
            }
            std::thread::sleep(TICK_DURATION);
        }

        assert_eq!(flow_controller.consume(region_id, 2000), Duration::ZERO);
        loop {
            if flow_controller.total_bytes_consumed(region_id) == 0 {
                break;
            }
            std::thread::sleep(TICK_DURATION);
        }

        // exceeds the threshold on start
        stub.0.num_memtables.store(8, Ordering::Relaxed);
        send_flow_info(tx, region_id);
        assert_eq!(flow_controller.should_drop(region_id), false);
        // on start check forbids flow control
        assert_eq!(flow_controller.is_unlimited(region_id), true);
        // once falls below the threshold, pass the on start check
        stub.0.num_memtables.store(1, Ordering::Relaxed);
        send_flow_info(tx, region_id);
        // not throttle when the average of the sliding window doesn't exceeds the
        // threshold
        stub.0.num_memtables.store(6, Ordering::Relaxed);
        send_flow_info(tx, region_id);
        assert_eq!(flow_controller.should_drop(region_id), false);
        assert_eq!(flow_controller.is_unlimited(region_id), true);

        // the average of sliding window exceeds the threshold
        stub.0.num_memtables.store(6, Ordering::Relaxed);
        send_flow_info(tx, region_id);
        assert_eq!(flow_controller.should_drop(region_id), false);
        assert_eq!(flow_controller.is_unlimited(region_id), false);
        assert_ne!(flow_controller.consume(region_id, 2000), Duration::ZERO);

        // increase the threshold.
        let change = std::collections::HashMap::from_iter([(
            "memtables_threshold".to_string(),
            ConfigValue::U64(10),
        )]);
        flow_controller.update_config(change).unwrap();
        send_flow_info(tx, region_id);
        assert_eq!(flow_controller.should_drop(region_id), false);
        assert_eq!(flow_controller.is_unlimited(region_id), true);

        // decrease the threshold.
        let change = std::collections::HashMap::from_iter([(
            "memtables_threshold".to_string(),
            ConfigValue::U64(5),
        )]);
        flow_controller.update_config(change).unwrap();
        send_flow_info(tx, region_id);
        assert_eq!(flow_controller.should_drop(region_id), false);
        assert_eq!(flow_controller.is_unlimited(region_id), false);

        // not throttle once the number of memtables falls below the threshold
        stub.0.num_memtables.store(1, Ordering::Relaxed);
        send_flow_info(tx, region_id);
        assert_eq!(flow_controller.should_drop(region_id), false);
        assert_eq!(flow_controller.is_unlimited(region_id), true);
    }

    #[test]
    fn test_flow_controller_memtable() {
        let stub = EngineStub::new();
        let (tx, rx) = mpsc::sync_channel(0);
        let flow_controller =
            EngineFlowController::new(&FlowControlConfig::default(), stub.clone(), rx);
        let flow_controller = FlowController::Singleton(flow_controller);
        test_flow_controller_memtable_impl(&flow_controller, &stub, &tx, 0);
    }

    pub fn test_flow_controller_l0_impl(
        flow_controller: &FlowController,
        stub: &EngineStub,
        tx: &mpsc::SyncSender<FlowInfo>,
        region_id: u64,
    ) {
        assert_eq!(flow_controller.consume(region_id, 2000), Duration::ZERO);
        loop {
            if flow_controller.total_bytes_consumed(region_id) == 0 {
                break;
            }
            std::thread::sleep(TICK_DURATION);
        }

        // exceeds the threshold
        stub.0.num_l0_files.store(30, Ordering::Relaxed);
        send_flow_info(tx, region_id);
        assert_eq!(flow_controller.should_drop(region_id), false);
        // on start check forbids flow control
        assert_eq!(flow_controller.is_unlimited(region_id), true);
        // once fall below the threshold, pass the on start check
        stub.0.num_l0_files.store(10, Ordering::Relaxed);
        send_flow_info(tx, region_id);

        // exceeds the threshold, throttle now
        stub.0.num_l0_files.store(30, Ordering::Relaxed);
        send_flow_info(tx, region_id);
        assert_eq!(flow_controller.should_drop(region_id), false);
        assert_eq!(flow_controller.is_unlimited(region_id), false);
        assert_ne!(flow_controller.consume(region_id, 2000), Duration::ZERO);

        // increase the threshold.
        let change = std::collections::HashMap::from_iter([(
            "l0_files_threshold".to_string(),
            ConfigValue::U64(50),
        )]);
        flow_controller.update_config(change).unwrap();
        send_flow_info(tx, region_id);
        assert_eq!(flow_controller.should_drop(region_id), false);
        assert_eq!(flow_controller.is_unlimited(region_id), true);
    }

    #[test]
    fn test_flow_controller_l0() {
        let stub = EngineStub::new();
        let (tx, rx) = mpsc::sync_channel(0);
        let flow_controller =
            EngineFlowController::new(&FlowControlConfig::default(), stub.clone(), rx);
        let flow_controller = FlowController::Singleton(flow_controller);
        test_flow_controller_l0_impl(&flow_controller, &stub, &tx, 0);
    }

    pub fn test_flow_controller_pending_compaction_bytes_impl(
        flow_controller: &FlowController,
        stub: &EngineStub,
        tx: &mpsc::SyncSender<FlowInfo>,
        region_id: u64,
    ) {
        // exceeds the threshold
        stub.0
            .pending_compaction_bytes
            .store(500 * 1024 * 1024 * 1024, Ordering::Relaxed);
        send_flow_info(tx, region_id);
        // on start check forbids flow control
        assert!(flow_controller.discard_ratio(region_id) < f64::EPSILON);
        // once fall below the threshold, pass the on start check
        stub.0
            .pending_compaction_bytes
            .store(100 * 1024 * 1024 * 1024, Ordering::Relaxed);
        send_flow_info(tx, region_id);

        stub.0
            .pending_compaction_bytes
            .store(500 * 1024 * 1024 * 1024, Ordering::Relaxed);
        send_flow_info(tx, region_id);
        assert!(flow_controller.discard_ratio(region_id) > f64::EPSILON);

        // increase the threshold.
        let change = std::collections::HashMap::from_iter([(
            "soft_pending_compaction_bytes_limit".to_string(),
            ConfigValue::Size(600 * 1024 * 1024 * 1024),
        )]);
        flow_controller.update_config(change).unwrap();
        send_flow_info(tx, region_id);
        assert!(flow_controller.discard_ratio(region_id) < f64::EPSILON);

        // reset to default value.
        let change = std::collections::HashMap::from_iter([(
            "soft_pending_compaction_bytes_limit".to_string(),
            ConfigValue::Size(192 * 1024 * 1024 * 1024),
        )]);
        flow_controller.update_config(change).unwrap();

        stub.0
            .pending_compaction_bytes
            .store(1024 * 1024 * 1024, Ordering::Relaxed);
        send_flow_info(tx, region_id);
        assert!(flow_controller.discard_ratio(region_id) < f64::EPSILON);

        // pending compaction bytes jump after unsafe destroy range
        tx.send(FlowInfo::BeforeUnsafeDestroyRange(region_id))
            .unwrap();
        tx.send(FlowInfo::L0Intra("default".to_string(), 0, region_id))
            .unwrap();
        assert!(flow_controller.discard_ratio(region_id) < f64::EPSILON);

        // during unsafe destroy range, pending compaction bytes may change
        stub.0
            .pending_compaction_bytes
            .store(1024 * 1024 * 1024, Ordering::Relaxed);
        send_flow_info(tx, region_id);
        assert!(flow_controller.discard_ratio(region_id) < f64::EPSILON);

        stub.0
            .pending_compaction_bytes
            .store(10000000 * 1024 * 1024 * 1024, Ordering::Relaxed);
        send_flow_info(tx, region_id);
        assert!(flow_controller.discard_ratio(region_id) < f64::EPSILON);

        // after unsafe destroy range, pending compaction bytes may jump back to a lower
        // value
        stub.0
            .pending_compaction_bytes
            .store(100 * 1024 * 1024 * 1024, Ordering::Relaxed);
        tx.send(FlowInfo::Compaction("default".to_string(), region_id))
            .unwrap();
        tx.send(FlowInfo::AfterUnsafeDestroyRange(region_id))
            .unwrap();
        tx.send(FlowInfo::L0Intra("default".to_string(), 0, region_id))
            .unwrap();
        assert!(
            flow_controller.discard_ratio(region_id) < f64::EPSILON,
            "discard_ratio {}",
            flow_controller.discard_ratio(region_id)
        );

        // the long term average pending compaction bytes is still high, shouldn't
        // unfreeze the jump control
        stub.0
            .pending_compaction_bytes
            .store(100 * 1024 * 1024 * 1024, Ordering::Relaxed);
        send_flow_info(tx, region_id);
        assert!(flow_controller.discard_ratio(region_id) < f64::EPSILON);

        // the long term average pending compaction bytes falls below the threshold,
        // should unfreeze the jump control
        stub.0
            .pending_compaction_bytes
            .store(1024 * 1024, Ordering::Relaxed);
        send_flow_info(tx, region_id);
        assert!(flow_controller.discard_ratio(region_id) < f64::EPSILON);

        // exceeds the threshold, should perform throttle
        stub.0
            .pending_compaction_bytes
            .store(1000000000 * 1024 * 1024 * 1024, Ordering::Relaxed);
        send_flow_info(tx, region_id);
        assert!(flow_controller.discard_ratio(region_id) > f64::EPSILON);
    }

    #[test]
    fn test_flow_controller_pending_compaction_bytes() {
        let stub = EngineStub::new();
        let (tx, rx) = mpsc::sync_channel(0);
        let flow_controller =
            EngineFlowController::new(&FlowControlConfig::default(), stub.clone(), rx);
        let flow_controller = FlowController::Singleton(flow_controller);
        test_flow_controller_pending_compaction_bytes_impl(&flow_controller, &stub, &tx, 0);
    }

    #[test]
    fn test_flow_controller_pending_compaction_bytes_of_zero() {
        let region_id = 0;
        let stub = EngineStub::new();
        let (tx, rx) = mpsc::sync_channel(0);
        let flow_controller =
            EngineFlowController::new(&FlowControlConfig::default(), stub.clone(), rx);
        let flow_controller = FlowController::Singleton(flow_controller);

        // should handle zero pending compaction bytes properly
        stub.0.pending_compaction_bytes.store(0, Ordering::Relaxed);
        send_flow_info(&tx, region_id);
        assert!(flow_controller.discard_ratio(region_id) < f64::EPSILON);
        stub.0
            .pending_compaction_bytes
            .store(10000000000 * 1024 * 1024 * 1024, Ordering::Relaxed);
        send_flow_info(&tx, region_id);
        stub.0
            .pending_compaction_bytes
            .store(10000000000 * 1024 * 1024 * 1024, Ordering::Relaxed);
        send_flow_info(&tx, region_id);
        assert!(flow_controller.discard_ratio(region_id) > f64::EPSILON);
    }
    #[test]
    fn test_flow_controller_pending_compaction_bytes_no_jump_control() {
        let region_id = 0;
        let stub = EngineStub::new();
        let (tx, rx) = mpsc::sync_channel(0);
        let flow_controller =
            EngineFlowController::new(&FlowControlConfig::default(), stub.clone(), rx);
        let flow_controller = FlowController::Singleton(flow_controller);

        // Before unsafe destroy range, pending compaction bytes is 0.
        stub.0.pending_compaction_bytes.store(0, Ordering::Relaxed);
        send_flow_info(&tx, region_id);
        assert!(flow_controller.discard_ratio(region_id) < f64::EPSILON);
        tx.send(FlowInfo::BeforeUnsafeDestroyRange(region_id))
            .unwrap();
        assert!(flow_controller.discard_ratio(region_id) < f64::EPSILON);

        // After unsafe destroy range, pending compaction bytes did not reach
        // the threshold, so jump control should not be triggered.
        stub.0
            .pending_compaction_bytes
            .store(1024 * 1024 * 1024, Ordering::Relaxed);
        send_flow_info(&tx, region_id);
        tx.send(FlowInfo::AfterUnsafeDestroyRange(region_id))
            .unwrap();
        assert!(flow_controller.discard_ratio(region_id) < f64::EPSILON);
        // sleep a while to wait for the above message to be processed.
        std::thread::sleep(Duration::from_millis(100));

        // If pending_compaction_bytes increases and exceeds the threshold,
        // should perform throttle.
        stub.0
            .pending_compaction_bytes
            .store(1000000000 * 1024 * 1024 * 1024, Ordering::Relaxed);
        // call `send_flow_info` multiple times to bring up the average pending
        // compaction bytes.
        send_flow_info(&tx, region_id);
        send_flow_info(&tx, region_id);
        send_flow_info(&tx, region_id);
        assert!(flow_controller.discard_ratio(region_id) > f64::EPSILON);
    }

    #[test]
    fn test_flow_controller_reset_statistics_clears_pending_bytes_jump_state() {
        let config = FlowControlConfig::default();
        let stub = EngineStub::new();
        let discard_ratio = Arc::new(AtomicU32::new(RATIO_SCALE_FACTOR));
        let mut checker = FlowChecker::new(
            Arc::new(VersionTrack::new(config)),
            stub,
            discard_ratio.clone(),
            Arc::new(Limiter::new(f64::INFINITY)),
        );

        checker.wait_for_destroy_range_finish = true;
        {
            let cf_checker = checker.cf_checkers.get_mut("default").unwrap();
            cf_checker.pending_bytes_before_unsafe_destroy_range = Some(1.0);
            cf_checker.base_level_jump_candidate_baseline_log2 = Some(2.0);
            cf_checker.base_level_jump_guard_baseline_log2 = Some(3.0);
            cf_checker.last_base_level = Some(2);
        }

        checker.reset_statistics();

        assert!(!checker.wait_for_destroy_range_finish);
        assert_eq!(discard_ratio.load(Ordering::Relaxed), 0);
        let cf_checker = checker.cf_checkers.get("default").unwrap();
        assert!(
            cf_checker
                .pending_bytes_before_unsafe_destroy_range
                .is_none()
        );
        assert!(cf_checker.base_level_jump_candidate_baseline_log2.is_none());
        assert!(cf_checker.base_level_jump_guard_baseline_log2.is_none());
        assert!(cf_checker.last_base_level.is_none());
    }

    #[test]
    fn test_flow_controller_pending_compaction_bytes_jump_guard_recovery() {
        let config = FlowControlConfig::default();
        let soft_limit_log2 = (config.soft_pending_compaction_bytes_limit.0 as f64).log2();

        for source in [
            PendingBytesJumpSource::UnsafeDestroyRange,
            PendingBytesJumpSource::BaseLevelChange,
        ] {
            let mut cf_checker = CfFlowChecker::new(true);

            match source {
                PendingBytesJumpSource::UnsafeDestroyRange => {
                    cf_checker.pending_bytes_before_unsafe_destroy_range = Some(1.0);
                }
                PendingBytesJumpSource::BaseLevelChange => {
                    cf_checker.base_level_jump_guard_baseline_log2 = Some(1.0);
                }
            }
            assert!(FlowChecker::<EngineStub>::should_ignore_pending_bytes_jump(
                &mut cf_checker,
                "default",
                1.0,
                soft_limit_log2 + 1.0,
                soft_limit_log2,
                true,
                source,
            ));

            match source {
                PendingBytesJumpSource::UnsafeDestroyRange => {
                    cf_checker.pending_bytes_before_unsafe_destroy_range = Some(0.0);
                }
                PendingBytesJumpSource::BaseLevelChange => {
                    cf_checker.base_level_jump_guard_baseline_log2 = Some(0.0);
                }
            }
            assert!(
                !FlowChecker::<EngineStub>::should_ignore_pending_bytes_jump(
                    &mut cf_checker,
                    "default",
                    soft_limit_log2 - 1.0,
                    soft_limit_log2 - 1.0,
                    soft_limit_log2,
                    true,
                    source,
                )
            );

            match source {
                PendingBytesJumpSource::UnsafeDestroyRange => {
                    assert!(
                        cf_checker
                            .pending_bytes_before_unsafe_destroy_range
                            .is_none()
                    );
                }
                PendingBytesJumpSource::BaseLevelChange => {
                    assert!(cf_checker.base_level_jump_guard_baseline_log2.is_none());
                }
            }
        }
    }

    #[test]
    fn test_flow_controller_pending_compaction_bytes_base_level_change_keeps_existing_pressure() {
        const GIB: u64 = 1024 * 1024 * 1024;

        let config = FlowControlConfig::default();
        let soft = (config.soft_pending_compaction_bytes_limit.0 as f64).log2();
        let stub = EngineStub::new();
        let discard_ratio = Arc::new(AtomicU32::new(0));
        let mut checker = FlowChecker::new(
            Arc::new(VersionTrack::new(config)),
            stub.clone(),
            discard_ratio.clone(),
            Arc::new(Limiter::new(f64::INFINITY)),
        );

        stub.0.base_level.store(1, Ordering::Relaxed);
        assert!(!checker.detect_base_level_increase("default"));

        let low_pending_bytes_log = ((100 * GIB) as f64).log2();
        let high_pending_bytes = 555 * GIB;
        let high_pending_bytes_log = (high_pending_bytes as f64).log2();
        {
            let cf_checker = checker.cf_checkers.get_mut("default").unwrap();
            cf_checker.on_start_pending_bytes = false;

            let long_term_pending_bytes = cf_checker.long_term_pending_bytes.as_mut().unwrap();
            for _ in 0..10 {
                long_term_pending_bytes.observe(low_pending_bytes_log);
            }
            long_term_pending_bytes.observe(high_pending_bytes_log);

            assert!(long_term_pending_bytes.get_avg() < soft);
            assert!(long_term_pending_bytes.get_recent() >= soft);
        }

        stub.0.base_level.store(2, Ordering::Relaxed);
        assert!(checker.detect_base_level_increase("default"));
        assert!(
            checker
                .cf_checkers
                .get("default")
                .unwrap()
                .base_level_jump_candidate_baseline_log2
                .is_none()
        );

        for _ in 0..10 {
            checker
                .on_pending_compaction_bytes_change_cf(high_pending_bytes, "default".to_string());
        }
        assert!(discard_ratio.load(Ordering::Relaxed) > 0);
    }

    #[test]
    fn test_flow_controller_pending_compaction_bytes_base_level_decrease_does_not_ignore_jump() {
        const GIB: u64 = 1024 * 1024 * 1024;

        let config = FlowControlConfig::default();
        let soft = (config.soft_pending_compaction_bytes_limit.0 as f64).log2();
        let stub = EngineStub::new();
        let discard_ratio = Arc::new(AtomicU32::new(0));
        let mut checker = FlowChecker::new(
            Arc::new(VersionTrack::new(config)),
            stub.clone(),
            discard_ratio.clone(),
            Arc::new(Limiter::new(f64::INFINITY)),
        );

        stub.0.base_level.store(2, Ordering::Relaxed);
        assert!(!checker.detect_base_level_increase("default"));

        let low_pending_bytes_log = ((100 * GIB) as f64).log2();
        let high_pending_bytes = 555 * GIB;
        {
            let cf_checker = checker.cf_checkers.get_mut("default").unwrap();
            cf_checker.on_start_pending_bytes = false;

            let long_term_pending_bytes = cf_checker.long_term_pending_bytes.as_mut().unwrap();
            for _ in 0..10 {
                long_term_pending_bytes.observe(low_pending_bytes_log);
            }

            assert!(long_term_pending_bytes.get_avg() < soft);
            assert!(long_term_pending_bytes.get_recent() < soft);
        }

        stub.0.base_level.store(1, Ordering::Relaxed);
        assert!(!checker.detect_base_level_increase("default"));
        assert!(
            checker
                .cf_checkers
                .get("default")
                .unwrap()
                .base_level_jump_candidate_baseline_log2
                .is_none()
        );

        for _ in 0..10 {
            checker
                .on_pending_compaction_bytes_change_cf(high_pending_bytes, "default".to_string());
        }
        assert!(discard_ratio.load(Ordering::Relaxed) > 0);
    }

    #[test]
    fn test_flow_controller_pending_compaction_bytes_base_level_change_spike() {
        let region_id = 0;
        let stub = EngineStub::new();
        let (tx, rx) = mpsc::sync_channel(0);
        let flow_controller =
            EngineFlowController::new(&FlowControlConfig::default(), stub.clone(), rx);
        let flow_controller = FlowController::Singleton(flow_controller);

        stub.0.base_level.store(1, Ordering::Relaxed);
        stub.0
            .pending_compaction_bytes
            .store(100 * 1024 * 1024 * 1024, Ordering::Relaxed);
        send_flow_info(&tx, region_id);
        assert!(flow_controller.discard_ratio(region_id) < f64::EPSILON);

        // Simulate dynamic level bytes moving the base level from L1 to L2. The
        // pending compaction bytes estimate may jump even though L0/memtable
        // pressure does not increase.
        stub.0.base_level.store(2, Ordering::Relaxed);
        stub.0
            .pending_compaction_bytes
            .store(1_000_000 * 1024 * 1024 * 1024, Ordering::Relaxed);
        send_flow_info(&tx, region_id);
        assert!(flow_controller.discard_ratio(region_id) < f64::EPSILON);

        // Raw pending bytes returns to normal. The spike sample has been
        // observed by the smoother, so it should stay ignored until the
        // long-term average drains.
        stub.0
            .pending_compaction_bytes
            .store(100 * 1024 * 1024 * 1024, Ordering::Relaxed);
        send_flow_info(&tx, region_id);
        assert!(flow_controller.discard_ratio(region_id) < f64::EPSILON);
    }

    #[test]
    fn test_flow_controller_pending_compaction_bytes_base_level_change_without_jump() {
        let region_id = 0;
        let stub = EngineStub::new();
        let (tx, rx) = mpsc::sync_channel(0);
        let flow_controller =
            EngineFlowController::new(&FlowControlConfig::default(), stub.clone(), rx);
        let flow_controller = FlowController::Singleton(flow_controller);

        stub.0.base_level.store(1, Ordering::Relaxed);
        stub.0
            .pending_compaction_bytes
            .store(100 * 1024 * 1024 * 1024, Ordering::Relaxed);
        send_flow_info(&tx, region_id);
        assert!(flow_controller.discard_ratio(region_id) < f64::EPSILON);

        stub.0.base_level.store(2, Ordering::Relaxed);
        stub.0
            .pending_compaction_bytes
            .store(150 * 1024 * 1024 * 1024, Ordering::Relaxed);
        send_flow_info(&tx, region_id);
        assert!(flow_controller.discard_ratio(region_id) < f64::EPSILON);

        stub.0
            .pending_compaction_bytes
            .store(250 * 1024 * 1024 * 1024, Ordering::Relaxed);
        send_flow_info(&tx, region_id);
        assert!(flow_controller.discard_ratio(region_id) < f64::EPSILON);

        stub.0
            .pending_compaction_bytes
            .store(1000 * 1024 * 1024 * 1024, Ordering::Relaxed);
        send_flow_info(&tx, region_id);
        assert!(flow_controller.discard_ratio(region_id) > f64::EPSILON);
    }

    #[derive(Clone)]
    struct MultiCfEngineStub(Arc<MultiCfEngineStubInner>);

    struct MultiCfEngineStubInner {
        cfs: Vec<String>,
        num_memtables: HashMap<String, AtomicU64>,
        num_l0_files: HashMap<String, AtomicU64>,
        memtable_queries: AtomicU64,
    }

    impl MultiCfEngineStub {
        fn new(cfs: &[&str]) -> Self {
            let mut num_memtables = HashMap::default();
            let mut num_l0_files = HashMap::default();
            for cf in cfs {
                num_memtables.insert((*cf).to_string(), AtomicU64::new(0));
                num_l0_files.insert((*cf).to_string(), AtomicU64::new(0));
            }
            Self(Arc::new(MultiCfEngineStubInner {
                cfs: cfs.iter().map(|s| (*s).to_string()).collect(),
                num_memtables,
                num_l0_files,
                memtable_queries: AtomicU64::new(0),
            }))
        }

        fn set_memtables(&self, cf: &str, v: u64) {
            self.0.num_memtables[cf].store(v, Ordering::Relaxed);
        }

        fn set_l0(&self, cf: &str, v: u64) {
            self.0.num_l0_files[cf].store(v, Ordering::Relaxed);
        }

        fn memtable_queries(&self) -> u64 {
            self.0.memtable_queries.load(Ordering::Relaxed)
        }
    }

    impl FlowControlFactorStore for MultiCfEngineStub {
        fn cf_names(&self, _region_id: u64) -> Vec<String> {
            self.0.cfs.clone()
        }

        fn num_files_at_level(&self, _region_id: u64, cf: &str, _level: usize) -> u64 {
            self.0.num_l0_files[cf].load(Ordering::Relaxed)
        }

        fn num_immutable_mem_table(&self, _region_id: u64, cf: &str) -> u64 {
            self.0.memtable_queries.fetch_add(1, Ordering::Relaxed);
            self.0.num_memtables[cf].load(Ordering::Relaxed)
        }

        fn pending_compaction_bytes(&self, _region_id: u64, _cf: &str) -> u64 {
            0
        }
    }

    fn new_multi_cf_checker_with_flow(
        cfs: &[&str],
        write_flow: u64,
    ) -> (
        FlowChecker<MultiCfEngineStub>,
        MultiCfEngineStub,
        Arc<Limiter>,
    ) {
        let config = FlowControlConfig::default();
        let stub = MultiCfEngineStub::new(cfs);
        let limiter = Arc::new(Limiter::new(f64::INFINITY));
        let mut checker = FlowChecker::new(
            Arc::new(VersionTrack::new(config)),
            stub.clone(),
            Arc::new(AtomicU32::new(0)),
            limiter.clone(),
        );
        checker.write_flow_recorder.observe(write_flow);
        for cf_checker in checker.cf_checkers.values_mut() {
            cf_checker.on_start_memtable = false;
            cf_checker.on_start_l0_files = false;
        }
        (checker, stub, limiter)
    }

    fn new_multi_cf_checker(
        cfs: &[&str],
    ) -> (
        FlowChecker<MultiCfEngineStub>,
        MultiCfEngineStub,
        Arc<Limiter>,
    ) {
        new_multi_cf_checker_with_flow(cfs, 1024)
    }

    #[test]
    fn test_flow_controller_memtable_no_false_trigger_when_current_zero() {
        let (mut checker, stub, limiter) = new_multi_cf_checker(&["default", "lock", "write"]);

        // Simulate a big-txn burst on lock CF followed by draining below threshold.
        for n in [26, 20, 15, 10, 8] {
            stub.set_memtables("lock", n);
            checker.on_memtable_change("lock");
        }
        assert_ne!(limiter.speed_limit(), f64::INFINITY);

        // Burst drains to 1 and releases throttling, while sliding-window avg remains >
        // 5.
        stub.set_memtables("lock", 1);
        checker.on_memtable_change("lock");
        assert_eq!(limiter.speed_limit(), f64::INFINITY);
        assert!(checker.throttle_cf.is_none());
        assert!(checker.cf_checkers["lock"].last_num_memtables.get_avg() > 5.0);

        // Subsequent manual-compaction flush with 0 immutable memtables must NOT
        // re-trigger.
        stub.set_memtables("lock", 0);
        checker.on_memtable_change("lock");
        assert_eq!(limiter.speed_limit(), f64::INFINITY);
        assert!(checker.throttle_cf.is_none());
        assert!(!checker.cf_checkers["lock"].memtable_init_speed);
    }

    #[test]
    fn test_flow_controller_memtable_tick_recovery_without_flush() {
        let (mut checker, stub, limiter) = new_multi_cf_checker(&["default", "lock", "write"]);

        // Enter memtable_init throttling on lock CF.
        stub.set_memtables("lock", 8);
        checker.on_memtable_change("lock");
        assert_ne!(limiter.speed_limit(), f64::INFINITY);
        assert_eq!(checker.throttle_cf.as_deref(), Some("lock"));
        assert!(checker.cf_checkers["lock"].memtable_init_speed);

        let sample_count_before = checker.cf_checkers["lock"].last_num_memtables.get_count();

        // While pressure remains >= threshold, tick must keep throttling without
        // mutating samples.
        checker.maybe_recover_memtable_throttle();
        assert_ne!(limiter.speed_limit(), f64::INFINITY);
        assert_eq!(
            checker.cf_checkers["lock"].last_num_memtables.get_count(),
            sample_count_before
        );

        // Pressure drops to 0 without any new flush; tick should actively release.
        stub.set_memtables("lock", 0);
        checker.maybe_recover_memtable_throttle();
        assert_eq!(limiter.speed_limit(), f64::INFINITY);
        assert!(checker.throttle_cf.is_none());
        assert!(!checker.cf_checkers["lock"].memtable_init_speed);
        assert_eq!(checker.cf_checkers["lock"].memtable_debt, 0.0);
        assert_eq!(
            checker.cf_checkers["lock"].last_num_memtables.get_count(),
            sample_count_before
        );

        // Once unthrottled, ticks should not query engine memtable properties.
        let queries_after_recovery = stub.memtable_queries();
        checker.maybe_recover_memtable_throttle();
        assert_eq!(stub.memtable_queries(), queries_after_recovery);
    }

    #[test]
    fn test_flow_controller_memtable_cross_cf_stale_sample_does_not_block_recovery() {
        let (mut checker, stub, limiter) = new_multi_cf_checker(&["default", "lock", "write"]);

        // Record a stale sample of 1 on write CF, then drop its live value to 0 without
        // flushing.
        stub.set_memtables("write", 1);
        checker.on_memtable_change("write");
        assert_eq!(
            checker.cf_checkers["write"].last_num_memtables.get_recent(),
            1
        );
        stub.set_memtables("write", 0);

        // Lock CF enters memtable_init throttling.
        stub.set_memtables("lock", 8);
        checker.on_memtable_change("lock");
        assert_ne!(limiter.speed_limit(), f64::INFINITY);
        assert_eq!(checker.throttle_cf.as_deref(), Some("lock"));

        // Lock CF flushes down to 0: write CF's stale recent=1 must not block release.
        stub.set_memtables("lock", 0);
        checker.on_memtable_change("lock");
        assert_eq!(limiter.speed_limit(), f64::INFINITY);
        assert!(checker.throttle_cf.is_none());
        assert!(!checker.cf_checkers["lock"].memtable_init_speed);
    }

    #[test]
    fn test_flow_controller_l0_takeover_clears_old_memtable_state() {
        let (mut checker, stub, limiter) =
            new_multi_cf_checker_with_flow(&["default", "lock"], 10 * 1024 * 1024);

        stub.set_memtables("lock", 8);
        checker.on_memtable_change("lock");
        stub.set_memtables("lock", 9);
        checker.on_memtable_change("lock");
        assert_eq!(checker.throttle_cf.as_deref(), Some("lock"));
        assert!(checker.cf_checkers["lock"].memtable_init_speed);
        assert!(checker.cf_checkers["lock"].memtable_debt > 0.0);

        // A CF below l0_files_threshold (20) must not steal throttle_cf even if >
        // old_max + 4.
        stub.set_l0("default", 10);
        checker.collect_l0_production_stats("default", 1024);
        checker.on_l0_change("default".to_string());
        assert_eq!(checker.throttle_cf.as_deref(), Some("lock"));
        assert!(checker.cf_checkers["lock"].memtable_init_speed);

        // A CF above l0_files_threshold takes over, clears memtable_init_speed,
        // initializes the L0 baseline from L0 startup flow (10 MiB/s), and retains
        // lock's active 1 MiB/s memtable restriction separately while lock is still
        // pressured.
        stub.set_l0("default", 25);
        checker.collect_l0_production_stats("default", 1024);
        checker.on_l0_change("default".to_string());
        assert_eq!(checker.throttle_cf.as_deref(), Some("default"));
        assert!(!checker.cf_checkers["lock"].memtable_init_speed);
        assert!((checker.l0_speed_limit.unwrap() - 10.0 * 1024.0 * 1024.0).abs() < f64::EPSILON);
        assert!((checker.cf_checkers["lock"].memtable_debt - 1.0).abs() < 1e-6);
        assert!((limiter.speed_limit() - 9.0 * 1024.0 * 1024.0).abs() < f64::EPSILON);

        // When default L0 recovers while lock CF still has 9 immutable memtables
        // (>= threshold 5), throttling must hand back to lock CF instead of
        // releasing prematurely.
        stub.set_l0("default", 5);
        checker.collect_l0_consumption_stats("default", 1024);
        checker.on_l0_change("default".to_string());
        assert_ne!(limiter.speed_limit(), f64::INFINITY);
        assert_eq!(checker.throttle_cf.as_deref(), Some("lock"));
        assert!(checker.cf_checkers["lock"].memtable_init_speed);

        // Only after lock CF actually drops below threshold should throttling release.
        stub.set_memtables("lock", 0);
        checker.maybe_recover_memtable_throttle();
        assert_eq!(limiter.speed_limit(), f64::INFINITY);
        assert!(checker.throttle_cf.is_none());
        assert!(!checker.cf_checkers["lock"].memtable_init_speed);
    }

    #[test]
    fn test_flow_controller_memtable_handoff_first_flush_keeps_throttling_with_low_avg() {
        let (mut checker, stub, limiter) = new_multi_cf_checker(&["default", "lock", "write"]);

        // Seed write CF history with a single 0 sample.
        stub.set_memtables("write", 0);
        checker.on_memtable_change("write");
        assert_eq!(
            checker.cf_checkers["write"].last_num_memtables.get_count(),
            1
        );

        // Lock CF enters memtable_init, then drops to 0 while write CF has live 7 (>=
        // 5).
        stub.set_memtables("lock", 8);
        checker.on_memtable_change("lock");
        assert_eq!(checker.throttle_cf.as_deref(), Some("lock"));

        stub.set_memtables("write", 7);
        stub.set_memtables("lock", 0);
        checker.maybe_recover_memtable_throttle();
        assert_ne!(limiter.speed_limit(), f64::INFINITY);
        assert_eq!(checker.throttle_cf.as_deref(), Some("write"));
        assert!(checker.cf_checkers["write"].memtable_init_speed);

        // First write CF flush observes 7: sliding-window avg is (0 + 7) / 2 = 3.5 <=
        // 5, but live pressure is still 7 >= 5 so throttling must stay active.
        checker.on_memtable_change("write");
        assert!(checker.cf_checkers["write"].last_num_memtables.get_avg() < 5.0);
        assert_ne!(limiter.speed_limit(), f64::INFINITY);
        assert_eq!(checker.throttle_cf.as_deref(), Some("write"));
        assert!(checker.cf_checkers["write"].memtable_init_speed);

        // Once write CF live pressure drops below threshold, flush releases throttling.
        stub.set_memtables("write", 0);
        checker.on_memtable_change("write");
        assert_eq!(limiter.speed_limit(), f64::INFINITY);
        assert!(checker.throttle_cf.is_none());
        assert!(!checker.cf_checkers["write"].memtable_init_speed);
    }

    #[test]
    fn test_flow_controller_memtable_singleton_busy_queue_tick_recovery() {
        let (mut checker, stub, limiter) = new_multi_cf_checker(&["default", "lock"]);
        let (tx, rx) = mpsc::sync_channel(4);

        // Trigger memtable_init on lock CF, then drop live memtables to 0.
        stub.set_memtables("lock", 8);
        checker.on_memtable_change("lock");
        assert_ne!(limiter.speed_limit(), f64::INFINITY);
        assert_eq!(checker.throttle_cf.as_deref(), Some("lock"));
        stub.set_memtables("lock", 0);

        // Queue a non-timeout message AND set deadline in the past so
        // recv_deadline returns Ok(msg) instead of Timeout.
        tx.send(FlowInfo::L0Intra("default".to_string(), 0, 0))
            .unwrap();
        let mut deadline = std::time::Instant::now() - Duration::from_secs(1);
        let before_poll = std::time::Instant::now();

        checker.poll_once(&rx, &mut deadline);

        // The queued message was consumed AND recovery still ran in the same tick.
        assert!(matches!(rx.try_recv(), Err(mpsc::TryRecvError::Empty)));
        assert_eq!(limiter.speed_limit(), f64::INFINITY);
        assert!(checker.throttle_cf.is_none());
        assert!(!checker.cf_checkers["lock"].memtable_init_speed);
        assert!(deadline > before_poll);
    }

    #[test]
    fn test_flow_controller_l0_recovery_handoff_to_other_cf_l0() {
        let (mut checker, stub, limiter) = new_multi_cf_checker(&["default", "lock", "write"]);

        // Lock CF enters memtable_init, then drops to 0 while default has 30 L0
        // files and write has 25 L0 files (threshold = 20).
        stub.set_memtables("lock", 8);
        checker.on_memtable_change("lock");
        assert_eq!(checker.throttle_cf.as_deref(), Some("lock"));

        stub.set_l0("default", 30);
        stub.set_l0("write", 25);
        stub.set_memtables("lock", 0);
        checker.maybe_recover_memtable_throttle();
        assert_ne!(limiter.speed_limit(), f64::INFINITY);
        assert_eq!(checker.throttle_cf.as_deref(), Some("default"));

        // Default L0 drops below threshold while write still has 25 live L0 files:
        // throttling must hand off to write CF instead of setting INFINITY.
        stub.set_l0("default", 5);
        checker.collect_l0_consumption_stats("default", 1024);
        checker.on_l0_change("default".to_string());
        assert_ne!(limiter.speed_limit(), f64::INFINITY);
        assert_eq!(checker.throttle_cf.as_deref(), Some("write"));

        // Once write L0 also drops below threshold, throttling releases cleanly.
        stub.set_l0("write", 5);
        checker.collect_l0_consumption_stats("write", 1024);
        checker.on_l0_change("write".to_string());
        assert_eq!(limiter.speed_limit(), f64::INFINITY);
        assert!(checker.throttle_cf.is_none());
    }

    #[test]
    fn test_flow_controller_l0_memtable_debt_clamping_and_bounded_speedup() {
        let l0_speed = 512.0 * 1024.0;

        // Case 1: clamped slowdown delta does not inflate on repeated clamped steps,
        // L0 tick performs zero engine queries when no memtable debt is pending,
        // keeps debt deferred while live memtable pressure remains, and flush
        // restores exact L0 baseline without overshoot.
        {
            let (mut checker, stub, limiter) =
                new_multi_cf_checker_with_flow(&["default", "lock"], l0_speed as u64);

            stub.set_l0("default", 25);
            checker.collect_l0_production_stats("default", 1024);
            checker.on_l0_change("default".to_string());
            assert_eq!(checker.throttle_cf.as_deref(), Some("default"));
            assert!((limiter.speed_limit() - l0_speed).abs() < f64::EPSILON);

            // With zero pending memtable debt, L0 tick performs 0 memtable queries.
            let queries_before_tick = stub.memtable_queries();
            checker.maybe_recover_memtable_throttle();
            assert_eq!(stub.memtable_queries(), queries_before_tick);
            assert!((limiter.speed_limit() - l0_speed).abs() < f64::EPSILON);

            // Clamps to MIN_THROTTLE_SPEED (16 KiB/s), recording 496 KiB/s debt (not 1
            // MiB/s) and zero additional debt on the second already-clamped step.
            stub.set_memtables("lock", 8);
            checker.on_memtable_change("lock");
            assert!((limiter.speed_limit() - MIN_THROTTLE_SPEED).abs() < f64::EPSILON);
            stub.set_memtables("lock", 9);
            checker.on_memtable_change("lock");
            assert!((limiter.speed_limit() - MIN_THROTTLE_SPEED).abs() < f64::EPSILON);

            // While lock still has live memtable pressure (9 >= 5), tick keeps debt
            // deferred at 16 KiB/s.
            checker.maybe_recover_memtable_throttle();
            assert!((limiter.speed_limit() - MIN_THROTTLE_SPEED).abs() < f64::EPSILON);
            assert!(checker.cf_checkers["lock"].memtable_debt > 0.0);

            // Event-path flush restores exact 512 KiB/s baseline, and subsequent ticks
            // return to zero memtable queries.
            stub.set_memtables("lock", 0);
            checker.on_memtable_change("lock");
            assert_eq!(checker.cf_checkers["lock"].memtable_debt, 0.0);
            assert!((limiter.speed_limit() - l0_speed).abs() < 1e-6);

            let queries_after_refund = stub.memtable_queries();
            checker.maybe_recover_memtable_throttle();
            assert_eq!(stub.memtable_queries(), queries_after_refund);
        }

        // Case 2: memtable Less speedup is bounded by outstanding debt so debt reaches
        // 0 instead of going negative and corrupting subsequent L0 slowdowns.
        {
            let (mut checker, stub, limiter) =
                new_multi_cf_checker_with_flow(&["default", "lock"], l0_speed as u64);

            stub.set_l0("default", 25);
            checker.collect_l0_production_stats("default", 1024);
            checker.on_l0_change("default".to_string());
            assert!((limiter.speed_limit() - l0_speed).abs() < f64::EPSILON);

            // Lock memtables rise 3 -> 8: clamps to 16 KiB/s (debt = 496 KiB/s).
            stub.set_memtables("lock", 3);
            checker.on_memtable_change("lock");
            stub.set_memtables("lock", 8);
            checker.on_memtable_change("lock");
            assert!((limiter.speed_limit() - MIN_THROTTLE_SPEED).abs() < f64::EPSILON);

            // Lock memtables drop 8 -> 7 (still >= 5): speedup caps at 496 KiB/s -> 512
            // KiB/s and debt hits 0 rather than going negative.
            stub.set_memtables("lock", 7);
            checker.on_memtable_change("lock");
            assert!((limiter.speed_limit() - l0_speed).abs() < 1e-6);
            assert_eq!(checker.cf_checkers["lock"].memtable_debt, 0.0);

            // Three intervening L0 slowdowns reduce the limit to 512 * 0.8^3 = 262.144
            // KiB/s.
            for _ in 0..3 {
                checker.collect_l0_production_stats("default", 1024);
                checker.on_l0_change("default".to_string());
            }
            let expected_l0_speed = l0_speed * K_INC_SLOWDOWN_RATIO.powi(3);
            assert!((limiter.speed_limit() - expected_l0_speed).abs() < 1e-3);

            // Lock recovery to 0 preserves the 262.144 KiB/s L0 limit.
            stub.set_memtables("lock", 0);
            checker.on_memtable_change("lock");
            assert!((limiter.speed_limit() - expected_l0_speed).abs() < 1e-3);
        }
    }

    #[test]
    fn test_flow_controller_l0_memtable_debt_refund_respects_other_cf_live_pressure() {
        let l0_speed = 512.0 * 1024.0;

        // Case 1: write CF still has live memtable pressure (7 >= 5) when lock CF
        // recovers to 0; lock CF's debt must transfer to write CF rather than
        // relaxing the shared limiter prematurely, and refund once write recovers.
        {
            let (mut checker, stub, limiter) =
                new_multi_cf_checker_with_flow(&["default", "lock", "write"], l0_speed as u64);

            // Seed prior memtable samples: lock=3, write=4.
            stub.set_memtables("lock", 3);
            checker.on_memtable_change("lock");
            stub.set_memtables("write", 4);
            checker.on_memtable_change("write");

            // Start L0 throttling on default CF at 512 KiB/s.
            stub.set_l0("default", 25);
            checker.collect_l0_production_stats("default", 1024);
            checker.on_l0_change("default".to_string());
            assert_eq!(checker.throttle_cf.as_deref(), Some("default"));
            assert!((limiter.speed_limit() - l0_speed).abs() < f64::EPSILON);

            // lock flushes at 8 (avg 5.5 > 5) -> slows limiter to 16 KiB/s, debt = 496
            // KiB/s.
            stub.set_memtables("lock", 8);
            checker.on_memtable_change("lock");
            assert!((limiter.speed_limit() - MIN_THROTTLE_SPEED).abs() < f64::EPSILON);
            assert!(checker.cf_checkers["lock"].memtable_debt > 0.0);

            // write flushes at 7 (avg 5.5 > 5) -> skipped because live lock(8) > write(7).
            stub.set_memtables("write", 7);
            checker.on_memtable_change("write");
            assert!((limiter.speed_limit() - MIN_THROTTLE_SPEED).abs() < f64::EPSILON);
            assert_eq!(checker.cf_checkers["write"].memtable_debt, 0.0);

            // lock flushes at 0 while write still has live 7: limiter must stay at 16 KiB/s
            // and debt transfers from lock to write.
            stub.set_memtables("lock", 0);
            checker.on_memtable_change("lock");
            assert!((limiter.speed_limit() - MIN_THROTTLE_SPEED).abs() < f64::EPSILON);
            assert_eq!(checker.cf_checkers["lock"].memtable_debt, 0.0);
            assert!(checker.cf_checkers["write"].memtable_debt > 0.0);

            // Another write flush at 7 keeps throttling active at 16 KiB/s.
            checker.on_memtable_change("write");
            assert!((limiter.speed_limit() - MIN_THROTTLE_SPEED).abs() < f64::EPSILON);

            // Once write actually drops to 0 and flushes, the transferred debt is refunded.
            stub.set_memtables("write", 0);
            checker.on_memtable_change("write");
            assert_eq!(checker.cf_checkers["write"].memtable_debt, 0.0);
            assert!((limiter.speed_limit() - l0_speed).abs() < 1e-6);
        }

        // Case 2 (control): write CF only has a stale historical sample of 7 while
        // its live memtable count has already dropped to 0; lock CF recovery must
        // refund immediately instead of being blocked by the stale sample.
        {
            let (mut checker, stub, limiter) =
                new_multi_cf_checker_with_flow(&["default", "lock", "write"], l0_speed as u64);

            stub.set_memtables("lock", 3);
            checker.on_memtable_change("lock");
            stub.set_memtables("write", 4);
            checker.on_memtable_change("write");

            stub.set_l0("default", 25);
            checker.collect_l0_production_stats("default", 1024);
            checker.on_l0_change("default".to_string());

            stub.set_memtables("lock", 8);
            checker.on_memtable_change("lock");
            assert!((limiter.speed_limit() - MIN_THROTTLE_SPEED).abs() < f64::EPSILON);

            stub.set_memtables("write", 7);
            checker.on_memtable_change("write");
            assert_eq!(
                checker.cf_checkers["write"].last_num_memtables.get_recent(),
                7
            );

            // Live write drops to 0 without flushing, leaving stale recent=7.
            stub.set_memtables("write", 0);
            stub.set_memtables("lock", 0);
            checker.on_memtable_change("lock");
            assert_eq!(checker.cf_checkers["lock"].memtable_debt, 0.0);
            assert_eq!(checker.cf_checkers["write"].memtable_debt, 0.0);
            assert!((limiter.speed_limit() - l0_speed).abs() < 1e-6);
        }
    }

    #[test]
    fn test_flow_controller_l0_takeover_preserves_transferred_memtable_debt() {
        let l0_speed = 512.0 * 1024.0;
        let (mut checker, stub, limiter) =
            new_multi_cf_checker_with_flow(&["default", "lock", "write"], l0_speed as u64);

        // Start L0 throttling on default CF at 512 KiB/s.
        stub.set_l0("default", 25);
        checker.collect_l0_production_stats("default", 1024);
        checker.on_l0_change("default".to_string());
        assert_eq!(checker.throttle_cf.as_deref(), Some("default"));
        assert!((limiter.speed_limit() - l0_speed).abs() < f64::EPSILON);

        // Lock CF slows shared limiter from 512 KiB/s down to 16 KiB/s (debt = 496
        // KiB/s).
        stub.set_memtables("lock", 3);
        checker.on_memtable_change("lock");
        stub.set_memtables("lock", 8);
        checker.on_memtable_change("lock");
        assert!((limiter.speed_limit() - MIN_THROTTLE_SPEED).abs() < f64::EPSILON);
        assert!(checker.cf_checkers["lock"].memtable_debt > 0.0);

        // Lock CF recovers to 0 while default CF still has 7 immutable memtables:
        // debt transfers from lock to default.
        stub.set_memtables("default", 7);
        stub.set_memtables("lock", 0);
        checker.on_memtable_change("lock");
        assert!((limiter.speed_limit() - MIN_THROTTLE_SPEED).abs() < f64::EPSILON);
        assert_eq!(checker.cf_checkers["lock"].memtable_debt, 0.0);
        assert!(checker.cf_checkers["default"].memtable_debt > 0.0);

        // Write CF L0 rises to 35 (> 25 + 4) and takes over L0 throttling from default.
        // Because default was L0-owned (not memtable_init_speed), its pending
        // memtable_debt must be preserved across the L0-to-L0 handoff.
        stub.set_l0("write", 35);
        checker.collect_l0_production_stats("write", 1024);
        checker.on_l0_change("write".to_string());
        assert_eq!(checker.throttle_cf.as_deref(), Some("write"));
        assert!(checker.cf_checkers["default"].memtable_debt > 0.0);
        assert!((limiter.speed_limit() - MIN_THROTTLE_SPEED).abs() < f64::EPSILON);

        // Once default CF's memtables drain to 0 and flush, it refunds the
        // preserved debt and restores write's slowed L0 baseline (512 * 0.8 =
        // 409.6 KiB/s) instead of staying stuck at 16 KiB/s.
        stub.set_memtables("default", 0);
        checker.on_memtable_change("default");
        assert_eq!(checker.cf_checkers["default"].memtable_debt, 0.0);
        assert!((limiter.speed_limit() - l0_speed * K_INC_SLOWDOWN_RATIO).abs() < 1e-3);
    }

    #[test]
    fn test_flow_controller_memtable_to_l0_clears_all_cf_memtable_debt() {
        // Case 1: Recovery handoff from memtable_init to L0 clears non-owner debt.
        {
            let (mut checker, stub, limiter) =
                new_multi_cf_checker_with_flow(&["default", "lock", "write"], 10 * 1024 * 1024);

            // lock enters memtable_init at 10 MiB/s.
            stub.set_memtables("lock", 8);
            checker.on_memtable_change("lock");
            assert_eq!(checker.throttle_cf.as_deref(), Some("lock"));

            // write spikes higher than lock (10 > 8) and records 1 MiB/s debt.
            stub.set_memtables("write", 6);
            checker.on_memtable_change("write");
            stub.set_memtables("write", 10);
            checker.on_memtable_change("write");
            assert!(checker.cf_checkers["write"].memtable_debt > 0.0);

            // Both lock and write drop to 0 while default has 25 L0 files:
            // lock recovers and hands off to default L0, clearing write's stale debt.
            stub.set_l0("default", 25);
            stub.set_memtables("write", 0);
            stub.set_memtables("lock", 0);
            checker.maybe_recover_memtable_throttle();
            assert_eq!(checker.throttle_cf.as_deref(), Some("default"));
            assert_eq!(checker.cf_checkers["write"].memtable_debt, 0.0);

            // Even if default L0 later slows to 16 KiB/s, write flushing at 0
            // must not inject +1 MiB/s into default's L0 limiter.
            limiter.set_speed_limit(MIN_THROTTLE_SPEED);
            checker.on_memtable_change("write");
            assert!((limiter.speed_limit() - MIN_THROTTLE_SPEED).abs() < f64::EPSILON);
        }

        // Case 2: L0 takeover (change_throttle_cf) from memtable_init clears stale
        // non-owner debt once memtable pressure has cleared.
        {
            let (mut checker, stub, limiter) =
                new_multi_cf_checker_with_flow(&["default", "lock", "write"], 10 * 1024 * 1024);

            stub.set_memtables("lock", 8);
            checker.on_memtable_change("lock");
            stub.set_memtables("write", 6);
            checker.on_memtable_change("write");
            stub.set_memtables("write", 10);
            checker.on_memtable_change("write");
            assert!(checker.cf_checkers["write"].memtable_debt > 0.0);

            stub.set_memtables("lock", 0);
            stub.set_memtables("write", 0);
            stub.set_l0("default", 25);
            checker.collect_l0_production_stats("default", 1024);
            checker.on_l0_change("default".to_string());
            assert_eq!(checker.throttle_cf.as_deref(), Some("default"));
            assert!(!checker.cf_checkers["lock"].memtable_init_speed);
            assert_eq!(checker.cf_checkers["lock"].memtable_debt, 0.0);
            assert_eq!(checker.cf_checkers["write"].memtable_debt, 0.0);

            limiter.set_speed_limit(MIN_THROTTLE_SPEED);
            checker.on_memtable_change("write");
            assert!((limiter.speed_limit() - MIN_THROTTLE_SPEED).abs() < f64::EPSILON);
        }
    }

    #[test]
    fn test_flow_controller_l0_recovery_prefers_l0_handoff_preserving_memtable_debt() {
        let l0_speed = 512.0 * 1024.0;
        let (mut checker, stub, limiter) =
            new_multi_cf_checker_with_flow(&["default", "lock", "write"], l0_speed as u64);

        // default L0 throttles at 512 KiB/s; lock memtables clamp to 16 KiB/s (debt =
        // 496 KiB/s).
        stub.set_l0("default", 25);
        checker.collect_l0_production_stats("default", 1024);
        checker.on_l0_change("default".to_string());
        stub.set_memtables("lock", 3);
        checker.on_memtable_change("lock");
        stub.set_memtables("lock", 8);
        checker.on_memtable_change("lock");
        assert!((limiter.speed_limit() - MIN_THROTTLE_SPEED).abs() < f64::EPSILON);

        // write CF also has live L0 pressure (25 > 20). When default L0 drops to 5,
        // L0 recovery must prefer handing off to write L0 over lock memtable,
        // keeping the limiter L0-owned and preserving lock's 496 KiB/s debt.
        stub.set_l0("write", 25);
        stub.set_l0("default", 5);
        checker.collect_l0_consumption_stats("default", 1024);
        checker.on_l0_change("default".to_string());
        assert_eq!(checker.throttle_cf.as_deref(), Some("write"));
        assert!(!checker.cf_checkers["lock"].memtable_init_speed);
        assert!(checker.cf_checkers["lock"].memtable_debt > 0.0);

        // When lock memtables recover to 0 and flush, the preserved 496 KiB/s debt
        // is refunded back to 512 KiB/s while write remains L0-throttled.
        stub.set_memtables("lock", 0);
        checker.on_memtable_change("lock");
        assert_eq!(checker.throttle_cf.as_deref(), Some("write"));
        assert_eq!(checker.cf_checkers["lock"].memtable_debt, 0.0);
        assert!((limiter.speed_limit() - l0_speed).abs() < 1e-6);
    }

    #[test]
    fn test_flow_controller_zero_byte_l0_intra_recovers_inherited_l0_owner() {
        let (mut checker, stub, limiter) = new_multi_cf_checker(&["default", "lock"]);

        // lock enters memtable_init (clamped to 16 KiB/s), then recovers while
        // default has 21 L0 files (threshold = 20), handing off to default L0.
        stub.set_memtables("lock", 8);
        checker.on_memtable_change("lock");
        stub.set_l0("default", 21);
        stub.set_memtables("lock", 0);
        checker.maybe_recover_memtable_throttle();
        assert_eq!(checker.throttle_cf.as_deref(), Some("default"));
        assert!((limiter.speed_limit() - MIN_THROTTLE_SPEED).abs() < f64::EPSILON);

        // Zero-byte L0Intra while live L0 is still 21 (> 20) keeps existing limit
        // without recording byte consumption.
        checker.on_flow_info_msg(Ok(FlowInfo::L0Intra("default".to_string(), 0, 0)));
        assert_eq!(checker.cf_checkers["default"].last_l0_bytes, 0);
        assert_eq!(checker.throttle_cf.as_deref(), Some("default"));
        assert!((limiter.speed_limit() - MIN_THROTTLE_SPEED).abs() < f64::EPSILON);

        // Intra-L0 merge reduces file count to 20 (<= 20) with diff_bytes == 0:
        // limiter must recover instead of remaining stuck at 16 KiB/s.
        stub.set_l0("default", 20);
        checker.on_flow_info_msg(Ok(FlowInfo::L0Intra("default".to_string(), 0, 0)));
        assert_eq!(checker.cf_checkers["default"].last_l0_bytes, 0);
        assert_eq!(limiter.speed_limit(), f64::INFINITY);
        assert!(checker.throttle_cf.is_none());
    }

    #[test]
    fn test_flow_controller_l0_release_checks_live_l0_count_after_handoff() {
        let (mut checker, stub, limiter) = new_multi_cf_checker(&["default"]);

        // default enters memtable_init.
        stub.set_memtables("default", 8);
        checker.on_memtable_change("default");
        assert_eq!(checker.throttle_cf.as_deref(), Some("default"));
        assert!(checker.cf_checkers["default"].memtable_init_speed);

        // Simulate FlowInfo::Flush("default"): collect_l0_production_stats sees 20,
        // then another L0 file becomes visible (live = 21 > 20) before
        // on_memtable_change hands ownership to default L0.
        stub.set_l0("default", 20);
        checker.collect_l0_production_stats("default", 1024);
        stub.set_l0("default", 21);
        stub.set_memtables("default", 0);
        checker.on_memtable_change("default");
        assert_eq!(checker.throttle_cf.as_deref(), Some("default"));
        assert!(!checker.cf_checkers["default"].memtable_init_speed);

        // Immediate on_l0_change("default") sees stored recent=20, but must check
        // live 21 > 20 and keep throttling active.
        checker.on_l0_change("default".to_string());
        assert_ne!(limiter.speed_limit(), f64::INFINITY);
        assert_eq!(checker.throttle_cf.as_deref(), Some("default"));

        // Once live L0 actually drops to 20, on_l0_change releases throttling.
        stub.set_l0("default", 20);
        checker.on_l0_change("default".to_string());
        assert_eq!(limiter.speed_limit(), f64::INFINITY);
        assert!(checker.throttle_cf.is_none());
    }

    #[test]
    fn test_flow_controller_l0_recovery_last_speed() {
        let l0_speed = 512.0 * 1024.0;

        // Case 1: L0 handoff to memtable_init saves last_speed from the tracked L0
        // baseline (512 * 1.25 = 640 KiB/s) while keeping the current 16 KiB/s
        // effective limit during the handoff, so even if continued memtable
        // throttling lowers p90 to 16 KiB/s, the next L0 episode starts at 640
        // KiB/s.
        {
            let (mut checker, stub, limiter) =
                new_multi_cf_checker_with_flow(&["default", "lock"], l0_speed as u64);

            stub.set_l0("default", 25);
            checker.collect_l0_production_stats("default", 1024);
            checker.on_l0_change("default".to_string());
            stub.set_memtables("lock", 3);
            checker.on_memtable_change("lock");
            stub.set_memtables("lock", 8);
            checker.on_memtable_change("lock");
            assert!((limiter.speed_limit() - MIN_THROTTLE_SPEED).abs() < f64::EPSILON);

            stub.set_l0("default", 5);
            checker.collect_l0_consumption_stats("default", 1024);
            checker.on_l0_change("default".to_string());
            assert_eq!(checker.throttle_cf.as_deref(), Some("lock"));
            assert!(checker.cf_checkers["lock"].memtable_init_speed);
            assert!(checker.l0_speed_limit.is_none());
            assert!((limiter.speed_limit() - MIN_THROTTLE_SPEED).abs() < f64::EPSILON);
            assert!((checker.last_speed - l0_speed * K_DEC_SLOWDOWN_RATIO).abs() < 1e-6);

            // Simulate prolonged memtable throttling decaying p90 to 16 KiB/s, then
            // lock recovers and default enters a new L0 episode: it must start at
            // the saved 640 KiB/s reference rather than 16 KiB/s.
            checker.write_flow_recorder = Smoother::default();
            checker
                .write_flow_recorder
                .observe(MIN_THROTTLE_SPEED as u64);
            stub.set_memtables("lock", 0);
            checker.maybe_recover_memtable_throttle();
            assert_eq!(limiter.speed_limit(), f64::INFINITY);

            stub.set_l0("default", 25);
            checker.collect_l0_production_stats("default", 1024);
            checker.on_l0_change("default".to_string());
            assert_eq!(checker.throttle_cf.as_deref(), Some("default"));
            assert!((limiter.speed_limit() - l0_speed * K_DEC_SLOWDOWN_RATIO).abs() < 1e-6);
        }

        // Case 2: L0 exit to INFINITY folds pending transferred memtable_debt back into
        // last_speed, and clamps (baseline * K_DEC_SLOWDOWN_RATIO) to
        // MAX_THROTTLE_SPEED so subsequent L0 episodes remain throttled.
        {
            let (mut checker, stub, limiter) =
                new_multi_cf_checker_with_flow(&["default", "lock", "write"], l0_speed as u64);

            // default L0 throttles at 512 KiB/s; lock memtable clamps to 16 KiB/s (debt =
            // 496 KiB/s).
            stub.set_l0("default", 25);
            checker.collect_l0_production_stats("default", 1024);
            checker.on_l0_change("default".to_string());
            stub.set_memtables("lock", 3);
            checker.on_memtable_change("lock");
            stub.set_memtables("lock", 8);
            checker.on_memtable_change("lock");
            assert!((limiter.speed_limit() - MIN_THROTTLE_SPEED).abs() < f64::EPSILON);

            // lock recovers while write has live 7 -> transfers 496 KiB/s debt to write.
            stub.set_memtables("write", 7);
            stub.set_memtables("lock", 0);
            checker.on_memtable_change("lock");
            assert!(checker.cf_checkers["write"].memtable_debt > 0.0);

            // write drains to 0 without flushing, then default L0 drops to 5 and releases.
            // last_speed must reflect the 512 KiB/s L0 baseline (640 KiB/s), not 20 KiB/s.
            stub.set_memtables("write", 0);
            stub.set_l0("default", 5);
            checker.collect_l0_consumption_stats("default", 1024);
            checker.on_l0_change("default".to_string());
            assert_eq!(limiter.speed_limit(), f64::INFINITY);
            assert_eq!(checker.cf_checkers["write"].memtable_debt, 0.0);
            assert!((checker.last_speed - l0_speed * K_DEC_SLOWDOWN_RATIO).abs() < 1e-6);
        }

        // Case 3: clamping after K_DEC_SLOWDOWN_RATIO: a 161 MiB/s L0 baseline
        // lowered to 160 MiB/s by 1 MiB/s pending debt must clamp last_speed to
        // MAX_THROTTLE_SPEED (200 MiB/s), not 161 * 1.25 = 201.25 MiB/s.
        {
            let high_l0_speed = 161.0 * 1024.0 * 1024.0;
            let (mut checker, stub, limiter) =
                new_multi_cf_checker_with_flow(&["default", "lock"], high_l0_speed as u64);

            stub.set_l0("default", 25);
            checker.collect_l0_production_stats("default", 1024);
            checker.on_l0_change("default".to_string());
            assert!((limiter.speed_limit() - high_l0_speed).abs() < f64::EPSILON);

            stub.set_memtables("lock", 3);
            checker.on_memtable_change("lock");
            stub.set_memtables("lock", 8);
            checker.on_memtable_change("lock");
            assert!((limiter.speed_limit() - 160.0 * 1024.0 * 1024.0).abs() < f64::EPSILON);

            stub.set_memtables("lock", 0);
            stub.set_l0("default", 5);
            checker.collect_l0_consumption_stats("default", 1024);
            checker.on_l0_change("default".to_string());
            assert_eq!(limiter.speed_limit(), f64::INFINITY);
            assert!((checker.last_speed - MAX_THROTTLE_SPEED).abs() < f64::EPSILON);

            // Next L0 episode initializes at MAX_THROTTLE_SPEED and stays throttled.
            stub.set_l0("default", 25);
            checker.collect_l0_production_stats("default", 1024);
            checker.on_l0_change("default".to_string());
            assert_eq!(checker.throttle_cf.as_deref(), Some("default"));
            assert!((limiter.speed_limit() - MAX_THROTTLE_SPEED).abs() < f64::EPSILON);
        }
    }

    #[test]
    fn test_flow_controller_l0_transferred_debt_recovers_without_recipient_flush() {
        let l0_speed = 512.0 * 1024.0;

        // Helper setup: default L0 at 512 KiB/s, lock slows to 16 KiB/s (496 KiB/s
        // debt), then lock drains to 0 while write has 7 live memtables -> debt
        // transfers to write.
        let setup_transferred_debt = || {
            let (mut checker, stub, limiter) =
                new_multi_cf_checker_with_flow(&["default", "lock", "write"], l0_speed as u64);

            stub.set_l0("default", 25);
            checker.collect_l0_production_stats("default", 1024);
            checker.on_l0_change("default".to_string());
            assert!((limiter.speed_limit() - l0_speed).abs() < f64::EPSILON);

            stub.set_memtables("lock", 3);
            checker.on_memtable_change("lock");
            stub.set_memtables("lock", 8);
            checker.on_memtable_change("lock");
            assert!((limiter.speed_limit() - MIN_THROTTLE_SPEED).abs() < f64::EPSILON);

            stub.set_memtables("write", 7);
            stub.set_memtables("lock", 0);
            checker.on_memtable_change("lock");
            assert_eq!(checker.cf_checkers["lock"].memtable_debt, 0.0);
            assert!(checker.cf_checkers["write"].memtable_debt > 0.0);
            assert!((limiter.speed_limit() - MIN_THROTTLE_SPEED).abs() < f64::EPSILON);
            (checker, stub, limiter)
        };

        // Case 1: online config raises memtables_threshold 5 -> 10 so write (7) no
        // longer qualifies; a later lock flush refunds write's transferred debt even
        // though lock's own debt is 0 and write never flushes.
        {
            let (mut checker, _stub, limiter) = setup_transferred_debt();
            checker
                .config_tracker
                .update(|cfg| {
                    cfg.memtables_threshold = 10;
                    Ok::<(), String>(())
                })
                .unwrap();

            checker.on_memtable_change("lock");
            assert_eq!(checker.cf_checkers["write"].memtable_debt, 0.0);
            assert!((limiter.speed_limit() - l0_speed).abs() < 1e-6);
        }

        // Case 2: without any further flush from lock or write, periodic tick keeps
        // debt deferred while write still qualifies (7 >= 5), and refunds it once
        // threshold rises to 10 (or write drains silently).
        {
            let (mut checker, stub, limiter) = setup_transferred_debt();
            checker.maybe_recover_memtable_throttle();
            assert!(checker.cf_checkers["write"].memtable_debt > 0.0);
            assert!((limiter.speed_limit() - MIN_THROTTLE_SPEED).abs() < f64::EPSILON);

            checker
                .config_tracker
                .update(|cfg| {
                    cfg.memtables_threshold = 10;
                    Ok::<(), String>(())
                })
                .unwrap();
            checker.maybe_recover_memtable_throttle();
            assert_eq!(checker.cf_checkers["write"].memtable_debt, 0.0);
            assert!((limiter.speed_limit() - l0_speed).abs() < 1e-6);

            let queries_after_refund = stub.memtable_queries();
            checker.maybe_recover_memtable_throttle();
            assert_eq!(stub.memtable_queries(), queries_after_refund);
        }
    }

    #[test]
    fn test_flow_controller_memtable_speedup_capped_at_max_throttle_speed() {
        let (mut checker, stub, limiter) =
            new_multi_cf_checker_with_flow(&["default", "lock"], MAX_THROTTLE_SPEED as u64);

        // lock enters memtable_init at MAX_THROTTLE_SPEED (200 MiB/s) with 9 live
        // memtables, default L0 takes over (keeping 200 MiB/s), and then default L0
        // recovers and hands the 200 MiB/s limiter back to lock CF.
        stub.set_memtables("lock", 9);
        checker.on_memtable_change("lock");
        assert_eq!(checker.throttle_cf.as_deref(), Some("lock"));
        assert!((limiter.speed_limit() - MAX_THROTTLE_SPEED).abs() < f64::EPSILON);

        stub.set_l0("default", 25);
        checker.collect_l0_production_stats("default", 1024);
        checker.on_l0_change("default".to_string());
        assert_eq!(checker.throttle_cf.as_deref(), Some("default"));

        limiter.set_speed_limit(MAX_THROTTLE_SPEED);
        stub.set_l0("default", 5);
        checker.collect_l0_consumption_stats("default", 1024);
        checker.on_l0_change("default".to_string());
        assert_eq!(checker.throttle_cf.as_deref(), Some("lock"));
        assert!(checker.cf_checkers["lock"].memtable_init_speed);
        assert!((limiter.speed_limit() - MAX_THROTTLE_SPEED).abs() < f64::EPSILON);

        // Lock drops 9 -> 8 (still >= 5): +1 MiB/s request must cap at
        // MAX_THROTTLE_SPEED instead of clearing throttle ownership to INFINITY.
        stub.set_memtables("lock", 8);
        checker.on_memtable_change("lock");
        assert_eq!(checker.throttle_cf.as_deref(), Some("lock"));
        assert!(checker.cf_checkers["lock"].memtable_init_speed);
        assert!((limiter.speed_limit() - MAX_THROTTLE_SPEED).abs() < f64::EPSILON);

        // A valid increase below the cap (198 -> 199 MiB/s) still succeeds.
        limiter.set_speed_limit(198.0 * 1024.0 * 1024.0);
        stub.set_memtables("lock", 7);
        checker.on_memtable_change("lock");
        assert_eq!(checker.throttle_cf.as_deref(), Some("lock"));
        assert!((limiter.speed_limit() - 199.0 * 1024.0 * 1024.0).abs() < f64::EPSILON);

        // Explicit release below threshold still sets INFINITY cleanly.
        stub.set_memtables("lock", 0);
        checker.on_memtable_change("lock");
        assert_eq!(limiter.speed_limit(), f64::INFINITY);
        assert!(checker.throttle_cf.is_none());
        assert!(!checker.cf_checkers["lock"].memtable_init_speed);
    }

    #[test]
    fn test_flow_controller_l0_slowdowns_preserved_with_pending_memtable_debt() {
        let l0_speed = 512.0 * 1024.0;

        // Case 1: L0 starts at 512 KiB/s, lock memtables clamp limiter to 16 KiB/s
        // (496 KiB/s debt), an intervening L0 slowdown arrives while lock is still
        // pressured, and when lock drains on tick the limiter restores 409.6 KiB/s
        // instead of losing the L0 slowdown back to 512 KiB/s.
        {
            let (mut checker, stub, limiter) =
                new_multi_cf_checker_with_flow(&["default", "lock"], l0_speed as u64);

            stub.set_l0("default", 25);
            checker.collect_l0_production_stats("default", 1024);
            checker.on_l0_change("default".to_string());
            assert!((limiter.speed_limit() - l0_speed).abs() < f64::EPSILON);

            stub.set_memtables("lock", 3);
            checker.on_memtable_change("lock");
            stub.set_memtables("lock", 8);
            checker.on_memtable_change("lock");
            assert!((limiter.speed_limit() - MIN_THROTTLE_SPEED).abs() < f64::EPSILON);

            // L0 slowdown while lock still has 8 live memtables: effective rate stays
            // clamped at 16 KiB/s, while the L0 baseline slows to 512 * 0.8 = 409.6
            // KiB/s.
            checker.collect_l0_production_stats("default", 1024);
            checker.on_l0_change("default".to_string());
            assert!((limiter.speed_limit() - MIN_THROTTLE_SPEED).abs() < f64::EPSILON);

            // Once lock memtables drain, tick restores 409.6 KiB/s (not 512 KiB/s).
            stub.set_memtables("lock", 0);
            checker.maybe_recover_memtable_throttle();
            assert_eq!(checker.cf_checkers["lock"].memtable_debt, 0.0);
            assert!((limiter.speed_limit() - l0_speed * K_INC_SLOWDOWN_RATIO).abs() < 1e-3);
        }

        // Case 2 (control): if no intervening L0 slowdown occurred, draining restores
        // the full 512 KiB/s L0 baseline.
        {
            let (mut checker, stub, limiter) =
                new_multi_cf_checker_with_flow(&["default", "lock"], l0_speed as u64);

            stub.set_l0("default", 25);
            checker.collect_l0_production_stats("default", 1024);
            checker.on_l0_change("default".to_string());

            stub.set_memtables("lock", 3);
            checker.on_memtable_change("lock");
            stub.set_memtables("lock", 8);
            checker.on_memtable_change("lock");
            assert!((limiter.speed_limit() - MIN_THROTTLE_SPEED).abs() < f64::EPSILON);

            stub.set_memtables("lock", 0);
            checker.maybe_recover_memtable_throttle();
            assert_eq!(checker.cf_checkers["lock"].memtable_debt, 0.0);
            assert!((limiter.speed_limit() - l0_speed).abs() < 1e-6);
        }
    }

    #[test]
    fn test_flow_controller_l0_transferred_debt_not_consumed_on_drop_to_tie() {
        let l0_speed = 512.0 * 1024.0;
        let (mut checker, stub, limiter) =
            new_multi_cf_checker_with_flow(&["default", "lock", "write"], l0_speed as u64);

        // Start L0 throttling on default at 512 KiB/s.
        stub.set_l0("default", 25);
        checker.collect_l0_production_stats("default", 1024);
        checker.on_l0_change("default".to_string());
        assert!((limiter.speed_limit() - l0_speed).abs() < f64::EPSILON);

        // lock rises 3 -> 9 and clamps limiter to 16 KiB/s (496 KiB/s debt).
        stub.set_memtables("lock", 3);
        checker.on_memtable_change("lock");
        stub.set_memtables("lock", 9);
        checker.on_memtable_change("lock");
        assert!((limiter.speed_limit() - MIN_THROTTLE_SPEED).abs() < f64::EPSILON);

        // write observes 8 while default has 7 live memtables.
        stub.set_memtables("write", 8);
        checker.on_memtable_change("write");
        stub.set_memtables("default", 7);

        // lock drains to 0 -> transfers 496 KiB/s debt to write (highest live = 8).
        stub.set_memtables("lock", 0);
        checker.on_memtable_change("lock");
        assert_eq!(checker.cf_checkers["lock"].memtable_debt, 0.0);
        let transferred_debt = checker.cf_checkers["write"].memtable_debt;
        assert!(transferred_debt > 0.0);

        // write drops 8 -> 7 (tying default at 7, both >= 5): speedup must NOT
        // consume transferred debt while default still has live memtable pressure.
        stub.set_memtables("write", 7);
        checker.on_memtable_change("write");
        assert!((limiter.speed_limit() - MIN_THROTTLE_SPEED).abs() < f64::EPSILON);
        assert!(
            (checker.cf_checkers["write"].memtable_debt - transferred_debt).abs() < f64::EPSILON
        );

        // Only once both default and write drop below threshold does debt refund.
        stub.set_memtables("default", 0);
        stub.set_memtables("write", 0);
        checker.on_memtable_change("write");
        assert_eq!(checker.cf_checkers["write"].memtable_debt, 0.0);
        assert!((limiter.speed_limit() - l0_speed).abs() < 1e-6);
    }

    #[test]
    fn test_flow_controller_memtable_to_l0_uses_l0_startup_baseline() {
        let p90_speed = 512.0 * 1024.0;

        // Case 1: recovery handoff from memtable_init -> L0 uses the L0 startup
        // rule (p90 when last_speed == 0, or nonzero last_speed) instead of
        // inheriting the memtable-clamped 16 KiB/s rate as the L0 baseline.
        {
            let (mut checker, stub, limiter) =
                new_multi_cf_checker_with_flow(&["default", "lock"], p90_speed as u64);

            // lock enters memtable_init at 512 KiB/s and clamps to 16 KiB/s.
            stub.set_memtables("lock", 8);
            checker.on_memtable_change("lock");
            stub.set_memtables("lock", 9);
            checker.on_memtable_change("lock");
            assert!((limiter.speed_limit() - MIN_THROTTLE_SPEED).abs() < f64::EPSILON);

            // lock drains to 0 while default has 25 L0 files -> handoff initializes
            // L0 at 512 KiB/s (not 16 KiB/s).
            stub.set_l0("default", 25);
            stub.set_memtables("lock", 0);
            checker.maybe_recover_memtable_throttle();
            assert_eq!(checker.throttle_cf.as_deref(), Some("default"));
            assert!((limiter.speed_limit() - p90_speed).abs() < f64::EPSILON);
            assert!((checker.l0_speed_limit.unwrap() - p90_speed).abs() < f64::EPSILON);

            // When default L0 recovers, last_speed is 512 * 1.25 = 640 KiB/s (not
            // 20 KiB/s).
            stub.set_l0("default", 5);
            checker.collect_l0_consumption_stats("default", 1024);
            checker.on_l0_change("default".to_string());
            assert_eq!(limiter.speed_limit(), f64::INFINITY);
            assert!((checker.last_speed - p90_speed * K_DEC_SLOWDOWN_RATIO).abs() < 1e-6);

            // A subsequent memtable_init -> L0 handoff prefers nonzero last_speed
            // (640 KiB/s) over p90 (512 KiB/s).
            let saved_last_speed = checker.last_speed;
            stub.set_memtables("lock", 10);
            checker.on_memtable_change("lock");
            stub.set_memtables("lock", 11);
            checker.on_memtable_change("lock");
            assert!((limiter.speed_limit() - MIN_THROTTLE_SPEED).abs() < f64::EPSILON);

            stub.set_l0("default", 25);
            stub.set_memtables("lock", 0);
            checker.maybe_recover_memtable_throttle();
            assert_eq!(checker.throttle_cf.as_deref(), Some("default"));
            assert!((limiter.speed_limit() - saved_last_speed).abs() < 1e-6);
            assert!((checker.l0_speed_limit.unwrap() - saved_last_speed).abs() < 1e-6);
        }

        // Case 2: L0 takeover (change_throttle_cf) from memtable_init initializes
        // the L0 baseline from the L0 startup rule while retaining lock's active
        // memtable restriction separately as memtable_debt.
        {
            let (mut checker, stub, limiter) =
                new_multi_cf_checker_with_flow(&["default", "lock"], p90_speed as u64);

            stub.set_memtables("lock", 8);
            checker.on_memtable_change("lock");
            stub.set_memtables("lock", 9);
            checker.on_memtable_change("lock");
            assert!((limiter.speed_limit() - MIN_THROTTLE_SPEED).abs() < f64::EPSILON);

            // default L0 takes over while lock still has 9 live memtables: L0
            // baseline starts at 512 KiB/s, effective limiter stays at 16 KiB/s via
            // 496 KiB/s memtable_debt on lock.
            stub.set_l0("default", 25);
            checker.collect_l0_production_stats("default", 1024);
            checker.on_l0_change("default".to_string());
            assert_eq!(checker.throttle_cf.as_deref(), Some("default"));
            assert!(!checker.cf_checkers["lock"].memtable_init_speed);
            assert!((checker.l0_speed_limit.unwrap() - p90_speed).abs() < f64::EPSILON);
            assert!((limiter.speed_limit() - MIN_THROTTLE_SPEED).abs() < f64::EPSILON);
            assert!(checker.cf_checkers["lock"].memtable_debt > 0.0);

            // Once lock memtables drain, the limiter restores 512 KiB/s.
            stub.set_memtables("lock", 0);
            checker.maybe_recover_memtable_throttle();
            assert_eq!(checker.cf_checkers["lock"].memtable_debt, 0.0);
            assert!((limiter.speed_limit() - p90_speed).abs() < 1e-6);

            // When default L0 recovers, last_speed is 640 KiB/s (not 20 KiB/s).
            stub.set_l0("default", 5);
            checker.collect_l0_consumption_stats("default", 1024);
            checker.on_l0_change("default".to_string());
            assert_eq!(limiter.speed_limit(), f64::INFINITY);
            assert!((checker.last_speed - p90_speed * K_DEC_SLOWDOWN_RATIO).abs() < 1e-6);
        }
    }

    #[test]
    fn test_flow_controller_reset_statistics_clears_memtable_throttle_state() {
        let (mut checker, stub, limiter) =
            new_multi_cf_checker_with_flow(&["default", "lock"], 10 * 1024 * 1024);

        stub.set_memtables("lock", 8);
        checker.on_memtable_change("lock");
        stub.set_memtables("lock", 9);
        checker.on_memtable_change("lock");
        checker.last_speed = 12345.0;
        checker.l0_speed_limit = Some(512.0 * 1024.0);
        assert_ne!(limiter.speed_limit(), f64::INFINITY);
        assert_eq!(checker.throttle_cf.as_deref(), Some("lock"));
        assert!(checker.cf_checkers["lock"].memtable_init_speed);
        assert!(checker.cf_checkers["lock"].memtable_debt > 0.0);

        checker.reset_statistics();

        assert_eq!(limiter.speed_limit(), f64::INFINITY);
        assert!(checker.throttle_cf.is_none());
        assert_eq!(checker.last_speed, 0.0);
        assert!(checker.l0_speed_limit.is_none());
        assert!(!checker.cf_checkers["lock"].memtable_init_speed);
        assert_eq!(checker.cf_checkers["lock"].memtable_debt, 0.0);
        assert_eq!(
            checker.cf_checkers["lock"].last_num_memtables.get_count(),
            0
        );

        let (_, cf_throttle_flags) = checker.update_statistics();
        assert_eq!(cf_throttle_flags.get("lock"), Some(&0));
        assert_eq!(cf_throttle_flags.get("default"), Some(&0));
    }
}
