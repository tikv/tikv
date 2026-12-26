// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    borrow::Cow,
    cell::Cell,
    cmp::{max, min},
    collections::HashSet,
    sync::{
        Arc, LockResult, Mutex, MutexGuard, Weak,
        atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use collections::HashMap;
use dashmap::{DashMap, mapref::one::Ref};
use fail::fail_point;
use kvproto::{
    kvrpcpb::{CommandPri, ResourceControlContext},
    resource_manager::{GroupMode, ResourceGroup as PbResourceGroup},
};
use parking_lot::{MappedRwLockReadGuard, RwLock, RwLockReadGuard};
use tikv_util::{
    config::VersionTrack,
    info,
    resource_control::{DEFAULT_RESOURCE_GROUP_NAME, TaskMetadata, TaskPriority},
    thread_name_prefix::UNIFIED_READ_POOL_THREAD,
    time::Instant,
    yatp_pool::fair_queue::{FairQueue, FairQueueConfig, GroupPolicy, GroupProvider},
};
use yatp::queue::priority::TaskPriorityProvider;

use crate::{
    config::{Config, NoisyDetection, ReadScheduler},
    metrics,
    metrics::{TWO_PHASE_THROTTLED_REQUESTS, deregister_metrics},
    resource_limiter::{ResourceLimiter, ResourceType},
};

// a read task cost at least 50us.
const DEFAULT_PRIORITY_PER_READ_TASK: u64 = 50;
// extra task schedule factor
const TASK_EXTRA_FACTOR_BY_LEVEL: [u64; 3] = [0, 20, 100];
/// duration to update the minimal priority value of each resource group.
pub const MIN_PRIORITY_UPDATE_INTERVAL: Duration = Duration::from_secs(1);
/// default value of max RU quota.
const DEFAULT_MAX_RU_QUOTA: u64 = 10_000;
/// The maximum RU quota that can be configured.
const MAX_RU_QUOTA: u64 = i32::MAX as u64;

#[cfg(test)]
const LOW_PRIORITY: u32 = 1;
const MEDIUM_PRIORITY: u32 = 8;

pub const HIGH_PRIORITY: u32 = 16;

// the global maximum of virtual time is u64::MAX / 16, so when the virtual
// time of all groups are bigger than half of this value, we rest them to avoid
// virtual time overflow.
const RESET_VT_THRESHOLD: u64 = (u64::MAX >> 4) / 2;

/// Period of both control loops while quiet; every `*_PCT` below is per tick.
/// Default for `resource-control.normal-control-interval`.
pub const CONTROL_TICK: Duration = Duration::from_secs(10);

/// Default for `resource-control.overloaded-control-interval`: the period
/// while loaded.
pub const CONTROL_TICK_OVERLOADED: Duration = Duration::from_secs(5);

/// Margin below a setpoint before a controller expands into it.
const LEEWAY_PCT: f64 = 10.0;
/// The margin itself, for the one band that wants `1 + x`.
pub const LEEWAY_FRACTION: f64 = LEEWAY_PCT / 100.0;
pub const LEEWAY_FACTOR: f64 = 1.0 - LEEWAY_FRACTION;

/// How far below the throttle threshold a sample counts as quiet.
const BASELINE_QUIET_PCT: f64 = 15.0;
const BASELINE_QUIET_FACTOR: f64 = 1.0 - BASELINE_QUIET_PCT / 100.0;
// The quiet gate must stay stricter than leeway, whatever the tuning.
#[allow(clippy::assertions_on_constants)]
const _: () = assert!(BASELINE_QUIET_FACTOR < LEEWAY_FACTOR);

/// Per-tick step that tightens an enforced rate under pressure.
const THROTTLE_DECREASE_PCT: f64 = 15.0;

/// Per-tick step that gives an enforced rate back once pressure clears.
const THROTTLE_INCREASE_PCT: f64 = 10.0;

const THROTTLE_DECREASE_FACTOR: f64 = 1.0 - THROTTLE_DECREASE_PCT / 100.0;
pub(crate) const THROTTLE_INCREASE_FACTOR: f64 = 1.0 + THROTTLE_INCREASE_PCT / 100.0;

/// Loaded ticks over its own target before a group can be blamed.
const MIN_ENGAGE_TICKS: u32 = 2;

/// A candidate under this share of the worst offender is tail, not cause.
const TAIL_EXCESS_RATIO: f64 = 0.1;

/// Duration of each bucket in the RuTracker ring buffer.
const RU_BUCKET_SECS: u64 = 30;

/// Floor the read pool's CPU ceiling never ratchets below, in cores.
const MIN_READ_POOL_TARGET_CORES: f64 = 1.0;

/// Sliding-window usage in 30-second buckets: foreground poll time and fixed
/// arrival charges, or measured CPU for the legacy read pool itself.
pub struct RuTracker {
    /// Ring buffer of completed 30-second bucket totals (oldest at `head`).
    buckets: Vec<u64>,
    /// RU in the open bucket. Atomic and shared, so adds need no Mutex.
    current_bucket: Arc<AtomicU64>,
    /// RU/s over the trailing 30-60s, refreshed once per tick.
    cached_current_rate: f64,
    /// Unix seconds at which the current bucket started.
    bucket_start_secs: u64,
    /// Index of the oldest completed bucket.
    head: usize,
    /// Number of completed buckets (≤ buckets.len()).
    completed: usize,
    /// Cached historical rate (RU/s), updated by `online_adjust_resource_quota`
    /// every ~10s.
    cached_historical_rate: f64,
    /// Consecutive ramp-up epochs where new_limit >= 2x hist. Must reach
    /// MIN_RAMP_UP_EPOCHS before the limit is fully lifted to INFINITY.
    ramp_up_epochs: u32,
    /// Last quiet window's rate in RU/s; `None` until there has been one.
    quiet_baseline: Option<f64>,
    /// True while this group is deprioritized in the read scheduler.
    scheduler_backpressure: bool,
    /// Consecutive ticks over this group's burst target, saturating.
    over_baseline_ticks: u32,
    /// Consecutive loaded ticks with any traffic at all, baseline ignored.
    active_ticks: u32,
    /// Start of the current quiet run, `u64::MAX` if the last tick was not.
    quiet_since_secs: u64,
}

impl RuTracker {
    /// Create a new tracker with `num_buckets` 30-second slots.
    pub fn new(now_secs: u64, num_buckets: usize) -> Self {
        let num_buckets = num_buckets.max(2); // need at least 2 to warm up
        Self {
            buckets: vec![0u64; num_buckets],
            current_bucket: Arc::new(AtomicU64::new(0)),
            cached_current_rate: 0.0,
            bucket_start_secs: now_secs,
            head: 0,
            completed: 0,
            cached_historical_rate: 0.0,
            ramp_up_epochs: 0,
            quiet_baseline: None,
            scheduler_backpressure: false,
            over_baseline_ticks: 0,
            active_ticks: 0,
            quiet_since_secs: u64::MAX,
        }
    }

    pub fn now_secs() -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs()
    }

    #[inline]
    fn num_buckets(&self) -> usize {
        self.buckets.len()
    }

    /// The open-bucket counter, for adding without the Mutex.
    fn open_bucket_counter(&self) -> Arc<AtomicU64> {
        self.current_bucket.clone()
    }

    /// Record `ru` in the current bucket (lock-free atomic add).
    pub fn record(&self, ru: u64) {
        self.current_bucket.fetch_add(ru, Ordering::Relaxed);
    }

    /// Advance to `now_secs` and record `ru`. Used by tests and callers
    /// that hold exclusive access.
    #[cfg(test)]
    pub fn is_warmed_up(&self) -> bool {
        self.completed >= 2
    }

    #[cfg(test)]
    pub fn record_at(&mut self, ru: u64, now_secs: u64) {
        self.advance(now_secs);
        self.record(ru);
    }

    fn advance(&mut self, now_secs: u64) {
        let n = self.num_buckets();
        let elapsed = now_secs.saturating_sub(self.bucket_start_secs);
        let buckets_to_advance = (elapsed / RU_BUCKET_SECS) as usize;
        if buckets_to_advance == 0 {
            return;
        }
        if buckets_to_advance >= n {
            // Gap larger than the window: everything aged out.
            self.buckets.iter_mut().for_each(|b| *b = 0);
            self.head = 0;
            self.completed = 0;
            self.current_bucket.store(0, Ordering::Relaxed);
        } else {
            // Commit the current bucket to the ring, then zero the rest.
            let write_pos = (self.head + self.completed) % n;
            self.buckets[write_pos] = self.current_bucket.swap(0, Ordering::Relaxed);
            if self.completed < n {
                self.completed += 1;
            } else {
                self.head = (self.head + 1) % n;
            }
            for _ in 1..buckets_to_advance {
                let slot = (self.head + self.completed) % n;
                self.buckets[slot] = 0;
                if self.completed < n {
                    self.completed += 1;
                } else {
                    self.head = (self.head + 1) % n;
                }
            }
        }
        self.bucket_start_secs += buckets_to_advance as u64 * RU_BUCKET_SECS;
    }

    /// RU/s over the trailing 30-60s, as last sampled.
    #[inline]
    pub fn current_rate(&self) -> f64 {
        self.cached_current_rate
    }

    /// Newest closed bucket plus the open one, over the span they cover.
    pub fn refresh_cached_current_rate(&mut self, now_secs: u64) {
        let open = self.current_bucket.load(Ordering::Relaxed);
        // Clamped, or a caller that has not advanced the ring divides wrong.
        let open_secs = now_secs
            .saturating_sub(self.bucket_start_secs)
            .min(RU_BUCKET_SECS);
        self.cached_current_rate = if self.completed == 0 {
            // No closed bucket yet: measure the open one, not zero.
            open as f64 / open_secs.max(1) as f64
        } else {
            let n = self.num_buckets();
            let closed = self.buckets[(self.head + self.completed - 1) % n];
            (closed + open) as f64 / (RU_BUCKET_SECS + open_secs) as f64
        };
    }

    /// Average RU/s over the whole window, so a new tracker reads zero.
    pub fn historical_rate(&self, system_start_secs: u64, now_secs: u64) -> f64 {
        let window_secs = self.num_buckets() as u64 * RU_BUCKET_SECS;
        let system_uptime = now_secs.saturating_sub(system_start_secs);
        if system_uptime >= window_secs {
            // System older than window — use full window as denominator.
            // Missing buckets count as zero, diluting any fresh traffic.
            if self.completed == 0 {
                return 0.0;
            }
            let total: u64 = self.buckets.iter().take(self.completed).sum();
            total as f64 / (self.num_buckets() as f64 * RU_BUCKET_SECS as f64)
        } else {
            if self.completed == 0 {
                return 0.0;
            }
            let total: u64 = self.buckets.iter().take(self.completed).sum();
            // Divide by elapsed system uptime (not just filled buckets) so the
            // historical rate ramps up smoothly rather than jumping immediately
            // to the full rate after the first bucket completes.
            let denom = (system_uptime as f64).max(RU_BUCKET_SECS as f64);
            total as f64 / denom
        }
    }

    /// Returns true if no RU has been recorded: all completed buckets and the
    /// current bucket are zero. Used to garbage-collect stale ru_trackers
    /// entries.
    pub fn is_idle(&self) -> bool {
        self.current_bucket.load(Ordering::Relaxed) == 0 && self.buckets.iter().all(|&b| b == 0)
    }

    /// Freezes the reference after a full quiet window; skips a cold tracker.
    fn refresh_quiet_baseline(&mut self, quiet: bool, now: u64) {
        if !quiet {
            self.quiet_since_secs = u64::MAX;
            return;
        }
        if self.quiet_since_secs == u64::MAX {
            self.quiet_since_secs = now;
        }
        if now.saturating_sub(self.quiet_since_secs) >= self.window_secs()
            && self.cached_historical_rate > 0.0
        {
            self.quiet_baseline = Some(self.cached_historical_rate);
        }
    }

    /// Advances both candidacy counters; only a cleared score wipes them.
    fn refresh_engagement_ticks(&mut self, burst_factor: f64, loaded: bool, cleared: bool) {
        let current = self.current_rate();
        let has_traffic = current > 0.0;
        // A missing baseline reads as zero for the count. Whether that makes
        // the group eligible is the policy's call, not this counter's.
        let over_baseline =
            has_traffic && current > self.quiet_baseline.unwrap_or(0.0) * burst_factor;
        Self::step_ticks(&mut self.active_ticks, has_traffic, loaded, cleared);
        Self::step_ticks(
            &mut self.over_baseline_ticks,
            over_baseline,
            loaded,
            cleared,
        );
    }

    fn step_ticks(ticks: &mut u32, engaged: bool, loaded: bool, cleared: bool) {
        if !engaged || cleared {
            *ticks = 0;
        } else if loaded {
            *ticks = ticks.saturating_add(1).min(MIN_ENGAGE_TICKS);
        }
    }

    /// Records whether this group is deprioritized in the read scheduler.
    fn set_scheduler_backpressure(&mut self, on: bool) {
        self.scheduler_backpressure = on;
    }

    /// Span the ring buffer covers, in seconds.
    fn window_secs(&self) -> u64 {
        self.num_buckets() as u64 * RU_BUCKET_SECS
    }

    /// Refresh the cached historical rate. Called periodically from
    /// `online_adjust_resource_quota` (~every 10s) so the inline hot path
    /// avoids iterating all buckets.
    pub fn refresh_cached_historical_rate(&mut self, system_start_secs: u64, now_secs: u64) {
        self.cached_historical_rate = self.historical_rate(system_start_secs, now_secs);
    }
}

/// Phase bit position: `[4-bit priority | 1-bit phase | 59-bit tag]`.
const PRIORITY_TAG_BITS: u32 = 59;

/// Whether a task is within or over its historical RU baseline.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PriorityPhase {
    /// Within baseline — given scheduling preference over phase-1 tasks.
    WithinBaseline = 0,
    /// Over baseline — deprioritised relative to within-baseline tasks.
    OverBaseline = 1,
}

/// Encodes a two-phase scheduling priority; phase 0 sorts before phase 1.
fn encode_two_phase_priority(group_priority: u32, phase: PriorityPhase, tag: u64) -> u64 {
    assert!((1..=16).contains(&group_priority));
    let tag = tag & ((1u64 << PRIORITY_TAG_BITS) - 1);
    let phase_bit = (phase as u64) << PRIORITY_TAG_BITS;
    (!((group_priority - 1) as u64) << 60) | phase_bit | tag
}

/// Returns true if the encoded priority value represents a phase-1 task.
#[inline]
fn is_phase1(priority: u64) -> bool {
    (priority >> PRIORITY_TAG_BITS) & 1 == 1
}
pub enum ResourceConsumeType {
    CpuTime(Duration),
    IoBytes(u64),
}

/// Result of the Tier-1 admission control check for a single request.
#[derive(Debug, PartialEq)]
pub enum AdmissionDecision {
    /// No throttling needed; let the request proceed immediately.
    Allow,
    /// Delay the request by the given duration. The caller **must** call
    /// [`ResourceGroupManager::release_delay_slot`] once the delay is over
    /// (or the delayed future is dropped/cancelled).
    Delay(Duration),
    /// Reject the request outright (SchedTooBusy). Returned when the number
    /// of concurrently delayed requests exceeds `admission_max_delayed_count`.
    Reject,
}

/// RAII guard that releases an admission-control delay slot on drop.
/// Ensures the `delayed_req_count` counter is decremented even if the
/// future is cancelled during the sleep.
pub struct DelaySlotGuard {
    mgr: Option<Arc<ResourceGroupManager>>,
}

impl DelaySlotGuard {
    fn new(mgr: Arc<ResourceGroupManager>) -> Self {
        Self { mgr: Some(mgr) }
    }

    /// Explicitly release the slot and disarm the guard so Drop is a no-op.
    pub fn release(&mut self) {
        if let Some(mgr) = self.mgr.take() {
            mgr.release_delay_slot();
        }
    }
}

impl Drop for DelaySlotGuard {
    fn drop(&mut self) {
        self.release();
    }
}

struct ReadGroupPolicy {
    policy: Arc<GroupPolicy>,
    quota: u64,
}

/// Stable read-scheduler identities, independent of the legacy VT controllers.
/// Metadata mutations hold this lock through publication in `resource_groups`;
/// the queue only clones policy handles and never calls back while holding it.
#[derive(Default)]
struct ReadGroupPolicies {
    groups: HashMap<String, ReadGroupPolicy>,
    next_id: u64,
    // The queue owns this registry through its provider.
    queue: Weak<FairQueue>,
}

impl ReadGroupPolicies {
    fn group_or_default(&self, name: &str) -> Arc<GroupPolicy> {
        self.groups
            .get(name)
            .unwrap_or_else(|| {
                self.groups
                    .get(DEFAULT_RESOURCE_GROUP_NAME)
                    .expect("default read resource group must exist")
            })
            .policy
            .clone()
    }

    fn is_special(name: &str, quota: u64) -> bool {
        quota == 0 || (name == DEFAULT_RESOURCE_GROUP_NAME && quota == MAX_RU_QUOTA)
    }

    fn upsert(&mut self, name: String, quota: u64, priority: u32) {
        let quota = quota.min(MAX_RU_QUOTA);
        let priority = if priority == 0 {
            MEDIUM_PRIORITY
        } else {
            priority.clamp(1, 16)
        };
        let weight = if Self::is_special(&name, quota) {
            self.groups
                .iter()
                .filter(|(other_name, group)| {
                    *other_name != &name && !Self::is_special(other_name, group.quota)
                })
                .map(|(_, group)| group.quota)
                .max()
                .unwrap_or(0)
                .max(DEFAULT_MAX_RU_QUOTA)
                .saturating_mul(10)
                .min(MAX_RU_QUOTA)
        } else {
            quota
        };
        if let Some(group) = self.groups.get_mut(&name) {
            group.quota = quota;
            group.policy.update(priority, weight);
        } else {
            self.next_id = self
                .next_id
                .checked_add(1)
                .expect("resource group generation overflow");
            self.groups.insert(
                name.clone(),
                ReadGroupPolicy {
                    policy: Arc::new(GroupPolicy::new(self.next_id, name, priority, weight)),
                    quota,
                },
            );
        }
        self.refresh_special_weights();
    }

    fn remove(&mut self, name: &str) {
        if let Some(group) = self.groups.remove(name) {
            group.policy.retire();
        }
    }

    fn refresh_special_weights(&self) {
        let max_quota = self
            .groups
            .iter()
            .filter(|(name, group)| !Self::is_special(name, group.quota))
            .map(|(_, group)| group.quota)
            .max()
            .unwrap_or(0)
            .max(DEFAULT_MAX_RU_QUOTA);
        let weight = max_quota.saturating_mul(10).min(MAX_RU_QUOTA);
        for (name, group) in &self.groups {
            if Self::is_special(name, group.quota) {
                group.policy.update(group.policy.priority(), weight);
            }
        }
    }
}

/// Only group-fair mode allocates policies or locks this registry on RPCs.
#[derive(Default)]
struct FairReadGroups(RwLock<ReadGroupPolicies>);

impl GroupProvider for FairReadGroups {
    fn group(&self, name: &str) -> Arc<GroupPolicy> {
        let policies = self.0.read();
        if let Some(group) = policies.groups.get(name) {
            return group.policy.clone();
        }
        policies.group_or_default(&name.to_ascii_lowercase())
    }
}

/// A group's tracker and limiter, with the open bucket lifted out for adds.
pub(crate) struct RuTrackerSlot {
    open_bucket: Arc<AtomicU64>,
    inner: Mutex<(RuTracker, Arc<ResourceLimiter>)>,
}

impl RuTrackerSlot {
    fn new(tracker: RuTracker, limiter: Arc<ResourceLimiter>) -> Self {
        Self {
            open_bucket: tracker.open_bucket_counter(),
            inner: Mutex::new((tracker, limiter)),
        }
    }

    /// Add to the open bucket without taking the lock.
    fn record(&self, ru: u64) {
        self.open_bucket.fetch_add(ru, Ordering::Relaxed);
    }

    /// Same shape as locking the Mutex directly.
    fn lock(&self) -> LockResult<MutexGuard<'_, (RuTracker, Arc<ResourceLimiter>)>> {
        self.inner.lock()
    }

    fn get_mut(&mut self) -> LockResult<&mut (RuTracker, Arc<ResourceLimiter>)> {
        self.inner.get_mut()
    }
}

/// Held by either actuator: a finite CPU rate limit, or deprioritization.
fn is_held(slot: &(RuTracker, Arc<ResourceLimiter>)) -> bool {
    slot.0.scheduler_backpressure
        || slot
            .1
            .get_limiter(ResourceType::Cpu)
            .get_rate_limit()
            .is_finite()
}

/// ResourceGroupManager manages the metadata of each resource group.
pub struct ResourceGroupManager {
    pub(crate) resource_groups: DashMap<String, ResourceGroup>,
    fair_read_groups: Option<Arc<FairReadGroups>>,
    // the count of all groups, a fast path because call `DashMap::len` is a little slower.
    group_count: AtomicU64,
    registry: RwLock<Vec<Arc<ResourceController>>>,
    // the shared resource limiter of each priority
    priority_limiters: [Arc<ResourceLimiter>; TaskPriority::PRIORITY_COUNT],
    bg_limiter: Arc<ResourceLimiter>,
    // cached: true when at least one group has background settings configured.
    has_background: AtomicBool,
    // lastest config.
    config: Arc<VersionTrack<Config>>,
    // Per-group tracker and limiter; the Arc hands limiters to the pools.
    ru_trackers: DashMap<String, RuTrackerSlot>,
    // Number of requests currently held in the admission-control delay phase.
    delayed_req_count: AtomicI64,
    // Unix seconds when this manager was created. Used to determine whether
    // the system has been up long enough that new trackers should be treated
    // as if they missed the entire historical window (baseline = 0).
    start_secs: u64,
    // True when background CPU budget is at the minimum floor (1 core) AND
    // background consumption is within that floor. Foreground throttling
    // only engages when this flag is set, ensuring background is fully
    // squeezed before foreground traffic is touched.
    bg_cpu_at_floor: AtomicBool,
    // Foreground CPU pressure as 1.0/0.0, encoded via `f64::to_bits`.
    read_pool_cpu_pressure: AtomicU64,
    // `Config::request_base_cost_micros`, mirrored out of the config lock.
    request_base_cost_micros: AtomicU64,
    // Read on the RPC path and refreshed with the other cached settings.
    enable_read_pool_remote_penalty: AtomicBool,
    // `reports_noisy_groups`'s gate, off the config lock: asked per request.
    reports_noisy_groups: AtomicBool,
    // `protects_reads`'s gate, likewise: asked on every busy-threshold check.
    protects_reads: AtomicBool,
    // Bucket count for a new tracker; the window is not hot-reloadable.
    ru_num_buckets: usize,
    // The read pool's own CPU tracker; its `quiet_baseline` is the floor.
    read_pool_cpu_tracker: Mutex<RuTracker>,
    // True when the last `adjust_group_scheduling` tick saw cpu_score below
    // the leeway threshold, i.e. the system is comfortably idle and the
    // unified read pool may scale its thread count up toward its max.
    read_pool_scale_up_allowed: AtomicBool,
    // The groups the last tick blamed: one writer, both actuators reading.
    noisy_groups: RwLock<HashSet<String>>,
    // Mirror of `!noisy_groups.is_empty()`, read per request instead of the lock.
    has_noisy_groups: AtomicBool,
    // Last tick's `loaded` verdict, so both control loops can pick their period
    // without recomputing the score on the read pool's own clock.
    overloaded: AtomicBool,
}

impl Default for ResourceGroupManager {
    fn default() -> Self {
        Self::new(Config::default())
    }
}

/// A group eligible to be blamed this tick.
struct Candidate {
    name: String,
    /// Rate above its own baseline: what identifies the group that changed.
    excess: f64,
    /// Whole share, credited against the target when selected.
    current: f64,
}

/// What one pass over the trackers found.
#[derive(Default)]
struct GroupSurvey {
    /// Ranked, biggest mover first.
    candidates: Vec<Candidate>,
    /// Every group's rate: the target is a share of what the node is doing.
    total_usage: f64,
    /// Load an actuator is already reclaiming, from every held group.
    relieved: f64,
    /// Groups an actuator already holds; still noisy, only held in-gate.
    held: HashSet<String>,
}

/// The only place [`NoisyDetection`] is interpreted: the baseline to charge a
/// group's excess against, or `None` if it is not a candidate under `policy`.
/// Adding a policy means an arm here and nothing else, because the statistics
/// every arm reads are gathered for all of them alike.
fn candidate_baseline(
    tracker: &RuTracker,
    policy: NoisyDetection,
    burst_factor: f64,
) -> Option<f64> {
    let current = tracker.current_rate();
    if current <= 0.0 {
        return None;
    }
    let (baseline, sustained_ticks) = match policy {
        // History ignored outright, so any sustained traffic qualifies.
        NoisyDetection::CurrentUsage => (0.0, tracker.active_ticks),
        // No baseline yet bars the group, leaving an overload nobody has
        // history for unattributed rather than pinned on whoever is largest.
        NoisyDetection::Baseline => (tracker.quiet_baseline?, tracker.over_baseline_ticks),
        // No baseline yet reads as zero, so all of its usage is excess. The
        // ranking then weighs a cold group's whole rate against a warm group's
        // delta, so a new group outranks an established one that ramped by
        // less than the new group's rate. Intended: a group with no history
        // is presumed new load.
        NoisyDetection::BaselineFallbackCurrentUsage => (
            tracker.quiet_baseline.unwrap_or(0.0),
            tracker.over_baseline_ticks,
        ),
    };
    (sustained_ticks >= MIN_ENGAGE_TICKS && current > baseline * burst_factor).then_some(baseline)
}

impl GroupSurvey {
    /// Takes from the top until relief covers `target`, then the tail cut.
    fn take_biggest_movers(&self, target: f64) -> Vec<&Candidate> {
        let tail_floor = self.candidates.first().map_or(0.0, |c| c.excess) * TAIL_EXCESS_RATIO;
        let mut relieved = self.relieved;
        let mut noisy_tenants: Vec<&Candidate> = Vec::new();
        for candidate in &self.candidates {
            let covered = relieved >= target || candidate.excess < tail_floor;
            if (!self.held.is_empty() || !noisy_tenants.is_empty()) && covered {
                break;
            }
            // Already in `relieved`, credited when the survey saw it held.
            if !self.held.contains(&candidate.name) {
                relieved += candidate.current;
            }
            noisy_tenants.push(candidate);
        }
        noisy_tenants
    }
}

impl ResourceGroupManager {
    pub fn new(config: Config) -> Self {
        let priority_limiters = TaskPriority::priorities().map(|p| {
            Arc::new(ResourceLimiter::new(
                p.as_str().to_owned(),
                f64::INFINITY,
                f64::INFINITY,
                0,
                false,
            ))
        });
        let bg_limiter = Arc::new(ResourceLimiter::new(
            DEFAULT_RESOURCE_GROUP_NAME.to_owned(),
            f64::INFINITY,
            f64::INFINITY,
            0,
            true,
        ));
        let start_secs = RuTracker::now_secs();
        // 2 buckets per minute (30s each), as the per-group trackers use.
        let num_buckets = (config.historical_usage_window_mins.max(2) as usize) * 2;
        let request_base_cost_micros = config.request_base_cost_micros;
        let enable_read_pool_remote_penalty = config.enable_read_pool_remote_penalty;
        let reports_noisy_groups = config.reports_noisy_groups();
        let protects_reads = config.protects_reads();
        let manager = Self {
            resource_groups: Default::default(),
            fair_read_groups: (config.read_scheduler == ReadScheduler::GroupFair)
                .then(|| Arc::new(FairReadGroups::default())),
            group_count: AtomicU64::new(0),
            registry: Default::default(),
            delayed_req_count: AtomicI64::new(0),
            priority_limiters,
            bg_limiter,
            has_background: AtomicBool::new(false),
            config: Arc::new(VersionTrack::new(config)),
            ru_trackers: Default::default(),
            ru_num_buckets: num_buckets,
            start_secs,
            bg_cpu_at_floor: AtomicBool::new(false),
            read_pool_cpu_pressure: AtomicU64::new(0.0f64.to_bits()),
            request_base_cost_micros: AtomicU64::new(request_base_cost_micros),
            enable_read_pool_remote_penalty: AtomicBool::new(enable_read_pool_remote_penalty),
            reports_noisy_groups: AtomicBool::new(reports_noisy_groups),
            protects_reads: AtomicBool::new(protects_reads),
            read_pool_cpu_tracker: Mutex::new(RuTracker::new(start_secs, num_buckets)),
            read_pool_scale_up_allowed: AtomicBool::new(false),
            noisy_groups: RwLock::new(HashSet::new()),
            has_noisy_groups: AtomicBool::new(false),
            overloaded: AtomicBool::new(false),
        };

        // init the default resource group by default.
        let mut default_group = PbResourceGroup::new();
        default_group.name = DEFAULT_RESOURCE_GROUP_NAME.into();
        default_group.priority = MEDIUM_PRIORITY;
        default_group.mode = GroupMode::RuMode;
        default_group
            .mut_r_u_settings()
            .mut_r_u()
            .mut_settings()
            .fill_rate = MAX_RU_QUOTA;
        manager.add_resource_group(default_group);

        manager
    }

    #[inline]
    pub fn get_group_count(&self) -> u64 {
        self.group_count.load(Ordering::Relaxed)
    }

    fn get_ru_setting(rg: &PbResourceGroup, is_read: bool) -> u64 {
        match (rg.get_mode(), is_read) {
            // RU mode, read and write use the same setting.
            (GroupMode::RuMode, _) => rg
                .get_r_u_settings()
                .get_r_u()
                .get_settings()
                .get_fill_rate(),
            // TODO: currently we only consider the cpu usage in the read path, we may also take
            // io read bytes into account later.
            (GroupMode::RawMode, true) => rg
                .get_raw_resource_settings()
                .get_cpu()
                .get_settings()
                .get_fill_rate(),
            (GroupMode::RawMode, false) => rg
                .get_raw_resource_settings()
                .get_io_write()
                .get_settings()
                .get_fill_rate(),
            // return a default value for unsupported config.
            (GroupMode::Unknown, _) => 1,
        }
    }

    pub fn add_resource_group(&self, rg: PbResourceGroup) {
        let group_name = rg.get_name().to_ascii_lowercase();
        // Serialize policy changes with publication in the metadata map so
        // remove/recreate cannot leave the queue holding a retired generation.
        let mut policies = self.fair_read_groups.as_ref().map(|p| p.0.write());
        if let Some(policies) = policies.as_mut() {
            policies.upsert(
                group_name.clone(),
                Self::get_ru_setting(&rg, true),
                rg.priority,
            );
        }
        let controllers = self.registry.read();
        controllers.iter().for_each(|controller| {
            let ru_quota = Self::get_ru_setting(&rg, controller.is_read);
            controller.add_resource_group(group_name.clone().into_bytes(), ru_quota, rg.priority);
        });
        info!("add resource group"; "name"=> &rg.name, "ru" => rg.get_r_u_settings().get_r_u().get_settings().get_fill_rate());
        let limiter = self.build_resource_limiter(&rg);

        if self
            .resource_groups
            .insert(group_name, ResourceGroup::new(rg, limiter))
            .is_none()
        {
            self.group_count.fetch_add(1, Ordering::Relaxed);
        }
        drop(controllers);
        self.update_has_background();
    }

    fn update_has_background(&self) {
        let any_has_bg = self
            .resource_groups
            .iter()
            .any(|g| !g.background_source_types.is_empty());
        let prev = self.has_background.swap(any_has_bg, Ordering::Release);
        // When the last background group is removed, reset the shared limiter to
        // unlimited so that a later re-add does not inherit stale throttled rates.
        if prev && !any_has_bg {
            use crate::resource_limiter::ResourceType;
            self.bg_limiter
                .get_limiter(ResourceType::Cpu)
                .set_rate_limit(f64::INFINITY);
            self.bg_limiter
                .get_limiter(ResourceType::Io)
                .set_rate_limit(f64::INFINITY);
            self.bg_limiter
                .get_write_io_limiter()
                .set_rate_limit(f64::INFINITY);
            self.bg_limiter
                .get_egress_limiter()
                .set_rate_limit(f64::INFINITY);
        }
    }

    fn build_resource_limiter(&self, rg: &PbResourceGroup) -> Option<Arc<ResourceLimiter>> {
        if !rg.get_background_settings().get_job_types().is_empty() {
            Some(self.bg_limiter.clone())
        } else {
            None
        }
    }

    pub fn remove_resource_group(&self, name: &str) {
        let group_name = name.to_ascii_lowercase();
        // The fallback identity must remain available even if PD deletes its
        // customized definition. Reset its policy without retiring the handle.
        if group_name == DEFAULT_RESOURCE_GROUP_NAME {
            let mut group = PbResourceGroup::new();
            group.name = group_name;
            group.priority = MEDIUM_PRIORITY;
            group.mode = GroupMode::RuMode;
            // Zero is the legacy controller's reset sentinel and maps to the
            // same finite special weight in the read policy registry.
            group.mut_r_u_settings().mut_r_u().mut_settings().fill_rate = 0;
            self.add_resource_group(group);
            return;
        }
        let mut policies = self.fair_read_groups.as_ref().map(|p| p.0.write());
        if let Some(policies) = policies.as_mut() {
            policies.remove(&group_name);
            policies.refresh_special_weights();
        }
        let controllers = self.registry.read();
        controllers.iter().for_each(|controller| {
            controller.remove_resource_group(group_name.as_bytes());
        });
        if self.resource_groups.remove(&group_name).is_some() {
            info!("remove resource group"; "name"=> name);
            self.group_count.fetch_sub(1, Ordering::Relaxed);
            deregister_metrics(&group_name);
        }
        drop(controllers);
        self.update_has_background();
    }

    pub fn retain(&self, mut f: impl FnMut(&String, &PbResourceGroup) -> bool) {
        let mut policies = self.fair_read_groups.as_ref().map(|p| p.0.write());
        let controllers = self.registry.read();
        let mut removed_names = vec![];
        self.resource_groups.retain(|k, v| {
            // avoid remove default group.
            if k == DEFAULT_RESOURCE_GROUP_NAME {
                return true;
            }
            let ret = f(k, &v.group);
            if !ret {
                removed_names.push(k.clone());
            }
            ret
        });
        if !removed_names.is_empty() {
            if let Some(policies) = policies.as_mut() {
                for name in &removed_names {
                    policies.remove(name);
                }
                policies.refresh_special_weights();
            }
            for name in &removed_names {
                deregister_metrics(name);
            }
            controllers.iter().for_each(|controller| {
                for name in &removed_names {
                    controller.remove_resource_group(name.as_bytes());
                }
            });
            self.group_count
                .fetch_sub(removed_names.len() as u64, Ordering::Relaxed);
            drop(controllers);
            self.update_has_background();
        }
    }

    pub(crate) fn get_resource_group(&self, name: &str) -> Option<Ref<'_, String, ResourceGroup>> {
        // Keys are stored lowercased; allocate only for a name that is not.
        if name.bytes().any(|b| b.is_ascii_uppercase()) {
            self.resource_groups.get(&name.to_ascii_lowercase())
        } else {
            self.resource_groups.get(name)
        }
    }

    pub fn uses_group_fair_scheduler(&self) -> bool {
        self.fair_read_groups.is_some()
    }

    pub fn get_config(&self) -> &Arc<VersionTrack<Config>> {
        &self.config
    }

    pub fn get_all_resource_groups(&self) -> Vec<PbResourceGroup> {
        self.resource_groups
            .iter()
            .map(|g| g.group.clone())
            .collect()
    }

    pub fn derive_controller(&self, name: String, is_read: bool) -> Arc<ResourceController> {
        let controller = Arc::new(ResourceController::new(name, is_read, self.config.clone()));
        // Metadata changes hold a registry read guard until publication. Take
        // the snapshot and publish the initialized controller atomically so an
        // RPC cannot charge an empty map or miss a concurrent PD update.
        let mut controllers = self.registry.write();
        for g in &self.resource_groups {
            let ru_quota = Self::get_ru_setting(&g.value().group, controller.is_read);
            controller.add_resource_group(g.key().clone().into_bytes(), ru_quota, g.group.priority);
        }
        controllers.push(controller.clone());
        controller
    }

    pub fn advance_min_virtual_time(&self) {
        for controller in self.registry.read().iter() {
            controller.update_min_virtual_time();
        }
        if let Some(queue) = self.fair_read_queue() {
            queue.decay_service_lag();
        }
    }

    // The timer can start before the read pool. Upgrade the registered
    // queue on demand and release the policy lock before touching it.
    fn fair_read_queue(&self) -> Option<Arc<FairQueue>> {
        self.fair_read_groups.as_ref()?.0.read().queue.upgrade()
    }

    /// Build and register the group-fair queue together. Legacy read pools
    /// have no policy registry; their read controller receives the RPC charge.
    pub fn new_fair_queue(&self, config: FairQueueConfig) -> Option<Arc<FairQueue>> {
        let groups = self.fair_read_groups.as_ref()?;
        let queue = FairQueue::new(groups.clone(), config);
        // Keep the same config snapshot through publication. A concurrent
        // refresh either sees this setting or can reach the registered queue.
        let settings = self.config.value();
        queue.set_remote_penalty_enabled(settings.enable_read_pool_remote_penalty);
        groups.0.write().queue = Arc::downgrade(&queue);
        Some(queue)
    }

    pub fn consume_penalty(&self, ctx: &ResourceControlContext, request_source: &str) {
        let penalty = ctx.get_penalty();
        let cpu_ns = (penalty.total_cpu_time_ms * 1_000_000.0) as u64;
        let write_bytes = penalty.write_bytes as u64;
        let charge_read_pool = self.enable_read_pool_remote_penalty.load(Ordering::Relaxed);
        for controller in self.registry.read().iter() {
            if controller.is_unified_read_pool && !charge_read_pool {
                continue;
            }
            // FIXME: Should consume CPU time for read controller and write bytes for write
            // controller, once CPU process time of scheduler worker is tracked. Currently,
            // we consume write bytes for read controller as the
            // order of magnitude of CPU time and write bytes is similar.
            controller.consume(
                ctx.resource_group_name.as_bytes(),
                ResourceConsumeType::CpuTime(Duration::from_nanos(cpu_ns)),
            );
            controller.consume(
                ctx.resource_group_name.as_bytes(),
                ResourceConsumeType::IoBytes(write_bytes),
            );
        }
        // Match the legacy cost conversion and charge the full amount once
        // per RPC. Group-fair has its own weighted VT ledger.
        let cost_us = (cpu_ns / 1_000).saturating_add(write_bytes);
        if cost_us != 0
            && charge_read_pool
            && let Some(groups) = &self.fair_read_groups
        {
            let target = {
                let policies = groups.0.read();
                // Legacy penalty lookup matches the wire name exactly; unmatched
                // names (including case mismatches) charge the default group.
                policies.queue.upgrade().map(|queue| {
                    (
                        queue,
                        policies.group_or_default(ctx.get_resource_group_name()),
                    )
                })
            };
            if let Some((queue, policy)) = target {
                queue.charge_remote_penalty(&policy, Duration::from_micros(cost_us));
            }
        }
        // The one place that runs once per request, before admission control.
        if !self.is_background_request(ctx.get_resource_group_name(), request_source) {
            self.charge_request_base_cost(&ctx.resource_group_name);
        }
    }

    /// Maps a client name onto the configured groups: safe as a label or key.
    pub fn bounded_group_name<'a>(&self, group: &'a str) -> Cow<'a, str> {
        // Keys are stored lowercased, so a name that is not already lowercase
        // can only match after normalizing -- and a raw lookup on it never hits.
        if group.bytes().any(|b| b.is_ascii_uppercase()) {
            let lowered = group.to_ascii_lowercase();
            return if self.resource_groups.contains_key(&lowered) {
                Cow::Owned(lowered)
            } else {
                Cow::Borrowed(DEFAULT_RESOURCE_GROUP_NAME)
            };
        }
        if self.resource_groups.contains_key(group) {
            Cow::Borrowed(group)
        } else {
            Cow::Borrowed(DEFAULT_RESOURCE_GROUP_NAME)
        }
    }

    /// Whether a client should be told about noisy groups at all: only once
    /// fair scheduling or admission control is on. The throttle and detection
    /// run regardless, but until an operator opts in to one of these, a client
    /// reacting to the verdict is a behaviour change nobody asked for.
    ///
    /// Read from the cache `refresh_cached_config` keeps, not the config lock.
    pub fn reports_noisy_groups(&self) -> bool {
        self.reports_noisy_groups.load(Ordering::Relaxed)
    }

    /// Cached [`Config::protects_reads`].
    pub fn protects_reads(&self) -> bool {
        self.protects_reads.load(Ordering::Relaxed)
    }

    /// Charges `group` the fixed arrival cost, whether it runs or not.
    fn charge_request_base_cost(&self, group: &str) {
        let micros = self.request_base_cost_micros.load(Ordering::Relaxed);
        if micros == 0 {
            return;
        }
        self.record_ru_consumption(&self.bounded_group_name(group), micros);
    }

    /// Re-reads the values the request path caches; once per control tick.
    pub fn refresh_cached_config(&self) {
        let config = self.config.value();
        self.request_base_cost_micros
            .store(config.request_base_cost_micros, Ordering::Relaxed);
        // Set the queue's gate before publishing the RPC fast path. In-flight RPCs
        // that saw the old flag are checked again under the scheduler lock.
        if let Some(queue) = self.fair_read_queue() {
            queue.set_remote_penalty_enabled(config.enable_read_pool_remote_penalty);
        }
        self.enable_read_pool_remote_penalty
            .store(config.enable_read_pool_remote_penalty, Ordering::Relaxed);
        self.reports_noisy_groups
            .store(config.reports_noisy_groups(), Ordering::Relaxed);
        self.protects_reads
            .store(config.protects_reads(), Ordering::Relaxed);
    }

    /// Whether an overload has been detected and attributed to some group.
    pub fn has_noisy_groups(&self) -> bool {
        self.has_noisy_groups.load(Ordering::Acquire)
    }

    /// The period both control loops should run at, from the last tick's
    /// verdict: `overloaded_control_interval` while the node is loaded, so
    /// detection reaches a verdict sooner, and `normal_control_interval`
    /// otherwise.
    ///
    /// Relaxed, and read a tick late by design: the worst case is one tick at
    /// the wrong period on either side of a transition.
    pub fn control_tick(&self) -> Duration {
        let config = self.config.value();
        if self.overloaded.load(Ordering::Relaxed) {
            config.overloaded_control_interval.0
        } else {
            config.normal_control_interval.0
        }
    }

    /// Record `ru` units consumed by `group` into the sliding-window tracker
    /// and consume tokens from the group's rate limiter.
    pub fn record_ru_consumption(&self, group: &str, ru: u64) {
        // Fast path: a shared shard read and one atomic add, no exclusive lock.
        if let Some(entry) = self.ru_trackers.get(group) {
            entry.record(ru);
            return;
        }
        let entry = self.ru_trackers.entry(group.to_owned()).or_insert_with(|| {
            RuTrackerSlot::new(
                RuTracker::new(RuTracker::now_secs(), self.ru_num_buckets),
                Arc::new(ResourceLimiter::new(
                    group.to_owned(),
                    f64::INFINITY,
                    f64::INFINITY,
                    0,
                    false,
                )),
            )
        });
        // advance() is called under the lock by online_adjust_resource_quota.
        entry.record(ru);
    }

    /// Set by the background worker: true when the budget is at its floor.
    pub fn set_bg_cpu_at_floor(&self, at_floor: bool) {
        self.bg_cpu_at_floor.store(at_floor, Ordering::Relaxed);
    }

    /// Returns true when background CPU is fully throttled (at floor)
    /// and its consumption is within the floor budget.
    pub fn is_bg_cpu_at_floor(&self) -> bool {
        self.bg_cpu_at_floor.load(Ordering::Relaxed)
    }

    fn set_read_pool_cpu_pressure(&self, pressure: f64) {
        self.read_pool_cpu_pressure
            .store(pressure.to_bits(), Ordering::Relaxed);
    }

    /// Whether foreground CPU pressure is engaged, as 1.0 or 0.0.
    pub fn read_pool_cpu_pressure(&self) -> f64 {
        f64::from_bits(self.read_pool_cpu_pressure.load(Ordering::Relaxed))
    }

    /// Quiet-window floor in cores, `None` before there has been one.
    fn quiet_read_pool_floor(&self) -> Option<f64> {
        self.read_pool_cpu_tracker
            .lock()
            .unwrap()
            .quiet_baseline
            .map(|ru| ru / 1_000_000.0)
    }

    fn refresh_quiet_read_pool_floor(&self, quiet: bool, now: u64) {
        self.read_pool_cpu_tracker
            .lock()
            .unwrap()
            .refresh_quiet_baseline(quiet, now);
    }

    /// Records `read_pool_cpu` and returns the live average, both in cores.
    fn record_read_pool_cpu_at(&self, read_pool_cpu: f64, interval_secs: f64, now: u64) -> f64 {
        let mut tracker = self.read_pool_cpu_tracker.lock().unwrap();
        tracker.advance(now);
        if interval_secs > 0.0 {
            let cpu_us = (read_pool_cpu * interval_secs * 1_000_000.0).max(0.0) as u64;
            tracker.record(cpu_us);
        }
        tracker.refresh_cached_historical_rate(self.start_secs, now);
        tracker.cached_historical_rate / 1_000_000.0
    }

    /// `cpu_score` is the common CPU-utilization score (0-100) computed by
    /// [`crate::score::compute_resource_scores`]: the max of process and grpc
    /// normalized utilization.
    pub fn online_adjust_resource_quota(&self, cpu_score: f64) {
        self.online_adjust_resource_quota_at(cpu_score, RuTracker::now_secs());
    }

    /// One tick: measure, decide, then actuate, on one set of measurements.
    fn online_adjust_resource_quota_at(&self, cpu_score: f64, now: u64) {
        self.refresh_cached_config();
        // Three bands: above the threshold is evidence, below leeway clears.
        let threshold = self.config.value().fg_cpu_throttle_threshold;
        let loaded = cpu_score > threshold;
        let cleared = cpu_score < threshold * LEEWAY_FACTOR;
        let quiet = cpu_score < threshold * BASELINE_QUIET_FACTOR;
        // Both loops read this to pick their next period. `loaded` rather than
        // `under_pressure`: the faster tick is wanted while the evidence is
        // still being gathered, which is before background has yielded.
        self.overloaded.store(loaded, Ordering::Relaxed);

        // A group over its average is no problem on an idle node.
        let under_pressure = loaded && self.is_bg_cpu_at_floor();

        self.refresh_trackers(now, loaded, cleared, quiet);
        // Every tick, not just loaded ones: otherwise the gauge reads stale on
        // a healthy node instead of saying what would happen if load arrived.
        metrics::report_effective_noisy_detection(self.config.value().noisy_detection);
        self.evict_idle_trackers();
        // Written, never cleared here; `reset_group_priorities` clears it.
        if under_pressure {
            self.set_noisy_groups(self.select_noisy_groups(cpu_score));
        }

        self.adjust_group_throttling(cpu_score, under_pressure);
        // Publish the same pressure signal for both schedulers. Only the
        // thread autoscaler consumes it, independently of group attribution.
        self.adjust_group_scheduling_at(cpu_score, under_pressure, now);
    }

    /// Brings every tracker up to `now`. Must precede detection.
    fn refresh_trackers(&self, now: u64, loaded: bool, cleared: bool, quiet: bool) {
        let cfg = self.config.value();
        let burst_factor = 1.0 + cfg.baseline_burst_pct / 100.0;
        for entry in &self.ru_trackers {
            let mut guard = entry.lock().unwrap();
            guard.0.advance(now);
            guard.0.refresh_cached_historical_rate(self.start_secs, now);
            // The one place these are sampled, so no double-counting.
            guard.0.refresh_cached_current_rate(now);
            // Recorded whatever the policy: switching to `baseline` at runtime
            // then has history to use instead of waiting a window for it.
            guard.0.refresh_quiet_baseline(quiet, now);
            guard
                .0
                .refresh_engagement_ticks(burst_factor, loaded, cleared);
            let name = guard.1.name();

            metrics::GROUP_RU_HISTORICAL_RATE
                .with_label_values(&[name])
                .set((guard.0.cached_historical_rate / 1_000_000.0) * 100.0);
            metrics::GROUP_RU_CURRENT_RATE
                .with_label_values(&[name])
                .set((guard.0.current_rate() / 1_000_000.0) * 100.0);
            // Same `unwrap_or(0.0)` as the gate used, so the panel agrees.
            metrics::GROUP_RU_BASELINE
                .with_label_values(&[name])
                .set(guard.0.quiet_baseline.unwrap_or(0.0) / 1_000_000.0 * 100.0);
        }
    }

    /// The groups this tick blamed. Read by the actuators.
    fn noisy_groups(&self) -> HashSet<String> {
        self.noisy_groups.read().clone()
    }

    /// The blamed groups, for reporting to clients. An empty result means
    /// nothing is blamed; callers that put this on the wire must keep that
    /// distinct from not reporting at all, since a client can only clear what
    /// it knows on the strength of a positive "nobody" answer.
    ///
    /// Empty unless [`Self::reports_noisy_groups`]. Empty rather than
    /// unreported, so that switching the gates off online clears what clients
    /// already know instead of leaving the groups pinned.
    pub fn noisy_group_names(&self) -> Vec<String> {
        if !self.reports_noisy_groups() || !self.has_noisy_groups() {
            return Vec::new();
        }
        self.noisy_groups.read().iter().cloned().collect()
    }

    /// The flag is stored while the set's write lock is held, with release
    /// ordering: the detection tick and the read pool's reset run on different
    /// threads, and a reader that sees the flag must then find a set that
    /// agrees with it. A stale flag would skip the busy threshold on an
    /// unattributed overload or report nobody noisy while groups are still
    /// held.
    fn set_noisy_groups(&self, groups: HashSet<String>) {
        let mut set = self.noisy_groups.write();
        let empty = groups.is_empty();
        *set = groups;
        self.has_noisy_groups.store(!empty, Ordering::Release);
    }

    /// Ends the episode. Callers must first check nothing is `is_held`.
    fn clear_noisy_groups(&self) {
        let mut set = self.noisy_groups.write();
        set.clear();
        self.has_noisy_groups.store(false, Ordering::Release);
    }

    /// The biggest movers, taken until they cover the overshoot.
    fn select_noisy_groups(&self, cpu_score: f64) -> HashSet<String> {
        let cfg = self.config.value();
        let survey = self.survey_groups(1.0 + cfg.baseline_burst_pct / 100.0, cfg.noisy_detection);
        // Held groups stay named; dropping one would release it.
        let mut noisy = survey.held.clone();

        let overshoot_pct = (cpu_score - cfg.fg_cpu_throttle_threshold).max(0.0);
        let noisy_tenants = survey.take_biggest_movers(survey.total_usage * overshoot_pct / 100.0);

        for tenant in &noisy_tenants {
            noisy.insert(tenant.name.clone());
        }
        noisy
    }

    /// Drops trackers for groups gone quiet, so the map cannot grow forever.
    fn evict_idle_trackers(&self) {
        self.ru_trackers.retain(|name, entry| {
            let inner = entry.get_mut().unwrap();
            if inner.0.is_idle() {
                metrics::deregister_tracker_gauges(name);
                return false;
            }
            true
        });
    }

    /// One pass over the trackers. Candidates come back ranked.
    /// Delegates every policy question to [`candidate_baseline`].
    fn survey_groups(&self, burst_factor: f64, policy: NoisyDetection) -> GroupSurvey {
        let mut survey = GroupSurvey::default();
        for entry in &self.ru_trackers {
            let guard = entry.lock().unwrap();
            let eligible = candidate_baseline(&guard.0, policy, burst_factor);
            let current = guard.0.current_rate();
            let held = is_held(&guard);
            drop(guard);

            if held {
                survey.held.insert(entry.key().clone());
                // Already being reclaimed: counts toward the target.
                survey.relieved += current;
            }
            survey.total_usage += current;
            if let Some(baseline) = eligible {
                survey.candidates.push(Candidate {
                    name: entry.key().clone(),
                    excess: current - baseline,
                    current,
                });
            }
        }
        // Ties break on name: DashMap order would otherwise decide.
        survey.candidates.sort_unstable_by(|a, b| {
            b.excess
                .total_cmp(&a.excess)
                .then_with(|| a.name.cmp(&b.name))
        });
        survey
    }

    /// Per-group CPU throttling: a step per tick while named, to 1 RU/s.
    fn adjust_group_throttling(&self, cpu_score: f64, under_pressure: bool) {
        const MIN_RAMP_UP_EPOCHS: u32 = 2;

        let throttle_threshold = self.config.value().fg_cpu_throttle_threshold;
        let leeway_threshold = throttle_threshold * LEEWAY_FACTOR;

        // Live pressure: the cache outlives the episode and says only whom.
        if under_pressure {
            for name in self.noisy_groups() {
                // Gone if its tracker was evicted since the naming tick.
                let Some(entry) = self.ru_trackers.get(&name) else {
                    continue;
                };
                let mut guard = entry.lock().unwrap();
                let current_limit = guard.1.get_limiter(ResourceType::Cpu).get_rate_limit();
                let base = if current_limit.is_infinite() {
                    guard.0.current_rate()
                } else {
                    current_limit
                };
                // No floor: a named group is cut one step per tick.
                let rate = (base * THROTTLE_DECREASE_FACTOR).max(1.0);
                guard.0.ramp_up_epochs = 0;
                guard.1.get_limiter(ResourceType::Cpu).set_rate_limit(rate);
            }
        }

        // Every group: the unnamed ones need their capacity handed back.
        let recovering = !under_pressure && cpu_score < leeway_threshold;
        let mut still_held = false;
        for entry in &self.ru_trackers {
            let mut guard = entry.lock().unwrap();
            // One step per tick, INFINITY only past 2x the live average.
            let current_limit = guard.1.get_limiter(ResourceType::Cpu).get_rate_limit();
            if recovering && current_limit.is_finite() {
                let hist = guard.0.cached_historical_rate;
                let new_limit = current_limit * THROTTLE_INCREASE_FACTOR;
                // At `hist == 0` this is already true: no special case.
                if new_limit >= 2.0 * hist {
                    guard.0.ramp_up_epochs += 1;
                    if guard.0.ramp_up_epochs >= MIN_RAMP_UP_EPOCHS {
                        guard.0.ramp_up_epochs = 0;
                        guard
                            .1
                            .get_limiter(ResourceType::Cpu)
                            .set_rate_limit(f64::INFINITY);
                    }
                } else {
                    guard.0.ramp_up_epochs = 0;
                    guard
                        .1
                        .get_limiter(ResourceType::Cpu)
                        .set_rate_limit(new_limit);
                }
            }

            still_held |= is_held(&guard);

            let limit = guard.1.get_limiter(ResourceType::Cpu).get_rate_limit();
            let val = if limit.is_finite() {
                (limit / 1_000_000.0) * 100.0
            } else {
                0.0
            };
            metrics::GROUP_QUOTA_LIMIT_VEC
                .with_label_values(&[guard.1.name(), "cpu"])
                .set(val);
        }

        // The throttle's own clock; the read pool's release may never come.
        if !under_pressure && !still_held {
            self.clear_noisy_groups();
        }
    }

    fn adjust_group_scheduling_at(&self, cpu_score: f64, engaged: bool, now: u64) {
        let throttle_threshold = self.config.value().fg_cpu_throttle_threshold;
        let leeway_threshold = throttle_threshold * LEEWAY_FACTOR;

        // Reset without pressure, so a spike cannot pin the pool down.
        self.set_read_pool_cpu_pressure(if engaged { 1.0 } else { 0.0 });

        self.refresh_quiet_read_pool_floor(
            cpu_score < throttle_threshold * BASELINE_QUIET_FACTOR,
            now,
        );

        // Comfortably idle (below leeway) → allow the read pool to scale its
        // thread count back up toward its max on the next tick it checks in.
        self.read_pool_scale_up_allowed
            .store(cpu_score < leeway_threshold, Ordering::Relaxed);
    }

    /// Deprioritizes the named groups. Only sets; see `reset_group_priorities`.
    pub fn deprioritize_over_quota_groups(&self) {
        if !self.config.value().enable_fair_scheduling {
            return;
        }
        // The quota-worker tick decided this; recomputing adds a second clock.
        for name in self.noisy_groups() {
            for controller in self.registry.read().iter() {
                controller.set_group_phase(name.as_bytes(), true);
            }
            if let Some(entry) = self.ru_trackers.get(&name) {
                entry.lock().unwrap().0.set_scheduler_backpressure(true);
            }
        }
    }

    /// Resets every tracked resource group's two-phase priority back to
    /// phase 0 (not over-quota). Called once the unified read pool has
    /// scaled back up to `core_thread_count`, releasing any groups that
    /// [`Self::deprioritize_over_quota_groups`] had deprioritized.
    pub fn reset_group_priorities(&self) {
        for controller in self.registry.read().iter() {
            controller.reset_all_group_phases();
        }
        let mut still_held = false;
        for entry in &self.ru_trackers {
            let mut guard = entry.lock().unwrap();
            guard.0.set_scheduler_backpressure(false);
            still_held |= is_held(&guard);
        }
        // The throttle runs on its own clock, so a still-limited group stays named.
        if !still_held {
            self.clear_noisy_groups();
        }
    }

    // Group-fair opts into pressure feedback by selecting dynamic threads.
    // The legacy switch only couples that feedback to two-phase scheduling
    // for priority pools.
    fn uses_read_pool_pressure(&self) -> bool {
        self.uses_group_fair_scheduler() || self.config.value().enable_fair_scheduling
    }

    /// The read pool's target CPU in cores, or INFINITY once pressure clears.
    pub fn compute_read_pool_target_cpu(&self, read_pool_cpu: f64, interval_secs: f64) -> f64 {
        self.compute_read_pool_target_cpu_at(read_pool_cpu, interval_secs, RuTracker::now_secs())
    }

    fn compute_read_pool_target_cpu_at(
        &self,
        read_pool_cpu: f64,
        interval_secs: f64,
        now: u64,
    ) -> f64 {
        let historical_cpu = self.record_read_pool_cpu_at(read_pool_cpu, interval_secs, now);
        // The normal-interval floor: the live average rises as load is shed.
        let quiet_cpu = self.quiet_read_pool_floor();
        let floor_cpu = quiet_cpu.unwrap_or(0.0).max(MIN_READ_POOL_TARGET_CORES);

        metrics::READ_POOL_CPU_VEC
            .with_label_values(&["historical"])
            .set(historical_cpu * 100.0);
        metrics::READ_POOL_CPU_VEC
            .with_label_values(&["baseline"])
            .set(quiet_cpu.unwrap_or(0.0) * 100.0);
        metrics::READ_POOL_CPU_VEC
            .with_label_values(&["current"])
            .set(read_pool_cpu * 100.0);

        // The floor and metrics above are kept current either way, so
        // re-enabling fair scheduling doesn't start from a stale floor; only
        // the ceiling itself is gated.
        if self.uses_read_pool_pressure() && self.read_pool_cpu_pressure() > 0.0 {
            (read_pool_cpu * THROTTLE_DECREASE_FACTOR).max(floor_cpu)
        } else {
            f64::INFINITY
        }
    }

    /// True when the system was comfortably idle (foreground CPU below the
    /// leeway threshold) on the last `adjust_group_scheduling` tick, i.e. the
    /// unified read pool may scale its thread count up toward its max.
    pub fn read_pool_scale_up_allowed(&self) -> bool {
        !self.uses_read_pool_pressure() || self.read_pool_scale_up_allowed.load(Ordering::Relaxed)
    }

    /// The token-bucket debt delay for `group`, or `None` if not throttled.
    pub fn compute_admission_delay(
        &self,
        resource_limiter: &ResourceLimiter,
        is_read: bool,
    ) -> Option<Duration> {
        let enabled = resource_limiter.is_background()
            || if is_read {
                !self.uses_group_fair_scheduler()
                    && self.config.value().enable_read_admission_control
            } else {
                self.config.value().enable_write_admission_control
            };
        // The legacy controller samples outstanding debt even when the delay
        // is disabled. This maintains its limiter statistics. Group-fair
        // foreground reads bypass that limiter; writes still own its debt.
        if !enabled && self.uses_group_fair_scheduler() {
            return None;
        }
        let delay = resource_limiter.admission_delay(is_read);
        (enabled && !delay.is_zero()).then_some(delay)
    }

    /// Allow, Delay(d) -- caller must release the slot after -- or Reject.
    pub fn admission_decision(
        &self,
        is_read: bool,
        resource_limiter: &ResourceLimiter,
    ) -> AdmissionDecision {
        let group = resource_limiter.name();
        let delay = self
            .compute_admission_delay(resource_limiter, is_read)
            .unwrap_or(std::time::Duration::ZERO);
        if delay.is_zero() {
            return AdmissionDecision::Allow;
        }
        let metric_label = if resource_limiter.is_background() {
            "background"
        } else {
            group
        };
        let max = self.config.value().admission_max_delayed_count;
        let prev = self.delayed_req_count.fetch_add(1, Ordering::Relaxed);
        metrics::ADMISSION_CURRENTLY_DELAYED.set(prev + 1);
        if max > 0 && prev >= max as i64 {
            self.delayed_req_count.fetch_sub(1, Ordering::Relaxed);
            metrics::ADMISSION_CURRENTLY_DELAYED.set(prev);
            crate::metrics::ADMISSION_REJECTED_REQUESTS
                .with_label_values(&[metric_label])
                .inc();
            return AdmissionDecision::Reject;
        }
        crate::metrics::ADMISSION_DELAYED_REQUESTS
            .with_label_values(&[metric_label])
            .inc();
        crate::metrics::ADMISSION_DELAY_DURATION
            .with_label_values(&[metric_label])
            .observe(delay.as_secs_f64());
        AdmissionDecision::Delay(delay)
    }

    /// Release a delay slot acquired by [`admission_decision`] returning
    /// [`AdmissionDecision::Delay`]. Must be called exactly once per `Delay`
    /// decision, whether the request completes normally or is cancelled.
    pub fn release_delay_slot(&self) {
        let prev = self.delayed_req_count.fetch_sub(1, Ordering::Relaxed);
        metrics::ADMISSION_CURRENTLY_DELAYED.set(prev - 1);
    }

    /// Returns an RAII guard that calls [`release_delay_slot`] on drop.
    /// Use this to ensure the slot is released even if the future is
    /// cancelled during the admission-control sleep.
    pub fn delay_slot_guard(self: &Arc<Self>) -> DelaySlotGuard {
        DelaySlotGuard::new(Arc::clone(self))
    }

    /// Returns the per-group admission-control limiter for `group`, creating
    /// the entry if it does not yet exist. Used by `with_resource_limiter`
    /// (measure-only mode) in the read/write pools so `LimitedFuture` can
    /// build token-bucket debt for pre-pool `admission_decision`.
    pub fn get_foreground_group_limiter(&self, group: &str) -> Arc<ResourceLimiter> {
        let now = RuTracker::now_secs();
        self.ru_trackers
            .entry(group.to_owned())
            .or_insert_with(|| {
                RuTrackerSlot::new(
                    RuTracker::new(now, self.ru_num_buckets),
                    Arc::new(ResourceLimiter::new(
                        group.to_owned(),
                        f64::INFINITY,
                        f64::INFINITY,
                        0,
                        false,
                    )),
                )
            })
            .lock()
            .unwrap()
            .1
            .clone()
    }

    /// Returns the appropriate `ResourceLimiter` for `with_resource_limiter`:
    /// - Background tasks → background limiter
    /// - Foreground tasks (any priority) → per-group limiter from `ru_trackers`
    pub fn get_resource_limiter(
        &self,
        rg: &str,
        request_source: &str,
        _override_priority: u64,
    ) -> Option<Arc<ResourceLimiter>> {
        let (limiter, _) = self.get_background_resource_limiter_with_priority(rg, request_source);
        if limiter.is_some() {
            return limiter;
        }
        // Only create a foreground limiter for known groups; unknown or removed
        // groups fall back to "default" to avoid leaking ru_trackers entries.
        Some(self.get_foreground_group_limiter(&self.bounded_group_name(rg)))
    }

    // return a ResourceLimiter for background tasks only.
    // Returns None if request_source does not match a configured background job
    // type.
    pub fn get_background_resource_limiter(
        &self,
        rg: &str,
        request_source: &str,
    ) -> Option<Arc<ResourceLimiter>> {
        if request_source.is_empty() {
            return None;
        }
        self.get_background_resource_limiter_with_priority(rg, request_source)
            .0
    }

    /// Whether `rg` with `request_source` routes to a background limiter.
    pub fn is_background_request(&self, rg: &str, request_source: &str) -> bool {
        if request_source.is_empty() || !self.has_background_groups() {
            return false;
        }
        if let Some(group) = self.get_resource_group(rg)
            && !group.fallback_default
        {
            return group.is_background_source(request_source);
        }
        self.resource_groups
            .get(DEFAULT_RESOURCE_GROUP_NAME)
            .is_some_and(|g| g.is_background_source(request_source))
    }

    fn get_background_resource_limiter_with_priority(
        &self,
        rg: &str,
        request_source: &str,
    ) -> (Option<Arc<ResourceLimiter>>, u32) {
        fail_point!("only_check_source_task_name", |name| {
            assert_eq!(&name.unwrap(), request_source);
            (None, 8)
        });
        let mut group_priority = None;
        if let Some(group) = self.get_resource_group(rg) {
            group_priority = Some(group.group.priority);
            if !group.fallback_default {
                return (
                    group.get_background_resource_limiter(request_source),
                    group.group.priority,
                );
            }
        }

        let default_group = self
            .resource_groups
            .get(DEFAULT_RESOURCE_GROUP_NAME)
            .unwrap();
        (
            default_group.get_background_resource_limiter(request_source),
            group_priority.unwrap_or(default_group.group.priority),
        )
    }

    #[inline]
    pub fn get_priority_resource_limiters(
        &self,
    ) -> &[Arc<ResourceLimiter>; TaskPriority::PRIORITY_COUNT] {
        &self.priority_limiters
    }

    pub fn get_background_limiter(&self) -> Arc<ResourceLimiter> {
        self.bg_limiter.clone()
    }

    pub fn has_background_groups(&self) -> bool {
        self.has_background.load(Ordering::Acquire)
    }
}

pub(crate) struct ResourceGroup {
    pub group: PbResourceGroup,
    pub limiter: Option<Arc<ResourceLimiter>>,
    background_source_types: HashSet<String>,
    // whether to fallback background resource control to `default` group.
    fallback_default: bool,
}

impl ResourceGroup {
    fn new(group: PbResourceGroup, limiter: Option<Arc<ResourceLimiter>>) -> Self {
        let background_source_types =
            HashSet::from_iter(group.get_background_settings().get_job_types().to_owned());
        let fallback_default =
            !group.has_background_settings() && group.name != DEFAULT_RESOURCE_GROUP_NAME;
        Self {
            group,
            limiter,
            background_source_types,
            fallback_default,
        }
    }

    #[cfg(test)]
    pub fn get_ru_quota(&self) -> u64 {
        self.group
            .get_r_u_settings()
            .get_r_u()
            .get_settings()
            .get_fill_rate()
    }

    /// Whether `request_source` routes to this group's background limiter.
    fn is_background_source(&self, request_source: &str) -> bool {
        // Source task name is the last "_"-separated part of request_source.
        self.limiter.is_some() && {
            let source_task_name = request_source.rsplit('_').next().unwrap_or("");
            !source_task_name.is_empty() && self.background_source_types.contains(source_task_name)
        }
    }

    fn get_background_resource_limiter(
        &self,
        request_source: &str,
    ) -> Option<Arc<ResourceLimiter>> {
        if self.is_background_source(request_source) {
            self.limiter.clone()
        } else {
            None
        }
    }
}

pub struct ResourceController {
    is_unified_read_pool: bool,
    // We handle the priority differently between read and write request:
    // 1. the priority factor is calculated based on read/write RU settings.
    // 2. for read request, we increase a constant virtual time delta at each `get_priority` call
    //    because the cost can't be calculated at start, so we only increase a constant delta and
    //    increase the real cost after task is executed; but don't increase it at write because the
    //    cost is known so we just pre-consume it.
    is_read: bool,
    // Track the maximum ru quota used to calculate the factor of each resource group.
    // factor = max_ru_quota / group_ru_quota * 10.0
    // We use mutex here to ensure when we need to change this value and do adjust all resource
    // groups' factors, it can't be changed concurrently.
    // NOTE: because the ru config for "default" group is very large, and it can cause very big
    // group weight, we will not count this value by default.
    max_ru_quota: Mutex<u64>,
    // record consumption of each resource group, name --> resource_group
    resource_consumptions: RwLock<HashMap<Vec<u8>, GroupPriorityTracker>>,
    // the latest min vt, this value is used to init new added group vt
    last_min_vt: AtomicU64,
    // the last time min vt is overflow
    last_rest_vt_time: Cell<Instant>,
    // whether the settings are customized by user
    customized: AtomicBool,
    // Only legacy read controllers participate in two-phase scheduling.
    phase_config: Option<Arc<VersionTrack<Config>>>,
    // Whether any group is in phase 1, so a reset can skip the sweep.
    any_group_deprioritized: AtomicBool,
}

// we are ensure to visit the `last_rest_vt_time` by only 1 thread so it's
// thread safe.
unsafe impl Send for ResourceController {}
unsafe impl Sync for ResourceController {}

impl ResourceController {
    fn new(name: String, is_read: bool, config: Arc<VersionTrack<Config>>) -> Self {
        let legacy_read = is_read && config.value().read_scheduler == ReadScheduler::Legacy;
        Self {
            is_unified_read_pool: name == UNIFIED_READ_POOL_THREAD,
            is_read,
            resource_consumptions: RwLock::new(HashMap::default()),
            last_min_vt: AtomicU64::new(0),
            max_ru_quota: Mutex::new(DEFAULT_MAX_RU_QUOTA),
            last_rest_vt_time: Cell::new(Instant::now_coarse()),
            customized: AtomicBool::new(false),
            phase_config: legacy_read.then_some(config),
            any_group_deprioritized: AtomicBool::new(false),
        }
    }

    pub fn new_for_test(name: String, is_read: bool) -> Self {
        let controller = Self::new(
            name,
            is_read,
            Arc::new(VersionTrack::new(Config::default())),
        );
        // add the "default" resource group.
        controller.add_resource_group(
            DEFAULT_RESOURCE_GROUP_NAME.as_bytes().to_owned(),
            0,
            MEDIUM_PRIORITY,
        );
        controller
    }

    fn calculate_factor(max_quota: u64, quota: u64) -> u64 {
        // we don't adjust the max_quota if it's the "default" group's default
        // value(u32::MAX), so here it is possible that the quota is bigger than
        // the max quota
        if quota == 0 || quota > max_quota {
            1
        } else {
            // we use max_quota / quota as the resource group factor, but because we need to
            // cast the value to integer, so we times it by 10 to ensure the accuracy is
            // enough.
            let max_quota = min(max_quota * 10, MAX_RU_QUOTA);
            (max_quota as f64 / quota as f64).round() as u64
        }
    }

    fn add_resource_group(&self, name: Vec<u8>, mut ru_quota: u64, mut group_priority: u32) {
        if group_priority == 0 {
            // map 0 to medium priority(default priority)
            group_priority = MEDIUM_PRIORITY;
        }
        if ru_quota > MAX_RU_QUOTA {
            ru_quota = MAX_RU_QUOTA;
        }

        let mut max_ru_quota = self.max_ru_quota.lock().unwrap();
        // skip to adjust max ru if it is the "default" group and the ru config eq
        // MAX_RU_QUOTA
        if ru_quota > *max_ru_quota
            && (name != DEFAULT_RESOURCE_GROUP_NAME.as_bytes() || ru_quota < MAX_RU_QUOTA)
        {
            *max_ru_quota = ru_quota;
            // adjust all group weight because the current value is too small.
            self.adjust_all_resource_group_factors(ru_quota);
        }
        let weight = Self::calculate_factor(*max_ru_quota, ru_quota);

        let vt_delta_for_get = if self.is_read {
            DEFAULT_PRIORITY_PER_READ_TASK * weight
        } else {
            0
        };
        let group = GroupPriorityTracker {
            ru_quota,
            group_priority,
            weight,
            virtual_time: AtomicU64::new(self.last_min_vt.load(Ordering::Acquire)),
            vt_delta_for_get,
            // New groups start in phase 0; ResourceGroupManager updates this
            // each second once the RuTracker has enough history.
            is_over_baseline: AtomicBool::new(false),
        };

        // maybe update existed group
        self.resource_consumptions.write().insert(name, group);
        self.check_customized();
    }

    fn check_customized(&self) {
        let groups = self.resource_consumptions.read();
        if groups.len() == 1 && groups.get(DEFAULT_RESOURCE_GROUP_NAME.as_bytes()).is_some() {
            self.customized.store(false, Ordering::Release);
            return;
        }
        self.customized.store(true, Ordering::Release);
    }

    // we calculate the weight of each resource group based on the currently maximum
    // ru quota, if a incoming resource group has a bigger quota, we need to
    // adjust all the existing groups. As we expect this won't happen very
    // often, and iterate 10k entry cost less than 5ms, so the performance is
    // acceptable.
    fn adjust_all_resource_group_factors(&self, max_ru_quota: u64) {
        self.resource_consumptions
            .write()
            .iter_mut()
            .for_each(|(_, tracker)| {
                tracker.weight = Self::calculate_factor(max_ru_quota, tracker.ru_quota);
            });
    }

    fn remove_resource_group(&self, name: &[u8]) {
        // do not remove the default resource group, reset to default setting instead.
        if DEFAULT_RESOURCE_GROUP_NAME.as_bytes() == name {
            self.add_resource_group(
                DEFAULT_RESOURCE_GROUP_NAME.as_bytes().to_owned(),
                0,
                MEDIUM_PRIORITY,
            );
            self.check_customized();
            return;
        }
        self.resource_consumptions.write().remove(name);
        self.check_customized();
    }

    pub fn is_customized(&self) -> bool {
        self.customized.load(Ordering::Acquire)
    }

    #[inline]
    fn resource_group(&self, name: &[u8]) -> MappedRwLockReadGuard<'_, GroupPriorityTracker> {
        let guard = self.resource_consumptions.read();
        RwLockReadGuard::map(guard, |m| {
            if let Some(g) = m.get(name) {
                g
            } else {
                m.get(DEFAULT_RESOURCE_GROUP_NAME.as_bytes()).unwrap()
            }
        })
    }

    pub fn consume(&self, name: &[u8], resource: ResourceConsumeType) {
        self.resource_group(name).consume(resource)
    }

    /// Updates the two-phase `is_over_baseline` flag for a single group.
    /// Called by `ResourceGroupManager::adjust_group_scheduling`.
    pub fn set_group_phase(&self, group: &[u8], over_baseline: bool) {
        let consumptions = self.resource_consumptions.read();
        if let Some(tracker) = consumptions.get(group) {
            tracker
                .is_over_baseline
                .store(over_baseline, Ordering::Relaxed);
            if over_baseline {
                self.any_group_deprioritized.store(true, Ordering::Relaxed);
            }
        }
    }

    /// Clears every group's phase-1 flag, or does nothing if none is set.
    pub fn reset_all_group_phases(&self) {
        if !self.any_group_deprioritized.swap(false, Ordering::Relaxed) {
            return;
        }
        for tracker in self.resource_consumptions.read().values() {
            tracker.is_over_baseline.store(false, Ordering::Relaxed);
        }
    }

    pub fn update_min_virtual_time(&self) {
        let start = Instant::now_coarse();
        let mut min_vt = u64::MAX;
        let mut max_vt = 0;
        self.resource_consumptions
            .read()
            .iter()
            .for_each(|(_, tracker)| {
                let vt = tracker.current_vt();
                min_vt = min(min_vt, vt);
                max_vt = max(max_vt, vt);
            });

        // TODO: use different threshold for different resource type
        // needn't do update if the virtual different is less than 100ms/100KB.
        if min_vt >= max_vt.saturating_sub(100_000) && max_vt < RESET_VT_THRESHOLD {
            return;
        }

        fail_point!("increase_vt_duration_update_min_vt");

        let near_overflow = min_vt > RESET_VT_THRESHOLD;
        self.resource_consumptions
            .read()
            .iter()
            .for_each(|(_, tracker)| {
                let vt = tracker.current_vt();
                // NOTE: this decrease vt is not atomic across all resource groups,
                // but it should be ok as this operation should be extremely rare
                // and the impact is not big.
                if near_overflow {
                    tracker.decrease_vt(RESET_VT_THRESHOLD);
                } else if vt < max_vt {
                    // TODO: is increase by half is a good choice.
                    tracker.increase_vt((max_vt - vt) / 2);
                }
            });
        if near_overflow {
            let end = Instant::now_coarse();
            info!("all resource groups' virtual time are near overflow, do reset";
                "min" => min_vt, "max" => max_vt, "dur" => ?end.duration_since(start),
                "reset_dur" => ?end.duration_since(self.last_rest_vt_time.get()));
            max_vt -= RESET_VT_THRESHOLD;
            self.last_rest_vt_time.set(end);
        }
        // max_vt is actually a little bigger than the current min vt, but we don't
        // need totally accurate here.
        self.last_min_vt.store(max_vt, Ordering::Relaxed);
    }

    pub fn get_priority(&self, name: &[u8], pri: CommandPri) -> u64 {
        let level = Self::command_pri_to_level(pri);
        self.resource_group(name)
            .get_priority(level, None, true, self.is_two_phase_enabled())
    }

    /// Returns the priority for the given task metadata without incrementing
    /// virtual time. Used for pre-spawn eviction comparison.
    pub fn peek_priority_of(&self, metadata: &TaskMetadata<'_>, pri: CommandPri) -> u64 {
        let level = Self::command_pri_to_level(pri);
        let group = self.resource_group(metadata.group_name());
        let override_priority = if metadata.override_priority() == 0 {
            None
        } else {
            Some(metadata.override_priority())
        };
        group.get_priority(level, override_priority, false, self.is_two_phase_enabled())
    }

    /// Returns true when fair two-phase scheduling is active (read controller
    /// with enable_fair_scheduling enabled).
    #[inline]
    fn is_two_phase_enabled(&self) -> bool {
        self.phase_config
            .as_ref()
            .is_some_and(|cfg| cfg.value().enable_fair_scheduling)
    }

    fn command_pri_to_level(pri: CommandPri) -> usize {
        match pri {
            CommandPri::High => 0,
            CommandPri::Normal => 1,
            CommandPri::Low => 2,
        }
    }
}

impl TaskPriorityProvider for ResourceController {
    fn priority_of(&self, extras: &yatp::queue::Extras) -> u64 {
        let metadata = TaskMetadata::from(extras.metadata());
        let two_phase = self.is_two_phase_enabled();
        let p = self.resource_group(metadata.group_name()).get_priority(
            extras.current_level() as usize,
            if metadata.override_priority() == 0 {
                None
            } else {
                Some(metadata.override_priority())
            },
            true,
            two_phase,
        );
        if two_phase
            && is_phase1(p)
            && let Ok(name) = std::str::from_utf8(metadata.group_name())
        {
            TWO_PHASE_THROTTLED_REQUESTS
                .with_label_values(&[name])
                .inc();
        }
        p
    }
}

fn concat_priority_vt(group_priority: u32, vt: u64) -> u64 {
    assert!((1..=16).contains(&group_priority));

    // map group_priority from [1, 16] to [0, 15] to limit it 4 bits and get bitwise
    // negation to replace leading 4 bits of vt. So that the priority is ordered in
    // the descending order by group_priority first, then by vt in ascending order.
    vt | (!((group_priority - 1) as u64) << 60)
}

struct GroupPriorityTracker {
    // the ru setting of this group.
    ru_quota: u64,
    group_priority: u32,
    weight: u64,
    virtual_time: AtomicU64,
    // the constant delta value for each `get_priority` call,
    vt_delta_for_get: u64,
    // Two-phase scheduling: true when this group's current-minute RU rate
    // exceeds its historical baseline (set by ResourceGroupManager each second).
    // Phase 1 tasks are deprioritised relative to phase-0 (within-baseline) tasks.
    is_over_baseline: AtomicBool,
}

impl GroupPriorityTracker {
    /// Task priority at `level`: advances virtual time, phases over-baseline.
    fn get_priority(
        &self,
        level: usize,
        override_priority: Option<u32>,
        advance_vt: bool,
        two_phase: bool,
    ) -> u64 {
        let task_extra_priority = TASK_EXTRA_FACTOR_BY_LEVEL[level] * 1000 * self.weight;
        let priority = override_priority.unwrap_or(self.group_priority);
        let vt_delta = self.vt_delta_for_get;

        let vt = if advance_vt && vt_delta > 0 {
            self.virtual_time.fetch_add(vt_delta, Ordering::Relaxed) + vt_delta
        } else {
            self.virtual_time.load(Ordering::Relaxed) + vt_delta
        } + task_extra_priority;

        if two_phase && self.is_over_baseline.load(Ordering::Relaxed) {
            encode_two_phase_priority(priority, PriorityPhase::OverBaseline, vt)
        } else if two_phase {
            encode_two_phase_priority(priority, PriorityPhase::WithinBaseline, vt)
        } else {
            concat_priority_vt(priority, vt)
        }
    }

    #[inline]
    fn current_vt(&self) -> u64 {
        self.virtual_time.load(Ordering::Relaxed)
    }

    #[inline]
    fn increase_vt(&self, vt_delta: u64) {
        self.virtual_time.fetch_add(vt_delta, Ordering::Relaxed);
    }

    #[inline]
    fn decrease_vt(&self, vt_delta: u64) {
        self.virtual_time.fetch_sub(vt_delta, Ordering::Relaxed);
    }

    // TODO: make it delta type as generic to avoid mixed consume different types.
    #[inline]
    fn consume(&self, resource: ResourceConsumeType) {
        let vt_delta = match resource {
            ResourceConsumeType::CpuTime(dur) => dur.as_micros() as u64,
            ResourceConsumeType::IoBytes(bytes) => bytes,
        } * self.weight;
        self.increase_vt(vt_delta);
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use file_system::IoBytes;
    use yatp::queue::Extras;

    use super::*;
    use crate::{
        resource_limiter::ResourceType::{Cpu, Io},
        score::PEAK_CPU_PCT,
    };

    pub fn new_resource_group_ru(name: String, ru: u64, group_priority: u32) -> PbResourceGroup {
        new_resource_group(name, true, ru, ru, group_priority)
    }

    pub fn new_background_resource_group_ru(
        name: String,
        ru: u64,
        group_priority: u32,
        task_types: Vec<String>,
    ) -> PbResourceGroup {
        let mut rg = new_resource_group(name, true, ru, ru, group_priority);
        rg.mut_background_settings()
            .set_job_types(task_types.into());
        rg
    }

    pub fn new_resource_group(
        name: String,
        is_ru_mode: bool,
        read_tokens: u64,
        write_tokens: u64,
        group_priority: u32,
    ) -> PbResourceGroup {
        use kvproto::resource_manager::{GroupRawResourceSettings, GroupRequestUnitSettings};

        let mut group = PbResourceGroup::new();
        group.set_name(name);
        let mode = if is_ru_mode {
            GroupMode::RuMode
        } else {
            GroupMode::RawMode
        };
        group.set_mode(mode);
        group.set_priority(group_priority);
        if is_ru_mode {
            assert!(read_tokens == write_tokens);
            let mut ru_setting = GroupRequestUnitSettings::new();
            ru_setting
                .mut_r_u()
                .mut_settings()
                .set_fill_rate(read_tokens);
            group.set_r_u_settings(ru_setting);
        } else {
            let mut resource_setting = GroupRawResourceSettings::new();
            resource_setting
                .mut_cpu()
                .mut_settings()
                .set_fill_rate(read_tokens);
            resource_setting
                .mut_io_write()
                .mut_settings()
                .set_fill_rate(write_tokens);
            group.set_raw_resource_settings(resource_setting);
        }
        group
    }

    #[test]
    fn test_noisy_group_names_mirrors_the_set() {
        let mgr = ResourceGroupManager::new(Config {
            enable_fair_scheduling: true,
            ..Default::default()
        });
        assert!(mgr.noisy_group_names().is_empty());

        mgr.set_noisy_groups(HashSet::from(["tenant1".to_owned(), "tenant2".to_owned()]));
        let mut names = mgr.noisy_group_names();
        names.sort();
        assert_eq!(names, vec!["tenant1".to_owned(), "tenant2".to_owned()]);

        // Clearing has to be visible, since this is what tells a client to stop
        // pinning the group.
        mgr.clear_noisy_groups();
        assert!(mgr.noisy_group_names().is_empty());
    }

    // The detection tick sets the group set while the read pool's reset clears
    // it, from different threads. Whatever a reader observes, the flag and the
    // set must agree, or the busy threshold is skipped on an unattributed
    // overload.
    #[test]
    fn test_noisy_flag_agrees_with_set_under_concurrent_set_and_clear() {
        let mgr = Arc::new(ResourceGroupManager::new(Config {
            enable_fair_scheduling: true,
            ..Default::default()
        }));
        let stop = Arc::new(AtomicBool::new(false));

        let setter = {
            let (mgr, stop) = (mgr.clone(), stop.clone());
            std::thread::spawn(move || {
                while !stop.load(Ordering::Relaxed) {
                    mgr.set_noisy_groups(HashSet::from(["tenant1".to_owned()]));
                    mgr.clear_noisy_groups();
                }
            })
        };
        let clearer = {
            let (mgr, stop) = (mgr.clone(), stop.clone());
            std::thread::spawn(move || {
                while !stop.load(Ordering::Relaxed) {
                    mgr.clear_noisy_groups();
                }
            })
        };

        for _ in 0..20_000 {
            // Take the read lock first so the writer cannot slip between the two
            // observations; the invariant is about the pair the writer publishes.
            let set = mgr.noisy_groups.read();
            let flag = mgr.has_noisy_groups();
            assert_eq!(
                flag,
                !set.is_empty(),
                "flag {flag} disagrees with set {set:?}"
            );
        }

        stop.store(true, Ordering::Relaxed);
        setter.join().unwrap();
        clearer.join().unwrap();
    }

    #[test]
    fn test_resource_group() {
        let resource_manager = ResourceGroupManager::default();
        assert_eq!(resource_manager.resource_groups.len(), 1);

        let group1 = new_resource_group_ru("TEST".into(), 100, 0);
        resource_manager.add_resource_group(group1);

        assert!(resource_manager.get_resource_group("test1").is_none());
        let group = resource_manager.get_resource_group("test").unwrap();
        assert_eq!(group.get_ru_quota(), 100);
        drop(group);
        assert_eq!(resource_manager.resource_groups.len(), 2);

        let group1 = new_resource_group_ru("Test".into(), 200, LOW_PRIORITY);
        resource_manager.add_resource_group(group1);
        let group = resource_manager.get_resource_group("test").unwrap();
        assert_eq!(group.get_ru_quota(), 200);
        assert_eq!(group.value().group.get_priority(), 1);
        drop(group);
        assert_eq!(resource_manager.resource_groups.len(), 2);

        let group2 = new_resource_group_ru("test2".into(), 400, 0);
        resource_manager.add_resource_group(group2);
        assert_eq!(resource_manager.resource_groups.len(), 3);

        let resource_ctl = resource_manager.derive_controller("test_read".into(), true);
        assert_eq!(resource_ctl.resource_consumptions.read().len(), 3);

        let group1 = resource_ctl.resource_group(b"test");
        let group2 = resource_ctl.resource_group(b"test2");
        assert_eq!(group1.weight, group2.weight * 2);
        assert_eq!(group1.current_vt(), 0);

        resource_ctl.consume(
            b"test",
            ResourceConsumeType::CpuTime(Duration::from_micros(10000)),
        );
        resource_ctl.consume(
            b"test2",
            ResourceConsumeType::CpuTime(Duration::from_micros(10000)),
        );

        assert_eq!(group1.current_vt(), group1.weight * 10000);
        assert_eq!(group1.current_vt(), group2.current_vt() * 2);

        // test update all group vts
        resource_manager.advance_min_virtual_time();
        let group1_vt = group1.current_vt();
        let group1_weight = group1.weight;
        assert_eq!(group1_vt, group1.weight * 10000);
        assert!(group2.current_vt() >= group1.current_vt() * 3 / 4);
        assert!(resource_ctl.resource_group(b"default").current_vt() >= group1.current_vt() / 2);

        drop(group1);
        drop(group2);

        // test add 1 new resource group
        let new_group = new_resource_group_ru("new_group".into(), 600, HIGH_PRIORITY);
        resource_manager.add_resource_group(new_group);

        assert_eq!(resource_ctl.resource_consumptions.read().len(), 4);
        let group3 = resource_ctl.resource_group("new_group".as_bytes());
        assert!(group1_weight - 10 <= group3.weight * 3 && group3.weight * 3 <= group1_weight + 10);
        assert!(group3.current_vt() >= group1_vt / 2);
        drop(group3);

        // test resource group resource limiter.
        let group1 = resource_manager.get_resource_group("test").unwrap();
        assert!(group1.limiter.is_none());
        assert!(
            resource_manager
                .get_resource_group("default")
                .unwrap()
                .limiter
                .is_none()
        );
        let new_default = new_background_resource_group_ru(
            "default".into(),
            10000,
            MEDIUM_PRIORITY,
            vec!["br".into()],
        );
        resource_manager.add_resource_group(new_default);
        let default_group = resource_manager.get_resource_group("default").unwrap();
        let limiter = default_group.limiter.as_ref().unwrap().clone();
        assert!(limiter.get_limiter(Cpu).get_rate_limit().is_infinite());
        assert!(limiter.get_limiter(Io).get_rate_limit().is_infinite());
        limiter.get_limiter(Cpu).set_rate_limit(100.0);
        limiter.get_limiter(Io).set_rate_limit(200.0);
        drop(group1);
        drop(default_group);

        let new_default = new_background_resource_group_ru(
            "default".into(),
            100,
            LOW_PRIORITY,
            vec!["lightning".into()],
        );
        resource_manager.add_resource_group(new_default);
        let default_group = resource_manager.get_resource_group("default").unwrap();
        assert_eq!(default_group.get_ru_quota(), 100);
        let new_limiter = default_group.limiter.as_ref().unwrap().clone();
        // check rate_limiter is not changed.
        assert_eq!(new_limiter.get_limiter(Cpu).get_rate_limit(), 100.0);
        assert_eq!(new_limiter.get_limiter(Io).get_rate_limit(), 200.0);
        assert_eq!(&*new_limiter as *const _, &*limiter as *const _);
        drop(default_group);

        // remove background setting, quota limiter should be none.
        let new_default = new_resource_group_ru("default".into(), 100, LOW_PRIORITY);
        resource_manager.add_resource_group(new_default);
        assert!(
            resource_manager
                .get_resource_group("default")
                .unwrap()
                .limiter
                .is_none()
        );
    }

    #[test]
    fn test_resource_group_crud() {
        let resource_manager = ResourceGroupManager::default();
        assert_eq!(resource_manager.get_group_count(), 1);

        let group1 = new_resource_group_ru("test1".into(), 100, HIGH_PRIORITY);
        resource_manager.add_resource_group(group1);
        assert_eq!(resource_manager.get_group_count(), 2);

        let group2 = new_resource_group_ru("test2".into(), 200, LOW_PRIORITY);
        resource_manager.add_resource_group(group2);
        assert_eq!(resource_manager.get_group_count(), 3);

        let group1 = new_resource_group_ru("test1".into(), 150, HIGH_PRIORITY);
        resource_manager.add_resource_group(group1.clone());
        assert_eq!(resource_manager.get_group_count(), 3);
        assert_eq!(
            resource_manager.get_resource_group("test1").unwrap().group,
            group1
        );

        resource_manager.remove_resource_group("test2");
        assert!(resource_manager.get_resource_group("test2").is_none());
        assert_eq!(resource_manager.get_group_count(), 2);

        resource_manager.remove_resource_group("test2");
        assert_eq!(resource_manager.get_group_count(), 2);
    }

    #[test]
    fn test_read_pool_remote_penalty() {
        use std::sync::mpsc;

        use tikv_util::yatp_pool::{
            DefaultTicker, YatpPoolBuilder,
            fair_queue::{
                DEFAULT_MLFQ_ADVANCE_LEVEL0_PERCENT, DEFAULT_MLFQ_LEVEL0_PERCENT,
                DEFAULT_MLFQ_MAX_CONSECUTIVE_ADVANCES, FairQueueConfig,
            },
        };
        use yatp::{queue::TaskQueue, task::future::TaskCell};

        let manager = Arc::new(ResourceGroupManager::new(Config {
            read_scheduler: ReadScheduler::GroupFair,
            ..Config::default()
        }));
        for group in ["default", "tenant"] {
            manager.add_resource_group(new_resource_group_ru(group.to_owned(), 100, LOW_PRIORITY));
        }
        let write = manager.derive_controller("write".to_owned(), false);

        let set_enabled = |enabled: bool| {
            manager
                .get_config()
                .update::<_, _, ()>(|cfg| {
                    cfg.enable_read_pool_remote_penalty = enabled;
                    Ok(())
                })
                .unwrap();
            manager.refresh_cached_config();
        };
        let charge = |name: &str, cpu_ms: f64, bytes: f64| {
            let mut ctx = ResourceControlContext::default();
            ctx.set_resource_group_name(name.to_owned());
            ctx.mut_penalty().total_cpu_time_ms = cpu_ms;
            ctx.mut_penalty().write_bytes = bytes;
            manager.consume_penalty(&ctx, "");
        };
        let first_dispatched = |before_dispatch: &dyn Fn(&FairQueue)| {
            let queue = manager
                .new_fair_queue(FairQueueConfig {
                    max_tasks: 8,
                    max_tasks_per_group: 8,
                    cpu_cores: 1.0,
                    cpu_ratio: Some(1.0),
                    cpu_refill_interval: Duration::from_millis(1),
                    slice_precharge: Duration::from_micros(50),
                    max_idle_service_lag: Duration::from_secs(1),
                    idle_service_lag_half_life: Duration::from_secs(2),
                    mlfq_policy: Default::default(),
                    mlfq_level0_percent: DEFAULT_MLFQ_LEVEL0_PERCENT,
                    mlfq_advance_window: Duration::ZERO,
                    mlfq_advance_level0_percent: DEFAULT_MLFQ_ADVANCE_LEVEL0_PERCENT,
                    mlfq_max_consecutive_advances: DEFAULT_MLFQ_MAX_CONSECUTIVE_ADVANCES,
                })
                .unwrap();
            let (tx, rx) = mpsc::channel();
            for group in ["default", "tenant"] {
                let mut ctx = ResourceControlContext::default();
                ctx.set_resource_group_name(group.to_owned());
                let mut extras = Extras::multilevel_default();
                extras.set_metadata(TaskMetadata::from_ctx(&ctx).to_vec());
                let tx = tx.clone();
                queue.push(TaskCell::new(
                    async move { tx.send(group).unwrap() },
                    extras,
                ));
            }
            before_dispatch(&queue);
            // Start the sole worker after charging, so both RGs are runnable
            // at its first dispatch. At equal VT the default RG's ID wins.
            let pool = YatpPoolBuilder::new(DefaultTicker::default())
                .name_prefix("remote-penalty-test")
                .thread_count(1, 1, 1)
                .build_fair_pool(queue);
            let first = rx.recv_timeout(Duration::from_secs(5)).unwrap();
            pool.shutdown();
            first
        };
        assert_eq!(
            first_dispatched(&|_| charge("default", 0.0009, 0.9)),
            "default"
        );
        assert_eq!(
            first_dispatched(&|_| charge("default", 0.001, 0.0)),
            "tenant"
        );
        // The master's wire lookup is case sensitive. Unknown names charge
        // default, even when a lowercase version of the RG exists.
        assert_eq!(first_dispatched(&|_| charge("TENANT", 0.0, 1.0)), "tenant");

        // Both costs exceed one slice. At equal weights the 1,200 us charge
        // must win over 1,500 us CPU plus 200 write bytes.
        assert_eq!(
            first_dispatched(&|_| {
                charge("default", 1.5, 200.0);
                charge("tenant", 1.2, 0.0);
            }),
            "tenant"
        );

        // As in legacy, toggling the gate leaves previously charged VT intact.
        assert_eq!(
            first_dispatched(&|_| {
                charge("default", 1.0, 0.0);
                set_enabled(false);
                charge("tenant", 2.0, 0.0);
                set_enabled(true);
            }),
            "tenant"
        );
        set_enabled(false);
        let old_write_vt = write.resource_group(b"default").current_vt();
        assert_eq!(
            first_dispatched(&|queue| {
                charge("default", 0.002, 3.0);
                // Simulate an RPC that saw the old flag before registration.
                let default = manager.fair_read_groups.as_ref().unwrap().group("default");
                queue.charge_remote_penalty(&default, Duration::from_millis(1));
            }),
            "default"
        );
        let tracker = write.resource_group(b"default");
        assert_eq!(tracker.current_vt() - old_write_vt, 5 * tracker.weight);
        drop(tracker);

        // A queue constructed with the gate off accepts fresh charges on
        // the next refresh without disturbing either queued task.
        assert_eq!(
            first_dispatched(&|_| {
                set_enabled(true);
                charge("default", 1.0, 0.0);
            }),
            "tenant"
        );
    }

    #[test]
    fn test_read_group_policy_preserves_identity_until_deleted() {
        let manager = ResourceGroupManager::new(Config {
            read_scheduler: ReadScheduler::GroupFair,
            ..Config::default()
        });
        manager.add_resource_group(new_resource_group_ru("Tenant".into(), 100, LOW_PRIORITY));
        let groups = manager.fair_read_groups.as_ref().unwrap();
        let policy = groups.group("tenant");
        assert_eq!(policy.name(), "tenant");
        assert_eq!(policy.weight(), 100);
        assert_eq!(policy.priority(), LOW_PRIORITY);
        assert!(Arc::ptr_eq(&policy, &groups.group("TENANT")));

        // A reload and a real quota/priority update both keep scheduler state
        // attached to the same identity.
        manager.add_resource_group(new_resource_group_ru("tenant".into(), 100, LOW_PRIORITY));
        assert!(Arc::ptr_eq(&policy, &groups.group("tenant")));
        manager.add_resource_group(new_resource_group_ru("tenant".into(), 400, HIGH_PRIORITY));
        assert!(Arc::ptr_eq(&policy, &groups.group("tenant")));
        assert_eq!(policy.weight(), 400);
        assert_eq!(policy.priority(), HIGH_PRIORITY);

        manager.remove_resource_group("tenant");
        assert!(policy.is_retired());
        assert!(Arc::ptr_eq(
            &groups.group("tenant"),
            &groups.group("default")
        ));
        manager.add_resource_group(new_resource_group_ru("tenant".into(), 200, 0));
        let recreated = groups.group("tenant");
        assert_ne!(policy.id(), recreated.id());
        assert!(!recreated.is_retired());
        assert_eq!(recreated.priority(), MEDIUM_PRIORITY);
    }

    #[test]
    fn test_read_group_policy_special_weights_do_not_rescale_finite_groups() {
        let manager = ResourceGroupManager::new(Config {
            read_scheduler: ReadScheduler::GroupFair,
            ..Config::default()
        });
        let groups = manager.fair_read_groups.as_ref().unwrap();
        let default = groups.group("default");
        assert_eq!(default.weight(), DEFAULT_MAX_RU_QUOTA * 10);
        manager.add_resource_group(new_resource_group_ru("unlimited".into(), 0, 0));
        let unlimited = groups.group("unlimited");
        manager.add_resource_group(new_resource_group_ru("small".into(), 10, 0));
        let small = groups.group("small");
        manager.add_resource_group(new_resource_group_ru("large".into(), 50_000, 0));
        assert_eq!(default.weight(), 500_000);
        assert_eq!(unlimited.weight(), 500_000);
        assert_eq!(small.weight(), 10);

        manager.remove_resource_group("large");
        assert_eq!(default.weight(), DEFAULT_MAX_RU_QUOTA * 10);
        assert_eq!(unlimited.weight(), DEFAULT_MAX_RU_QUOTA * 10);
        assert_eq!(small.weight(), 10);

        // An explicitly finite default quota is an ordinary weight. Raw-mode
        // read policies use CPU quota rather than the write-IO quota.
        manager.add_resource_group(new_resource_group_ru("default".into(), 100, 0));
        manager.add_resource_group(new_resource_group("raw".into(), false, 20, 90_000, 0));
        assert_eq!(default.weight(), 100);
        assert_eq!(groups.group("raw").weight(), 20);
        manager.add_resource_group(new_resource_group_ru("maximum".into(), u64::MAX, 0));
        assert_eq!(groups.group("maximum").weight(), MAX_RU_QUOTA);
        assert_eq!(unlimited.weight(), MAX_RU_QUOTA);
        assert_eq!(small.weight(), 10);
    }

    #[test]
    fn test_read_group_policy_retain_and_default_fallback() {
        let manager = ResourceGroupManager::new(Config {
            read_scheduler: ReadScheduler::GroupFair,
            ..Config::default()
        });
        let groups = manager.fair_read_groups.as_ref().unwrap();
        let default = groups.group("default");
        manager.add_resource_group(new_resource_group_ru("kept".into(), 100, 0));
        manager.add_resource_group(new_resource_group_ru("removed".into(), 200, 0));
        let kept = groups.group("kept");
        let removed = groups.group("removed");
        manager.retain(|name, _| name == "kept");
        assert!(removed.is_retired());
        assert!(!kept.is_retired());
        assert!(Arc::ptr_eq(&default, &groups.group("missing")));
        assert!(Arc::ptr_eq(&kept, &groups.group("kept")));

        manager.add_resource_group(new_resource_group_ru("default".into(), 10, LOW_PRIORITY));
        manager.remove_resource_group("default");
        assert!(Arc::ptr_eq(&default, &groups.group("default")));
        assert!(!default.is_retired());
        assert_eq!(default.priority(), MEDIUM_PRIORITY);
        assert_eq!(default.weight(), DEFAULT_MAX_RU_QUOTA * 10);
        assert_eq!(manager.get_group_count(), 2);
    }

    #[test]
    fn test_resource_group_priority() {
        let resource_manager = ResourceGroupManager::default();
        let group1 = new_resource_group_ru("test1".into(), 200, LOW_PRIORITY);
        resource_manager.add_resource_group(group1);
        let group2 = new_resource_group_ru("test2".into(), 400, 0);
        resource_manager.add_resource_group(group2);
        assert_eq!(resource_manager.resource_groups.len(), 3);

        let resource_ctl = resource_manager.derive_controller("test".into(), true);

        let group1 = resource_ctl.resource_group("test1".as_bytes());
        let group2 = resource_ctl.resource_group("test2".as_bytes());
        assert_eq!(group1.weight, group2.weight * 2);
        assert_eq!(group1.current_vt(), 0);

        let mut extras1 = Extras::single_level();
        extras1.set_metadata(
            TaskMetadata::from_ctx(&ResourceControlContext {
                resource_group_name: "test1".to_string(),
                override_priority: 0,
                ..Default::default()
            })
            .to_vec(),
        );
        assert_eq!(
            resource_ctl.priority_of(&extras1),
            concat_priority_vt(LOW_PRIORITY, group1.weight * 50)
        );
        assert_eq!(group1.current_vt(), group1.weight * 50);

        let mut extras2 = Extras::single_level();
        extras2.set_metadata(
            TaskMetadata::from_ctx(&ResourceControlContext {
                resource_group_name: "test2".to_string(),
                override_priority: 0,
                ..Default::default()
            })
            .to_vec(),
        );
        assert_eq!(
            resource_ctl.priority_of(&extras2),
            concat_priority_vt(MEDIUM_PRIORITY, group2.weight * 50)
        );
        assert_eq!(group2.current_vt(), group2.weight * 50);

        // test override priority
        let mut extras2_override = Extras::single_level();
        extras2_override.set_metadata(
            TaskMetadata::from_ctx(&ResourceControlContext {
                resource_group_name: "test2".to_string(),
                override_priority: LOW_PRIORITY as u64,
                ..Default::default()
            })
            .to_vec(),
        );
        assert_eq!(
            resource_ctl.priority_of(&extras2_override),
            concat_priority_vt(LOW_PRIORITY, group2.weight * 100)
        );
        assert_eq!(group2.current_vt(), group2.weight * 100);

        let mut extras3 = Extras::single_level();
        extras3.set_metadata(
            TaskMetadata::from_ctx(&ResourceControlContext {
                resource_group_name: "unknown_group".to_string(),
                override_priority: 0,
                ..Default::default()
            })
            .to_vec(),
        );
        assert_eq!(
            resource_ctl.priority_of(&extras3),
            concat_priority_vt(MEDIUM_PRIORITY, 50)
        );
        assert_eq!(
            resource_ctl
                .resource_group("default".as_bytes())
                .current_vt(),
            50
        );
    }

    #[test]
    fn test_reset_resource_group_vt() {
        let resource_manager = ResourceGroupManager::default();
        let resource_ctl = resource_manager.derive_controller("test_write".into(), false);

        let group1 = new_resource_group_ru("g1".into(), i32::MAX as u64, 1);
        resource_manager.add_resource_group(group1);
        let group2 = new_resource_group_ru("g2".into(), 1, 16);
        resource_manager.add_resource_group(group2);

        let g1 = resource_ctl.resource_group(b"g1");
        let g2 = resource_ctl.resource_group(b"g2");
        let threshold = 1 << 59;
        let mut last_g2_vt = 0;
        for i in 0..8 {
            resource_ctl.consume(b"g2", ResourceConsumeType::IoBytes(1 << 25));
            resource_manager.advance_min_virtual_time();
            if i < 7 {
                assert!(g2.current_vt() < threshold);
            }
            // after 8 round, g1's vt still under the threshold and is still increasing.
            assert!(g1.current_vt() < threshold && g1.current_vt() > last_g2_vt);
            last_g2_vt = g2.current_vt();
        }

        resource_ctl.consume(b"g2", ResourceConsumeType::IoBytes(1 << 25));
        resource_manager.advance_min_virtual_time();
        assert!(g1.current_vt() > threshold);

        // adjust again, the virtual time of each group should decrease
        resource_manager.advance_min_virtual_time();
        let g1_vt = g1.current_vt();
        let g2_vt = g2.current_vt();
        assert!(g2_vt < threshold / 2);
        assert!(g1_vt < threshold / 2 && g1_vt < g2_vt);
        assert_eq!(resource_ctl.last_min_vt.load(Ordering::Relaxed), g2_vt);
    }

    #[test]
    fn test_adjust_resource_group_weight() {
        let resource_manager = ResourceGroupManager::default();
        let resource_ctl = resource_manager.derive_controller("test_read".into(), true);
        let resource_ctl_write = resource_manager.derive_controller("test_write".into(), false);
        assert_eq!(resource_ctl.is_customized(), false);
        assert_eq!(resource_ctl_write.is_customized(), false);
        let group1 = new_resource_group_ru("test1".into(), 5000, 0);
        resource_manager.add_resource_group(group1);
        assert_eq!(resource_ctl.resource_group(b"test1").weight, 20);
        assert_eq!(resource_ctl_write.resource_group(b"test1").weight, 20);
        assert_eq!(resource_ctl.is_customized(), true);
        assert_eq!(resource_ctl_write.is_customized(), true);

        // add a resource group with big ru
        let group1 = new_resource_group_ru("test2".into(), 50000, 0);
        resource_manager.add_resource_group(group1);
        assert_eq!(*resource_ctl.max_ru_quota.lock().unwrap(), 50000);
        assert_eq!(resource_ctl.resource_group(b"test1").weight, 100);
        assert_eq!(resource_ctl.resource_group(b"test2").weight, 10);
        // resource_ctl_write should be unchanged.
        assert_eq!(*resource_ctl_write.max_ru_quota.lock().unwrap(), 50000);
        assert_eq!(resource_ctl_write.resource_group(b"test1").weight, 100);
        assert_eq!(resource_ctl_write.resource_group(b"test2").weight, 10);

        // add the default "default" group, the ru weight should not change.
        // add a resource group with big ru
        let group = new_resource_group_ru("default".into(), u32::MAX as u64, 0);
        resource_manager.add_resource_group(group);
        assert_eq!(resource_ctl_write.resource_group(b"test1").weight, 100);
        assert_eq!(resource_ctl_write.resource_group(b"default").weight, 1);

        // change the default group to another value, it can impact the ru then.
        let group = new_resource_group_ru("default".into(), 100000, 0);
        resource_manager.add_resource_group(group);
        assert_eq!(resource_ctl_write.resource_group(b"test1").weight, 200);
        assert_eq!(resource_ctl_write.resource_group(b"default").weight, 10);
    }

    #[test]
    fn test_background_settings_do_not_customize_resource_controller() {
        let resource_manager = ResourceGroupManager::default();
        let resource_ctl = resource_manager.derive_controller("test_write".into(), false);

        let default_group = new_background_resource_group_ru(
            DEFAULT_RESOURCE_GROUP_NAME.into(),
            MAX_RU_QUOTA,
            MEDIUM_PRIORITY,
            vec!["br".into()],
        );
        resource_manager.add_resource_group(default_group);

        assert!(!resource_ctl.is_customized());

        let group = new_resource_group_ru("test".into(), 5000, MEDIUM_PRIORITY);
        resource_manager.add_resource_group(group);
        assert!(resource_ctl.is_customized());

        resource_manager.remove_resource_group("test");
        assert!(!resource_ctl.is_customized());
    }

    #[cfg(feature = "failpoints")]
    #[test]
    fn test_reset_resource_group_vt_overflow() {
        use rand::{RngCore, thread_rng};
        let resource_manager = ResourceGroupManager::default();
        let resource_ctl = resource_manager.derive_controller("test_write".into(), false);
        let mut rng = thread_rng();

        let mut min_delta = u64::MAX;
        let mut max_delta = 0;
        for i in 0..10 {
            let name = format!("g{}", i);
            let g = new_resource_group_ru(name.clone(), 100, 1);
            resource_manager.add_resource_group(g);
            let delta = rng.next_u64() % 10000 + 1;
            min_delta = delta.min(min_delta);
            max_delta = delta.max(max_delta);
            resource_ctl
                .resource_group(name.as_bytes())
                .increase_vt(RESET_VT_THRESHOLD + delta);
        }
        resource_ctl
            .resource_group(b"default")
            .increase_vt(RESET_VT_THRESHOLD + 1);

        let old_max_vt = resource_ctl
            .resource_consumptions
            .read()
            .iter()
            .fold(0, |v, (_, g)| v.max(g.current_vt()));
        let resource_ctl_cloned = resource_ctl.clone();
        fail::cfg_callback("increase_vt_duration_update_min_vt", move || {
            resource_ctl_cloned
                .resource_consumptions
                .read()
                .iter()
                .enumerate()
                .for_each(|(i, (_, tracker))| {
                    if i % 2 == 0 {
                        tracker.increase_vt(max_delta - min_delta);
                    }
                });
        })
        .unwrap();
        resource_ctl.update_min_virtual_time();
        fail::remove("increase_vt_duration_update_min_vt");

        let new_max_vt = resource_ctl
            .resource_consumptions
            .read()
            .iter()
            .fold(0, |v, (_, g)| v.max(g.current_vt()));
        // check all vt has decreased by RESET_VT_THRESHOLD.
        assert!(new_max_vt < max_delta * 2);
        // check fail-point takes effect, the `new_max_vt` has increased.
        assert!(old_max_vt - RESET_VT_THRESHOLD < new_max_vt);
    }

    #[test]
    fn test_retain_resource_groups() {
        let resource_manager = ResourceGroupManager::default();
        let resource_ctl = resource_manager.derive_controller("test_read".into(), true);
        let resource_ctl_write = resource_manager.derive_controller("test_write".into(), false);

        for i in 0..5 {
            let group1 = new_resource_group_ru(format!("test{}", i), 100, 0);
            resource_manager.add_resource_group(group1);
            // add a resource group with big ru
            let group1 = new_resource_group_ru(format!("group{}", i), 100, 0);
            resource_manager.add_resource_group(group1);
        }
        // consume for default group
        resource_ctl.consume(
            b"default",
            ResourceConsumeType::CpuTime(Duration::from_micros(10000)),
        );
        resource_ctl_write.consume(b"default", ResourceConsumeType::IoBytes(10000));

        // 10 + 1(default)
        assert_eq!(resource_manager.get_all_resource_groups().len(), 11);
        assert_eq!(resource_ctl.resource_consumptions.read().len(), 11);
        assert_eq!(resource_ctl_write.resource_consumptions.read().len(), 11);

        resource_manager.retain(|k, _v| k.starts_with("test"));
        assert_eq!(resource_manager.get_all_resource_groups().len(), 6);
        assert_eq!(resource_ctl.resource_consumptions.read().len(), 6);
        assert_eq!(resource_ctl_write.resource_consumptions.read().len(), 6);
        assert!(resource_manager.get_resource_group("group1").is_none());
        // should use the virtual time of default group for non-exist group
        assert_ne!(resource_ctl.resource_group(b"group2").current_vt(), 0);
        assert_ne!(resource_ctl_write.resource_group(b"group2").current_vt(), 0);
    }

    #[test]
    fn test_concat_priority_vt() {
        let v1 = concat_priority_vt(MEDIUM_PRIORITY, 1000);
        let v2 = concat_priority_vt(MEDIUM_PRIORITY, 1111);
        assert!(v1 < v2);

        let v3 = concat_priority_vt(LOW_PRIORITY, 1000);
        assert!(v1 < v3);

        let v4 = concat_priority_vt(MEDIUM_PRIORITY, 1111);
        assert_eq!(v2, v4);

        let v5 = concat_priority_vt(HIGH_PRIORITY, 10);
        assert!(v5 < v1);
    }

    #[test]
    fn test_encode_two_phase_priority_ordering() {
        // Phase 0 (reservation) must sort before phase 1 (weight) for the
        // same group_priority and a larger tag value.
        let phase0 =
            encode_two_phase_priority(MEDIUM_PRIORITY, PriorityPhase::WithinBaseline, 9999);
        let phase1 = encode_two_phase_priority(MEDIUM_PRIORITY, PriorityPhase::OverBaseline, 1);
        assert!(
            phase0 < phase1,
            "phase 0 must be higher priority than phase 1"
        );

        // Within phase 0, lower tag = higher priority.
        let p0_low = encode_two_phase_priority(MEDIUM_PRIORITY, PriorityPhase::WithinBaseline, 100);
        let p0_high =
            encode_two_phase_priority(MEDIUM_PRIORITY, PriorityPhase::WithinBaseline, 200);
        assert!(p0_low < p0_high);

        // group_priority still dominates across phases.
        let high_phase1 =
            encode_two_phase_priority(HIGH_PRIORITY, PriorityPhase::OverBaseline, u64::MAX >> 8);
        let low_phase0 = encode_two_phase_priority(LOW_PRIORITY, PriorityPhase::WithinBaseline, 0);
        assert!(high_phase1 < low_phase0);
    }

    // Inserts a tracker at `current` RU/s with cached baseline `hist`.
    fn seed_tracker(mgr: &ResourceGroupManager, name: &str, hist: f64, current: f64, t0: u64) {
        let e = mgr.ru_trackers.entry(name.to_owned()).or_insert_with(|| {
            RuTrackerSlot::new(
                RuTracker::new(t0 - RU_BUCKET_SECS, 30),
                Arc::new(ResourceLimiter::new(
                    name.into(),
                    f64::INFINITY,
                    f64::INFINITY,
                    0,
                    false,
                )),
            )
        });
        let mut tr = e.lock().unwrap();
        // Recorded so the tracker is not idle; the rates are then stated.
        tr.0.record_at(
            (current * RU_BUCKET_SECS as f64) as u64,
            t0 - RU_BUCKET_SECS,
        );
        tr.0.advance(t0);
        tr.0.cached_historical_rate = hist;
        tr.0.cached_current_rate = current;
        // A group that has been running has had quiet ticks to sample.
        tr.0.quiet_baseline = Some(hist);
        // Already at `current`, so over its target long enough to blame.
        tr.0.over_baseline_ticks = MIN_ENGAGE_TICKS;
        tr.0.active_ticks = MIN_ENGAGE_TICKS;
        assert!((tr.0.current_rate() - current).abs() < 1.0);
    }

    /// States the rate a tick would have sampled for `name`.
    fn set_sampled_rate(mgr: &ResourceGroupManager, name: &str, rate: f64) {
        mgr.ru_trackers
            .get(name)
            .unwrap()
            .lock()
            .unwrap()
            .0
            .cached_current_rate = rate;
    }

    /// Records `ru` into the open bucket: raises the rate, not the baseline.
    fn stage_open_bucket(mgr: &ResourceGroupManager, name: &str, ru: u64) {
        let entry = mgr.ru_trackers.get(name).unwrap();
        let guard = entry.lock().unwrap();
        guard.0.record(ru);
    }

    /// One tick with the rates stated rather than measured.
    fn tick(mgr: &ResourceGroupManager, cpu_score: f64) {
        let cfg = mgr.get_config().value();
        let loaded = cpu_score > cfg.fg_cpu_throttle_threshold;
        let cleared = cpu_score < cfg.fg_cpu_throttle_threshold * LEEWAY_FACTOR;
        let under_pressure = loaded && mgr.is_bg_cpu_at_floor();
        let burst_factor = 1.0 + cfg.baseline_burst_pct / 100.0;
        for entry in &mgr.ru_trackers {
            let mut guard = entry.lock().unwrap();
            guard
                .0
                .refresh_engagement_ticks(burst_factor, loaded, cleared);
        }
        if under_pressure {
            mgr.set_noisy_groups(mgr.select_noisy_groups(cpu_score));
        }
        mgr.adjust_group_throttling(cpu_score, under_pressure);
    }

    /// States the pool's sampled quiet floor, in cores.
    fn set_quiet_read_pool_floor(mgr: &ResourceGroupManager, cores: f64) {
        mgr.read_pool_cpu_tracker.lock().unwrap().quiet_baseline = Some(cores * 1_000_000.0);
    }

    fn limit_of(mgr: &ResourceGroupManager, name: &str) -> f64 {
        mgr.ru_trackers
            .get(name)
            .unwrap()
            .lock()
            .unwrap()
            .1
            .get_limiter(ResourceType::Cpu)
            .get_rate_limit()
    }

    fn set_baseline(mgr: &ResourceGroupManager, name: &str, hist: f64) {
        mgr.ru_trackers
            .get(name)
            .unwrap()
            .lock()
            .unwrap()
            .0
            .cached_historical_rate = hist;
    }

    /// Runs detection and stores the verdict, without the tracker refresh.
    fn stage_noisy(mgr: &ResourceGroupManager) {
        mgr.set_noisy_groups(mgr.select_noisy_groups(PEAK_CPU_PCT));
    }

    /// Marks `name` as over its target long enough to be blamed.
    fn mark_sustained(mgr: &ResourceGroupManager, name: &str) {
        mgr.ru_trackers
            .get(name)
            .unwrap()
            .lock()
            .unwrap()
            .0
            .over_baseline_ticks = MIN_ENGAGE_TICKS;
    }

    /// Ticks the manager until the per-group counter has been satisfied.
    fn tick_until_engaged(mgr: &ResourceGroupManager, cpu_score: f64) {
        for _ in 0..MIN_ENGAGE_TICKS {
            mgr.online_adjust_resource_quota(cpu_score);
        }
    }

    fn baseline_of(mgr: &ResourceGroupManager, name: &str) -> Option<f64> {
        mgr.ru_trackers
            .get(name)
            .unwrap()
            .lock()
            .unwrap()
            .0
            .quiet_baseline
    }

    /// Undoes the baseline `seed_tracker` grants: a group the node has never
    /// seen a quiet window for.
    fn clear_baseline(mgr: &ResourceGroupManager, name: &str) {
        mgr.ru_trackers
            .get(name)
            .unwrap()
            .lock()
            .unwrap()
            .0
            .quiet_baseline = None;
    }

    fn set_backpressure(mgr: &ResourceGroupManager, name: &str, throttle: bool, scheduler: bool) {
        let e = mgr.ru_trackers.get(name).unwrap();
        let mut tr = e.lock().unwrap();
        // A finite CPU rate limit is what being throttled means.
        tr.1.get_limiter(ResourceType::Cpu)
            .set_rate_limit(if throttle { 1_000_000.0 } else { f64::INFINITY });
        tr.0.set_scheduler_backpressure(scheduler);
    }

    // seed_tracker builds a 30-bucket tracker, so one window is 15 minutes.
    const TEST_WINDOW_SECS: u64 = 30 * RU_BUCKET_SECS;

    #[test]
    fn test_held_load_counts_toward_the_target_instead_of_inflating_it() {
        // tikv-50 19:56:30: uds_006 set the target but was not a candidate.
        let mgr = ResourceGroupManager::new(Config::default());
        let t0 = RuTracker::now_secs();
        seed_tracker(&mgr, "uds_006", 783.0, 464.0, t0);
        seed_tracker(&mgr, "default", 25.6, 50.8, t0);
        seed_tracker(&mgr, "uds_000", 0.1, 0.9, t0);
        seed_tracker(&mgr, "uds_008", 0.0, 0.3, t0);
        // uds_006 is the group already under backpressure.
        set_backpressure(&mgr, "uds_006", true, true);

        let selected = mgr.select_noisy_groups(PEAK_CPU_PCT);
        assert!(
            selected.contains("uds_006") && selected.len() == 1,
            "only the group already held is named: the load it is giving back \
             covers the target, so nothing new is taken: {selected:?}"
        );
    }

    #[test]
    fn test_held_group_still_over_its_gate_covers_the_target() {
        // tikv-24-1b 16:12: uds_006 burst over its gate, leaving relieved.
        let mgr = ResourceGroupManager::new(Config::default());
        let t0 = RuTracker::now_secs();
        seed_tracker(&mgr, "uds_006", 239.8, 294.3, t0);
        seed_tracker(&mgr, "default", 25.4, 118.2, t0);
        set_backpressure(&mgr, "uds_006", true, true);

        let selected = mgr.select_noisy_groups(PEAK_CPU_PCT);
        assert!(
            selected.contains("uds_006") && selected.len() == 1,
            "the held group covers the target whether or not it is still over \
             its gate, so default is not taken with it: {selected:?}"
        );
    }

    #[test]
    fn test_the_target_tracks_how_far_over_the_threshold_the_tick_is() {
        // Five comparable peers and 450 of usage against the 70 threshold.
        let mgr = ResourceGroupManager::new(Config::default());
        let t0 = RuTracker::now_secs();
        for (name, current) in [
            ("a", 100.0),
            ("b", 95.0),
            ("c", 90.0),
            ("d", 85.0),
            ("e", 80.0),
        ] {
            seed_tracker(&mgr, name, 10.0, current, t0);
        }

        // Barely over: 2 points asks for 9 of 450, the head alone covers it.
        let selected = mgr.select_noisy_groups(72.0);
        assert_eq!(
            selected.iter().map(String::as_str).collect::<Vec<_>>(),
            vec!["a"],
            "a tick just over the threshold names only the worst offender: \
             {selected:?}"
        );

        // Saturated: 30 points asks for 135, which takes a second group.
        let selected = mgr.select_noisy_groups(100.0);
        assert_eq!(
            selected.len(),
            2,
            "a saturated tick has to reach further down the ranking: \
             {selected:?}"
        );
        assert!(selected.contains("a") && selected.contains("b"));
    }

    #[test]
    fn test_tail_groups_below_the_head_ratio_are_spared() {
        // Groups an order of magnitude below the head are tail, not cause.
        let mgr = ResourceGroupManager::new(Config::default());
        let t0 = RuTracker::now_secs();
        seed_tracker(&mgr, "quiet", 900.0, 800.0, t0); // under its gate
        seed_tracker(&mgr, "head", 25.6, 50.8, t0); // excess 25.2
        seed_tracker(&mgr, "tail_a", 0.1, 0.9, t0); // excess 0.8
        seed_tracker(&mgr, "tail_b", 0.0, 0.3, t0); // excess 0.3

        let selected = mgr.select_noisy_groups(PEAK_CPU_PCT);
        assert_eq!(
            selected.iter().map(String::as_str).collect::<Vec<_>>(),
            vec!["head"],
            "only the head is a plausible cause: {:?}",
            selected
        );
    }

    #[test]
    fn test_ramping_group_with_no_history_is_selected_alone() {
        // tikv-48: the culprit ramped 0 -> 5428 with historical still 0.
        let mgr = ResourceGroupManager::new(Config::default());
        let t0 = RuTracker::now_secs();
        seed_tracker(&mgr, "ramping", 0.0, 5428.0, t0);
        seed_tracker(&mgr, "default", 7.40, 9.31, t0);
        seed_tracker(&mgr, "small_a", 0.235, 0.288, t0);
        seed_tracker(&mgr, "small_b", 0.187, 0.225, t0);

        let selected = mgr.select_noisy_groups(PEAK_CPU_PCT);
        assert!(selected.contains("ramping"), "{:?}", selected);
        assert_eq!(
            selected.len(),
            1,
            "the ramping group covers the target alone, sparing the rest: {:?}",
            selected
        );
        assert_eq!(baseline_of(&mgr, "ramping"), Some(0.0));
    }

    #[test]
    fn test_zero_baseline_is_frozen_and_keeps_the_group_selected() {
        let mgr = ResourceGroupManager::new(Config::default());
        let t0 = RuTracker::now_secs();
        seed_tracker(&mgr, "fresh", 0.0, 500.0, t0);
        assert!(mgr.select_noisy_groups(PEAK_CPU_PCT).contains("fresh"));
        assert_eq!(baseline_of(&mgr, "fresh"), Some(0.0));

        // First selection wins; a later historical does not displace it.
        mgr.ru_trackers
            .get("fresh")
            .unwrap()
            .lock()
            .unwrap()
            .0
            .cached_historical_rate = 100.0;
        assert!(mgr.select_noisy_groups(PEAK_CPU_PCT).contains("fresh"));
        assert_eq!(baseline_of(&mgr, "fresh"), Some(0.0));
    }

    #[test]
    fn test_idle_eviction_clears_the_group_gauges() {
        // Gauges keep their last value; the name must be unique in the binary.
        let mgr = ResourceGroupManager::new(Config::default());
        let t0 = RuTracker::now_secs();
        seed_tracker(&mgr, "evicted", 100.0, 1000.0, t0);
        mgr.select_noisy_groups(PEAK_CPU_PCT);
        assert_eq!(baseline_of(&mgr, "evicted"), Some(100.0));
        metrics::GROUP_RU_BASELINE
            .with_label_values(&["evicted"])
            .set(100.0);

        // Traffic stops: advance past the window so every bucket is zero.
        mgr.online_adjust_resource_quota_at(0.0, t0 + 2 * TEST_WINDOW_SECS);

        assert!(
            mgr.ru_trackers.get("evicted").is_none(),
            "an idle tracker should be evicted"
        );
        assert_eq!(
            metrics::GROUP_RU_BASELINE
                .get_metric_with_label_values(&["evicted"])
                .unwrap()
                .get(),
            0.0,
            "the gauge must be dropped on eviction, not left holding its last value"
        );
    }

    #[test]
    fn test_noisy_groups_are_reported_only_behind_a_gate() {
        let mgr = ResourceGroupManager::new(Config::default());
        mgr.add_resource_group(new_resource_group_ru(
            "held".to_owned(),
            1000,
            MEDIUM_PRIORITY,
        ));
        let t0 = RuTracker::now_secs();
        seed_tracker(&mgr, "held", 100.0, 1000.0, t0);
        mgr.set_noisy_groups(HashSet::from(["held".to_owned()]));

        // Named, but with every gate off nothing reaches a client.
        assert!(!mgr.reports_noisy_groups());
        assert!(mgr.noisy_group_names().is_empty());
        // Detection itself is not gated, only the reporting of it.
        assert!(mgr.has_noisy_groups());

        // Any one gate is enough.
        type Gate = fn(&mut Config);
        let gates: [Gate; 3] = [
            |c| c.enable_fair_scheduling = true,
            |c| c.enable_read_admission_control = true,
            |c| c.enable_write_admission_control = true,
        ];
        for enable in gates {
            let mut cfg = Config::default();
            enable(&mut cfg);
            mgr.get_config()
                .update(|c| -> Result<(), ()> {
                    *c = cfg.clone();
                    Ok(())
                })
                .unwrap();
            // Written past the dispatcher, so refresh as a tick would.
            mgr.refresh_cached_config();
            assert!(mgr.reports_noisy_groups());
            assert_eq!(mgr.noisy_group_names(), vec!["held".to_owned()]);
        }

        // Switched back off online: the names go empty, which clears clients.
        mgr.get_config()
            .update(|c| -> Result<(), ()> {
                *c = Config::default();
                Ok(())
            })
            .unwrap();
        mgr.refresh_cached_config();
        assert!(mgr.noisy_group_names().is_empty());
    }

    #[test]
    fn test_control_tick_follows_the_load() {
        let mgr = ResourceGroupManager::new(Config::default());
        let threshold = mgr.config.value().fg_cpu_throttle_threshold;

        // Nothing measured yet, so the quiet period rather than the fast one:
        // a node is not assumed loaded until a tick says so.
        assert_eq!(mgr.control_tick(), CONTROL_TICK);

        mgr.online_adjust_resource_quota(threshold + 10.0);
        assert_eq!(mgr.control_tick(), CONTROL_TICK_OVERLOADED);

        // Still loaded while merely inside the leeway band, which is the band
        // that holds the candidacy counter rather than clearing it.
        mgr.online_adjust_resource_quota(threshold + 0.1);
        assert_eq!(mgr.control_tick(), CONTROL_TICK_OVERLOADED);

        // And back, so an idle node stops paying for the faster tick.
        mgr.online_adjust_resource_quota(threshold - 10.0);
        assert_eq!(mgr.control_tick(), CONTROL_TICK);
    }

    #[test]
    fn test_select_noisy_groups_leaves_the_quiet_baseline_alone() {
        // The reference comes from the last quiet tick, not from naming.
        let mgr = ResourceGroupManager::new(Config::default());
        let t0 = RuTracker::now_secs();
        seed_tracker(&mgr, "noisy", 100.0, 1000.0, t0);
        seed_tracker(&mgr, "small", 100.0, 130.0, t0);

        let selected = mgr.select_noisy_groups(PEAK_CPU_PCT);
        assert!(
            selected.contains("noisy") && !selected.contains("small"),
            "{selected:?}"
        );

        assert_eq!(baseline_of(&mgr, "noisy"), Some(100.0));
        assert_eq!(baseline_of(&mgr, "small"), Some(100.0));
    }

    #[test]
    fn test_named_group_survives_baseline_drift() {
        // Prevents: the live baseline absorbs the spike and releases it.
        let mgr = ResourceGroupManager::new(Config::default());
        let t0 = RuTracker::now_secs();
        seed_tracker(&mgr, "noisy", 100.0, 1000.0, t0);

        assert!(mgr.select_noisy_groups(PEAK_CPU_PCT).contains("noisy"));
        assert_eq!(baseline_of(&mgr, "noisy"), Some(100.0));
        set_backpressure(&mgr, "noisy", true, true);

        // current == hist, so the gate can no longer match.
        mgr.ru_trackers
            .get("noisy")
            .unwrap()
            .lock()
            .unwrap()
            .0
            .cached_historical_rate = 1000.0;

        assert!(
            mgr.select_noisy_groups(PEAK_CPU_PCT).contains("noisy"),
            "latched group must stay selected after its baseline drifts up"
        );
        assert_eq!(baseline_of(&mgr, "noisy"), Some(100.0));
    }

    #[test]
    fn test_a_group_back_at_its_frozen_baseline_takes_nobody_with_it() {
        // Held at its baseline: still named, but its returned load pulls none.
        let mgr = ResourceGroupManager::new(Config::default());
        let t0 = RuTracker::now_secs();
        seed_tracker(&mgr, "noisy", 100.0, 1000.0, t0);
        assert!(mgr.select_noisy_groups(PEAK_CPU_PCT).contains("noisy"));
        assert_eq!(baseline_of(&mgr, "noisy"), Some(100.0));
        set_backpressure(&mgr, "noisy", true, true);

        // Rate back at baseline and the average drifted up to meet it.
        let t1 = t0 + 10 * RU_BUCKET_SECS;
        seed_tracker(&mgr, "quiet", 100.0, 100.0, t1);
        {
            let e = mgr.ru_trackers.get("noisy").unwrap();
            let mut tr = e.lock().unwrap();
            tr.0.record_at(100 * RU_BUCKET_SECS, t1);
            tr.0.cached_historical_rate = 900.0;
            tr.0.cached_current_rate = 100.0;
        }
        let noisy = mgr.select_noisy_groups(PEAK_CPU_PCT);
        assert!(
            noisy.contains("noisy"),
            "a held group stays named however far its rate has come back down"
        );
        assert!(
            !noisy.contains("quiet"),
            "and the load it returned must not drag in a group inside its gate"
        );
    }

    #[test]
    fn test_quiet_baseline_needs_a_full_window_of_quiet() {
        let mut tr = RuTracker::new(0, 30);
        let window = tr.window_secs();
        tr.cached_historical_rate = 200.0;

        tr.refresh_quiet_baseline(true, 0);
        assert_eq!(tr.quiet_baseline, None, "one quiet tick is not a window");
        tr.refresh_quiet_baseline(true, window - 1);
        assert_eq!(tr.quiet_baseline, None);
        tr.refresh_quiet_baseline(true, window);
        assert_eq!(tr.quiet_baseline, Some(200.0));

        // A tick above the gate must not sample: it absorbs its own load.
        tr.cached_historical_rate = 900.0;
        tr.refresh_quiet_baseline(false, window + 10);
        assert_eq!(tr.quiet_baseline, Some(200.0));
        assert_eq!(
            tr.quiet_baseline,
            Some(200.0),
            "the clamp-down paths must see the pre-overload value"
        );

        // Quiet again, but the ring still holds the episode: run restarts.
        tr.cached_historical_rate = 250.0;
        tr.refresh_quiet_baseline(true, window + 20);
        assert_eq!(tr.quiet_baseline, Some(200.0), "the run restarted");
        tr.refresh_quiet_baseline(true, 2 * window + 19);
        assert_eq!(tr.quiet_baseline, Some(200.0));
        tr.refresh_quiet_baseline(true, 2 * window + 20);
        assert_eq!(
            tr.quiet_baseline,
            Some(250.0),
            "a full quiet window re-takes it, with no latch to drop"
        );
    }

    #[test]
    fn test_a_group_with_no_baseline_is_eligible_only_under_fallback() {
        let mut tr = RuTracker::new(0, 30);
        tr.cached_historical_rate = 400.0;
        tr.refresh_quiet_baseline(false, 0);
        assert_eq!(tr.quiet_baseline, None);
        tr.current_bucket.store(10, Ordering::Relaxed);
        tr.refresh_cached_current_rate(1);
        // Sustained on both counters, so only the policy is under test here.
        tr.over_baseline_ticks = MIN_ENGAGE_TICKS;
        tr.active_ticks = MIN_ENGAGE_TICKS;

        assert_eq!(
            candidate_baseline(&tr, NoisyDetection::BaselineFallbackCurrentUsage, 1.2),
            Some(0.0),
            "no baseline reads as zero, so the whole rate is excess"
        );
        assert_eq!(
            candidate_baseline(&tr, NoisyDetection::CurrentUsage, 1.2),
            Some(0.0),
            "current-usage ignores baselines outright"
        );
        assert_eq!(
            candidate_baseline(&tr, NoisyDetection::Baseline, 1.2),
            None,
            "strict baseline spares a group it has no history for"
        );

        // With a baseline recorded, the two baseline policies agree.
        let baseline = tr.current_rate() * 2.0;
        tr.quiet_baseline = Some(baseline);
        for policy in [
            NoisyDetection::Baseline,
            NoisyDetection::BaselineFallbackCurrentUsage,
        ] {
            assert_eq!(
                candidate_baseline(&tr, policy, 1.2),
                None,
                "inside its baseline, whatever the policy"
            );
        }
        assert_eq!(
            candidate_baseline(&tr, NoisyDetection::CurrentUsage, 1.2),
            Some(0.0),
            "current-usage still judges it on raw usage"
        );
    }

    #[test]
    fn test_engagement_counters_do_not_depend_on_the_policy() {
        // The invariant that keeps policy out of `refresh_trackers`: a group
        // inside its own baseline is still *active*, which is the statistic
        // `current-usage` rests on, so both counters must be kept regardless.
        let mut tr = RuTracker::new(0, 30);
        tr.quiet_baseline = Some(1_000.0);
        tr.current_bucket.store(100, Ordering::Relaxed);
        tr.refresh_cached_current_rate(1);
        assert!(tr.current_rate() > 0.0 && tr.current_rate() < 1_000.0);

        for _ in 0..MIN_ENGAGE_TICKS {
            tr.refresh_engagement_ticks(1.2, true, false);
        }
        assert_eq!(
            tr.over_baseline_ticks, 0,
            "inside its baseline, so never over it"
        );
        assert_eq!(
            tr.active_ticks, MIN_ENGAGE_TICKS,
            "but it is carrying traffic the whole time"
        );

        assert_eq!(
            candidate_baseline(&tr, NoisyDetection::Baseline, 1.2),
            None,
            "baseline policies need the over-baseline count"
        );
        assert_eq!(
            candidate_baseline(&tr, NoisyDetection::BaselineFallbackCurrentUsage, 1.2),
            None
        );
        assert_eq!(
            candidate_baseline(&tr, NoisyDetection::CurrentUsage, 1.2),
            Some(0.0),
            "current-usage blames it on the active count alone"
        );

        // A cleared score wipes both, so neither outlives the episode.
        tr.refresh_engagement_ticks(1.2, false, true);
        assert_eq!((tr.over_baseline_ticks, tr.active_ticks), (0, 0));
    }

    #[test]
    fn test_a_cold_tracker_never_takes_a_zero_baseline() {
        // A zero baseline would leave the group permanently unthrottleable.
        let mut tr = RuTracker::new(0, 30);
        let window = tr.window_secs();
        tr.refresh_quiet_baseline(true, 0);
        tr.refresh_quiet_baseline(true, window);
        assert_eq!(tr.quiet_baseline, None, "nothing to sample yet");

        tr.cached_historical_rate = 150.0;
        tr.refresh_quiet_baseline(true, 2 * window);
        assert_eq!(
            tr.quiet_baseline,
            Some(150.0),
            "taken once there is history"
        );
    }

    #[test]
    fn test_held_credit_covers_target_and_spares_new_candidates() {
        // A held group's credit still covers the target, sparing a drifter.
        let mgr = ResourceGroupManager::new(Config::default());
        let t0 = RuTracker::now_secs();
        seed_tracker(&mgr, "noisy", 100.0, 1000.0, t0);
        assert!(mgr.select_noisy_groups(PEAK_CPU_PCT).contains("noisy"));
        set_backpressure(&mgr, "noisy", true, true);

        // A small group is now marginally over its own baseline.
        seed_tracker(&mgr, "small", 10.0, 20.0, t0);

        let selected = mgr.select_noisy_groups(PEAK_CPU_PCT);
        assert!(selected.contains("noisy"), "{:?}", selected);
        assert!(
            !selected.contains("small"),
            "latched credit should already cover the target: {:?}",
            selected
        );
    }

    #[test]
    fn test_select_noisy_groups_credits_whole_share() {
        // Four groups at 1.25x baseline: excess 20, current 100, target 80.
        let mgr = ResourceGroupManager::new(Config::default());
        let t0 = RuTracker::now_secs();
        for name in ["g1", "g2", "g3", "g4"] {
            seed_tracker(&mgr, name, 80.0, 100.0, t0);
        }

        // Tied on excess, so the name decides, the same way every tick.
        for _ in 0..4 {
            assert_eq!(
                mgr.select_noisy_groups(PEAK_CPU_PCT),
                HashSet::from(["g1".to_owned()]),
            );
        }

        // Insertion order does not enter into it either.
        let mgr = ResourceGroupManager::new(Config::default());
        for name in ["g4", "g3", "g2", "g1"] {
            seed_tracker(&mgr, name, 80.0, 100.0, t0);
        }
        assert_eq!(
            mgr.select_noisy_groups(PEAK_CPU_PCT),
            HashSet::from(["g1".to_owned()]),
        );
    }

    #[test]
    fn test_select_noisy_groups_prefers_biggest_movers() {
        // "noisy" alone covers the 20% target, so "mild" is spared.
        let mgr = ResourceGroupManager::new(Config::default());
        let t0 = RuTracker::now_secs();
        seed_tracker(&mgr, "noisy", 100.0, 3000.0, t0);
        seed_tracker(&mgr, "mild", 500.0, 1000.0, t0);
        seed_tracker(&mgr, "steady", 1000.0, 1000.0, t0);

        let selected = mgr.select_noisy_groups(PEAK_CPU_PCT);
        assert!(selected.contains("noisy"), "biggest mover must be selected");
        assert!(
            !selected.contains("mild"),
            "2x mover must be spared once the 10x mover covers the target"
        );
        assert!(
            !selected.contains("steady"),
            "within burst target → never a candidate"
        );
    }

    #[test]
    fn test_select_noisy_groups_always_takes_top_candidate() {
        // No group covers the target alone, so selection walks the list.
        let mgr = ResourceGroupManager::new(Config::default());
        let t0 = RuTracker::now_secs();
        seed_tracker(&mgr, "mild", 500.0, 1000.0, t0);
        seed_tracker(&mgr, "steady", 1000.0, 1000.0, t0);

        let selected = mgr.select_noisy_groups(PEAK_CPU_PCT);
        assert!(
            selected.contains("mild"),
            "the only candidate must still be penalized"
        );
        assert!(!selected.contains("steady"));
    }

    #[test]
    fn test_deprioritize_over_quota_groups_ru_based() {
        // Two-phase scheduling on real RU: only over-quota groups are phased.
        let mut cfg = Config::default();
        cfg.enable_fair_scheduling = true;
        let mgr = ResourceGroupManager::new(cfg);

        let steady = new_resource_group_ru("steady".into(), 1000, MEDIUM_PRIORITY);
        let spike = new_resource_group_ru("spike".into(), 1000, MEDIUM_PRIORITY);
        mgr.add_resource_group(steady);
        mgr.add_resource_group(spike);

        let ctl = mgr.derive_controller("read".into(), true);

        // Warm up steady's tracker: 2 closed buckets at a steady rate.
        let t0 = RuTracker::now_secs();
        {
            let e = mgr
                .ru_trackers
                .entry("steady".to_owned())
                .or_insert_with(|| {
                    RuTrackerSlot::new(
                        RuTracker::new(t0, 30),
                        Arc::new(ResourceLimiter::new(
                            "".into(),
                            f64::INFINITY,
                            f64::INFINITY,
                            0,
                            false,
                        )),
                    )
                });
            let mut tr = e.lock().unwrap();
            tr.0.record_at(6000, t0 + 15);
            tr.0.record_at(0, t0 + 30); // close bucket 0: 6000 µs
            tr.0.record_at(6000, t0 + 45);
            tr.0.record_at(0, t0 + 60); // close bucket 1: 6000 µs → stable baseline
        }
        // Simulate a spike for "spike": current bucket >> historical.
        {
            let e = mgr
                .ru_trackers
                .entry("spike".to_owned())
                .or_insert_with(|| {
                    RuTrackerSlot::new(
                        RuTracker::new(t0, 30),
                        Arc::new(ResourceLimiter::new(
                            "".into(),
                            f64::INFINITY,
                            f64::INFINITY,
                            0,
                            false,
                        )),
                    )
                });
            let mut tr = e.lock().unwrap();
            tr.0.record_at(3000, t0 + 30);
            tr.0.record_at(0, t0 + 60); // close bucket [t0+30,t0+60): 3000µs baseline
            tr.0.record_at(12000, t0 + 90); // current open bucket: 12000µs spike (left open)
        }

        // deprioritize_over_quota_groups reads `cached_historical_rate`,
        // which is refreshed by `adjust_group_throttling` on
        // resource_control's own tick (independent of, but still running
        // alongside, the unified read pool's tick that calls
        // deprioritize_over_quota_groups in production).
        mgr.online_adjust_resource_quota(0.0);

        // Before the caller ever deprioritizes, neither group is
        // deprioritized, even though "spike" is already over its own
        // baseline.
        {
            let groups = ctl.resource_consumptions.read();
            assert!(
                !groups
                    .get(b"steady".as_ref())
                    .unwrap()
                    .is_over_baseline
                    .load(Ordering::Relaxed),
                "steady should be phase 0 before deprioritize_over_quota_groups runs"
            );
            assert!(
                !groups
                    .get(b"spike".as_ref())
                    .unwrap()
                    .is_over_baseline
                    .load(Ordering::Relaxed),
                "spike should be phase 0 before deprioritize_over_quota_groups runs"
            );
        }

        // Only "spike" (over its own baseline) is deprioritized; "steady"
        // (within baseline) is not.
        set_sampled_rate(&mgr, "spike", 400.0);
        mark_sustained(&mgr, "spike");
        stage_noisy(&mgr);
        mgr.deprioritize_over_quota_groups();
        {
            let groups = ctl.resource_consumptions.read();
            assert!(
                !groups
                    .get(b"steady".as_ref())
                    .unwrap()
                    .is_over_baseline
                    .load(Ordering::Relaxed),
                "steady is within its baseline → should stay phase 0"
            );
            assert!(
                groups
                    .get(b"spike".as_ref())
                    .unwrap()
                    .is_over_baseline
                    .load(Ordering::Relaxed),
                "spike exceeded its baseline → should be phase 1"
            );
        }

        // Phase ordering: steady (phase 0) must sort before spike (phase 1).
        let groups = ctl.resource_consumptions.read();
        let steady_pri = groups
            .get(b"steady".as_ref())
            .unwrap()
            .get_priority(1, None, false, true);
        let spike_pri = groups
            .get(b"spike".as_ref())
            .unwrap()
            .get_priority(1, None, false, true);
        assert!(!is_phase1(steady_pri), "steady should be phase 0");
        assert!(is_phase1(spike_pri), "spike should be phase 1");
        assert!(
            steady_pri < spike_pri,
            "phase 0 must schedule before phase 1"
        );
    }

    #[test]
    fn test_deprioritize_over_quota_groups_releases_when_inactive() {
        // A group over its own quota stays deprioritized until the caller
        // explicitly calls reset_group_priorities — e.g. once the unified
        // read pool has scaled back up to core_thread_count.
        // deprioritize/target-cpu are gated on fair scheduling.
        let mut cfg = Config::default();
        cfg.enable_fair_scheduling = true;
        let mgr = ResourceGroupManager::new(cfg);

        let spike = new_resource_group_ru("spike".into(), 1000, MEDIUM_PRIORITY);
        mgr.add_resource_group(spike);
        let ctl = mgr.derive_controller("read".into(), true);

        let t0 = RuTracker::now_secs();
        {
            let e = mgr
                .ru_trackers
                .entry("spike".to_owned())
                .or_insert_with(|| {
                    RuTrackerSlot::new(
                        RuTracker::new(t0, 30),
                        Arc::new(ResourceLimiter::new(
                            "".into(),
                            f64::INFINITY,
                            f64::INFINITY,
                            0,
                            false,
                        )),
                    )
                });
            let mut tr = e.lock().unwrap();
            tr.0.record_at(3000, t0 + 30);
            tr.0.record_at(0, t0 + 60); // close bucket: 3000µs baseline
            tr.0.record_at(12000, t0 + 90); // open bucket: 12000µs spike
        }

        // Refresh `cached_historical_rate`, normally done by
        // `adjust_group_throttling` on resource_control's own tick.
        mgr.online_adjust_resource_quota(0.0);

        set_sampled_rate(&mgr, "spike", 400.0);
        mark_sustained(&mgr, "spike");
        stage_noisy(&mgr);
        mgr.deprioritize_over_quota_groups();
        assert!(
            ctl.resource_consumptions
                .read()
                .get(b"spike".as_ref())
                .unwrap()
                .is_over_baseline
                .load(Ordering::Relaxed),
            "spike exceeded its quota → should be phase 1"
        );

        // Caller (e.g. the unified read pool, once it has scaled back up to
        // core_thread_count) calls reset_group_priorities: released
        // immediately, even though spike's RU history hasn't changed.
        mgr.reset_group_priorities();
        assert!(
            !ctl.resource_consumptions
                .read()
                .get(b"spike".as_ref())
                .unwrap()
                .is_over_baseline
                .load(Ordering::Relaxed),
            "spike should be released once the caller resets priorities"
        );
    }

    #[test]
    fn test_deprioritize_over_quota_groups_does_not_self_release() {
        // A sustained noisy group must stay deprioritized even once its own
        // `cached_historical_rate` has drifted up to absorb its elevated
        // usage (current no longer exceeds hist * burst_factor) — only
        // reset_group_priorities is allowed to release it.
        // deprioritize/target-cpu are gated on fair scheduling.
        let mut cfg = Config::default();
        cfg.enable_fair_scheduling = true;
        let mgr = ResourceGroupManager::new(cfg);

        let spike = new_resource_group_ru("spike".into(), 1000, MEDIUM_PRIORITY);
        mgr.add_resource_group(spike);
        let ctl = mgr.derive_controller("read".into(), true);

        let t0 = RuTracker::now_secs();
        {
            let e = mgr
                .ru_trackers
                .entry("spike".to_owned())
                .or_insert_with(|| {
                    RuTrackerSlot::new(
                        RuTracker::new(t0, 30),
                        Arc::new(ResourceLimiter::new(
                            "".into(),
                            f64::INFINITY,
                            f64::INFINITY,
                            0,
                            false,
                        )),
                    )
                });
            let mut tr = e.lock().unwrap();
            tr.0.record_at(3000, t0 + 30);
            tr.0.record_at(0, t0 + 60); // close bucket: 3000µs baseline
            tr.0.record_at(12000, t0 + 90); // open bucket: 12000µs spike
        }
        mgr.online_adjust_resource_quota(0.0);

        set_sampled_rate(&mgr, "spike", 400.0);
        mark_sustained(&mgr, "spike");
        stage_noisy(&mgr);
        mgr.deprioritize_over_quota_groups();
        assert!(
            ctl.resource_consumptions
                .read()
                .get(b"spike".as_ref())
                .unwrap()
                .is_over_baseline
                .load(Ordering::Relaxed),
            "spike exceeded its quota → should be phase 1"
        );

        // Simulate the historical baseline catching up to the sustained
        // elevated rate: overwrite cached_historical_rate directly to match
        // current, as if enough windows had rolled over.
        {
            let e = mgr.ru_trackers.get("spike").unwrap();
            let mut tr = e.lock().unwrap();
            tr.0.cached_historical_rate = tr.0.current_rate();
        }

        // Calling deprioritize_over_quota_groups again must not clear the
        // flag just because current no longer exceeds the (now-caught-up)
        // historical rate.
        mgr.deprioritize_over_quota_groups();
        assert!(
            ctl.resource_consumptions
                .read()
                .get(b"spike".as_ref())
                .unwrap()
                .is_over_baseline
                .load(Ordering::Relaxed),
            "spike must stay deprioritized even after its baseline catches up"
        );

        // Only an explicit reset releases it.
        mgr.reset_group_priorities();
        assert!(
            !ctl.resource_consumptions
                .read()
                .get(b"spike".as_ref())
                .unwrap()
                .is_over_baseline
                .load(Ordering::Relaxed),
            "spike should be released once the caller resets priorities"
        );
    }

    #[test]
    fn test_read_pool_scale_up_allowed_when_idle() {
        let mgr = ResourceGroupManager::default();
        // Drive cpu_score comfortably below the leeway threshold so
        // adjust_group_scheduling marks the system as idle.
        mgr.online_adjust_resource_quota(0.0);
        assert!(mgr.read_pool_scale_up_allowed());

        // With no pressure, compute_read_pool_target_cpu imposes no ceiling
        // at all — scaling up is the unified read pool's own responsibility.
        let target_cpu = mgr.compute_read_pool_target_cpu(2.0, 10.0);
        assert_eq!(target_cpu, f64::INFINITY, "no pressure → no ceiling");
    }

    #[test]
    fn test_compute_read_pool_target_cpu_holds_in_leeway_zone() {
        // deprioritize/target-cpu are gated on fair scheduling.
        let mut cfg = Config::default();
        cfg.enable_fair_scheduling = true;
        let mgr = ResourceGroupManager::new(cfg);
        // cpu_score in the leeway zone: not engaged (bg not at floor), and
        // above leeway_threshold, so neither scale-down nor scale-up fires.
        mgr.online_adjust_resource_quota(65.0);
        assert!(!mgr.read_pool_scale_up_allowed());
        assert_eq!(mgr.read_pool_cpu_pressure(), 0.0);

        let target_cpu = mgr.compute_read_pool_target_cpu(2.0, 10.0);
        assert_eq!(
            target_cpu,
            f64::INFINITY,
            "leeway zone should impose no ceiling"
        );
    }

    #[test]
    fn test_read_pool_entry_points_are_inert_without_fair_scheduling() {
        // The read pool consults the manager unconditionally and relies on it
        // to be a no-op while fair scheduling is off, so that gate lives here
        // rather than at the call site.
        let mgr = ResourceGroupManager::default();
        assert!(!mgr.get_config().value().enable_fair_scheduling);

        // Pressure is still tracked (adjust_group_scheduling is not gated)...
        mgr.set_bg_cpu_at_floor(true);
        tick_until_engaged(&mgr, PEAK_CPU_PCT);
        assert_eq!(mgr.read_pool_cpu_pressure(), 1.0);

        // ...but it must not turn into a ceiling, or hold back scale-out.
        assert_eq!(
            mgr.compute_read_pool_target_cpu(4.0, 10.0),
            f64::INFINITY,
            "no ceiling should be imposed while fair scheduling is off"
        );
        assert!(
            mgr.read_pool_scale_up_allowed(),
            "scale-out must not be blocked while fair scheduling is off"
        );

        // And a group that genuinely is over quota — so that dropping the gate
        // really would deprioritize it — must be left alone.
        let spike = new_resource_group_ru("spike".into(), 1000, MEDIUM_PRIORITY);
        mgr.add_resource_group(spike);
        let ctl = mgr.derive_controller("read".into(), true);
        let t0 = RuTracker::now_secs();
        {
            let e = mgr
                .ru_trackers
                .entry("spike".to_owned())
                .or_insert_with(|| {
                    RuTrackerSlot::new(
                        RuTracker::new(t0, 30),
                        Arc::new(ResourceLimiter::new(
                            "".into(),
                            f64::INFINITY,
                            f64::INFINITY,
                            0,
                            false,
                        )),
                    )
                });
            let mut tr = e.lock().unwrap();
            tr.0.record_at(3000, t0 + 30);
            tr.0.record_at(0, t0 + 60); // close bucket: 3000µs baseline
            tr.0.record_at(12000, t0 + 90); // open bucket: 12000µs spike
        }
        // Refresh cached_historical_rate, as resource_control's own tick would.
        mgr.online_adjust_resource_quota(0.0);
        mgr.deprioritize_over_quota_groups();
        assert!(
            !ctl.resource_consumptions
                .read()
                .get(b"spike".as_ref())
                .unwrap()
                .is_over_baseline
                .load(Ordering::Relaxed),
            "deprioritize must be a no-op while fair scheduling is off"
        );
    }

    #[test]
    fn test_compute_read_pool_target_cpu_scales_down_with_pressure() {
        // deprioritize/target-cpu are gated on fair scheduling.
        let mut cfg = Config::default();
        cfg.enable_fair_scheduling = true;
        let mgr = ResourceGroupManager::new(cfg);
        // A cold tracker (floor 0 cores), then pressure engaged.
        mgr.set_bg_cpu_at_floor(true);
        tick_until_engaged(&mgr, PEAK_CPU_PCT);
        assert_eq!(mgr.read_pool_cpu_pressure(), 1.0);

        // Engaged: one step below measured usage, not down to the cold floor.
        let target_cpu = mgr.compute_read_pool_target_cpu(4.0, 10.0);
        assert!(
            (target_cpu - 3.4).abs() < 1e-9,
            "should be 15% below measured usage, got {target_cpu}"
        );

        // Stateless: calling again with the same measured usage gives the
        // same result rather than ratcheting further down on its own.
        let target_cpu = mgr.compute_read_pool_target_cpu(4.0, 10.0);
        assert!(
            (target_cpu - 3.4).abs() < 1e-9,
            "repeated calls with unchanged usage should not ratchet further, got {target_cpu}"
        );

        // It does respond to a drop in measured usage (e.g. after the read
        // pool itself cut its thread count in response to the previous
        // tick's lower ceiling).
        let target_cpu = mgr.compute_read_pool_target_cpu(3.4, 10.0);
        assert!(
            (target_cpu - 2.89).abs() < 1e-9,
            "should track 15% below whatever usage is currently measured, got {target_cpu}"
        );
    }

    /// The pool gets at least one core; without it the ceiling spirals down.
    #[test]
    fn test_read_pool_target_never_goes_below_one_core() {
        let mut cfg = Config::default();
        cfg.enable_fair_scheduling = true;
        let mgr = ResourceGroupManager::new(cfg);
        mgr.set_bg_cpu_at_floor(true);
        tick_until_engaged(&mgr, PEAK_CPU_PCT);

        // No quiet window has elapsed, so there is no sampled floor.
        assert_eq!(mgr.quiet_read_pool_floor(), None);
        // 15% below 1.0 would be 0.85; the floor holds it at one core.
        let target = mgr.compute_read_pool_target_cpu(1.0, 10.0);
        assert!(
            (target - 1.0).abs() < 1e-9,
            "should hold at one core, got {target}"
        );
        // And it does not spiral: feeding the target back leaves it put.
        let target = mgr.compute_read_pool_target_cpu(target, 10.0);
        assert!(
            (target - 1.0).abs() < 1e-9,
            "should not ratchet, got {target}"
        );

        // Nor is the live average the floor: it floats up under the ratchet.
        let t0 = RuTracker::now_secs();
        for i in 0..12 {
            mgr.compute_read_pool_target_cpu_at(8.0, 10.0, t0 + 10 * i);
        }
        assert!(
            mgr.record_read_pool_cpu_at(0.0, 0.0, RuTracker::now_secs()) > 1.0,
            "the live average should exceed a core for this to prove anything"
        );
        let target = mgr.compute_read_pool_target_cpu_at(1.0, 10.0, t0 + 120);
        assert!(
            (target - 1.0).abs() < 1e-9,
            "the live average must not act as the floor, got {target}"
        );

        // A sampled floor under one core does not lower it: this node's 0.075.
        set_quiet_read_pool_floor(&mgr, 0.075);
        let target = mgr.compute_read_pool_target_cpu(1.0, 10.0);
        assert!(
            (target - 1.0).abs() < 1e-9,
            "a sub-core sampled floor is still one core, got {target}"
        );

        // A sampled floor above one core still wins.
        set_quiet_read_pool_floor(&mgr, 3.0);
        let target = mgr.compute_read_pool_target_cpu(2.0, 10.0);
        assert!(
            (target - 3.0).abs() < 1e-9,
            "the sampled floor should hold above the minimum, got {target}"
        );
    }

    /// Zero on the release path must still reach INFINITY, or it ramps on.
    #[test]
    fn test_a_zero_history_group_is_still_released() {
        let mgr = ResourceGroupManager::default();
        mgr.add_resource_group(new_resource_group_ru("g1".into(), 1000, HIGH_PRIORITY));
        let limiter = mgr.get_foreground_group_limiter("g1");
        let now = RuTracker::now_secs();
        // Open-bucket traffic only: not idle, but historical stays zero.
        stage_open_bucket(&mgr, "g1", 1_000);
        limiter.get_limiter(ResourceType::Cpu).set_rate_limit(500.0);
        assert_eq!(
            mgr.ru_trackers
                .get("g1")
                .unwrap()
                .lock()
                .unwrap()
                .0
                .cached_historical_rate,
            0.0,
            "no traffic has ever been recorded"
        );

        // Below the leeway threshold, so recovering; the literal is local.
        for _ in 0..2 {
            assert!(
                limit_of(&mgr, "g1").is_finite(),
                "not released before the epochs elapse"
            );
            mgr.online_adjust_resource_quota_at(10.0, now);
        }
        assert!(
            limit_of(&mgr, "g1").is_infinite(),
            "a zero live average releases on the same path as any other"
        );
    }

    /// No quiet window means a zero baseline, so nothing clamps the decrease.
    #[test]
    fn test_a_zero_baseline_ratchets_to_the_floor() {
        let mgr = ResourceGroupManager::default();
        mgr.add_resource_group(new_resource_group_ru("g1".into(), 1000, HIGH_PRIORITY));
        let limiter = mgr.get_foreground_group_limiter("g1");
        let t0 = RuTracker::now_secs();
        {
            let entry = mgr.ru_trackers.get("g1").unwrap();
            let mut guard = entry.lock().unwrap();
            guard.0.record_at(6000, t0 + 30);
            guard.0.record_at(0, t0 + 60);
        }
        mgr.set_bg_cpu_at_floor(true);
        let now = t0 + 85;
        stage_open_bucket(&mgr, "g1", 20_000);

        assert_eq!(
            mgr.ru_trackers
                .get("g1")
                .unwrap()
                .lock()
                .unwrap()
                .0
                .quiet_baseline,
            None,
            "no quiet window has elapsed"
        );

        mark_sustained(&mgr, "g1");
        for _ in 0..120 {
            mgr.online_adjust_resource_quota_at(90.0, now);
        }
        assert_eq!(
            limiter.get_limiter(ResourceType::Cpu).get_rate_limit(),
            1.0,
            "nothing stops the ratchet while the group stays named"
        );
    }

    #[test]
    fn test_adjust_group_throttling_decreases_by_15_percent_per_tick() {
        // fg_cpu_throttle_threshold=70, baseline_burst_pct=20 (defaults) ->
        // burst_factor = 1.2.
        let mgr = ResourceGroupManager::default();
        mgr.add_resource_group(new_resource_group_ru("g1".into(), 1000, HIGH_PRIORITY));
        let limiter = mgr.get_foreground_group_limiter("g1");

        // Seed one completed bucket (historical) and a large spike in the
        // still-open bucket (current), so hist > 0 and current is well
        // above burst_target = hist * 1.2.
        let t0 = RuTracker::now_secs();
        {
            let entry = mgr.ru_trackers.get("g1").unwrap();
            let mut guard = entry.lock().unwrap();
            guard.0.record_at(6000, t0 + 30);
            guard.0.record_at(0, t0 + 60); // closes bucket, so hist is non-zero
        }
        mgr.set_bg_cpu_at_floor(true);
        let now = t0 + 85;
        // Spike confined to the last tick, so it does not also raise hist.
        stage_open_bucket(&mgr, "g1", 20_000);
        // Sample a quiet baseline, to show the decrease is not floored at it.
        {
            let entry = mgr.ru_trackers.get("g1").unwrap();
            let mut guard = entry.lock().unwrap();
            guard.0.refresh_cached_historical_rate(t0, now);
            let hist = guard.0.cached_historical_rate;
            assert!(hist > 1.0, "the baseline has to be above the hard floor");
            guard.0.quiet_baseline = Some(hist);
        }

        // First tick: no limit yet, so the base is the measured rate.
        mark_sustained(&mgr, "g1");
        mgr.online_adjust_resource_quota_at(90.0, now);
        let after_tick1 = limiter.get_limiter(ResourceType::Cpu).get_rate_limit();
        let current_rate = mgr
            .ru_trackers
            .get("g1")
            .unwrap()
            .lock()
            .unwrap()
            .0
            .current_rate();
        assert!(
            (after_tick1 - current_rate * 0.85).abs() < current_rate * 0.01,
            "first tick should tighten 15% below measured current rate, got {after_tick1}, \
             expected ~{}",
            current_rate * 0.85
        );

        // Second tick: the base is tick 1's limit, so it tightens again.
        mgr.online_adjust_resource_quota_at(90.0, now);
        let after_tick2 = limiter.get_limiter(ResourceType::Cpu).get_rate_limit();
        assert!(
            (after_tick2 - after_tick1 * 0.85).abs() < after_tick1 * 0.01,
            "second tick should tighten another 15% relative to the previous tick's limit, \
             got {after_tick2}, expected ~{}",
            after_tick1 * 0.85
        );

        // The baseline is not a floor: the decrease runs on to 1 RU/s.
        for _ in 0..60 {
            mgr.online_adjust_resource_quota_at(90.0, now);
        }
        assert_eq!(
            limiter.get_limiter(ResourceType::Cpu).get_rate_limit(),
            1.0,
            "only the hard floor stops the ratchet"
        );
    }

    #[test]
    fn test_get_resource_limiter() {
        let mgr = ResourceGroupManager::default();

        let default_group = new_background_resource_group_ru(
            "default".into(),
            200,
            MEDIUM_PRIORITY,
            vec!["br".into(), "stats".into()],
        );
        mgr.add_resource_group(default_group);
        let default_limiter = mgr
            .get_resource_group("default")
            .unwrap()
            .limiter
            .clone()
            .unwrap();

        // Even with only 1 group (default), foreground returns the
        // per-group limiter regardless of priority level.
        let fg_default_limiter = mgr.get_resource_limiter("default", "query", 0).unwrap();
        assert!(Arc::ptr_eq(
            &mgr.get_resource_limiter("default", "query", HIGH_PRIORITY as u64)
                .unwrap(),
            &fg_default_limiter,
        ));
        assert!(Arc::ptr_eq(
            &mgr.get_resource_limiter("default", "query", LOW_PRIORITY as u64)
                .unwrap(),
            &fg_default_limiter,
        ));

        let group1 = new_resource_group("test1".into(), true, 100, 100, HIGH_PRIORITY);
        mgr.add_resource_group(group1);

        let bg_group = new_background_resource_group_ru(
            "bg".into(),
            50,
            LOW_PRIORITY,
            vec!["ddl".into(), "stats".into()],
        );
        mgr.add_resource_group(bg_group);
        let bg_limiter = mgr
            .get_resource_group("bg")
            .unwrap()
            .limiter
            .clone()
            .unwrap();

        assert!(
            mgr.get_background_resource_limiter("test1", "ddl")
                .is_none()
        );
        assert!(Arc::ptr_eq(
            &mgr.get_background_resource_limiter("test1", "stats")
                .unwrap(),
            &default_limiter
        ));

        assert!(Arc::ptr_eq(
            &mgr.get_background_resource_limiter("bg", "stats").unwrap(),
            &bg_limiter
        ));
        assert!(mgr.get_background_resource_limiter("bg", "br").is_none());
        assert!(
            mgr.get_background_resource_limiter("bg", "invalid")
                .is_none()
        );

        assert!(Arc::ptr_eq(
            &mgr.get_background_resource_limiter("unknown", "stats")
                .unwrap(),
            &default_limiter
        ));

        // Background path still takes priority for "stats" source.
        assert!(Arc::ptr_eq(
            &mgr.get_resource_limiter("test1", "stats", 0).unwrap(),
            &default_limiter
        ));

        // Multiple groups: all foreground priorities get the per-group limiter.
        // The same limiter is returned regardless of priority level.
        let fg_limiter = mgr
            .get_resource_limiter("test1", "query", LOW_PRIORITY as u64)
            .unwrap();
        assert!(Arc::ptr_eq(
            &mgr.get_resource_limiter("test1", "query", HIGH_PRIORITY as u64)
                .unwrap(),
            &fg_limiter,
        ));
        assert!(Arc::ptr_eq(
            &mgr.get_resource_limiter("test1", "query", 0).unwrap(),
            &fg_limiter,
        ));
    }

    #[test]
    fn test_bounded_group_name_matches_a_configured_group_in_any_case() {
        let mgr = ResourceGroupManager::default();
        mgr.add_resource_group(new_resource_group_ru(
            "analytical".into(),
            1000,
            MEDIUM_PRIORITY,
        ));

        assert_eq!(mgr.bounded_group_name("analytical"), "analytical");
        // A configured group in another case normalizes, not collapses.
        assert_eq!(mgr.bounded_group_name("ANALYTICAL"), "analytical");
        assert_eq!(mgr.bounded_group_name("AnAlYtIcAl"), "analytical");
        assert_eq!(mgr.bounded_group_name("nope"), DEFAULT_RESOURCE_GROUP_NAME);
        assert_eq!(mgr.bounded_group_name(""), DEFAULT_RESOURCE_GROUP_NAME);

        // The limiter follows, so no second `ru_trackers` entry.
        let lower = mgr.get_resource_limiter("analytical", "query", 0).unwrap();
        let upper = mgr.get_resource_limiter("ANALYTICAL", "query", 0).unwrap();
        assert!(Arc::ptr_eq(&lower, &upper));
    }

    #[test]
    fn test_background_routing_matches_a_configured_group_in_any_case() {
        let mgr = ResourceGroupManager::default();
        mgr.add_resource_group(new_background_resource_group_ru(
            "bg".into(),
            50,
            LOW_PRIORITY,
            vec!["ddl".into()],
        ));
        let bg_limiter = mgr
            .get_resource_group("bg")
            .unwrap()
            .limiter
            .clone()
            .unwrap();

        // The background path agrees with `bounded_group_name` on the group.
        for name in ["bg", "BG", "Bg"] {
            assert!(mgr.is_background_request(name, "ddl"), "{}", name);
            assert!(Arc::ptr_eq(
                &mgr.get_background_resource_limiter(name, "ddl").unwrap(),
                &bg_limiter
            ));
            assert!(Arc::ptr_eq(
                &mgr.get_resource_limiter(name, "ddl", 0).unwrap(),
                &bg_limiter
            ));
        }
        assert!(!mgr.is_background_request("BG", "query"));
    }

    #[test]
    fn test_ru_tracker() {
        let t0: u64 = 1_000_000;

        const BUCKETS: usize = 15;
        let mut tracker = RuTracker::new(t0, BUCKETS);
        assert!(!tracker.is_warmed_up());
        // No data at all, and no elapsed time to divide by.
        tracker.refresh_cached_current_rate(t0);
        assert_eq!(tracker.current_rate(), 0.0);
        assert_eq!(tracker.historical_rate(t0, t0), 0.0);

        // Record 6000 RU in the first 30s bucket.
        tracker.record_at(6000, t0 + 15);

        // Advance past the first bucket boundary (30s) — completes bucket 0.
        tracker.record_at(0, t0 + 30);
        assert_eq!(tracker.completed, 1);
        // 6000 RU over the 30s since the last sample = 200 RU/s.
        tracker.refresh_cached_current_rate(t0 + 30);
        assert!((tracker.current_rate() - 200.0).abs() < 0.01);
        assert!(!tracker.is_warmed_up()); // needs ≥2 buckets

        // Advance another 30s with 3000 RU — completes bucket 1.
        tracker.record_at(3000, t0 + 45);
        tracker.record_at(0, t0 + 60);
        assert_eq!(tracker.completed, 2);
        assert!(tracker.is_warmed_up());
        // A further 3000 RU over the next 30s = 100 RU/s.
        tracker.refresh_cached_current_rate(t0 + 60);
        assert!((tracker.current_rate() - 100.0).abs() < 0.01);
        // Nothing since: the window holds the closed bucket, so it decays.
        tracker.refresh_cached_current_rate(t0 + 75);
        assert!((tracker.current_rate() - 66.667).abs() < 0.01);
        // historical_rate = (6000+3000) / (2*30) = 150 RU/s
        assert!((tracker.historical_rate(t0, t0 + 60) - 150.0).abs() < 0.01);

        // Ring buffer: advance 20 more minutes (fully evicts all data).
        let t_far = t0 + 60 * 20;
        tracker.record_at(0, t_far);
        // Gap exceeds window → ring reset, no completed buckets.
        assert_eq!(tracker.completed, 0);
        assert_eq!(tracker.current_bucket.load(Ordering::Relaxed), 0);

        // Re-populate after the big gap and fill the entire ring.
        for i in 1..=BUCKETS {
            tracker.record_at(100, t_far + (i as u64) * RU_BUCKET_SECS);
        }
        assert_eq!(tracker.completed, BUCKETS);
    }

    #[test]
    fn test_read_admission_bypasses_foreground_history_but_not_background_limits() {
        let manager = ResourceGroupManager::new(Config {
            read_scheduler: ReadScheduler::GroupFair,
            // Deprecated read settings must not reactivate historical delay.
            enable_read_admission_control: true,
            enable_fair_scheduling: true,
            enable_write_admission_control: true,
            ..Config::default()
        });
        let foreground = manager.get_foreground_group_limiter("default");
        foreground.get_limiter(Cpu).set_rate_limit(1.0);
        foreground.consume(Duration::from_secs(1), IoBytes::default(), false, true);

        assert_eq!(
            manager.admission_decision(true, &foreground),
            AdmissionDecision::Allow
        );
        assert_eq!(foreground.get_limiter(Cpu).get_rate_limit(), 1.0);
        assert!(matches!(
            manager.admission_decision(false, &foreground),
            AdmissionDecision::Delay(_)
        ));
        manager.release_delay_slot();

        let background = manager.get_background_limiter();
        background.get_limiter(Cpu).set_rate_limit(1.0);
        background.consume(Duration::from_secs(1), IoBytes::default(), false, true);
        assert!(matches!(
            manager.admission_decision(true, &background),
            AdmissionDecision::Delay(_)
        ));
        manager.release_delay_slot();
        assert_eq!(manager.delayed_req_count.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn test_historical_write_throttle_does_not_change_read_policy() {
        let manager = ResourceGroupManager::new(Config {
            read_scheduler: ReadScheduler::GroupFair,
            enable_write_admission_control: true,
            ..Config::default()
        });
        manager.add_resource_group(new_resource_group_ru("spike".into(), 2000, HIGH_PRIORITY));
        let groups = manager.fair_read_groups.as_ref().unwrap();
        let policy = groups.group("spike");
        let t0 = RuTracker::now_secs();
        seed_tracker(&manager, "spike", 100.0, 1000.0, t0);
        manager.set_bg_cpu_at_floor(true);
        tick(&manager, PEAK_CPU_PCT);

        assert!(limit_of(&manager, "spike").is_finite());
        assert_eq!(manager.noisy_group_names(), vec!["spike"]);
        assert!(Arc::ptr_eq(&policy, &groups.group("spike")));
        assert_eq!(policy.weight(), 2000);
        assert_eq!(policy.priority(), HIGH_PRIORITY);

        let limiter = manager.get_foreground_group_limiter("spike");
        limiter.consume(Duration::from_secs(1), IoBytes::default(), false, true);
        assert_eq!(
            manager.admission_decision(true, &limiter),
            AdmissionDecision::Allow
        );
        assert!(matches!(
            manager.admission_decision(false, &limiter),
            AdmissionDecision::Delay(_)
        ));
        manager.release_delay_slot();
    }

    #[test]
    fn test_read_history_bypass_keeps_background_egress_admission() {
        let manager = ResourceGroupManager::new(Config {
            read_scheduler: ReadScheduler::GroupFair,
            ..Config::default()
        });
        let foreground = manager.get_foreground_group_limiter("default");
        let background = manager.get_background_limiter();
        background.get_egress_limiter().set_rate_limit(1_000_000.0);
        background.consume_egress(4_000_000);

        assert_eq!(
            manager.admission_decision(true, &foreground),
            AdmissionDecision::Allow
        );
        assert_eq!(
            manager.admission_decision(false, &background),
            AdmissionDecision::Allow
        );
        assert!(matches!(
            manager.admission_decision(true, &background),
            AdmissionDecision::Delay(_)
        ));
        manager.release_delay_slot();
        assert_eq!(manager.delayed_req_count.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn test_admission_decision() {
        check_admission_decision(ReadScheduler::Legacy, true);
        check_admission_decision(ReadScheduler::Legacy, false);
        check_admission_decision(ReadScheduler::GroupFair, false);
    }

    fn check_admission_decision(read_scheduler: ReadScheduler, is_read: bool) {
        let mgr = ResourceGroupManager::new(Config {
            read_scheduler,
            enable_read_admission_control: is_read,
            enable_write_admission_control: !is_read,
            admission_max_delayed_count: 10,
            ..Config::default()
        });
        // Add a second group so the code path is active.
        mgr.add_resource_group(new_resource_group_ru("spike".into(), 1000, HIGH_PRIORITY));
        let spike_limiter = mgr.get_foreground_group_limiter("spike");

        // Seed initial RU so the tracker is not idle (prevents eviction by
        // online_adjust_resource_quota's retain call).
        let t0 = RuTracker::now_secs();
        mgr.record_ru_consumption("spike", 1);

        // CPU below threshold → Allow (limit stays infinite, no throttling).
        mgr.online_adjust_resource_quota(50.0); // below 80%
        assert_eq!(
            mgr.admission_decision(is_read, &spike_limiter),
            AdmissionDecision::Allow
        );

        // Above threshold but no warmed-up tracker: limit infinite, Allow.
        tick_until_engaged(&mgr, 90.0);
        assert_eq!(
            mgr.admission_decision(is_read, &spike_limiter),
            AdmissionDecision::Allow
        );

        // Warm up the tracker: 2 completed buckets. Set up BEFORE calling
        // online_adjust_resource_quota so historical_rate() is non-zero when the
        // limiter rate is configured.
        {
            let entry = mgr.ru_trackers.get("spike").unwrap();
            let mut guard = entry.lock().unwrap();
            guard.0.record_at(6000, t0 + 30);
            guard.0.record_at(0, t0 + 60); // close bucket 0: 6000 RU (baseline)
            guard.0.record_at(12000, t0 + 90); // open bucket: 12000 RU spike (left open)
            // historical ≈ 6000/30 = 200 RU/s (only completed buckets)
        }
        // ...and a spike in the last tick, giving current ≈ 400 RU/s.
        stage_open_bucket(&mgr, "spike", 4_000);
        // bg_cpu_at_floor must be true for the throttle branch to fire.
        mgr.set_bg_cpu_at_floor(true);
        tick_until_engaged(&mgr, 90.0);
        // Consume a burst well above the rate to build token-bucket debt.
        {
            let entry = mgr.ru_trackers.get("spike").unwrap();
            let guard = entry.lock().unwrap();
            // 10_000 µs consumed against ~133 RU/s rate → several seconds of debt.
            guard.1.consume(
                Duration::from_micros(10_000),
                IoBytes::default(),
                false,
                true,
            );
        }
        // Debt is non-zero → Delay.
        assert!(matches!(
            mgr.admission_decision(is_read, &spike_limiter),
            AdmissionDecision::Delay(_)
        ));
        // One slot acquired above; release it.
        mgr.release_delay_slot();

        // Exhaust the delay slots: acquire 10 (the configured max).
        for _ in 0..10 {
            assert!(matches!(
                mgr.admission_decision(is_read, &spike_limiter),
                AdmissionDecision::Delay(_)
            ));
        }
        // 11th request: over the limit → Reject.
        assert_eq!(
            mgr.admission_decision(is_read, &spike_limiter),
            AdmissionDecision::Reject
        );
        // Release all slots.
        for _ in 0..10 {
            mgr.release_delay_slot();
        }

        // Above the leeway threshold: no recovery, so requests still delay.
        mgr.online_adjust_resource_quota(75.0);
        assert!(matches!(
            mgr.admission_decision(is_read, &spike_limiter),
            AdmissionDecision::Delay(_)
        ));

        mgr.release_delay_slot();

        // Below it: the limit ramps a step per tick until lifted to infinity.
        for _ in 0..60 {
            mgr.online_adjust_resource_quota(50.0);
        }
        assert_eq!(
            mgr.admission_decision(is_read, &spike_limiter),
            AdmissionDecision::Allow
        );
    }

    #[test]
    fn test_current_rate_needs_no_warm_up() {
        let t0: u64 = 1_000_000;
        let mut tr = RuTracker::new(t0, 30);
        // A steady 100 RU/s: the open bucket is measured over its elapsed.
        for i in 0..10 {
            tr.record_at(100, t0 + i);
        }
        tr.refresh_cached_current_rate(t0 + 10);
        assert_eq!(tr.current_rate(), 100.0);
        assert_eq!(tr.completed, 0, "no bucket needs to have closed");

        // Reading again in the same tick is free: derived, not consumed.
        assert_eq!(tr.current_rate(), 100.0);
        tr.refresh_cached_current_rate(t0 + 10);
        assert_eq!(tr.current_rate(), 100.0, "a refresh must be idempotent");
    }

    #[test]
    fn test_current_rate_does_not_follow_a_single_tick_of_traffic() {
        let t0: u64 = 1_000_000;
        let mut tr = RuTracker::new(t0, 30);
        // One closed bucket at a steady 100 RU/s.
        tr.record_at(3000, t0 + 15);
        tr.record_at(0, t0 + 30);
        tr.refresh_cached_current_rate(t0 + 30);
        assert!((tr.current_rate() - 100.0).abs() < 0.01);

        // A 200 RU/s burst for one tick moves the 40s window to 125, not 200.
        tr.record(2_000);
        tr.refresh_cached_current_rate(t0 + 40);
        assert!(
            (tr.current_rate() - 125.0).abs() < 0.01,
            "expected the 40s average, got {}",
            tr.current_rate()
        );
    }

    #[test]
    fn test_lifecycle_zero_history_tenant_spikes_alone_and_both_recover() {
        // tenant1 idle, tenant2 steady at 100. tenant1 jumps to 1000.
        let mgr = ResourceGroupManager::new(Config::default());
        let t0 = RuTracker::now_secs();
        mgr.set_bg_cpu_at_floor(true);
        seed_tracker(&mgr, "tenant1", 0.0, 1000.0, t0);
        seed_tracker(&mgr, "tenant2", 100.0, 100.0, t0);

        tick(&mgr, 90.0);
        let noisy = mgr.noisy_groups();
        assert!(
            noisy.contains("tenant1") && noisy.len() == 1,
            "the spike is tenant1's alone: {noisy:?}"
        );
        // No history means a target of zero, so the step is unclamped.
        assert!(
            (limit_of(&mgr, "tenant1") - 1000.0 * THROTTLE_DECREASE_FACTOR).abs() < 1.0,
            "one decrease step off 1000: {}",
            limit_of(&mgr, "tenant1")
        );
        assert!(
            limit_of(&mgr, "tenant2").is_infinite(),
            "not named, untouched"
        );

        // It slows down, and its trailing average has now absorbed the spike.
        set_sampled_rate(&mgr, "tenant1", 10.0);
        set_baseline(&mgr, "tenant1", 500.0);
        for _ in 1..=3 {
            tick(&mgr, 50.0);
        }
        assert!(
            mgr.select_noisy_groups(PEAK_CPU_PCT).is_empty(),
            "neither tenant is noisy once the load is back down"
        );
        assert!(limit_of(&mgr, "tenant1").is_infinite());
        assert!(limit_of(&mgr, "tenant2").is_infinite());
    }

    #[test]
    fn test_zero_baseline_tenant_is_both_throttled_and_deprioritized() {
        // No baseline is a target of zero, not an exemption: both actuators.
        let mut cfg = Config::default();
        cfg.enable_fair_scheduling = true;
        let mgr = ResourceGroupManager::new(cfg);
        mgr.add_resource_group(new_resource_group_ru("fresh".into(), 1000, MEDIUM_PRIORITY));
        let ctl = mgr.derive_controller("read".into(), true);
        let t0 = RuTracker::now_secs();
        mgr.set_bg_cpu_at_floor(true);
        seed_tracker(&mgr, "fresh", 0.0, 1000.0, t0);

        tick(&mgr, 90.0);
        assert!(mgr.noisy_groups().contains("fresh"), "named");
        assert!(
            limit_of(&mgr, "fresh").is_finite(),
            "and throttled: a zero target does not clamp the decrease"
        );

        mgr.deprioritize_over_quota_groups();
        assert!(
            ctl.resource_consumptions
                .read()
                .get(b"fresh".as_ref())
                .unwrap()
                .is_over_baseline
                .load(Ordering::Relaxed),
            "the scheduler is the one actuator that does reach it"
        );
    }

    #[test]
    fn test_has_noisy_groups_mirrors_the_set() {
        let mgr = ResourceGroupManager::new(Config::default());
        let t0 = RuTracker::now_secs();
        mgr.set_bg_cpu_at_floor(true);
        seed_tracker(&mgr, "tenant1", 100.0, 1000.0, t0);
        assert!(!mgr.has_noisy_groups(), "nothing named yet");

        tick(&mgr, 90.0);
        assert!(mgr.noisy_groups().contains("tenant1"));
        assert!(mgr.has_noisy_groups(), "the mirror follows the write");

        mgr.set_noisy_groups(HashSet::new());
        assert!(!mgr.has_noisy_groups(), "an empty write reads as not noisy");

        mgr.set_noisy_groups(HashSet::from(["tenant1".to_owned()]));
        assert!(mgr.has_noisy_groups());

        // The scheduler releasing alone is not enough while the limit stands.
        mgr.reset_group_priorities();
        assert!(mgr.has_noisy_groups(), "still throttled, so still named");

        // Hand the limit back and the next release clears both together.
        mgr.ru_trackers
            .get("tenant1")
            .unwrap()
            .lock()
            .unwrap()
            .1
            .get_limiter(ResourceType::Cpu)
            .set_rate_limit(f64::INFINITY);
        mgr.reset_group_priorities();
        assert!(
            !mgr.has_noisy_groups(),
            "nothing holds anything, so the set and the mirror clear together"
        );
        assert!(mgr.noisy_groups().is_empty());
    }

    #[test]
    fn test_the_throttle_ends_the_episode_without_the_read_pool() {
        // The read pool's release runs on its own clock and may never come.
        let mgr = ResourceGroupManager::new(Config::default());
        let t0 = RuTracker::now_secs();
        mgr.set_bg_cpu_at_floor(true);
        seed_tracker(&mgr, "spike", 100.0, 1000.0, t0);

        tick(&mgr, 90.0);
        assert!(mgr.has_noisy_groups(), "named and clamped");
        assert!(limit_of(&mgr, "spike").is_finite());

        // A named group may not be clamped yet, so no clear while live.
        mgr.set_bg_cpu_at_floor(true);
        tick(&mgr, 90.0);
        assert!(mgr.has_noisy_groups(), "still under pressure");

        // Quiet node: the throttle ramps the limit back to unlimited.
        set_sampled_rate(&mgr, "spike", 100.0);
        for _ in 0..40 {
            tick(&mgr, 50.0);
        }
        assert!(limit_of(&mgr, "spike").is_infinite(), "limit handed back");
        assert!(
            !mgr.has_noisy_groups(),
            "and the episode ends with it, with no read pool involved"
        );
        assert!(mgr.noisy_groups().is_empty());
    }

    #[test]
    fn test_lifecycle_baseline_catching_up_does_not_release_the_culprit() {
        // One of three spikes, and its own average then rises to absorb it.
        let mgr = ResourceGroupManager::new(Config::default());
        let t0 = RuTracker::now_secs();
        mgr.set_bg_cpu_at_floor(true);
        seed_tracker(&mgr, "tenant1", 100.0, 1000.0, t0);
        seed_tracker(&mgr, "tenant2", 200.0, 200.0, t0);
        seed_tracker(&mgr, "tenant3", 300.0, 300.0, t0);

        tick(&mgr, 90.0);
        assert!(mgr.noisy_groups().contains("tenant1"));
        assert_eq!(
            baseline_of(&mgr, "tenant1"),
            Some(100.0),
            "frozen pre-spike"
        );
        let first = limit_of(&mgr, "tenant1");
        assert!(first.is_finite(), "throttled, since it has history");

        // The live average catches up to the elevated rate.
        set_baseline(&mgr, "tenant1", 1000.0);
        tick(&mgr, 90.0);
        assert!(
            mgr.noisy_groups().contains("tenant1"),
            "the frozen baseline keeps it named while its rate is still up"
        );
        assert!(limit_of(&mgr, "tenant1") < first, "and it keeps tightening");
        assert!(!mgr.noisy_groups().contains("tenant2"));
        assert!(!mgr.noisy_groups().contains("tenant3"));

        // Recovery: load back to its (now higher) baseline, CPU below leeway.
        set_sampled_rate(&mgr, "tenant1", 1000.0);
        for _ in 2..=40 {
            tick(&mgr, 50.0);
        }
        assert!(
            limit_of(&mgr, "tenant1").is_infinite(),
            "the limit is handed back"
        );
        assert!(
            mgr.select_noisy_groups(PEAK_CPU_PCT).is_empty(),
            "and nobody is noisy any more"
        );
    }

    #[test]
    fn test_lifecycle_a_throttled_culprit_keeps_the_blame_off_a_small_spike() {
        // tenant1 is held and its relief covers the target: spare tenant2.
        let mgr = ResourceGroupManager::new(Config::default());
        let t0 = RuTracker::now_secs();
        mgr.set_bg_cpu_at_floor(true);
        seed_tracker(&mgr, "tenant1", 300.0, 3000.0, t0);
        seed_tracker(&mgr, "tenant2", 100.0, 100.0, t0);

        tick(&mgr, 90.0);
        assert!(
            mgr.noisy_groups().contains("tenant1") && mgr.noisy_groups().len() == 1,
            "tenant1 alone"
        );

        // The throttle worked: tenant1 in-gate, tenant2 just past its own.
        set_sampled_rate(&mgr, "tenant1", 300.0);
        set_sampled_rate(&mgr, "tenant2", 130.0);
        tick(&mgr, 90.0);

        let noisy = mgr.noisy_groups();
        assert!(
            noisy.contains("tenant1"),
            "still held, so still named: {noisy:?}"
        );
        // One tick over its gate is not evidence, whatever else is going on.
        assert!(!noisy.contains("tenant2"), "{noisy:?}");

        // Confirmed on the second tick, and still spared: relief covers it.
        tick(&mgr, 90.0);
        let noisy = mgr.noisy_groups();
        assert!(noisy.contains("tenant1"), "{noisy:?}");
        assert!(
            !noisy.contains("tenant2"),
            "tenant1's relief covers the target, so the small riser is not \
             taken to meet it: {noisy:?}"
        );
        assert!(limit_of(&mgr, "tenant2").is_infinite(), "and not throttled");
    }

    #[test]
    fn test_the_cached_verdict_keeps_a_group_the_throttle_has_pushed_back_down() {
        // The cache is overwritten each pressured tick, so it must stay named.
        let mgr = ResourceGroupManager::new(Config::default());
        let t0 = RuTracker::now_secs();
        seed_tracker(&mgr, "spike", 100.0, 1000.0, t0);

        mgr.set_noisy_groups(mgr.select_noisy_groups(PEAK_CPU_PCT));
        assert!(
            mgr.noisy_groups().contains("spike"),
            "named on the first tick"
        );
        set_backpressure(&mgr, "spike", true, true);

        // Next tick: the throttle has worked and it is back inside its gate.
        set_sampled_rate(&mgr, "spike", 100.0);
        mgr.set_noisy_groups(mgr.select_noisy_groups(PEAK_CPU_PCT));
        assert!(
            mgr.noisy_groups().contains("spike"),
            "still held, so the cache must still name it"
        );
    }

    #[test]
    fn test_a_held_group_still_over_its_gate_is_credited_not_ignored() {
        // Held, counter cleared, still above its gate: its rate still counts.
        let mgr = ResourceGroupManager::new(Config::default());
        let t0 = RuTracker::now_secs();
        seed_tracker(&mgr, "culprit", 300.0, 3000.0, t0);
        seed_tracker(&mgr, "neighbour", 100.0, 130.0, t0);
        {
            let entry = mgr.ru_trackers.get("culprit").unwrap();
            let mut guard = entry.lock().unwrap();
            guard.0.over_baseline_ticks = 0;
        }
        set_backpressure(&mgr, "culprit", true, true);

        let noisy = mgr.select_noisy_groups(PEAK_CPU_PCT);
        assert!(noisy.contains("culprit"), "held, so named: {noisy:?}");
        assert!(
            !noisy.contains("neighbour"),
            "the held group's rate covers the target, so the neighbour is not \
             taken to meet it: {noisy:?}"
        );
    }

    /// `small` moved 10x above its own history but is tiny; `big` is largest.
    fn seed_mover_and_hog(mgr: &ResourceGroupManager, t0: u64) {
        seed_tracker(mgr, "big", 990.0, 1000.0, t0);
        seed_tracker(mgr, "small", 10.0, 100.0, t0);
        mgr.set_bg_cpu_at_floor(true);
    }

    #[test]
    fn test_baseline_detection_blames_the_group_that_moved() {
        let mgr = ResourceGroupManager::new(Config::default());
        let t0 = RuTracker::now_secs();
        seed_mover_and_hog(&mgr, t0);

        mgr.online_adjust_resource_quota_at(90.0, t0);
        assert!(
            mgr.noisy_groups().contains("small"),
            "10x its own baseline outranks a larger group sitting on its: {:?}",
            mgr.noisy_groups()
        );
    }

    #[test]
    fn test_current_usage_detection_blames_the_biggest_consumer() {
        // Zeroing the baseline *is* the mode: the ranking is by consumption.
        let cfg = Config {
            noisy_detection: NoisyDetection::CurrentUsage,
            ..Default::default()
        };
        let mgr = ResourceGroupManager::new(cfg);
        let t0 = RuTracker::now_secs();
        seed_mover_and_hog(&mgr, t0);

        mgr.online_adjust_resource_quota_at(90.0, t0);
        assert_eq!(
            baseline_of(&mgr, "big"),
            Some(990.0),
            "the mode ignores history for ranking without discarding it"
        );
        assert_eq!(baseline_of(&mgr, "small"), Some(10.0));

        let noisy = mgr.noisy_groups();
        assert!(
            noisy.contains("big") && !noisy.contains("small"),
            "the biggest consumer is blamed, not the biggest mover: {noisy:?}"
        );

        // Ranking ignores the baseline, so this is one step off consumption.
        let limit = limit_of(&mgr, "big");
        assert!(
            (limit - 1000.0 * THROTTLE_DECREASE_FACTOR).abs() < 1.0,
            "expected one decrease step off the sampled rate, got {limit}"
        );
        assert!(limit_of(&mgr, "small").is_infinite());
    }

    #[test]
    fn test_switching_to_baseline_uses_the_history_current_usage_kept() {
        let cfg = Config {
            noisy_detection: NoisyDetection::CurrentUsage,
            ..Default::default()
        };
        let mgr = ResourceGroupManager::new(cfg);
        let t0 = RuTracker::now_secs();
        seed_mover_and_hog(&mgr, t0);

        mgr.online_adjust_resource_quota_at(90.0, t0);
        assert!(mgr.noisy_groups().contains("big"), "biggest consumer first");

        // Switched mid-episode: the baseline was recorded all along, so the
        // new policy judges on it this tick instead of re-learning a window.
        mgr.get_config()
            .update(|c| -> Result<(), ()> {
                c.noisy_detection = NoisyDetection::Baseline;
                Ok(())
            })
            .unwrap();
        mgr.online_adjust_resource_quota_at(90.0, t0 + 10);

        assert_eq!(
            baseline_of(&mgr, "big"),
            Some(990.0),
            "sampled history, not a value the other mode stated"
        );
        let entry = mgr.ru_trackers.get("big").unwrap();
        let guard = entry.lock().unwrap();
        assert_eq!(
            candidate_baseline(&guard.0, NoisyDetection::Baseline, 1.2),
            None,
            "sitting on its own baseline, so no longer a candidate"
        );
    }

    #[test]
    fn test_strict_baseline_spares_a_group_with_no_history() {
        let cfg = Config {
            noisy_detection: NoisyDetection::Baseline,
            ..Default::default()
        };
        let mgr = ResourceGroupManager::new(cfg);
        let t0 = RuTracker::now_secs();
        // Loading the node hard, but with no quiet window behind it.
        seed_tracker(&mgr, "cold", 0.0, 1000.0, t0);
        clear_baseline(&mgr, "cold");
        mgr.set_bg_cpu_at_floor(true);

        mgr.online_adjust_resource_quota_at(90.0, t0);
        assert!(
            mgr.noisy_groups().is_empty(),
            "strict baseline blames nobody it has no history for: {:?}",
            mgr.noisy_groups()
        );
        assert!(limit_of(&mgr, "cold").is_infinite(), "and throttles nobody");
    }

    #[test]
    fn test_fallback_blames_a_group_with_no_history() {
        // Same fixture, default policy: the pre-existing behaviour.
        let mgr = ResourceGroupManager::default();
        let t0 = RuTracker::now_secs();
        seed_tracker(&mgr, "cold", 0.0, 1000.0, t0);
        clear_baseline(&mgr, "cold");
        mgr.set_bg_cpu_at_floor(true);

        mgr.online_adjust_resource_quota_at(90.0, t0);
        assert!(
            mgr.noisy_groups().contains("cold"),
            "no baseline reads as zero, so its whole rate is excess: {:?}",
            mgr.noisy_groups()
        );
    }

    #[test]
    fn test_a_group_over_its_target_for_one_tick_is_not_blamed() {
        let mgr = ResourceGroupManager::default();
        let t0 = RuTracker::now_secs();
        seed_tracker(&mgr, "spike", 100.0, 1000.0, t0);
        let burst_factor = 1.0 + mgr.get_config().value().baseline_burst_pct / 100.0;
        let tick = || {
            mgr.ru_trackers
                .get("spike")
                .unwrap()
                .lock()
                .unwrap()
                .0
                .refresh_engagement_ticks(burst_factor, true, false)
        };
        // Undo the fixture's claim, so the counter starts cold.
        mgr.ru_trackers
            .get("spike")
            .unwrap()
            .lock()
            .unwrap()
            .0
            .over_baseline_ticks = 0;

        tick();
        assert!(
            mgr.select_noisy_groups(PEAK_CPU_PCT).is_empty(),
            "one tick over target is not evidence"
        );

        tick();
        let noisy = mgr.select_noisy_groups(PEAK_CPU_PCT);
        assert!(
            noisy.contains("spike") && noisy.len() == 1,
            "two consecutive ticks must blame the group, got {noisy:?}"
        );
    }

    #[test]
    fn test_a_score_hovering_on_the_threshold_keeps_the_evidence() {
        // Prevents: a score alternating over the threshold wiping the count.
        let mgr = ResourceGroupManager::default();
        let t0 = RuTracker::now_secs();
        seed_tracker(&mgr, "spike", 100.0, 1000.0, t0);
        let burst_factor = 1.0 + mgr.get_config().value().baseline_burst_pct / 100.0;
        let entry = mgr.ru_trackers.get("spike").unwrap();
        let mut guard = entry.lock().unwrap();
        guard.0.over_baseline_ticks = 0;

        // Above the threshold: evidence.
        guard.0.refresh_engagement_ticks(burst_factor, true, false);
        assert_eq!(guard.0.over_baseline_ticks, 1);

        // Below the threshold but above the leeway threshold: hold.
        guard.0.refresh_engagement_ticks(burst_factor, false, false);
        assert_eq!(
            guard.0.over_baseline_ticks, 1,
            "the band between the thresholds must hold, not wipe"
        );

        guard.0.refresh_engagement_ticks(burst_factor, true, false);
        assert!(
            guard.0.over_baseline_ticks >= MIN_ENGAGE_TICKS,
            "so the next loaded tick confirms instead of starting over"
        );
    }

    #[test]
    fn test_pressure_clearing_wipes_the_evidence() {
        let mgr = ResourceGroupManager::default();
        let t0 = RuTracker::now_secs();
        seed_tracker(&mgr, "spike", 100.0, 1000.0, t0);
        let burst_factor = 1.0 + mgr.get_config().value().baseline_burst_pct / 100.0;
        let entry = mgr.ru_trackers.get("spike").unwrap();
        let mut guard = entry.lock().unwrap();
        assert!(
            guard.0.over_baseline_ticks >= MIN_ENGAGE_TICKS,
            "fixture starts blamed"
        );

        // Below leeway the node is fine, so the group is not worth blaming.
        guard.0.refresh_engagement_ticks(burst_factor, false, true);
        assert_eq!(guard.0.over_baseline_ticks, 0);
    }

    #[test]
    fn test_the_tick_wires_the_load_bands_into_the_candidacy_counter() {
        // Drives the real entry point: threshold 70, so leeway is 63.
        let mgr = ResourceGroupManager::default();
        let t0 = RuTracker::now_secs();
        seed_tracker(&mgr, "spike", 100.0, 1000.0, t0);
        let count = |mgr: &ResourceGroupManager| {
            mgr.ru_trackers
                .get("spike")
                .unwrap()
                .lock()
                .unwrap()
                .0
                .over_baseline_ticks
        };
        mgr.ru_trackers
            .get("spike")
            .unwrap()
            .lock()
            .unwrap()
            .0
            .over_baseline_ticks = 0;

        // Background has not yielded, but the evidence still has to accrue.
        mgr.set_bg_cpu_at_floor(false);
        mgr.online_adjust_resource_quota_at(90.0, t0);
        assert_eq!(count(&mgr), 1);
        mgr.online_adjust_resource_quota_at(90.0, t0);
        assert_eq!(
            count(&mgr),
            MIN_ENGAGE_TICKS,
            "the background squeeze must not wipe the evidence"
        );
        assert!(
            mgr.noisy_groups().is_empty(),
            "but no group may be blamed before background is at its floor"
        );

        // Between the thresholds: held, so hovering cannot erase evidence.
        mgr.online_adjust_resource_quota_at(66.0, t0);
        assert_eq!(count(&mgr), MIN_ENGAGE_TICKS, "the band must hold");

        // Below the leeway threshold the node is genuinely fine.
        mgr.online_adjust_resource_quota_at(50.0, t0);
        assert_eq!(count(&mgr), 0);
    }

    #[test]
    fn test_a_tick_inside_the_target_restarts_the_group_count() {
        let mgr = ResourceGroupManager::default();
        let t0 = RuTracker::now_secs();
        seed_tracker(&mgr, "spike", 100.0, 1000.0, t0);
        let burst_factor = 1.0 + mgr.get_config().value().baseline_burst_pct / 100.0;

        let entry = mgr.ru_trackers.get("spike").unwrap();
        let mut guard = entry.lock().unwrap();
        assert!(
            guard.0.over_baseline_ticks >= MIN_ENGAGE_TICKS,
            "fixture starts blamed"
        );
        // A quiet tick raised its baseline, so this tick is inside target.
        guard.0.quiet_baseline = Some(10_000.0);
        guard.0.refresh_engagement_ticks(burst_factor, true, false);
        assert_eq!(
            guard.0.over_baseline_ticks, 0,
            "a tick inside the target must clear the count outright"
        );
    }

    #[test]
    fn test_read_pool_historical_cpu_cold_tracker() {
        let mgr = ResourceGroupManager::default();
        let t0 = RuTracker::now_secs();
        // Cold tracker → historical rate 0 → 0.0 cores.
        let historical = mgr.record_read_pool_cpu_at(8.0, 10.0, t0);
        assert_eq!(historical, 0.0);
    }

    /// A sustained 1 core, then the pool's own window (4 x 30s) of quiet.
    fn seed_read_pool_floor(mgr: &ResourceGroupManager, t0: u64) -> (f64, u64) {
        {
            let mut tracker = mgr.read_pool_cpu_tracker.lock().unwrap();
            for i in 1..=5 {
                tracker.record_at(30_000_000, t0 + 30 * i);
            }
            tracker.refresh_cached_historical_rate(t0, t0 + 150);
        }
        let quiet = mgr
            .read_pool_cpu_tracker
            .lock()
            .unwrap()
            .cached_historical_rate
            / 1e6;
        assert!(quiet > 0.0 && quiet < 6.8, "{}", quiet);
        let now = t0 + 150;
        mgr.adjust_group_scheduling_at(10.0, false, now);
        assert_eq!(
            mgr.quiet_read_pool_floor(),
            None,
            "one quiet tick is not a window"
        );
        mgr.adjust_group_scheduling_at(10.0, false, now + 120);
        let floor = mgr
            .quiet_read_pool_floor()
            .expect("a full quiet window establishes the floor");
        assert!(
            (floor - quiet).abs() < 1e-9,
            "floor {} should be the pre-overload {}",
            floor,
            quiet
        );
        (floor, now + 120)
    }

    fn read_pool_live_floor(mgr: &ResourceGroupManager) -> f64 {
        mgr.read_pool_cpu_tracker
            .lock()
            .unwrap()
            .cached_historical_rate
            / 1e6
    }

    #[test]
    fn test_read_pool_floor_holds_through_an_overload() {
        // Without the gate the floor climbs with the load and stalls it.
        let cfg = Config {
            historical_usage_window_mins: 2,
            enable_fair_scheduling: true,
            ..Default::default()
        };
        let mgr = ResourceGroupManager::new(cfg);
        let (floor, engaged) = seed_read_pool_floor(&mgr, mgr.start_secs);

        mgr.set_bg_cpu_at_floor(true);
        mgr.adjust_group_scheduling_at(95.0, true, engaged);
        assert!(mgr.read_pool_cpu_pressure() > 0.0);

        // 8 cores: the average climbs, the floor does not, so it steps down.
        let mut target = f64::INFINITY;
        for i in 1..=6 {
            target = mgr.compute_read_pool_target_cpu_at(8.0, 10.0, engaged + 10 * i);
        }
        assert!(
            (target - 6.8).abs() < 0.01,
            "ratchet should hold at 0.85 * 8.0 above the floor, got {}",
            target
        );
        assert!(
            read_pool_live_floor(&mgr) > floor,
            "the live average should have absorbed the overload"
        );
        assert_eq!(
            mgr.quiet_read_pool_floor(),
            Some(floor),
            "the floor must not move while overload is engaged"
        );
    }

    #[test]
    fn test_read_pool_floor_is_not_re_taken_until_the_episode_ages_out() {
        // The window after recovery is the hazard: the episode is still held.
        let cfg = Config {
            historical_usage_window_mins: 2,
            enable_fair_scheduling: true,
            ..Default::default()
        };
        let mgr = ResourceGroupManager::new(cfg);
        let (floor, engaged) = seed_read_pool_floor(&mgr, mgr.start_secs);

        mgr.set_bg_cpu_at_floor(true);
        mgr.adjust_group_scheduling_at(95.0, true, engaged);
        for i in 1..=6 {
            mgr.compute_read_pool_target_cpu_at(8.0, 10.0, engaged + 10 * i);
        }
        let contaminated = read_pool_live_floor(&mgr);
        assert!(contaminated > floor, "tracker should be contaminated");

        let recovered = engaged + 60;
        mgr.adjust_group_scheduling_at(10.0, false, recovered);
        assert_eq!(
            mgr.quiet_read_pool_floor(),
            Some(floor),
            "the contaminated average must not be taken at the moment of recovery"
        );
        mgr.adjust_group_scheduling_at(10.0, false, recovered + 119);
        assert_eq!(mgr.quiet_read_pool_floor(), Some(floor));

        mgr.adjust_group_scheduling_at(10.0, false, recovered + 120);
        assert_ne!(
            mgr.quiet_read_pool_floor(),
            Some(floor),
            "a full quiet window re-takes it, with no latch to drop"
        );
    }

    #[test]
    fn test_read_pool_floor_is_not_taken_in_the_mid_range_band() {
        // Between the quiet gate (59.5) and the threshold (70): not quiet.
        let cfg = Config {
            historical_usage_window_mins: 2,
            enable_fair_scheduling: true,
            ..Default::default()
        };
        let mgr = ResourceGroupManager::new(cfg);
        let t0 = mgr.start_secs;
        {
            let mut tracker = mgr.read_pool_cpu_tracker.lock().unwrap();
            for i in 1..=5 {
                tracker.record_at(30_000_000, t0 + 30 * i);
            }
            tracker.refresh_cached_historical_rate(t0, t0 + 150);
        }
        let now = t0 + 150;

        mgr.adjust_group_scheduling_at(65.0, false, now);
        mgr.adjust_group_scheduling_at(65.0, false, now + 1000);
        assert_eq!(
            mgr.quiet_read_pool_floor(),
            None,
            "the mid-range band is not quiet, however long it lasts"
        );

        // The run starts here, not before.
        mgr.adjust_group_scheduling_at(10.0, false, now + 1000);
        assert_eq!(mgr.quiet_read_pool_floor(), None);
        mgr.adjust_group_scheduling_at(10.0, false, now + 1120);
        assert!(
            mgr.quiet_read_pool_floor().is_some(),
            "a window of quiet from that point establishes it"
        );
    }

    #[test]
    fn test_read_pool_historical_cpu_matches_usage() {
        // Small window (minimum 2 min = 4 buckets = 120s) so a handful of
        // directly-seeded buckets fully cover it, giving an exact,
        // non-ramping historical rate to assert against.
        let cfg = Config {
            historical_usage_window_mins: 2,
            ..Default::default()
        };
        let mgr = ResourceGroupManager::new(cfg);
        let t0 = mgr.start_secs;

        // Seed 4 fully-completed 30s buckets at a sustained 4 cores of usage
        // (4 cores * 30s * 1_000_000 us/s = 120_000_000 us per bucket). Each
        // `record_at` call commits the *previous* call's contribution to a
        // bucket, so a 5th call is needed to flush the 4th bucket closed.
        {
            let mut tracker = mgr.read_pool_cpu_tracker.lock().unwrap();
            tracker.record_at(120_000_000, t0 + 30);
            tracker.record_at(120_000_000, t0 + 60);
            tracker.record_at(120_000_000, t0 + 90);
            tracker.record_at(120_000_000, t0 + 120);
            tracker.record_at(120_000_000, t0 + 150);
        }
        // Uptime 150s >= window 120s, so: 480_000_000 / 120 = 4 cores.
        let historical = mgr.record_read_pool_cpu_at(4.0, 30.0, t0 + 150);
        assert_eq!(historical, 4.0);
    }

    /// RU in the open bucket, where an arrival charge lands before a tick.
    fn open_bucket(mgr: &ResourceGroupManager, name: &str) -> u64 {
        mgr.ru_trackers
            .get(name)
            .unwrap()
            .lock()
            .unwrap()
            .0
            .current_bucket
            .load(Ordering::Relaxed)
    }

    #[test]
    fn test_controller_can_fall_back_after_pd_deletes_default() {
        for read_scheduler in [ReadScheduler::Legacy, ReadScheduler::GroupFair] {
            let mgr = ResourceGroupManager::new(Config {
                read_scheduler,
                ..Config::default()
            });
            mgr.remove_resource_group(DEFAULT_RESOURCE_GROUP_NAME);
            let controller = mgr.derive_controller("late-controller".into(), true);
            let before = controller.resource_group(b"default").current_vt();
            controller.consume(b"unknown", ResourceConsumeType::IoBytes(100));
            assert!(controller.resource_group(b"default").current_vt() > before);
        }
    }

    #[test]
    fn test_read_pool_remote_penalty_config() {
        use online_config::{ConfigChange, ConfigManager, ConfigValue};

        use crate::config::ResourceContrlCfgMgr;

        assert!(Config::default().enable_read_pool_remote_penalty);
        let mgr = ResourceGroupManager::new(Config {
            enable_read_pool_remote_penalty: false,
            ..Config::default()
        });
        let mut config_mgr = ResourceContrlCfgMgr::new(mgr.get_config().clone());
        let read_pool = mgr.derive_controller(UNIFIED_READ_POOL_THREAD.into(), true);
        // The transaction scheduler also passes is_read = true.
        let scheduler = mgr.derive_controller("scheduler-worker-pool".into(), true);
        let group = b"tenant";
        mgr.add_resource_group(new_resource_group_ru(
            "tenant".into(),
            1000,
            MEDIUM_PRIORITY,
        ));

        let mut ctx = ResourceControlContext::default();
        ctx.resource_group_name = "tenant".into();
        ctx.mut_penalty().total_cpu_time_ms = 1.5;
        ctx.mut_penalty().write_bytes = 200.0;
        let weight = read_pool.resource_group(group).weight;
        let remote_vt = (1500 + 200) * weight;
        let check_charge = |expected_remote_vt| {
            let read_vt = read_pool.resource_group(group).current_vt();
            let scheduler_vt = scheduler.resource_group(group).current_vt();
            read_pool.consume(
                group,
                ResourceConsumeType::CpuTime(Duration::from_micros(10)),
            );
            mgr.consume_penalty(&ctx, "");
            assert_eq!(
                read_pool.resource_group(group).current_vt() - read_vt,
                10 * weight + expected_remote_vt
            );
            assert_eq!(
                scheduler.resource_group(group).current_vt() - scheduler_vt,
                remote_vt
            );
        };

        check_charge(0);
        for enabled in [true, false] {
            let mut change = ConfigChange::new();
            change.insert(
                "enable_read_pool_remote_penalty".into(),
                ConfigValue::Bool(enabled),
            );
            config_mgr.dispatch(change).unwrap();
            mgr.refresh_cached_config();
            check_charge(if enabled { remote_vt } else { 0 });
        }
    }

    /// The arrival cost is read from a cache, which has to track the config.
    #[test]
    fn test_request_base_cost_follows_config() {
        let mut cfg = Config::default();
        cfg.request_base_cost_micros = 70;
        let mgr = ResourceGroupManager::new(cfg);

        let mut ctx = ResourceControlContext::default();
        ctx.resource_group_name = DEFAULT_RESOURCE_GROUP_NAME.to_owned();
        mgr.consume_penalty(&ctx, "");
        assert_eq!(open_bucket(&mgr, DEFAULT_RESOURCE_GROUP_NAME), 70);

        mgr.get_config()
            .update::<_, _, ()>(|c| {
                c.request_base_cost_micros = 0;
                Ok(())
            })
            .unwrap();
        mgr.refresh_cached_config();
        mgr.consume_penalty(&ctx, "");
        assert_eq!(
            open_bucket(&mgr, DEFAULT_RESOURCE_GROUP_NAME),
            70,
            "0 disables the charge"
        );
    }

    /// A background-routed request must not also pay the arrival cost.
    #[test]
    fn test_request_base_cost_skips_background_requests() {
        let mut cfg = Config::default();
        cfg.request_base_cost_micros = 50;
        let mgr = ResourceGroupManager::new(cfg);
        mgr.add_resource_group(new_background_resource_group_ru(
            "bg".into(),
            1000,
            LOW_PRIORITY,
            vec!["br".into()],
        ));

        let mut ctx = ResourceControlContext::default();
        ctx.resource_group_name = "bg".to_owned();

        // The last `_`-separated segment routes it to the background limiter.
        mgr.consume_penalty(&ctx, "external_Br_br");
        assert!(
            mgr.ru_trackers.get("bg").is_none(),
            "a background request must not open a foreground tracker"
        );

        // Same group, a source that matches no configured job type.
        mgr.consume_penalty(&ctx, "external_Select_stmt");
        assert_eq!(open_bucket(&mgr, "bg"), 50);
    }

    /// An unconfigured name must not open a tracker of its own.
    #[test]
    fn test_request_base_cost_of_unknown_group_lands_on_default() {
        let mut cfg = Config::default();
        cfg.request_base_cost_micros = 40;
        let mgr = ResourceGroupManager::new(cfg);

        let mut ctx = ResourceControlContext::default();
        ctx.resource_group_name = "never-configured".to_owned();
        mgr.consume_penalty(&ctx, "");

        assert!(mgr.ru_trackers.get("never-configured").is_none());
        assert_eq!(open_bucket(&mgr, DEFAULT_RESOURCE_GROUP_NAME), 40);
    }

    /// The slot's lock-free counter and the tracker's must be the same one.
    #[test]
    fn test_slot_counter_is_the_trackers_own() {
        let mgr = ResourceGroupManager::default();
        mgr.record_ru_consumption("g", 9);

        let entry = mgr.ru_trackers.get("g").unwrap();
        // Written without the lock, read through it.
        assert_eq!(
            entry
                .lock()
                .unwrap()
                .0
                .current_bucket
                .load(Ordering::Relaxed),
            9
        );
        // And the other way round.
        entry.lock().unwrap().0.record(5);
        assert_eq!(entry.open_bucket.load(Ordering::Relaxed), 14);

        // A tick flushing the bucket must see both.
        entry
            .lock()
            .unwrap()
            .0
            .advance(RuTracker::now_secs() + RU_BUCKET_SECS);
        assert_eq!(entry.open_bucket.load(Ordering::Relaxed), 0);
    }

    /// The shared-read fast path and `entry()` must hit the same bucket.
    #[test]
    fn test_record_ru_consumption_creates_then_reuses_tracker() {
        let mgr = ResourceGroupManager::default();
        assert!(mgr.ru_trackers.get("g").is_none());

        mgr.record_ru_consumption("g", 5);
        assert_eq!(open_bucket(&mgr, "g"), 5);

        mgr.record_ru_consumption("g", 7);
        assert_eq!(open_bucket(&mgr, "g"), 12);
    }
}
