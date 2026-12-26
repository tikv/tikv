// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! The registry protects membership and excludes teardown, cancellation,
//! migration and eviction while producers or workers hold queue claims.
//! Both operations take the registry read lock first. Group and scheduling
//! locks never nest. The record shards are leaves in the lock order.
//! No task destructors in these sections or in YATP's parking callback.

use std::{
    cmp::Reverse,
    collections::BTreeSet,
    sync::{
        Arc, Mutex, RwLock, RwLockReadGuard, RwLockWriteGuard,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use collections::HashMap;
use crossbeam::utils::CachePadded;
use yatp::{
    queue::multilevel::{LEVEL_NUM, TaskLevelManager},
    task::future::TaskCell,
};

use super::{
    FairQueueConfig, FairQueueStats, GroupPolicy, MlfqPolicy, Shared, effective_priority,
    task::{FairTaskPermit, TaskRecord},
    task_queues::{GroupTasks, LEVEL_TIME_THRESHOLDS, LevelCursor, LevelSelector, PRIORITY_SLOTS},
};
use crate::task_reschedule::MAX_TIME_SLICE;

// Fixed-point weighted nanoseconds, separate from the CPU gate's token units.
// Scaling preserves small charges even when a group has a very large weight.
const VT_SCALE: u128 = 1 << 32;
// A group at this weight receives the configured base task cap. Smaller
// weights scale it down, subject to the floor and the configured maximum.
const GROUP_CAP_BASE_WEIGHT: u128 = 10_000;
// Applied before the configured maximum, which may itself be below this floor.
const MIN_SCALED_GROUP_TASKS: u128 = 64;
// Dispatch completion can free a slot without a new enqueue. Return Pending
// with a short retry so surplus YATP workers wait instead of spinning or
// treating runnable work as an empty queue.
const PARALLELISM_RETRY_INTERVAL: Duration = Duration::from_millis(1);
// (Effective business priority, stable resource-group identity).
// One resource group can participate in multiple priority domains.
pub(super) type QueueKey = (u32, u64);
type ReadyKey = (Reverse<u32>, u128, u64);

// Partition the ready index so both candidates are available without
// scanning groups or maintaining two copies of a changing rank. With a zero
// window all keys stay in the ordinary index, even across level changes.
#[derive(Default)]
struct ReadyQueues {
    ordinary: BTreeSet<ReadyKey>,
    level0: BTreeSet<ReadyKey>,
    advance_enabled: bool,
    policy: MlfqPolicy,
}

impl ReadyQueues {
    fn in_level0(&self, group: &GroupState, p: u32) -> bool {
        if !self.advance_enabled {
            return false;
        }
        let q = group.queue(p);
        // Random draws happen after election. A rotating queue can advance
        // only on a turn that actually serves level 0, including fallback.
        q.queued[0] > 0
            && (self.policy == MlfqPolicy::Random || q.cursor.next_level(&q.queued) == 0)
    }

    fn index(&mut self, level0: bool) -> &mut BTreeSet<ReadyKey> {
        if level0 {
            &mut self.level0
        } else {
            &mut self.ordinary
        }
    }

    // Ordinary winner and optional challenger, each looked up only once.
    fn heads(&self) -> Option<(ReadyKey, Option<ReadyKey>)> {
        let Some(&l0) = self.level0.first() else {
            return self.ordinary.first().map(|&head| (head, None));
        };
        match self.ordinary.first() {
            Some(&head) if head < l0 => Some((head, (head.0 == l0.0).then_some(l0))),
            _ => Some((l0, None)),
        }
    }

    fn is_empty(&self) -> bool {
        self.ordinary.is_empty() && self.level0.is_empty()
    }

    fn iter(&self) -> impl Iterator<Item = &ReadyKey> {
        self.ordinary.iter().chain(&self.level0)
    }

    // Eviction must respect the original order across both partitions.
    fn eviction_order(&self) -> impl Iterator<Item = &ReadyKey> {
        let mut a = self.ordinary.iter().rev().peekable();
        let mut b = self.level0.iter().rev().peekable();
        std::iter::from_fn(move || {
            if a.peek() >= b.peek() {
                a.next()
            } else {
                b.next()
            }
        })
    }
}

// Reservation and settlement use the same captured weight even if
// resource-group metadata changes during execution.
fn weighted_vt(cost: Duration, weight: u64) -> u128 {
    cost.as_nanos() * VT_SCALE / weight.max(1) as u128
}

// The reference is the settled VT of a group that has never run. Every
// group stays at or above it. Once a group is below the (monotone) cap,
// its distance to the reference halves at least once per tick. After 128
// ticks no bit of the original u128 difference remains.
const DECAY_HISTORY: u64 = u128::BITS as u64;

#[derive(Clone, Copy, Default)]
struct DecaySample {
    reference_vt: u128,
    cap_vt: u128,
}

struct VtDecay {
    epoch: u64,
    samples: Box<[DecaySample]>,
}

impl Default for VtDecay {
    fn default() -> Self {
        Self {
            epoch: 0,
            samples: vec![DecaySample::default(); DECAY_HISTORY as usize + 1].into_boxed_slice(),
        }
    }
}

impl VtDecay {
    fn sample(&self, epoch: u64) -> DecaySample {
        self.samples[(epoch % (DECAY_HISTORY + 1)) as usize]
    }

    fn advance(&mut self, epoch: u64, max_vt: u128, cap_vt: u128) {
        // A delayed timer only has the latest maximum and cap. After a
        // full history of identical samples all groups below the cap meet it.
        if epoch.saturating_sub(self.epoch) > DECAY_HISTORY {
            self.samples.fill(DecaySample {
                reference_vt: cap_vt,
                cap_vt,
            });
            self.epoch = epoch;
            return;
        }
        while self.epoch < epoch {
            let prev = self.sample(self.epoch).reference_vt;
            let reference_vt = (max_vt - ((max_vt - prev) >> 1)).min(cap_vt);
            self.epoch += 1;
            self.samples[(self.epoch % (DECAY_HISTORY + 1)) as usize] = DecaySample {
                reference_vt,
                cap_vt,
            };
        }
    }

    // Use each tick's cap, not the current cap. Touching one of two equal
    // groups between ticks must not change which one is ahead later.
    #[cold]
    fn apply(&self, since: u64, mut vt: u128) -> u128 {
        debug_assert!(since < self.epoch);
        let start = since.max(self.epoch.saturating_sub(DECAY_HISTORY));
        let first = self.sample(start);
        let latest = self.sample(self.epoch);
        if vt >= latest.cap_vt {
            return vt;
        }
        // Before the oldest retained sample a VT above its cap could
        // never have moved. All smaller VTs converge to the reference.
        if vt == first.reference_vt || (since < start && vt <= first.cap_vt) {
            return latest.reference_vt;
        }
        let mut reference = first.reference_vt;
        for epoch in start + 1..=self.epoch {
            let sample = self.sample(epoch);
            if vt <= sample.cap_vt {
                vt = (sample.reference_vt + ((vt - reference) >> 1)).min(sample.cap_vt);
            }
            reference = sample.reference_vt;
        }
        vt
    }
}

// All groups share the same high-water mark and the same protection
// against a single, disproportionately large weighted charge.
#[derive(Default)]
struct VtWindow {
    max_vt: u128,
    floor_cap_vt: u128,
    decay: VtDecay,
    lag: Duration,
    advance: Duration,
    precharge: Duration,
}

// Convert fixed service intervals to VT once per weight, outside the
// normal dispatch and inline repoll paths.
struct VtCosts {
    lag: u128,
    advance: u128,
    slice: u128,
    precharge: u128,
}

impl VtWindow {
    fn costs(&self, weight: u64) -> VtCosts {
        VtCosts {
            lag: weighted_vt(self.lag, weight),
            advance: weighted_vt(self.advance, weight),
            slice: weighted_vt(MAX_TIME_SLICE, weight),
            precharge: weighted_vt(self.precharge, weight),
        }
    }

    fn floor(&self, lag_vt: u128) -> u128 {
        self.max_vt.saturating_sub(lag_vt).min(self.floor_cap_vt)
    }

    // Both local polls and remote reports advance committed VT. The slice
    // safeguard below affects only the floor seen by peers.
    fn charge(&mut self, vt: &mut u128, delta: u128, slice_vt: u128) {
        let start = *vt;
        let end = start.saturating_add(delta);
        *vt = end;
        // A peer still catching up must not raise the floor for other
        // groups with outstanding polls.
        if end <= self.max_vt {
            return;
        }
        self.max_vt = end;
        // One light group's charge can exceed a heavy peer's entire lag in
        // VT units. Preserve that turn, up to one cooperative slice of
        // the charging group. A stalled poll cannot extend the allowance.
        let before_step = start.max(end.saturating_sub(slice_vt));
        self.floor_cap_vt = self.floor_cap_vt.max(before_step);
    }
}

#[derive(Default)]
struct GroupQueue {
    queued: [usize; LEVEL_NUM],
    published: [u64; LEVEL_NUM],
    cursor: LevelCursor,
}

impl GroupQueue {
    fn choose_level(&self, policy: MlfqPolicy, random: &LevelSelector) -> usize {
        match policy {
            MlfqPolicy::Random => random.choose(&self.queued),
            MlfqPolicy::RoundRobin | MlfqPolicy::RoundRobinReset => {
                self.cursor.next_level(&self.queued)
            }
        }
    }
}

struct GroupState {
    handle: Arc<GroupHandle>,
    committed_vt: u128,
    decay_epoch: u64,
    reserved_vt: u128,
    // A weight change only affects future charges and reservations.
    weight: u64,
    costs: VtCosts,
    queues: [Option<Box<GroupQueue>>; PRIORITY_SLOTS],
    ready_priorities: u32,
}

impl GroupState {
    fn queue(&self, priority: u32) -> &GroupQueue {
        self.queues[priority as usize].as_deref().unwrap()
    }

    fn queue_mut(&mut self, priority: u32) -> &mut GroupQueue {
        self.queues[priority as usize].as_deref_mut().unwrap()
    }

    fn rank(&self) -> u128 {
        self.committed_vt.saturating_add(self.reserved_vt)
    }

    fn refresh_weight(&mut self, window: &VtWindow) {
        let weight = self.handle.policy.weight();
        if self.weight != weight {
            self.weight = weight;
            self.costs = window.costs(weight);
        }
    }

    // The published rank is a lower bound until this group's next touch.
    // Only settled service ages. A reservation is refunded in full and a
    // running poll's measured service is added at settlement.
    fn apply_decay(&mut self, window: &VtWindow) -> bool {
        if self.decay_epoch == window.decay.epoch {
            return false;
        }
        let old = self.committed_vt;
        self.committed_vt = window.decay.apply(self.decay_epoch, old);
        self.decay_epoch = window.decay.epoch;
        debug_assert!(self.committed_vt >= old);
        self.committed_vt != old
    }

    // Clamp only committed service. Outstanding reservations can be
    // refunded in any order without consuming another poll's catch-up.
    fn clamp_vt(&mut self, window: &VtWindow) {
        debug_assert_eq!(self.decay_epoch, window.decay.epoch);
        self.committed_vt = self.committed_vt.max(window.floor(self.costs.lag));
    }

    fn reserve(&mut self, window: &VtWindow) -> PollReservation {
        self.clamp_vt(window);
        let reserved_vt = self.costs.precharge;
        self.reserved_vt += reserved_vt;
        PollReservation {
            weight: self.weight,
            reserved_vt,
        }
    }

    fn reindex(&self, ready: &mut ReadyQueues, old: u128, new: u128) {
        if old == new {
            return;
        }
        let mut priorities = self.ready_priorities;
        while priorities != 0 {
            let p = priorities.trailing_zeros();
            priorities &= priorities - 1;
            let id = self.handle.policy.id();
            let index = ready.index(ready.in_level0(self, p));
            assert!(index.remove(&(Reverse(p), old, id)));
            index.insert((Reverse(p), new, id));
        }
    }
}

/// Original YATP task cell plus its admission and cancellation record.
pub(super) struct FairTaskCell {
    pub(super) task_cell: TaskCell,
    pub(super) record: Arc<TaskRecord>,
}

// The original admission and the current dispatch may refer to different
// groups after migration. Neither handle owns queue entries, so a task
// cannot form a reference cycle through its group.
pub(super) struct GroupHandle {
    pub(super) policy: Arc<GroupPolicy>,
    pub(super) history: TaskLevelManager,
    live_tasks: AtomicUsize,
    dispatches: AtomicUsize,
}

impl GroupHandle {
    pub(super) fn new(policy: Arc<GroupPolicy>) -> Self {
        Self {
            policy,
            history: TaskLevelManager::new(
                LEVEL_TIME_THRESHOLDS,
                Some(super::super::DEFAULT_CLEANUP_INTERVAL),
            ),
            live_tasks: AtomicUsize::new(0),
            dispatches: AtomicUsize::new(0),
        }
    }
}

struct Group {
    handle: Arc<GroupHandle>,
    tasks: Mutex<GroupTasks>,
}

const INITIAL_SWEEP_THRESHOLD: usize = 64;

struct Registry {
    groups: HashMap<u64, Group>,
    next_sweep: usize,
    max_tasks: usize,
    closed: bool,
}

impl Registry {
    // Register the physical queues and their scheduling state together.
    fn register(&mut self, state: &mut State, policy: &Arc<GroupPolicy>, default_id: u64) {
        // Avoid a quadratic sweep while discovering a large tenant set.
        if self.groups.len() >= self.next_sweep {
            self.groups.retain(|id, group| {
                if *id != default_id && group.handle.policy.is_retired() && group.idle() {
                    state.groups.remove(id);
                    return false;
                }
                true
            });
            self.next_sweep = self.groups.len() * 2 + INITIAL_SWEEP_THRESHOLD;
        }
        let handle = Arc::new(GroupHandle::new(policy.clone()));
        self.groups.insert(
            policy.id(),
            Group {
                handle: handle.clone(),
                tasks: Mutex::default(),
            },
        );
        let weight = policy.weight();
        state.groups.insert(
            policy.id(),
            GroupState {
                handle,
                committed_vt: 0,
                // A new identity gets the same start as a never-used group.
                decay_epoch: 0,
                reserved_vt: 0,
                weight,
                costs: state.window.costs(weight),
                queues: Default::default(),
                ready_priorities: 0,
            },
        );
    }
}

impl Group {
    // Only called with exclusive registry access, after all claims have
    // finished. Unadmitted internal tasks can still be queued.
    fn idle(&mut self) -> bool {
        self.handle.live_tasks.load(Ordering::Relaxed) == 0
            && self.handle.dispatches.load(Ordering::Relaxed) == 0
            && self.tasks.get_mut().unwrap().is_empty()
    }
}

struct State {
    groups: HashMap<u64, GroupState>,
    // One entry per nonempty business priority, including priorities hidden
    // behind higher-priority work from the same RG (needed for eviction).
    ready: ReadyQueues,
    max_consecutive_advances: u8,
    consecutive_advances: [u8; PRIORITY_SLOTS],
    eviction_needs_refresh: bool,
    window: VtWindow,
    remote_enabled: bool,
    queued: usize,
    reserved_vt: u128,
    parallelism: usize,
    evicted: u64,
    closed: bool,
}

impl State {
    // The first key is the ordinary VT winner. Consider only the best
    // level-0 candidate, and only if the winner is outside that partition.
    // None means that refreshing a stale head requires a new comparison.
    #[inline]
    fn select_group(
        &mut self,
        (Reverse(p), rank, id): ReadyKey,
        challenger: Option<ReadyKey>,
    ) -> Option<u64> {
        let Some((_, other_rank, other)) = challenger else {
            return Some(id);
        };
        if self.consecutive_advances[p as usize] >= self.max_consecutive_advances {
            return Some(id);
        }

        let head = &self.groups[&id];
        if head.handle.policy.is_retired() {
            return Some(id);
        }
        let candidate = &self.groups[&other];
        // An advance depends on two keys and two weights. Ordinary dispatch
        // still refreshes just its winner in update_queue.
        let stale = [head, candidate].into_iter().find(|g| {
            g.decay_epoch != self.window.decay.epoch || g.weight != g.handle.policy.weight()
        });
        if let Some(g) = stale {
            self.update_queue((p, g.handle.policy.id()), |_, _, _| ());
            return None;
        }

        // Respect the window in both groups' service units. Leave room for
        // one cooperative slice so advancing a light group cannot erase the
        // skipped group's turn via the lag floor.
        if other_rank - rank < head.costs.advance.min(candidate.costs.advance)
            && candidate.committed_vt >= self.window.floor(candidate.costs.lag)
            && candidate.committed_vt.saturating_sub(head.committed_vt) + candidate.costs.slice
                <= head.costs.lag
        {
            Some(other)
        } else {
            Some(id)
        }
    }

    // Global eviction needs the largest rank at the lowest priority. A
    // stale lower bound cannot identify that tail. Refresh ready groups
    // only on the first such eviction after a tick, once per group even
    // when it has work at several priorities.
    fn refresh_for_eviction(&mut self) {
        if !self.eviction_needs_refresh {
            return;
        }
        let mut changed = Vec::new();
        for &(Reverse(p), old, id) in self.ready.iter() {
            let g = self.groups.get_mut(&id).unwrap();
            if p == g.ready_priorities.trailing_zeros() && g.apply_decay(&self.window) {
                changed.push((id, old));
            }
        }
        for (id, old) in changed {
            let g = &self.groups[&id];
            g.reindex(&mut self.ready, old, g.rank());
        }
        self.eviction_needs_refresh = false;
    }

    // Bring the group up to date before editing one priority. A pop must
    // reconsider its choice if the rank or weight changed. After the edit,
    // refresh the shared rank at every ready priority.
    fn update_queue<T>(
        &mut self,
        (p, id): QueueKey,
        edit: impl FnOnce(&mut GroupState, &mut VtWindow, bool) -> T,
    ) -> T {
        let g = self.groups.get_mut(&id).unwrap();
        let bit = 1 << p;
        let old_rank = g.rank();
        let old_reserved = g.reserved_vt;
        let was_ready = g.ready_priorities & bit != 0;
        let was_level0 = was_ready && self.ready.in_level0(g, p);
        let old_weight = g.weight;
        g.refresh_weight(&self.window);
        // A new weight can change advance eligibility without changing rank.
        let selection_changed = g.apply_decay(&self.window) || g.weight != old_weight;
        let result = edit(g, &mut self.window, selection_changed);
        self.reserved_vt = self.reserved_vt - old_reserved + g.reserved_vt;

        let is_ready = g.queue(p).queued != [0; LEVEL_NUM];
        let new_rank = g.rank();
        let is_level0 = self.ready.in_level0(g, p);
        let moved = was_level0 != is_level0;
        if was_ready && (!is_ready || moved) {
            assert!(
                self.ready
                    .index(was_level0)
                    .remove(&(Reverse(p), old_rank, id))
            );
            g.ready_priorities &= !bit;
        }
        g.reindex(&mut self.ready, old_rank, new_rank);
        if is_ready && (!was_ready || moved) {
            self.ready
                .index(is_level0)
                .insert((Reverse(p), new_rank, id));
            g.ready_priorities |= bit;
        }
        result
    }

    // A producer publishes the whole FIFO prefix assigned under the group
    // lock. A late ticket must not apply the weighted lag floor again.
    fn publish(&mut self, key: QueueKey, level: usize, ticket: u64) -> usize {
        self.update_queue(key, |g, window, _| {
            let q = g.queues[key.0 as usize].get_or_insert_with(Default::default);
            let added = ticket.saturating_sub(q.published[level]) as usize;
            if added != 0 {
                q.published[level] = ticket;
                q.queued[level] += added;
                g.clamp_vt(window);
            }
            added
        })
    }

    fn unpublish(&mut self, key: QueueKey, level: usize) {
        self.update_queue(key, |g, _, _| {
            g.queue_mut(key.0).queued[level] -= 1;
        });
    }
}

pub(super) struct ScheduledTask {
    pub(super) entry: FairTaskCell,
    pub(super) group: Arc<GroupHandle>,
    pub(super) queue_key: QueueKey,
    pub(super) reservation: PollReservation,
}

// Move-only. The first poll and every inline repoll settle their own
// reservation exactly once, even when precharge is configured to zero.
pub(super) struct PollReservation {
    weight: u64,
    reserved_vt: u128,
}

pub(super) enum Selection {
    Empty,
    Pending {
        retry_at: Instant,
        cpu_limited: bool,
    },
    // Migration or a rank change invalidated the candidate. Recheck CPU
    // and choose again without holding a claim.
    Retry,
    Ready(ScheduledTask),
}

// A record remains reachable even while waiting for I/O. Consecutive IDs
// use different shards so registration and completion can proceed in parallel.
const RECORD_SHARDS: usize = 32;
// Sharding uses the low bits of the ID. Use the standard hasher here to
// mix the remaining bits even when consecutive IDs have a fixed stride.
type RecordShard = CachePadded<Mutex<std::collections::HashMap<u64, Arc<TaskRecord>>>>;

pub(super) struct Scheduler {
    default_policy: Arc<GroupPolicy>,
    started_at: Instant,
    half_life_secs: u64,
    level_selector: LevelSelector,
    advance_selector: LevelSelector,
    // Shared access spans physical insertion -> publication or claim ->
    // physical removal. Exclusive access sees no half-finished operations.
    registry: CachePadded<RwLock<Registry>>,
    state: CachePadded<Mutex<State>>,
    records: [RecordShard; RECORD_SHARDS],
    next_id: AtomicU64,
    live_tasks: AtomicUsize,
    active_dispatches: AtomicUsize,
    queued_nonempty: AtomicBool,
}

fn acquire_slot(counter: &AtomicUsize, limit: usize) -> bool {
    counter
        .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
            (n < limit).then(|| n + 1)
        })
        .is_ok()
}

impl Scheduler {
    pub(super) fn new(default_policy: Arc<GroupPolicy>, config: FairQueueConfig) -> Self {
        assert_eq!(config.idle_service_lag_half_life.subsec_nanos(), 0);
        assert!(config.mlfq_max_consecutive_advances > 0);
        let mut state = State {
            groups: HashMap::default(),
            ready: ReadyQueues {
                advance_enabled: !config.mlfq_advance_window.is_zero(),
                policy: config.mlfq_policy,
                ..Default::default()
            },
            max_consecutive_advances: config.mlfq_max_consecutive_advances,
            consecutive_advances: [0; PRIORITY_SLOTS],
            eviction_needs_refresh: false,
            window: VtWindow {
                lag: config.max_idle_service_lag,
                advance: config.mlfq_advance_window,
                precharge: config.slice_precharge,
                ..Default::default()
            },
            remote_enabled: true,
            queued: 0,
            reserved_vt: 0,
            parallelism: usize::MAX,
            evicted: 0,
            closed: false,
        };
        let mut registry = Registry {
            groups: HashMap::default(),
            next_sweep: INITIAL_SWEEP_THRESHOLD,
            max_tasks: config.max_tasks,
            closed: false,
        };
        // pop() can run under YATP's parking lock. Register default before
        // starting workers so migration never invokes the provider there.
        registry.register(&mut state, &default_policy, default_policy.id());
        Self {
            default_policy,
            started_at: Instant::now(),
            half_life_secs: config.idle_service_lag_half_life.as_secs(),
            level_selector: LevelSelector::new(config.mlfq_level0_percent),
            advance_selector: LevelSelector::new(config.mlfq_advance_level0_percent),
            registry: CachePadded::new(RwLock::new(registry)),
            state: CachePadded::new(Mutex::new(state)),
            records: Default::default(),
            next_id: AtomicU64::new(1),
            live_tasks: AtomicUsize::new(0),
            active_dispatches: AtomicUsize::new(0),
            queued_nonempty: AtomicBool::new(false),
        }
    }

    fn registered(&self, policy: &Arc<GroupPolicy>) -> RwLockReadGuard<'_, Registry> {
        let r = self.registry.read().unwrap();
        if r.closed || r.groups.contains_key(&policy.id()) {
            return r;
        }
        drop(r);
        let mut r = self.registry.write().unwrap();
        if !r.closed && !r.groups.contains_key(&policy.id()) {
            r.register(
                &mut self.state.lock().unwrap(),
                policy,
                self.default_policy.id(),
            );
        }
        RwLockWriteGuard::downgrade(r)
    }

    fn cleanup_retired(&self, id: u64) {
        if id == self.default_policy.id() {
            return;
        }
        let mut r = self.registry.write().unwrap();
        if r.groups.get_mut(&id).is_some_and(Group::idle) {
            self.state.lock().unwrap().groups.remove(&id);
            r.groups.remove(&id);
        }
    }

    fn removed(&self, state: &mut State) {
        state.queued -= 1;
        if state.queued == 0 {
            state.eviction_needs_refresh = false;
            self.queued_nonempty.store(false, Ordering::Release);
        }
    }

    pub(super) fn has_queued_task(&self) -> bool {
        self.queued_nonempty.load(Ordering::Acquire)
    }

    pub(super) fn set_max_tasks(&self, limit: usize) {
        self.registry.write().unwrap().max_tasks = limit;
    }

    pub(super) fn set_parallelism(&self, limit: usize) {
        self.state.lock().unwrap().parallelism = limit;
    }

    pub(super) fn snapshot(&self) -> FairQueueStats {
        let s = self.state.lock().unwrap();
        FairQueueStats {
            queued: s.queued,
            live_tasks: self.live_tasks.load(Ordering::Relaxed),
            active_dispatches: self.active_dispatches.load(Ordering::Relaxed),
            reserved_vt: s.reserved_vt,
            evicted_tasks: s.evicted,
        }
    }

    pub(super) fn record(&self, id: u64) -> Option<Arc<TaskRecord>> {
        self.records[id as usize % RECORD_SHARDS]
            .lock()
            .unwrap()
            .get(&id)
            .cloned()
    }

    #[cfg(test)]
    fn record_count(&self) -> usize {
        self.records.iter().map(|s| s.lock().unwrap().len()).sum()
    }

    fn new_record(
        &self,
        shared: &Arc<Shared>,
        group: &Group,
        priority: u32,
        counted: bool,
    ) -> Arc<TaskRecord> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        assert_ne!(id, 0, "fair task identity exhausted");
        let record = TaskRecord::new(
            id,
            group.handle.clone(),
            priority,
            Arc::downgrade(shared),
            counted,
        );
        self.records[id as usize % RECORD_SHARDS]
            .lock()
            .unwrap()
            .insert(id, record.clone());
        record
    }

    pub(super) fn decay_service_lag(&self, now: impl FnOnce() -> Instant) {
        if self.half_life_secs == 0 {
            return;
        }
        let mut s = self.state.lock().unwrap();
        // Sample time and service under the same lock as queue transitions.
        let epoch = now().duration_since(self.started_at).as_secs() / self.half_life_secs;
        let window = &mut s.window;
        if epoch > window.decay.epoch {
            window
                .decay
                .advance(epoch, window.max_vt, window.floor_cap_vt);
            s.eviction_needs_refresh = !s.ready.is_empty();
        }
    }

    pub(super) fn set_remote_penalty_enabled(&self, enabled: bool) {
        self.state.lock().unwrap().remote_enabled = enabled;
    }

    pub(super) fn charge_remote_penalty(&self, policy: &Arc<GroupPolicy>, cost: Duration) {
        if cost.is_zero() {
            return;
        }
        let policy = if policy.is_retired() {
            &self.default_policy
        } else {
            policy
        };
        let _registry = self.registered(policy);
        let mut s = self.state.lock().unwrap();
        if s.closed || !s.remote_enabled {
            return;
        }
        let State {
            groups,
            ready,
            window,
            ..
        } = &mut *s;
        let g = groups.get_mut(&policy.id()).unwrap();
        let old = g.rank();
        g.refresh_weight(window);
        // A report may precede the first enqueue. Age past service first,
        // then add the full report before the usual publication/dispatch
        // floor. Outstanding local polls still own their reservations.
        g.apply_decay(window);
        let delta = weighted_vt(cost, g.weight);
        window.charge(&mut g.committed_vt, delta, g.costs.slice);
        g.reindex(ready, old, g.rank());
    }

    pub(super) fn try_acquire(
        &self,
        shared: &Arc<Shared>,
        policy: &Arc<GroupPolicy>,
        override_priority: u32,
    ) -> Option<FairTaskPermit> {
        let priority = effective_priority(policy, override_priority);
        let cap = ((shared.config.max_tasks_per_group as u128 * policy.weight() as u128
            / GROUP_CAP_BASE_WEIGHT)
            .max(MIN_SCALED_GROUP_TASKS)
            .min(shared.config.max_tasks_per_group as u128)) as usize;
        // One eviction attempt: contention may consume the freed slot. Never
        // overcommit either cap, or repeatedly evict unrelated work to chase it.
        for attempt in 0..2 {
            let r = self.registered(policy);
            if r.closed {
                return None;
            }
            let group = &r.groups[&policy.id()];
            let group_full = !acquire_slot(&group.handle.live_tasks, cap);
            if !group_full {
                if acquire_slot(&self.live_tasks, r.max_tasks) {
                    return Some(FairTaskPermit::new(&self.new_record(
                        shared,
                        group,
                        override_priority,
                        true,
                    )));
                }
                group.handle.live_tasks.fetch_sub(1, Ordering::Relaxed);
            }
            drop(r);
            if attempt == 0 {
                if let Some(victim) = self.evict(policy.id(), cap, priority) {
                    shared.metrics.evicted_tasks.inc();
                    // Destructors can reenter this queue.
                    victim.record.cancel();
                    drop(victim);
                }
                continue;
            }
            if group_full {
                shared.metrics.rejected_group.inc();
            } else {
                shared.metrics.rejected_global.inc();
            }
        }
        None
    }

    // Recheck capacity after taking exclusive access. Only an admitted
    // victim charged to the exhausted cap can make room for this request.
    fn evict(&self, id: u64, cap: usize, priority: u32) -> Option<FairTaskCell> {
        // Saturation at a single business priority is common. Reject it
        // without stopping other producers and consumers for a write lock.
        if self
            .state
            .lock()
            .unwrap()
            .ready
            .eviction_order()
            .next()
            .is_none_or(|&(Reverse(p), ..)| p >= priority)
        {
            return None;
        }
        let mut r = self.registry.write().unwrap();
        let local = r.groups.get(&id)?.handle.live_tasks.load(Ordering::Relaxed);
        let global = self.live_tasks.load(Ordering::Relaxed);
        // After downsizing, evicting one task cannot repair an overfull cap.
        if r.closed || local > cap || global > r.max_tasks || (local < cap && global < r.max_tasks)
        {
            return None;
        }
        let mut s = self.state.lock().unwrap();
        let (group, victim) = if local == cap {
            // Only this RG can free one of its slots. Avoid examining the
            // backlogs of unrelated groups, even when the pool is full too.
            let priorities = s.groups[&id].ready_priorities;
            let tasks = r.groups.get_mut(&id)?.tasks.get_mut().unwrap();
            let victim = (1..priority)
                .filter(|p| priorities & (1 << p) != 0)
                .find_map(|p| tasks.eviction_candidate(p, Some(id)))?;
            (id, victim)
        } else {
            s.refresh_for_eviction();
            s.ready
                .eviction_order()
                .take_while(|(Reverse(p), ..)| *p < priority)
                .find_map(|&(Reverse(p), _, group)| {
                    let tasks = r.groups.get_mut(&group)?.tasks.get_mut().unwrap();
                    let victim = tasks.eviction_candidate(p, None)?;
                    Some((group, victim))
                })?
        };
        let tasks = r.groups.get_mut(&group).unwrap().tasks.get_mut().unwrap();
        let (p, level, entry) = tasks.remove(victim).unwrap();
        s.unpublish((p, group), level);
        self.removed(&mut s);
        s.evicted += 1;
        Some(entry)
    }

    pub(super) fn create_internal_record(
        &self,
        shared: &Arc<Shared>,
        policy: &Arc<GroupPolicy>,
        override_priority: u32,
    ) -> Option<Arc<TaskRecord>> {
        let r = self.registered(policy);
        (!r.closed)
            .then(|| self.new_record(shared, &r.groups[&policy.id()], override_priority, false))
    }

    pub(super) fn enqueue(&self, level: usize, entry: FairTaskCell) -> Result<(), FairTaskCell> {
        let r = self.registry.read().unwrap();
        if r.closed
            || entry.record.cancelled.load(Ordering::Acquire)
            || entry.record.released.load(Ordering::Acquire)
        {
            return Err(entry);
        }
        // Admission registered the original group. A retired generation
        // can only enqueue on the permanently registered default group.
        let policy = if entry.record.group.policy.is_retired() {
            &self.default_policy
        } else {
            &entry.record.group.policy
        };
        let key = (
            effective_priority(policy, entry.record.override_priority),
            policy.id(),
        );
        let ticket = r.groups[&key.1]
            .tasks
            .lock()
            .unwrap()
            .push(key.0, level, entry);
        let mut s = self.state.lock().unwrap();
        let was_empty = s.queued == 0;
        if was_empty && self.active_dispatches.load(Ordering::Relaxed) == 0 {
            // No outstanding turn crosses an idle pool. Start the entire
            // next batch at the regular weighted lag floor.
            s.window.floor_cap_vt = s.window.max_vt;
        }
        let added = s.publish(key, level, ticket);
        s.queued += added;
        if was_empty && added != 0 {
            self.queued_nonempty.store(true, Ordering::Release);
        }
        Ok(())
    }

    pub(super) fn pop(&self, retry_at: Option<Instant>) -> Selection {
        if let Some(retry_at) = retry_at {
            // Workers can retry repeatedly while throttled. A stale positive
            // hint costs one timed retry. Confirm emptiness under the lock
            // since Empty allows YATP to park without a deadline.
            if !self.has_queued_task() && self.state.lock().unwrap().ready.is_empty() {
                return Selection::Empty;
            }
            return Selection::Pending {
                retry_at,
                cpu_limited: true,
            };
        }
        let r = self.registry.read().unwrap();
        let mut s = self.state.lock().unwrap();
        let Some((first, challenger)) = s.ready.heads() else {
            return Selection::Empty;
        };
        if self.active_dispatches.load(Ordering::Relaxed) >= s.parallelism {
            return Selection::Pending {
                retry_at: Instant::now() + PARALLELISM_RETRY_INTERVAL,
                cpu_limited: false,
            };
        }
        let (Reverse(priority), _, head) = first;
        let Some(id) = s.select_group(first, challenger) else {
            return Selection::Retry;
        };
        let advanced = id != head;
        let policy = s.ready.policy;
        let selector = if advanced {
            &self.advance_selector
        } else {
            &self.level_selector
        };
        let queue_key = (priority, id);
        let group = &r.groups[&id];
        if id != self.default_policy.id() && group.handle.policy.is_retired() {
            drop(s);
            drop(r);
            self.migrate(queue_key);
            return Selection::Retry;
        }
        let Some((level, reservation)) = s.update_queue(queue_key, |g, window, changed| {
            // Recheck after lazy decay or a concurrent policy update.
            // Apply the weighted lag floor only to the winner.
            if changed {
                return None;
            }
            let q = g.queue_mut(priority);
            let level = q.choose_level(policy, selector);
            // Ordinary and advance claims consume the same turn. The next
            // worker sees the updated partition and reservation together.
            q.cursor.advance(policy, &q.queued);
            q.queued[level] -= 1;
            Some((level, g.reserve(window)))
        }) else {
            return Selection::Retry;
        };
        // Count successful claims under the same lock as VT reservation.
        // Retries and migrations leave the streak unchanged.
        let streak = &mut s.consecutive_advances[priority as usize];
        if advanced {
            *streak += 1;
        } else if *streak != 0 {
            *streak = 0;
        }
        self.active_dispatches.fetch_add(1, Ordering::Relaxed);
        self.removed(&mut s);
        drop(s);

        // One claim per published entry. Other consumers can take their
        // own claims in parallel. Cancellation, eviction and drain require
        // exclusive registry access and cannot steal a claimed entry.
        let handle = group.handle.clone();
        handle.dispatches.fetch_add(1, Ordering::Relaxed);
        let entry = group.tasks.lock().unwrap().take(priority, level);
        Selection::Ready(ScheduledTask {
            entry,
            group: handle,
            queue_key,
            reservation,
        })
    }

    fn migrate(&self, key: QueueKey) {
        let default = &self.default_policy;
        let mut r = self.registry.write().unwrap();
        let mut s = self.state.lock().unwrap();
        let (p, id) = key;
        // Another worker may have transferred the last entry, or the
        // group may have been removed while upgrading to exclusive access.
        let Some(g) = s.groups.get(&id) else { return };
        if g.ready_priorities & (1 << p) == 0 {
            return;
        }
        let level = g
            .queue(p)
            .choose_level(s.ready.policy, &self.level_selector);
        let entry = r
            .groups
            .get_mut(&id)
            .unwrap()
            .tasks
            .get_mut()
            .unwrap()
            .take(p, level);
        s.unpublish(key, level);
        let target = effective_priority(default, entry.record.override_priority);
        let ticket = r
            .groups
            .get_mut(&default.id())
            .unwrap()
            .tasks
            .get_mut()
            .unwrap()
            .push(target, level, entry);
        let added = s.publish((target, default.id()), level, ticket);
        debug_assert_eq!(added, 1);
        // Total queue depth and the parking hint never change in transit.
    }

    pub(super) fn reserve_inline(&self, key: QueueKey) -> PollReservation {
        self.state
            .lock()
            .unwrap()
            .update_queue(key, |g, window, _| g.reserve(window))
    }

    pub(super) fn settle(&self, key: QueueKey, reservation: PollReservation, wall: Duration) {
        let actual = weighted_vt(wall, reservation.weight);
        let mut s = self.state.lock().unwrap();
        s.update_queue(key, |g, window, _| {
            g.reserved_vt -= reservation.reserved_vt;
            g.clamp_vt(window);
            // A concurrent quota update can change the cached slice.
            let slice_vt = if g.weight == reservation.weight {
                g.costs.slice
            } else {
                weighted_vt(MAX_TIME_SLICE, reservation.weight)
            };
            window.charge(&mut g.committed_vt, actual, slice_vt);
        });
    }

    // The guard retains the worker slot over inline repolls.
    pub(super) fn finish_dispatch(&self, group: &GroupHandle) {
        self.active_dispatches.fetch_sub(1, Ordering::Relaxed);
        if group.dispatches.fetch_sub(1, Ordering::Relaxed) == 1 && group.policy.is_retired() {
            self.cleanup_retired(group.policy.id());
        }
    }

    pub(super) fn release(&self, record: &TaskRecord) {
        self.records[record.id as usize % RECORD_SHARDS]
            .lock()
            .unwrap()
            .remove(&record.id);
        if record.counted {
            record.group.live_tasks.fetch_sub(1, Ordering::Relaxed);
            self.live_tasks.fetch_sub(1, Ordering::Relaxed);
        }
        if record.group.policy.is_retired() {
            self.cleanup_retired(record.group.policy.id());
        }
    }

    pub(super) fn remove_queued(&self, record: &TaskRecord) -> Option<FairTaskCell> {
        let mut r = self.registry.write().unwrap();
        // A retired task keeps its original permit after moving to default.
        for id in [record.group.policy.id(), self.default_policy.id()] {
            let Some(g) = r.groups.get_mut(&id) else {
                continue;
            };
            if let Some((p, level, entry)) = g.tasks.get_mut().unwrap().remove(record.id) {
                let mut s = self.state.lock().unwrap();
                s.unpublish((p, id), level);
                self.removed(&mut s);
                return Some(entry);
            }
        }
        None
    }

    pub(super) fn close_and_drain(&self) -> (Vec<FairTaskCell>, Vec<Arc<TaskRecord>>) {
        let mut r = self.registry.write().unwrap();
        r.closed = true;
        let mut s = self.state.lock().unwrap();
        s.closed = true;
        let mut entries = Vec::with_capacity(s.queued);
        for (id, group) in &mut r.groups {
            group.tasks.get_mut().unwrap().drain_into(&mut entries);
            let g = s.groups.get_mut(id).unwrap();
            g.ready_priorities = 0;
            for queue in g.queues.iter_mut().flatten() {
                queue.queued.fill(0);
            }
        }
        debug_assert_eq!(s.queued, entries.len());
        s.queued = 0;
        s.ready.ordinary.clear();
        s.ready.level0.clear();
        self.queued_nonempty.store(false, Ordering::Release);
        drop(s);
        let mut records = Vec::new();
        for shard in &self.records {
            records.extend(shard.lock().unwrap().values().cloned());
        }
        (entries, records)
    }
}

#[cfg(test)]
mod tests {
    use std::{
        future::Future,
        pin::Pin,
        sync::{Barrier, atomic::AtomicUsize},
        thread,
        time::Instant,
    };

    use kvproto::kvrpcpb::ResourceControlContext;
    use yatp::queue::{Extras, Pop};

    use super::{
        super::{execution::with_active_for_test, *},
        weighted_vt,
    };

    struct Provider(Vec<Arc<GroupPolicy>>);
    impl GroupProvider for Provider {
        fn group(&self, name: &str) -> Arc<GroupPolicy> {
            self.0
                .iter()
                .find(|p| p.name() == name && !p.is_retired())
                .unwrap_or(&self.0[0])
                .clone()
        }
    }
    fn queue(weights: &[u64]) -> Arc<FairQueue> {
        queue_with_idle_lag(weights, DEFAULT_MAX_IDLE_SERVICE_LAG)
    }
    fn queue_with_idle_lag(weights: &[u64], max_idle_service_lag: Duration) -> Arc<FairQueue> {
        queue_with_decay(
            weights,
            max_idle_service_lag,
            DEFAULT_IDLE_SERVICE_LAG_HALF_LIFE,
        )
    }
    fn queue_with_decay(
        weights: &[u64],
        max_idle_service_lag: Duration,
        idle_service_lag_half_life: Duration,
    ) -> Arc<FairQueue> {
        queue_with_config(
            weights,
            FairQueueConfig {
                max_idle_service_lag,
                idle_service_lag_half_life,
                ..queue_config()
            },
        )
    }
    fn queue_config() -> FairQueueConfig {
        FairQueueConfig {
            max_tasks: 100_000,
            max_tasks_per_group: 100_000,
            cpu_cores: 128.0,
            cpu_ratio: Some(1.0),
            cpu_refill_interval: DEFAULT_CPU_REFILL_INTERVAL,
            slice_precharge: Duration::from_micros(500),
            max_idle_service_lag: DEFAULT_MAX_IDLE_SERVICE_LAG,
            idle_service_lag_half_life: DEFAULT_IDLE_SERVICE_LAG_HALF_LIFE,
            mlfq_policy: MlfqPolicy::default(),
            mlfq_level0_percent: DEFAULT_MLFQ_LEVEL0_PERCENT,
            mlfq_advance_window: Duration::ZERO,
            mlfq_advance_level0_percent: DEFAULT_MLFQ_ADVANCE_LEVEL0_PERCENT,
            mlfq_max_consecutive_advances: DEFAULT_MLFQ_MAX_CONSECUTIVE_ADVANCES,
        }
    }
    fn queue_with_config(weights: &[u64], config: FairQueueConfig) -> Arc<FairQueue> {
        let provider = Provider(
            weights
                .iter()
                .enumerate()
                .map(|(id, &weight)| {
                    Arc::new(GroupPolicy::new(id as u64, format!("g{id}"), 8, weight))
                })
                .collect(),
        );
        FairQueue::new(Arc::new(provider), config)
    }
    fn cpu_budget(q: &FairQueue) -> &CpuBudget {
        q.shared.cpu_budget.as_ref().unwrap()
    }
    fn task(
        queue: &Arc<FairQueue>,
        group: usize,
        priority: u32,
        level: Option<u8>,
    ) -> (TaskCell, FairCancellation) {
        let ctx = ResourceControlContext {
            resource_group_name: format!("g{group}"),
            override_priority: priority as u64,
            ..Default::default()
        };
        let metadata = TaskMetadata::from_ctx(&ctx);
        let permit = queue.try_acquire(&metadata).unwrap();
        let cancel = permit.cancellation();
        let mut extras = Extras::new_multilevel(0, level);
        extras.set_metadata(permit.metadata(metadata.to_vec()));
        (TaskCell::new(permit.wrap(async {}), extras), cancel)
    }
    fn settle_current_dispatch(cost: Duration) -> (u32, u64) {
        with_active_for_test(|a| {
            let active = a.borrow();
            let mut d = active.as_ref().unwrap().borrow_mut();
            let reservation = d.reservation.take().unwrap();
            d.shared.scheduler.settle(d.queue_key, reservation, cost);
            d.queue_key
        })
    }
    fn dispatch(queue: &FairQueue, cost: Duration, requeue: bool) -> (u64, u8) {
        let PopResult::Ready(Pop { mut task_cell, .. }) = queue.pop() else {
            panic!("expected ready");
        };
        let guard = DispatchGuard::install();
        let level = task_cell.mut_extras().current_level();
        let (_, group) = settle_current_dispatch(cost);
        if requeue {
            queue.push(task_cell);
        } else {
            drop(task_cell);
        }
        drop(guard);
        (group, level)
    }

    fn advance_config() -> FairQueueConfig {
        FairQueueConfig {
            mlfq_advance_window: Duration::from_millis(4),
            ..queue_config()
        }
    }

    #[test]
    fn rotation_uses_the_levels_present_before_the_claim() {
        for (mlfq_policy, after_solo) in [
            (MlfqPolicy::RoundRobin, 2),
            (MlfqPolicy::RoundRobinReset, 0),
        ] {
            let q = queue_with_config(
                &[1],
                FairQueueConfig {
                    mlfq_policy,
                    ..queue_config()
                },
            );
            q.push(task(&q, 0, 8, Some(2)).0);
            // Each claim empties L0. The next L2 slot must still arrive.
            for _ in 0..4 {
                q.push(task(&q, 0, 8, Some(0)).0);
                assert_eq!(dispatch(&q, Duration::ZERO, false), (0, 0));
            }
            // A separate business priority starts its own rotation.
            for level in [0, 2] {
                q.push(task(&q, 0, 16, Some(level)).0);
            }
            assert_eq!(dispatch(&q, Duration::ZERO, false), (0, 0));
            assert_eq!(dispatch(&q, Duration::ZERO, false), (0, 2));
            q.push(task(&q, 0, 8, Some(0)).0);
            assert_eq!(dispatch(&q, Duration::ZERO, true), (0, 2));

            // Reach the next L2 slot, then actually serve L2 alone.
            for requeue in [true, true, true, false] {
                assert_eq!(dispatch(&q, Duration::ZERO, requeue), (0, 0));
            }
            assert_eq!(dispatch(&q, Duration::ZERO, true), (0, 2));
            q.push(task(&q, 0, 8, Some(0)).0);
            assert_eq!(dispatch(&q, Duration::ZERO, false), (0, after_solo));
            q.drain();
        }
    }

    #[test]
    fn rotation_advance_follows_the_next_level() {
        let q = queue_with_config(
            &[1, 1, 1],
            FairQueueConfig {
                mlfq_policy: MlfqPolicy::RoundRobinReset,
                mlfq_max_consecutive_advances: 8,
                slice_precharge: Duration::ZERO,
                ..advance_config()
            },
        );
        q.push(task(&q, 0, 8, Some(2)).0);
        q.push(task(&q, 1, 8, Some(0)).0);
        let (scan, cancel) = task(&q, 1, 8, Some(2));
        q.push(scan);
        // Hold all ranks constant. After four advances g1 still has L0
        // work, but its next slot falls through the empty L1 to L2.
        for _ in 0..4 {
            assert_eq!(dispatch(&q, Duration::ZERO, true), (1, 0));
        }
        assert_eq!(dispatch(&q, Duration::ZERO, false), (0, 2));
        // Now g1 leads by VT order but g2 can pass it on that same slot.
        q.push(task(&q, 2, 8, Some(0)).0);
        assert_eq!(dispatch(&q, Duration::ZERO, true), (2, 0));
        // Cancelling just the L2 changes the fallback to L0, blocking g2.
        cancel.cancel();
        assert_eq!(dispatch(&q, Duration::ZERO, true), (1, 0));
        q.drain();
    }

    #[test]
    fn workers_share_one_rotation_per_queue() {
        let q = queue_with_config(
            &[10_000],
            FairQueueConfig {
                mlfq_policy: MlfqPolicy::RoundRobin,
                ..advance_config()
            },
        );
        for level in 0..3 {
            for _ in 0..25 {
                q.push(task(&q, 0, 8, Some(level)).0);
            }
        }
        let start = Barrier::new(5);
        let counts = [const { AtomicUsize::new(0) }; 3];
        thread::scope(|scope| {
            for _ in 0..5 {
                scope.spawn(|| {
                    start.wait();
                    for _ in 0..5 {
                        let (_, level) = dispatch(&q, Duration::ZERO, false);
                        counts[level as usize].fetch_add(1, Ordering::Relaxed);
                    }
                });
            }
        });
        assert_eq!(counts.map(AtomicUsize::into_inner), [20, 4, 1]);
        assert_eq!(q.snapshot().reserved_vt, 0);
        q.drain();
    }

    #[test]
    fn advance_respects_priority_level_and_weighted_window() {
        let ms = Duration::from_millis(1);
        for (weights, cost, expected) in [
            ([1, 1], 3, 1),
            ([1, 1], 4, 0), // Strict boundary.
            ([2, 1], 2, 0), // Window uses the larger weight in either order.
            ([1, 2], 4, 0),
        ] {
            let q = queue_with_config(&weights, advance_config());
            q.push(task(&q, 1, 8, Some(0)).0);
            dispatch(&q, cost * ms, true);
            q.push(task(&q, 0, 8, Some(2)).0);
            assert_eq!(dispatch(&q, ms, false).0, expected);
            q.drain();
        }

        for (window, head_level, other_level, other_priority) in
            [(0, 2, 0, 8), (4, 0, 0, 8), (4, 2, 1, 8), (4, 2, 0, 7)]
        {
            let q = queue_with_config(
                &[1, 1],
                FairQueueConfig {
                    mlfq_advance_window: window * ms,
                    ..queue_config()
                },
            );
            q.push(task(&q, 0, 8, Some(head_level)).0);
            q.push(task(&q, 1, other_priority, Some(other_level)).0);
            assert_eq!(dispatch(&q, ms, false).0, 0);
            q.drain();
        }
    }

    #[test]
    fn advance_rechecks_decay_weight_and_remote_rank() {
        let ms = Duration::from_millis(1);
        let q = queue_with_config(&[1, 1], advance_config());
        q.push(task(&q, 1, 8, Some(0)).0);
        dispatch(&q, 6 * ms, true);
        q.push(task(&q, 0, 8, Some(2)).0);
        // Decay narrows the gap from 6 ms to 3 ms. A 1 ms remote charge
        // brings it exactly to the window boundary.
        tick(&q, 2);
        q.charge_remote_penalty(&q.shared.provider.group("g1"), ms);
        assert_eq!(dispatch(&q, Duration::ZERO, true).0, 0);
        q.set_remote_penalty_enabled(false);
        // The charge survives disabling. One more local slice on g0
        // narrows the gap to 3 ms again.
        assert_eq!(dispatch(&q, ms, true).0, 0);
        assert_eq!(dispatch(&q, Duration::ZERO, true).0, 1);
        for name in ["g0", "g1"] {
            let policy = q.shared.provider.group(name);
            policy.update(8, 2);
            assert_eq!(dispatch(&q, Duration::ZERO, true).0, 0);
            policy.update(8, 1);
            assert_eq!(dispatch(&q, Duration::ZERO, true).0, 1);
        }
        q.drain();
    }

    #[test]
    fn advance_preserves_weighted_turns_under_contention() {
        let ms = Duration::from_millis(1);
        for (weights, lag, expected) in [
            ([1, 1], 0, 500),
            ([1, 1], 1, 500),
            ([1, 4], 1000, 200),
            ([4, 1], 1000, 800),
            ([1000, 1], 10, 999),
        ] {
            let q = queue_with_config(
                &weights,
                FairQueueConfig {
                    max_idle_service_lag: lag * ms,
                    ..advance_config()
                },
            );
            q.push(task(&q, 0, 8, Some(2)).0);
            q.push(task(&q, 1, 8, Some(0)).0);
            let turns = (0..1000).filter(|_| dispatch(&q, ms, true).0 == 0).count();
            // A bounded head start is allowed. The service skew must not
            // grow with the number of dispatches or push a peer past its lag.
            assert!(turns.abs_diff(expected) <= 4, "{weights:?} {lag}: {turns}");
            q.drain();
        }
    }

    #[test]
    fn advance_streak_is_shared_by_workers_and_scoped_to_priority() {
        let q = queue_with_config(&[1, 1, 1], advance_config());
        for (id, level) in [(0, 2), (1, 0), (2, 0)] {
            q.push(task(&q, id, 8, Some(level)).0);
        }
        let us = Duration::from_micros(1);
        for expected in [1, 2] {
            let worker = q.clone();
            let result = thread::spawn(move || dispatch(&worker, us, true))
                .join()
                .unwrap();
            assert_eq!(result.0, expected);
            // A normal dispatch at another priority cannot reset the streak.
            q.push(task(&q, 0, 16, Some(0)).0);
            dispatch(&q, Duration::ZERO, false);
        }
        assert_eq!(dispatch(&q, us, true).0, 0);
        assert_eq!(dispatch(&q, us, true).0, 1);
        q.drain();
    }

    #[test]
    fn advance_streak_honors_configured_limit_and_resets() {
        for limit in [1, 2, 8, u8::MAX] {
            let q = queue_with_config(
                &[1, 1],
                FairQueueConfig {
                    mlfq_max_consecutive_advances: limit,
                    ..advance_config()
                },
            );
            q.push(task(&q, 0, 8, Some(2)).0);
            q.push(task(&q, 1, 8, Some(0)).0);
            // Keep g1 inside the 4 ms window for two full streaks, even at 255.
            let us = Duration::from_micros(1);
            for _ in 0..2 {
                for _ in 0..limit {
                    assert_eq!(dispatch(&q, us, true), (1, 0));
                }
                assert_eq!(dispatch(&q, us, true), (0, 2));
            }
            q.drain();
        }
    }

    #[test]
    fn advance_counts_other_workers_reservations() {
        let q = queue_with_config(
            &[1, 1],
            FairQueueConfig {
                mlfq_advance_window: queue_config().slice_precharge,
                ..queue_config()
            },
        );
        q.push(task(&q, 1, 8, Some(0)).0);
        let PopResult::Ready(pop) = q.pop() else {
            panic!()
        };
        let guard = DispatchGuard::install();
        q.push(task(&q, 0, 8, Some(2)).0);
        q.push(task(&q, 1, 8, Some(0)).0);
        // The first dispatch was an ordinary win. Its outstanding 500 us
        // alone puts the next level-0 task exactly outside the window.
        assert_eq!(dispatch(&q, Duration::ZERO, true).0, 0);
        settle_current_dispatch(Duration::ZERO);
        assert_eq!(dispatch(&q, Duration::ZERO, false).0, 1);
        drop(pop.task_cell);
        drop(guard);
        q.drain();
    }

    #[test]
    fn advance_allows_concurrent_claims_for_one_group() {
        let q = queue_with_config(&[1, 1], advance_config());
        q.push(task(&q, 0, 8, Some(2)).0);
        for _ in 0..3 {
            q.push(task(&q, 1, 8, Some(0)).0);
        }
        let PopResult::Ready(pop) = q.pop() else {
            panic!()
        };
        let guard = DispatchGuard::install();
        assert_eq!(settle_current_dispatch(Duration::ZERO), (8, 1));
        with_active_for_test(|a| a.borrow().as_ref().unwrap().borrow_mut().begin_poll());

        let ms = Duration::from_millis(1);
        let worker = q.clone();
        thread::spawn(move || {
            // The inline poll's reservation still leaves g1 inside the window.
            assert_eq!(dispatch(&worker, ms, false), (1, 0));
            // The second advance exhausts the streak even after it settles.
            assert_eq!(dispatch(&worker, Duration::ZERO, false), (0, 2));
        })
        .join()
        .unwrap();
        let remaining = q.snapshot();
        assert_eq!(remaining.active_dispatches, 1);
        assert_eq!(
            remaining.reserved_vt,
            weighted_vt(q.shared.config.slice_precharge, 1)
        );
        assert_eq!(settle_current_dispatch(ms), (8, 1));
        drop(pop.task_cell);
        drop(guard);
        assert_eq!(committed(&q, 1), weighted_vt(2 * ms, 1));
        q.drain();
        assert_eq!(q.snapshot().active_dispatches, 0);
        assert_eq!(q.snapshot().reserved_vt, 0);
    }

    #[test]
    fn advance_uses_its_own_initial_level_distribution() {
        let q = queue_with_config(
            &[1, 1],
            FairQueueConfig {
                mlfq_level0_percent: 1,
                mlfq_advance_level0_percent: 50,
                ..advance_config()
            },
        );
        q.push(task(&q, 0, 8, Some(2)).0);
        for level in 0..3 {
            q.push(task(&q, 1, 8, Some(level)).0);
        }
        // Keep the same VT tie. Two advances, then an ordinary claim.
        let mut levels = [0; 3];
        for _ in 0..6000 {
            let (id, level) = dispatch(&q, Duration::ZERO, true);
            if id == 1 {
                levels[level as usize] += 1;
            }
        }
        assert_eq!(levels.iter().sum::<usize>(), 4000);
        for (actual, expected) in levels.into_iter().zip([2000, 1600, 400]) {
            assert!(actual.abs_diff(expected) < 300, "{levels:?}");
        }
        q.drain();
    }

    #[test]
    fn advance_partitions_follow_cancel_eviction_and_retirement() {
        let q = queue_with_config(&[1, 1, 1], advance_config());
        q.push(task(&q, 0, 8, Some(2)).0);
        q.push(task(&q, 1, 8, Some(2)).0);
        let (cell, cancel) = task(&q, 1, 8, Some(0));
        q.push(cell);
        cancel.cancel();
        assert_eq!(dispatch(&q, Duration::ZERO, true).0, 0);
        // A global eviction picks the last key, regardless of partition.
        q.push(task(&q, 2, 8, Some(0)).0);
        q.set_max_tasks(3);
        q.push(task(&q, 0, 16, Some(2)).0);
        assert_eq!(q.snapshot().evicted_tasks, 1);
        dispatch(&q, Duration::ZERO, false);
        assert_eq!(dispatch(&q, Duration::ZERO, false).0, 0);
        q.push(task(&q, 2, 8, Some(0)).0);
        q.shared.provider.group("g2").retire();
        assert_eq!(dispatch(&q, Duration::ZERO, false), (0, 0));
        assert_eq!(dispatch(&q, Duration::ZERO, false), (1, 2));
        assert!(!q.has_ready_task());
    }

    #[test]
    fn weighted_service_does_not_depend_on_batch_size() {
        for (weights, expected) in [
            ([10_000, 10_000], [5_000, 5_000]),
            ([10_000, 40_000], [2_000, 8_000]),
            ([1, 10_000], [1, 9_999]),
            ([10_000, 1], [9_999, 1]),
        ] {
            let q = queue(&weights);
            for _ in 0..32 {
                q.push(task(&q, 0, 0, None).0);
            }
            q.push(task(&q, 1, 0, None).0);
            let mut served = [0usize; 2];
            for i in 0..10_000 {
                served[dispatch(&q, Duration::from_millis(1), true).0 as usize] += 1;
                if (i + 1) % 200 == 0 {
                    // Both groups stay backlogged across every tick.
                    tick(&q, (i + 1) / 100);
                }
            }
            // Check counts to poll precision. An absolute share tolerance of
            // 0.1% can hide a tenfold error for the smallest group.
            assert_eq!(served, expected, "{weights:?}");
            q.drain();
            assert_eq!(q.snapshot().live_tasks, 0);
            assert_eq!(q.snapshot().reserved_vt, 0);
        }
    }

    #[test]
    fn reservations_and_settled_service_are_shared_across_priorities() {
        let q = queue(&[10_000, 10_000]);
        for group in 0..2 {
            q.push(task(&q, group, 8, None).0);
        }
        q.push(task(&q, 0, 16, None).0);

        let PopResult::Ready(high) = q.pop() else {
            panic!("expected a high-priority task");
        };
        let guard = DispatchGuard::install();
        let ms = Duration::from_millis(1);
        // The HIGH poll only has a reservation so far. A second worker selecting
        // between the MEDIUM tasks should already prefer group 1.
        assert_eq!(dispatch(&q, ms, true).0, 1);
        assert_eq!(settle_current_dispatch(4 * ms), (16, 0));
        drop(high.task_cell);
        drop(guard);
        assert_eq!(q.snapshot().reserved_vt, 0);

        // Group 1 has 1 ms of service and group 0 has 4 ms. At the tie the
        // scheduler chooses the smaller group ID.
        for expected in [1, 1, 1, 0] {
            assert_eq!(dispatch(&q, ms, true).0, expected);
        }
        q.drain();
    }

    fn committed(q: &FairQueue, id: u64) -> u128 {
        q.shared.scheduler.state.lock().unwrap().groups[&id].committed_vt
    }

    fn tick(q: &FairQueue, seconds: u64) {
        let scheduler = &q.shared.scheduler;
        scheduler.decay_service_lag(|| scheduler.started_at + Duration::from_secs(seconds));
    }

    #[test]
    fn lazy_decay_tracks_changes_in_the_maximum() {
        let mut clock = super::VtDecay::default();
        clock.advance(1, 100, 100);
        clock.advance(1, 180, 180);
        clock.advance(2, 200, 200);
        // Two actual samples: 20 -> 60 -> 130.
        assert_eq!(clock.apply(0, 20), 130);
        assert_eq!(clock.apply(1, 100), 150);
        clock.advance(4, 300, 300);
        assert_eq!(clock.apply(0, 20), 258);
        clock.advance(u64::MAX, u128::MAX, u128::MAX);
        assert_eq!(clock.apply(1, 20), u128::MAX);
    }

    #[test]
    fn lazy_decay_matches_every_tick_across_protected_turns() {
        let mut clock = super::VtDecay::default();
        // The first sample protects 40. When the cap lifts, the group
        // should start from 40, even if it wasn't touched at epoch 1.
        clock.advance(1, 100, 20);
        clock.advance(2, 300, 250);
        assert_eq!(clock.apply(0, 40), 170);
        assert_eq!(clock.apply(1, 40), 170);

        let mut clock = super::VtDecay::default();
        let initial = [0, 37, 121, 520, 900, 1000];
        let mut eager = initial;
        for epoch in 1..=400 {
            // The cap advances slowly, then follows the maximum closely.
            let high = 1000 + epoch as u128;
            let cap = if epoch <= 300 {
                3 * epoch as u128
            } else {
                high
            };
            clock.advance(epoch, high, cap);
            for (vt, start) in eager.iter_mut().zip(initial) {
                *vt = clock.apply(epoch - 1, *vt);
                assert_eq!(clock.apply(0, start), *vt, "epoch {epoch}, start {start}");
            }
        }
    }

    #[test]
    fn decay_preserves_order_between_waiting_and_returning_groups() {
        let ms = Duration::from_millis(1);
        for evict in [false, true] {
            let q = queue(&[1, 1, 1]);
            for (id, cost) in [(0, 40), (1, 60), (2, 100)] {
                q.push(task(&q, id, 8, None).0);
                dispatch(&q, cost * ms, false);
            }
            q.set_max_tasks(2);
            q.push(task(&q, 1, 8, None).0);
            tick(&q, 2);
            q.push(task(&q, 0, 8, None).0);
            // The stored 60 is stale. The correct order is 70 before 80,
            // so the returning group both runs first and survives eviction.
            assert_eq!(committed(&q, 1), weighted_vt(60 * ms, 1));
            assert_eq!(committed(&q, 0), weighted_vt(70 * ms, 1));
            if evict {
                q.push(task(&q, 2, 16, None).0);
                assert_eq!(q.snapshot().evicted_tasks, 1);
                assert_eq!(dispatch(&q, Duration::ZERO, false).0, 2);
            }
            assert_eq!(dispatch(&q, Duration::ZERO, false).0, 0);
            assert_eq!(committed(&q, 1), weighted_vt(80 * ms, 1));
            q.drain();
        }
    }

    #[test]
    fn decay_includes_remote_service_but_excludes_outstanding_reservations() {
        let us = Duration::from_micros(1);
        for remote in [false, true] {
            let q = queue(&[1, 1, 1]);
            q.push(task(&q, 1, 8, None).0);
            dispatch(&q, 750 * us, false);
            let held = if remote {
                q.charge_remote_penalty(&q.shared.provider.group("g0"), 500 * us);
                None
            } else {
                q.push(task(&q, 0, 8, None).0);
                let PopResult::Ready(pop) = q.pop() else {
                    panic!()
                };
                Some((pop.task_cell, DispatchGuard::install()))
            };
            for id in 0..2 {
                q.push(task(&q, id, 8, None).0);
            }
            q.push(task(&q, 2, 16, None).0);
            assert_eq!(dispatch(&q, 4000 * us, false).0, 2);
            tick(&q, 2);
            // After decay g1 is at 2375 us. A settled 500 us puts g0 at
            // 2250 us, while a 500 us reservation puts it at 2000 + 500.
            let first = if remote { 0 } else { 1 };
            assert_eq!(dispatch(&q, Duration::ZERO, false).0, first);
            assert_eq!(dispatch(&q, Duration::ZERO, false).0, 1 - first);
            drop(held);
            assert_eq!(q.snapshot().reserved_vt, 0);
            q.drain();
        }
    }

    #[test]
    fn half_life_is_independent_of_the_weighted_lag_limit() {
        let ms = Duration::from_millis(1);
        for (half_life, expected_ms) in [(0, 20), (1, 95), (2, 80), (4, 60), (5, 20)] {
            let q = queue_with_decay(&[1, 1], 80 * ms, Duration::from_secs(half_life));
            q.push(task(&q, 1, 8, None).0);
            dispatch(&q, 100 * ms, false);
            // Group 0 starts at the hard floor of 20 ms, even with decay off.
            q.push(task(&q, 0, 8, None).0);
            assert_eq!(committed(&q, 0), weighted_vt(20 * ms, 1));
            dispatch(&q, Duration::ZERO, false);
            for second in 1..=4 {
                tick(&q, second);
            }
            q.push(task(&q, 0, 8, None).0);
            assert_eq!(committed(&q, 0), weighted_vt(expected_ms * ms, 1));
            q.drain();
        }
    }

    #[test]
    fn drain_preserves_pending_decay_for_the_last_settlement() {
        let q = queue(&[1, 1]);
        let ms = Duration::from_millis(1);
        q.push(task(&q, 0, 8, None).0);
        let PopResult::Ready(pop) = q.pop() else {
            panic!()
        };
        let guard = DispatchGuard::install();
        q.push(task(&q, 0, 1, None).0);
        q.push(task(&q, 1, 16, None).0);
        assert_eq!(dispatch(&q, 80 * ms, false).0, 1);
        tick(&q, 2);
        q.drain();
        settle_current_dispatch(ms);
        drop(pop.task_cell);
        drop(guard);
        assert_eq!(committed(&q, 0), weighted_vt(41 * ms, 1));
        assert_eq!(q.snapshot().reserved_vt, 0);
    }

    #[test]
    fn small_recurring_service_differences_do_not_accumulate_indefinitely() {
        let q = queue(&[1, 1, 1]);
        let ms = Duration::from_millis(1);
        for period in 1..=300 {
            for _ in 0..8 {
                for (id, cost) in [(0, 7 * ms), (1, 8 * ms)] {
                    q.push(task(&q, id, 8, None).0);
                    dispatch(&q, cost, false);
                }
            }
            tick(&q, 2 * period);
        }
        // Each period adds 8 ms of lag and halves the total. Without
        // decay this would have reached the 1 s catch-up limit.
        q.push(task(&q, 0, 8, None).0);
        let gap = committed(&q, 1) - committed(&q, 0);
        assert!(gap.abs_diff(weighted_vt(8 * ms, 1)) <= 1);
        // A fresh identity cannot get the full 1 s allowance either.
        q.push(task(&q, 2, 8, None).0);
        assert!(committed(&q, 1) - committed(&q, 2) <= weighted_vt(64 * ms, 1));
        q.drain();
    }

    #[test]
    fn decay_spans_queued_priorities_and_cancellation() {
        let q = queue(&[1, 1]);
        let ms = Duration::from_millis(1);
        let (low, cancel) = task(&q, 0, 1, None);
        q.push(low);
        q.push(task(&q, 1, 16, None).0);
        assert_eq!(dispatch(&q, 80 * ms, false).0, 1);
        tick(&q, 2);
        q.push(task(&q, 0, 8, None).0);
        assert_eq!(dispatch(&q, 2 * ms, false).0, 0);
        assert_eq!(committed(&q, 0), weighted_vt(42 * ms, 1));
        tick(&q, 4);
        cancel.cancel();
        assert_eq!(q.snapshot().queued, 0);
        // Queued and idle intervals count equally: 42 -> 61 -> 70.5 ms.
        tick(&q, 6);
        q.push(task(&q, 0, 8, None).0);
        assert_eq!(
            committed(&q, 0),
            weighted_vt(Duration::from_micros(70_500), 1)
        );
        q.drain();
    }

    #[test]
    fn remote_charge_and_two_inflight_polls_settle_once_each() {
        let q = queue(&[1, 1]);
        let us = Duration::from_micros(1);
        for _ in 0..2 {
            q.push(task(&q, 0, 8, None).0);
        }
        let PopResult::Ready(first) = q.pop() else {
            panic!()
        };
        let first_guard = DispatchGuard::install();
        let PopResult::Ready(second) = q.pop() else {
            panic!()
        };
        let second_guard = DispatchGuard::install();
        q.charge_remote_penalty(&q.shared.provider.group("g0"), 500 * us);
        q.push(task(&q, 1, 8, None).0);
        assert_eq!(dispatch(&q, 8000 * us, false).0, 1);
        tick(&q, 2);
        settle_current_dispatch(100 * us);
        drop(second.task_cell);
        drop(second_guard);
        // (500 + 8000) / 2 + 100. Only the first poll is still reserved.
        assert_eq!(committed(&q, 0), weighted_vt(4350 * us, 1));
        assert_eq!(q.snapshot().reserved_vt, weighted_vt(500 * us, 1));
        settle_current_dispatch(200 * us);
        drop(first.task_cell);
        drop(first_guard);
        let s = q.shared.scheduler.state.lock().unwrap();
        assert_eq!(s.groups[&0].committed_vt, weighted_vt(4550 * us, 1));
        assert_eq!(s.reserved_vt, 0);
        assert_eq!(s.window.max_vt, weighted_vt(8000 * us, 1));
    }

    #[test]
    fn remote_charges_accumulate_across_priorities_and_survive_disabling() {
        let q = queue_with_config(&[1, 1], advance_config());
        let group = q.shared.provider.group("g0");
        let ms = Duration::from_millis(1);
        q.charge_remote_penalty(&group, 3 * ms);
        // One key in each partition, both backed by the same group VT.
        q.push(task(&q, 0, 1, Some(2)).0);
        q.push(task(&q, 0, 16, Some(0)).0);
        q.charge_remote_penalty(&group, 7 * ms);
        q.set_remote_penalty_enabled(false);
        q.charge_remote_penalty(&group, Duration::MAX);
        q.set_remote_penalty_enabled(true);
        {
            let s = q.shared.scheduler.state.lock().unwrap();
            assert_eq!(s.window.max_vt, weighted_vt(10 * ms, 1));
            assert_eq!(s.ready.iter().count(), 2);
            assert!(s.ready.iter().all(|key| key.1 == s.window.max_vt));
        }
        assert_eq!(dispatch(&q, ms, false), (0, 0));
        assert_eq!(committed(&q, 0), weighted_vt(11 * ms, 1));
        assert_eq!(dispatch(&q, ms, false), (0, 2));
    }

    #[test]
    fn remote_charge_uses_weight_at_report_and_applies_pending_decay_first() {
        let q = queue(&[1, 2]);
        let group = q.shared.provider.group("g1");
        let ms = Duration::from_millis(1);
        q.charge_remote_penalty(&group, 6 * ms);
        q.charge_remote_penalty(&q.shared.provider.group("g0"), 11 * ms);
        tick(&q, 2);
        group.update(8, 4);
        q.charge_remote_penalty(&group, 8 * ms);
        // Old charge was 6 / 2 = 3. Decay moves it to (3 + 11) / 2 = 7.
        // Only the new charge uses the updated weight, adding 8 / 4 = 2.
        assert_eq!(committed(&q, 1), weighted_vt(9 * ms, 1));
        group.update(8, 1);
        for id in 0..2 {
            q.push(task(&q, id, 8, None).0);
        }
        assert_eq!(dispatch(&q, ms, false).0, 1);
        assert_eq!(committed(&q, 1), weighted_vt(10 * ms, 1));
        q.drain();
    }

    #[test]
    fn remote_charge_precedes_the_returning_groups_lag_floor() {
        let ms = Duration::from_millis(1);
        let q = queue_with_idle_lag(&[1, 1], 4 * ms);
        q.charge_remote_penalty(&q.shared.provider.group("g0"), 10 * ms);
        q.charge_remote_penalty(&q.shared.provider.group("g1"), 2 * ms);
        assert_eq!(committed(&q, 1), weighted_vt(2 * ms, 1));
        q.push(task(&q, 1, 8, None).0);
        // max(0 + 2, 10 - 4) = 6 ms.
        assert_eq!(committed(&q, 1), weighted_vt(6 * ms, 1));
        q.drain();
    }

    #[test]
    fn remote_charge_larger_than_lag_does_not_permanently_exclude_group() {
        let ms = Duration::from_millis(1);
        let q = queue_with_idle_lag(&[1, 1], 4 * ms);
        let group = q.shared.provider.group("g0");
        q.charge_remote_penalty(&group, 10 * ms);
        q.push(task(&q, 1, 8, None).0);
        // Keep publishing to g0 so its lag floor is reapplied every turn.
        // A separate 10 ms offset would keep g0 behind g1 indefinitely.
        for _ in 0..4 {
            q.push(task(&q, 0, 8, None).0);
            assert_eq!(dispatch(&q, ms, true).0, 1);
        }
        assert_eq!(dispatch(&q, ms, false).0, 0);
        q.drain();
    }

    #[test]
    fn remote_charges_cannot_wrap_the_published_rank() {
        let q = queue(&[1]);
        let group = q.shared.provider.group("g0");
        for _ in 0..5 {
            q.charge_remote_penalty(&group, Duration::MAX);
        }
        assert_eq!(committed(&q, 0), u128::MAX);
        for _ in 0..2 {
            q.push(task(&q, 0, 8, None).0);
        }
        dispatch(&q, Duration::from_millis(1), false);
        assert_eq!(committed(&q, 0), u128::MAX);
        assert_eq!(q.snapshot().reserved_vt, 0);
        q.drain();
    }

    #[test]
    fn equal_weights_follow_the_cse_floor_for_lags_of_at_least_one_slice() {
        let ms = Duration::from_millis(1);
        let weight = 500_000;
        let mut window = super::VtWindow::default();
        let mut max_vt = 0;
        // Include a poll that runs well past its cooperative slice.
        for wall in [ms / 4, ms, 20 * ms, 2000 * ms, ms / 2] {
            window.charge(
                &mut max_vt,
                weighted_vt(wall, weight),
                weighted_vt(ms, weight),
            );
            for lag in [ms, 50 * ms, 1000 * ms] {
                let lag_vt = weighted_vt(lag, weight);
                assert_eq!(window.floor(lag_vt), max_vt.saturating_sub(lag_vt));
            }
        }
    }

    #[test]
    fn equal_peers_joining_across_a_large_step_get_the_same_floor() {
        let ms = Duration::from_millis(1);
        let q = queue(&[1, 10_000, 10_000]);
        q.push(task(&q, 0, 8, None).0);
        q.push(task(&q, 1, 8, None).0);
        assert_eq!(dispatch(&q, ms, false).0, 0);
        q.push(task(&q, 2, 8, None).0);
        // Giving only group 1 the pre-step position makes group 2 wait
        // for 9000 polls of an equally weighted peer.
        assert_eq!(committed(&q, 1), committed(&q, 2));
        assert_eq!(dispatch(&q, ms, true).0, 1);
        assert_eq!(dispatch(&q, ms, false).0, 2);
        dispatch(&q, ms, false);

        // Once the pool was completely idle there is no turn to protect.
        q.push(task(&q, 1, 8, None).0);
        assert_eq!(
            committed(&q, 1),
            weighted_vt(ms, 1) - weighted_vt(1000 * ms, 10_000)
        );
        q.drain();
    }

    #[test]
    fn a_poll_below_the_maximum_cannot_advance_another_groups_floor() {
        let q = queue(&[1, 1000, 10_000]);
        let cost = Duration::from_micros(10);
        for id in 0..3 {
            q.push(task(&q, id, 8, None).0);
        }
        assert_eq!(dispatch(&q, Duration::from_millis(1), false).0, 0);
        // Hold group 2's reservation while group 1 takes another turn.
        // Neither group can reach the maximum set by group 0 here.
        assert_eq!(dispatch(&q, cost, true).0, 1);
        let PopResult::Ready(held) = q.pop() else {
            panic!()
        };
        let guard = DispatchGuard::install();
        assert_eq!(dispatch(&q, cost, false).0, 1);
        // Aging must respect the same protection for the outstanding poll.
        tick(&q, 2);
        assert_eq!(settle_current_dispatch(cost), (8, 2));
        drop(held.task_cell);
        drop(guard);
        assert_eq!(committed(&q, 2), weighted_vt(cost, 10_000));
        q.drain();
    }

    #[test]
    fn zero_idle_lag_keeps_the_weighted_turn_during_contention() {
        let q = queue_with_idle_lag(&[1, 4], Duration::ZERO);
        for id in 0..2 {
            q.push(task(&q, id, 8, None).0);
        }
        for expected in [0, 1, 1, 1, 1, 0] {
            assert_eq!(dispatch(&q, Duration::from_millis(1), true).0, expected);
        }
        q.drain();
    }

    #[test]
    fn new_and_returning_groups_share_the_weighted_lag_floor() {
        let ms = Duration::from_millis(1);
        let q = queue_with_idle_lag(&[1, 2, 4], 4 * ms);
        q.push(task(&q, 1, 8, None).0);
        dispatch(&q, ms, false);
        q.push(task(&q, 0, 8, None).0);
        dispatch(&q, 10 * ms, false);

        q.push(task(&q, 1, 8, None).0);
        q.push(task(&q, 2, 8, None).0);
        assert_eq!(committed(&q, 1), weighted_vt(8 * ms, 1));
        assert_eq!(committed(&q, 2), weighted_vt(9 * ms, 1));
        assert_eq!(dispatch(&q, ms, false).0, 1);
        assert_eq!(dispatch(&q, ms, false).0, 2);
        // Neither dispatch reached the high-water mark.
        assert_eq!(
            q.shared.scheduler.state.lock().unwrap().window.max_vt,
            weighted_vt(10 * ms, 1)
        );
        q.drain();
    }

    #[test]
    fn clamp_busy_group_on_dispatch_without_scanning_ready_groups() {
        let ms = Duration::from_millis(1);
        let q = queue_with_idle_lag(&[1, 1], 2 * ms);
        q.push(task(&q, 0, 8, None).0);
        q.push(task(&q, 1, 16, None).0);
        assert_eq!(dispatch(&q, 8 * ms, false).0, 1);
        // The queued group's stored rank is untouched until its turn.
        assert_eq!(committed(&q, 0), 0);
        let PopResult::Ready(pop) = q.pop() else {
            panic!()
        };
        let guard = DispatchGuard::install();
        assert_eq!(committed(&q, 0), weighted_vt(6 * ms, 1));
        settle_current_dispatch(ms);
        assert_eq!(committed(&q, 0), weighted_vt(7 * ms, 1));
        drop(pop.task_cell);
        drop(guard);
        q.drain();
    }

    #[test]
    fn overlapping_reservations_never_move_or_refund_the_floor() {
        let us = Duration::from_micros(1);
        let q = queue_with_idle_lag(&[1, 1], 1000 * us);
        for _ in 0..2 {
            q.push(task(&q, 0, 8, None).0);
        }
        let PopResult::Ready(first) = q.pop() else {
            panic!()
        };
        let first_guard = DispatchGuard::install();
        let PopResult::Ready(second) = q.pop() else {
            panic!()
        };
        let second_guard = DispatchGuard::install();
        assert_eq!(q.snapshot().reserved_vt, weighted_vt(1000 * us, 1));
        assert_eq!(q.shared.scheduler.state.lock().unwrap().window.max_vt, 0);
        q.push(task(&q, 1, 8, None).0);
        assert_eq!(dispatch(&q, 1700 * us, false).0, 1);

        // A third enqueue clamps only committed service. Both reservations
        // are still visible at all queued priorities.
        for p in [1, 8] {
            q.push(task(&q, 0, p, None).0);
        }
        assert_eq!(committed(&q, 0), weighted_vt(700 * us, 1));
        {
            let s = q.shared.scheduler.state.lock().unwrap();
            assert_eq!(s.ready.iter().count(), 2);
            assert!(s.ready.iter().all(|key| key.1 == weighted_vt(1700 * us, 1)));
        }
        settle_current_dispatch(10 * us);
        drop(second.task_cell);
        drop(second_guard);
        assert_eq!(q.snapshot().reserved_vt, weighted_vt(500 * us, 1));

        // Advance the floor again without another enqueue in group 0.
        q.push(task(&q, 1, 16, None).0);
        assert_eq!(dispatch(&q, 500 * us, false).0, 1);
        settle_current_dispatch(30 * us);
        drop(first.task_cell);
        drop(first_guard);
        assert_eq!(committed(&q, 0), weighted_vt(1230 * us, 1));
        assert_eq!(q.snapshot().reserved_vt, 0);
        assert_eq!(
            q.shared.scheduler.state.lock().unwrap().window.max_vt,
            weighted_vt(2200 * us, 1)
        );
        q.drain();
    }

    #[test]
    fn inline_repoll_and_requeue_do_not_charge_service_twice() {
        let ms = Duration::from_millis(1);
        let q = queue_with_idle_lag(&[1, 1], ms);
        q.push(task(&q, 0, 8, None).0);
        let PopResult::Ready(pop) = q.pop() else {
            panic!()
        };
        let guard = DispatchGuard::install();
        settle_current_dispatch(ms);
        q.push(task(&q, 1, 8, None).0);
        dispatch(&q, 4 * ms, false);
        with_active_for_test(|a| a.borrow().as_ref().unwrap().borrow_mut().begin_poll());
        assert_eq!(committed(&q, 0), weighted_vt(3 * ms, 1));
        assert_eq!(q.snapshot().active_dispatches, 1);
        settle_current_dispatch(ms);
        q.push(pop.task_cell);
        drop(guard);
        assert_eq!(q.snapshot().reserved_vt, 0);
        assert_eq!(committed(&q, 0), weighted_vt(4 * ms, 1));
        q.drain();
    }

    #[test]
    fn can_evict_low_task_from_group_with_high_task() {
        let q = queue(&[10_000]);
        q.set_max_tasks(2);
        q.push(task(&q, 0, 16, Some(0)).0);
        q.push(task(&q, 0, 1, Some(2)).0);
        q.push(task(&q, 0, 8, Some(1)).0);
        assert_eq!(q.snapshot().evicted_tasks, 1);
        assert_eq!(dispatch(&q, Duration::ZERO, false), (0, 0));
        assert_eq!(dispatch(&q, Duration::ZERO, false), (0, 1));
        assert!(matches!(q.pop(), PopResult::Empty));
    }

    #[test]
    fn requeue_preserves_service_charged_at_the_captured_weight() {
        let q = queue(&[10_000, 10_000]);
        q.push(task(&q, 0, 0, None).0);
        q.push(task(&q, 1, 0, None).0);
        let PopResult::Ready(pop) = q.pop() else {
            panic!();
        };
        let guard = DispatchGuard::install();
        let original = with_active_for_test(|a| {
            a.borrow()
                .as_ref()
                .unwrap()
                .borrow()
                .reservation
                .as_ref()
                .unwrap()
                .weight
        });
        q.shared.provider.group("g0").update(8, 40_000);
        with_active_for_test(|a| {
            let active = a.borrow();
            let mut d = active.as_ref().unwrap().borrow_mut();
            assert_eq!(d.reservation.as_ref().unwrap().weight, original);
            let reservation = d.reservation.take().unwrap();
            d.shared
                .scheduler
                .settle(d.queue_key, reservation, Duration::from_millis(1));
        });
        let before = committed(&q, 0);
        assert_eq!(before, weighted_vt(Duration::from_millis(1), 10_000));
        q.push(pop.task_cell);
        drop(guard);
        assert_eq!(
            q.shared.scheduler.state.lock().unwrap().groups[&0].committed_vt,
            before
        );
        q.drain();
    }

    #[test]
    fn strict_priority_eviction_and_cancel_while_gate_closed() {
        let q = queue(&[10_000, 10_000]);
        q.set_max_tasks(1);
        let (low, _) = task(&q, 0, 1, None);
        q.push(low);
        let (high, cancel) = task(&q, 1, 16, None);
        assert_eq!(q.snapshot().evicted_tasks, 1);
        assert_eq!(q.snapshot().live_tasks, 1);
        q.push(high);
        cpu_budget(&q).set_balance_ns(-1e15);
        assert!(matches!(q.pop(), PopResult::Pending { .. }));
        assert!(q.has_ready_task());
        cancel.cancel();
        assert!(!q.has_ready_task());
        assert_eq!(q.snapshot().queued, 0);
        assert_eq!(q.snapshot().live_tasks, 0);
        assert!(matches!(q.pop(), PopResult::Empty));
        // Draining an already canceled queue is idempotent.
        q.drain();
        q.drain();
    }

    #[test]
    fn business_priority_and_mlfq_are_separate() {
        let q = queue_with_config(
            &[10_000, 10_000],
            FairQueueConfig {
                mlfq_level0_percent: 90,
                ..queue_config()
            },
        );
        q.shared.provider.group("g0").update(1, 10_000);
        q.shared.provider.group("g1").update(16, 10_000);
        q.push(task(&q, 0, 0, Some(0)).0);
        for level in 0..3 {
            q.push(task(&q, 1, 0, Some(level)).0);
        }
        let mut levels = [0; 3];
        for _ in 0..20_000 {
            let (group, level) = dispatch(&q, Duration::from_micros(1), true);
            assert_eq!(group, 1);
            levels[level as usize] += 1;
        }
        // Check the configured 90/8/2 split with wide bounds independent
        // of the particular thread_rng stream.
        assert!((17_500..18_500).contains(&levels[0]), "{levels:?}");
        assert!((1_200..2_000).contains(&levels[1]), "{levels:?}");
        assert!((200..600).contains(&levels[2]), "{levels:?}");
        q.drain();
    }

    #[test]
    fn deleted_group_migrates_and_old_generation_releases() {
        let q = queue(&[10_000, 10_000]);
        q.push(task(&q, 1, 0, None).0);
        q.shared.provider.group("g1").retire();
        assert_eq!(dispatch(&q, Duration::from_millis(1), false).0, 0);
        let state = q.shared.scheduler.state.lock().unwrap();
        assert!(!state.groups.contains_key(&1));
        assert_eq!(q.shared.scheduler.live_tasks.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn retired_cancelled_task_does_not_call_out_from_park_validation() {
        struct CheckedProvider {
            policies: [Arc<GroupPolicy>; 2],
            validating: Arc<AtomicBool>,
            calls_in_validation: Arc<AtomicUsize>,
        }
        impl GroupProvider for CheckedProvider {
            fn group(&self, name: &str) -> Arc<GroupPolicy> {
                if self.validating.load(Ordering::Relaxed) {
                    self.calls_in_validation.fetch_add(1, Ordering::Relaxed);
                }
                if name == "g1" {
                    self.policies[1].clone()
                } else {
                    self.policies[0].clone()
                }
            }
        }
        struct WakeOnDrop {
            address: usize,
            validating: Arc<AtomicBool>,
            drops: Arc<AtomicUsize>,
            drops_in_validation: Arc<AtomicUsize>,
        }
        impl Drop for WakeOnDrop {
            fn drop(&mut self) {
                self.drops.fetch_add(1, Ordering::Relaxed);
                if self.validating.load(Ordering::Relaxed) {
                    // Record the violation instead of really reentering park:
                    // a regression must fail this test, not deadlock its process.
                    self.drops_in_validation.fetch_add(1, Ordering::Relaxed);
                } else {
                    // A future destructor may wake another task in the same
                    // pool, which unparks this very parking address.
                    unsafe {
                        parking_lot_core::unpark_all(
                            self.address,
                            parking_lot_core::UnparkToken(0),
                        );
                    }
                }
            }
        }

        let validating = Arc::new(AtomicBool::new(false));
        let calls_in_validation = Arc::new(AtomicUsize::new(0));
        let drops = Arc::new(AtomicUsize::new(0));
        let drops_in_validation = Arc::new(AtomicUsize::new(0));
        let policies = [
            Arc::new(GroupPolicy::new(0, "default".into(), 8, 20_000)),
            Arc::new(GroupPolicy::new(1, "g1".into(), 16, 1_000)),
        ];
        let q = FairQueue::new(
            Arc::new(CheckedProvider {
                policies: policies.clone(),
                validating: validating.clone(),
                calls_in_validation: calls_in_validation.clone(),
            }),
            FairQueueConfig {
                max_tasks: 100,
                max_tasks_per_group: 100,
                ..queue_config()
            },
        );
        let ctx = ResourceControlContext {
            resource_group_name: "g1".into(),
            ..Default::default()
        };
        let metadata = TaskMetadata::from_ctx(&ctx);
        let permit = q.try_acquire(&metadata).unwrap();
        let metadata = permit.metadata(metadata.to_vec());
        let record = q
            .shared
            .scheduler
            .record(
                TaskMetadata::from(metadata.as_slice())
                    .scheduler_id()
                    .unwrap(),
            )
            .unwrap();
        let mut extras = Extras::multilevel_default();
        extras.set_metadata(metadata);
        // The address stays alive for the entire park/unpark operation.
        let address = Arc::as_ptr(&validating) as usize;
        let on_drop = WakeOnDrop {
            address,
            validating: validating.clone(),
            drops: drops.clone(),
            drops_in_validation: drops_in_validation.clone(),
        };
        q.push(TaskCell::new(
            permit.wrap(async move {
                let _on_drop = on_drop;
                futures::future::pending::<()>().await;
            }),
            extras,
        ));
        policies[1].retire();
        // This is the legal interleaving after FairCancellation has set its
        // flag but before it acquires the scheduler lock to remove the entry.
        record.cancelled.store(true, Ordering::Release);

        let mut popped = None;
        unsafe {
            parking_lot_core::park(
                address,
                || {
                    validating.store(true, Ordering::Relaxed);
                    popped = Some(q.pop());
                    validating.store(false, Ordering::Relaxed);
                    // Like YATP finding work in validate, abort the park and
                    // pass ownership back to the runner outside the bucket lock.
                    false
                },
                || {},
                |_, _| {},
                parking_lot_core::ParkToken(1),
                None,
            );
        }
        let was_ready = matches!(popped.as_ref(), Some(PopResult::Ready(_)));
        // Consume PREPARED and drop the task outside validation. Even when
        // cancelled, its dispatch reservation must be settled exactly once.
        let guard = DispatchGuard::install();
        drop(popped);
        drop(guard);
        q.drain();

        assert_eq!(calls_in_validation.load(Ordering::Relaxed), 0);
        assert_eq!(drops_in_validation.load(Ordering::Relaxed), 0);
        assert!(was_ready);
        assert_eq!(drops.load(Ordering::Relaxed), 1);
        let stats = q.snapshot();
        assert_eq!(stats.live_tasks, 0);
        assert_eq!(stats.queued, 0);
        assert_eq!(stats.active_dispatches, 0);
        assert_eq!(stats.reserved_vt, 0);
    }

    #[test]
    fn retired_group_reselects_priority_and_uses_current_default_weight() {
        let q = queue(&[20_000, 1_000, 10_000]);
        let default = q.shared.provider.group("g0");
        let retired = q.shared.provider.group("g1");
        // These updates happen after queue construction: caching the default
        // identity must not freeze its policy values.
        default.update(4, 20_000);
        retired.update(16, 1_000);
        q.push(task(&q, 1, 0, Some(2)).0);
        q.push(task(&q, 2, 0, Some(0)).0);
        retired.retire();

        // The retired priority-16 entry is initially first. Moving it into
        // default's priority-4 group queue must allow priority 8 to run before it.
        assert_eq!(dispatch(&q, Duration::from_millis(1), false), (2, 0));
        {
            let r = q.shared.scheduler.registry.read().unwrap();
            assert_eq!(q.snapshot().live_tasks, 1);
            assert_eq!(r.groups[&1].handle.live_tasks.load(Ordering::Relaxed), 1);
            assert_eq!(r.groups[&0].handle.live_tasks.load(Ordering::Relaxed), 0);
        }
        default.update(4, 40_000);
        let PopResult::Ready(mut pop) = q.pop() else {
            panic!("the migrated task should remain ready");
        };
        let guard = DispatchGuard::install();
        assert_eq!(pop.task_cell.mut_extras().current_level(), 2);
        let queue_key = (4, 0);
        let expected_reservation = weighted_vt(q.shared.config.slice_precharge, 40_000);
        let expected_charge = weighted_vt(Duration::from_millis(3), 40_000);
        let before = q.shared.scheduler.state.lock().unwrap().groups[&queue_key.1].committed_vt;
        with_active_for_test(|active| {
            let active = active.borrow();
            let mut d = active.as_ref().unwrap().borrow_mut();
            assert_eq!(d.queue_key, queue_key);
            assert_eq!(d.reservation.as_ref().unwrap().weight, 40_000);
            assert_eq!(
                d.reservation.as_ref().unwrap().reserved_vt,
                expected_reservation
            );
            assert_eq!(d.record.group.policy.id(), 1);
            assert!(Arc::ptr_eq(&d.group.policy, &default));
            let reservation = d.reservation.take().unwrap();
            d.shared
                .scheduler
                .settle(d.queue_key, reservation, Duration::from_millis(3));
        });
        assert_eq!(
            q.shared.scheduler.state.lock().unwrap().groups[&queue_key.1].committed_vt,
            before + expected_charge
        );
        drop(pop.task_cell);
        drop(guard);
        {
            let state = q.shared.scheduler.state.lock().unwrap();
            assert!(!state.groups.contains_key(&1));
            drop(state);
            assert_eq!(
                q.shared.scheduler.registry.read().unwrap().groups[&0]
                    .handle
                    .live_tasks
                    .load(Ordering::Relaxed),
                0
            );
        }
        let stats = q.snapshot();
        assert_eq!(stats.live_tasks, 0);
        assert_eq!(stats.active_dispatches, 0);
        assert_eq!(stats.reserved_vt, 0);

        // A per-request override is independent of either group's priority.
        let q = queue(&[20_000, 1_000, 10_000]);
        q.shared.provider.group("g0").update(4, 40_000);
        q.push(task(&q, 1, 12, Some(1)).0);
        q.push(task(&q, 2, 0, Some(0)).0);
        q.shared.provider.group("g1").retire();
        assert_eq!(dispatch(&q, Duration::from_millis(1), false), (0, 1));
        assert_eq!(dispatch(&q, Duration::from_millis(1), false), (2, 0));
        assert_eq!(q.snapshot().live_tasks, 0);
    }

    #[test]
    fn retired_group_cancellation_wakes_waiter_in_same_pool() {
        use crate::yatp_pool::{DefaultTicker, YatpPoolBuilder};

        let q = queue(&[10_000, 10_000]);
        let pool = YatpPoolBuilder::new(DefaultTicker::default())
            .thread_count(4, 4, 4)
            .build_fair_pool(q.clone());
        let (senders, receivers): (Vec<_>, Vec<_>) = (0..128)
            .map(|_| futures::channel::oneshot::channel::<()>())
            .unzip();
        let permit = q.try_acquire(&TaskMetadata::default()).unwrap();
        let mut extras = Extras::multilevel_default();
        extras.set_metadata(permit.metadata(vec![]));
        let (started_tx, started_rx) = std::sync::mpsc::channel();
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        pool.spawn(TaskCell::new(
            permit.wrap(async move {
                let mut waiting = Box::pin(futures::future::join_all(receivers));
                let mut started = Some(started_tx);
                futures::future::poll_fn(move |cx| {
                    let result = waiting.as_mut().poll(cx);
                    if let Some(started) = started.take() {
                        // The receivers now hold real wakers for this pool.
                        started.send(()).unwrap();
                    }
                    result
                })
                .await;
                done_tx.send(()).unwrap();
            }),
            extras,
        ));
        started_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        // Keep the sender tasks queued until their group has been retired.
        cpu_budget(&q).set_balance_ns(-1e15);
        let metadata = TaskMetadata::from_ctx(&ResourceControlContext {
            resource_group_name: "g1".into(),
            ..Default::default()
        });
        let mut cancellations = Vec::new();
        for sender in senders {
            let permit = q.try_acquire(&metadata).unwrap();
            cancellations.push(permit.cancellation());
            let mut extras = Extras::multilevel_default();
            extras.set_metadata(permit.metadata(metadata.clone().to_vec()));
            pool.spawn(TaskCell::new(
                permit.wrap(async move { drop(sender) }),
                extras,
            ));
        }
        q.shared.provider.group("g1").retire();
        let cancelling = thread::spawn(move || {
            for cancellation in cancellations {
                cancellation.cancel();
                thread::yield_now();
            }
        });
        cpu_budget(&q).set_balance_ns(1e10);
        done_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        cancelling.join().unwrap();
        pool.shutdown();
        let stats = q.snapshot();
        assert_eq!(stats.queued, 0);
        assert_eq!(stats.live_tasks, 0);
        assert_eq!(stats.active_dispatches, 0);
        assert_eq!(stats.reserved_vt, 0);
    }

    #[test]
    fn dispatch_parallelism_tracks_lifetime_and_online_changes() {
        let q = queue(&[10_000]);
        q.set_parallelism(1);
        let (first, cancel_first) = task(&q, 0, 0, None);
        q.push(first);
        q.push(task(&q, 0, 0, None).0);
        q.push(task(&q, 0, 0, None).0);

        let PopResult::Ready(first) = q.pop() else {
            panic!("first dispatch should be available");
        };
        let first_guard = DispatchGuard::install();
        assert_eq!(q.snapshot().active_dispatches, 1);
        assert!(matches!(q.pop(), PopResult::Pending { .. }));
        // A full parallelism limit must not suppress the preemption hint.
        assert!(q.has_ready_task());

        // Settling one poll and beginning an inline repoll retain the same
        // dispatch slot. Only returning to the scheduler releases it.
        with_active_for_test(|active| {
            let active = active.borrow();
            active.as_ref().unwrap().borrow_mut().settle();
        });
        assert_eq!(q.snapshot().active_dispatches, 1);
        with_active_for_test(|active| {
            let active = active.borrow();
            active.as_ref().unwrap().borrow_mut().begin_poll();
        });
        assert!(matches!(q.pop(), PopResult::Pending { .. }));

        q.set_parallelism(2);
        let PopResult::Ready(second) = q.pop() else {
            panic!("raising parallelism should permit another dispatch");
        };
        let second_guard = DispatchGuard::install();
        assert_eq!(q.snapshot().active_dispatches, 2);
        q.set_parallelism(1);
        assert!(matches!(q.pop(), PopResult::Pending { .. }));
        drop(second.task_cell);
        drop(second_guard);
        assert_eq!(q.snapshot().active_dispatches, 1);
        assert!(matches!(q.pop(), PopResult::Pending { .. }));

        // Cancellation may release live-task capacity, but cannot release the
        // slot of a dispatch that still owns a task cell or a running poll.
        cancel_first.cancel();
        drop(first.task_cell);
        assert_eq!(q.snapshot().active_dispatches, 1);
        assert!(matches!(q.pop(), PopResult::Pending { .. }));
        drop(first_guard);
        assert_eq!(q.snapshot().active_dispatches, 0);
        dispatch(&q, Duration::from_micros(1), false);
        assert_eq!(q.snapshot().active_dispatches, 0);
        assert_eq!(q.snapshot().live_tasks, 0);
        assert!(matches!(q.pop(), PopResult::Empty));
    }

    #[test]
    fn late_publication_cannot_duplicate_a_claim_or_cross_mlfq_levels() {
        let q = queue(&[10_000]);
        let scheduler = &q.shared.scheduler;
        let (mut cell, _) = task(&q, 0, 8, Some(0));
        let id = TaskMetadata::from(cell.mut_extras().metadata())
            .scheduler_id()
            .unwrap();
        let record = scheduler.record(id).unwrap();
        let first = {
            let r = scheduler.registry.read().unwrap();
            let entry = FairTaskCell {
                task_cell: cell,
                record,
            };
            r.groups[&0].tasks.lock().unwrap().push(8, 0, entry)
        };
        // Pause after the first physical insertion. Publishing a different
        // level may only authorize a dequeue from that level.
        q.push(task(&q, 0, 8, Some(2)).0);
        assert_eq!(dispatch(&q, Duration::ZERO, false), (0, 2));
        assert!(!q.has_ready_task());

        q.push(task(&q, 0, 8, Some(0)).0);
        assert_eq!(q.snapshot().queued, 2);
        dispatch(&q, Duration::ZERO, false);
        assert!(
            scheduler.record(id).is_none(),
            "the older task must go first"
        );
        dispatch(&q, Duration::ZERO, false);
        assert_eq!(scheduler.state.lock().unwrap().publish((8, 0), 0, first), 0);
        assert!(matches!(q.pop(), PopResult::Empty));
        assert_eq!(q.snapshot().queued, 0);
        assert_eq!(scheduler.record_count(), 0);
    }

    #[test]
    fn idle_registrations_have_no_ready_entries() {
        let q = queue(&[10_000; 256]);
        for id in 0..256 {
            drop(task(&q, id, 8, None));
        }
        q.push(task(&q, 7, 8, None).0);
        q.push(task(&q, 9, 8, None).0);
        {
            let s = q.shared.scheduler.state.lock().unwrap();
            assert_eq!(s.groups.len(), 256);
            assert_eq!(s.ready.iter().count(), 2);
        }
        q.drain();
        assert_eq!(
            q.shared
                .scheduler
                .state
                .lock()
                .unwrap()
                .ready
                .iter()
                .count(),
            0
        );
    }

    #[test]
    fn shrinking_capacity_does_not_evict_without_admitting() {
        let q = queue(&[10_000, 10_000]);
        for _ in 0..3 {
            q.push(task(&q, 1, 1, None).0);
        }
        q.set_max_tasks(1);
        let high = ResourceControlContext {
            override_priority: 16,
            ..Default::default()
        };
        assert!(q.try_acquire(&TaskMetadata::from_ctx(&high)).is_none());
        assert_eq!(q.snapshot().evicted_tasks, 0);
        assert_eq!(q.snapshot().queued, 3);
        q.drain();
    }

    #[test]
    fn draining_a_retired_group_keeps_the_claim_until_settlement() {
        let q = queue(&[10_000, 10_000]);
        let (cell, cancel) = task(&q, 1, 8, None);
        q.push(cell);
        let PopResult::Ready(pop) = q.pop() else {
            panic!("expected a dispatch")
        };
        let guard = DispatchGuard::install();
        let reserved = q.snapshot().reserved_vt;
        assert!(reserved > 0);
        q.shared.provider.group("g1").retire();
        thread::scope(|scope| {
            scope.spawn(|| cancel.cancel());
            scope.spawn(|| q.drain());
        });
        assert_eq!(q.snapshot().active_dispatches, 1);
        assert_eq!(q.snapshot().reserved_vt, reserved);
        assert_eq!(q.snapshot().live_tasks, 0);
        drop(pop.task_cell);
        drop(guard);
        assert_eq!(q.snapshot().active_dispatches, 0);
        assert_eq!(q.snapshot().reserved_vt, 0);
        assert_eq!(q.shared.scheduler.record_count(), 0);
        assert!(
            !q.shared
                .scheduler
                .state
                .lock()
                .unwrap()
                .groups
                .contains_key(&1)
        );
    }

    #[test]
    fn drain_racing_with_enqueue_cancel_and_pop_leaves_no_live_work() {
        let q = queue(&[10_000; 4]);
        let start = Barrier::new(4);
        let (tasks, cancels): (Vec<_>, Vec<_>) = (0..256).map(|i| task(&q, i % 4, 8, None)).unzip();
        thread::scope(|scope| {
            scope.spawn(|| {
                start.wait();
                for task in tasks {
                    q.push(task);
                }
            });
            scope.spawn(|| {
                start.wait();
                for cancel in cancels.iter().step_by(2) {
                    cancel.cancel();
                }
            });
            scope.spawn(|| {
                start.wait();
                for _ in 0..256 {
                    if let PopResult::Ready(pop) = q.pop() {
                        let guard = DispatchGuard::install();
                        drop(pop.task_cell);
                        drop(guard);
                    }
                }
            });
            start.wait();
            q.drain();
        });
        let stats = q.snapshot();
        assert_eq!(stats.queued, 0);
        assert_eq!(stats.active_dispatches, 0);
        assert_eq!(stats.live_tasks, 0);
        assert_eq!(stats.reserved_vt, 0);
        assert_eq!(q.shared.scheduler.record_count(), 0);
        assert!(q.try_acquire(&TaskMetadata::default()).is_none());
    }

    #[test]
    fn concurrent_admit_dispatch_cancel_and_drain() {
        exercise_concurrent_queue(queue_config());
    }

    #[test]
    fn concurrent_advance_dispatch_cancel_and_drain() {
        for mlfq_policy in [
            MlfqPolicy::Random,
            MlfqPolicy::RoundRobin,
            MlfqPolicy::RoundRobinReset,
        ] {
            exercise_concurrent_queue(FairQueueConfig {
                mlfq_policy,
                ..advance_config()
            });
        }
    }

    fn exercise_concurrent_queue(config: FairQueueConfig) {
        let q = queue_with_config(&[10_000; 16], config);
        q.set_max_tasks(64);
        q.set_parallelism(2);
        let barrier = Arc::new(Barrier::new(9));
        let finished = Arc::new(AtomicUsize::new(0));
        let mut threads = Vec::new();
        for worker in 0..8 {
            let (q, barrier, finished) = (q.clone(), barrier.clone(), finished.clone());
            threads.push(thread::spawn(move || {
                barrier.wait();
                for i in 0..1_000 {
                    if worker == 0 && i % 10 == 0 {
                        tick(&q, 2 * (i / 10 + 1) as u64);
                    }
                    let ctx = ResourceControlContext {
                        resource_group_name: format!("g{}", (worker + i) % 16),
                        override_priority: 1 + (i % 16) as u64,
                        ..Default::default()
                    };
                    if let Some(permit) = q.try_acquire(&TaskMetadata::from_ctx(&ctx)) {
                        let cancel = permit.cancellation();
                        let mut extras = if config.mlfq_advance_window.is_zero() {
                            Extras::multilevel_default()
                        } else {
                            Extras::new_multilevel(0, Some(((worker + i) % 3) as u8))
                        };
                        extras.set_metadata(permit.metadata(TaskMetadata::from_ctx(&ctx).to_vec()));
                        q.push(TaskCell::new(permit.wrap(async {}), extras));
                        if i % 3 == 0 {
                            cancel.cancel();
                        }
                    }
                    if let PopResult::Ready(pop) = q.pop() {
                        let guard = DispatchGuard::install();
                        assert!(q.snapshot().active_dispatches <= 2);
                        thread::yield_now();
                        drop(pop.task_cell);
                        drop(guard);
                        finished.fetch_add(1, Ordering::Relaxed);
                    }
                }
            }));
        }
        barrier.wait();
        for thread in threads {
            thread.join().unwrap();
        }
        q.drain();
        let stats = q.snapshot();
        assert_eq!(stats.queued, 0);
        assert_eq!(stats.live_tasks, 0);
        assert_eq!(stats.active_dispatches, 0);
        assert_eq!(stats.reserved_vt, 0);
        assert!(finished.load(Ordering::Relaxed) > 0);
    }

    #[test]
    fn polls_without_cpu_budget_still_record_cpu_and_settle_wall_time() {
        use cpu_time::ThreadTime;
        use prometheus::IntCounter;

        use crate::yatp_pool::{DefaultTicker, YatpPoolBuilder};

        // A power-of-two weight makes summed VT exact across both polls.
        let mut q = queue_with_config(
            &[1024],
            FairQueueConfig {
                cpu_ratio: None,
                ..queue_config()
            },
        );
        assert_eq!(q.cpu_budget_cores(), None);
        assert!(q.shared.cpu_budget.is_none());
        // Isolate this worker's measurements from concurrently running pools.
        let shared = Arc::get_mut(&mut Arc::get_mut(&mut q).unwrap().shared).unwrap();
        shared.metrics.cpu_nanos = IntCounter::new("cpu", "cpu").unwrap();
        shared.metrics.wall_nanos = IntCounter::new("wall", "wall").unwrap();
        let pool = YatpPoolBuilder::new(DefaultTicker::default())
            .thread_count(1, 1, 1)
            .build_fair_pool(q.clone());
        let permit = q.try_acquire(&TaskMetadata::default()).unwrap();
        let mut extras = Extras::multilevel_default();
        extras.set_metadata(permit.metadata(vec![]));
        let (tx, rx) = std::sync::mpsc::channel();
        pool.spawn(TaskCell::new(
            permit.wrap(async move {
                for i in 0..2 {
                    if i == 1 {
                        yatp::task::future::reschedule().await;
                    }
                    assert!(crate::task_reschedule::is_reschedule_context_active());
                    let start = ThreadTime::now();
                    while start.elapsed() < Duration::from_micros(100) {
                        std::hint::spin_loop();
                    }
                }
                tx.send(()).unwrap();
            }),
            extras,
        ));
        rx.recv_timeout(Duration::from_secs(5)).unwrap();
        pool.shutdown();
        assert!(q.shared.metrics.cpu_nanos.get() >= 200_000);
        let wall = Duration::from_nanos(q.shared.metrics.wall_nanos.get());
        assert!(wall > Duration::ZERO);
        assert_eq!(committed(&q, 0), weighted_vt(wall, 1024));
        assert_eq!(q.snapshot().reserved_vt, 0);
    }

    #[test]
    fn real_pool_requeue_cancel_and_poll_accounting() {
        use crate::yatp_pool::{DefaultTicker, YatpPoolBuilder};
        let q = queue(&[10_000, 10_000]);
        assert_eq!(q.cpu_budget_cores(), Some(128.0));
        let initial_balance = cpu_budget(&q).balance_ns();
        let pool = YatpPoolBuilder::new(DefaultTicker::default())
            .thread_count(2, 2, 2)
            .build_fair_pool(q.clone());
        let (tx, rx) = std::sync::mpsc::channel();
        for group in 0..2 {
            let ctx = ResourceControlContext {
                resource_group_name: format!("g{group}"),
                ..Default::default()
            };
            let permit = q.try_acquire(&TaskMetadata::from_ctx(&ctx)).unwrap();
            let mut extras = Extras::multilevel_default();
            extras.set_metadata(permit.metadata(TaskMetadata::from_ctx(&ctx).to_vec()));
            let tx = tx.clone();
            pool.spawn(TaskCell::new(
                permit.wrap(async move {
                    for _ in 0..10 {
                        let start = Instant::now();
                        while start.elapsed() < Duration::from_micros(200) {
                            std::hint::spin_loop();
                        }
                        yatp::task::future::yield_to_scheduler().await;
                    }
                    tx.send(()).unwrap();
                }),
                extras,
            ));
        }
        for _ in 0..2 {
            rx.recv_timeout(Duration::from_secs(5)).unwrap();
        }
        pool.shutdown();
        assert_eq!(q.snapshot().reserved_vt, 0);
        assert_eq!(q.snapshot().live_tasks, 0);
        // Even short polls that never yield in a scanner consume tokens.
        assert!(cpu_budget(&q).balance_ns() < initial_balance);
    }

    #[test]
    fn short_inline_polls_cannot_bypass_cpu_gate() {
        use yatp::task::future::reschedule;

        use crate::yatp_pool::{DefaultTicker, YatpPoolBuilder};

        let q = queue(&[10_000]);
        let pool = YatpPoolBuilder::new(DefaultTicker::default())
            .thread_count(1, 1, 1)
            .build_fair_pool(q.clone());
        let permit = q.try_acquire(&TaskMetadata::default()).unwrap();
        let mut extras = Extras::multilevel_default();
        extras.set_metadata(permit.metadata(vec![]));
        let task_queue = q.clone();
        let (tx, rx) = std::sync::mpsc::channel();
        pool.spawn(TaskCell::new(
            permit.wrap(async move {
                // A scanner yield with no competing work should repoll inline.
                reschedule().await;
                cpu_budget(&task_queue).set_balance_ns(-1e15);
                tx.send(()).unwrap();
                reschedule().await;
                tx.send(()).unwrap();
            }),
            extras,
        ));
        rx.recv_timeout(Duration::from_secs(5)).unwrap();
        // The second inline poll must return the task to the queue on CPU debt.
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let stats = q.snapshot();
            if stats.queued == 1 && stats.active_dispatches == 0 {
                break;
            }
            assert!(rx.try_recv().is_err(), "resumed with CPU debt");
            assert!(Instant::now() < deadline, "task was not requeued");
            thread::yield_now();
        }
        // Only the initial enqueue and the forced yield consumed a sequence.
        assert_eq!(
            q.shared.scheduler.registry.read().unwrap().groups[&0]
                .tasks
                .lock()
                .unwrap()
                .issued(8),
            2
        );
        cpu_budget(&q).set_balance_ns(1e9);
        rx.recv_timeout(Duration::from_secs(5)).unwrap();
        pool.shutdown();
        assert_eq!(q.snapshot().live_tasks, 0);
        assert_eq!(q.snapshot().reserved_vt, 0);
    }

    #[test]
    fn shutdown_releases_async_waiters_with_live_queue_handle() {
        use crate::yatp_pool::{DefaultTicker, YatpPoolBuilder};
        let q = queue(&[10_000]);
        let pool = YatpPoolBuilder::new(DefaultTicker::default()).build_fair_pool(q.clone());
        let permit = q.try_acquire(&TaskMetadata::default()).unwrap();
        let mut extras = Extras::multilevel_default();
        extras.set_metadata(permit.metadata(vec![]));
        let (tx, rx) = std::sync::mpsc::channel();
        pool.spawn(TaskCell::new(
            permit.wrap(async move {
                tx.send(()).unwrap();
                futures::future::pending::<()>().await;
            }),
            extras,
        ));
        rx.recv_timeout(Duration::from_secs(5)).unwrap();
        pool.shutdown();
        assert_eq!(q.snapshot().live_tasks, 0);
        assert_eq!(q.snapshot().reserved_vt, 0);
        assert_eq!(q.shared.scheduler.record_count(), 0);
    }

    #[test]
    fn poll_panic_releases_record_and_reservation() {
        let q = queue(&[10_000]);
        q.push(task(&q, 0, 0, None).0);
        let PopResult::Ready(pop) = q.pop() else {
            panic!();
        };
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _dispatch = DispatchGuard::install();
            let record =
                with_active_for_test(|a| a.borrow().as_ref().unwrap().borrow().record.clone());
            // An additional test-only permit exercises the exact poll wrapper
            // on an installed dispatch, without letting a worker panic escape.
            let permit = FairTaskPermit::new(&record);
            futures::executor::block_on(permit.wrap(async {
                panic!("test poll unwind");
            }));
        }));
        assert!(result.is_err());
        drop(pop.task_cell);
        assert_eq!(q.snapshot().active_dispatches, 0);
        assert_eq!(q.snapshot().reserved_vt, 0);
        assert_eq!(q.snapshot().live_tasks, 0);
        assert_eq!(q.shared.scheduler.record_count(), 0);
    }

    struct CancelDropProbe(std::sync::mpsc::Sender<()>);

    impl Drop for CancelDropProbe {
        fn drop(&mut self) {
            let _ = self.0.send(());
        }
    }

    fn spawn_external_io_waiter(
        q: &Arc<FairQueue>,
        pool: &yatp::ThreadPool<TaskCell>,
    ) -> (
        FairCancellation,
        futures::channel::oneshot::Sender<()>,
        std::sync::mpsc::Receiver<()>,
    ) {
        let permit = q.try_acquire(&TaskMetadata::default()).unwrap();
        let cancellation = permit.cancellation();
        let mut extras = Extras::multilevel_default();
        extras.set_metadata(permit.metadata(vec![]));
        let (io_tx, mut io_rx) = futures::channel::oneshot::channel::<()>();
        let (polled_tx, polled_rx) = std::sync::mpsc::channel();
        let (dropped_tx, dropped_rx) = std::sync::mpsc::channel();
        let probe = CancelDropProbe(dropped_tx);
        pool.spawn(TaskCell::new(
            permit.wrap(async move {
                let _probe = probe;
                let mut polled_tx = Some(polled_tx);
                let _ = futures::future::poll_fn(move |cx| {
                    // The oneshot receiver stores the real YATP waker here.
                    let result = Pin::new(&mut io_rx).poll(cx);
                    assert!(result.is_pending());
                    if let Some(tx) = polled_tx.take() {
                        tx.send(()).unwrap();
                    }
                    result
                })
                .await;
            }),
            extras,
        ));
        polled_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        // Ensure the first poll and dispatch have exited; this exercises an actual
        // IO-waiting task, rather than only cancellation racing its first poll.
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let idle = {
                let stats = q.snapshot();
                stats.queued == 0 && stats.active_dispatches == 0
            };
            if idle {
                break;
            }
            assert!(Instant::now() < deadline, "IO waiter never became idle");
            thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(q.snapshot().live_tasks, 1);
        (cancellation, io_tx, dropped_rx)
    }

    #[test]
    fn cancellation_drops_external_io_future_without_completing_io() {
        use crate::yatp_pool::{DefaultTicker, YatpPoolBuilder};

        let q = queue(&[10_000]);
        let pool = YatpPoolBuilder::new(DefaultTicker::default())
            .thread_count(1, 1, 1)
            .build_fair_pool(q.clone());
        let (cancel, io_tx, dropped_rx) = spawn_external_io_waiter(&q, &pool);
        // Cleanup must not require normal CPU-budget admission.
        cpu_budget(&q).set_balance_ns(-1e15);
        cancel.cancel();
        dropped_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        assert_eq!(q.snapshot().live_tasks, 0);
        assert_eq!(q.snapshot().reserved_vt, 0);
        assert_eq!(q.snapshot().queued, 0);
        assert_eq!(q.shared.scheduler.record_count(), 0);
        // Keep the IO sender alive until after the DropProbe assertion. Its
        // receiver must already have been dropped by cancellation itself.
        assert!(io_tx.send(()).is_err());
        pool.shutdown();
    }

    #[test]
    fn shutdown_drops_external_io_future_with_live_queue_and_sender() {
        use crate::yatp_pool::{DefaultTicker, YatpPoolBuilder};

        let q = queue(&[10_000]);
        let pool = YatpPoolBuilder::new(DefaultTicker::default())
            .thread_count(1, 1, 1)
            .build_fair_pool(q.clone());
        let (_cancel, io_tx, dropped_rx) = spawn_external_io_waiter(&q, &pool);
        pool.shutdown();
        dropped_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        assert_eq!(q.snapshot().live_tasks, 0);
        assert_eq!(q.snapshot().reserved_vt, 0);
        assert_eq!(q.snapshot().queued, 0);
        assert_eq!(q.shared.scheduler.record_count(), 0);
        assert!(io_tx.send(()).is_err());
    }
    #[test]
    #[ignore = "manual full-poll contention measurement"]
    fn fair_pool_poll_benchmark() {
        use crate::yatp_pool::{DefaultTicker, YatpPoolBuilder};
        for workers in [1, 8, 32] {
            for groups in [1, 16, 256] {
                let q = queue(&vec![10_000; groups]);
                let pool = YatpPoolBuilder::new(DefaultTicker::default())
                    .thread_count(workers, workers, workers)
                    .build_fair_pool(q.clone());
                let tasks = groups.max(workers);
                let iterations = 20_000 / tasks;
                let (tx, rx) = std::sync::mpsc::channel();
                let start = Instant::now();
                for task in 0..tasks {
                    let ctx = ResourceControlContext {
                        resource_group_name: format!("g{}", task % groups),
                        ..Default::default()
                    };
                    let permit = q.try_acquire(&TaskMetadata::from_ctx(&ctx)).unwrap();
                    let mut extras = Extras::multilevel_default();
                    extras.set_metadata(permit.metadata(TaskMetadata::from_ctx(&ctx).to_vec()));
                    let tx = tx.clone();
                    pool.spawn(TaskCell::new(
                        permit.wrap(async move {
                            for _ in 0..iterations {
                                yatp::task::future::yield_to_scheduler().await;
                            }
                            tx.send(()).unwrap();
                        }),
                        extras,
                    ));
                }
                for _ in 0..tasks {
                    rx.recv_timeout(Duration::from_secs(30)).unwrap();
                }
                eprintln!(
                    "full-poll workers={workers} groups={groups} polls/s={:.0}",
                    (iterations + 1) as f64 * tasks as f64 / start.elapsed().as_secs_f64()
                );
                pool.shutdown();
                assert_eq!(q.snapshot().reserved_vt, 0);
                assert_eq!(q.snapshot().live_tasks, 0);
            }
        }
    }

    #[test]
    #[ignore = "manual queue contention measurement"]
    fn fair_queue_contention_benchmark() {
        for workers in [1, 8, 32] {
            for groups in [1, 16, 256] {
                let q = queue(&vec![10_000; groups]);
                for group in 0..groups {
                    for _ in 0..workers {
                        q.push(task(&q, group, 0, None).0);
                    }
                }
                let start = Instant::now();
                let mut threads = Vec::new();
                for _ in 0..workers {
                    let q = q.clone();
                    threads.push(thread::spawn(move || {
                        for _ in 0..10_000 {
                            dispatch(&q, Duration::from_millis(1), true);
                        }
                    }));
                }
                for thread in threads {
                    thread.join().unwrap();
                }
                eprintln!(
                    "workers={workers} groups={groups} dispatches/s={:.0}",
                    workers as f64 * 10_000.0 / start.elapsed().as_secs_f64()
                );
                q.drain();
            }
        }
    }

    #[test]
    fn continuation_record_is_scoped_to_the_active_pool() {
        let a = queue(&[10_000]);
        let b = queue(&[10_000, 10_000]);

        // Keep B's first task alive outside its queue, with an idle group queue at VT
        // 0.
        b.push(task(&b, 0, 0, None).0);
        let PopResult::Ready(held_b) = b.pop() else {
            panic!("B's first task should be ready");
        };
        let b_guard = DispatchGuard::install();
        let record_b = with_active_for_test(|active| {
            let active = active.borrow();
            let mut d = active.as_ref().unwrap().borrow_mut();
            let reservation = d.reservation.take().unwrap();
            d.shared
                .scheduler
                .settle(d.queue_key, reservation, Duration::ZERO);
            d.record.clone()
        });
        drop(b_guard);
        b.push(task(&b, 1, 0, None).0);
        dispatch(&b, Duration::from_secs(2), false);
        let reference_vt = weighted_vt(Duration::from_secs(1), 10_000);
        assert!(reference_vt > 0);
        assert_eq!(
            b.shared.scheduler.state.lock().unwrap().groups[&0].committed_vt,
            0
        );

        // The two pools allocate the same first ID. Requeueing B from A's runner
        // must use B's registry and apply idle placement against B's reference.
        a.push(task(&a, 0, 0, None).0);
        let PopResult::Ready(held_a) = a.pop() else {
            panic!("A's first task should be ready");
        };
        let a_guard = DispatchGuard::install();
        let record_a = with_active_for_test(|active| {
            active.borrow().as_ref().unwrap().borrow().record.clone()
        });
        assert_eq!(record_a.id, record_b.id);
        assert!(Arc::ptr_eq(
            &execution::continuation_record(&a.shared, record_a.id).unwrap(),
            &record_a,
        ));
        assert!(execution::continuation_record(&b.shared, record_b.id).is_none());
        b.push(held_b.task_cell);
        {
            let state = b.shared.scheduler.state.lock().unwrap();
            assert_eq!(state.groups[&0].committed_vt, reference_vt);
            assert!(Arc::ptr_eq(
                &b.shared.scheduler.record(record_b.id).unwrap(),
                &record_b
            ));
            assert_eq!(state.queued, 1);
        }
        // The ordinary same-pool continuation still requeues successfully.
        a.push(held_a.task_cell);
        drop(a_guard);
        assert_eq!(a.snapshot().queued, 1);
        assert_eq!(b.snapshot().queued, 1);
        a.drain();
        b.drain();
        for q in [&a, &b] {
            assert_eq!(q.snapshot().live_tasks, 0);
            assert_eq!(q.snapshot().reserved_vt, 0);
        }
    }

    #[test]
    fn continuation_rechecks_cancel_and_close_after_saved_waker_drop() {
        use std::task::{Wake, Waker};

        struct ReenterOnDrop {
            queue: Arc<FairQueue>,
            cancel: FairCancellation,
            close: bool,
            drops: Arc<AtomicUsize>,
        }
        impl Wake for ReenterOnDrop {
            fn wake(self: Arc<Self>) {}
        }
        impl Drop for ReenterOnDrop {
            fn drop(&mut self) {
                // A waker destructor may reenter the runner and the scheduler.
                // Neither ACTIVE's borrow nor its dispatch borrow may escape the
                // continuation lookup into this callout.
                with_active_for_test(|active| {
                    let active = active
                        .try_borrow_mut()
                        .expect("ACTIVE borrow escaped lookup");
                    let _dispatch = active
                        .as_ref()
                        .unwrap()
                        .try_borrow_mut()
                        .expect("dispatch borrow escaped lookup");
                });
                if self.close {
                    self.queue.drain();
                } else {
                    self.cancel.cancel();
                }
                self.drops.fetch_add(1, Ordering::Relaxed);
            }
        }

        for close in [false, true] {
            let q = queue(&[10_000]);
            let (cell, cancel) = task(&q, 0, 0, None);
            q.push(cell);
            let PopResult::Ready(pop) = q.pop() else {
                panic!("task should be ready");
            };
            let guard = DispatchGuard::install();
            let record = with_active_for_test(|active| {
                active.borrow().as_ref().unwrap().borrow().record.clone()
            });
            let drops = Arc::new(AtomicUsize::new(0));
            let waker = Waker::from(Arc::new(ReenterOnDrop {
                queue: q.clone(),
                cancel,
                close,
                drops: drops.clone(),
            }));
            record.waker.register(&waker);
            drop(waker);

            // push first obtains the live Arc from ACTIVE, then takes and drops
            // the saved waker. Its callback releases that same TaskRecord before the
            // final enqueue, which must reject rather than resurrect the task.
            q.push(pop.task_cell);
            drop(guard);
            assert_eq!(drops.load(Ordering::Relaxed), 1);
            assert!(record.cancelled.load(Ordering::Acquire));
            assert!(record.released.load(Ordering::Acquire));
            let stats = q.snapshot();
            assert_eq!(stats.queued, 0);
            assert_eq!(stats.live_tasks, 0);
            assert_eq!(stats.active_dispatches, 0);
            assert_eq!(stats.reserved_vt, 0);
            assert!(!q.shared.scheduler.has_queued_task());
            assert!(!q.has_ready_task());
            assert!(matches!(q.pop(), PopResult::Empty));
            q.drain();
        }
    }

    #[test]
    fn ready_hint_tracks_queue_even_when_cpu_limited() {
        let q = queue(&[10_000, 10_000]);
        q.set_max_tasks(1);
        assert!(!q.has_ready_task());
        q.push(task(&q, 0, 1, None).0);
        assert!(q.has_ready_task());
        let (high, cancel) = task(&q, 1, 16, None);
        // Admission evicted the last queued task, but the new permit has not
        // published its TaskCell yet. Live count is not a readiness hint.
        assert_eq!(q.snapshot().live_tasks, 1);
        assert_eq!(q.snapshot().evicted_tasks, 1);
        assert!(!q.shared.scheduler.has_queued_task());
        assert!(!q.has_ready_task());
        q.push(high);
        assert!(q.has_ready_task());
        cpu_budget(&q).set_balance_ns(-1e15);
        // The preemption hint stays true, but dispatch still needs credit.
        assert!(q.has_ready_task());
        assert!(matches!(q.pop(), PopResult::Pending { .. }));
        cpu_budget(&q).set_balance_ns(1e10);
        assert!(q.has_ready_task());
        cancel.cancel();
        assert!(!q.shared.scheduler.has_queued_task());
        assert!(!q.has_ready_task());

        q.push(task(&q, 0, 0, None).0);
        let PopResult::Ready(pop) = q.pop() else {
            panic!("the last queued task should be ready");
        };
        let guard = DispatchGuard::install();
        assert!(!q.shared.scheduler.has_queued_task());
        assert!(!q.has_ready_task());
        drop(pop.task_cell);
        drop(guard);
        q.push(task(&q, 0, 0, None).0);
        assert!(q.has_ready_task());
        q.drain();
        assert!(!q.shared.scheduler.has_queued_task());
        assert!(!q.has_ready_task());
        assert_eq!(q.snapshot().live_tasks, 0);
    }

    #[test]
    fn stale_empty_hint_cannot_hide_throttled_work() {
        let q = queue(&[10_000]);
        q.push(task(&q, 0, 1, None).0);
        cpu_budget(&q).set_balance_ns(-1e15);
        // Simulate a worker missing the nonempty publication. Returning Empty
        // here would allow an indefinite park with a queued task.
        q.shared
            .scheduler
            .queued_nonempty
            .store(false, Ordering::Release);
        assert!(matches!(q.pop(), PopResult::Pending { .. }));
        q.drain();
        assert!(matches!(q.pop(), PopResult::Empty));
    }

    #[test]
    fn ready_hint_survives_retirement_and_full_parallelism() {
        let q = queue(&[10_000, 10_000]);
        q.set_parallelism(1);
        q.push(task(&q, 1, 0, None).0);
        q.shared.provider.group("g1").retire();
        assert!(q.has_ready_task());
        // Observe the intermediate scheduler transition before FairQueue::pop
        // retries: transferring the sole entry must publish a nonempty state.
        assert!(matches!(q.shared.scheduler.pop(None), Selection::Retry,));
        assert!(q.shared.scheduler.has_queued_task());
        assert!(q.has_ready_task());
        assert_eq!(q.snapshot().queued, 1);
        q.push(task(&q, 0, 0, None).0);
        let PopResult::Ready(first) = q.pop() else {
            panic!("migrated task should be ready");
        };
        let guard = DispatchGuard::install();
        assert_eq!(q.snapshot().active_dispatches, 1);
        assert!(q.has_ready_task());
        assert!(matches!(q.pop(), PopResult::Pending { .. }));
        drop(first.task_cell);
        drop(guard);
        dispatch(&q, Duration::from_micros(1), false);
        assert!(!q.has_ready_task());
        assert_eq!(q.snapshot().live_tasks, 0);
        assert_eq!(q.snapshot().reserved_vt, 0);
    }
}
