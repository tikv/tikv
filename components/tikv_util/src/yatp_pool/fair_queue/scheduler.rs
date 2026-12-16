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
    FairQueueConfig, FairQueueStats, GroupPolicy, Shared,
    clock::{Change, FairClock},
    effective_priority,
    task::{FairTaskPermit, TaskRecord},
    task_queues::{GroupTasks, LEVEL_TIME_THRESHOLDS, PRIORITY_SLOTS},
};

// Fixed-point weighted nanoseconds, separate from the CPU gate's token units.
// Scaling preserves small charges even when a group has a very large weight.
pub(super) const VT_SCALE: u128 = 1 << 32;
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
type ReadyKey = (Reverse<u32>, i128, u64);

// At most one capacity-limited early ordering per RG at a time. An early
// poll costs four times its wall time, a normal poll earns its wall time.
// This targets 1/5 of service per priority, with 1 ms burst allowance.
// Keep outstanding claims separate so capping a refill never loses one.
const EARLY_COST: i128 = 4;
const EARLY_BURST_NS: i128 = 1_000_000;
const EARLY_CLAIM_NS: i128 = 500_000;
const PROTECTED_LAG: i128 = 1_000_000 * VT_SCALE as i128;

#[derive(Default)]
struct EarlyBudget {
    balance: i128,
    reserved: i128,
}

impl EarlyBudget {
    fn available(&self) -> bool {
        self.balance >= (self.reserved + EARLY_CLAIM_NS) * EARLY_COST
    }

    fn settle(&mut self, early: bool, ns: i128) {
        if early {
            self.reserved -= EARLY_CLAIM_NS;
            // A non-preemptible poll can overdraw the budget. Keep the debt.
            self.balance -= EARLY_COST * ns;
        } else if self.balance < EARLY_BURST_NS * EARLY_COST {
            self.balance = (self.balance + ns).min(EARLY_BURST_NS * EARLY_COST);
        }
    }
}

// Reservation and settlement use the same captured weight even if
// resource-group metadata changes during execution.
fn weighted_vt(cost: Duration, weight: u64) -> u128 {
    cost.as_nanos() * VT_SCALE / weight.max(1) as u128
}

/// A dormant queue either owes local service or can start accumulating
/// response credit. Each timestamp belongs to a different virtual clock.
enum Idle {
    Repaying(u128),
    Since { vt: i128, busy: u128 },
}

#[derive(Default)]
struct GroupQueue {
    queued: [usize; LEVEL_NUM],
    published: [u64; LEVEL_NUM],
    running: usize,
    weight: u64,
    offset_vt: i128,
    // Same position without charges from concurrently active priorities.
    // Only debt incurred at this priority may dilute its future entitlement.
    local_vt: i128,
    idle: Option<Idle>,
    saved_credit: i128,
    saved_local_credit: i128,
}

impl GroupQueue {
    fn demand(&self) -> usize {
        self.running + self.queued.iter().sum::<usize>()
    }

    fn leave(&mut self, id: u64, clock: &mut FairClock, service: u128) {
        let local_credit_vt = clock.departure_credit_vt(self.local_vt, self.weight);
        let other_service_vt = service as i128 + self.offset_vt - self.local_vt;
        let credit_vt = local_credit_vt - other_service_vt;
        let mut debt_vt = (-local_credit_vt).min(-credit_vt).max(0);
        let weight = i128::from(self.weight);
        // A sub-ns discrepancy can arise even with a single uncontested
        // poll. Preserve it in both positions without blocking idle credit.
        if debt_vt * weight < VT_SCALE as i128 {
            debt_vt = 0;
        }
        self.saved_credit = (credit_vt + debt_vt).saturating_mul(weight);
        self.saved_local_credit = (local_credit_vt + debt_vt).saturating_mul(weight);
        self.idle = Some(if debt_vt > 0 {
            Idle::Repaying(clock.defer(id, self.weight, debt_vt as u128))
        } else {
            Idle::Since {
                vt: clock.vt,
                busy: clock.busy,
            }
        });
    }

    fn enter(&mut self, id: u64, clock: &mut FairClock, service: u128, weight: u64, limit: i128) {
        let debt = match self.idle.take() {
            Some(Idle::Repaying(deadline)) => clock.withdraw(id, self.weight, deadline),
            _ => 0,
        };
        let credit = self.saved_credit.min(limit);
        self.offset_vt = clock.vt - service as i128 - (credit - debt) / i128::from(weight);
        self.local_vt = clock.vt - (self.saved_local_credit.min(limit) - debt) / i128::from(weight);
    }

    // Keep both differences in service units across a live quota change.
    fn reweight(&mut self, clock: i128, service: u128, weight: u64) {
        let convert =
            |delta: i128| delta.saturating_mul(i128::from(self.weight)) / i128::from(weight);
        self.offset_vt =
            clock - service as i128 - convert(clock - service as i128 - self.offset_vt);
        self.local_vt = clock - convert(clock - self.local_vt);
    }
}

struct GroupState {
    handle: Arc<GroupHandle>,
    committed_vt: u128,
    reserved_vt: u128,
    remote: Duration,
    // Weight used for the published key. Reading a concurrently updated
    // policy when removing that key could leave a stale ready entry.
    remote_weight: u64,
    queues: [Option<Box<GroupQueue>>; PRIORITY_SLOTS],
    ready_priorities: u32,
    running: usize,
    // A single balance in Q32 ns for the entire RG, including overrides.
    // Refill only when returning to the priority where the group went idle.
    last_service_priority: u32,
    early_credit: u128,
}

impl GroupState {
    fn queue(&self, priority: u32) -> &GroupQueue {
        self.queues[priority as usize].as_deref().unwrap()
    }

    fn queue_mut(&mut self, priority: u32) -> &mut GroupQueue {
        self.queues[priority as usize].as_deref_mut().unwrap()
    }

    fn rank(&self) -> i128 {
        let remote = if self.remote.is_zero() {
            0
        } else {
            weighted_vt(self.remote, self.remote_weight)
        };
        (self.committed_vt + self.reserved_vt + remote) as i128
    }

    // Only the highest ready priority can win. A poll in flight claims
    // the entire preference until settlement, even with zero VT precharge.
    fn early_key(&self) -> Option<ReadyKey> {
        if self.early_credit == 0 || self.running != 0 || self.ready_priorities == 0 {
            return None;
        }
        let p = self.ready_priorities.ilog2();
        let q = self.queue(p);
        let discount = self.early_credit / u128::from(q.weight);
        Some((
            Reverse(p),
            self.rank() + q.offset_vt - discount as i128,
            self.handle.policy.id(),
        ))
    }

    fn reindex_early(&self, index: &mut BTreeSet<ReadyKey>, old: Option<ReadyKey>) {
        let new = self.early_key();
        if old != new {
            if let Some(key) = old {
                assert!(index.remove(&key));
            }
            if let Some(key) = new {
                assert!(index.insert(key));
            }
        }
    }

    fn reindex(&self, ready: &mut BTreeSet<ReadyKey>, old: i128, new: i128) {
        if old == new {
            return;
        }
        let mut priorities = self.ready_priorities;
        while priorities != 0 {
            let p = priorities.trailing_zeros();
            priorities &= priorities - 1;
            let offset = self.queue(p).offset_vt;
            let id = self.handle.policy.id();
            assert!(ready.remove(&(Reverse(p), old + offset, id)));
            ready.insert((Reverse(p), new + offset, id));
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
                    state.remove_group(*id);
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
        state.groups.insert(
            policy.id(),
            GroupState {
                handle,
                committed_vt: 0,
                reserved_vt: 0,
                remote: Duration::ZERO,
                remote_weight: policy.weight(),
                queues: Default::default(),
                ready_priorities: 0,
                running: 0,
                last_service_priority: 0,
                early_credit: 0,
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
    ready: BTreeSet<ReadyKey>,
    // Keep the unmodified winner available for fairness protection and
    // eviction. The second index contains only eligible returning groups.
    early: BTreeSet<ReadyKey>,
    early_limit: u128,
    budgets: [EarlyBudget; PRIORITY_SLOTS],
    clocks: [FairClock; PRIORITY_SLOTS],
    idle_credit_limit: i128,
    remote_enabled: bool,
    queued: usize,
    reserved_vt: u128,
    parallelism: usize,
    evicted: u64,
    closed: bool,
}

impl State {
    // A retired, empty generation can still have outstanding deadlines.
    fn remove_group(&mut self, id: u64) {
        if !self.closed {
            let now = Instant::now();
            for p in 1..PRIORITY_SLOTS {
                if self.groups[&id].queues[p]
                    .as_ref()
                    .is_some_and(|q| matches!(q.idle, Some(Idle::Repaying(_))))
                {
                    self.advance(p as u32, now);
                    let q = self.groups[&id].queue(p as u32);
                    if let Some(Idle::Repaying(deadline)) = q.idle {
                        self.clocks[p].withdraw(id, q.weight, deadline);
                    }
                }
            }
        }
        self.groups.remove(&id);
    }

    fn select(&self) -> (u64, bool) {
        let &(Reverse(p), rank, id) = self.ready.first().unwrap();
        let Some(&(Reverse(priority), discounted, candidate)) = self.early.first() else {
            return (id, false);
        };
        if p != priority
            || candidate == id
            || discounted >= rank
            || !self.budgets[p as usize].available()
        {
            return (id, false);
        }
        // A materially underserved winner cannot be bypassed. Exclude the
        // remote ordering bias and account for work already assigned.
        let g = &self.groups[&id];
        let q = g.queue(p);
        let position = (g.committed_vt + g.reserved_vt) as i128 + q.offset_vt;
        let lag = (self.clocks[p as usize].vt - position).saturating_mul(i128::from(q.weight));
        if lag >= PROTECTED_LAG {
            (id, false)
        } else {
            (candidate, true)
        }
    }

    /// Split service at demand changes. Never distribute an entire long
    /// poll using only the competitors present at the end of the poll.
    fn advance(&mut self, p: u32, now: Instant) -> Instant {
        if self.closed {
            return now;
        }
        let clock = &mut self.clocks[p as usize];
        let now = clock.observed_time(now);
        let groups = &mut self.groups;
        for &change in clock.advance(now, |id| groups[&id].queue(p).demand()) {
            let (id, correction) = match change {
                Change::Repaid {
                    id,
                    vt,
                    busy,
                    residual,
                } => {
                    let queue = groups.get_mut(&id).unwrap().queue_mut(p);
                    queue.saved_credit -= residual;
                    queue.saved_local_credit -= residual;
                    queue.idle = Some(Idle::Since { vt, busy });
                    continue;
                }
                Change::Limited(id, delta) => (id, delta),
            };
            let g = groups.get_mut(&id).unwrap();
            let rank = g.rank();
            let old_early = g.early_key();
            let q = g.queue_mut(p);
            if q.queued != [0; LEVEL_NUM] {
                assert!(self.ready.remove(&(Reverse(p), rank + q.offset_vt, id)));
                self.ready
                    .insert((Reverse(p), rank + q.offset_vt + correction, id));
            }
            q.offset_vt += correction;
            q.local_vt += correction;
            g.reindex_early(&mut self.early, old_early);
        }
        now
    }

    /// Change exactly one queue and optionally the group's shared rank.
    /// The caller advances this priority first. All index changes, including
    /// publication of reservations to other workers, are serialized here.
    fn update_queue<T>(
        &mut self,
        (p, id): QueueKey,
        continuation: bool,
        edit: impl FnOnce(&mut GroupState) -> T,
    ) -> T {
        let g = self.groups.get_mut(&id).unwrap();
        let bit = 1 << p;
        let old_rank = g.rank();
        let old_early = g.early_key();
        let was_ready = g.ready_priorities & bit != 0;
        let q = g.queues[p as usize].get_or_insert_with(Default::default);
        let old_key = old_rank + q.offset_vt;
        let old_running = q.running;
        let was_active = was_ready || old_running > 0;
        let old_reserved = g.reserved_vt;
        let result = edit(g);
        self.reserved_vt = self.reserved_vt - old_reserved + g.reserved_vt;
        if !self.closed {
            let clock = &mut self.clocks[p as usize];
            let weight = g.handle.policy.weight();
            g.remote_weight = weight;
            let new_rank = g.rank();
            let q = g.queues[p as usize].as_mut().unwrap();
            let is_ready = q.queued != [0; LEVEL_NUM];
            let active = is_ready || q.running > 0;
            if was_active && !active {
                q.leave(id, clock, g.committed_vt);
            } else if !was_active && active {
                // A synchronous yield, an inline repoll, or switching to an
                // inactive priority cannot mint extra response credit.
                if !continuation
                    && g.last_service_priority == p
                    && g.running == 0
                    && g.ready_priorities == 0
                    && self.early_limit != 0
                    && let Some(Idle::Since { vt, busy }) = q.idle
                {
                    // Cap refill at one worker even for a very large weight.
                    // Neither an idle pool nor a quota increase mints credit.
                    let earned = ((clock.vt - vt) as u128)
                        .saturating_mul(u128::from(q.weight.min(weight)))
                        .min(clock.busy - busy);
                    g.early_credit = g.early_credit.saturating_add(earned).min(self.early_limit);
                }
                g.last_service_priority = 0;
                let limit = if continuation {
                    i128::MAX
                } else {
                    self.idle_credit_limit
                };
                q.enter(id, clock, g.committed_vt, weight, limit);
            } else if active && q.weight != weight {
                q.reweight(clock.vt, g.committed_vt, weight);
            }
            g.running = g.running - old_running + q.running;
            clock.running = clock.running - old_running + q.running;
            // A late publication may add zero tasks. Preserve the frozen
            // departure weight while waiting for a repayment deadline.
            if was_active != active || (active && q.weight != weight) {
                clock.set_weight(
                    id,
                    if was_active { q.weight } else { 0 },
                    if active { weight } else { 0 },
                    q.local_vt,
                );
                if active {
                    q.weight = weight;
                }
            }

            let new_key = new_rank + q.offset_vt;
            if was_ready && (!is_ready || old_key != new_key) {
                assert!(self.ready.remove(&(Reverse(p), old_key, id)));
            }
            if is_ready && (!was_ready || old_key != new_key) {
                self.ready.insert((Reverse(p), new_key, id));
            }
            g.ready_priorities &= !bit;
            g.reindex(&mut self.ready, old_rank, new_rank);
            if is_ready {
                g.ready_priorities |= bit;
            }
            // Only a transition to full RG idleness starts a refill.
            if was_active
                && !active
                && g.last_service_priority == p
                && (g.running != 0 || g.ready_priorities != 0)
            {
                g.last_service_priority = 0;
            }
            if g.early_credit != 0 || old_early.is_some() {
                g.reindex_early(&mut self.early, old_early);
            }
        }
        result
    }

    // Producers may reach the scheduler out of order. A ticket commits
    // the entire FIFO prefix because tickets are assigned under the group
    // lock. The first publication that reactivates this queue determines
    // placement for the batch. A late producer cannot reactivate it twice.
    fn publish(&mut self, key: QueueKey, level: usize, ticket: u64, continuation: bool) -> usize {
        self.advance(key.0, Instant::now());
        self.update_queue(key, continuation, |g| {
            let q = g.queue_mut(key.0);
            let added = ticket.saturating_sub(q.published[level]) as usize;
            q.published[level] = ticket.max(q.published[level]);
            q.queued[level] += added;
            added
        })
    }

    fn unpublish(&mut self, key: QueueKey, level: usize) {
        self.advance(key.0, Instant::now());
        self.update_queue(key, false, |g| g.queue_mut(key.0).queued[level] -= 1);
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
    started: Instant,
    pub(super) early: bool,
}

pub(super) enum Selection {
    Empty,
    Pending {
        retry_at: Instant,
        cpu_limited: bool,
    },
    // Migration or a weight change invalidated the candidate. Recheck
    // CPU and choose again without holding a claim.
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
        let mut state = State {
            groups: HashMap::default(),
            ready: BTreeSet::new(),
            early: BTreeSet::new(),
            early_limit: weighted_vt(config.max_early_service, 1),
            budgets: Default::default(),
            clocks: Default::default(),
            idle_credit_limit: weighted_vt(config.max_idle_service_lag, 1) as i128,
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
            self.state.lock().unwrap().remove_group(id);
            r.groups.remove(&id);
        }
    }

    fn removed(&self, state: &mut State) {
        state.queued -= 1;
        if state.queued == 0 {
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

    pub(super) fn set_remote_penalty_enabled(&self, enabled: bool) {
        let mut s = self.state.lock().unwrap();
        if s.remote_enabled == enabled {
            return;
        }
        if !enabled {
            let State {
                groups,
                ready,
                early,
                ..
            } = &mut *s;
            for g in groups.values_mut().filter(|g| !g.remote.is_zero()) {
                let old = g.rank();
                let old_early = g.early_key();
                g.remote = Duration::ZERO;
                g.reindex(ready, old, g.rank());
                g.reindex_early(early, old_early);
            }
        }
        s.remote_enabled = enabled;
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
            early,
            ..
        } = &mut *s;
        let g = groups.get_mut(&policy.id()).unwrap();
        let old = g.rank();
        let old_early = g.early_key();
        // One cooperative slice of equivalent service at most. This is a
        // ranking bias, never a contribution to local service or entitlement.
        g.remote = g
            .remote
            .saturating_add(cost)
            .min(crate::task_reschedule::MAX_TIME_SLICE);
        g.remote_weight = policy.weight();
        g.reindex(ready, old, g.rank());
        g.reindex_early(early, old_early);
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
            .last()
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
            s.ready
                .iter()
                .rev()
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

    pub(super) fn enqueue(
        &self,
        level: usize,
        entry: FairTaskCell,
        previous_queue: Option<QueueKey>,
    ) -> Result<(), FairTaskCell> {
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
        let added = s.publish(key, level, ticket, previous_queue == Some(key));
        let was_empty = s.queued == 0;
        s.queued += added;
        if was_empty && added != 0 {
            self.queued_nonempty.store(true, Ordering::Release);
        }
        Ok(())
    }

    pub(super) fn pop(&self, retry_at: Option<Instant>, precharge: Duration) -> Selection {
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
        let Some(&(Reverse(priority), ..)) = s.ready.first() else {
            return Selection::Empty;
        };
        if self.active_dispatches.load(Ordering::Relaxed) >= s.parallelism {
            return Selection::Pending {
                retry_at: Instant::now() + PARALLELISM_RETRY_INTERVAL,
                cpu_limited: false,
            };
        }
        let started = s.advance(priority, Instant::now());
        let (id, early) = s.select();
        let queue_key = (priority, id);
        let g = &s.groups[&id];
        if id != self.default_policy.id() && g.handle.policy.is_retired() {
            drop(s);
            drop(r);
            self.migrate(queue_key);
            return Selection::Retry;
        }
        // Metadata changes are lazy. Reprice both sides of a bypass
        // before reserving a poll. A stale discount must not buy service.
        let weight = g.handle.policy.weight();
        if g.queue(priority).weight != weight {
            s.update_queue(queue_key, false, |_| ());
            return Selection::Retry;
        }
        if early {
            let ordinary = s.ready.first().unwrap().2;
            let winner = &s.groups[&ordinary];
            if winner.queue(priority).weight != winner.handle.policy.weight() {
                s.update_queue((priority, ordinary), false, |_| ());
                return Selection::Retry;
            }
        }
        let handle = g.handle.clone();
        let reserved_vt = weighted_vt(precharge, weight);
        if early {
            s.budgets[priority as usize].reserved += EARLY_CLAIM_NS;
        }
        let level = s.update_queue(queue_key, false, |g| {
            g.reserved_vt += reserved_vt;
            let q = g.queue_mut(priority);
            q.running += 1;
            let level = GroupTasks::choose_level(&q.queued);
            q.queued[level] -= 1;
            level
        });
        self.active_dispatches.fetch_add(1, Ordering::Relaxed);
        self.removed(&mut s);
        drop(s);

        // One claim per published entry. Other consumers can take their
        // own claims in parallel. Cancellation, eviction and drain require
        // exclusive registry access and cannot steal a claimed entry.
        let group = &r.groups[&id];
        handle.dispatches.fetch_add(1, Ordering::Relaxed);
        let entry = group.tasks.lock().unwrap().take(priority, level);
        Selection::Ready(ScheduledTask {
            entry,
            group: handle,
            queue_key,
            reservation: PollReservation {
                weight,
                reserved_vt,
                started,
                early,
            },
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
        let level = GroupTasks::choose_level(&g.queue(p).queued);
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
        let added = s.publish((target, default.id()), level, ticket, false);
        debug_assert_eq!(added, 1);
        // Total queue depth and the parking hint never change in transit.
    }

    pub(super) fn reserve_inline(
        &self,
        key: QueueKey,
        weight: u64,
        precharge: Duration,
    ) -> PollReservation {
        let reserved_vt = weighted_vt(precharge, weight);
        let mut s = self.state.lock().unwrap();
        let started = s.advance(key.0, Instant::now());
        s.update_queue(key, true, |g| {
            g.queue_mut(key.0).running += 1;
            g.reserved_vt += reserved_vt;
        });
        PollReservation {
            weight,
            reserved_vt,
            started,
            early: false,
        }
    }

    pub(super) fn settle(&self, key: QueueKey, reservation: PollReservation, wall: Duration) {
        let PollReservation {
            weight,
            reserved_vt,
            started,
            early,
        } = reservation;
        let mut s = self.state.lock().unwrap();
        // Project the measured poll onto its reservation. Other transitions
        // may already have observed it in flight. Never rewind their clock.
        let projected_end = started + wall;
        let end = s.advance(key.0, projected_end);
        let actual = weighted_vt(wall, weight);
        s.budgets[key.0 as usize].settle(early, wall.as_nanos() as i128);
        s.update_queue(key, false, |g| {
            if g.early_credit != 0 {
                g.early_credit = g.early_credit.saturating_sub(wall.as_nanos() * VT_SCALE);
            }
            g.reserved_vt -= reserved_vt;
            g.committed_vt += actual;
            if !wall.is_zero() {
                g.last_service_priority = key.0;
            }
            g.remote = g.remote.saturating_sub(wall);
            // Keep the same interval on both sides of this priority's ledger.
            // The shared service above always excludes accounting overhead.
            let q = g.queue_mut(key.0);
            q.running -= 1;
            let local = if end > projected_end || q.weight != weight {
                weighted_vt(end - started, q.weight)
            } else {
                actual
            };
            q.offset_vt += local as i128 - actual as i128;
            q.local_vt += local as i128;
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
        s.ready.clear();
        s.early.clear();
        s.clocks = Default::default();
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
        queue_config(
            weights,
            max_idle_service_lag,
            DEFAULT_MAX_EARLY_SERVICE,
            Duration::from_micros(500),
        )
    }
    fn queue_config(
        weights: &[u64],
        max_idle_service_lag: Duration,
        max_early_service: Duration,
        slice_precharge: Duration,
    ) -> Arc<FairQueue> {
        let provider = Provider(
            weights
                .iter()
                .enumerate()
                .map(|(id, &weight)| {
                    Arc::new(GroupPolicy::new(id as u64, format!("g{id}"), 8, weight))
                })
                .collect(),
        );
        FairQueue::new(
            Arc::new(provider),
            FairQueueConfig {
                max_tasks: 100_000,
                max_tasks_per_group: 100_000,
                cpu_cores: 128.0,
                cpu_ratio: 1.0,
                cpu_refill_interval: DEFAULT_CPU_REFILL_INTERVAL,
                slice_precharge,
                max_idle_service_lag,
                max_early_service,
            },
        )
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

    #[test]
    fn weighted_service_does_not_depend_on_batch_size() {
        for (weights, expected) in [
            ([10_000, 10_000], 0.5),
            ([10_000, 40_000], 0.8),
            ([1, 10_000], 0.9999),
        ] {
            let q = queue(&weights);
            for _ in 0..32 {
                q.push(task(&q, 0, 0, None).0);
            }
            q.push(task(&q, 1, 0, None).0);
            let mut served = [0; 2];
            for _ in 0..10_000 {
                served[dispatch(&q, Duration::from_millis(1), true).0 as usize] += 1;
            }
            let actual = served[1] as f64 / 10_000.0;
            assert!((actual - expected).abs() < 0.001, "{weights:?}: {served:?}");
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

    fn position(q: &FairQueue, id: u64, p: u32) -> i128 {
        let s = q.shared.scheduler.state.lock().unwrap();
        let g = &s.groups[&id];
        g.committed_vt as i128 + g.queue(p).offset_vt
    }

    fn clock(q: &FairQueue, priority: usize) -> i128 {
        q.shared.scheduler.state.lock().unwrap().clocks[priority].vt
    }

    #[test]
    fn remote_charge_only_affects_order_and_can_be_disabled() {
        let q = queue(&[20_000, 10_000]);
        let a = q.shared.provider.group("g0");
        let us = Duration::from_micros(1);
        q.charge_remote_penalty(&a, Duration::ZERO);
        q.charge_remote_penalty(&a, Duration::MAX);
        for p in [1, 16] {
            for id in 0..2 {
                q.push(task(&q, id, p, None).0);
            }
        }
        assert_eq!(dispatch(&q, 100 * us, false).0, 1);
        assert_eq!(dispatch(&q, 200 * us, false).0, 0);
        {
            let s = q.shared.scheduler.state.lock().unwrap();
            let g = &s.groups[&0];
            assert_eq!(g.committed_vt, weighted_vt(200 * us, a.weight()));
            assert_eq!(g.remote, 800 * us);
            assert_eq!(g.reserved_vt, 0);
            assert_eq!(s.clocks[1].vt, 0);
        }
        assert_eq!(dispatch(&q, 100 * us, false).0, 1);
        q.push(task(&q, 0, 16, None).0);
        q.set_remote_penalty_enabled(false);
        q.charge_remote_penalty(&a, Duration::MAX);
        q.set_remote_penalty_enabled(true);
        let s = q.shared.scheduler.state.lock().unwrap();
        assert_eq!(s.ready.len(), 2);
        assert!(s.groups[&0].remote.is_zero());
        for &(std::cmp::Reverse(p), rank, id) in &s.ready {
            let g = &s.groups[&id];
            assert_eq!(rank, g.committed_vt as i128 + g.queue(p).offset_vt);
        }
        drop(s);
        q.drain();
    }

    #[test]
    fn remote_penalty_remains_bounded_after_quota_change() {
        let q = queue(&[1, 1]);
        let group = q.shared.provider.group("g0");
        q.charge_remote_penalty(&group, Duration::MAX);
        q.push(task(&q, 0, 8, None).0);
        group.update(8, 10_000);
        q.push(task(&q, 0, 8, None).0);
        let ms = Duration::from_millis(1);
        let state = q.shared.scheduler.state.lock().unwrap();
        assert_eq!(state.ready.len(), 1);
        assert_eq!(
            state.ready.first().unwrap().1,
            weighted_vt(ms, 10_000) as i128
        );
        drop(state);
        q.drain();
    }

    #[test]
    fn idle_time_and_remote_charge_leave_the_fair_position_unchanged() {
        let q = queue(&[1, 2, 2]);
        let ms = Duration::from_millis(1);
        q.push(task(&q, 1, 16, None).0);
        dispatch(&q, 4 * ms, false);
        q.push(task(&q, 0, 16, None).0);
        dispatch(&q, 5000 * ms, false);
        q.charge_remote_penalty(&q.shared.provider.group("g2"), ms);
        for id in [1, 2] {
            q.push(task(&q, id, 16, None).0);
            assert_eq!(position(&q, id as u64, 16), clock(&q, 16));
        }
        assert_eq!(dispatch(&q, ms, false).0, 1);
        q.drain();
    }

    #[test]
    fn freeze_signed_credit_and_convert_to_the_returning_weight() {
        for (limit, saved) in [(0, 0), (1, 1), (100, 2)] {
            let ms = Duration::from_millis(1);
            let q = queue_with_idle_lag(&[1, 1], limit * ms);
            q.push(task(&q, 0, 8, None).0);
            let (waiting, cancel) = task(&q, 1, 8, None);
            q.push(waiting);
            // Equal weights. Group 0 takes 4 ms, earning 2 ms of debt.
            assert_eq!(dispatch(&q, 4 * ms, false).0, 0);
            cancel.cancel();
            // Move F forward by 20 ms while group 1 is idle.
            q.push(task(&q, 0, 8, None).0);
            assert_eq!(
                position(&q, 0, 8) - clock(&q, 8),
                weighted_vt(2 * ms, 1) as i128
            );
            dispatch(&q, 20 * ms, false);
            q.shared.provider.group("g1").update(8, 4);
            q.push(task(&q, 1, 8, None).0);
            assert_eq!(
                clock(&q, 8) - position(&q, 1, 8),
                weighted_vt(saved * ms, 4) as i128
            );
            q.drain();
        }
    }

    // Publish group 0 as the normal winner. The other groups were last
    // served at this priority before group 0 ran alone.
    fn returning_groups(
        count: usize,
        early_limit: Duration,
        precharge: Duration,
    ) -> Arc<FairQueue> {
        let q = queue_config(
            &vec![1; count],
            DEFAULT_MAX_IDLE_SERVICE_LAG,
            early_limit,
            precharge,
        );
        let ms = Duration::from_millis(1);
        q.shared
            .scheduler
            .state
            .lock()
            .unwrap()
            .advance(8, Instant::now() + Duration::from_secs(60));
        for id in 1..count {
            q.push(task(&q, id, 8, None).0);
            dispatch(&q, ms, false);
        }
        q.push(task(&q, 0, 8, None).0);
        dispatch(&q, 10 * ms, true);
        for id in 1..count {
            q.push(task(&q, id, 8, None).0);
        }
        q
    }

    #[test]
    fn repeated_clock_splits_leave_a_solo_group_neutral() {
        let q = queue(&[1_500_000_000]);
        let tick = Duration::from_nanos(1_001);
        let start = Instant::now() + Duration::from_secs(60);
        let state = &q.shared.scheduler.state;
        state.lock().unwrap().advance(8, start);
        q.push(task(&q, 0, 8, None).0);
        let PopResult::Ready(pop) = q.pop() else {
            panic!()
        };
        let guard = DispatchGuard::install();
        for i in 1..100 {
            state.lock().unwrap().advance(8, start + tick * i);
        }
        settle_current_dispatch(tick * 100);
        drop(pop.task_cell);
        drop(guard);
        q.push(task(&q, 0, 8, None).0);
        assert_eq!(position(&q, 0, 8), clock(&q, 8));
        q.drain();
    }

    #[test]
    fn rounding_a_split_poll_cannot_block_idle_credit() {
        let q = queue(&[10_000, 10_000]);
        let start = Instant::now() + Duration::from_secs(60);
        let half = Duration::from_nanos(500_001);
        let ms = Duration::from_millis(1);
        let state = &q.shared.scheduler.state;
        state.lock().unwrap().advance(8, start);
        q.push(task(&q, 0, 8, None).0);
        let PopResult::Ready(pop) = q.pop() else {
            panic!()
        };
        let guard = DispatchGuard::install();
        // The clock rounds twice, the running poll only once. This group
        // has never competed for service.
        state.lock().unwrap().advance(8, start + half);
        q.push(task(&q, 0, 8, None).0);
        settle_current_dispatch(2 * half);
        drop(pop.task_cell);
        drop(guard);
        dispatch(&q, ms, false);
        q.push(task(&q, 1, 8, None).0);
        dispatch(&q, 10 * ms, false);
        q.push(task(&q, 0, 8, None).0);
        assert_eq!(
            state.lock().unwrap().groups[&0].early_credit,
            weighted_vt(4 * ms, 1)
        );
        q.drain();
    }

    #[test]
    fn rounding_on_requeue_cannot_strand_the_last_repayment_tick() {
        let q = queue(&[10_000, 10_000]);
        let ms = Duration::from_millis(1);
        let state = &q.shared.scheduler.state;
        state
            .lock()
            .unwrap()
            .advance(8, Instant::now() + Duration::from_secs(60));
        for id in 0..2 {
            q.push(task(&q, id, 8, None).0);
        }
        assert_eq!(dispatch(&q, Duration::from_nanos(1_000_002), false).0, 0);
        assert_eq!(dispatch(&q, Duration::from_micros(100), true).0, 1);
        assert_eq!(dispatch(&q, 10 * ms, true).0, 1);
        q.push(task(&q, 0, 8, None).0);
        assert_eq!(
            state.lock().unwrap().groups[&0].early_credit,
            weighted_vt(4 * ms, 1)
        );
        q.drain();
    }

    #[test]
    fn early_candidate_is_reweighted_before_bypassing_the_ordinary_winner() {
        let ms = Duration::from_millis(1);
        let q = returning_groups(2, 4 * ms, ms);
        assert_eq!(dispatch(&q, ms / 2, true).0, 1);
        // Group 0 is behind by 0.25 ms. The early key of group 1 changes
        // from F - 3.25 to F - 0.0325 without another enqueue.
        q.shared.provider.group("g1").update(8, 100);
        assert_eq!(dispatch(&q, ms / 2, true).0, 0);
        q.drain();
    }

    #[test]
    fn debt_is_repaid_before_earning_early_service() {
        let us = Duration::from_micros(1);
        for (elapsed, debt, credit) in
            [(100, 450, 0), (1000, 0, 0), (1250, 0, 250), (9000, 0, 4000)]
        {
            let q = queue(&[1, 1]);
            q.shared
                .scheduler
                .state
                .lock()
                .unwrap()
                .advance(8, Instant::now() + Duration::from_secs(60));
            for id in 0..2 {
                q.push(task(&q, id, 8, None).0);
            }
            assert_eq!(dispatch(&q, 1000 * us, false).0, 0);
            assert_eq!(dispatch(&q, elapsed * us, true).0, 1);
            q.shared.provider.group("g0").update(8, 4);
            q.push(task(&q, 0, 8, None).0);
            let f = clock(&q, 8);
            assert_eq!(position(&q, 0, 8) - f, weighted_vt(debt * us, 4) as i128);
            assert_eq!(f - position(&q, 1, 8), weighted_vt(debt * us, 1) as i128);
            assert_eq!(
                q.shared.scheduler.state.lock().unwrap().groups[&0].early_credit,
                weighted_vt(credit * us, 1)
            );
            q.drain();
        }
    }

    #[test]
    fn an_unrelated_group_cannot_inherit_cancelled_competitors_debt() {
        let ms = Duration::from_millis(1);
        let q = queue(&[1, 1, 1, 1]);
        q.shared
            .scheduler
            .state
            .lock()
            .unwrap()
            .advance(8, Instant::now() + Duration::from_secs(60));
        q.push(task(&q, 1, 8, None).0);
        let (waiting, cancel) = task(&q, 2, 8, None);
        q.push(waiting);
        assert_eq!(dispatch(&q, 20 * ms, false).0, 1);
        q.shared.provider.group("g1").retire();
        // Register C before B cancels, so demand never drops to zero.
        q.push(task(&q, 3, 8, None).0);
        cancel.cancel();
        dispatch(&q, 20 * ms, true);
        assert_eq!(position(&q, 3, 8), clock(&q, 8));
        q.drain();
    }

    #[test]
    fn cancellation_and_override_cannot_mint_early_credit_or_local_debt() {
        let ms = Duration::from_millis(1);
        let q = queue(&[1, 1]);
        let (waiting, cancel) = task(&q, 0, 8, None);
        q.push(waiting);
        q.push(task(&q, 0, 16, None).0);
        dispatch(&q, 4 * ms, false);
        cancel.cancel();
        {
            let s = q.shared.scheduler.state.lock().unwrap();
            let low = s.groups[&0].queue(8);
            assert!(matches!(low.idle, Some(super::Idle::Since { .. })));
            assert_eq!(low.saved_credit, -(4 * weighted_vt(ms, 1) as i128));
        }
        q.push(task(&q, 1, 8, None).0);
        dispatch(&q, 10 * ms, false);
        q.push(task(&q, 0, 8, None).0);
        assert_eq!(
            q.shared.scheduler.state.lock().unwrap().groups[&0].early_credit,
            0
        );
        q.drain();
    }

    #[test]
    fn early_selection_is_optional_and_preserves_priority_and_service() {
        let ms = Duration::from_millis(1);
        let q = returning_groups(2, Duration::ZERO, ms);
        assert_eq!(dispatch(&q, ms, true).0, 0);
        q.drain();

        let q = returning_groups(2, 4 * ms, ms);
        q.push(task(&q, 0, 16, None).0);
        assert_eq!(dispatch(&q, Duration::ZERO, false).0, 0);
        let before = position(&q, 1, 8);
        assert_eq!(dispatch(&q, ms, true).0, 1);
        assert_eq!(position(&q, 1, 8) - before, weighted_vt(ms, 1) as i128);
        {
            let s = q.shared.scheduler.state.lock().unwrap();
            assert_eq!(s.groups[&1].early_credit, weighted_vt(3 * ms, 1));
            assert_eq!(s.budgets[8].balance, 0);
            assert_eq!(s.budgets[8].reserved, 0);
        }
        // Continuous requeues must not mint a new allowance or alter the
        // long-run ratio, even when the two groups started with unequal credit.
        let mut served = [0, 1];
        for _ in 0..199 {
            served[dispatch(&q, ms, true).0 as usize] += 1;
        }
        assert_eq!(served, [100, 100]);
        assert!(q.shared.scheduler.state.lock().unwrap().early.is_empty());
        q.drain();
    }

    #[test]
    fn concurrent_early_claims_are_bounded_even_without_vt_precharge() {
        let ms = Duration::from_millis(1);
        let q = returning_groups(5, 4 * ms, Duration::ZERO);
        // Another task of group 1 could otherwise use the same credit.
        q.push(task(&q, 1, 8, None).0);
        let mut polls = Vec::new();
        for expected in [1, 2, 0] {
            let PopResult::Ready(pop) = q.pop() else {
                panic!()
            };
            polls.push((pop, DispatchGuard::install()));
            with_active_for_test(|active| {
                let active = active.borrow();
                let d = active.as_ref().unwrap().borrow();
                assert_eq!(d.queue_key.1, expected);
                assert_eq!(d.reservation.as_ref().unwrap().early, expected != 0);
            });
        }
        // An overlong poll must block further overtakes until repaid. The
        // independent reservation survives a simultaneous normal refill.
        while let Some((pop, guard)) = polls.pop() {
            settle_current_dispatch(2 * ms);
            drop(pop.task_cell);
            drop(guard);
        }
        let s = q.shared.scheduler.state.lock().unwrap();
        assert_eq!(s.budgets[8].reserved, 0);
        assert!(s.budgets[8].balance < 0);
        assert!(!s.select().1);
        drop(s);
        q.drain();
    }

    #[test]
    fn early_poll_and_inline_repoll_settle_separately() {
        let ms = Duration::from_millis(1);
        let q = returning_groups(2, 4 * ms, ms);
        let PopResult::Ready(pop) = q.pop() else {
            panic!()
        };
        let guard = DispatchGuard::install();
        assert_eq!(settle_current_dispatch(ms), (8, 1));
        with_active_for_test(|active| {
            let active = active.borrow();
            let mut d = active.as_ref().unwrap().borrow_mut();
            d.begin_poll();
            assert!(!d.reservation.as_ref().unwrap().early);
        });
        assert_eq!(settle_current_dispatch(ms), (8, 1));
        drop(pop.task_cell);
        drop(guard);
        let s = q.shared.scheduler.state.lock().unwrap();
        assert_eq!(s.budgets[8].balance, ms.as_nanos() as i128);
        assert_eq!(s.budgets[8].reserved, 0);
        assert_eq!(s.groups[&1].early_credit, weighted_vt(2 * ms, 1));
        drop(s);
        q.drain();
    }

    #[test]
    fn early_winner_respects_lag_guard_and_remote_reindex() {
        let ms = Duration::from_millis(1);
        let q = returning_groups(3, 4 * ms, ms);
        let policy = q.shared.provider.group("g1");
        let selected = || q.shared.scheduler.state.lock().unwrap().select();
        assert_eq!(selected(), (1, true));
        q.charge_remote_penalty(&policy, ms);
        assert_eq!(selected(), (2, true));
        q.set_remote_penalty_enabled(false);
        assert_eq!(selected(), (1, true));
        // Group 0 has waited for one full worker-ms. A third group with
        // unused credit must not pass it, even with a refilled budget.
        dispatch(&q, 3 * ms, true);
        {
            let mut s = q.shared.scheduler.state.lock().unwrap();
            s.budgets[8].settle(false, 100_000_000);
            assert!(s.budgets[8].available());
            assert!(s.early.first().unwrap().1 < s.ready.first().unwrap().1);
        }
        assert_eq!(selected(), (0, false));
        q.drain();
    }

    #[test]
    fn retirement_removes_debt_and_drain_can_settle_an_early_claim() {
        let ms = Duration::from_millis(1);
        let q = returning_groups(3, 4 * ms, ms);
        assert_eq!(dispatch(&q, ms / 2, false).0, 1);
        q.shared.provider.group("g1").retire();
        q.shared.scheduler.cleanup_retired(1);
        assert!(
            !q.shared
                .scheduler
                .state
                .lock()
                .unwrap()
                .groups
                .contains_key(&1)
        );
        let PopResult::Ready(pop) = q.pop() else {
            panic!()
        };
        let guard = DispatchGuard::install();
        assert!(q.shared.scheduler.state.lock().unwrap().budgets[8].reserved > 0);
        q.drain();
        settle_current_dispatch(ms);
        drop(pop.task_cell);
        drop(guard);
        let s = q.shared.scheduler.state.lock().unwrap();
        assert!(s.ready.is_empty() && s.early.is_empty());
        assert_eq!(s.budgets[8].reserved, 0);
    }

    #[test]
    fn split_at_arrival_and_keep_running_group_in_the_clock() {
        let q = queue(&[1, 1]);
        let us = Duration::from_micros(1);
        q.push(task(&q, 0, 8, None).0);
        // Anchor the simulated timeline beyond wall time for this test.
        let start = Instant::now() + Duration::from_secs(60);
        q.shared.scheduler.state.lock().unwrap().advance(8, start);
        let PopResult::Ready(running) = q.pop() else {
            panic!()
        };
        let guard = DispatchGuard::install();
        q.shared
            .scheduler
            .state
            .lock()
            .unwrap()
            .advance(8, start + 999 * us);
        q.push(task(&q, 1, 8, None).0);
        assert_eq!(settle_current_dispatch(1000 * us), (8, 0));
        drop(running.task_cell);
        drop(guard);
        // Only the last microsecond was contested.
        assert_eq!(
            clock(&q, 8) - position(&q, 1, 8),
            weighted_vt(us, 2) as i128
        );
        q.drain();
    }

    #[test]
    fn priority_placement_is_local_but_real_service_is_shared() {
        let q = queue(&[1, 1, 1]);
        let ms = Duration::from_millis(1);
        q.push(task(&q, 0, 1, None).0);
        q.push(task(&q, 1, 16, None).0);
        dispatch(&q, 10 * ms, false);
        for id in [0, 2] {
            q.push(task(&q, id, 16, None).0);
            assert_eq!(position(&q, id as u64, 16), clock(&q, 16));
        }
        assert_eq!(position(&q, 0, 1), 0);
        assert_eq!(dispatch(&q, ms, false).0, 0);
        assert_eq!(position(&q, 0, 1), weighted_vt(ms, 1) as i128);
        assert_eq!(clock(&q, 1), 0);
        q.drain();
    }

    #[test]
    fn no_cross_priority_debt_while_dormant() {
        let q = queue(&[1]);
        for p in [8, 16, 8] {
            q.push(task(&q, 0, p, None).0);
            assert_eq!(position(&q, 0, p), clock(&q, p as usize));
            dispatch(&q, Duration::from_secs(3600), false);
        }
    }

    #[test]
    fn reweight_during_an_outstanding_poll_preserves_service() {
        let q = queue(&[1]);
        let ms = Duration::from_millis(1);
        let start = Instant::now() + Duration::from_secs(60);
        q.shared.scheduler.state.lock().unwrap().advance(8, start);
        q.push(task(&q, 0, 8, None).0);
        let PopResult::Ready(running) = q.pop() else {
            panic!()
        };
        let guard = DispatchGuard::install();
        q.shared
            .scheduler
            .state
            .lock()
            .unwrap()
            .advance(8, start + ms);
        q.shared.provider.group("g0").update(8, 100);
        q.push(task(&q, 0, 8, None).0);
        settle_current_dispatch(2 * ms);
        drop(running.task_cell);
        drop(guard);
        assert_eq!(position(&q, 0, 8), clock(&q, 8));
        let service = q.shared.scheduler.state.lock().unwrap().groups[&0].committed_vt;
        assert_eq!(service, weighted_vt(2 * ms, 1));
        q.drain();
    }

    #[test]
    fn low_parallelism_is_not_a_bank_of_burst_credit() {
        for elapsed in [Duration::from_millis(10), Duration::from_secs(600)] {
            let q = queue(&[2, 1, 1]);
            // One poll from A, four from B, three from C. B and C can
            // each use more than their ideal 3.5 workers.
            let start = Instant::now() + Duration::from_secs(60);
            q.shared.scheduler.state.lock().unwrap().advance(8, start);
            let mut polls = Vec::new();
            for id in [0, 1, 1, 1, 1, 2, 2, 2] {
                q.push(task(&q, id, 8, None).0);
                let PopResult::Ready(pop) = q.pop() else {
                    panic!()
                };
                polls.push((pop, DispatchGuard::install()));
            }
            q.push(task(&q, 2, 8, None).0);
            q.shared
                .scheduler
                .state
                .lock()
                .unwrap()
                .advance(8, start + elapsed);
            // A gains demand before its last poll settles.
            q.push(task(&q, 0, 8, None).0);
            q.push(task(&q, 1, 8, None).0);
            while let Some((pop, guard)) = polls.pop() {
                settle_current_dispatch(elapsed);
                drop(pop.task_cell);
                drop(guard);
            }
            let fair = clock(&q, 8);
            assert_eq!(fair, weighted_vt(7 * elapsed, 2) as i128);
            assert_eq!(position(&q, 0, 8), fair);
            assert_eq!(position(&q, 1, 8) - fair, weighted_vt(elapsed, 2) as i128);
            assert_eq!(fair - position(&q, 2, 8), weighted_vt(elapsed, 2) as i128);
            assert_eq!(dispatch(&q, Duration::ZERO, false).0, 2);
            q.drain();
        }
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
    fn reservations_do_not_advance_the_clock_or_count_twice_on_yield() {
        let q = queue(&[1, 1]);
        let start = Instant::now() + Duration::from_secs(60);
        q.shared.scheduler.state.lock().unwrap().advance(8, start);
        q.push(task(&q, 0, 8, None).0);
        let PopResult::Ready(pop) = q.pop() else {
            panic!()
        };
        let guard = DispatchGuard::install();
        assert!(q.snapshot().reserved_vt > 0);
        q.push(task(&q, 1, 8, None).0);
        assert_eq!(position(&q, 1, 8), 0);
        assert_eq!(clock(&q, 8), 0);
        settle_current_dispatch(Duration::from_millis(1));
        q.push(pop.task_cell);
        {
            let s = q.shared.scheduler.state.lock().unwrap();
            assert_eq!(
                q.shared.scheduler.active_dispatches.load(Ordering::Relaxed),
                1
            );
            assert_eq!(s.clocks[8].running, 0);
            assert_eq!(s.groups[&0].queue(8).demand(), 1);
        }
        drop(guard);
        q.drain();
    }

    #[test]
    fn continuous_requeue_keeps_service_debt_and_captured_weight() {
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
        let before = q.shared.scheduler.state.lock().unwrap().groups[&0].committed_vt;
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
        q.shared.cpu_budget.set_balance_ns(-1e15);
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
        let q = queue(&[10_000, 10_000]);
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
        // Wide bounds test that all three probabilities are wired, without
        // depending on a particular thread_rng stream.
        assert!((15_000..17_000).contains(&levels[0]), "{levels:?}");
        assert!((2_500..4_000).contains(&levels[1]), "{levels:?}");
        assert!((400..1_200).contains(&levels[2]), "{levels:?}");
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
                cpu_cores: 128.0,
                cpu_ratio: 1.0,
                cpu_refill_interval: DEFAULT_CPU_REFILL_INTERVAL,
                slice_precharge: Duration::from_micros(500),
                max_idle_service_lag: DEFAULT_MAX_IDLE_SERVICE_LAG,
                max_early_service: DEFAULT_MAX_EARLY_SERVICE,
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
        q.shared.cpu_budget.set_balance_ns(-1e15);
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
        q.shared.cpu_budget.set_balance_ns(1e10);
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
        assert_eq!(
            scheduler
                .state
                .lock()
                .unwrap()
                .publish((8, 0), 0, first, false),
            0
        );
        assert!(matches!(q.pop(), PopResult::Empty));
        assert_eq!(q.snapshot().queued, 0);
        assert_eq!(scheduler.record_count(), 0);
    }

    #[test]
    fn idle_registrations_have_no_ready_or_active_entries() {
        let q = queue(&[10_000; 256]);
        for id in 0..256 {
            drop(task(&q, id, 8, None));
        }
        q.push(task(&q, 7, 8, None).0);
        q.push(task(&q, 9, 8, None).0);
        {
            let s = q.shared.scheduler.state.lock().unwrap();
            assert_eq!(s.groups.len(), 256);
            assert_eq!(s.ready.len(), 2);
            assert_eq!(s.clocks[8].active_count(), 2);
        }
        q.drain();
        assert_eq!(
            q.shared.scheduler.state.lock().unwrap().clocks[8].active_count(),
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
        let q = queue(&[10_000; 16]);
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
                    let ctx = ResourceControlContext {
                        resource_group_name: format!("g{}", (worker + i) % 16),
                        override_priority: 1 + (i % 16) as u64,
                        ..Default::default()
                    };
                    if let Some(permit) = q.try_acquire(&TaskMetadata::from_ctx(&ctx)) {
                        let cancel = permit.cancellation();
                        let mut extras = Extras::multilevel_default();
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
    fn real_pool_requeue_cancel_and_cpu_tail() {
        use crate::yatp_pool::{DefaultTicker, YatpPoolBuilder};
        let q = queue(&[10_000, 10_000]);
        let initial_balance = q.shared.cpu_budget.balance_ns();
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
        // Every slice is shorter than the checkpoint interval: tail accounting
        // must still consume tokens (no refill during this short workload).
        assert!(q.shared.cpu_budget.balance_ns() < initial_balance);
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
                task_queue.shared.cpu_budget.set_balance_ns(-1e15);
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
        q.shared.cpu_budget.set_balance_ns(1e9);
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
        q.shared.cpu_budget.set_balance_ns(-1e15);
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
        let reference_vt = clock(&b, 8);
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
            &execution::continuation_record(&a.shared, record_a.id)
                .unwrap()
                .0,
            &record_a,
        ));
        assert!(execution::continuation_record(&b.shared, record_b.id).is_none());
        b.push(held_b.task_cell);
        {
            let state = b.shared.scheduler.state.lock().unwrap();
            assert_eq!(state.groups[&0].queue(8).offset_vt, reference_vt);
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
        q.shared.cpu_budget.set_balance_ns(-1e15);
        // The preemption hint stays true, but dispatch still needs credit.
        assert!(q.has_ready_task());
        assert!(matches!(q.pop(), PopResult::Pending { .. }));
        q.shared.cpu_budget.set_balance_ns(1e10);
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
        q.shared.cpu_budget.set_balance_ns(-1e15);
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
        assert!(matches!(
            q.shared
                .scheduler
                .pop(None, q.shared.config.slice_precharge),
            Selection::Retry,
        ));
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
