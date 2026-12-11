// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! A registry read guard lets unrelated queues operate concurrently. A writer
//! creates or retires groups, or excludes queue operations during shutdown.
//! Never destroy task futures in the registry or in YATP's parking callback.

use std::{
    cmp::Reverse,
    collections::HashMap,
    sync::{
        Arc, Mutex, OnceLock, RwLock, RwLockReadGuard, RwLockWriteGuard,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use crossbeam::utils::CachePadded;
use thread_local::ThreadLocal;
use yatp::{queue::multilevel::TaskLevelManager, task::future::TaskCell};

pub(super) use super::service_clock::weighted_vt;
use super::{
    FairQueueConfig, FairQueueStats, GroupPolicy, MAX_PRIORITY, Shared, effective_priority,
    probe::{Claim, QueueProbe},
    service_clock::{GroupClock, PlacementClock},
    task::{FairTaskPermit, TaskRecord},
    task_queues::{LEVEL_TIME_THRESHOLDS, TaskQueues},
};

const GROUP_CAP_BASE_WEIGHT: u128 = 10_000;
const MIN_SCALED_GROUP_TASKS: u128 = 64;
pub(super) const PRIORITY_SLOTS: usize = MAX_PRIORITY as usize + 1;
const QUEUE_RETRY_INTERVAL: Duration = Duration::from_millis(1);
pub(super) type QueueKey = (u32, u64);

pub(super) struct FairTaskCell {
    pub(super) task_cell: TaskCell,
    pub(super) record: Arc<TaskRecord>,
}

struct PriorityQueue {
    tasks: TaskQueues,
    // Count before publishing, so a racing removal can always decrement.
    queued: AtomicUsize,
    running: AtomicUsize,
}

#[derive(Default)]
pub(super) struct TaskPosition {
    queued: Option<(QueueKey, usize, u64)>,
    dispatches: usize,
    ready_ns: u64,
}

pub(super) struct GroupState {
    pub(super) policy: Arc<GroupPolicy>,
    history: Arc<TaskLevelManager>,
    pub(super) clock: GroupClock,
    queues: [OnceLock<Box<PriorityQueue>>; PRIORITY_SLOTS],
    sequence: AtomicU64,
    live_tasks: AtomicUsize,
}

impl GroupState {
    fn new(policy: &Arc<GroupPolicy>) -> Self {
        Self {
            policy: policy.clone(),
            history: Arc::new(TaskLevelManager::new(
                LEVEL_TIME_THRESHOLDS,
                Some(super::super::DEFAULT_CLEANUP_INTERVAL),
            )),
            clock: GroupClock::default(),
            queues: Default::default(),
            sequence: AtomicU64::new(0),
            live_tasks: AtomicUsize::new(0),
        }
    }

    fn queue(&self, priority: u32) -> &PriorityQueue {
        self.queues[priority as usize].get_or_init(|| {
            Box::new(PriorityQueue {
                tasks: TaskQueues::default(),
                queued: AtomicUsize::new(0),
                running: AtomicUsize::new(0),
            })
        })
    }

    fn ready(&self, p: usize) -> bool {
        self.queues[p]
            .get()
            .is_some_and(|q| q.queued.load(Ordering::Acquire) != 0)
    }

    fn can_retire(&self) -> bool {
        self.policy.is_retired()
            && self.live_tasks.load(Ordering::Relaxed) == 0
            && self.queues.iter().filter_map(OnceLock::get).all(|q| {
                q.queued.load(Ordering::Acquire) == 0 && q.running.load(Ordering::Acquire) == 0
            })
    }
}

pub(super) struct ScheduledTask {
    pub(super) entry: FairTaskCell,
    pub(super) claim: Option<Claim>,
    pub(super) group: Arc<GroupState>,
    pub(super) queue_key: QueueKey,
    pub(super) weight: u64,
    pub(super) reserved_vt: u128,
}

pub(super) enum Selection {
    Empty,
    Pending {
        retry_at: Instant,
        cpu_limited: bool,
    },
    Retry,
    Ready(ScheduledTask),
}

type Groups = HashMap<u64, Arc<GroupState>>;

/// Queue counts are hints: an insertion may still be publishing its node, or
/// another worker may take the winner. Exhaust this priority before falling
/// through to another one. Only a failed claim allocates a list of peers.
fn claim_ranked<K: Ord, T>(
    groups: &Groups,
    priority: u32,
    rank: impl Fn(&GroupState) -> K,
    mut claim: impl FnMut(&TaskQueues) -> Option<T>,
) -> Option<(&Arc<GroupState>, T)> {
    let candidates = || groups.values().filter(|g| g.ready(priority as usize));
    let first = candidates().min_by_key(|g| rank(g))?;
    if let Some(task) = claim(&first.queue(priority).tasks) {
        return Some((first, task));
    }
    let mut peers: Vec<_> = candidates()
        .filter(|g| !Arc::ptr_eq(first, g))
        .map(|g| (rank(g), g))
        .collect();
    peers.sort_unstable_by(|(a, _), (b, _)| a.cmp(b));
    peers
        .into_iter()
        .find_map(|(_, g)| claim(&g.queue(priority).tasks).map(|task| (g, task)))
}

// Records must outlive I/O waits. Sharding keeps unrelated task creation and
// completion independent of each other and of the group registry.
const RECORD_SHARDS: usize = 32;

struct WorkerState {
    // Used only for exact ties. Each worker rotates independently so picking
    // a group never requires updating a shared scheduling cursor.
    last_group: [AtomicU64; PRIORITY_SLOTS],
}

impl Default for WorkerState {
    fn default() -> Self {
        Self {
            last_group: [const { AtomicU64::new(u64::MAX) }; PRIORITY_SLOTS],
        }
    }
}

pub(super) struct Scheduler {
    pub(super) probe: Option<Arc<QueueProbe>>,
    groups: RwLock<Groups>,
    records: [Mutex<HashMap<u64, Arc<TaskRecord>>>; RECORD_SHARDS],
    next_id: AtomicU64,
    placement: PlacementClock,
    queued: [AtomicUsize; PRIORITY_SLOTS],
    live_tasks: AtomicUsize,
    max_tasks: AtomicUsize,
    parallelism: AtomicUsize,
    active_dispatches: AtomicUsize,
    evicted: AtomicU64,
    closed: AtomicBool,
    workers: ThreadLocal<CachePadded<WorkerState>>,
}

fn acquire_slot(counter: &AtomicUsize, limit: usize) -> bool {
    counter
        .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
            (n < limit).then(|| n + 1)
        })
        .is_ok()
}

impl Scheduler {
    pub(super) fn new(default_policy: &Arc<GroupPolicy>, config: FairQueueConfig) -> Self {
        Self {
            probe: QueueProbe::from_env(),
            groups: RwLock::new(HashMap::from([(
                default_policy.id(),
                Arc::new(GroupState::new(default_policy)),
            )])),
            records: Default::default(),
            next_id: AtomicU64::new(1),
            placement: PlacementClock::new(config.max_idle_service_lag),
            queued: Default::default(),
            live_tasks: AtomicUsize::new(0),
            max_tasks: AtomicUsize::new(config.max_tasks),
            parallelism: AtomicUsize::new(usize::MAX),
            active_dispatches: AtomicUsize::new(0),
            evicted: AtomicU64::new(0),
            closed: AtomicBool::new(false),
            workers: ThreadLocal::new(),
        }
    }

    fn groups_with(&self, policy: &Arc<GroupPolicy>) -> RwLockReadGuard<'_, Groups> {
        let groups = self.groups.read().unwrap();
        if groups.contains_key(&policy.id()) || self.closed.load(Ordering::Relaxed) {
            return groups;
        }
        drop(groups);
        let mut groups = self.groups.write().unwrap();
        if !self.closed.load(Ordering::Relaxed) && !groups.contains_key(&policy.id()) {
            groups.retain(|_, g| !g.can_retire());
            groups.insert(policy.id(), Arc::new(GroupState::new(policy)));
        }
        RwLockWriteGuard::downgrade(groups)
    }

    fn cleanup_retired(&self, id: u64) {
        let mut groups = self.groups.write().unwrap();
        if groups.get(&id).is_some_and(|g| g.can_retire()) {
            groups.remove(&id);
        }
    }

    pub(super) fn has_queued_task(&self) -> bool {
        self.queued.iter().any(|n| n.load(Ordering::Acquire) != 0)
    }

    pub(super) fn set_max_tasks(&self, limit: usize) {
        let _groups = self.groups.write().unwrap();
        self.max_tasks.store(limit, Ordering::Relaxed);
    }
    pub(super) fn set_parallelism(&self, limit: usize) {
        let _groups = self.groups.write().unwrap();
        self.parallelism.store(limit, Ordering::Relaxed);
    }
    pub(super) fn snapshot(&self) -> FairQueueStats {
        FairQueueStats {
            queued: self.queued.iter().map(|n| n.load(Ordering::Relaxed)).sum(),
            live_tasks: self.live_tasks.load(Ordering::Relaxed),
            active_dispatches: self.active_dispatches.load(Ordering::Relaxed),
            reserved_vt: self
                .groups
                .read()
                .unwrap()
                .values()
                .map(|g| g.clock.reserved())
                .sum(),
            evicted_tasks: self.evicted.load(Ordering::Relaxed),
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
        group: &GroupState,
        priority: u32,
        counted: bool,
    ) -> Arc<TaskRecord> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let record = TaskRecord::new(
            id,
            group.policy.clone(),
            group.history.clone(),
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

    pub(super) fn charge_remote_penalty(
        &self,
        policy: &Arc<GroupPolicy>,
        default_policy: &Arc<GroupPolicy>,
        cost: Duration,
    ) {
        if cost.is_zero() {
            return;
        }
        let policy = if policy.is_retired() {
            default_policy
        } else {
            policy
        };
        let groups = self.groups_with(policy);
        if !self.closed.load(Ordering::Relaxed) {
            let weight = policy.weight();
            groups[&policy.id()]
                .clock
                .charge_remote(weighted_vt(cost, weight));
        }
    }

    pub(super) fn try_acquire(
        &self,
        shared: &Arc<Shared>,
        policy: Arc<GroupPolicy>,
        override_priority: u32,
    ) -> Option<FairTaskPermit> {
        let priority = effective_priority(&policy, override_priority);
        let cap = ((shared.config.max_tasks_per_group as u128 * policy.weight() as u128
            / GROUP_CAP_BASE_WEIGHT)
            .max(MIN_SCALED_GROUP_TASKS)
            .min(shared.config.max_tasks_per_group as u128)) as usize;
        for attempt in 0..2 {
            let groups = self.groups_with(&policy);
            if self.closed.load(Ordering::Relaxed) {
                return None;
            }
            let group = &groups[&policy.id()];
            let group_full = !acquire_slot(&group.live_tasks, cap);
            if !group_full {
                if acquire_slot(&self.live_tasks, self.max_tasks.load(Ordering::Relaxed)) {
                    return Some(FairTaskPermit::new(&self.new_record(
                        shared,
                        group,
                        override_priority,
                        true,
                    )));
                }
                group.live_tasks.fetch_sub(1, Ordering::Relaxed);
            }
            if attempt == 0 {
                let victim = (1..priority).find_map(|p| {
                    if self.queued[p as usize].load(Ordering::Acquire) == 0 {
                        return None;
                    }
                    let (group, victim) = if group_full {
                        if !group.ready(p as usize) {
                            return None;
                        }
                        (group, group.queue(p).tasks.evict_tail()?)
                    } else {
                        claim_ranked(
                            &groups,
                            p,
                            |g| Reverse((g.clock.effective(), g.policy.id())),
                            TaskQueues::evict_tail,
                        )?
                    };
                    self.removed(group, p);
                    victim.record.position.lock().unwrap().queued = None;
                    Some(victim)
                });
                drop(groups);
                if let Some(victim) = victim {
                    self.evicted.fetch_add(1, Ordering::Relaxed);
                    shared.metrics.evicted_tasks.inc();
                    victim.record.cancel();
                    drop(victim);
                }
                // A concurrent completion can free capacity during the search.
                continue;
            }
            if group_full {
                shared.metrics.rejected_group.inc();
            } else {
                shared.metrics.rejected_global.inc();
            }
            return None;
        }
        unreachable!()
    }

    pub(super) fn create_internal_record(
        &self,
        shared: &Arc<Shared>,
        policy: Arc<GroupPolicy>,
        override_priority: u32,
    ) -> Option<Arc<TaskRecord>> {
        let groups = self.groups_with(&policy);
        (!self.closed.load(Ordering::Relaxed))
            .then(|| self.new_record(shared, &groups[&policy.id()], override_priority, false))
    }

    // Compare settled positions in the same business priority. A group
    // already running its only task has no additional demand for a worker;
    // use running peers only when no peer has queued work. Never take another
    // RG's ledger lock during this scan.
    fn placement_reference(&self, groups: &Groups, group: &GroupState, p: u32) -> u128 {
        let mut waiting = None::<u128>;
        let mut running = None::<u128>;
        if self.queued[p as usize].load(Ordering::Acquire) != 0
            || self.active_dispatches.load(Ordering::Relaxed) != 0
        {
            for peer in groups.values() {
                if peer.policy.id() == group.policy.id() || peer.policy.is_retired() {
                    continue;
                }
                let Some(q) = peer.queues[p as usize].get() else {
                    continue;
                };
                let position = if q.queued.load(Ordering::Acquire) != 0 {
                    &mut waiting
                } else if q.running.load(Ordering::Acquire) != 0 {
                    &mut running
                } else {
                    continue;
                };
                let committed = peer.clock.committed();
                *position = Some(position.map_or(committed, |v| v.min(committed)));
            }
        }
        waiting
            .or(running)
            .unwrap_or_else(|| self.placement.last_settled())
    }

    // Called under the registry read guard and this task's position lock.
    // Each enqueue gets a fresh sequence, even for a synchronous requeue.
    fn publish(
        &self,
        groups: &Groups,
        group: &GroupState,
        p: u32,
        level: usize,
        entry: FairTaskCell,
        position: &mut TaskPosition,
        continuation: bool,
    ) {
        let q = group.queue(p);
        let seq = group.sequence.fetch_add(1, Ordering::Relaxed);
        debug_assert!(position.queued.is_none());
        position.queued = Some(((p, group.policy.id()), level, seq));
        group.clock.enqueue(&q.queued, p, continuation, || {
            (
                self.placement_reference(groups, group, p),
                self.placement.lag(group.policy.weight()),
            )
        });
        self.queued[p as usize].fetch_add(1, Ordering::Release);
        position.ready_ns = self.probe.as_ref().and_then(|p| p.stamp()).unwrap_or(0);
        q.tasks.push(level, seq, entry);
    }
    fn removed(&self, group: &GroupState, p: u32) {
        group.clock.dequeue(&group.queue(p).queued, p, 0);
        self.queued[p as usize].fetch_sub(1, Ordering::Release);
    }

    pub(super) fn enqueue(
        &self,
        policy: &Arc<GroupPolicy>,
        level: usize,
        entry: FairTaskCell,
        previous_queue: Option<QueueKey>,
    ) -> Result<(), FairTaskCell> {
        let groups = self.groups_with(policy);
        let record = entry.record.clone();
        let mut position = record.position.lock().unwrap();
        if self.closed.load(Ordering::Relaxed)
            || record.cancelled.load(Ordering::Acquire)
            || record.released.load(Ordering::Acquire)
        {
            return Err(entry);
        }
        if let Some(trace) = entry.task_cell.wait_trace() {
            trace.enqueued();
        }
        // A synchronous yield after retirement or a priority change brings
        // independent demand to the destination queue.
        let priority = effective_priority(policy, record.override_priority);
        self.publish(
            &groups,
            &groups[&policy.id()],
            priority,
            level,
            entry,
            &mut position,
            previous_queue == Some((priority, policy.id())),
        );
        Ok(())
    }

    pub(super) fn pop(
        &self,
        retry_at: Option<Instant>,
        default_policy: &Arc<GroupPolicy>,
        precharge: Duration,
    ) -> Selection {
        let groups = self.groups.read().unwrap();
        let Some(highest) = (1..PRIORITY_SLOTS)
            .rev()
            .find(|&p| self.queued[p].load(Ordering::Acquire) != 0)
        else {
            return Selection::Empty;
        };
        if let Some(retry_at) = retry_at {
            return Selection::Pending {
                retry_at,
                cpu_limited: true,
            };
        }
        let pending = || Selection::Pending {
            retry_at: Instant::now() + QUEUE_RETRY_INTERVAL,
            cpu_limited: false,
        };
        if !acquire_slot(
            &self.active_dispatches,
            self.parallelism.load(Ordering::Relaxed),
        ) {
            return pending();
        }

        let worker = self.workers.get_or_default();
        let claimed = (1..=highest)
            .rev()
            .filter(|&p| self.queued[p].load(Ordering::Acquire) != 0)
            .find_map(|p| {
                let last = worker.last_group[p].load(Ordering::Relaxed);
                let (group, (level, entry, claim_ns)) = claim_ranked(
                    &groups,
                    p as u32,
                    |g| (g.clock.effective(), g.policy.id() <= last, g.policy.id()),
                    |q| {
                        let (level, entry) = q.pop()?;
                        Some((level, entry, self.probe.as_ref().and_then(|p| p.stamp())))
                    },
                )?;
                Some((p as u32, group, level, entry, claim_ns))
            });
        let Some((priority, group, level, entry, claim_ns)) = claimed else {
            self.active_dispatches.fetch_sub(1, Ordering::Relaxed);
            return if self.has_queued_task() {
                pending()
            } else {
                Selection::Empty
            };
        };
        let q = group.queue(priority);
        let record = entry.record.clone();
        let mut position = record.position.lock().unwrap();
        position.queued = None;
        if group.policy.is_retired()
            && !record.cancelled.load(Ordering::Acquire)
            && !record.released.load(Ordering::Acquire)
        {
            let default = &groups[&default_policy.id()];
            self.publish(
                &groups,
                default,
                effective_priority(default_policy, record.override_priority),
                level,
                entry,
                &mut position,
                false,
            );
            self.removed(group, priority);
            self.active_dispatches.fetch_sub(1, Ordering::Relaxed);
            return Selection::Retry;
        }
        q.running.fetch_add(1, Ordering::Release);
        if let Some(trace) = entry.task_cell.wait_trace() {
            trace.dequeued();
        }
        let weight = group.policy.weight();
        let reserved_vt = weighted_vt(precharge, weight);
        let queue_key = (priority, group.policy.id());
        worker.last_group[priority as usize].store(group.policy.id(), Ordering::Relaxed);
        position.dispatches += 1;
        group.clock.dequeue(&q.queued, priority, reserved_vt);
        self.queued[priority as usize].fetch_sub(1, Ordering::Release);
        Selection::Ready(ScheduledTask {
            claim: claim_ns.map(|ns| Claim {
                ns,
                ready_ns: position.ready_ns,
                level,
                kind: "unwrapped",
            }),
            entry,
            group: group.clone(),
            queue_key,
            weight,
            reserved_vt,
        })
    }

    pub(super) fn settle_group(&self, group: &GroupState, reserved_vt: u128, actual_vt: u128) {
        group.clock.settle(&self.placement, reserved_vt, actual_vt);
    }
    #[cfg(test)]
    fn settle(&self, queue_key: QueueKey, _weight: u64, reserved_vt: u128, actual_vt: u128) {
        let groups = self.groups.read().unwrap();
        self.settle_group(&groups[&queue_key.1], reserved_vt, actual_vt);
    }

    pub(super) fn finish_dispatch(
        &self,
        group: &GroupState,
        priority: u32,
        record: &TaskRecord,
    ) -> bool {
        group
            .queue(priority)
            .running
            .fetch_sub(1, Ordering::Release);
        self.active_dispatches.fetch_sub(1, Ordering::Relaxed);
        let release = {
            let mut pos = record.position.lock().unwrap();
            pos.dispatches -= 1;
            !record.counted && pos.dispatches == 0 && pos.queued.is_none()
        };
        if group.policy.is_retired() {
            self.cleanup_retired(group.policy.id());
        }
        release
    }

    pub(super) fn release(&self, record: &TaskRecord) {
        let groups = self.groups.read().unwrap();
        self.records[record.id as usize % RECORD_SHARDS]
            .lock()
            .unwrap()
            .remove(&record.id);
        if record.counted {
            self.live_tasks.fetch_sub(1, Ordering::Relaxed);
            groups[&record.group.id()]
                .live_tasks
                .fetch_sub(1, Ordering::Relaxed);
        }
        drop(groups);
        if record.group.is_retired() {
            self.cleanup_retired(record.group.id());
        }
    }

    pub(super) fn remove_queued(&self, record: &TaskRecord) -> Option<FairTaskCell> {
        let groups = self.groups.read().unwrap();
        let mut pos = record.position.lock().unwrap();
        let ((p, id), level, seq) = pos.queued?;
        let group = groups.get(&id)?;
        let q = group.queue(p);
        let entry = q.tasks.remove(level, seq)?;
        self.removed(group, p);
        pos.queued = None;
        Some(entry)
    }

    pub(super) fn close_and_drain(&self) -> (Vec<FairTaskCell>, Vec<Arc<TaskRecord>>) {
        let groups = self.groups.write().unwrap();
        self.closed.store(true, Ordering::Relaxed);
        let mut entries = Vec::new();
        for group in groups.values() {
            for q in group.queues.iter().filter_map(OnceLock::get) {
                entries.extend(q.tasks.drain());
                q.queued.store(0, Ordering::Relaxed);
            }
        }
        for e in &entries {
            e.record.position.lock().unwrap().queued = None;
        }
        for n in &self.queued {
            n.store(0, Ordering::Relaxed);
        }
        let records = self
            .records
            .iter()
            .flat_map(|s| s.lock().unwrap().values().cloned().collect::<Vec<_>>())
            .collect();
        (entries, records)
    }
}

#[cfg(test)]
pub(super) mod tests {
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
        TaskQueues, claim_ranked, weighted_vt,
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
    pub(in crate::yatp_pool::fair_queue) fn queue(weights: &[u64]) -> Arc<FairQueue> {
        queue_with_idle_lag(weights, DEFAULT_MAX_IDLE_SERVICE_LAG)
    }
    fn queue_with_idle_lag(weights: &[u64], max_idle_service_lag: Duration) -> Arc<FairQueue> {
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
                slice_precharge: Duration::from_micros(500),
                max_idle_service_lag,
            },
        )
    }
    fn group_vt(q: &FairQueue, id: u64) -> u128 {
        q.shared.scheduler.groups.read().unwrap()[&id]
            .clock
            .effective()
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
            d.shared.scheduler.settle(
                d.queue_key,
                d.weight,
                d.reserved_vt,
                weighted_vt(cost, d.weight),
            );
            d.reserved_vt = 0;
            d.needs_settlement = false;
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
    fn continuously_backlogged_groups_keep_their_weighted_shares() {
        let ms = Duration::from_millis(1);
        for (ratio, lag_ms) in [(1, 0), (4, 50), (1000, 0), (1000, 50), (1000, 1000)] {
            let q = queue_with_idle_lag(&[1_000, 1_000 * ratio], lag_ms * ms);
            // Give the smaller RG a much deeper queue. Both RGs stay backlogged.
            for _ in 0..32 {
                q.push(task(&q, 0, 8, None).0);
            }
            for _ in 0..2 {
                q.push(task(&q, 1, 8, None).0);
            }
            let mut served = [0u64; 2];
            for _ in 0..20 * (1 + ratio) {
                served[dispatch(&q, ms, true).0 as usize] += 1;
            }
            // Check the smaller share directly; relative error in the larger
            // share alone would miss an order-of-magnitude over-allocation.
            assert!(
                served[0].abs_diff(20) <= 1,
                "1:{ratio}, {lag_ms}ms: {served:?}"
            );
            q.drain();
            assert_eq!(q.snapshot().live_tasks, 0);
            assert_eq!(q.snapshot().reserved_vt, 0);
        }
    }

    #[test]
    fn new_arrivals_do_not_postpone_a_groups_first_dispatch() {
        let q = queue(&[10_000; 2]);
        let ms = Duration::from_millis(1);
        q.push(task(&q, 0, 8, None).0);
        assert_eq!(dispatch(&q, ms, true).0, 0);
        // With group 0 at the frontier and winning ID ties, continually
        // resetting group 1 to the full frontier would prevent its first poll.
        let served = (0..10).any(|_| {
            q.push(task(&q, 1, 8, None).0);
            dispatch(&q, ms, true).0 == 1
        });
        assert!(served, "extra queued work kept resetting first placement");
        q.drain();
    }

    #[test]
    fn a_long_peer_poll_does_not_erase_a_waiting_groups_credit() {
        let ms = Duration::from_millis(1);
        let q = queue_with_idle_lag(&[1_000, 100_000, 1_000], 100 * ms);
        q.push(task(&q, 0, 8, None).0);
        let PopResult::Ready(leader) = q.pop() else {
            panic!("expected leader");
        };
        let guard = DispatchGuard::install();
        for id in [1, 2] {
            q.push(task(&q, id, 8, None).0);
        }
        q.charge_remote_penalty(&q.shared.provider.group("g2"), ms);
        settle_current_dispatch(200 * ms);
        drop(leader.task_cell);
        drop(guard);
        assert!(group_vt(&q, 1) < group_vt(&q, 2));
        assert_eq!(dispatch(&q, ms, false).0, 1);
        q.drain();
    }

    #[test]
    fn zero_lag_does_not_starve_a_continuously_queued_peer() {
        let q = queue_with_idle_lag(&[10_000; 2], Duration::ZERO);
        for id in 0..2 {
            q.push(task(&q, id, 8, None).0);
        }
        let mut served = [0; 2];
        for _ in 0..100 {
            served[dispatch(&q, Duration::from_millis(1), true).0 as usize] += 1;
        }
        assert_eq!(served, [50, 50]);
        q.drain();
    }

    #[test]
    fn unfinished_publication_does_not_hide_a_ready_task() {
        for ready_priority in [8, 1] {
            let q = queue(&[10_000; 2]);
            // Group 1 has real work. Group 0 has the lower VT, but its
            // publisher has only incremented the counters before SkipMap::push.
            let ready = q.shared.provider.group("g1");
            q.charge_remote_penalty(&ready, Duration::from_millis(2));
            q.push(task(&q, 1, ready_priority, None).0);
            let group = q.shared.scheduler.groups.read().unwrap()[&0].clone();
            let publishing = group.queue(8);
            publishing.queued.fetch_add(1, Ordering::Release);
            q.shared.scheduler.queued[8].fetch_add(1, Ordering::Release);

            // Do not sleep or spin on group 0 while another task is visible.
            assert_eq!(dispatch(&q, Duration::ZERO, false).0, 1);
            q.shared.scheduler.removed(&group, 8);
            assert!(matches!(q.pop(), PopResult::Empty));
        }
    }

    #[test]
    fn unfinished_publication_does_not_hide_a_valid_eviction_candidate() {
        let q = queue(&[10_000; 3]);
        q.set_max_tasks(2);
        let unpublished = task(&q, 0, 8, None).0;
        q.push(task(&q, 1, 8, None).0);
        // Group 0 ranks last, but only group 1 has a published victim.
        q.charge_remote_penalty(&q.shared.default_policy, Duration::from_millis(2));
        let group = q.shared.scheduler.groups.read().unwrap()[&0].clone();
        let publishing = group.queue(8);
        publishing.queued.fetch_add(1, Ordering::Release);
        q.shared.scheduler.queued[8].fetch_add(1, Ordering::Release);

        let high = task(&q, 2, 16, None).0;
        assert_eq!(q.snapshot().evicted_tasks, 1);
        q.shared.scheduler.removed(&group, 8);
        drop(unpublished);
        q.push(high);
        assert_eq!(dispatch(&q, Duration::ZERO, false).0, 2);
        assert_eq!(q.snapshot().live_tasks, 0);
    }

    #[test]
    fn ranked_claim_survives_competing_removals_at_the_same_priority() {
        for evict in [false, true] {
            let q = queue(&[10_000; 3]);
            for id in 0..3 {
                q.push(task(&q, id, 8, None).0);
            }
            let groups = q.shared.scheduler.groups.read().unwrap();
            let mut taken = Vec::new();
            let take = |tasks: &TaskQueues| {
                if evict {
                    tasks.evict_tail()
                } else {
                    tasks.pop().map(|(_, task)| task)
                }
            };
            let (winner, entry) = claim_ranked(
                &groups,
                8,
                |g| {
                    if evict {
                        u64::MAX - g.policy.id()
                    } else {
                        g.policy.id()
                    }
                },
                |tasks| {
                    // A competing worker wins the first two claims after their
                    // queues have already passed the readiness check.
                    if taken.len() < 2 {
                        taken.push(take(tasks).unwrap());
                    }
                    take(tasks)
                },
            )
            .unwrap();
            assert_eq!(winner.policy.id(), if evict { 0 } else { 2 });
            taken.push(entry);
            for e in &taken {
                q.shared.scheduler.removed(&groups[&e.record.group.id()], 8);
                e.record.position.lock().unwrap().queued = None;
            }
            drop(groups);
            drop(taken);
            assert_eq!(q.snapshot().queued, 0);
            assert_eq!(q.snapshot().live_tasks, 0);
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

        // Group 1 has 1 ms of service and group 0 has 4 ms.
        for _ in 0..3 {
            assert_eq!(dispatch(&q, ms, true).0, 1);
        }
        // At equal service either can win, then the other catches up.
        let first = dispatch(&q, ms, true).0;
        assert_ne!(dispatch(&q, ms, true).0, first);
        q.drain();
    }

    #[test]
    fn remote_charge_reorders_all_runnable_priorities_and_survives_local_settlement() {
        let q = queue(&[20_000, 10_000]);
        let a = q.shared.provider.group("g0");
        let ms = Duration::from_millis(1);
        q.push(task(&q, 0, 8, None).0);
        let PopResult::Ready(running) = q.pop() else {
            panic!("expected the first dispatch");
        };
        let guard = DispatchGuard::install();
        for p in [1, 16] {
            for id in 0..2 {
                q.push(task(&q, id, p, None).0);
            }
        }
        q.charge_remote_penalty(&a, 6 * ms);
        assert_eq!(settle_current_dispatch(2 * ms), (8, 0));
        drop(running.task_cell);
        drop(guard);
        assert_eq!(group_vt(&q, 0), weighted_vt(8 * ms, a.weight()));
        // Each priority selects B before A. B runs 1 ms total at half A's
        // weight, still less than A's 8 ms of local + remote service.
        for expected in [1, 0, 1, 0] {
            assert_eq!(dispatch(&q, ms, false).0, expected);
        }
    }

    #[test]
    fn first_enqueue_preserves_remote_reports_received_before_admission() {
        let q = queue(&[10_000, 10_000]);
        let group = q.shared.provider.group("g1");
        let ms = Duration::from_millis(1);
        q.push(task(&q, 0, 16, None).0);
        dispatch(&q, 10 * ms, false);

        q.charge_remote_penalty(&group, Duration::ZERO);
        assert!(!q.shared.scheduler.groups.read().unwrap().contains_key(&1));
        q.charge_remote_penalty(&group, 3 * ms);
        assert_eq!(group_vt(&q, 1), weighted_vt(3 * ms, group.weight()));
        // Placement is anchored at the first real enqueue. The group pays all
        // remote service reported before then as well.
        q.push(task(&q, 0, 16, None).0);
        dispatch(&q, 2 * ms, false);
        q.push(task(&q, 1, 16, None).0);
        assert_eq!(group_vt(&q, 1), weighted_vt(15 * ms, group.weight()));
        q.drain();
    }

    #[test]
    fn returning_group_keeps_at_most_the_configured_service_lag() {
        // Group 1 starts with 400 ms of service. At half its weight, each
        // millisecond served to group 0 advances the reference by twice as much.
        for (lag_ms, peer_ms, remote_ms, expected_ms) in [
            (1_000, 100, 0, 400),       // A 200 ms gap fits within the window.
            (1_000, 800, 0, 1_000),     // A 1.6 s gap is capped at 1 s.
            (1_000, 800, 300, 1_000),   // Remote cost closes only part of the excess.
            (1_000, 800, 1_100, 1_500), // Remote service brings the group within the window.
            (1_000, 800, 2_000, 2_400), // A group ahead of the reference keeps its service.
            (50, 100, 0, 550),          // Keep only the last 50 ms of the 200 ms gap.
            (50, 100, 160, 560),        // The remaining 40 ms fit.
            (0, 100, 0, 600),           // Return to the full reference.
            (0, 100, 160, 600),         // Charge remote service before taking the floor.
        ] {
            let q = queue_with_idle_lag(&[10_000, 20_000], Duration::from_millis(lag_ms));
            let group = q.shared.provider.group("g1");
            q.push(task(&q, 1, 16, None).0);
            dispatch(&q, Duration::from_millis(400), false);
            q.push(task(&q, 0, 16, None).0);
            dispatch(&q, Duration::from_millis(peer_ms), false);

            let expected_vt = weighted_vt(Duration::from_millis(expected_ms), group.weight());
            q.charge_remote_penalty(&group, Duration::from_millis(remote_ms));
            assert_eq!(
                group_vt(&q, 1),
                weighted_vt(Duration::from_millis(400 + remote_ms), group.weight())
            );
            q.push(task(&q, 1, 16, None).0);
            assert_eq!(group_vt(&q, 1), expected_vt);
            q.push(task(&q, 0, 16, None).0);
            let first = dispatch(&q, Duration::ZERO, false).0;
            let second = dispatch(&q, Duration::ZERO, false).0;
            assert_ne!(first, second);
            // Equal VT permits either first dispatch. Unequal ranks must
            // select the group with less weighted service.
            let peer_vt_ms = 400 + 2 * peer_ms;
            if expected_ms != peer_vt_ms {
                assert_eq!(first, u64::from(expected_ms < peer_vt_ms));
            }
            q.drain();
        }
    }

    #[test]
    fn a_low_concurrency_group_cannot_bank_unused_workers_for_a_burst() {
        let ms = Duration::from_millis(1);
        // The independent burst can arrive during the group's only dispatch
        // or just after its continuation has joined the queue.
        for requeue_first in [false, true] {
            let q = queue_with_idle_lag(&[10_000; 2], 50 * ms);
            q.push(task(&q, 0, 8, None).0);
            for _ in 0..2 {
                q.push(task(&q, 1, 8, None).0);
            }
            let PopResult::Ready(running) = q.pop() else {
                panic!("expected single running task");
            };
            let guard = DispatchGuard::install();
            assert_eq!(settle_current_dispatch(1000 * ms), (8, 0));
            for _ in 0..7 {
                assert_eq!(dispatch(&q, 1000 * ms, true).0, 1);
            }
            let held = if requeue_first {
                q.push(running.task_cell);
                drop(guard);
                assert_eq!(group_vt(&q, 0), weighted_vt(1000 * ms, 10_000));
                None
            } else {
                Some((guard, running.task_cell))
            };
            for _ in 0..64 {
                q.push(task(&q, 0, 8, None).0);
            }
            assert_eq!(group_vt(&q, 0), weighted_vt(6950 * ms, 10_000));
            // Group 1 gets its next turn after at most 50 ms of credit and
            // one tie-breaking dispatch, rather than 6000 ms of catch-up.
            assert!((0..52).any(|_| dispatch(&q, ms, false).0 == 1));
            drop(held);
            q.drain();
        }
    }

    #[test]
    fn new_group_joins_peers_including_their_remote_service() {
        let ms = Duration::from_millis(1);
        let q = queue_with_idle_lag(&[10_000; 3], 50 * ms);
        for id in 0..2 {
            q.push(task(&q, id, 8, None).0);
        }
        for id in 0..2 {
            assert_eq!(dispatch(&q, 200 * ms, true).0, id);
            q.charge_remote_penalty(&q.shared.provider.group(&format!("g{id}")), 1800 * ms);
        }
        q.push(task(&q, 2, 8, None).0);
        assert_eq!(group_vt(&q, 2), weighted_vt(2000 * ms, 10_000));
        let mut turns = [0; 3];
        for _ in 0..3 {
            turns[dispatch(&q, ms, true).0 as usize] += 1;
        }
        assert_eq!(turns, [1; 3]);
        q.drain();
    }

    #[test]
    fn placement_at_another_priority_respects_existing_demand() {
        let second = Duration::from_secs(1);
        for backlogged in [true, false] {
            let q = queue_with_idle_lag(&[10_000; 3], second);
            for id in 0..2 {
                q.push(task(&q, id, 8, None).0);
                if backlogged {
                    q.push(task(&q, id, 8, None).0);
                }
            }
            for id in 0..2 {
                assert_eq!(dispatch(&q, second, true).0, id);
            }

            // Both NORMAL groups are at 1 s. The HIGH peer is at 101 s.
            let (peer, cancel_peer) = task(&q, 2, 16, None);
            q.push(peer);
            q.charge_remote_penalty(&q.shared.provider.group("g2"), 100 * second);
            let (high, cancel_high) = task(&q, 0, 16, None);
            q.push(high);
            cancel_high.cancel();
            cancel_peer.cancel();

            // Cancelled HIGH work must not move the group's waiting NORMAL
            // demand. A sole continuation, however, leaves the incoming HIGH
            // request eligible for placement against the HIGH peer.
            let expected = if backlogged { second } else { 100 * second };
            assert_eq!(group_vt(&q, 0), weighted_vt(expected, 10_000));
            if backlogged {
                let first = dispatch(&q, second, true).0;
                assert_ne!(dispatch(&q, second, true).0, first);
            }
            q.drain();
        }
    }

    #[test]
    fn first_work_at_another_priority_uses_a_comparable_origin_in_either_arrival_order() {
        let ms = Duration::from_millis(1);
        for order in [[1, 2], [2, 1]] {
            let q = queue_with_idle_lag(&[10_000; 3], 50 * ms);
            // HIGH was used in the past, then went idle while NORMAL advanced.
            q.push(task(&q, 0, 16, None).0);
            dispatch(&q, ms, false);
            q.push(task(&q, 0, 8, None).0);
            dispatch(&q, 999 * ms, false);
            // Group 1 was merely placed at NORMAL, then cancelled. Its
            // placement offset must not be treated as service it got at HIGH.
            let (normal, cancellation) = task(&q, 1, 8, None);
            q.push(normal);
            cancellation.cancel();
            for id in order {
                q.push(task(&q, id, 16, None).0);
            }
            assert_eq!(group_vt(&q, 1), weighted_vt(1000 * ms, 10_000));
            assert_eq!(group_vt(&q, 2), group_vt(&q, 1));
            let first = dispatch(&q, ms, true).0;
            assert_ne!(dispatch(&q, ms, true).0, first);
            q.drain();
        }
    }

    #[test]
    fn placement_prefers_queued_peers_over_running_peers() {
        let ms = Duration::from_millis(1);
        let q = queue_with_idle_lag(&[10_000; 4], ms);
        q.push(task(&q, 2, 8, None).0);
        assert_eq!(dispatch(&q, ms, false).0, 2);
        for group in [0, 1] {
            q.push(task(&q, group, 8, None).0);
        }
        // Group 1 earns 10 ms at HIGH while both groups are queued at MEDIUM.
        q.push(task(&q, 1, 16, None).0);
        assert_eq!(dispatch(&q, 10 * ms, false).0, 1);

        let PopResult::Ready(running) = q.pop() else {
            panic!("expected group 0's only task");
        };
        let guard = DispatchGuard::install();
        // Group 1 at 11 ms remains queued. Group 0 at 1 ms is only running.
        // First place the newcomer, then allow the returning group its 1 ms lag.
        for group in [3, 2] {
            q.push(task(&q, group, 8, None).0);
        }
        let placements = [2, 3].map(|id| group_vt(&q, id));
        assert_eq!(settle_current_dispatch(Duration::ZERO), (8, 0));
        drop(running.task_cell);
        drop(guard);

        assert_eq!(placements, [10, 11].map(|n| weighted_vt(n * ms, 10_000)));
        q.drain();
    }

    #[test]
    fn placement_uses_running_peers_when_no_peer_is_queued() {
        let q = queue(&[10_000; 3]);
        let ms = Duration::from_millis(1);
        for _ in 0..2 {
            q.push(task(&q, 0, 8, None).0);
        }
        let PopResult::Ready(running) = q.pop() else {
            panic!("expected the first dispatch");
        };
        let guard = DispatchGuard::install();
        assert_eq!(dispatch(&q, 2 * ms, false).0, 0);
        q.push(task(&q, 1, 8, None).0);
        assert_eq!(group_vt(&q, 1), weighted_vt(2 * ms, 10_000));
        assert_eq!(dispatch(&q, 10 * ms, false).0, 1);
        // Group 1 is now idle at 12 ms. Group 0 still runs at 2 ms. The
        // outstanding 500 µs reservation must not inflate group 2's origin.
        q.push(task(&q, 2, 8, None).0);
        assert_eq!(group_vt(&q, 2), weighted_vt(2 * ms, 10_000));
        assert_eq!(settle_current_dispatch(Duration::ZERO), (8, 0));
        drop(running.task_cell);
        drop(guard);
        q.drain();
    }

    #[test]
    fn returning_high_priority_task_keeps_service_inside_lag_window() {
        let q = queue(&[10_000, 10_000, 10_000]);
        q.push(task(&q, 0, 1, None).0);
        let PopResult::Ready(low) = q.pop() else {
            panic!("expected a low-priority task");
        };
        let guard = DispatchGuard::install();
        let ms = Duration::from_millis(1);
        q.push(task(&q, 1, 16, None).0);
        assert_eq!(dispatch(&q, 10 * ms, false).0, 1);

        // A new group starts at HIGH's frontier. Existing group 0 is inside
        // the lag window and its only charge so far is LOW's reservation.
        q.push(task(&q, 2, 16, None).0);
        q.push(task(&q, 0, 16, None).0);
        assert_eq!(
            group_vt(&q, 0),
            weighted_vt(q.shared.config.slice_precharge, 10_000)
        );
        assert_eq!(group_vt(&q, 2), weighted_vt(10 * ms, 10_000));
        assert_eq!(dispatch(&q, ms, false).0, 0);
        assert_eq!(settle_current_dispatch(ms), (1, 0));
        drop(low.task_cell);
        drop(guard);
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
    fn idle_placement_and_reference_exclude_reservations() {
        let q = queue(&[10_000, 10_000, 10_000]);
        q.push(task(&q, 0, 0, None).0);
        dispatch(&q, Duration::from_millis(10), false);
        let reference_vt = weighted_vt(Duration::from_millis(10), 10_000);
        q.push(task(&q, 1, 0, None).0);
        assert_eq!(group_vt(&q, 1), reference_vt);
        let PopResult::Ready(pop) = q.pop() else {
            panic!();
        };
        let guard = DispatchGuard::install();
        q.push(task(&q, 2, 0, None).0);
        assert_eq!(group_vt(&q, 2), reference_vt);
        drop(pop.task_cell);
        drop(guard);
        q.drain();
        assert_eq!(q.snapshot().reserved_vt, 0);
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
        let original = with_active_for_test(|a| a.borrow().as_ref().unwrap().borrow().weight);
        q.shared.provider.group("g0").update(8, 40_000);
        with_active_for_test(|a| {
            let active = a.borrow();
            let mut d = active.as_ref().unwrap().borrow_mut();
            assert_eq!(d.weight, original);
            d.shared.scheduler.settle(
                d.queue_key,
                d.weight,
                d.reserved_vt,
                weighted_vt(Duration::from_millis(1), d.weight),
            );
            d.reserved_vt = 0;
            d.needs_settlement = false;
        });
        let before = group_vt(&q, 0);
        q.push(pop.task_cell);
        drop(guard);
        assert_eq!(group_vt(&q, 0), before);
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
        assert!(!q.has_ready_task());
        cancel.cancel();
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
        assert!(!q.shared.scheduler.groups.read().unwrap().contains_key(&1));
        assert_eq!(q.snapshot().live_tasks, 0);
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
            assert_eq!(q.snapshot().live_tasks, 1);
            let groups = q.shared.scheduler.groups.read().unwrap();
            assert_eq!(groups[&1].live_tasks.load(Ordering::Relaxed), 1);
            assert_eq!(groups[&0].live_tasks.load(Ordering::Relaxed), 0);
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
        let before = group_vt(&q, queue_key.1);
        with_active_for_test(|active| {
            let active = active.borrow();
            let mut d = active.as_ref().unwrap().borrow_mut();
            assert_eq!(d.queue_key, queue_key);
            assert_eq!(d.weight, 40_000);
            assert_eq!(d.reserved_vt, expected_reservation);
            assert_eq!(d.record.group.id(), 1);
            assert!(Arc::ptr_eq(&d.group.policy, &default));
            d.shared
                .scheduler
                .settle(d.queue_key, d.weight, d.reserved_vt, expected_charge);
            d.reserved_vt = 0;
            d.needs_settlement = false;
        });
        assert_eq!(
            group_vt(&q, queue_key.1),
            before - expected_reservation + expected_charge
        );
        drop(pop.task_cell);
        drop(guard);
        {
            let groups = q.shared.scheduler.groups.read().unwrap();
            assert!(!groups.contains_key(&1));
            assert_eq!(groups[&0].live_tasks.load(Ordering::Relaxed), 0);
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
    fn inline_repoll_after_reschedule_checks_cpu_budget() {
        use cpu_time::ThreadTime;
        use yatp::task::future::{TaskWaitTrace, reschedule};

        use crate::yatp_pool::{DefaultTicker, YatpPoolBuilder};

        let defaults = queue(&[10_000]);
        // The initial credit is positive but a short poll will exhaust it.
        // Refill cannot cover that poll's charge within the test timeout.
        let q = FairQueue::new(
            defaults.shared.provider.clone(),
            FairQueueConfig {
                cpu_cores: 0.000_001,
                ..defaults.shared.config
            },
        );
        let pool = YatpPoolBuilder::new(DefaultTicker::default())
            .thread_count(1, 1, 1)
            .build_fair_pool(q.clone());
        let permit = q.try_acquire(&TaskMetadata::default()).unwrap();
        let mut extras = Extras::multilevel_default();
        extras.set_metadata(permit.metadata(vec![]));
        let trace = Arc::new(TaskWaitTrace::default());
        let (yielding, at_yield) = std::sync::mpsc::channel();
        let (resumed, did_resume) = std::sync::mpsc::channel();
        pool.spawn(TaskCell::new_with_wait_trace(
            permit.wrap(async move {
                {
                    let start = ThreadTime::now();
                    while start.elapsed() < Duration::from_micros(100) {
                        std::hint::spin_loop();
                    }
                }
                yielding.send(()).unwrap();
                reschedule().await;
                resumed.send(()).unwrap();
            }),
            extras,
            Some(trace.clone()),
        ));
        at_yield.recv_timeout(Duration::from_secs(5)).unwrap();

        // The only task should inline repoll first, then requeue on CPU debt.
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let stats = q.snapshot();
            if stats.queued == 1 && stats.active_dispatches == 0 {
                break;
            }
            assert!(did_resume.try_recv().is_err(), "resumed with CPU debt");
            assert!(
                Instant::now() < deadline,
                "CPU gate did not requeue the task"
            );
            thread::yield_now();
        }
        assert_eq!(trace.snapshot().inline_repolls, 1);
        assert_eq!(trace.snapshot().enqueues, 1);
        assert!(q.shared.cpu_budget.balance_ns() < 0.0);
        q.shared.cpu_budget.set_balance_ns(1_000.0);
        did_resume.recv_timeout(Duration::from_secs(5)).unwrap();
        pool.shutdown();
        assert_eq!(trace.snapshot().enqueues, 2);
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
            let stats = q.snapshot();
            if stats.queued == 0 && stats.active_dispatches == 0 {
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
    fn synchronous_requeue_places_new_demand_at_the_destination() {
        let ms = Duration::from_millis(1);
        for retire in [false, true] {
            let q = queue_with_idle_lag(&[10_000; 3], 50 * ms);
            let original = q.shared.provider.group("g1");
            let source_priority = if retire { 16 } else { 8 };
            original.update(source_priority, 10_000);
            q.shared.default_policy.update(16, 10_000);
            // Both possible destinations already have a clock, starting at zero.
            let (default, cancel) = task(&q, 0, 0, None);
            q.push(default);
            cancel.cancel();
            q.push(task(&q, 1, 0, None).0);
            let PopResult::Ready(running) = q.pop() else {
                panic!("expected group 1");
            };
            let guard = DispatchGuard::install();
            assert_eq!(
                settle_current_dispatch(Duration::ZERO),
                (source_priority, 1)
            );
            q.push(task(&q, 2, 16, None).0);
            assert_eq!(dispatch(&q, 500 * ms, true).0, 2);

            let destination = if retire {
                original.retire();
                0
            } else {
                original.update(16, 10_000);
                1
            };
            q.push(running.task_cell);
            assert_eq!(group_vt(&q, destination), weighted_vt(450 * ms, 10_000));
            drop(guard);
            q.drain();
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
            d.shared
                .scheduler
                .settle(d.queue_key, d.weight, d.reserved_vt, 0);
            d.reserved_vt = 0;
            d.needs_settlement = false;
            d.record.clone()
        });
        drop(b_guard);
        b.push(task(&b, 1, 0, None).0);
        dispatch(&b, Duration::from_secs(2), false);
        let reference_vt = weighted_vt(Duration::from_secs(2), 10_000);
        assert_eq!(group_vt(&b, 0), 0);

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
            assert_eq!(
                group_vt(&b, 0),
                reference_vt - weighted_vt(Duration::from_secs(1), 10_000)
            );
            assert!(Arc::ptr_eq(
                &b.shared.scheduler.record(record_b.id).unwrap(),
                &record_b
            ));
            assert_eq!(b.snapshot().queued, 1);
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
    fn ready_hint_tracks_pop_cancel_eviction_drain_and_cpu_gate() {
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
        assert!(q.shared.scheduler.has_queued_task());
        assert!(!q.has_ready_task());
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
    fn ready_hint_survives_retirement_and_full_parallelism() {
        let q = queue(&[10_000, 10_000]);
        q.set_parallelism(1);
        q.push(task(&q, 1, 0, None).0);
        q.shared.provider.group("g1").retire();
        assert!(q.has_ready_task());
        // Observe the intermediate scheduler transition before FairQueue::pop
        // retries: transferring the sole entry must publish a nonempty state.
        assert!(matches!(
            q.shared.scheduler.pop(
                None,
                &q.shared.default_policy,
                q.shared.config.slice_precharge
            ),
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
