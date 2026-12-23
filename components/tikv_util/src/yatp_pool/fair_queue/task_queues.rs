// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::{BTreeMap, HashMap},
    time::Duration,
};

use rand::Rng;
use yatp::queue::multilevel::LEVEL_NUM;

use super::{MAX_PRIORITY, scheduler::FairTaskCell, task::TaskRecord};

// Index directly by business priority. Slot zero is unused.
pub(super) const PRIORITY_SLOTS: usize = MAX_PRIORITY as usize + 1;

/// Accumulated running-time thresholds used by YATP's task history to select
/// levels 1 and 2. These do not set the duration of a worker's dispatch slice.
/// Tasks with an explicit fixed level bypass these thresholds.
pub(super) const LEVEL_TIME_THRESHOLDS: [Duration; LEVEL_NUM - 1] =
    [Duration::from_millis(5), Duration::from_millis(100)];

pub const DEFAULT_MLFQ_LEVEL0_PERCENT: u32 = 80;

// Five tickets per percent keep the 4:1 split between levels 1 and 2 exact,
// even when only one percent remains.
const TICKETS_PER_PERCENT: u32 = 5;

/// Within one RG and business priority, each nonempty level competes
/// with its full weight regardless of its queue length.
pub(super) struct LevelSelector {
    weights: [u32; LEVEL_NUM],
}

impl LevelSelector {
    pub(super) fn new(level0_percent: u32) -> Self {
        assert!((1..100).contains(&level0_percent));
        let rest = 100 - level0_percent;
        Self {
            weights: [level0_percent * TICKETS_PER_PERCENT, rest * 4, rest],
        }
    }

    pub(super) fn choose(&self, queued: &[usize; LEVEL_NUM]) -> usize {
        self.choose_with(queued, |total| rand::thread_rng().gen_range(0..total))
    }

    fn choose_with(&self, queued: &[usize; LEVEL_NUM], draw: impl FnOnce(u32) -> u32) -> usize {
        match queued {
            [0, 0, 0] => unreachable!("a ready queue must have a published task"),
            [_, 0, 0] => return 0,
            [0, _, 0] => return 1,
            [0, 0, _] => return 2,
            _ => {}
        }

        // Draw only from available tickets. For example, without L1 the
        // default L0 and L2 weights compete at 80:4.
        let weight = |i: usize| if queued[i] == 0 { 0 } else { self.weights[i] };
        let level0_end = weight(0);
        let level1_end = level0_end + weight(1);
        let roll = draw(level1_end + weight(2));
        if roll < level0_end {
            0
        } else if roll < level1_end {
            1
        } else {
            2
        }
    }
}

/// Physical queues and exact cancellation positions belong to one RG. The
/// scheduler only needs per-level counts to issue a dequeue claim.
#[derive(Default)]
pub(super) struct GroupTasks {
    queues: [Option<Box<TaskQueues>>; PRIORITY_SLOTS],
    positions: HashMap<u64, (u32, usize, u64)>,
}

impl GroupTasks {
    pub(super) fn push(&mut self, p: u32, level: usize, entry: FairTaskCell) -> u64 {
        let queue = self.queues[p as usize].get_or_insert_with(Default::default);
        let id = entry.record.id;
        let seq = queue.append(level, entry);
        assert!(
            self.positions.insert(id, (p, level, seq)).is_none(),
            "task enqueued twice"
        );
        seq
    }

    pub(super) fn take(&mut self, p: u32, level: usize) -> FairTaskCell {
        let entry = self.queues[p as usize].as_mut().unwrap().take(level);
        self.positions.remove(&entry.record.id);
        entry
    }

    pub(super) fn remove(&mut self, id: u64) -> Option<(u32, usize, FairTaskCell)> {
        let (p, level, seq) = self.positions.remove(&id)?;
        let entry = self.queues[p as usize]
            .as_mut()
            .unwrap()
            .remove(level, seq)
            .unwrap();
        Some((p, level, entry))
    }

    pub(super) fn is_empty(&self) -> bool {
        self.positions.is_empty()
    }

    pub(super) fn eviction_candidate(&self, p: u32, owner: Option<u64>) -> Option<u64> {
        self.queues[p as usize].as_ref()?.eviction_candidate(|rec| {
            rec.counted && owner.is_none_or(|id| rec.group.policy.id() == id)
        })
    }

    pub(super) fn drain_into(&mut self, entries: &mut Vec<FairTaskCell>) {
        self.positions.clear();
        for queue in self.queues.iter_mut().flatten() {
            entries.extend(queue.drain());
        }
    }

    #[cfg(test)]
    pub(super) fn issued(&self, p: u32) -> u64 {
        self.queues[p as usize]
            .as_ref()
            .unwrap()
            .sequence
            .iter()
            .sum()
    }
}

/// Multilevel task ordering within one group queue. The scheduler owns
/// synchronization and assigns task levels; this queue preserves sequence
/// order within each level.
/// Yielded or woken tasks get a new sequence and join their level's tail.
/// Ordered maps also allow immediate cancellation by the scheduler's stored
/// (level, sequence) key and tail selection for admission eviction.
#[derive(Default)]
struct TaskQueues {
    levels: [BTreeMap<u64, FairTaskCell>; LEVEL_NUM],
    sequence: [u64; LEVEL_NUM],
}

impl TaskQueues {
    fn append(&mut self, level: usize, entry: FairTaskCell) -> u64 {
        let seq = self.sequence[level]
            .checked_add(1)
            .expect("fair queue sequence exhausted");
        self.sequence[level] = seq;
        self.push(level, seq, entry);
        seq
    }

    fn push(&mut self, level: usize, sequence: u64, entry: FairTaskCell) {
        self.levels[level].insert(sequence, entry);
    }

    fn take(&mut self, level: usize) -> FairTaskCell {
        self.levels[level].pop_first().unwrap().1
    }

    fn remove(&mut self, level: usize, sequence: u64) -> Option<FairTaskCell> {
        self.levels[level].remove(&sequence)
    }

    /// Returns the newest task in the lowest-priority nonempty level. Evicting
    /// its tail preserves older queued work that has already waited for
    /// service.
    fn eviction_candidate(&self, eligible: impl Fn(&TaskRecord) -> bool) -> Option<u64> {
        self.levels
            .iter()
            .rev()
            .flat_map(|level| level.values().rev())
            .find(|entry| eligible(&entry.record))
            .map(|entry| entry.record.id)
    }

    #[cfg(test)]
    fn is_empty(&self) -> bool {
        self.levels.iter().all(BTreeMap::is_empty)
    }

    /// Transfers ownership so callers can destroy tasks after releasing locks.
    fn drain(&mut self) -> impl Iterator<Item = FairTaskCell> + use<> {
        std::mem::take(&mut self.levels)
            .into_iter()
            .flat_map(BTreeMap::into_values)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Weak};

    use yatp::{queue::Extras, task::future::TaskCell};

    use super::{
        super::{GroupPolicy, scheduler::GroupHandle},
        *,
    };

    fn entry(id: u64) -> FairTaskCell {
        let policy = Arc::new(GroupPolicy::new(0, "default".into(), 8, 10_000));
        let group = Arc::new(GroupHandle::new(policy));
        FairTaskCell {
            task_cell: TaskCell::new(async {}, Extras::new_multilevel(id, None)),
            record: TaskRecord::new(id, group, 0, Weak::new(), false),
        }
    }

    #[test]
    fn fifo_within_each_level() {
        for level in 0..LEVEL_NUM {
            let mut queue = TaskQueues::default();
            queue.push(level, 20, entry(2));
            queue.push(level, 10, entry(1));
            queue.push(level, 30, entry(3));
            for id in 1..=3 {
                assert_eq!(queue.take(level).record.id, id);
            }
            assert!(queue.is_empty());
        }
    }

    #[test]
    fn single_nonempty_level_skips_random_draw() {
        let selector = LevelSelector::new(DEFAULT_MLFQ_LEVEL0_PERCENT);
        for level in 0..LEVEL_NUM {
            let mut queued = [0; LEVEL_NUM];
            queued[level] = 3;
            assert_eq!(
                selector.choose_with(&queued, |_| panic!("unexpected draw")),
                level
            );
        }
    }

    #[test]
    fn remove_targets_exact_level_and_sequence() {
        let mut queue = TaskQueues::default();
        queue.push(0, 10, entry(1));
        queue.push(0, 20, entry(2));
        queue.push(1, 10, entry(3));
        assert!(queue.remove(2, 10).is_none());
        assert_eq!(queue.remove(0, 10).unwrap().record.id, 1);
        assert!(queue.remove(0, 10).is_none());
        assert_eq!(queue.take(0).record.id, 2);
        assert_eq!(queue.take(1).record.id, 3);
        assert!(queue.is_empty());
    }

    #[test]
    fn eviction_prefers_tail_of_lowest_nonempty_level() {
        let mut queue = TaskQueues::default();
        queue.push(0, 30, entry(1));
        queue.push(1, 1, entry(2));
        queue.push(2, 10, entry(3));
        queue.push(2, 20, entry(4));
        assert_eq!(queue.eviction_candidate(|_| true), Some(4));
        assert_eq!(queue.remove(2, 20).unwrap().record.id, 4);
        assert_eq!(queue.eviction_candidate(|_| true), Some(3));
        queue.remove(2, 10);
        assert_eq!(queue.eviction_candidate(|_| true), Some(2));
        queue.remove(1, 1);
        assert_eq!(queue.eviction_candidate(|_| true), Some(1));
        queue.remove(0, 30);
        assert_eq!(queue.eviction_candidate(|_| true), None);
    }

    #[test]
    fn selection_preserves_relative_weights_of_nonempty_levels() {
        fn check(percent: u32, queued: [usize; LEVEL_NUM], expected: [u32; LEVEL_NUM]) {
            let selector = LevelSelector::new(percent);
            let total = expected.iter().sum::<u32>();
            let mut counts = [0; LEVEL_NUM];
            for roll in 0..total {
                let level = selector.choose_with(&queued, |tickets| {
                    assert_eq!(tickets, total);
                    roll
                });
                counts[level] += 1;
            }
            assert_eq!(counts, expected);
        }
        let default = DEFAULT_MLFQ_LEVEL0_PERCENT;
        check(default, [1, 2, 3], [400, 80, 20]);
        check(default, [1, 0, 100], [400, 0, 20]);
        check(default, [2, 1, 0], [400, 80, 0]);
        check(default, [0, 1, 2], [0, 80, 20]);
        check(1, [1, 1, 1], [5, 396, 99]);
        check(95, [1, 0, 1], [475, 0, 5]);
        check(99, [1, 1, 1], [495, 4, 1]);
        check(99, [0, 1, 1], [0, 4, 1]);
    }

    #[test]
    fn drain_moves_entries_out_of_queue() {
        let mut queue = TaskQueues::default();
        queue.push(0, 30, entry(1));
        queue.push(1, 20, entry(2));
        queue.push(2, 10, entry(3));
        let drained = queue.drain();
        assert!(queue.is_empty());
        // The detached iterator must not retain a borrow of the queue.
        queue.push(0, 40, entry(4));
        let mut ids: Vec<_> = drained.map(|entry| entry.record.id).collect();
        ids.sort_unstable();
        assert_eq!(ids, [1, 2, 3]);
        assert_eq!(queue.take(0).record.id, 4);
        assert!(queue.drain().next().is_none());
    }
}
