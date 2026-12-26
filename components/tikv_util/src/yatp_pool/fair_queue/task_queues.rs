// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::{BTreeMap, HashMap},
    time::Duration,
};

use rand::Rng;
use serde::{Deserialize, Serialize};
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
pub const DEFAULT_MLFQ_ADVANCE_LEVEL0_PERCENT: u32 = 90;

/// Level selection within one resource group and business priority.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum MlfqPolicy {
    /// Draw the initial level independently on each claim.
    #[default]
    Random,
    /// Rotate while levels compete. A sole level leaves the cursor in place.
    RoundRobin,
    /// Restart at the first level-0 slot after serving a sole level.
    RoundRobinReset,
}

// Spread the five lower-level slots evenly across 25 competing claims.
const ROTATION: [u8; 25] = [
    0, 0, 0, 0, 1, 0, 0, 0, 0, 1, 0, 0, 0, 0, 1, 0, 0, 0, 0, 1, 0, 0, 0, 0, 2,
];

#[derive(Default)]
pub(super) struct LevelCursor(u8);

impl LevelCursor {
    /// Peek at a nonempty queue without consuming a turn.
    pub(super) fn next_level(&self, queued: &[usize; LEVEL_NUM]) -> usize {
        TaskQueues::choose_from(ROTATION[self.0 as usize] as usize, queued).unwrap()
    }

    // Count competing levels before decrementing the winning level. A
    // one-task level still competed even if this claim empties it.
    pub(super) fn advance(&mut self, policy: MlfqPolicy, queued: &[usize; LEVEL_NUM]) {
        if policy == MlfqPolicy::Random {
            return;
        }
        if queued.iter().filter(|&&n| n != 0).count() > 1 {
            self.0 = (self.0 + 1) % ROTATION.len() as u8;
        } else if policy == MlfqPolicy::RoundRobinReset {
            self.0 = 0;
        }
    }
}

// Five tickets per percent keep the 4:1 split between levels 1 and 2 exact,
// even when only one percent remains.
const TICKETS_PER_PERCENT: u32 = 5;
const TOTAL_TICKETS: u32 = 100 * TICKETS_PER_PERCENT;

/// Initial level probabilities within one RG and business priority. Compute
/// the cutoffs once per pool so a dispatch only needs one draw and comparisons.
pub(super) struct LevelSelector {
    level0_end: u32,
    level1_end: u32,
}

impl LevelSelector {
    pub(super) fn new(level0_percent: u32) -> Self {
        assert!((1..100).contains(&level0_percent));
        let level0_end = level0_percent * TICKETS_PER_PERCENT;
        Self {
            level0_end,
            level1_end: level0_end + (100 - level0_percent) * 4,
        }
    }

    pub(super) fn choose(&self, queued: &[usize; LEVEL_NUM]) -> usize {
        if queued[1] == 0 && queued[2] == 0 {
            debug_assert!(queued[0] > 0);
            return 0;
        }
        let first = self.level_for_roll(rand::thread_rng().gen_range(0..TOTAL_TICKETS));
        TaskQueues::choose_from(first, queued).unwrap()
    }

    fn level_for_roll(&self, roll: u32) -> usize {
        debug_assert!(roll < TOTAL_TICKETS);
        if roll < self.level0_end {
            0
        } else if roll < self.level1_end {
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

    fn choose_from(first: usize, queued: &[usize; LEVEL_NUM]) -> Option<usize> {
        (0..LEVEL_NUM)
            .map(|offset| (first + offset) % LEVEL_NUM)
            .find(|&level| queued[level] != 0)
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

    fn pop_id(queue: &mut TaskQueues, first: usize) -> Option<(usize, u64)> {
        let counts = std::array::from_fn(|i| queue.levels[i].len());
        let level = TaskQueues::choose_from(first, &counts)?;
        Some((level, queue.take(level).record.id))
    }

    #[test]
    fn fifo_within_each_level() {
        for level in 0..LEVEL_NUM {
            let mut queue = TaskQueues::default();
            queue.push(level, 20, entry(2));
            queue.push(level, 10, entry(1));
            queue.push(level, 30, entry(3));
            for id in 1..=3 {
                assert_eq!(pop_id(&mut queue, level), Some((level, id)));
            }
            assert!(queue.is_empty());
            assert!(pop_id(&mut queue, level).is_none());
        }
    }

    #[test]
    fn empty_levels_follow_cyclic_order() {
        let mut queue = TaskQueues::default();
        queue.push(0, 1, entry(1));
        queue.push(2, 2, entry(2));
        assert_eq!(pop_id(&mut queue, 1), Some((2, 2)));
        assert_eq!(pop_id(&mut queue, 2), Some((0, 1)));
        assert!(queue.is_empty());

        for first in 0..LEVEL_NUM {
            let available = (first + LEVEL_NUM - 1) % LEVEL_NUM;
            queue.push(available, 3, entry(3));
            assert_eq!(pop_id(&mut queue, first), Some((available, 3)));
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
        assert_eq!(pop_id(&mut queue, 0), Some((0, 2)));
        assert_eq!(pop_id(&mut queue, 1), Some((1, 3)));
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
    fn rotation_skips_empty_levels_cyclically() {
        for (queued, expected) in [
            ([1, 1, 1], [20, 4, 1]),
            ([1, 0, 1], [20, 0, 5]),
            ([1, 1, 0], [21, 4, 0]),
            ([0, 1, 1], [0, 24, 1]),
        ] {
            let mut cursor = LevelCursor::default();
            for _ in 0..2 {
                let mut counts = [0; LEVEL_NUM];
                for _ in 0..25 {
                    counts[cursor.next_level(&queued)] += 1;
                    cursor.advance(MlfqPolicy::RoundRobin, &queued);
                }
                assert_eq!(counts, expected);
            }
        }
    }

    #[test]
    fn selection_probabilities_and_cyclic_fallback() {
        fn counts(percent: u32, queued: [usize; LEVEL_NUM]) -> [u32; LEVEL_NUM] {
            let selector = LevelSelector::new(percent);
            let mut counts = [0; LEVEL_NUM];
            for roll in 0..TOTAL_TICKETS {
                let first = selector.level_for_roll(roll);
                counts[TaskQueues::choose_from(first, &queued).unwrap()] += 1;
            }
            counts
        }
        let all = [1, 1, 1];
        assert_eq!(counts(DEFAULT_MLFQ_LEVEL0_PERCENT, all), [400, 80, 20]);
        assert_eq!(counts(1, all), [5, 396, 99]);
        assert_eq!(counts(90, all), [450, 40, 10]);
        assert_eq!(counts(95, all), [475, 20, 5]);
        assert_eq!(counts(99, all), [495, 4, 1]);
        assert_eq!(counts(90, [1, 0, 1]), [450, 0, 50]);
        assert_eq!(counts(90, [1, 1, 0]), [460, 40, 0]);
        assert_eq!(counts(90, [0, 1, 1]), [0, 490, 10]);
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
        assert_eq!(pop_id(&mut queue, 0), Some((0, 4)));
        assert!(queue.drain().next().is_none());
    }
}
