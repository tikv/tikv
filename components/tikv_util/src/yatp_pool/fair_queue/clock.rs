// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Fair service for a single business priority. A group can use at most one
//! worker per runnable task. Redistribute its unused share immediately, even
//! if it never goes idle.

use std::{cmp::Reverse, collections::BTreeSet, time::Instant};

use super::scheduler::VT_SCALE;

#[derive(Default)]
pub(super) struct FairClock {
    // Active membership changes only on a zero crossing or a weight change.
    active: BTreeSet<(Reverse<u64>, u64)>,
    total_weight: u128,
    // Only polls receiving service, excluding dispatch teardown and I/O.
    pub(super) running: usize,
    pub(super) vt: i128,
    // Q32 wall ns with at least one poll executing at this priority.
    pub(super) busy: u128,
    last: Option<Instant>,
    candidates: Vec<Demand>,
    // Signed local shortfall of the active set, in Q32 worker-ns. A
    // repayment can only use a positive balance. In particular, a new
    // group running alone cannot inherit a previous cohort's debt.
    active_credit: i128,
    // Sleeping debtors share at most one *virtual* worker. Their weighted
    // deadlines advance together, so a transition never scans idle groups.
    repayment_vt: u128,
    repayment_weight: u128,
    deadlines: BTreeSet<(u128, u64, u64)>, // (repayment VT, id, departure weight)
    changes: Vec<Change>,
}

#[derive(Clone, Copy)]
pub(super) enum Change {
    Limited(u64, i128),
    Repaid {
        id: u64,
        vt: i128,
        busy: u128,
        residual: i128,
    },
}

struct Demand {
    id: u64,
    correction: u128,
    weight: u128,
    tasks: u128,
}

impl FairClock {
    #[cfg(test)]
    pub(super) fn active_count(&self) -> usize {
        self.active.len()
    }

    pub(super) fn set_weight(&mut self, id: u64, old: u64, new: u64, local_vt: i128) {
        if old == new {
            return;
        }
        if old != 0 {
            assert!(self.active.remove(&(Reverse(old), id)));
        }
        if new != 0 {
            assert!(self.active.insert((Reverse(new), id)));
        }
        self.total_weight = self.total_weight - u128::from(old) + u128::from(new);
        // A live reweight preserves service units. While membership is
        // fixed, real service sums to running * dt, so only repayments
        // decrease this balance. Discard rounding residue on full idle.
        if self.active.is_empty() {
            self.active_credit = 0;
        } else if old == 0 || new == 0 {
            self.active_credit += (self.vt - local_vt) * (i128::from(new) - i128::from(old));
        }
    }

    /// The last group's final poll has settled. Its local difference is
    /// exactly the active balance, even when many clock advances rounded
    /// down separately during one poll.
    pub(super) fn departure_credit_vt(&self, local_vt: i128, weight: u64) -> i128 {
        if self.active.len() == 1 {
            self.active_credit / i128::from(weight)
        } else {
            self.vt - local_vt
        }
    }

    /// The caller keeps the deadline until it receives Repaid or withdraws
    /// the remaining debt. Neither operation creates runnable work.
    pub(super) fn defer(&mut self, id: u64, weight: u64, debt_vt: u128) -> u128 {
        debug_assert!(debt_vt > 0);
        let deadline = self.repayment_vt + debt_vt;
        assert!(self.deadlines.insert((deadline, id, weight)));
        self.repayment_weight += u128::from(weight);
        deadline
    }

    pub(super) fn withdraw(&mut self, id: u64, weight: u64, deadline: u128) -> i128 {
        assert!(self.deadlines.remove(&(deadline, id, weight)));
        self.repayment_weight -= u128::from(weight);
        ((deadline - self.repayment_vt) * u128::from(weight)) as i128
    }

    /// Split the interval at each repayment deadline. After the last debt
    /// expires all remaining service goes to real competitors. Durations use
    /// Q32 nanoseconds throughout, including fractional event boundaries.
    pub(super) fn advance(&mut self, now: Instant, demand: impl Fn(u64) -> usize) -> &[Change] {
        self.changes.clear();
        let dt = now.saturating_duration_since(self.last.unwrap_or(now));
        self.last = Some(now);
        if self.running == 0 || dt.is_zero() {
            return &self.changes;
        }
        let remaining = dt.as_nanos() * VT_SCALE;
        let workers = self.running as u128;
        if self.repayment_demand() == 0 && self.full_shares(workers, self.total_weight) {
            self.busy += remaining;
            self.vt += (remaining * workers / self.total_weight) as i128;
        } else {
            self.advance_segments(remaining, demand);
        }
        &self.changes
    }

    fn repayment_demand(&self) -> u128 {
        // One repayment tick costs one unit per unit of sleeping weight.
        if self.active_credit >= self.repayment_weight as i128 {
            self.repayment_weight
        } else {
            0
        }
    }

    fn advance_segments(&mut self, mut remaining: u128, demand: impl Fn(u64) -> usize) {
        // The real active set is fixed throughout this call. Sort once,
        // then merge each group's corrections across repayment deadlines.
        self.candidates.clear();
        while remaining > 0 {
            let sleeping = self.repayment_demand();
            let (workers, weight) = self.redistribute(sleeping, &demand);
            let mut elapsed = remaining;
            if sleeping != 0 {
                // Split at either the first paid debt or exhaustion of
                // active credit. The aggregate earns min(rate * D, 1).
                let divisor = weight.max(workers * sleeping);
                let due = self.deadlines.first().unwrap().0 - self.repayment_vt;
                let limit = due.min(self.active_credit as u128 / sleeping);
                let delta = remaining * workers / divisor;
                if limit <= delta {
                    elapsed = (limit * divisor).div_ceil(workers);
                }
                let paid = delta.min(limit);
                self.repayment_vt += paid;
                self.active_credit -= (paid * sleeping) as i128;
            }
            let advance = elapsed * workers / weight;
            self.vt += advance as i128;
            self.busy += elapsed;
            for group in &mut self.candidates {
                let usable = elapsed * group.tasks / group.weight;
                if advance <= usable {
                    break;
                }
                group.correction += advance - usable;
            }
            while let Some(&(deadline, id, w)) = self.deadlines.first() {
                // A split interval and a poll are rounded independently.
                // Keep a sub-ns tail on the group's signed ledger instead
                // of waiting forever for a fraction of an active credit.
                let residual = (deadline - self.repayment_vt) * u128::from(w);
                if residual >= VT_SCALE || (residual != 0 && self.repayment_demand() != 0) {
                    break;
                }
                self.deadlines.pop_first();
                self.repayment_weight -= u128::from(w);
                self.changes.push(Change::Repaid {
                    id,
                    vt: self.vt,
                    busy: self.busy,
                    residual: residual as i128,
                });
            }
            remaining -= elapsed;
        }
        for group in &self.candidates {
            if group.correction != 0 {
                self.changes
                    .push(Change::Limited(group.id, group.correction as i128));
            }
        }
    }

    // With one real group, demand includes every running poll. Otherwise
    // shares up to one worker always fit even a single-task queue.
    fn full_shares(&self, workers: u128, weight: u128) -> bool {
        if self.active.len() == 1 {
            return true;
        }
        let &(Reverse(max_weight), _) = self.active.first().unwrap();
        workers * u128::from(max_weight) <= weight
    }

    /// Solve sum(min(demand, rate * weight)) + min(1, rate * sleeping) =
    /// running.
    fn redistribute(&mut self, mut sleeping: u128, demand: impl Fn(u64) -> usize) -> (u128, u128) {
        let mut workers = self.running as u128;
        let mut total = self.total_weight + sleeping;
        if self.full_shares(workers, self.total_weight) {
            // Even without sleeping debtors every real group fits.
            if workers * sleeping > total {
                return (workers - 1, self.total_weight);
            }
            return (workers, total);
        }
        if self.candidates.is_empty() {
            // A limited group must be entitled to more than one worker. All
            // heavier groups use at least one, so only the heaviest m qualify.
            self.candidates
                .extend(
                    self.active
                        .iter()
                        .take(self.running)
                        .map(|&(Reverse(w), id)| Demand {
                            id,
                            weight: u128::from(w),
                            tasks: demand(id).min(self.running) as u128,
                            correction: 0,
                        }),
                );
            self.candidates
                .sort_unstable_by(|a, b| (a.tasks * b.weight).cmp(&(b.tasks * a.weight)));
        }
        // Removing a capped participant can only increase the remaining
        // rate. Recheck the one-worker repayment cap after each removal.
        let mut candidates = self.candidates.iter();
        loop {
            if workers * sleeping > total {
                workers -= 1;
                total -= sleeping;
                sleeping = 0;
            }
            let Some(group) = candidates.next() else {
                break;
            };
            if workers * group.weight <= total * group.tasks {
                break;
            }
            workers -= group.tasks;
            total -= group.weight;
        }
        (workers, total)
    }

    pub(super) fn observed_time(&self, now: Instant) -> Instant {
        self.last.map_or(now, |last| now.max(last))
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[test]
    fn repayment_splits_service_at_tied_and_distinct_deadlines() {
        let mut clock = FairClock::default();
        let start = Instant::now();
        clock.last = Some(start);
        clock.running = 4;
        clock.set_weight(0, 0, 8, 0);
        clock.set_weight(1, 0, 4, 0);
        clock.active_credit = 7 * VT_SCALE as i128;
        clock.defer(2, 2, VT_SCALE);
        clock.defer(3, 1, VT_SCALE);
        clock.defer(4, 1, 4 * VT_SCALE);

        // Group 0 always uses one worker. Sleepers initially share one
        // worker until 4 ns, then group 4 gets 3/5 of a worker until 9 ns.
        // Group 1 gets the remainder, advancing F by 2, 3 and 3 respectively.
        let mut repaid = Vec::new();
        let mut correction = 0;
        for &change in clock.advance(start + Duration::from_nanos(13), |id| [1, 4][id as usize]) {
            match change {
                Change::Limited(0, delta) => correction += delta,
                Change::Limited(..) => panic!("only group 0 is demand-limited"),
                Change::Repaid { id, vt, .. } => repaid.push((id, vt)),
            }
        }
        let unit = VT_SCALE as i128;
        assert_eq!(repaid, [(2, 2 * unit), (3, 2 * unit), (4, 5 * unit)]);
        assert_eq!(clock.repayment_weight, 0);
        assert_eq!(clock.vt, 8 * unit);
        assert_eq!((clock.vt - correction) * 8, 13 * unit);
    }

    #[test]
    fn repayment_stops_when_the_remaining_competitors_have_caught_up() {
        let mut clock = FairClock::default();
        let start = Instant::now();
        clock.last = Some(start);
        let unit = VT_SCALE as i128;
        clock.set_weight(0, 0, 1, -2 * unit);
        let end = clock.defer(1, 1, 10 * VT_SCALE);
        clock.running = 1;
        // A catches up in 4 ns and then gets the entire worker. Further
        // service cannot turn A into a debtor on behalf of an absent RG.
        assert!(
            clock
                .advance(start + Duration::from_nanos(9), |_| 1)
                .is_empty()
        );
        assert_eq!(clock.vt, 7 * unit);
        assert_eq!(clock.active_credit, 0);
        assert_eq!(clock.withdraw(1, 1, end), 8 * unit);
    }

    #[test]
    fn a_fractional_tail_goes_back_to_the_ledger_without_overpaying() {
        let mut clock = FairClock::default();
        let start = Instant::now();
        clock.last = Some(start);
        clock.running = 1;
        clock.set_weight(0, 0, 1, -2 * (VT_SCALE as i128));
        // Two ns are available. The final Q32 tick must stay charged.
        clock.defer(1, 1, 2 * VT_SCALE + 1);
        let changes = clock.advance(start + Duration::from_nanos(10), |_| 1);
        assert!(matches!(
            changes,
            [Change::Repaid {
                id: 1,
                residual: 1,
                ..
            }]
        ));
        assert_eq!(clock.active_credit, 0);
        assert_eq!(clock.repayment_weight, 0);
        assert_eq!(clock.vt, 8 * VT_SCALE as i128);
    }

    #[test]
    fn many_deadlines_merge_demand_corrections_per_group() {
        let mut clock = FairClock::default();
        let start = Instant::now();
        clock.last = Some(start);
        clock.running = 8;
        for id in 0..7 {
            clock.set_weight(id, 0, 100_000, 0);
        }
        clock.set_weight(7, 0, 1, 0);
        clock.active_credit = 1_000_000 * VT_SCALE as i128;
        for i in 1..=1_000 {
            clock.defer(i + 7, 1, u128::from(i) * VT_SCALE);
        }
        let changes = clock.advance(start + Duration::from_millis(1), |_| 1);
        assert_eq!(changes.len(), 1_007);
        assert_eq!(clock.repayment_weight, 0);
        assert_eq!(clock.active_credit, 499_500 * VT_SCALE as i128);
    }

    #[test]
    fn early_wake_preserves_unpaid_service_across_weights_and_worker_counts() {
        let dt = Duration::from_nanos(17);
        let elapsed = dt.as_nanos() * VT_SCALE;
        for active in [1, 4, 17] {
            for sleeping in [1, 3, 11] {
                for workers in 1..=8 {
                    let mut clock = FairClock::default();
                    let start = Instant::now();
                    clock.last = Some(start);
                    clock.set_weight(0, 0, active, 0);
                    clock.active_credit = elapsed as i128;
                    let a = clock.defer(1, 1, 2 * elapsed);
                    let b = clock.defer(2, sleeping, 2 * elapsed);
                    // With no real service, even a long sleep repays nothing.
                    let now = start + Duration::from_secs(1);
                    clock.advance(now, |_| unreachable!());
                    clock.running = workers;
                    assert!(clock.advance(now + dt, |_| workers).is_empty());

                    let w = u128::from(active);
                    let debtors = 1 + u128::from(sleeping);
                    let total = elapsed * workers as u128;
                    let paid = (total / (w + debtors)).min(elapsed / debtors);
                    let left = (2 * elapsed - paid) as i128;
                    assert_eq!(clock.withdraw(2, sleeping, b), left * i128::from(sleeping));
                    assert_eq!(clock.withdraw(1, 1, a), left);
                    assert_eq!(clock.repayment_weight, 0);
                    // Each fixed-point division loses less than its weight.
                    let allocated = clock.vt as u128 * w + paid * debtors;
                    assert!(total.abs_diff(allocated) < w + debtors);
                }
            }
        }
    }

    #[test]
    fn no_worker_or_no_limited_group_needs_no_demand_scan() {
        let mut clock = FairClock::default();
        let mut now = Instant::now();
        clock.last = Some(now);
        for id in 0..256 {
            clock.set_weight(id, 0, 10_000, 0);
        }
        for m in [0, 1, 7, 1, 0] {
            let start = clock.vt;
            clock.running = m;
            now += Duration::from_millis(1);
            assert_eq!(clock.advance(now, |_| unreachable!()).len(), 0);
            assert_eq!(
                clock.vt - start,
                (m as u128 * 1_000_000 * VT_SCALE / 2_560_000) as i128
            );
        }
    }

    #[test]
    fn redistribution_matches_capped_shares_and_conserves_service() {
        // All combinations of three groups, including tied weights, multiple
        // caps, no queueing and the case where only the top m are considered.
        let cases = [(1, 1), (1, 6), (2, 1), (2, 2), (8, 1), (8, 2), (8, 8)];
        for &a in &cases {
            for &b in &cases {
                for &c in &cases {
                    let groups = [a, b, c];
                    let mut clock = FairClock::default();
                    for (id, &(weight, _)) in groups.iter().enumerate() {
                        clock.set_weight(id as u64, 0, weight, 0);
                    }
                    let mut now = Instant::now();
                    clock.last = Some(now);
                    for m in 1..=a.1 + b.1 + c.1 {
                        let before = clock.vt;
                        clock.running = m;
                        now += Duration::from_millis(1);
                        let mut correction = [0; 3];
                        for &change in clock.advance(now, |id| groups[id as usize].1) {
                            let Change::Limited(id, delta) = change else {
                                unreachable!()
                            };
                            correction[id as usize] = delta;
                        }
                        let advance = clock.vt - before;
                        let dt = (1_000_000 * VT_SCALE) as i128;
                        let mut allocated = 0;
                        for (i, &(w, d)) in groups.iter().enumerate() {
                            let ideal = (advance * w as i128).min(dt * d as i128);
                            let service = (advance - correction[i]) * w as i128;
                            assert!((ideal - service).abs() < w as i128);
                            allocated += service;
                        }
                        // Each group's fixed point division loses less than
                        // its weight in scaled service units.
                        assert!((m as i128 * dt - allocated).abs() < (a.0 + b.0 + c.0) as i128);
                    }
                }
            }
        }
    }
}
