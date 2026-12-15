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
    last: Option<Instant>,
    candidates: Vec<Demand>,
}

struct Demand {
    id: u64,
    weight: u128,
    tasks: u128,
}

impl FairClock {
    #[cfg(test)]
    pub(super) fn active_count(&self) -> usize {
        self.active.len()
    }

    pub(super) fn set_weight(&mut self, id: u64, old: u64, new: u64) {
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
    }

    /// Advance using the state *before* an event. Only groups whose allocated
    /// share exceeds their demand need an individual position adjustment.
    pub(super) fn advance(
        &mut self,
        now: Instant,
        demand: impl Fn(u64) -> usize,
    ) -> impl Iterator<Item = (u64, i128)> + '_ {
        self.candidates.clear();
        let dt = now.saturating_duration_since(self.last.unwrap_or(now));
        self.last = Some(now);
        let mut advance = 0;
        if self.running != 0 && !dt.is_zero() {
            let elapsed = dt.as_nanos() * VT_SCALE;
            let (workers, weight) = self.redistribute(demand);
            advance = elapsed * workers / weight;
            self.vt += advance as i128;
        }
        self.candidates.iter().map(move |group| {
            let usable = dt.as_nanos() * VT_SCALE * group.tasks / group.weight;
            (group.id, advance.saturating_sub(usable) as i128)
        })
    }

    /// Solve sum(min(demand, rate * weight)) = running. Leave only the
    /// strictly demand-limited groups in the reusable scratch buffer.
    fn redistribute(&mut self, demand: impl Fn(u64) -> usize) -> (u128, u128) {
        let mut workers = self.running as u128;
        let mut total = self.total_weight;
        let &(Reverse(max_weight), _) = self.active.first().unwrap();
        if workers * u128::from(max_weight) <= total || self.active.len() == 1 {
            return (workers, total);
        }
        // A limited group must be entitled to more than one worker. All
        // heavier groups use at least one, so only the heaviest m can qualify.
        self.candidates
            .extend(
                self.active
                    .iter()
                    .take(self.running)
                    .map(|&(Reverse(weight), id)| Demand {
                        id,
                        weight: u128::from(weight),
                        tasks: demand(id).min(self.running) as u128,
                    }),
            );
        self.candidates
            .sort_unstable_by(|a, b| (a.tasks * b.weight).cmp(&(b.tasks * a.weight)));
        let mut limited = 0;
        for group in &self.candidates {
            if workers * group.weight <= total * group.tasks {
                break;
            }
            workers -= group.tasks;
            total -= group.weight;
            limited += 1;
        }
        self.candidates.truncate(limited);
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
    fn no_worker_or_no_limited_group_needs_no_demand_scan() {
        let mut clock = FairClock::default();
        let mut now = Instant::now();
        clock.last = Some(now);
        for id in 0..256 {
            clock.set_weight(id, 0, 10_000);
        }
        for m in [0, 1, 7, 1, 0] {
            let start = clock.vt;
            clock.running = m;
            now += Duration::from_millis(1);
            assert_eq!(clock.advance(now, |_| unreachable!()).count(), 0);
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
                        clock.set_weight(id as u64, 0, weight);
                    }
                    let mut now = Instant::now();
                    clock.last = Some(now);
                    for m in 1..=a.1 + b.1 + c.1 {
                        let before = clock.vt;
                        clock.running = m;
                        now += Duration::from_millis(1);
                        let mut correction = [0; 3];
                        for (id, delta) in clock.advance(now, |id| groups[id as usize].1) {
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
