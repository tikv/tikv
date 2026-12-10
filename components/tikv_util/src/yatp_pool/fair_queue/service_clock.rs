// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Weighted service and placement for the unified read pool.

use std::{
    sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use portable_atomic::AtomicU128;

const VT_SCALE: u128 = 1 << 32;

pub(super) fn weighted_vt(cost: Duration, weight: u64) -> u128 {
    cost.as_nanos() * VT_SCALE / u128::from(weight.max(1))
}

/// Starting position when there are no competing groups to sample. Remember
/// the most recently settled position, so a departed outlier cannot set a
/// permanent high-water mark. Sharing the fallback across priorities also
/// covers a priority that has been dormant while others kept running.
pub(super) struct PlacementClock {
    recent: AtomicU128,
    lag_at_weight_one: u128,
}

impl PlacementClock {
    pub(super) fn new(lag: Duration) -> Self {
        Self {
            recent: AtomicU128::new(0),
            lag_at_weight_one: weighted_vt(lag, 1),
        }
    }

    pub(super) fn last_settled(&self) -> u128 {
        self.recent.load(Ordering::Relaxed)
    }

    pub(super) fn lag(&self, weight: u64) -> u128 {
        self.lag_at_weight_one / u128::from(weight.max(1))
    }
}

#[derive(Default)]
struct Ledger {
    reserved: u128,
    placed: bool,
    // One bit per priority. Taking the last queued task clears its bit, even
    // if that task subsequently yields and immediately rejoins the queue.
    independent_since_empty: u32,
}

/// One writer at a time per RG. Selection and placement read other groups'
/// published ranks without locking them. No operation takes two RG locks.
#[derive(Default)]
pub(super) struct GroupClock {
    ledger: Mutex<Ledger>,
    committed: AtomicU128,
    effective: AtomicU128,
}

impl GroupClock {
    pub(super) fn effective(&self) -> u128 {
        self.effective.load(Ordering::Relaxed)
    }

    pub(super) fn committed(&self) -> u128 {
        self.committed.load(Ordering::Relaxed)
    }

    pub(super) fn reserved(&self) -> u128 {
        self.ledger.lock().unwrap().reserved
    }

    fn publish(&self, committed: u128, reserved: u128) {
        self.committed.store(committed, Ordering::Relaxed);
        self.effective
            .store(committed.saturating_add(reserved), Ordering::Relaxed);
    }

    pub(super) fn charge_remote(&self, cost: u128) {
        let ledger = self.ledger.lock().unwrap();
        self.publish(self.committed().saturating_add(cost), ledger.reserved);
    }

    pub(super) fn enqueue(
        &self,
        queued: &AtomicUsize,
        priority: u32,
        continuation: bool,
        placement: impl FnOnce() -> (u128, u128),
    ) {
        let mut ledger = self.ledger.lock().unwrap();
        let bit = 1 << priority;
        // All priorities share committed VT. Placing a new HIGH arrival
        // must not move an already waiting NORMAL queue in the same group.
        if !ledger.placed || (!continuation && ledger.independent_since_empty == 0) {
            let (reference, lag) = placement();
            let committed = self.committed();
            // Before first publication, committed contains only remote service.
            // Afterward it is already in the same coordinate as our competitors.
            let placed = if ledger.placed {
                committed.max(reference.saturating_sub(lag))
            } else {
                reference.saturating_add(committed)
            };
            if placed != committed {
                self.publish(placed, ledger.reserved);
            }
            ledger.placed = true;
        }
        if !continuation {
            ledger.independent_since_empty |= bit;
        }
        queued.fetch_add(1, Ordering::Release);
    }

    pub(super) fn dequeue(&self, queued: &AtomicUsize, priority: u32, reservation: u128) {
        let mut ledger = self.ledger.lock().unwrap();
        if queued.fetch_sub(1, Ordering::Release) == 1 {
            ledger.independent_since_empty &= !(1 << priority);
        }
        self.add_reservation(&mut ledger, reservation);
    }

    pub(super) fn reserve(&self, amount: u128) {
        if amount != 0 {
            self.add_reservation(&mut self.ledger.lock().unwrap(), amount);
        }
    }

    fn add_reservation(&self, ledger: &mut Ledger, amount: u128) {
        if amount != 0 {
            ledger.reserved += amount;
            self.effective.store(
                self.committed().saturating_add(ledger.reserved),
                Ordering::Relaxed,
            );
        }
    }

    pub(super) fn settle(&self, placement: &PlacementClock, reserved: u128, actual: u128) {
        let mut ledger = self.ledger.lock().unwrap();
        ledger.reserved -= reserved;
        let committed = self.committed().saturating_add(actual);
        self.publish(committed, ledger.reserved);
        placement.recent.store(committed, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn two_refunds_preserve_placement_and_actual_service() {
        let group = GroupClock::default();
        let queued = AtomicUsize::default();
        let f = PlacementClock::new(Duration::ZERO);
        group.enqueue(&queued, 8, false, || (0, 0));
        group.dequeue(&queued, 8, 500);
        group.reserve(500);
        group.enqueue(&queued, 8, false, || (2000, 0));
        group.settle(&f, 500, 100);
        assert_eq!((group.committed(), group.effective()), (2100, 2600));
        group.settle(&f, 500, 100);
        assert_eq!(
            (group.committed(), group.effective(), group.reserved()),
            (2200, 2200, 0)
        );
    }
}
