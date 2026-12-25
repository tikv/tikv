// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    ops::Range,
    sync::{Arc, Mutex},
};

/// Shared by the GC workers and the snapshot worker of one KV engine.
/// Track physical ranges since a merge can replace another Region's keys.
#[derive(Clone, Debug, Default)]
pub struct GcRanges(Arc<Mutex<Vec<Arc<TrackedRange>>>>);

#[derive(Debug)]
struct TrackedRange {
    key_range: Range<Vec<u8>>,
    applying: bool,
    valid: Mutex<bool>,
}

impl TrackedRange {
    fn overlaps(&self, other: &Range<Vec<u8>>) -> bool {
        self.key_range.start < other.end && other.start < self.key_range.end
    }
}

impl GcRanges {
    /// Register before taking the GC read snapshot.
    pub fn track_gc(&self, key_range: Range<Vec<u8>>) -> Option<GcRangeGuard> {
        let mut ranges = self.0.lock().unwrap();
        if ranges.iter().any(|r| r.applying && r.overlaps(&key_range)) {
            return None;
        }
        Some(self.insert(&mut ranges, key_range, false))
    }

    /// Exclude new batches and invalidate earlier reads. Wait for writes
    /// already in progress without blocking unrelated ranges. Never hold the
    /// compaction filter's ingest latch while waiting for RocksDB writes,
    /// which may themselves be stalled on compaction.
    pub fn begin_snapshot_apply(&self, key_range: Range<Vec<u8>>) -> impl Drop + use<> {
        let mut ranges = self.0.lock().unwrap();
        let pending: Vec<_> = ranges
            .iter()
            .filter(|r| !r.applying && r.overlaps(&key_range))
            .cloned()
            .collect();
        let guard = self.insert(&mut ranges, key_range, true);
        drop(ranges);
        for batch in pending {
            *batch.valid.lock().unwrap() = false;
        }
        guard
    }

    fn insert(
        &self,
        ranges: &mut Vec<Arc<TrackedRange>>,
        key_range: Range<Vec<u8>>,
        applying: bool,
    ) -> GcRangeGuard {
        let range = Arc::new(TrackedRange {
            key_range,
            applying,
            valid: Mutex::new(true),
        });
        ranges.push(range.clone());
        GcRangeGuard {
            ranges: self.clone(),
            range,
        }
    }
}

pub struct GcRangeGuard {
    ranges: GcRanges,
    range: Arc<TrackedRange>,
}

impl GcRangeGuard {
    /// Hold through the direct write, including each intermediate flush.
    pub fn lock_for_write(&self) -> Option<impl Drop + '_> {
        let valid = self.range.valid.lock().unwrap();
        (*valid).then_some(valid)
    }
}

impl Drop for GcRangeGuard {
    fn drop(&mut self) {
        self.ranges
            .0
            .lock()
            .unwrap()
            .retain(|r| !Arc::ptr_eq(r, &self.range));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_snapshot_waits_for_gc_write() {
        use std::{
            thread,
            time::{Duration, Instant},
        };

        let ranges = GcRanges::default();
        let key_range = vec![1]..vec![3];
        let gc = ranges.track_gc(key_range.clone()).unwrap();
        let writing = gc.lock_for_write().unwrap();
        let worker = ranges.clone();
        let apply = thread::spawn(move || worker.begin_snapshot_apply(vec![2]..vec![4]));

        // Wait until the snapshot has excluded new reads. It must still
        // wait for the outstanding write, while unrelated GC can proceed.
        let deadline = Instant::now() + Duration::from_secs(5);
        while ranges.track_gc(key_range.clone()).is_some() {
            assert!(Instant::now() < deadline);
            thread::yield_now();
        }
        assert!(!apply.is_finished());
        assert!(ranges.track_gc(vec![4]..vec![5]).is_some());
        drop(writing);
        drop(apply.join().unwrap());
        assert!(gc.lock_for_write().is_none());
    }

    #[test]
    fn test_snapshot_drains_only_overlapping_gc_writers() {
        use std::{sync::mpsc, thread, time::Duration};

        let ranges = GcRanges::default();
        let left = ranges.track_gc(vec![1]..vec![4]).unwrap();
        let right = ranges.track_gc(vec![3]..vec![7]).unwrap();
        let adjacent = ranges.track_gc(vec![6]..vec![8]).unwrap();
        let disjoint = ranges.track_gc(vec![9]..vec![10]).unwrap();
        let (ready_tx, ready_rx) = mpsc::channel();
        thread::scope(|scope| {
            let _unrelated = disjoint.lock_for_write().unwrap();
            let mut releases = Vec::new();
            for batch in [&left, &right] {
                let (tx, rx) = mpsc::channel();
                releases.push(tx);
                let ready = ready_tx.clone();
                scope.spawn(move || {
                    let _write = batch.lock_for_write().unwrap();
                    ready.send(()).unwrap();
                    let _ = rx.recv();
                });
            }
            let timeout = Duration::from_secs(5);
            for _ in 0..2 {
                ready_rx.recv_timeout(timeout).unwrap();
            }
            let (tx, rx) = mpsc::channel();
            let worker = ranges.clone();
            scope.spawn(move || {
                let applying = worker.begin_snapshot_apply(vec![2]..vec![6]);
                tx.send(applying).unwrap();
            });
            let deadline = std::time::Instant::now() + timeout;
            while ranges.track_gc(vec![2]..vec![3]).is_some() {
                assert!(std::time::Instant::now() < deadline);
                thread::yield_now();
            }
            assert!(adjacent.lock_for_write().is_some());
            releases[0].send(()).unwrap();
            // Verify that apply drained the first writer while the other
            // overlapping writer still keeps it from completing.
            while left.lock_for_write().is_some() {
                assert!(std::time::Instant::now() < deadline);
                thread::yield_now();
            }
            assert!(rx.try_recv().is_err());
            releases[1].send(()).unwrap();
            let _applying = rx.recv_timeout(timeout).unwrap();
            assert!(left.lock_for_write().is_none());
            assert!(right.lock_for_write().is_none());
            assert!(adjacent.lock_for_write().is_some());
        });
    }

    #[test]
    fn test_gc_range_snapshot_apply() {
        let ranges = GcRanges::default();
        let gc = ranges.track_gc(vec![1]..vec![5]).unwrap();
        let adjacent = ranges.track_gc(vec![8]..vec![9]).unwrap();
        let applying = ranges.begin_snapshot_apply(vec![4]..vec![8]);
        assert!(ranges.track_gc(vec![5]..vec![6]).is_none());
        assert!(adjacent.lock_for_write().is_some());
        drop(applying);

        let fresh = ranges.track_gc(vec![1]..vec![5]).unwrap();
        assert!(gc.lock_for_write().is_none());
        drop(gc);
        assert!(fresh.lock_for_write().is_some());
    }
}
