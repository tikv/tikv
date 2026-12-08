// Copyright 2019 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    marker::PhantomData,
    time::{Duration, Instant},
};

use api_version::KvFormat;
use tikv_util::{cooperative_safe_points_active, cooperative_scan_checkpoint};
use yatp::task::future::reschedule;

use super::{OwnedKvPairEntry, Storage, range::*, ranges_iter::*};
use crate::error::StorageError;

const KEY_BUFFER_CAPACITY: usize = 64;
/// Batch executors are run in coroutines. `MAX_TIME_SLICE` is the maximum time
/// a coroutine can run without being yielded.
const MAX_TIME_SLICE: Duration = Duration::from_millis(1);
/// the number of scanned keys that should trigger a reschedule.
const CHECK_KEYS: usize = 32;

/// A scanner that scans over multiple ranges. Each range can be a point range
/// containing only one row, or an interval range containing multiple rows.
pub struct RangesScanner<T, F> {
    storage: T,
    ranges_iter: RangesIterator,

    scan_backward_in_range: bool,
    is_key_only: bool,
    load_commit_ts: bool,

    scanned_rows_per_range: Vec<usize>,

    // The following fields are only used for calculating scanned range. Scanned range is only
    // useful in streaming mode, where the client need to know the underlying physical data range
    // of each response slice, so that partial retry can be non-overlapping.
    is_scanned_range_aware: bool,
    current_range: IntervalRange,
    working_range_begin_key: Vec<u8>,
    working_range_end_key: Vec<u8>,
    rescheduler: RescheduleChecker,
    keys_since_checkpoint: usize,

    _phantom: PhantomData<F>,
}

// TODO: maybe it's better to make it generic to avoid directly depending
// on yatp's rescheduler.
struct RescheduleChecker {
    slice_start: Instant,
    prev_key_count: usize,
}

impl RescheduleChecker {
    fn new() -> Self {
        Self {
            slice_start: Instant::now(),
            prev_key_count: 0,
        }
    }

    #[inline(always)]
    async fn check_reschedule(&mut self, force_check: bool) {
        self.prev_key_count += 1;
        if (force_check || self.prev_key_count.is_multiple_of(CHECK_KEYS))
            && self.slice_start.elapsed() > MAX_TIME_SLICE
        {
            reschedule().await;
            self.slice_start = Instant::now();
            self.prev_key_count = 0;
        }
    }
}

pub struct RangesScannerOptions<T> {
    pub storage: T,
    pub ranges: Vec<Range>,
    pub scan_backward_in_range: bool, // TODO: This can be const generics
    pub is_key_only: bool,            // TODO: This can be const generics
    pub is_scanned_range_aware: bool, // TODO: This can be const generics
    pub load_commit_ts: bool,
}

impl<T: Storage, F: KvFormat> RangesScanner<T, F> {
    pub fn new(
        RangesScannerOptions {
            storage,
            ranges,
            scan_backward_in_range,
            is_key_only,
            is_scanned_range_aware,
            load_commit_ts,
        }: RangesScannerOptions<T>,
    ) -> RangesScanner<T, F> {
        let ranges_len = ranges.len();
        let ranges_iter = RangesIterator::new(ranges);
        RangesScanner {
            storage,
            ranges_iter,
            scan_backward_in_range,
            is_key_only,
            load_commit_ts,
            scanned_rows_per_range: Vec::with_capacity(ranges_len),
            is_scanned_range_aware,
            current_range: IntervalRange {
                lower_inclusive: Vec::with_capacity(KEY_BUFFER_CAPACITY),
                upper_exclusive: Vec::with_capacity(KEY_BUFFER_CAPACITY),
            },
            working_range_begin_key: Vec::with_capacity(KEY_BUFFER_CAPACITY),
            working_range_end_key: Vec::with_capacity(KEY_BUFFER_CAPACITY),
            rescheduler: RescheduleChecker::new(),
            keys_since_checkpoint: 0,
            _phantom: PhantomData,
        }
    }

    /// Fetches next row.
    // Note: This is not implemented over `Iterator` since it can fail.
    // TODO: Change to use reference to avoid allocation and copy.
    pub async fn next(&mut self) -> Result<Option<F::KvPairEntry>, StorageError> {
        self.next_opt(true).await
    }

    /// Fetches next row.
    /// Note: `update_scanned_range` can control whether update the scanned
    /// range when `is_scanned_range_aware` is true.
    pub async fn next_opt(
        &mut self,
        update_scanned_range: bool,
    ) -> Result<Option<F::KvPairEntry>, StorageError> {
        loop {
            let mut force_check = true;
            let range = self.ranges_iter.next();
            let some_row = match range {
                IterStatus::NewRange(Range::Point(r)) => {
                    if self.is_scanned_range_aware {
                        self.update_scanned_range_from_new_point(&r);
                    }
                    self.ranges_iter.notify_drained();
                    self.scanned_rows_per_range.push(0);
                    self.storage
                        .get_entry(self.is_key_only, self.load_commit_ts, r)?
                }
                IterStatus::NewRange(Range::Interval(r)) => {
                    if self.is_scanned_range_aware {
                        self.update_scanned_range_from_new_range(&r);
                    }
                    self.scanned_rows_per_range.push(0);
                    self.storage.begin_scan(
                        self.scan_backward_in_range,
                        self.is_key_only,
                        self.load_commit_ts,
                        r,
                    )?;
                    self.storage.scan_next_entry()?
                }
                IterStatus::Continue => {
                    force_check = false;
                    self.storage.scan_next_entry()?
                }
                IterStatus::Drained => {
                    if self.is_scanned_range_aware {
                        self.update_working_range_end_key();
                    }
                    return Ok(None); // drained
                }
            };
            if self.is_scanned_range_aware && update_scanned_range {
                self.update_scanned_range_from_scanned_row(&some_row);
            }
            if some_row.is_some() {
                if let Some(rows) = self.scanned_rows_per_range.last_mut() {
                    *rows += 1;
                }
            } else {
                self.ranges_iter.notify_drained();
            }
            if cooperative_safe_points_active() {
                // Count completed storage operations, including empty ranges.
                // A synchronous storage call itself cannot be preempted here.
                self.keys_since_checkpoint += 1;
                if self.keys_since_checkpoint >= CHECK_KEYS {
                    self.keys_since_checkpoint = 0;
                    cooperative_scan_checkpoint(&mut self.rescheduler.slice_start).await;
                }
            } else {
                // Empty ranges consume the legacy scheduling budget too.
                self.rescheduler.check_reschedule(force_check).await;
            }
            if let Some(row) = some_row {
                // Retrieved one row from point range or interval range.
                let kv = F::make_kv_pair((row.key, row.value, row.commit_ts.map(|n| n.into())))
                    .map_err(|e| StorageError(anyhow::Error::from(e)))?;
                return Ok(Some(kv));
            }
        }
    }

    /// Appends storage statistics collected so far to the given container and
    /// clears the collected statistics.
    pub fn collect_storage_stats(&mut self, dest: &mut T::Statistics) {
        self.storage.collect_statistics(dest)
    }

    /// Appends scanned rows of each range so far to the given container and
    /// clears the collected statistics.
    pub fn collect_scanned_rows_per_range(&mut self, dest: &mut Vec<usize>) {
        dest.append(&mut self.scanned_rows_per_range);
        self.scanned_rows_per_range.push(0);
    }

    /// Returns the total number of rows scanned since the last collection,
    /// without clearing the internal state.
    pub fn peek_scanned_rows_sum(&self) -> usize {
        self.scanned_rows_per_range.iter().sum()
    }

    /// Returns the total number of bytes scanned so far (key plus value of
    /// every returned entry), without modifying internal state. Delegates to
    /// the underlying storage; see `Storage::scanned_bytes`.
    pub fn peek_scanned_bytes_sum(&self) -> usize {
        self.storage.scanned_bytes()
    }

    /// Returns scanned range since last call.
    pub fn take_scanned_range(&mut self) -> IntervalRange {
        assert!(self.is_scanned_range_aware);

        let mut range = IntervalRange::default();
        if !self.scan_backward_in_range {
            std::mem::swap(
                &mut range.lower_inclusive,
                &mut self.working_range_begin_key,
            );
            std::mem::swap(&mut range.upper_exclusive, &mut self.working_range_end_key);

            self.working_range_begin_key
                .extend_from_slice(&range.upper_exclusive);
        } else {
            std::mem::swap(&mut range.lower_inclusive, &mut self.working_range_end_key);
            std::mem::swap(
                &mut range.upper_exclusive,
                &mut self.working_range_begin_key,
            );

            self.working_range_begin_key
                .extend_from_slice(&range.lower_inclusive);
        }

        range
    }

    #[inline]
    pub fn can_be_cached(&self) -> bool {
        self.storage.met_uncacheable_data() == Some(false)
    }

    fn update_scanned_range_from_new_point(&mut self, point: &PointRange) {
        assert!(self.is_scanned_range_aware);

        // Only update current_range for the first and the last range.
        if self.current_range.lower_inclusive.is_empty() || self.ranges_iter.is_drained() {
            self.current_range.lower_inclusive.clear();
            self.current_range.upper_exclusive.clear();
            self.current_range
                .lower_inclusive
                .extend_from_slice(&point.0);
            self.current_range
                .upper_exclusive
                .extend_from_slice(&point.0);
            self.current_range.upper_exclusive.push(0);
        }
        self.update_working_range_begin_key();
    }

    fn update_scanned_range_from_new_range(&mut self, range: &IntervalRange) {
        assert!(self.is_scanned_range_aware);

        // Only update current_range for the first and the last range.
        if self.current_range.lower_inclusive.is_empty() || self.ranges_iter.is_drained() {
            self.current_range.lower_inclusive.clear();
            self.current_range.upper_exclusive.clear();
            self.current_range
                .lower_inclusive
                .extend_from_slice(&range.lower_inclusive);
            self.current_range
                .upper_exclusive
                .extend_from_slice(&range.upper_exclusive);
        }
        self.update_working_range_begin_key();
    }

    fn update_working_range_begin_key(&mut self) {
        assert!(self.is_scanned_range_aware);

        if self.working_range_begin_key.is_empty() {
            if !self.scan_backward_in_range {
                self.working_range_begin_key
                    .extend(&self.current_range.lower_inclusive);
            } else {
                self.working_range_begin_key
                    .extend(&self.current_range.upper_exclusive);
            }
        }
    }

    fn update_working_range_end_key(&mut self) {
        assert!(self.is_scanned_range_aware);

        self.working_range_end_key.clear();
        if !self.scan_backward_in_range {
            self.working_range_end_key
                .extend(&self.current_range.upper_exclusive);
        } else {
            self.working_range_end_key
                .extend(&self.current_range.lower_inclusive);
        }
    }

    fn update_scanned_range_from_scanned_row(&mut self, some_row: &Option<OwnedKvPairEntry>) {
        assert!(self.is_scanned_range_aware);

        if let Some(OwnedKvPairEntry { key, .. }) = some_row {
            self.working_range_end_key.clear();
            self.working_range_end_key.extend(key);
            if !self.scan_backward_in_range {
                self.working_range_end_key.push(0);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use api_version::{ApiV1, keyspace::KvPairEntry};
    use futures::executor::block_on;

    use super::*;
    use crate::storage::{IntervalRange, PointRange, Range, test_fixture::FixtureStorage};

    fn create_storage() -> FixtureStorage {
        let data: &[(&'static [u8], &'static [u8])] = &[
            (b"bar", b"2"),
            (b"bar_2", b"4"),
            (b"foo", b"1"),
            (b"foo_2", b"3"),
            (b"foo_3", b"5"),
        ];
        FixtureStorage::from(data)
    }

    #[test]
    fn test_cooperative_checkpoint_counts_empty_ranges() {
        use std::{
            future::Future,
            task::{Context, Poll},
        };

        use tikv_util::task_reschedule::PollRescheduleContextGuard;

        let mut ranges: Vec<Range> = (0..CHECK_KEYS)
            .map(|_| PointRange::from("missing").into())
            .collect();
        ranges.push(PointRange::from("foo").into());
        let mut scanner = RangesScanner::<_, ApiV1>::new(RangesScannerOptions {
            storage: create_storage(),
            ranges,
            scan_backward_in_range: false,
            is_key_only: false,
            is_scanned_range_aware: false,
            load_commit_ts: false,
        });
        let mut next = Box::pin(scanner.next());
        let mut cx = Context::from_waker(futures::task::noop_waker_ref());
        {
            let _guard = PollRescheduleContextGuard::new(Instant::now(), Duration::ZERO);
            assert!(next.as_mut().poll(&mut cx).is_pending());
        }
        {
            let _guard = PollRescheduleContextGuard::new(Instant::now(), Duration::from_secs(60));
            match next.as_mut().poll(&mut cx) {
                Poll::Ready(Ok(Some(row))) => {
                    assert_eq!(row, (b"foo".to_vec(), b"1".to_vec(), None));
                }
                other => panic!("unexpected scan result: {other:?}"),
            }
        }
        drop(next);
        assert_eq!(scanner.peek_scanned_rows_sum(), 1);
        assert_eq!(scanner.scanned_rows_per_range.len(), CHECK_KEYS + 1);
        assert!(block_on(scanner.next()).unwrap().is_none());
    }

    #[test]
    fn test_cooperative_slice_follows_scanner_across_polls() {
        use std::{
            future::Future,
            task::{Context, Poll},
        };

        use tikv_util::task_reschedule::PollRescheduleContextGuard;

        let slice = Duration::from_secs(60);
        let mut cx = Context::from_waker(futures::task::noop_waker_ref());
        for scanner_expired in [false, true] {
            // Two checkpoints before the first row also exercise the reset
            // after a yield.
            let mut ranges = vec![Range::from(PointRange::from("missing")); 2 * CHECK_KEYS];
            ranges.push(PointRange::from("foo").into());
            let mut scanner = RangesScanner::<_, ApiV1>::new(RangesScannerOptions {
                storage: create_storage(),
                ranges,
                scan_backward_in_range: false,
                is_key_only: false,
                is_scanned_range_aware: true,
                load_commit_ts: false,
            });
            let now = Instant::now();
            let old = now - 2 * slice;
            let poll_start = if scanner_expired {
                scanner.rescheduler.slice_start = old;
                now
            } else {
                old
            };
            let mut next = Box::pin(scanner.next());
            let first = {
                let _guard = PollRescheduleContextGuard::new(poll_start, slice);
                next.as_mut().poll(&mut cx)
            };
            let result = if scanner_expired {
                assert!(first.is_pending());
                let _guard = PollRescheduleContextGuard::new(Instant::now(), slice);
                next.as_mut().poll(&mut cx)
            } else {
                first
            };
            match result {
                Poll::Ready(Ok(Some(row))) => assert_eq!(row.0, b"foo"),
                other => panic!("unexpected scan result: {other:?}"),
            }
        }
    }

    #[test]
    fn test_empty_ranges_yield() {
        use std::{future::Future, task::Context};

        use futures::{pin_mut, task::noop_waker};

        // Cover point lookups and interval scans in both directions. The
        // scheduling assertion uses an expired budget rather than slow storage.
        for ranges in [
            vec![PointRange::from("a").into(), PointRange::from("c").into()],
            vec![
                IntervalRange::from(("a", "b")).into(),
                IntervalRange::from(("c", "d")).into(),
            ],
        ] {
            for scan_backward_in_range in [false, true] {
                let mut scanner = RangesScanner::<_, ApiV1>::new(RangesScannerOptions {
                    storage: FixtureStorage::from(Vec::<(Vec<u8>, Vec<u8>)>::new()),
                    ranges: ranges.clone(),
                    scan_backward_in_range,
                    is_key_only: false,
                    is_scanned_range_aware: true,
                    load_commit_ts: false,
                });
                scanner.rescheduler.slice_start = Instant::now() - Duration::from_millis(10);
                {
                    let next = scanner.next();
                    pin_mut!(next);
                    let waker = noop_waker();
                    let mut cx = Context::from_waker(&waker);
                    assert!(next.as_mut().poll(&mut cx).is_pending());
                    assert_eq!(block_on(next).unwrap(), None);
                }
                let mut scanned_rows = Vec::new();
                scanner.collect_scanned_rows_per_range(&mut scanned_rows);
                assert_eq!(scanned_rows, vec![0, 0]);
                assert_eq!(block_on(scanner.next()).unwrap(), None);
            }
        }
    }

    #[test]
    fn test_next() {
        let storage = create_storage();

        // Currently we accept unordered ranges.
        let ranges: Vec<Range> = vec![
            IntervalRange::from(("foo", "foo_2a")).into(),
            PointRange::from("foo_2b").into(),
            PointRange::from("foo_3").into(),
            IntervalRange::from(("a", "c")).into(),
        ];
        let mut scanner = RangesScanner::<_, ApiV1>::new(RangesScannerOptions {
            storage: storage.clone(),
            ranges,
            scan_backward_in_range: false,
            is_key_only: false,
            is_scanned_range_aware: false,
            load_commit_ts: false,
        });
        assert_eq!(
            block_on(scanner.next()).unwrap().unwrap(),
            (b"foo".to_vec(), b"1".to_vec(), None)
        );
        assert_eq!(
            block_on(scanner.next()).unwrap().unwrap(),
            (b"foo_2".to_vec(), b"3".to_vec(), None)
        );
        assert_eq!(
            block_on(scanner.next()).unwrap().unwrap(),
            (b"foo_3".to_vec(), b"5".to_vec(), None)
        );
        assert_eq!(
            block_on(scanner.next()).unwrap().unwrap(),
            (b"bar".to_vec(), b"2".to_vec(), None)
        );
        assert_eq!(
            block_on(scanner.next()).unwrap().unwrap(),
            (b"bar_2".to_vec(), b"4".to_vec(), None)
        );
        assert_eq!(block_on(scanner.next()).unwrap(), None);

        // Backward in range
        let ranges: Vec<Range> = vec![
            IntervalRange::from(("foo", "foo_2a")).into(),
            PointRange::from("foo_2b").into(),
            PointRange::from("foo_3").into(),
            IntervalRange::from(("a", "bar_2")).into(),
        ];
        let mut scanner = RangesScanner::<_, ApiV1>::new(RangesScannerOptions {
            storage: storage.clone(),
            ranges,
            scan_backward_in_range: true,
            is_key_only: false,
            is_scanned_range_aware: false,
            load_commit_ts: false,
        });
        assert_eq!(
            block_on(scanner.next()).unwrap().unwrap(),
            (b"foo_2".to_vec(), b"3".to_vec(), None)
        );
        assert_eq!(
            block_on(scanner.next()).unwrap().unwrap(),
            (b"foo".to_vec(), b"1".to_vec(), None)
        );
        assert_eq!(
            block_on(scanner.next()).unwrap().unwrap(),
            (b"foo_3".to_vec(), b"5".to_vec(), None)
        );
        assert_eq!(
            block_on(scanner.next()).unwrap().unwrap(),
            (b"bar".to_vec(), b"2".to_vec(), None)
        );
        assert_eq!(block_on(scanner.next()).unwrap(), None);

        // Key only
        let ranges: Vec<Range> = vec![
            IntervalRange::from(("bar", "foo_2a")).into(),
            PointRange::from("foo_3").into(),
            PointRange::from("bar_3").into(),
        ];
        let mut scanner = RangesScanner::<_, ApiV1>::new(RangesScannerOptions {
            storage,
            ranges,
            scan_backward_in_range: false,
            is_key_only: true,
            is_scanned_range_aware: false,
            load_commit_ts: false,
        });
        assert_eq!(
            block_on(scanner.next()).unwrap().unwrap(),
            (b"bar".to_vec(), Vec::new(), None)
        );
        assert_eq!(
            block_on(scanner.next()).unwrap().unwrap(),
            (b"bar_2".to_vec(), Vec::new(), None)
        );
        assert_eq!(
            block_on(scanner.next()).unwrap().unwrap(),
            (b"foo".to_vec(), Vec::new(), None)
        );
        assert_eq!(
            block_on(scanner.next()).unwrap().unwrap(),
            (b"foo_2".to_vec(), Vec::new(), None)
        );
        assert_eq!(
            block_on(scanner.next()).unwrap().unwrap(),
            (b"foo_3".to_vec(), Vec::new(), None)
        );
        assert_eq!(block_on(scanner.next()).unwrap(), None);
    }

    #[test]
    fn test_scanned_rows() {
        let storage = create_storage();

        let ranges: Vec<Range> = vec![
            IntervalRange::from(("foo", "foo_2a")).into(),
            PointRange::from("foo_2b").into(),
            PointRange::from("foo_3").into(),
            IntervalRange::from(("a", "z")).into(),
        ];
        let mut scanner = RangesScanner::<_, ApiV1>::new(RangesScannerOptions {
            storage,
            ranges,
            scan_backward_in_range: false,
            is_key_only: false,
            is_scanned_range_aware: false,
            load_commit_ts: false,
        });
        let mut scanned_rows_per_range = Vec::new();

        assert_eq!(&block_on(scanner.next()).unwrap().unwrap().key(), b"foo");
        assert_eq!(&block_on(scanner.next()).unwrap().unwrap().key(), b"foo_2");
        assert_eq!(&block_on(scanner.next()).unwrap().unwrap().key(), b"foo_3");

        scanner.collect_scanned_rows_per_range(&mut scanned_rows_per_range);
        assert_eq!(scanned_rows_per_range, vec![2, 0, 1]);
        scanned_rows_per_range.clear();

        scanner.collect_scanned_rows_per_range(&mut scanned_rows_per_range);
        assert_eq!(scanned_rows_per_range, vec![0]);
        scanned_rows_per_range.clear();

        assert_eq!(&block_on(scanner.next()).unwrap().unwrap().key(), b"bar");
        assert_eq!(&block_on(scanner.next()).unwrap().unwrap().key(), b"bar_2");

        scanner.collect_scanned_rows_per_range(&mut scanned_rows_per_range);
        assert_eq!(scanned_rows_per_range, vec![0, 2]);
        scanned_rows_per_range.clear();

        assert_eq!(&block_on(scanner.next()).unwrap().unwrap().key(), b"foo");

        scanner.collect_scanned_rows_per_range(&mut scanned_rows_per_range);
        assert_eq!(scanned_rows_per_range, vec![1]);
        scanned_rows_per_range.clear();

        assert_eq!(&block_on(scanner.next()).unwrap().unwrap().key(), b"foo_2");
        assert_eq!(&block_on(scanner.next()).unwrap().unwrap().key(), b"foo_3");
        assert_eq!(block_on(scanner.next()).unwrap(), None);

        scanner.collect_scanned_rows_per_range(&mut scanned_rows_per_range);
        assert_eq!(scanned_rows_per_range, vec![2]);
        scanned_rows_per_range.clear();

        assert_eq!(block_on(scanner.next()).unwrap(), None);

        scanner.collect_scanned_rows_per_range(&mut scanned_rows_per_range);
        assert_eq!(scanned_rows_per_range, vec![0]);
        scanned_rows_per_range.clear();
    }

    #[test]
    fn test_scanned_bytes() {
        let storage = create_storage();

        // [foo, foo_3a) yields foo->1, foo_2->3, foo_3->5; the trailing point
        // ranges exercise the get path with a hit and a miss.
        let ranges: Vec<Range> = vec![
            IntervalRange::from(("foo", "foo_3a")).into(),
            PointRange::from("bar_2").into(),
            PointRange::from("bar_3").into(),
        ];
        let mut scanner = RangesScanner::<_, ApiV1>::new(RangesScannerOptions {
            storage,
            ranges,
            scan_backward_in_range: false,
            is_key_only: false,
            is_scanned_range_aware: false,
            load_commit_ts: false,
        });

        assert_eq!(scanner.peek_scanned_bytes_sum(), 0);

        // "foo" (3) + "1" (1) = 4.
        assert_eq!(&block_on(scanner.next()).unwrap().unwrap().key(), b"foo");
        assert_eq!(scanner.peek_scanned_bytes_sum(), 4);

        // "foo_2" (5) + "3" (1) = 6, cumulative 10.
        assert_eq!(&block_on(scanner.next()).unwrap().unwrap().key(), b"foo_2");
        assert_eq!(scanner.peek_scanned_bytes_sum(), 10);

        // "foo_3" (5) + "5" (1) = 6, cumulative 16.
        assert_eq!(&block_on(scanner.next()).unwrap().unwrap().key(), b"foo_3");
        assert_eq!(scanner.peek_scanned_bytes_sum(), 16);

        // Point-range hit: "bar_2" (5) + "4" (1) = 6, cumulative 22.
        assert_eq!(&block_on(scanner.next()).unwrap().unwrap().key(), b"bar_2");
        assert_eq!(scanner.peek_scanned_bytes_sum(), 22);

        // Point-range miss adds nothing, and draining does not change the
        // (non-destructive) peeked total.
        assert_eq!(block_on(scanner.next()).unwrap(), None);
        assert_eq!(scanner.peek_scanned_bytes_sum(), 22);
    }

    #[test]
    fn test_scanned_range_forward() {
        let storage = create_storage();

        // No range
        let ranges = vec![];
        let mut scanner = RangesScanner::<_, ApiV1>::new(RangesScannerOptions {
            storage: storage.clone(),
            ranges,
            scan_backward_in_range: false,
            is_key_only: false,
            is_scanned_range_aware: true,
            load_commit_ts: false,
        });

        let r = scanner.take_scanned_range();
        assert_eq!(&r.lower_inclusive, b"");
        assert_eq!(&r.upper_exclusive, b"");

        assert_eq!(block_on(scanner.next()).unwrap(), None);

        let r = scanner.take_scanned_range();
        assert_eq!(&r.lower_inclusive, b"");
        assert_eq!(&r.upper_exclusive, b"");

        // Empty interval range
        let ranges = vec![IntervalRange::from(("x", "xb")).into()];
        let mut scanner = RangesScanner::<_, ApiV1>::new(RangesScannerOptions {
            storage: storage.clone(),
            ranges,
            scan_backward_in_range: false,
            is_key_only: false,
            is_scanned_range_aware: true,
            load_commit_ts: false,
        });

        assert_eq!(block_on(scanner.next()).unwrap(), None);

        let r = scanner.take_scanned_range();
        assert_eq!(&r.lower_inclusive, b"x");
        assert_eq!(&r.upper_exclusive, b"xb");

        // Empty point range
        let ranges = vec![PointRange::from("x").into()];
        let mut scanner = RangesScanner::<_, ApiV1>::new(RangesScannerOptions {
            storage: storage.clone(),
            ranges,
            scan_backward_in_range: false,
            is_key_only: false,
            is_scanned_range_aware: true,
            load_commit_ts: false,
        });

        assert_eq!(block_on(scanner.next()).unwrap(), None);

        let r = scanner.take_scanned_range();
        assert_eq!(&r.lower_inclusive, b"x");
        assert_eq!(&r.upper_exclusive, b"x\0");

        // Filled interval range
        let ranges = vec![IntervalRange::from(("foo", "foo_8")).into()];
        let mut scanner = RangesScanner::<_, ApiV1>::new(RangesScannerOptions {
            storage: storage.clone(),
            ranges,
            scan_backward_in_range: false,
            is_key_only: false,
            is_scanned_range_aware: true,
            load_commit_ts: false,
        });

        assert_eq!(&block_on(scanner.next()).unwrap().unwrap().key(), b"foo");
        assert_eq!(&block_on(scanner.next()).unwrap().unwrap().key(), b"foo_2");

        let r = scanner.take_scanned_range();
        assert_eq!(&r.lower_inclusive, b"foo");
        assert_eq!(&r.upper_exclusive, b"foo_2\0");

        assert_eq!(&block_on(scanner.next()).unwrap().unwrap().key(), b"foo_3");

        let r = scanner.take_scanned_range();
        assert_eq!(&r.lower_inclusive, b"foo_2\0");
        assert_eq!(&r.upper_exclusive, b"foo_3\0");

        assert_eq!(block_on(scanner.next()).unwrap(), None);

        let r = scanner.take_scanned_range();
        assert_eq!(&r.lower_inclusive, b"foo_3\0");
        assert_eq!(&r.upper_exclusive, b"foo_8");

        // Multiple ranges
        // TODO: caller should not pass in unordered ranges otherwise scanned ranges
        // would be unsound.
        let ranges = vec![
            IntervalRange::from(("foo", "foo_3")).into(),
            IntervalRange::from(("foo_5", "foo_50")).into(),
            IntervalRange::from(("bar", "bar_")).into(),
            PointRange::from("bar_2").into(),
            PointRange::from("bar_3").into(),
            IntervalRange::from(("bar_4", "box")).into(),
        ];
        let mut scanner = RangesScanner::<_, ApiV1>::new(RangesScannerOptions {
            storage,
            ranges,
            scan_backward_in_range: false,
            is_key_only: false,
            is_scanned_range_aware: true,
            load_commit_ts: false,
        });

        assert_eq!(&block_on(scanner.next()).unwrap().unwrap().key(), b"foo");

        let r = scanner.take_scanned_range();
        assert_eq!(&r.lower_inclusive, b"foo");
        assert_eq!(&r.upper_exclusive, b"foo\0");

        assert_eq!(&block_on(scanner.next()).unwrap().unwrap().key(), b"foo_2");

        let r = scanner.take_scanned_range();
        assert_eq!(&r.lower_inclusive, b"foo\0");
        assert_eq!(&r.upper_exclusive, b"foo_2\0");

        assert_eq!(&block_on(scanner.next()).unwrap().unwrap().key(), b"bar");

        let r = scanner.take_scanned_range();
        assert_eq!(&r.lower_inclusive, b"foo_2\0");
        assert_eq!(&r.upper_exclusive, b"bar\0");

        assert_eq!(&block_on(scanner.next()).unwrap().unwrap().key(), b"bar_2");

        let r = scanner.take_scanned_range();
        assert_eq!(&r.lower_inclusive, b"bar\0");
        assert_eq!(&r.upper_exclusive, b"bar_2\0");

        assert_eq!(block_on(scanner.next()).unwrap(), None);

        let r = scanner.take_scanned_range();
        assert_eq!(&r.lower_inclusive, b"bar_2\0");
        assert_eq!(&r.upper_exclusive, b"box");
    }

    #[test]
    fn test_scanned_range_backward() {
        let storage = create_storage();

        // No range
        let ranges = vec![];
        let mut scanner = RangesScanner::<_, ApiV1>::new(RangesScannerOptions {
            storage: storage.clone(),
            ranges,
            scan_backward_in_range: true,
            is_key_only: false,
            is_scanned_range_aware: true,
            load_commit_ts: false,
        });

        let r = scanner.take_scanned_range();
        assert_eq!(&r.lower_inclusive, b"");
        assert_eq!(&r.upper_exclusive, b"");

        assert_eq!(block_on(scanner.next()).unwrap(), None);

        let r = scanner.take_scanned_range();
        assert_eq!(&r.lower_inclusive, b"");
        assert_eq!(&r.upper_exclusive, b"");

        // Empty interval range
        let ranges = vec![IntervalRange::from(("x", "xb")).into()];
        let mut scanner = RangesScanner::<_, ApiV1>::new(RangesScannerOptions {
            storage: storage.clone(),
            ranges,
            scan_backward_in_range: true,
            is_key_only: false,
            is_scanned_range_aware: true,
            load_commit_ts: false,
        });

        assert_eq!(block_on(scanner.next()).unwrap(), None);

        let r = scanner.take_scanned_range();
        assert_eq!(&r.lower_inclusive, b"x");
        assert_eq!(&r.upper_exclusive, b"xb");

        // Empty point range
        let ranges = vec![PointRange::from("x").into()];
        let mut scanner = RangesScanner::<_, ApiV1>::new(RangesScannerOptions {
            storage: storage.clone(),
            ranges,
            scan_backward_in_range: true,
            is_key_only: false,
            is_scanned_range_aware: true,
            load_commit_ts: false,
        });

        assert_eq!(block_on(scanner.next()).unwrap(), None);

        let r = scanner.take_scanned_range();
        assert_eq!(&r.lower_inclusive, b"x");
        assert_eq!(&r.upper_exclusive, b"x\0");

        // Filled interval range
        let ranges = vec![IntervalRange::from(("foo", "foo_8")).into()];
        let mut scanner = RangesScanner::<_, ApiV1>::new(RangesScannerOptions {
            storage: storage.clone(),
            ranges,
            scan_backward_in_range: true,
            is_key_only: false,
            is_scanned_range_aware: true,
            load_commit_ts: false,
        });

        assert_eq!(&block_on(scanner.next()).unwrap().unwrap().key(), b"foo_3");
        assert_eq!(&block_on(scanner.next()).unwrap().unwrap().key(), b"foo_2");

        let r = scanner.take_scanned_range();
        assert_eq!(&r.lower_inclusive, b"foo_2");
        assert_eq!(&r.upper_exclusive, b"foo_8");

        assert_eq!(&block_on(scanner.next()).unwrap().unwrap().key(), b"foo");

        let r = scanner.take_scanned_range();
        assert_eq!(&r.lower_inclusive, b"foo");
        assert_eq!(&r.upper_exclusive, b"foo_2");

        assert_eq!(block_on(scanner.next()).unwrap(), None);

        let r = scanner.take_scanned_range();
        assert_eq!(&r.lower_inclusive, b"foo");
        assert_eq!(&r.upper_exclusive, b"foo");

        // Multiple ranges
        let ranges = vec![
            IntervalRange::from(("bar_4", "box")).into(),
            PointRange::from("bar_3").into(),
            PointRange::from("bar_2").into(),
            IntervalRange::from(("bar", "bar_")).into(),
            IntervalRange::from(("foo_5", "foo_50")).into(),
            IntervalRange::from(("foo", "foo_3")).into(),
        ];
        let mut scanner = RangesScanner::<_, ApiV1>::new(RangesScannerOptions {
            storage,
            ranges,
            scan_backward_in_range: true,
            is_key_only: false,
            is_scanned_range_aware: true,
            load_commit_ts: false,
        });

        assert_eq!(&block_on(scanner.next()).unwrap().unwrap().key(), b"bar_2");

        let r = scanner.take_scanned_range();
        assert_eq!(&r.lower_inclusive, b"bar_2");
        assert_eq!(&r.upper_exclusive, b"box");

        assert_eq!(&block_on(scanner.next()).unwrap().unwrap().key(), b"bar");

        let r = scanner.take_scanned_range();
        assert_eq!(&r.lower_inclusive, b"bar");
        assert_eq!(&r.upper_exclusive, b"bar_2");

        assert_eq!(&block_on(scanner.next()).unwrap().unwrap().key(), b"foo_2");
        assert_eq!(&block_on(scanner.next()).unwrap().unwrap().key(), b"foo");

        let r = scanner.take_scanned_range();
        assert_eq!(&r.lower_inclusive, b"foo");
        assert_eq!(&r.upper_exclusive, b"bar");

        assert_eq!(block_on(scanner.next()).unwrap(), None);

        let r = scanner.take_scanned_range();
        assert_eq!(&r.lower_inclusive, b"foo");
        assert_eq!(&r.upper_exclusive, b"foo");
    }

    #[test]
    fn test_scanned_range_forward2() {
        let storage = create_storage();
        // Filled interval range
        let ranges = vec![IntervalRange::from(("foo", "foo_8")).into()];
        let mut scanner = RangesScanner::<_, ApiV1>::new(RangesScannerOptions {
            storage: storage.clone(),
            ranges,
            scan_backward_in_range: false,
            is_key_only: false,
            is_scanned_range_aware: true,
            load_commit_ts: false,
        });

        // Only lower_inclusive is updated.
        assert_eq!(
            &block_on(scanner.next_opt(false)).unwrap().unwrap().key(),
            b"foo"
        );
        assert_eq!(&scanner.working_range_begin_key, b"foo");
        assert_eq!(&scanner.working_range_end_key, b"");

        // Upper_exclusive is updated.
        assert_eq!(
            &block_on(scanner.next_opt(true)).unwrap().unwrap().key(),
            b"foo_2"
        );
        assert_eq!(&scanner.working_range_begin_key, b"foo");
        assert_eq!(&scanner.working_range_end_key, b"foo_2\0");

        // Upper_exclusive is not updated.
        assert_eq!(
            &block_on(scanner.next_opt(false)).unwrap().unwrap().key(),
            b"foo_3"
        );
        assert_eq!(&scanner.working_range_begin_key, b"foo");
        assert_eq!(&scanner.working_range_end_key, b"foo_2\0");

        // Drained.
        assert_eq!(block_on(scanner.next_opt(false)).unwrap(), None);
        assert_eq!(&scanner.working_range_begin_key, b"foo");
        assert_eq!(&scanner.working_range_end_key, b"foo_8");

        let r = scanner.take_scanned_range();
        assert_eq!(&r.lower_inclusive, b"foo");
        assert_eq!(&r.upper_exclusive, b"foo_8");

        // Multiple ranges
        // TODO: caller should not pass in unordered ranges otherwise scanned ranges
        // would be unsound.
        let ranges = vec![
            IntervalRange::from(("foo", "foo_3")).into(),
            IntervalRange::from(("foo_5", "foo_50")).into(),
            IntervalRange::from(("bar", "bar_")).into(),
            PointRange::from("bar_2").into(),
            PointRange::from("bar_3").into(),
            IntervalRange::from(("bar_4", "box")).into(),
        ];
        let mut scanner = RangesScanner::<_, ApiV1>::new(RangesScannerOptions {
            storage,
            ranges,
            scan_backward_in_range: false,
            is_key_only: false,
            is_scanned_range_aware: true,
            load_commit_ts: false,
        });

        // Only lower_inclusive is updated.
        assert_eq!(
            &block_on(scanner.next_opt(false)).unwrap().unwrap().key(),
            b"foo"
        );
        assert_eq!(&scanner.working_range_begin_key, b"foo");
        assert_eq!(&scanner.working_range_end_key, b"");

        // Upper_exclusive is updated. Updated by scanned row.
        assert_eq!(
            &block_on(scanner.next_opt(true)).unwrap().unwrap().key(),
            b"foo_2"
        );
        assert_eq!(&scanner.working_range_begin_key, b"foo");
        assert_eq!(&scanner.working_range_end_key, b"foo_2\0");

        // Upper_exclusive is not updated.
        assert_eq!(
            &block_on(scanner.next_opt(false)).unwrap().unwrap().key(),
            b"bar"
        );
        assert_eq!(&scanner.working_range_begin_key, b"foo");
        assert_eq!(&scanner.working_range_end_key, b"foo_2\0");

        // Upper_exclusive is not updated.
        assert_eq!(
            &block_on(scanner.next_opt(false)).unwrap().unwrap().key(),
            b"bar_2"
        );
        assert_eq!(&scanner.working_range_begin_key, b"foo");
        assert_eq!(&scanner.working_range_end_key, b"foo_2\0");

        // Drain.
        assert_eq!(block_on(scanner.next_opt(false)).unwrap(), None);
        assert_eq!(&scanner.working_range_begin_key, b"foo");
        assert_eq!(&scanner.working_range_end_key, b"box");

        let r = scanner.take_scanned_range();
        assert_eq!(&r.lower_inclusive, b"foo");
        assert_eq!(&r.upper_exclusive, b"box");
    }

    #[test]
    fn test_scanned_range_backward2() {
        let storage = create_storage();
        // Filled interval range
        let ranges = vec![IntervalRange::from(("foo", "foo_8")).into()];
        let mut scanner = RangesScanner::<_, ApiV1>::new(RangesScannerOptions {
            storage: storage.clone(),
            ranges,
            scan_backward_in_range: true,
            is_key_only: false,
            is_scanned_range_aware: true,
            load_commit_ts: false,
        });

        // Only lower_inclusive is updated.
        assert_eq!(
            &block_on(scanner.next_opt(false)).unwrap().unwrap().key(),
            b"foo_3"
        );
        assert_eq!(&scanner.working_range_begin_key, b"foo_8");
        assert_eq!(&scanner.working_range_end_key, b"");

        // Upper_exclusive is updated.
        assert_eq!(
            &block_on(scanner.next_opt(true)).unwrap().unwrap().key(),
            b"foo_2"
        );
        assert_eq!(&scanner.working_range_begin_key, b"foo_8");
        assert_eq!(&scanner.working_range_end_key, b"foo_2");

        // Upper_exclusive is not updated.
        assert_eq!(
            &block_on(scanner.next_opt(false)).unwrap().unwrap().key(),
            b"foo"
        );
        assert_eq!(&scanner.working_range_begin_key, b"foo_8");
        assert_eq!(&scanner.working_range_end_key, b"foo_2");

        // Drained.
        assert_eq!(block_on(scanner.next_opt(false)).unwrap(), None);
        assert_eq!(&scanner.working_range_begin_key, b"foo_8");
        assert_eq!(&scanner.working_range_end_key, b"foo");

        let r = scanner.take_scanned_range();
        assert_eq!(&r.lower_inclusive, b"foo");
        assert_eq!(&r.upper_exclusive, b"foo_8");

        // Multiple ranges
        let ranges = vec![
            IntervalRange::from(("bar_4", "box")).into(),
            PointRange::from("bar_3").into(),
            PointRange::from("bar_2").into(),
            IntervalRange::from(("bar", "bar_")).into(),
            IntervalRange::from(("foo_5", "foo_50")).into(),
            IntervalRange::from(("foo", "foo_3")).into(),
        ];
        let mut scanner = RangesScanner::<_, ApiV1>::new(RangesScannerOptions {
            storage,
            ranges,
            scan_backward_in_range: true,
            is_key_only: false,
            is_scanned_range_aware: true,
            load_commit_ts: false,
        });

        // Lower_inclusive is updated. Upper_exclusive is not update.
        assert_eq!(
            &block_on(scanner.next_opt(false)).unwrap().unwrap().key(),
            b"bar_2"
        );
        assert_eq!(&scanner.working_range_begin_key, b"box");
        assert_eq!(&scanner.working_range_end_key, b"");

        // Upper_exclusive is updated. Updated by scanned row.
        assert_eq!(
            &block_on(scanner.next_opt(true)).unwrap().unwrap().key(),
            b"bar"
        );
        assert_eq!(&scanner.working_range_begin_key, b"box");
        assert_eq!(&scanner.working_range_end_key, b"bar");

        // Upper_exclusive is not update.
        assert_eq!(
            &block_on(scanner.next_opt(false)).unwrap().unwrap().key(),
            b"foo_2"
        );
        assert_eq!(&scanner.working_range_begin_key, b"box");
        assert_eq!(&scanner.working_range_end_key, b"bar");

        // Upper_exclusive is not update.
        assert_eq!(
            &block_on(scanner.next_opt(false)).unwrap().unwrap().key(),
            b"foo"
        );
        assert_eq!(&scanner.working_range_begin_key, b"box");
        assert_eq!(&scanner.working_range_end_key, b"bar");

        // Drain.
        assert_eq!(block_on(scanner.next_opt(false)).unwrap(), None);
        assert_eq!(&scanner.working_range_begin_key, b"box");
        assert_eq!(&scanner.working_range_end_key, b"foo");

        let r = scanner.take_scanned_range();
        assert_eq!(&r.lower_inclusive, b"foo");
        assert_eq!(&r.upper_exclusive, b"box");
    }
}
