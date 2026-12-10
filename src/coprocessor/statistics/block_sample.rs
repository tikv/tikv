// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Feeds a full-sampling ANALYZE with rows sampled from data blocks instead
//! of a full scan.
//!
//! When a request sets `ndv_rate < 1` and block sampling is on, the write CF
//! blocks are read with probability `1 / spacing`, where `spacing` is
//! `1 / ndv_rate` rounded down, and only the visible rows of the read blocks
//! are analyzed. Each visible row is analyzed with probability
//! `1 / spacing`, as with row sampling at that rate, but the blocks that are
//! not selected are not read.

use std::mem;

use kvproto::coprocessor::KeyRange;
use tidb_query_common::storage::{
    IntervalRange, OwnedKvPairEntry, PointRange, Result as QeResult, Storage,
};
use tikv_alloc::trace::TraceEvent;
use txn_types::Key;

use crate::{
    coprocessor::{MEMTRACE_ANALYZE, Result, dag::TikvStorage},
    storage::{Snapshot, SnapshotStore, Statistics, kv::kv_processed_size},
};

/// The visible rows of the sampled blocks of each request range, served as
/// if scanned. The rows stay in memory until the request ends.
pub(crate) struct SampledRows {
    /// Each visible row was sampled with probability `1 / spacing`.
    pub(crate) spacing: u64,
    /// The encoded keys and the values of the rows of each range.
    ranges: std::vec::IntoIter<Vec<(Vec<u8>, Vec<u8>)>>,
    range: std::vec::IntoIter<(Vec<u8>, Vec<u8>)>,
    scanned_bytes: usize,
    /// The bytes that this sample reports to `MEMTRACE_ANALYZE`.
    memory: usize,
}

/// Samples the rows of `ranges` from the write CF blocks with a probability
/// of about `ndv_rate`, and adds the reads to `statistics`. Returns `None` if
/// the rate is too high for block sampling to pay off, or if the store
/// cannot sample.
pub(crate) fn sample_blocks<S: Snapshot>(
    storage: &TikvStorage<SnapshotStore<S>>,
    ranges: &[KeyRange],
    ndv_rate: f64,
    statistics: &mut Statistics,
) -> Result<Option<SampledRows>> {
    // Round the spacing down, so that the blocks read are never fewer than
    // `ndv_rate` asks for. A rate below 1 / u64::MAX saturates the spacing at
    // u64::MAX.
    let spacing = (1.0 / ndv_rate).floor() as u64;
    // A spacing of 1 reads every block, probes every row and keeps the whole
    // region in memory, which costs more than the scan.
    if spacing < 2 {
        return Ok(None);
    }
    let seed = rand::random();
    let mut range_rows = Vec::with_capacity(ranges.len());
    let mut memory = 0;
    for range in ranges {
        let mut rows = Vec::new();
        let sampled = storage.store().sample_mvcc_rows(
            &Key::from_raw(range.get_start()),
            &Key::from_raw(range.get_end()),
            spacing,
            seed,
            statistics,
            &mut |key, value, _| {
                memory += key.len() + value.len() + mem::size_of::<(Vec<u8>, Vec<u8>)>();
                rows.push((key.to_vec(), value));
            },
        )?;
        if !sampled {
            return Ok(None);
        }
        range_rows.push(rows);
    }
    MEMTRACE_ANALYZE.trace(TraceEvent::Add(memory));
    Ok(Some(SampledRows {
        spacing,
        ranges: range_rows.into_iter(),
        range: Vec::new().into_iter(),
        scanned_bytes: 0,
        memory,
    }))
}

impl SampledRows {
    /// Moves to the rows of the next request range. The table scan visits
    /// the ranges in order.
    fn next_range(&mut self) {
        self.range = self.ranges.next().unwrap_or_default().into_iter();
    }

    fn next_entry(&mut self) -> Result<Option<OwnedKvPairEntry>> {
        let Some((key, value)) = self.range.next() else {
            return Ok(None);
        };
        self.scanned_bytes += kv_processed_size(key.len(), value.len());
        match Key::from_encoded(key).into_raw() {
            Ok(key) => Ok(Some(OwnedKvPairEntry {
                key,
                value,
                commit_ts: None,
            })),
            Err(e) => Err(box_err!("decode sampled key: {:?}", e)),
        }
    }
}

impl Drop for SampledRows {
    fn drop(&mut self) {
        MEMTRACE_ANALYZE.trace(TraceEvent::Sub(self.memory));
    }
}

/// The storage of a sampling ANALYZE: a normal scan, or sampled block rows.
pub(crate) enum AnalyzeStorage<S: Snapshot> {
    Scan(TikvStorage<SnapshotStore<S>>),
    Sampled(SampledRows),
}

impl<S: Snapshot> Storage for AnalyzeStorage<S> {
    type Statistics = Statistics;

    fn begin_scan(
        &mut self,
        is_backward_scan: bool,
        is_key_only: bool,
        load_commit_ts: bool,
        range: IntervalRange,
    ) -> QeResult<()> {
        match self {
            AnalyzeStorage::Scan(s) => {
                s.begin_scan(is_backward_scan, is_key_only, load_commit_ts, range)
            }
            AnalyzeStorage::Sampled(r) => {
                r.next_range();
                Ok(())
            }
        }
    }

    fn scan_next_entry(&mut self) -> QeResult<Option<OwnedKvPairEntry>> {
        match self {
            AnalyzeStorage::Scan(s) => s.scan_next_entry(),
            AnalyzeStorage::Sampled(r) => Ok(r.next_entry()?),
        }
    }

    fn get_entry(
        &mut self,
        is_key_only: bool,
        load_commit_ts: bool,
        range: PointRange,
    ) -> QeResult<Option<OwnedKvPairEntry>> {
        match self {
            AnalyzeStorage::Scan(s) => s.get_entry(is_key_only, load_commit_ts, range),
            AnalyzeStorage::Sampled(r) => {
                r.next_range();
                Ok(r.next_entry()?)
            }
        }
    }

    fn met_uncacheable_data(&self) -> Option<bool> {
        match self {
            AnalyzeStorage::Scan(s) => s.met_uncacheable_data(),
            AnalyzeStorage::Sampled(_) => None,
        }
    }

    // The reads of a sample are in the statistics of `sample_blocks`.
    fn collect_statistics(&mut self, dest: &mut Statistics) {
        if let AnalyzeStorage::Scan(s) = self {
            s.collect_statistics(dest)
        }
    }

    fn scanned_bytes(&self) -> usize {
        match self {
            AnalyzeStorage::Scan(s) => s.scanned_bytes(),
            AnalyzeStorage::Sampled(r) => r.scanned_bytes,
        }
    }
}
