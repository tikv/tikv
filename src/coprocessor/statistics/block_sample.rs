// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Feeds a full-sampling ANALYZE with rows sampled from data blocks instead
//! of a full scan.
//!
//! When a request sets `ndv_rate < 1` and block sampling is on, the write CF
//! blocks are read with probability `1 / spacing`, where `spacing` is
//! `1 / ndv_rate` rounded down, or less for dense blocks, see
//! `max_stratum_rows`. Only the visible rows of the read blocks are analyzed.
//! Each visible row is analyzed with probability `1 / spacing`, as with row
//! sampling at that rate, but the blocks that are not selected are not read.
//! A histogram sampled at a rate keeps a fixed number of rows of each block,
//! see `systematic_flags`.

use std::mem;

use collections::HashMap;
use kvproto::coprocessor::KeyRange;
use rand::Rng;
use tidb_query_common::storage::{
    IntervalRange, OwnedKvPairEntry, PointRange, Result as QeResult, Storage,
};
use tikv_alloc::trace::TraceEvent;
use tipb::AnalyzeColumnsReq;
use txn_types::Key;

use crate::{
    coprocessor::{MEMTRACE_ANALYZE, Result, dag::TikvStorage},
    storage::{Snapshot, SnapshotStore, Statistics, kv::kv_processed_size},
};

/// A visible row of a sampled block.
struct SampledRow {
    /// The encoded key.
    key: Vec<u8>,
    value: Vec<u8>,
    /// The block of the row, numbered over all ranges of the request. Each
    /// memtable row is a block of its own.
    block: u32,
}

/// The visible rows of the sampled blocks of each request range, served as
/// if scanned. The rows stay in memory until the request ends.
pub(crate) struct SampledRows {
    /// Each visible row was sampled with probability `1 / spacing`.
    pub(crate) spacing: u64,
    /// The rows of each range.
    ranges: std::vec::IntoIter<Vec<SampledRow>>,
    range: std::vec::IntoIter<SampledRow>,
    scanned_bytes: usize,
    /// The bytes that this sample reports to `MEMTRACE_ANALYZE`.
    memory: usize,
}

/// Samples the rows of `ranges` from the write CF blocks with a probability
/// of at least `ndv_rate`, so that a stratum of `spacing` blocks holds at most
/// `max_stratum_rows` rows, and adds the reads to `statistics`. Returns
/// `None` if the rate is too high for block sampling to pay off, or if the
/// store cannot sample.
pub(crate) fn sample_blocks<S: Snapshot>(
    storage: &TikvStorage<SnapshotStore<S>>,
    ranges: &[KeyRange],
    ndv_rate: f64,
    max_stratum_rows: Option<f64>,
    statistics: &mut Statistics,
) -> Result<Option<SampledRows>> {
    // Round the spacing down, so that the blocks read are never fewer than
    // `ndv_rate` asks for. A rate below 1 / u64::MAX saturates the spacing at
    // u64::MAX.
    let mut spacing = (1.0 / ndv_rate).floor() as u64;
    if let Some(max_rows) = max_stratum_rows {
        let mut rows_per_block = 0.0_f64;
        for range in ranges {
            let start = Key::from_raw(range.get_start());
            let end = Key::from_raw(range.get_end());
            let rows = storage.store().write_cf_rows_per_block(&start, &end)?;
            rows_per_block = rows_per_block.max(rows);
        }
        spacing = stratum_size(spacing, max_rows, rows_per_block);
    }
    // A spacing of 1 reads every block, probes every row and keeps the whole
    // region in memory, which costs more than the scan.
    if spacing < 2 {
        return Ok(None);
    }
    let seed = rand::random();
    let mut range_rows = Vec::with_capacity(ranges.len());
    let mut memory = 0;
    // A block on the edge of two ranges is read once for each range. Its id
    // is the same in both reads, so its rows keep one number.
    let mut numbers: HashMap<Vec<u8>, u32> = HashMap::default();
    let mut next_block = 0;
    for range in ranges {
        let mut rows = Vec::new();
        let sampled = storage.store().sample_mvcc_rows(
            &Key::from_raw(range.get_start()),
            &Key::from_raw(range.get_end()),
            spacing,
            seed,
            statistics,
            &mut |key, value, id| {
                let block = match id.and_then(|id| numbers.get(id).copied()) {
                    Some(block) => block,
                    None => {
                        let block = next_block;
                        next_block += 1;
                        // A memtable row has no id, so it is a block of its
                        // own.
                        if let Some(id) = id {
                            numbers.insert(id.to_vec(), block);
                        }
                        block
                    }
                };
                memory += key.len() + value.len() + mem::size_of::<SampledRow>();
                rows.push(SampledRow {
                    key: key.to_vec(),
                    value,
                    block,
                });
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

/// Returns the most rows that a stratum of a block sample may hold for the
/// histogram of `req`, or `None` if `req` samples no histogram at a rate.
///
/// A sampled block of `n` rows keeps `sample_rate * spacing * n` histogram
/// rows on average, see `systematic_flags`. When values follow the key order,
/// the rows of one block are alike, and TiDB takes two samples of one value
/// for a frequent value: a TopN value, or repeats of a bucket bound. A scan
/// keeps each row by a coin of its own, so two samples from one block are as
/// rare as from any two rows. A block keeps at most one row when
/// `sample_rate * spacing * n <= 1`, that is when a stratum holds at most
/// `1 / sample_rate` rows. The engine knows only the average rows per block
/// of an SST file, and its blocks are denser where its rows are shorter, so
/// the bound is half of that: blocks up to twice as dense as their file still
/// keep one row at most.
pub(crate) fn max_stratum_rows(req: &AnalyzeColumnsReq) -> Option<f64> {
    let rate = req.get_sample_rate();
    (req.get_sample_size() == 0 && rate > 0.0).then(|| 0.5 / rate)
}

/// Returns the largest spacing up to `max_spacing` whose strata hold at most
/// `max_rows` rows, in files of `rows_per_block` rows per block, but at least
/// 1.
fn stratum_size(max_spacing: u64, max_rows: f64, rows_per_block: f64) -> u64 {
    if rows_per_block <= 0.0 {
        return max_spacing;
    }
    // `as` saturates, and takes NaN to 0.
    ((max_rows / rows_per_block) as u64).clamp(1, max_spacing.max(1))
}

impl SampledRows {
    /// Moves to the rows of the next request range. The table scan visits
    /// the ranges in order.
    fn next_range(&mut self) {
        self.range = self.ranges.next().unwrap_or_default().into_iter();
    }

    fn next_entry(&mut self) -> Result<Option<OwnedKvPairEntry>> {
        let Some(SampledRow { key, value, .. }) = self.range.next() else {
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

impl<S: Snapshot> AnalyzeStorage<S> {
    /// Returns one flag per row of a block sample, in the order in which the
    /// rows are served: whether the histogram keeps the row, which happens
    /// with probability `rate`. Returns `None` for a scan. It must be called
    /// before the first row is served.
    pub(crate) fn histogram_flags(&self, rate: f64) -> Option<Vec<bool>> {
        match self {
            AnalyzeStorage::Scan(_) => None,
            AnalyzeStorage::Sampled(r) => {
                let groups = r.ranges.as_slice();
                Some(systematic_flags(groups, rate, &mut rand::thread_rng()))
            }
        }
    }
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
                // A point range is `[key, prefix_next(key))`. The table scan
                // takes one only for an int handle, whose record keys have one
                // length, so the group holds no row but the row of `key`.
                // `histogram_flags` depends on it, because a row that is not
                // served would shift the flags of the rows after it.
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

/// Returns one flag per row of `groups`, in serve order: the groups in order,
/// and the rows of each group in order. A flag says whether the histogram
/// keeps the row, which happens with probability `rate`.
///
/// Rows of one data block are often alike, because values follow the key
/// order. With a coin per row, a block of `n` rows of one value gives
/// Binomial(n, rate) samples of that value. Then a value that fills about one
/// block can get several samples, and TiDB takes it for a TopN value or
/// counts it as repeats of a bucket bound.
///
/// So a block keeps a fixed number of rows `m`: `floor(rate * n)`, plus one
/// with probability `fract(rate * n)`. The kept rows are at the positions
/// `floor((u + i) * n / m)` of the block for `i` in `0..m`, with one random
/// `u` in `[0, 1)`. Then `E[m] = rate * n`, and each position is kept with
/// probability `m / n`, so each row is kept with probability `rate`. The
/// count of a block varies by at most one, and a block keeps at most one row
/// when `rate * n <= 1`.
fn systematic_flags(groups: &[Vec<SampledRow>], rate: f64, rng: &mut impl Rng) -> Vec<bool> {
    // The serve position of each row, grouped by block. The rows of a block
    // stay in serve order.
    let mut rows: Vec<(u32, usize)> = groups
        .iter()
        .flatten()
        .enumerate()
        .map(|(pos, row)| (row.block, pos))
        .collect();
    rows.sort_unstable();
    let mut flags = vec![false; rows.len()];
    for block in rows.chunk_by(|a, b| a.0 == b.0) {
        let n = block.len();
        let expected = rate * n as f64;
        let extra = rng.gen_range(0.0, 1.0) < expected.fract();
        let m = (expected as usize + extra as usize).min(n);
        if m == 0 {
            continue;
        }
        let u = rng.gen_range(0.0, 1.0);
        for i in 0..m {
            // Rounding can give `n` when `u` is close to 1.
            let pos = ((u + i as f64) * n as f64 / m as f64) as usize;
            flags[block[pos.min(n - 1)].1] = true;
        }
    }
    flags
}

#[cfg(test)]
mod tests {
    use rand::{SeedableRng, rngs::StdRng};

    use super::*;

    /// A row of block `block`. The flags depend on the block only.
    fn row_of(block: u32) -> SampledRow {
        SampledRow {
            key: vec![],
            value: vec![],
            block,
        }
    }

    /// One group with blocks of `sizes` rows, one block after the other.
    fn blocks(sizes: &[usize]) -> Vec<Vec<SampledRow>> {
        let rows: Vec<SampledRow> = sizes
            .iter()
            .enumerate()
            .flat_map(|(block, &n)| (0..n).map(move |_| row_of(block as u32)))
            .collect();
        vec![rows]
    }

    #[test]
    fn test_systematic_flags_keep_a_fixed_count_per_block() {
        let sizes = [1, 2, 7, 30, 682];
        let groups = blocks(&sizes);
        let mut rng = StdRng::seed_from_u64(1);
        for rate in [0.001, 0.05, 0.1, 0.25, 0.5, 0.9, 1.0] {
            for _ in 0..100 {
                let mut flags = systematic_flags(&groups, rate, &mut rng).into_iter();
                for &n in &sizes {
                    let kept = flags.by_ref().take(n).filter(|&keep| keep).count();
                    let expected = rate * n as f64;
                    // A coin per row could keep several rows of a block
                    // that should give one row or none.
                    if expected <= 1.0 {
                        assert!(kept <= 1, "{:?}", (rate, n, kept));
                    }
                    let (low, high) = (expected.floor() as usize, expected.ceil() as usize);
                    assert!((low..=high).contains(&kept), "{:?}", (rate, n, kept));
                }
                assert!(flags.next().is_none());
            }
        }
    }

    #[test]
    fn test_systematic_flags_keep_each_row_at_the_rate() {
        // The rate times the size of the 7-row block crosses 1.
        let sizes = [1, 7, 682];
        let groups = blocks(&sizes);
        let mut rng = StdRng::seed_from_u64(2);
        let trials = 20_000;
        for rate in [0.05, 0.2, 0.5] {
            let mut kept = vec![0; groups[0].len()];
            for _ in 0..trials {
                let flags = systematic_flags(&groups, rate, &mut rng);
                for (count, keep) in kept.iter_mut().zip(flags) {
                    *count += keep as usize;
                }
            }
            // The count of each row is Binomial(trials, rate). Six standard
            // deviations keep all 2070 checks of the fixed seed far from a
            // false failure.
            let bound = 6.0 * (rate * (1.0 - rate) / trials as f64).sqrt();
            for (row, &count) in kept.iter().enumerate() {
                let freq = count as f64 / trials as f64;
                assert!((freq - rate).abs() < bound, "{:?}", (rate, row, freq));
            }
        }
    }

    #[test]
    fn test_stratum_size() {
        // 1e9 rows of 683 rows per block at the sample rate 1.1e-4: half of
        // the 1 / 1.1e-4 rows that a stratum may hold is 6.66 blocks.
        assert_eq!(stratum_size(20, 0.5 / 1.1e-4, 683.0), 6);
        // Never above the spacing of the NDV rate, and at least 1.
        assert_eq!(stratum_size(20, 0.5 / 1.1e-6, 683.0), 20);
        assert_eq!(stratum_size(20, 0.5 / 1.1e-3, 683.0), 1);
        // A range without files keeps its spacing.
        assert_eq!(stratum_size(20, 100.0, 0.0), 20);
    }

    #[test]
    fn test_max_stratum_rows() {
        let mut req = AnalyzeColumnsReq::default();
        req.set_sample_size(10_000);
        // The histogram of a reservoir sample has no rate.
        assert_eq!(max_stratum_rows(&req), None);
        req.set_sample_size(0);
        req.set_sample_rate(1.1e-4);
        assert_eq!(max_stratum_rows(&req), Some(0.5 / 1.1e-4));
    }

    #[test]
    fn test_systematic_flags_follow_serve_order() {
        // Block 0 spans the two ranges, and block 1 is served between its
        // two parts.
        let groups = vec![
            vec![row_of(0), row_of(0), row_of(1), row_of(1)],
            vec![row_of(0), row_of(0)],
        ];
        let mut rng = StdRng::seed_from_u64(3);
        for _ in 0..100 {
            let flags = systematic_flags(&groups, 0.5, &mut rng);
            // Block 0 keeps every other row of its four, over both ranges.
            // Two blocks of two rows would keep one row of each part.
            let block0 = [flags[0], flags[1], flags[4], flags[5]];
            assert!(
                block0 == [true, false, true, false] || block0 == [false, true, false, true],
                "{:?}",
                flags
            );
            assert_ne!(flags[2], flags[3], "{:?}", flags);
        }
    }
}
