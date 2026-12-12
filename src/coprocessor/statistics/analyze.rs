// Copyright 2017 TiKV Project Authors. Licensed under Apache-2.0.

use std::{any::Any, cmp::Reverse, collections::BinaryHeap, hash::Hasher, mem, sync::Arc};

use api_version::KvFormat;
use kvproto::coprocessor::KeyRange;
use mur3::Hasher128;
use protobuf::Message;
use rand::{Rng, rngs::StdRng};
use tidb_query_datatype::{
    FieldTypeAccessor,
    codec::{
        datum::{DURATION_FLAG, Datum, DatumDecoder, INT_FLAG, NIL_FLAG, UINT_FLAG, encode_value},
        table,
    },
    def::Collation,
    expr::{EvalConfig, EvalContext},
};
use tidb_query_executors::{BatchTableScanExecutor, interface::BatchExecutor};
use tidb_query_expr::BATCH_MAX_SIZE;
use tikv_alloc::trace::TraceEvent;
use tikv_util::{
    metrics::{NON_TXN_COMMAND_THROTTLE_TIME_COUNTER_VEC_STATIC, ThrottleType},
    quota_limiter::{QuotaLimiter, Sample},
};
use tipb::{self, AnalyzeColumnsReq};

use super::{
    block_sample::{AnalyzeStorage, max_stratum_rows, sample_blocks},
    cmsketch::CmSketch,
    fmsketch::FmSketch,
    histogram::Histogram,
};
use crate::{
    coprocessor::{MEMTRACE_ANALYZE, dag::TikvStorage, metrics, *},
    storage::{Snapshot, SnapshotStore, Statistics},
};

pub(crate) struct RowSampleBuilder<S: Snapshot, F: KvFormat> {
    pub(crate) data: BatchTableScanExecutor<AnalyzeStorage<S>, F>,
    /// Set if the rows come from a block sample, which read each visible row
    /// with probability `1 / spacing`.
    block_spacing: Option<u64>,
    /// Accumulated storage statistics for this request. Filled per batch so
    /// that collect_scan_statistics can report request-scoped stats (see
    /// merge_storage_stats_into).
    accumulated_storage_stats: Statistics,

    max_sample_size: usize,
    max_fm_sketch_size: usize,
    histogram_rate: f64,
    /// Set for a block sample, see `AnalyzeStorage::histogram_flags`.
    histogram_flags: Option<Vec<bool>>,
    ndv_rate: Option<f64>,
    columns_info: Vec<tipb::ColumnInfo>,
    column_groups: Vec<tipb::AnalyzeColumnGroup>,
    quota_limiter: Arc<QuotaLimiter>,
    #[allow(dead_code)] // kept for future use (e.g. priority or reporting)
    is_auto_analyze: bool,
}

impl<S: Snapshot, F: KvFormat> RowSampleBuilder<S, F> {
    pub(crate) async fn new(
        mut req: AnalyzeColumnsReq,
        storage: TikvStorage<SnapshotStore<S>>,
        ranges: Vec<KeyRange>,
        quota_limiter: Arc<QuotaLimiter>,
        is_auto_analyze: bool,
        enable_block_sampling: bool,
    ) -> Result<Self> {
        let columns_info: Vec<_> = req.take_columns_info().into();
        if columns_info.is_empty() {
            return Err(box_err!("empty columns_info"));
        }
        let common_handle_ids = req.take_primary_column_ids();
        // TiDB sends a rate in (0, 1].
        debug_assert!(
            !req.has_ndv_rate() || (req.get_ndv_rate() > 0.0 && req.get_ndv_rate() <= 1.0)
        );
        // A rate of 1 selects every row, so it is the same as no rate.
        let ndv_rate = if req.has_ndv_rate() && req.get_ndv_rate() < 1.0 {
            Some(req.get_ndv_rate())
        } else {
            None
        };
        let mut accumulated_storage_stats = Statistics::default();
        // A request with a sample size (`WITH n SAMPLES`) is scanned. Its
        // reservoir keeps each row that it reads at `n * spacing / rows`, so a
        // sampled block of `b` rows holds `n * spacing * b / rows` samples on
        // average. TiKV cannot lower the spacing for it, because it does not
        // know the rows of the table, so values that follow the key order
        // would give false TopN values, see `max_stratum_rows`.
        let sampled = match ndv_rate {
            Some(rate) if enable_block_sampling && req.get_sample_size() == 0 => {
                let mut sample = quota_limiter.new_sample(false);
                let sampled = {
                    let _guard = sample.observe_cpu();
                    let max_rows = max_stratum_rows(&req);
                    sample_blocks(
                        &storage,
                        &ranges,
                        rate,
                        max_rows,
                        &mut accumulated_storage_stats,
                    )?
                };
                sample.add_iops(report_storage_reads(&accumulated_storage_stats));
                sample.add_read_bytes(accumulated_storage_stats.processed_size);
                consume_quota(&quota_limiter, sample).await;
                sampled
            }
            _ => None,
        };
        // The rows of a block sample are already selected for NDV.
        let (storage, row_rate, block_spacing) = match sampled {
            Some(rows) => {
                let spacing = rows.spacing;
                (AnalyzeStorage::Sampled(rows), None, Some(spacing))
            }
            None => (AnalyzeStorage::Scan(storage), ndv_rate, None),
        };
        let ndv_rate = block_spacing.map(|s| 1.0 / s as f64).or(ndv_rate);
        // The histogram is sampled from the rows kept for NDV, so the total
        // chance of a row is the product of the two rates:
        //     ndv_rate * (sample_rate / ndv_rate) = sample_rate
        // TiDB sends `sample_rate <= ndv_rate`.
        let histogram_rate = req.get_sample_rate() / ndv_rate.unwrap_or(1.0);
        let max_sample_size = req.get_sample_size() as usize;
        // A block sample has no sample size, so its collector is the Bernoulli
        // one, see `new_collector`. The flags are drawn before the executor
        // takes the storage, while no row is served yet.
        let histogram_flags = storage.histogram_flags(histogram_rate);
        let mut table_scanner = BatchTableScanExecutor::new(
            storage,
            Arc::new(EvalConfig::default()),
            columns_info.clone(),
            ranges,
            common_handle_ids,
            false,
            false, // Streaming mode is not supported in Analyze request, always false here
            req.take_primary_prefix_column_ids(),
        )?;
        if let Some(rate) = row_rate {
            table_scanner.sample_rows(rate);
        }
        Ok(Self {
            data: table_scanner,
            block_spacing,
            accumulated_storage_stats,
            max_sample_size,
            max_fm_sketch_size: req.get_sketch_size() as usize,
            histogram_rate,
            histogram_flags,
            ndv_rate,
            columns_info,
            column_groups: req.take_column_groups().into(),
            quota_limiter,
            is_auto_analyze,
        })
    }

    fn new_collector(&mut self) -> Box<dyn RowSampleCollector> {
        let target_count = self.columns_info.len() + self.column_groups.len();
        let mut collector: Box<dyn RowSampleCollector> = if self.max_sample_size > 0 {
            Box::new(ReservoirRowSampleCollector::new(
                self.max_sample_size,
                self.max_fm_sketch_size,
                target_count,
            ))
        } else {
            let mut bernoulli = BernoulliRowSampleCollector::new(
                self.histogram_rate,
                self.max_fm_sketch_size,
                target_count,
            );
            bernoulli.keep_flags = self.histogram_flags.take().map(Vec::into_iter);
            Box::new(bernoulli)
        };
        if self.ndv_rate.is_some() {
            let base = collector.mut_base();
            for sketch in &mut base.fm_sketches {
                sketch.track_duplicates();
            }
            // `Some` makes the response a sampled one: it sends the count of
            // selected rows also when that count is 0.
            base.ndv_sample_count = Some(0);
        }
        collector
    }

    /// Merges accumulated storage statistics into `dest`. Used by the context
    /// so that collect_scan_statistics gets request-scoped stats (from the
    /// Scanner), consistent with other handlers (e.g. DAG / checksum).
    pub(crate) fn merge_storage_stats_into(&mut self, dest: &mut Statistics) {
        dest.add(&mem::take(&mut self.accumulated_storage_stats));
        // Collect potential trailing scanner stats that were generated after
        // the last per-batch collection.
        self.data.collect_storage_stats(dest);
    }

    pub(crate) async fn collect_column_stats(&mut self) -> Result<AnalyzeSamplingResult> {
        use tidb_query_datatype::{codec::collation::Collator, match_template_collator};

        let mut is_drained = false;
        let mut collector = self.new_collector();
        let mut ctx = EvalContext::default();
        while !is_drained {
            // Use background limiters for both manual and auto analyze so that iops_limiter
            // (and other background quotas) apply to manual analyze as well.
            let mut sample = self.quota_limiter.new_sample(false);
            let mut read_size: usize = 0;
            let scanned_rows_before = self.data.peek_scanned_rows_sum();
            let scanned_bytes_before = self.data.peek_scanned_bytes_sum();
            {
                let result = {
                    let (duration, res) = sample
                        .observe_cpu_async(self.data.next_batch(BATCH_MAX_SIZE))
                        .await;
                    sample.add_cpu_time(duration);
                    res
                };

                // Use request-scoped storage stats for IOPS (like collect_scan_statistics),
                // and count only RocksDB block reads as an approximation of disk IOPS.
                // PerfContext is thread-local; across an await other tasks can run on the same
                // thread and pollute it, so we use the Scanner's statistics instead.
                let mut batch_stats = Statistics::default();
                self.data.collect_storage_stats(&mut batch_stats);
                sample.add_iops(report_storage_reads(&batch_stats));
                self.accumulated_storage_stats.add(&batch_stats);

                metrics::ANALYZE_METRICS_STATIC
                    .get(metrics::AnalyzeMetricKind::next_batch_count)
                    .inc();
                let _guard = sample.observe_cpu();
                is_drained = result.is_drained?.stop();

                let base = collector.mut_base();
                // `peek_scanned_rows_sum` counts the visible rows that the
                // scanner has returned. Only `collect_exec_stats` resets this
                // counter. Thus the difference is the row count of this batch
                // only if no `collect_exec_stats` call on `self.data` occurs
                // between the two reads. Analyze makes no such call. If one is
                // added there, the count becomes wrong or the subtraction
                // underflows.
                base.count += (self.data.peek_scanned_rows_sum() - scanned_rows_before) as u64;
                if let Some(count) = &mut base.ndv_sample_count {
                    // A sampled batch has only the rows selected for NDV.
                    *count += result.logical_rows.len() as u64;
                }

                let columns_slice = result.physical_columns.as_slice();
                let mut column_vals: Vec<Vec<u8>> = vec![vec![]; self.columns_info.len()];
                let mut collation_key_vals: Vec<Vec<u8>> = vec![vec![]; self.columns_info.len()];
                for logical_row in &result.logical_rows {
                    for i in 0..self.columns_info.len() {
                        column_vals[i].clear();
                        collation_key_vals[i].clear();
                        columns_slice[i].encode(
                            *logical_row,
                            &self.columns_info[i],
                            &mut ctx,
                            &mut column_vals[i],
                        )?;
                        if self.columns_info[i].as_accessor().is_string_like() {
                            match_template_collator! {
                                TT, match self.columns_info[i].as_accessor().collation()? {
                                    Collation::TT => {
                                        let mut mut_val = &column_vals[i][..];
                                        let decoded_val = table::decode_col_value(&mut mut_val, &mut ctx, &self.columns_info[i])?;
                                        if decoded_val == Datum::Null {
                                            collation_key_vals[i].clone_from(&column_vals[i]);
                                        } else {
                                            // Only if the `decoded_val` is Datum::Null, `decoded_val` is a Ok(None).
                                            // So it is safe the unwrap the Ok value.
                                            TT::write_sort_key(&mut collation_key_vals[i], &decoded_val.as_string()?.unwrap())?;
                                        }
                                    }
                                }
                            };
                        }
                        read_size += column_vals[i].len();
                    }
                    collector.collect_column_group(
                        &column_vals,
                        &collation_key_vals,
                        &self.columns_info,
                        &self.column_groups,
                    );
                    collector.collect_column(&column_vals, &collation_key_vals, &self.columns_info);
                }
            }

            if self.block_spacing.is_some() {
                // The block sample charged its reads when it ran.
                read_size = 0;
            } else if self.ndv_rate.is_some() {
                // A skipped row fills no columns, but storage still reads it.
                read_size = self.data.peek_scanned_bytes_sum() - scanned_bytes_before;
            }
            sample.add_read_bytes(read_size);
            consume_quota(&self.quota_limiter, sample).await;
        }
        // Each collected row takes one flag. A flag left over means that a
        // sampled row was not collected, so the rows after it took the flags
        // of other rows.
        debug_assert!(
            (&*collector as &dyn Any)
                .downcast_ref::<BernoulliRowSampleCollector>()
                .and_then(|c| c.keep_flags.as_ref())
                .is_none_or(|flags| flags.as_slice().is_empty())
        );
        if let Some(spacing) = self.block_spacing {
            // The rows of a block sample are 1 / spacing of the visible rows
            // on average.
            let base = collector.mut_base();
            base.count = base.count.saturating_mul(spacing);
        }
        collector.mut_base().scale_to_count();
        for i in 0..self.column_groups.len() {
            let offsets = self.column_groups[i].get_column_offsets();
            if offsets.len() != 1 {
                continue;
            }
            // For the single-column group, its fm_sketch is the same as that of the
            // corresponding column. Hence, we don't maintain its fm_sketch in
            // collect_column_group. We just copy the corresponding column's fm_sketch after
            // iterating all rows. Also, we can directly copy total_size and null_count.
            let col_pos = offsets[0] as usize;
            let col_group_pos = self.columns_info.len() + i;
            collector.mut_base().fm_sketches[col_group_pos] =
                collector.mut_base().fm_sketches[col_pos].clone();
            collector.mut_base().null_count[col_group_pos] =
                collector.mut_base().null_count[col_pos];
            collector.mut_base().total_sizes[col_group_pos] =
                collector.mut_base().total_sizes[col_pos];
        }
        Ok(AnalyzeSamplingResult::new(collector))
    }
}

/// Reports the storage reads in `stats` to the ANALYZE metrics. Returns the
/// RocksDB block reads, which approximate the disk IOPS.
fn report_storage_reads(stats: &Statistics) -> usize {
    let iops =
        stats.data.block_read_count + stats.lock.block_read_count + stats.write.block_read_count;
    let total_ops =
        stats.data.total_op_count() + stats.lock.total_op_count() + stats.write.total_op_count();
    metrics::ANALYZE_METRICS_STATIC
        .get(metrics::AnalyzeMetricKind::read_iops)
        .inc_by(iops as u64);
    metrics::ANALYZE_METRICS_STATIC
        .get(metrics::AnalyzeMetricKind::read_total_op_count)
        .inc_by(total_ops as u64);
    if total_ops > 0 {
        metrics::ANALYZE_IOPS_PER_TOTAL_OP_HISTOGRAM.observe(iops as f64 / total_ops as f64);
    }
    iops
}

async fn consume_quota(quota_limiter: &QuotaLimiter, sample: Sample) {
    // Don't let analyze bandwidth limit the quota limiter, this is already
    // limited in rate limiter.
    // Use background limiters for both manual and auto analyze so that
    // iops_limiter applies to manual analyze as well.
    let quota_delay = quota_limiter.consume_sample(sample, false).await;
    if !quota_delay.is_zero() {
        NON_TXN_COMMAND_THROTTLE_TIME_COUNTER_VEC_STATIC
            .get(ThrottleType::analyze_full_sampling)
            .inc_by(quota_delay.as_micros() as u64);
    }
}

trait RowSampleCollector: Any + Send {
    fn mut_base(&mut self) -> &mut BaseRowSampleCollector;
    /// Merges another collector into this one. Both collectors are built from
    /// the same analyze request, so they always have the same concrete type
    /// and implementations may downcast `other` infallibly.
    fn merge_collector(&mut self, other: Box<dyn RowSampleCollector>);
    fn collect_column_group(
        &mut self,
        columns_val: &[Vec<u8>],
        collation_keys_val: &[Vec<u8>],
        columns_info: &[tipb::ColumnInfo],
        column_groups: &[tipb::AnalyzeColumnGroup],
    );
    fn collect_column(
        &mut self,
        columns_val: &[Vec<u8>],
        collation_keys_val: &[Vec<u8>],
        columns_info: &[tipb::ColumnInfo],
    );
    fn sampling(&mut self, data: &[Vec<u8>]);
    fn to_proto(&mut self) -> tipb::RowSampleCollector;
    #[cfg(test)]
    fn get_reported_memory_usage(&mut self) -> usize {
        self.mut_base().reported_memory_usage
    }
    #[cfg(test)]
    fn get_memory_usage(&mut self) -> usize {
        self.mut_base().memory_usage
    }
}

#[derive(Clone)]
struct BaseRowSampleCollector {
    null_count: Vec<i64>,
    count: u64,
    fm_sketches: Vec<FmSketch>,
    ndv_sample_count: Option<u64>,
    rng: StdRng,
    total_sizes: Vec<i64>,
    memory_usage: usize,
    reported_memory_usage: usize,
}

impl Default for BaseRowSampleCollector {
    fn default() -> Self {
        BaseRowSampleCollector {
            null_count: vec![],
            count: 0,
            fm_sketches: vec![],
            ndv_sample_count: None,
            rng: StdRng::from_entropy(),
            total_sizes: vec![],
            memory_usage: 0,
            reported_memory_usage: 0,
        }
    }
}

fn row_sample_memory_usage(row: &[Vec<u8>]) -> usize {
    row.iter().map(Vec::capacity).sum()
}

impl BaseRowSampleCollector {
    fn new(max_fm_sketch_size: usize, col_and_group_len: usize) -> BaseRowSampleCollector {
        BaseRowSampleCollector {
            null_count: vec![0; col_and_group_len],
            count: 0,
            fm_sketches: vec![FmSketch::new(max_fm_sketch_size); col_and_group_len],
            ndv_sample_count: None,
            rng: StdRng::from_entropy(),
            total_sizes: vec![0; col_and_group_len],
            memory_usage: 0,
            reported_memory_usage: 0,
        }
    }

    /// Scales the NULL counts and the sizes, which come from the rows selected
    /// for NDV only, to all visible rows of the task:
    ///     estimate = value * (visible rows / selected rows)
    /// Each task scales its own values before a batch merges the tasks,
    /// because the tasks of one batch can select rows at different rates: a
    /// block sample of another spacing, or a scan. Without selected rows the
    /// values are 0. The product is widened so that it cannot overflow.
    fn scale_to_count(&mut self) {
        let Some(samples) = self.ndv_sample_count.filter(|&samples| samples > 0) else {
            return;
        };
        let (count, samples) = (self.count as u128, samples as u128);
        let scale = |value: &mut i64| {
            *value = ((*value as u128 * count + samples / 2) / samples) as i64;
        };
        self.null_count.iter_mut().for_each(scale);
        self.total_sizes.iter_mut().for_each(scale);
    }

    fn merge_from(&mut self, other: &mut BaseRowSampleCollector) {
        // Collectors of one request share the layout derived from the shared
        // request; a mismatch would silently truncate the zips below.
        debug_assert_eq!(self.null_count.len(), other.null_count.len());
        debug_assert_eq!(self.total_sizes.len(), other.total_sizes.len());
        debug_assert_eq!(self.fm_sketches.len(), other.fm_sketches.len());
        self.count += other.count;
        if let Some(count) = &mut self.ndv_sample_count {
            *count += other
                .ndv_sample_count
                .expect("collectors of one request should have the same NDV sampling mode");
        }
        for (dst, src) in self.null_count.iter_mut().zip(&other.null_count) {
            *dst += src;
        }
        for (dst, src) in self.total_sizes.iter_mut().zip(&other.total_sizes) {
            *dst += src;
        }
        for (sketch, other_sketch) in self.fm_sketches.iter_mut().zip(&other.fm_sketches) {
            sketch.merge(other_sketch);
        }
    }

    pub fn collect_column_group(
        &mut self,
        columns_val: &[Vec<u8>],
        collation_keys_val: &[Vec<u8>],
        columns_info: &[tipb::ColumnInfo],
        column_groups: &[tipb::AnalyzeColumnGroup],
    ) {
        let col_len = columns_val.len();
        for i in 0..column_groups.len() {
            let offsets = column_groups[i].get_column_offsets();
            if offsets.len() == 1 {
                // For the single-column group, its fm_sketch is the same as that of the
                // corresponding column. Hence, we don't need to maintain its
                // fm_sketch. We just copy the corresponding column's fm_sketch after iterating
                // all rows. Also, we can directly copy total_size and null_count.
                continue;
            }
            // We don't maintain the null count information for the multi-column group.
            for j in offsets {
                if columns_val[*j as usize][0] == NIL_FLAG {
                    continue;
                }
                self.total_sizes[col_len + i] += columns_val[*j as usize].len() as i64 - 1
            }
            let mut hasher = Hasher128::with_seed(0);
            for j in offsets {
                if columns_info[*j as usize].as_accessor().is_string_like() {
                    hasher.write(&collation_keys_val[*j as usize]);
                } else {
                    hasher.write(&columns_val[*j as usize]);
                }
            }
            self.fm_sketches[col_len + i].insert_hash_value(hasher.finish());
        }
    }

    pub fn collect_column(
        &mut self,
        columns_val: &[Vec<u8>],
        collation_keys_val: &[Vec<u8>],
        columns_info: &[tipb::ColumnInfo],
    ) {
        for i in 0..columns_val.len() {
            if columns_val[i][0] == NIL_FLAG {
                self.null_count[i] += 1;
                continue;
            }
            if columns_info[i].as_accessor().is_string_like() {
                self.fm_sketches[i].insert(&collation_keys_val[i]);
            } else {
                self.fm_sketches[i].insert(&columns_val[i]);
            }
            self.total_sizes[i] += columns_val[i].len() as i64 - 1;
        }
    }

    pub fn fill_proto(&mut self, proto_collector: &mut tipb::RowSampleCollector) {
        proto_collector.set_count(self.count as i64);
        if let Some(count) = self.ndv_sample_count {
            proto_collector.set_ndv_sample_count(count as i64);
        }
        // Population estimates already, see `scale_to_count`.
        proto_collector.set_null_counts(self.null_count.clone());
        proto_collector.set_total_size(self.total_sizes.clone());
        let pb_fm_sketches = mem::take(&mut self.fm_sketches)
            .into_iter()
            .map(|fm_sketch| fm_sketch.into())
            .collect();
        proto_collector.set_fm_sketch(pb_fm_sketches);
    }

    fn release_reported_memory_usage(&mut self) {
        self.memory_usage = 0;
        self.report_memory_usage(true);
    }

    fn report_memory_usage(&mut self, on_finish: bool) {
        let diff = self.memory_usage as isize - self.reported_memory_usage as isize;
        if on_finish || diff.abs() > 1024 * 1024 {
            let event = if diff >= 0 {
                TraceEvent::Add(diff as usize)
            } else {
                TraceEvent::Sub(-diff as usize)
            };
            MEMTRACE_ANALYZE.trace(event);
            self.reported_memory_usage = self.memory_usage;
        }
    }
}

#[derive(Clone)]
struct BernoulliRowSampleCollector {
    base: BaseRowSampleCollector,
    samples: Vec<Vec<Vec<u8>>>,
    sample_rate: f64,
    /// One flag per row to collect, which decides the row instead of a coin,
    /// see `AnalyzeStorage::histogram_flags`.
    keep_flags: Option<std::vec::IntoIter<bool>>,
}

impl BernoulliRowSampleCollector {
    fn new(
        sample_rate: f64,
        max_fm_sketch_size: usize,
        col_and_group_len: usize,
    ) -> BernoulliRowSampleCollector {
        BernoulliRowSampleCollector {
            base: BaseRowSampleCollector::new(max_fm_sketch_size, col_and_group_len),
            samples: Vec::new(),
            sample_rate,
            keep_flags: None,
        }
    }

    fn samples_memory_usage(&self) -> usize {
        self.samples
            .iter()
            .map(|row| row_sample_memory_usage(row))
            .sum()
    }
}

impl Default for BernoulliRowSampleCollector {
    fn default() -> Self {
        BernoulliRowSampleCollector {
            base: Default::default(),
            samples: Vec::new(),
            sample_rate: 0.0,
            keep_flags: None,
        }
    }
}

impl RowSampleCollector for BernoulliRowSampleCollector {
    fn mut_base(&mut self) -> &mut BaseRowSampleCollector {
        &mut self.base
    }

    fn merge_collector(&mut self, other: Box<dyn RowSampleCollector>) {
        // Collectors of one request always have the same concrete type.
        let mut other = (other as Box<dyn Any>)
            .downcast::<BernoulliRowSampleCollector>()
            .unwrap();
        let sample_memory_usage = other.samples_memory_usage();
        self.samples.append(&mut other.samples);
        self.base.memory_usage += sample_memory_usage;
        self.base.report_memory_usage(false);

        other.base.release_reported_memory_usage();
        self.base.merge_from(&mut other.base);
    }

    fn collect_column_group(
        &mut self,
        columns_val: &[Vec<u8>],
        collation_keys_val: &[Vec<u8>],
        columns_info: &[tipb::ColumnInfo],
        column_groups: &[tipb::AnalyzeColumnGroup],
    ) {
        self.base.collect_column_group(
            columns_val,
            collation_keys_val,
            columns_info,
            column_groups,
        );
    }
    fn collect_column(
        &mut self,
        columns_val: &[Vec<u8>],
        collation_keys_val: &[Vec<u8>],
        columns_info: &[tipb::ColumnInfo],
    ) {
        self.base
            .collect_column(columns_val, collation_keys_val, columns_info);
        self.sampling(columns_val);
    }
    fn sampling(&mut self, data: &[Vec<u8>]) {
        let keep = match &mut self.keep_flags {
            Some(flags) => flags.next().unwrap_or(false),
            None => self.base.rng.gen_range(0.0, 1.0) < self.sample_rate,
        };
        if !keep {
            return;
        }
        let sample = data.to_vec();
        self.base.memory_usage += sample.iter().map(|x| x.capacity()).sum::<usize>();
        self.base.report_memory_usage(false);
        self.samples.push(sample);
    }
    fn to_proto(&mut self) -> tipb::RowSampleCollector {
        self.base.release_reported_memory_usage();
        let mut s = tipb::RowSampleCollector::default();
        let samples = mem::take(&mut self.samples)
            .into_iter()
            .map(|row| {
                let mut pb_sample = tipb::RowSample::default();
                pb_sample.set_row(row.into());
                pb_sample
            })
            .collect();
        s.set_samples(samples);
        self.base.fill_proto(&mut s);
        s
    }
}

#[derive(Clone, Default)]
struct ReservoirRowSampleCollector {
    base: BaseRowSampleCollector,
    samples: BinaryHeap<Reverse<(i64, Vec<Vec<u8>>)>>,
    max_sample_size: usize,
}

impl ReservoirRowSampleCollector {
    fn new(
        max_sample_size: usize,
        max_fm_sketch_size: usize,
        col_and_group_len: usize,
    ) -> ReservoirRowSampleCollector {
        ReservoirRowSampleCollector {
            base: BaseRowSampleCollector::new(max_fm_sketch_size, col_and_group_len),
            samples: BinaryHeap::new(),
            max_sample_size,
        }
    }

    fn should_keep_weight(&self, weight: i64) -> bool {
        // A zero `max_sample_size` keeps no samples. Without this early
        // return, the `peek().unwrap()` below would panic on the empty heap.
        if self.max_sample_size == 0 {
            return false;
        }
        self.samples.len() < self.max_sample_size || self.samples.peek().unwrap().0.0 < weight
    }

    fn push_weighted_sample(&mut self, weight: i64, sample: Vec<Vec<u8>>) {
        if self.samples.len() >= self.max_sample_size {
            let (_, evicted) = self.samples.pop().unwrap().0;
            let evicted_memory_usage = row_sample_memory_usage(&evicted);
            debug_assert!(self.base.memory_usage >= evicted_memory_usage);
            self.base.memory_usage = self.base.memory_usage.saturating_sub(evicted_memory_usage);
        }
        self.base.memory_usage += row_sample_memory_usage(&sample);
        self.samples.push(Reverse((weight, sample)));
    }
}

impl RowSampleCollector for ReservoirRowSampleCollector {
    fn mut_base(&mut self) -> &mut BaseRowSampleCollector {
        &mut self.base
    }

    fn merge_collector(&mut self, other: Box<dyn RowSampleCollector>) {
        // Collectors of one request always have the same concrete type.
        let mut other = (other as Box<dyn Any>)
            .downcast::<ReservoirRowSampleCollector>()
            .unwrap();
        for Reverse((weight, sample)) in mem::take(&mut other.samples) {
            if self.should_keep_weight(weight) {
                self.push_weighted_sample(weight, sample);
            }
        }
        self.base.report_memory_usage(false);

        other.base.release_reported_memory_usage();
        self.base.merge_from(&mut other.base);
    }

    fn collect_column_group(
        &mut self,
        columns_val: &[Vec<u8>],
        collation_keys_val: &[Vec<u8>],
        columns_info: &[tipb::ColumnInfo],
        column_groups: &[tipb::AnalyzeColumnGroup],
    ) {
        self.base.collect_column_group(
            columns_val,
            collation_keys_val,
            columns_info,
            column_groups,
        );
    }

    fn collect_column(
        &mut self,
        columns_val: &[Vec<u8>],
        collation_keys_val: &[Vec<u8>],
        columns_info: &[tipb::ColumnInfo],
    ) {
        self.base
            .collect_column(columns_val, collation_keys_val, columns_info);
        self.sampling(columns_val);
    }

    fn sampling(&mut self, data: &[Vec<u8>]) {
        let cur_rng = self.base.rng.gen_range(0, i64::MAX);
        if self.should_keep_weight(cur_rng) {
            self.push_weighted_sample(cur_rng, data.to_vec());
            self.base.report_memory_usage(false);
        }
    }

    fn to_proto(&mut self) -> tipb::RowSampleCollector {
        self.base.release_reported_memory_usage();
        let mut s = tipb::RowSampleCollector::default();
        let samples = mem::take(&mut self.samples)
            .into_iter()
            .map(|r_tuple| {
                let mut pb_sample = tipb::RowSample::default();
                pb_sample.set_row(r_tuple.0.1.into());
                pb_sample.set_weight(r_tuple.0.0);
                pb_sample
            })
            .collect();
        s.set_samples(samples);
        self.base.fill_proto(&mut s);
        s
    }
}

impl Drop for BaseRowSampleCollector {
    fn drop(&mut self) {
        self.release_reported_memory_usage();
    }
}

pub(crate) struct SampleBuilder<S: Snapshot, F: KvFormat> {
    pub(crate) data: BatchTableScanExecutor<TikvStorage<SnapshotStore<S>>, F>,

    max_bucket_size: usize,
    max_sample_size: usize,
    max_fm_sketch_size: usize,
    cm_sketch_depth: usize,
    cm_sketch_width: usize,
    columns_info: Vec<tipb::ColumnInfo>,
    // NOTE: The field is currently used only when mixed analyze requests are received,
    // which happens exclusively when the statistics version is 1.
    analyze_common_handle: bool,
    common_handle_col_ids: Vec<i64>,
}

/// `SampleBuilder` is used to analyze columns. It collects sample from
/// the result set using Reservoir Sampling algorithm, estimates NDVs
/// using FM Sketch during the collecting process, and builds count-min sketch.
impl<S: Snapshot, F: KvFormat> SampleBuilder<S, F> {
    pub(crate) fn new(
        mut req: AnalyzeColumnsReq,
        common_handle_req: Option<tipb::AnalyzeIndexReq>,
        storage: TikvStorage<SnapshotStore<S>>,
        ranges: Vec<KeyRange>,
    ) -> Result<Self> {
        let columns_info: Vec<_> = req.take_columns_info().into();
        if columns_info.is_empty() {
            return Err(box_err!("empty columns_info"));
        }
        let common_handle_ids = req.take_primary_column_ids();
        let table_scanner = BatchTableScanExecutor::new(
            storage,
            Arc::new(EvalConfig::default()),
            columns_info.clone(),
            ranges,
            common_handle_ids.clone(),
            false,
            false, // Streaming mode is not supported in Analyze request, always false here
            req.take_primary_prefix_column_ids(),
        )?;
        Ok(Self {
            data: table_scanner,
            max_bucket_size: req.get_bucket_size() as usize,
            max_fm_sketch_size: req.get_sketch_size() as usize,
            max_sample_size: req.get_sample_size() as usize,
            cm_sketch_depth: req.get_cmsketch_depth() as usize,
            cm_sketch_width: req.get_cmsketch_width() as usize,
            common_handle_col_ids: common_handle_ids,
            columns_info,
            analyze_common_handle: common_handle_req.is_some(),
        })
    }

    // `collect_columns_stats` returns the sample collectors which contain total
    // count, null count, distinct values count and count-min sketch. And it
    // also returns the statistic builder for PK which contains the histogram.
    // When PK is common handle, it returns index stats for PK.
    // See https://en.wikipedia.org/wiki/Reservoir_sampling
    pub(crate) async fn collect_columns_stats(
        &mut self,
    ) -> Result<(AnalyzeColumnsResult, Option<AnalyzeIndexResult>)> {
        use tidb_query_datatype::{codec::collation::Collator, match_template_collator};
        // The number of columns need to be sampled is `columns_without_handle_len`.
        // It equals to `columns_info.len()` if the first column doesn't contain a
        // handle. Otherwise, it equals to `columns_info.len() - 1`.
        let columns_without_handle_len =
            self.columns_info.len() - self.columns_info[0].get_pk_handle() as usize;

        let mut pk_hist = Histogram::new(self.max_bucket_size);
        let mut collectors = vec![
            SampleCollector::new(
                self.max_sample_size,
                self.max_fm_sketch_size,
                self.cm_sketch_depth,
                self.cm_sketch_width,
            );
            columns_without_handle_len
        ];
        let mut is_drained = false;
        let mut common_handle_hist = Histogram::new(self.max_bucket_size);
        let mut common_handle_cms = CmSketch::new(self.cm_sketch_depth, self.cm_sketch_width);
        let mut common_handle_fms = FmSketch::new(self.max_fm_sketch_size);
        let mut ctx = EvalContext::default();
        while !is_drained {
            let result = self.data.next_batch(BATCH_MAX_SIZE).await;
            is_drained = result.is_drained?.stop();

            let mut columns_slice = result.physical_columns.as_slice();
            let mut columns_info = &self.columns_info[..];
            if columns_without_handle_len + 1 == columns_slice.len() {
                for logical_row in &result.logical_rows {
                    let mut data = vec![];
                    columns_slice[0].encode(*logical_row, &columns_info[0], &mut ctx, &mut data)?;
                    pk_hist.append(&data, false);
                }
                columns_slice = &columns_slice[1..];
                columns_info = &columns_info[1..];
            }

            if self.analyze_common_handle {
                for logical_row in &result.logical_rows {
                    let mut data = vec![];
                    for i in 0..self.common_handle_col_ids.len() {
                        let mut handle_col_val = vec![];
                        columns_slice[i].encode(
                            *logical_row,
                            &columns_info[i],
                            &mut ctx,
                            &mut handle_col_val,
                        )?;
                        data.extend_from_slice(&handle_col_val);
                        if let Some(common_handle_cms) = common_handle_cms.as_mut() {
                            common_handle_cms.insert(&data);
                        }
                    }
                    common_handle_fms.insert(&data);
                    common_handle_hist.append(&data, false)
                }
            }

            for (i, collector) in collectors.iter_mut().enumerate() {
                for logical_row in &result.logical_rows {
                    let mut val = vec![];
                    columns_slice[i].encode(*logical_row, &columns_info[i], &mut ctx, &mut val)?;

                    // This is a workaround for different encoding methods used by TiDB and TiKV for
                    // CM Sketch. We need this because we must ensure we are using the same encoding
                    // method when we are querying values from CM Sketch (in TiDB) and inserting
                    // values into CM Sketch (here).
                    // We are inserting raw bytes from TableScanExecutor into CM Sketch here and
                    // query CM Sketch using bytes encoded by tablecodec.EncodeValue() in TiDB.
                    // Their results are different after row format becomes ver 2.
                    //
                    // Here we:
                    // - convert INT bytes to VAR_INT bytes
                    // - convert UINT bytes to VAR_UINT bytes
                    // - "flatten" the duration value from DURATION bytes into i64 value, then
                    //   convert it to VAR_INT bytes.
                    // These are the only 3 cases we need to care about according to TiDB's
                    // tablecodec.EncodeValue() and TiKV's V1CompatibleEncoder::write_v2_as_datum().
                    val = match val[0] {
                        INT_FLAG | UINT_FLAG | DURATION_FLAG => {
                            let mut mut_val = &val[..];
                            let decoded_val = mut_val.read_datum()?;
                            let flattened = table::flatten(&mut ctx, decoded_val)?;
                            encode_value(&mut ctx, &[flattened])?
                        }
                        _ => val,
                    };

                    if columns_info[i].as_accessor().is_string_like() {
                        let sorted_val = match_template_collator! {
                            TT, match columns_info[i].as_accessor().collation()? {
                                Collation::TT => {
                                    let mut mut_val = &val[..];
                                    let decoded_val = table::decode_col_value(&mut mut_val, &mut ctx, &columns_info[i])?;
                                    if decoded_val == Datum::Null {
                                        val
                                    } else {
                                        // Only if the `decoded_val` is Datum::Null, `decoded_val` is a Ok(None).
                                        // So it is safe the unwrap the Ok value.
                                        let decoded_sorted_val = TT::sort_key(&decoded_val.as_string()?.unwrap().into_owned())?;
                                        encode_value(&mut ctx, &[Datum::Bytes(decoded_sorted_val)])?
                                    }
                                }
                            }
                        };
                        collector.collect(sorted_val);
                        continue;
                    }
                    collector.collect(val);
                }
            }
        }
        let idx_res = if self.analyze_common_handle {
            Some(AnalyzeIndexResult::new(
                common_handle_hist,
                common_handle_cms,
                Some(common_handle_fms),
            ))
        } else {
            None
        };
        Ok((AnalyzeColumnsResult::new(collectors, pk_hist), idx_res))
    }
}

/// `SampleCollector` will collect Samples and calculate the count, ndv and
/// total size of an attribute.
#[derive(Clone)]
struct SampleCollector {
    samples: Vec<Vec<u8>>,
    null_count: u64,
    count: u64,
    max_sample_size: usize,
    fm_sketch: FmSketch,
    cm_sketch: Option<CmSketch>,
    rng: StdRng,
    total_size: u64,
}

impl SampleCollector {
    fn new(
        max_sample_size: usize,
        max_fm_sketch_size: usize,
        cm_sketch_depth: usize,
        cm_sketch_width: usize,
    ) -> SampleCollector {
        SampleCollector {
            samples: Default::default(),
            null_count: 0,
            count: 0,
            max_sample_size,
            fm_sketch: FmSketch::new(max_fm_sketch_size),
            cm_sketch: CmSketch::new(cm_sketch_depth, cm_sketch_width),
            rng: StdRng::from_entropy(),
            total_size: 0,
        }
    }

    pub fn collect(&mut self, data: Vec<u8>) {
        if data[0] == NIL_FLAG {
            self.null_count += 1;
            return;
        }
        self.count += 1;
        self.fm_sketch.insert(&data);
        if let Some(c) = self.cm_sketch.as_mut() {
            c.insert(&data);
        }
        self.total_size += data.len() as u64 - 1;
        if self.samples.len() < self.max_sample_size {
            self.samples.push(data);
            return;
        }
        if self.rng.gen_range(0, self.count) < self.max_sample_size as u64 {
            let idx = self.rng.gen_range(0, self.max_sample_size);
            // https://github.com/pingcap/tidb/blob/master/statistics/sample.go#L173
            self.samples.remove(idx);
            self.samples.push(data);
        }
    }
}

impl From<SampleCollector> for tipb::SampleCollector {
    fn from(collector: SampleCollector) -> tipb::SampleCollector {
        let mut s = tipb::SampleCollector::default();
        s.set_null_count(collector.null_count as i64);
        s.set_count(collector.count as i64);
        s.set_fm_sketch(collector.fm_sketch.into());
        s.set_samples(collector.samples.into());
        if let Some(c) = collector.cm_sketch {
            s.set_cm_sketch(c.into())
        }
        s.set_total_size(collector.total_size as i64);
        s
    }
}

pub(crate) struct AnalyzeSamplingResult {
    row_sample_collector: Box<dyn RowSampleCollector>,
}

impl AnalyzeSamplingResult {
    fn new(row_sample_collector: Box<dyn RowSampleCollector>) -> AnalyzeSamplingResult {
        AnalyzeSamplingResult {
            row_sample_collector,
        }
    }
}

impl MergeableResult for AnalyzeSamplingResult {
    fn merge(&mut self, other: Box<dyn MergeableResult>) {
        // Results of one request have the same concrete type by the
        // `MergeableResult::merge` contract, so the downcast cannot fail.
        let other = (other as Box<dyn std::any::Any>)
            .downcast::<AnalyzeSamplingResult>()
            .unwrap();
        self.row_sample_collector
            .merge_collector(other.row_sample_collector);
    }

    fn into_data(self: Box<Self>) -> Result<Vec<u8>> {
        let resp: tipb::AnalyzeColumnsResp = (*self).into();
        Ok(box_try!(resp.write_to_bytes()))
    }
}

impl From<AnalyzeSamplingResult> for tipb::AnalyzeColumnsResp {
    fn from(mut result: AnalyzeSamplingResult) -> tipb::AnalyzeColumnsResp {
        let pb_collector = result.row_sample_collector.to_proto();
        let mut res = tipb::AnalyzeColumnsResp::default();
        res.set_row_collector(pb_collector);
        res
    }
}

impl Default for AnalyzeSamplingResult {
    fn default() -> Self {
        AnalyzeSamplingResult::new(Box::<ReservoirRowSampleCollector>::default())
    }
}

/// `AnalyzeColumnsResult` collect the result of analyze columns request.
#[derive(Default)]
pub(crate) struct AnalyzeColumnsResult {
    sample_collectors: Vec<SampleCollector>,
    pk_hist: Histogram,
}

impl AnalyzeColumnsResult {
    fn new(sample_collectors: Vec<SampleCollector>, pk_hist: Histogram) -> AnalyzeColumnsResult {
        AnalyzeColumnsResult {
            sample_collectors,
            pk_hist,
        }
    }
}

impl From<AnalyzeColumnsResult> for tipb::AnalyzeColumnsResp {
    fn from(result: AnalyzeColumnsResult) -> tipb::AnalyzeColumnsResp {
        let hist = result.pk_hist.into();
        let cols: Vec<tipb::SampleCollector> = result
            .sample_collectors
            .into_iter()
            .map(|col| col.into())
            .collect();
        let mut res = tipb::AnalyzeColumnsResp::default();
        res.set_collectors(cols.into());
        res.set_pk_hist(hist);
        res
    }
}

/// `AnalyzeIndexResult` collect the result of analyze index request.
#[derive(Default)]
pub(crate) struct AnalyzeIndexResult {
    hist: Histogram,
    cms: Option<CmSketch>,
    fms: Option<FmSketch>,
}

impl AnalyzeIndexResult {
    pub(crate) fn new(
        hist: Histogram,
        cms: Option<CmSketch>,
        fms: Option<FmSketch>,
    ) -> AnalyzeIndexResult {
        AnalyzeIndexResult { hist, cms, fms }
    }
}

impl From<AnalyzeIndexResult> for tipb::AnalyzeIndexResp {
    fn from(result: AnalyzeIndexResult) -> tipb::AnalyzeIndexResp {
        let mut res = tipb::AnalyzeIndexResp::default();
        res.set_hist(result.hist.into());
        if let Some(c) = result.cms {
            res.set_cms(c.into());
        }
        if let Some(f) = result.fms {
            let mut s = tipb::SampleCollector::default();
            s.set_fm_sketch(f.into());
            res.set_collector(s);
        }
        res
    }
}

/// `AnalyzeMixedResult` collect the result of analyze mixed request.
#[derive(Default)]
pub(crate) struct AnalyzeMixedResult {
    col_res: AnalyzeColumnsResult,
    idx_res: AnalyzeIndexResult,
}

impl AnalyzeMixedResult {
    pub(crate) fn new(
        col_res: AnalyzeColumnsResult,
        idx_res: AnalyzeIndexResult,
    ) -> AnalyzeMixedResult {
        AnalyzeMixedResult { col_res, idx_res }
    }
}

impl From<AnalyzeMixedResult> for tipb::AnalyzeMixedResp {
    fn from(result: AnalyzeMixedResult) -> tipb::AnalyzeMixedResp {
        let mut res = tipb::AnalyzeMixedResp::default();
        res.set_index_resp(result.idx_res.into());
        res.set_columns_resp(result.col_res.into());
        res
    }
}

#[cfg(test)]
mod tests {
    use ::std::collections::HashMap;
    use tidb_query_datatype::codec::{datum, datum::Datum};

    use super::*;

    #[test]
    fn test_sample_collector() {
        let max_sample_size = 3;
        let max_fm_sketch_size = 10;
        let cm_sketch_depth = 2;
        let cm_sketch_width = 16;
        let mut sample = SampleCollector::new(
            max_sample_size,
            max_fm_sketch_size,
            cm_sketch_depth,
            cm_sketch_width,
        );
        let cases = vec![Datum::I64(1), Datum::Null, Datum::I64(2), Datum::I64(5)];

        let mut ctx = EvalContext::default();
        for data in cases {
            sample.collect(datum::encode_value(&mut ctx, &[data]).unwrap());
        }
        assert_eq!(sample.samples.len(), max_sample_size);
        assert_eq!(sample.null_count, 1);
        assert_eq!(sample.count, 3);
        assert_eq!(sample.cm_sketch.unwrap().count(), 3);
        assert_eq!(sample.total_size, 3)
    }

    #[test]
    fn test_row_reservoir_sample_collector() {
        let sample_num = 20;
        let row_num = 100;
        let loop_cnt = 1000;
        let mut item_cnt: HashMap<Vec<u8>, usize> = HashMap::new();
        let mut nums: Vec<Vec<u8>> = Vec::with_capacity(row_num);
        let mut ctx = EvalContext::default();
        for i in 0..row_num {
            nums.push(datum::encode_value(&mut ctx, &[Datum::I64(i as i64)]).unwrap());
        }
        for loop_i in 0..loop_cnt {
            let mut collector = ReservoirRowSampleCollector::new(sample_num, 1000, 1);
            for row in &nums {
                collector.sampling(std::slice::from_ref(row));
            }
            assert_eq!(collector.samples.len(), sample_num);
            for sample in &collector.samples {
                *item_cnt.entry(sample.0.1[0].clone()).or_insert(0) += 1;
            }

            // Test memory usage tracing is correct.
            collector.mut_base().report_memory_usage(true);
            assert_eq!(
                collector.get_reported_memory_usage(),
                collector.get_memory_usage()
            );
            if loop_i % 2 == 0 {
                collector.to_proto();
                assert_eq!(collector.get_memory_usage(), 0);
                assert_eq!(MEMTRACE_ANALYZE.sum(), 0);
            }
            drop(collector);
            assert_eq!(MEMTRACE_ANALYZE.sum(), 0);
        }

        let exp_freq = sample_num as f64 * loop_cnt as f64 / row_num as f64;
        let delta = 0.5;
        for (_, v) in item_cnt.into_iter() {
            assert!(
                v as f64 >= exp_freq / (1.0 + delta) && v as f64 <= exp_freq * (1.0 + delta),
                "v: {}",
                v
            );
        }
    }

    #[test]
    fn test_row_bernoulli_sample_collector() {
        let sample_num = 20;
        let row_num = 100;
        let loop_cnt = 1000;
        let mut item_cnt: HashMap<Vec<u8>, usize> = HashMap::new();
        let mut nums: Vec<Vec<u8>> = Vec::with_capacity(row_num);
        let mut ctx = EvalContext::default();
        for i in 0..row_num {
            nums.push(datum::encode_value(&mut ctx, &[Datum::I64(i as i64)]).unwrap());
        }
        for loop_i in 0..loop_cnt {
            let mut collector =
                BernoulliRowSampleCollector::new(sample_num as f64 / row_num as f64, 1000, 1);
            for row in &nums {
                collector.sampling(std::slice::from_ref(row));
            }
            for sample in &collector.samples {
                *item_cnt.entry(sample[0].clone()).or_insert(0) += 1;
            }

            // Test memory usage tracing is correct.
            collector.mut_base().report_memory_usage(true);
            assert_eq!(
                collector.get_reported_memory_usage(),
                collector.get_memory_usage()
            );
            if loop_i % 2 == 0 {
                collector.to_proto();
                assert_eq!(collector.get_memory_usage(), 0);
                assert_eq!(MEMTRACE_ANALYZE.sum(), 0);
            }
            drop(collector);
            assert_eq!(MEMTRACE_ANALYZE.sum(), 0);
        }

        let exp_freq = sample_num as f64 * loop_cnt as f64 / row_num as f64;
        let delta = 0.5;
        for (_, v) in item_cnt.into_iter() {
            assert!(
                v as f64 >= exp_freq / (1.0 + delta) && v as f64 <= exp_freq * (1.0 + delta),
                "v: {}",
                v
            );
        }
    }

    #[test]
    fn test_abnormal_sampling() {
        let sample_num = 0; // abnormal.
        let row_num = 100;
        let mut nums: Vec<Vec<u8>> = Vec::with_capacity(row_num);
        let mut ctx = EvalContext::default();
        for i in 0..row_num {
            nums.push(datum::encode_value(&mut ctx, &[Datum::I64(i as i64)]).unwrap());
        }
        {
            // Test for ReservoirRowSampleCollector
            let mut collector = ReservoirRowSampleCollector::new(sample_num, 1000, 1);
            for row in &nums {
                collector.sampling(std::slice::from_ref(row));
            }
            assert_eq!(collector.samples.len(), 0);
        }
        {
            // Test for BernoulliRowSampleCollector
            let mut collector =
                BernoulliRowSampleCollector::new(sample_num as f64 / row_num as f64, 1000, 1);
            for row in &nums {
                collector.sampling(std::slice::from_ref(row));
            }
            assert_eq!(collector.samples.len(), 0);
        }
    }

    fn sorted_hashset(sketch: &tipb::FmSketch) -> Vec<u64> {
        let mut hashes = sketch.get_hashset().to_vec();
        hashes.sort_unstable();
        hashes
    }

    fn test_sampling_result(
        count: u64,
        null_count: i64,
        total_size: i64,
        sample_weights: &[i64],
        ndv_hashes: &[u64],
    ) -> AnalyzeSamplingResult {
        let mut collector = ReservoirRowSampleCollector::new(2, 1000, 1);
        collector.base.count = count;
        collector.base.null_count[0] = null_count;
        collector.base.total_sizes[0] = total_size;
        for hash in ndv_hashes {
            collector.base.fm_sketches[0].insert_hash_value(*hash);
        }
        for weight in sample_weights {
            collector.push_weighted_sample(*weight, vec![vec![*weight as u8]]);
        }
        AnalyzeSamplingResult::new(Box::new(collector))
    }

    #[test]
    fn test_analyze_sampling_result_merge() {
        let a = 10;
        let b = 20;
        let c = 30;
        let mut result = test_sampling_result(2, 1, 10, &[1, 3], &[a, b]);
        result.merge(Box::new(test_sampling_result(2, 2, 20, &[4], &[a, c])));

        let resp: tipb::AnalyzeColumnsResp = result.into();
        let collector = resp.get_row_collector();
        assert_eq!(collector.get_count(), 4);
        assert_eq!(collector.get_null_counts(), &[3]);
        assert_eq!(collector.get_total_size(), &[30]);

        let mut sample_weights: Vec<_> = collector
            .get_samples()
            .iter()
            .map(|sample| sample.get_weight())
            .collect();
        sample_weights.sort_unstable();
        assert_eq!(sample_weights, vec![3, 4]);
        assert_eq!(sorted_hashset(&collector.get_fm_sketch()[0]), vec![a, b, c]);
    }

    fn test_bernoulli_sampling_result(
        count: u64,
        null_count: i64,
        total_size: i64,
        samples: &[u8],
        ndv_hashes: &[u64],
        ndv_sample_count: Option<u64>,
    ) -> AnalyzeSamplingResult {
        let mut collector = BernoulliRowSampleCollector::new(1.0, 1000, 1);
        collector.base.count = count;
        collector.base.null_count[0] = null_count;
        collector.base.total_sizes[0] = total_size;
        collector.base.ndv_sample_count = ndv_sample_count;
        if ndv_sample_count.is_some() {
            collector.base.fm_sketches[0].track_duplicates();
        }
        for hash in ndv_hashes {
            collector.base.fm_sketches[0].insert_hash_value(*hash);
        }
        for sample in samples {
            collector.samples.push(vec![vec![*sample]]);
            collector.base.memory_usage += 1;
        }
        // As `collect_column_stats` does at the end of a task.
        collector.base.scale_to_count();
        AnalyzeSamplingResult::new(Box::new(collector))
    }

    #[test]
    fn test_analyze_bernoulli_sampling_result_merge() {
        // Rate-based sampling keeps every sampled row, so merging
        // concatenates the sample sets instead of re-reducing them.
        let a = 10;
        let b = 20;
        let c = 30;
        let mut result = test_bernoulli_sampling_result(2, 1, 10, &[1, 3], &[a, b], None);
        result.merge(Box::new(test_bernoulli_sampling_result(
            2,
            2,
            20,
            &[4],
            &[a, c],
            None,
        )));

        let resp: tipb::AnalyzeColumnsResp = result.into();
        let collector = resp.get_row_collector();
        assert_eq!(collector.get_count(), 4);
        assert_eq!(collector.get_null_counts(), &[3]);
        assert_eq!(collector.get_total_size(), &[30]);
        let mut samples: Vec<_> = collector
            .get_samples()
            .iter()
            .map(|sample| sample.get_row()[0][0])
            .collect();
        samples.sort_unstable();
        assert_eq!(samples, vec![1, 3, 4]);
        assert_eq!(sorted_hashset(&collector.get_fm_sketch()[0]), vec![a, b, c]);
    }

    #[test]
    fn test_analyze_sampled_ndv_result_merge() {
        let mut result = test_bernoulli_sampling_result(20, 1, 12, &[], &[10, 20], Some(3));
        result.merge(Box::new(test_bernoulli_sampling_result(
            20,
            2,
            20,
            &[],
            &[10, 30],
            Some(4),
        )));

        let resp: tipb::AnalyzeColumnsResp = result.into();
        let collector = resp.get_row_collector();
        // `count` has all visible rows; the merge adds the selected rows
        // separately.
        assert_eq!(collector.get_count(), 40);
        assert_eq!(collector.get_ndv_sample_count(), 7);
        // Each task scales its NULLs and bytes to its own 20 visible rows: the
        // first selected 3 rows, the second 4. NULLs: 1 * 20 / 3 rounds to 7,
        // and 2 * 20 / 4 = 10. A truncating division gives 6, so the NULLs
        // also check the rounding. Bytes: 12 * 20 / 3 = 80, and 20 * 20 / 4 =
        // 100. One scale for the merged tasks, 40 / 7, would give 183 bytes.
        assert_eq!(collector.get_null_counts(), &[17]);
        assert_eq!(collector.get_total_size(), &[180]);
        let sketch = &collector.get_fm_sketch()[0];
        // Each input has the hash 10 one time, so the merge moves it to
        // `multi_hashset`.
        assert_eq!(sorted_hashset(sketch), vec![20, 30]);
        assert_eq!(sketch.get_multi_hashset(), &[10]);
    }
}

#[cfg(test)]
mod benches {
    use tidb_query_datatype::{
        EvalType, FieldTypeTp,
        codec::{
            batch::LazyBatchColumn,
            collation::{Collator, collator::CollatorUtf8Mb4Bin},
        },
    };

    use super::*;

    fn prepare_arguments() -> (
        Vec<Vec<u8>>,
        Vec<Vec<u8>>,
        Vec<tipb::ColumnInfo>,
        Vec<tipb::AnalyzeColumnGroup>,
    ) {
        let mut columns_info = Vec::new();
        for i in 1..4 {
            let mut col_info = tipb::ColumnInfo::default();
            col_info.set_column_id(i as i64);
            col_info.as_mut_accessor().set_tp(FieldTypeTp::VarChar);
            col_info
                .as_mut_accessor()
                .set_collation(Collation::Utf8Mb4Bin);
            columns_info.push(col_info);
        }
        let mut columns_slice = Vec::new();
        for _ in 0..3 {
            let mut col = LazyBatchColumn::decoded_with_capacity_and_tp(1, EvalType::Bytes);
            col.mut_decoded().push_bytes(Some(b"abcdefghijklmnopqrstuvwxyz0123456789abcdefghijklmnopqrstuvwxyz0123456789abcdefghijklmnopqrstuvwxyz0123456789abcdefghijklmnopqrstuvwxyz0123456789abcdefghijklmnopqrstuvwxyz0123456789".to_vec()));
            columns_slice.push(col)
        }
        let mut column_vals = Vec::new();
        let mut collation_key_vals = Vec::new();
        let mut ctx = EvalContext::default();
        for i in 0..columns_info.len() {
            let mut val = vec![];
            columns_slice[i]
                .encode(0, &columns_info[i], &mut ctx, &mut val)
                .unwrap();
            if columns_info[i].as_accessor().is_string_like() {
                let mut mut_val = &val[..];
                let decoded_val =
                    table::decode_col_value(&mut mut_val, &mut ctx, &columns_info[i]).unwrap();
                let decoded_sorted_val =
                    CollatorUtf8Mb4Bin::sort_key(&decoded_val.as_string().unwrap().unwrap())
                        .unwrap();
                collation_key_vals.push(decoded_sorted_val);
            } else {
                collation_key_vals.push(Vec::new());
            }
            column_vals.push(val);
        }
        let mut column_group = tipb::AnalyzeColumnGroup::default();
        column_group.set_column_offsets(vec![0, 1, 2]);
        column_group.set_prefix_lengths(vec![-1, -1, -1]);
        let column_groups = vec![column_group];
        (column_vals, collation_key_vals, columns_info, column_groups)
    }

    #[bench]
    fn bench_collect_column(b: &mut test::Bencher) {
        let mut collector = BaseRowSampleCollector::new(10000, 4);
        let (column_vals, collation_key_vals, columns_info, _) = prepare_arguments();
        b.iter(|| {
            collector.collect_column(&column_vals, &collation_key_vals, &columns_info);
        })
    }

    #[bench]
    fn bench_collect_column_group(b: &mut test::Bencher) {
        let mut collector = BaseRowSampleCollector::new(10000, 4);
        let (column_vals, collation_key_vals, columns_info, column_groups) = prepare_arguments();
        b.iter(|| {
            collector.collect_column_group(
                &column_vals,
                &collation_key_vals,
                &columns_info,
                &column_groups,
            );
        })
    }
}
