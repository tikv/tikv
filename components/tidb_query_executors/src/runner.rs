// Copyright 2019 TiKV Project Authors. Licensed under Apache-2.0.

use std::{convert::TryFrom, iter, sync::Arc};

use api_version::KvFormat;
use fail::fail_point;
use itertools::Itertools;
use kvproto::coprocessor::KeyRange;
use protobuf::Message;
use tidb_query_common::{
    Result,
    execute_stats::ExecSummary,
    metrics::*,
    storage::{IntervalRange, RegionStorageAccessor, Storage},
};
use tidb_query_datatype::{
    EvalType, FieldTypeAccessor,
    codec::table::{CommonHandle, IntHandle},
    expr::{EvalConfig, EvalContext, EvalWarnings},
};
use tikv_util::{
    deadline::Deadline,
    metrics::{NON_TXN_COMMAND_THROTTLE_TIME_COUNTER_VEC_STATIC, ThrottleType},
    quota_limiter::QuotaLimiter,
};
use tipb::{
    self, Chunk, DagRequest, EncodeType, ExecType, ExecutorExecutionSummary, FieldType,
    SelectResponse, StreamResponse,
};

use super::{
    interface::{BatchExecIsDrain, BatchExecutor, ExecuteStats},
    *,
};

// TODO: The value is chosen according to some very subjective experience, which
// is not tuned carefully. We need to benchmark to find a best value. Also we
// may consider accepting this value from TiDB side.
const BATCH_INITIAL_SIZE: usize = 32;

/// Error code returned in `SelectResponse.error` when a request stops because
/// `max_keys_read` was exceeded. Matches TiDB's `ErrMaxKeysReadExceeded`.
pub const ERR_MAX_KEYS_READ_EXCEEDED: i32 = 8274;
/// Error message paired with [`ERR_MAX_KEYS_READ_EXCEEDED`].
pub const ERR_MAX_KEYS_READ_EXCEEDED_MSG: &str = "tidb_max_keys_read limit exceeded";

// TODO: This value is chosen based on MonetDB/X100's research without our own
// benchmarks.
pub use tidb_query_expr::types::BATCH_MAX_SIZE;

use crate::{
    index_lookup_executor::{BuildIndexLookUpExecutorOptions, build_index_lookup_executor},
    interface::BatchExecuteResult,
};

// TODO: Maybe there can be some better strategy. Needs benchmarks and tunes.
const BATCH_GROW_FACTOR: usize = 2;

#[derive(Clone, Debug, PartialEq)]
struct IntermediateOutputChannel {
    encode_type: EncodeType,
    output_offsets: Vec<u32>,
    schema: Vec<FieldType>,
}

pub struct BatchExecutorsRunner<SS> {
    /// The deadline of this handler. For each check point (e.g. each iteration)
    /// we need to check whether or not the deadline is exceeded and break
    /// the process if so.
    // TODO: Deprecate it using a better deadline mechanism.
    deadline: Deadline,

    out_most_executor: Box<dyn BatchExecutor<StorageStats = SS>>,

    /// The offset of the columns need to be outputted. For example, TiDB may
    /// only needs a subset of the columns in the result so that unrelated
    /// columns don't need to be encoded and returned back.
    output_offsets: Vec<u32>,

    config: Arc<EvalConfig>,

    /// Whether or not execution summary need to be collected.
    collect_exec_summary: bool,

    exec_stats: ExecuteStats,

    /// Maximum rows to return in batch stream mode.
    stream_row_limit: usize,

    /// The encoding method for the response.
    /// Possible encoding methods are:
    /// 1. default: result is encoded row by row using datum format.
    /// 2. chunk: result is encoded column by column using chunk format.
    encode_type: EncodeType,

    /// If it's a paging request, paging_size indicates to the required size for
    /// current page.
    paging_size: Option<u64>,

    /// Per-task early-stop limit received from
    /// `coprocessor.Request.max_keys_read`.
    ///
    /// When set, the runner stops once the cumulative physical KV keys scanned
    /// (tracked via `ExecuteStats.scanned_rows_per_range`, one increment per KV
    /// entry returned by `RangesScanner`) exceeds this threshold, and fails the
    /// task with [`ERR_MAX_KEYS_READ_EXCEEDED`]: no rows, no resume range, not
    /// cacheable.
    ///
    /// # Counting semantics
    ///
    /// The counter increments once per KV entry returned from the storage layer
    /// by the bottom-most scan executor (table scan or index scan), before
    /// any filtering, aggregation, or projection is applied.  For an
    /// index-lookup query, the index scan and the subsequent table-row scan
    /// are separate coprocessor tasks, so each counts independently.
    ///
    /// The **authoritative** global enforcement lives in TiDB's
    /// `copIterator.Next()` which accumulates `ScanDetail.ProcessedKeys`
    /// (MVCC-level key counts) across all tasks and returns
    /// `ErrMaxKeysReadExceeded` when exceeded.  The TiKV-side check here
    /// enforces the per-task budget, so a task never returns a partial result.
    max_keys_read: Option<u64>,

    /// Set when `handle_request` stopped on `max_keys_read`; not cacheable.
    stopped_by_max_keys_read: bool,

    /// Byte-budget counterpart of `paging_size` (from
    /// `coprocessor.Request.paging_size_bytes`): stop once the scanned bytes
    /// reach this threshold. Counts MVCC `processed_size` (encoded key + value)
    /// of every physically scanned entry, before any filtering, independent of
    /// `paging_size`/`max_keys_read`. Only set for range-resumable trees; see
    /// the gating in `from_request`.
    paging_size_bytes: Option<u64>,

    quota_limiter: Arc<QuotaLimiter>,

    /// Information for intermediate output channels.
    /// For example, the `BatchIndexLookupExecutor` may output the index scan
    /// results if the primary rows cannot be founded in the local store.
    intermediate_channels: Vec<IntermediateOutputChannel>,
    /// Reserved for intermediate results, used to avoid re-allocation.
    /// It is None when BatchExecutorsRunner is created
    /// and will be set to Some by the inner code by demand
    reserved_intermediate_results: Option<Vec<Vec<BatchExecuteResult>>>,
}

// We assign a dummy type `()` so that we can omit the type when calling
// `check_supported`.
impl BatchExecutorsRunner<()> {
    /// Given a list of executor descriptors and checks whether all executor
    /// descriptors can be used to build batch executors.
    pub fn check_supported(exec_descriptors: &[tipb::Executor]) -> Result<()> {
        for ed in exec_descriptors {
            match ed.get_tp() {
                ExecType::TypeTableScan => {
                    let descriptor = ed.get_tbl_scan();
                    BatchTableScanExecutor::check_supported(descriptor)
                        .map_err(|e| other_err!("BatchTableScanExecutor: {}", e))?;
                }
                ExecType::TypeIndexScan => {
                    let descriptor = ed.get_idx_scan();
                    BatchIndexScanExecutor::check_supported(descriptor)
                        .map_err(|e| other_err!("BatchIndexScanExecutor: {}", e))?;
                }
                ExecType::TypeSelection => {
                    let descriptor = ed.get_selection();
                    BatchSelectionExecutor::check_supported(descriptor)
                        .map_err(|e| other_err!("BatchSelectionExecutor: {}", e))?;
                }
                ExecType::TypeAggregation | ExecType::TypeStreamAgg
                    if ed.get_aggregation().get_group_by().is_empty() =>
                {
                    let descriptor = ed.get_aggregation();
                    BatchSimpleAggregationExecutor::check_supported(descriptor)
                        .map_err(|e| other_err!("BatchSimpleAggregationExecutor: {}", e))?;
                }
                ExecType::TypeAggregation => {
                    let descriptor = ed.get_aggregation();
                    if BatchFastHashAggregationExecutor::check_supported(descriptor).is_err() {
                        BatchSlowHashAggregationExecutor::check_supported(descriptor)
                            .map_err(|e| other_err!("BatchSlowHashAggregationExecutor: {}", e))?;
                    }
                }
                ExecType::TypeStreamAgg => {
                    // Note: We won't check whether the source of stream aggregation is in order.
                    //       It is undefined behavior if the source is unordered.
                    let descriptor = ed.get_aggregation();
                    BatchStreamAggregationExecutor::check_supported(descriptor)
                        .map_err(|e| other_err!("BatchStreamAggregationExecutor: {}", e))?;
                }
                ExecType::TypeLimit => {}
                ExecType::TypeTopN => {
                    let descriptor = ed.get_top_n();
                    BatchTopNExecutor::check_supported(descriptor)
                        .map_err(|e| other_err!("BatchTopNExecutor: {}", e))?;
                }
                ExecType::TypeProjection => {
                    let descriptor = ed.get_projection();
                    BatchProjectionExecutor::check_supported(descriptor)
                        .map_err(|e| other_err!("BatchProjectionExecutor: {}", e))?;
                }
                ExecType::TypeIndexLookUp => {
                    let descriptor = ed.get_index_lookup();
                    BatchIndexLookUpExecutor::check_supported(descriptor)
                        .map_err(|e| other_err!("BatchIndexLookUpExecutor: {}", e))?;
                }
                ExecType::TypeJoin => {
                    return Err(other_err!("Join executor not implemented"));
                }
                ExecType::TypeKill => {
                    return Err(other_err!("Kill executor not implemented"));
                }
                ExecType::TypeExchangeSender => {
                    return Err(other_err!("ExchangeSender executor not implemented"));
                }
                ExecType::TypeExchangeReceiver => {
                    return Err(other_err!("ExchangeReceiver executor not implemented"));
                }
                ExecType::TypePartitionTableScan => {
                    return Err(other_err!("PartitionTableScan executor not implemented"));
                }
                ExecType::TypeSort => {
                    return Err(other_err!("Sort executor not implemented"));
                }
                ExecType::TypeWindow => {
                    return Err(other_err!("Window executor not implemented"));
                }
                ExecType::TypeExpand => {
                    return Err(other_err!("Expand executor not implemented"));
                }
                ExecType::TypeExpand2 => {
                    return Err(other_err!("Expand2 executor not implemented"));
                }
                ExecType::TypeBroadcastQuery => {
                    return Err(other_err!("TypeBroadcastQuery executor not implemented"));
                }
                ExecType::TypeCteSink => {
                    return Err(other_err!("TypeCteSink executor not implemented"));
                }
                ExecType::TypeCteSource => {
                    return Err(other_err!("TypeCteSource executor not implemented"));
                }
                ExecType::TypeExplainForConnection => {
                    return Err(other_err!("ExplainForConnection executor not implemented"));
                }
            }
        }

        Ok(())
    }
}

#[inline]
fn is_arrow_encodable<'a>(mut schema: impl Iterator<Item = &'a FieldType>) -> bool {
    schema.all(|schema| EvalType::try_from(schema.as_accessor().tp()).is_ok())
}

#[inline]
fn is_executor_under_parent_tp<'a>(
    under_tp: ExecType,
    mut executor: &'a tipb::Executor,
    mut executor_index: usize,
    mut left_executors: &'a [tipb::Executor],
) -> Result<bool> {
    while !left_executors.is_empty() {
        let mut parent_idx = executor.get_parent_idx() as usize;
        if parent_idx > 0 {
            // parent_idx > 0 indicates the parent id is explicitly specified,
            // otherwise `parent_idx == 0` means to use the next executor as parent.
            if parent_idx <= executor_index || parent_idx > left_executors.len() + executor_index {
                return Err(other_err!(
                    "invalid parent index: {}, for executor with index: {}, executors len: {}",
                    parent_idx,
                    executor_index,
                    left_executors.len() + executor_index + 1
                ));
            }

            // set the parent index to the index in left_executors
            parent_idx = parent_idx - executor_index - 1;
        }

        let parent = &left_executors[parent_idx];
        if parent.get_tp() == under_tp {
            return Ok(true);
        }

        executor = parent;
        executor_index += parent_idx + 1;
        left_executors = &left_executors[parent_idx + 1..];
    }
    Ok(false)
}

/// Returns whether the executor tree can safely continue execution from only
/// a scanned key range. Assumes the first descriptor in the DAG plan is the
/// leaf scan executor (TableScan or IndexScan), which is the standard
/// leaf-to-root ordering used by TiDB.
fn can_resume_by_scanned_range_only(exec_descriptors: &[tipb::Executor]) -> bool {
    let Some((scan, rest)) = exec_descriptors.split_first() else {
        return false;
    };
    if !matches!(
        scan.get_tp(),
        ExecType::TypeTableScan | ExecType::TypeIndexScan
    ) {
        return false;
    }
    rest.iter().all(|ed| {
        matches!(
            ed.get_tp(),
            ExecType::TypeSelection | ExecType::TypeProjection
        )
    })
}

#[allow(clippy::explicit_counter_loop)]
pub fn build_executors<S: Storage + 'static, F: KvFormat>(
    executor_descriptors: Vec<tipb::Executor>,
    intermediate_output_descriptors: &[tipb::IntermediateOutputChannel],
    storage: S,
    extra_storage_accessor: Option<impl RegionStorageAccessor<Storage = S> + 'static>,
    ranges: Vec<KeyRange>,
    config: Arc<EvalConfig>,
    is_scanned_range_aware: bool,
    is_streaming: bool,
) -> Result<Box<dyn BatchExecutor<StorageStats = S::Statistics>>> {
    let executors_len = executor_descriptors.len();
    // A TopN with `limit <= paging_size` returns nothing until its input ends,
    // and then reports `Drain` even if the input only stopped for paging. So
    // nothing below it may stop for paging.
    let last_buffering_top_n = config.paging_size.and_then(|paging_size| {
        executor_descriptors.iter().rposition(|ed| {
            ed.get_tp() == ExecType::TypeTopN
                && ed.get_top_n().get_partition_by().is_empty()
                && ed.get_top_n().get_limit() <= paging_size
        })
    });
    let mut executor_descriptors = executor_descriptors.into_iter();
    let mut first_ed = executor_descriptors
        .next()
        .ok_or_else(|| other_err!("No executors"))?;

    let mut summary_slot_index = 0;
    // Limit executor use this flag to check if its src is table/index scan.
    // Performance enhancement for plan like: limit 1 -> table/index scan.
    let mut is_src_scan_executor = true;

    let mut executor: Box<dyn BatchExecutor<StorageStats = S::Statistics>> = match first_ed.get_tp()
    {
        ExecType::TypeTableScan => {
            EXECUTOR_COUNT_METRICS.batch_table_scan.inc();

            let mut descriptor = first_ed.take_tbl_scan();
            let columns_info = descriptor.take_columns().into();
            let primary_column_ids = descriptor.take_primary_column_ids();
            let primary_prefix_column_ids = descriptor.take_primary_prefix_column_ids();

            Box::new(
                BatchTableScanExecutor::<_, F>::new(
                    storage,
                    config.clone(),
                    columns_info,
                    ranges,
                    primary_column_ids,
                    descriptor.get_desc(),
                    is_scanned_range_aware,
                    primary_prefix_column_ids,
                )?
                .collect_summary(summary_slot_index),
            )
        }
        ExecType::TypeIndexScan => {
            EXECUTOR_COUNT_METRICS.batch_index_scan.inc();

            let mut descriptor = first_ed.take_idx_scan();
            let columns_info = descriptor.take_columns().into();
            let primary_column_ids_len = descriptor.take_primary_column_ids().len();
            // If the table has a common handle and the index scan is under the
            // IndexLookUp, we need to fill extra_common_handle_keys in the
            // BatchExecuteResult which can be used by IndexLookUp.
            let fill_extra_common_handles = primary_column_ids_len > 0
                && is_executor_under_parent_tp(
                    ExecType::TypeIndexLookUp,
                    &first_ed,
                    0,
                    executor_descriptors.as_slice(),
                )?;

            Box::new(
                BatchIndexScanExecutor::<_, F>::new(
                    storage,
                    config.clone(),
                    columns_info,
                    ranges,
                    primary_column_ids_len,
                    descriptor.get_desc(),
                    descriptor.get_unique(),
                    is_scanned_range_aware,
                    fill_extra_common_handles,
                )?
                .collect_summary(summary_slot_index),
            )
        }
        _ => {
            return Err(other_err!(
                "Unexpected first executor {:?}",
                first_ed.get_tp()
            ));
        }
    };

    let mut next_parent_index = if first_ed.get_parent_idx() > 0 {
        first_ed.get_parent_idx() as usize
    } else {
        1
    };

    let mut children = vec![];
    for item in executor_descriptors.enumerate() {
        summary_slot_index += 1;
        if summary_slot_index != next_parent_index {
            if children.is_empty() {
                children.reserve(next_parent_index - summary_slot_index);
            }
            children.push(item);
            continue;
        }

        let mut ed = item.1;
        // A streaming request doesn't page, and would take the stop as the end
        // of the stream.
        let stop_for_paging =
            !is_streaming && last_buffering_top_n.is_none_or(|i| i < summary_slot_index);

        executor = match ed.get_tp() {
            ExecType::TypeSelection => {
                EXECUTOR_COUNT_METRICS.batch_selection.inc();

                Box::new(
                    BatchSelectionExecutor::new(
                        config.clone(),
                        executor,
                        ed.take_selection().take_conditions().into(),
                    )?
                    .collect_summary(summary_slot_index),
                )
            }
            ExecType::TypeProjection => {
                EXECUTOR_COUNT_METRICS.batch_projection.inc();

                Box::new(
                    BatchProjectionExecutor::new(
                        config.clone(),
                        executor,
                        ed.take_projection().take_exprs().into(),
                    )?
                    .collect_summary(summary_slot_index),
                )
            }
            ExecType::TypeAggregation | ExecType::TypeStreamAgg
                if ed.get_aggregation().get_group_by().is_empty() =>
            {
                EXECUTOR_COUNT_METRICS.batch_simple_aggr.inc();

                Box::new(
                    BatchSimpleAggregationExecutor::new(
                        config.clone(),
                        executor,
                        ed.mut_aggregation().take_agg_func().into(),
                    )?
                    .collect_summary(summary_slot_index),
                )
            }
            ExecType::TypeAggregation => {
                if BatchFastHashAggregationExecutor::check_supported(ed.get_aggregation()).is_ok() {
                    EXECUTOR_COUNT_METRICS.batch_fast_hash_aggr.inc();

                    Box::new(
                        BatchFastHashAggregationExecutor::new(
                            config.clone(),
                            executor,
                            ed.mut_aggregation().take_group_by().into(),
                            ed.mut_aggregation().take_agg_func().into(),
                        )?
                        .collect_summary(summary_slot_index),
                    )
                } else {
                    EXECUTOR_COUNT_METRICS.batch_slow_hash_aggr.inc();

                    Box::new(
                        BatchSlowHashAggregationExecutor::new(
                            config.clone(),
                            executor,
                            ed.mut_aggregation().take_group_by().into(),
                            ed.mut_aggregation().take_agg_func().into(),
                        )?
                        .collect_summary(summary_slot_index),
                    )
                }
            }
            ExecType::TypeStreamAgg => {
                EXECUTOR_COUNT_METRICS.batch_stream_aggr.inc();

                Box::new(
                    BatchStreamAggregationExecutor::new(
                        config.clone(),
                        executor,
                        ed.mut_aggregation().take_group_by().into(),
                        ed.mut_aggregation().take_agg_func().into(),
                    )?
                    .collect_summary(summary_slot_index),
                )
            }
            ExecType::TypeLimit => {
                EXECUTOR_COUNT_METRICS.batch_limit.inc();

                let mut d = ed.take_limit();

                // If there is partition_by field in Limit, we treat it as a
                // partitionTopN without order_by.
                // todo: refine those logics.
                let partition_by = d
                    .take_partition_by()
                    .into_iter()
                    .map(|mut item| item.take_expr())
                    .collect_vec();

                if partition_by.is_empty() {
                    if !d.get_truncate_key_expr().is_empty() {
                        Box::new(
                            BatchLimitExecutor::new_rank_limit(
                                executor,
                                d.get_limit() as usize,
                                is_src_scan_executor,
                                config.clone(),
                                d.get_truncate_key_expr().into(),
                            )?
                            .collect_summary(summary_slot_index),
                        )
                    } else {
                        Box::new(
                            BatchLimitExecutor::new(
                                executor,
                                d.get_limit() as usize,
                                is_src_scan_executor,
                            )?
                            .collect_summary(summary_slot_index),
                        )
                    }
                } else {
                    Box::new(
                        BatchPartitionTopNExecutor::new(
                            config.clone(),
                            executor,
                            partition_by,
                            vec![],
                            vec![],
                            d.get_limit() as usize,
                            stop_for_paging,
                        )?
                        .collect_summary(summary_slot_index),
                    )
                }
            }
            ExecType::TypeTopN => {
                EXECUTOR_COUNT_METRICS.batch_top_n.inc();

                let mut d = ed.take_top_n();
                let order_bys = d.get_order_by().len();
                let mut order_exprs_def = Vec::with_capacity(order_bys);
                let mut order_is_desc = Vec::with_capacity(order_bys);
                for mut item in d.take_order_by().into_iter() {
                    order_exprs_def.push(item.take_expr());
                    order_is_desc.push(item.get_desc());
                }
                let partition_by = d
                    .take_partition_by()
                    .into_iter()
                    .map(|mut item| item.take_expr())
                    .collect_vec();

                if partition_by.is_empty() {
                    Box::new(
                        BatchTopNExecutor::new(
                            config.clone(),
                            executor,
                            order_exprs_def,
                            order_is_desc,
                            d.get_limit() as usize,
                        )?
                        .collect_summary(summary_slot_index),
                    )
                } else {
                    Box::new(
                        BatchPartitionTopNExecutor::new(
                            config.clone(),
                            executor,
                            partition_by,
                            order_exprs_def,
                            order_is_desc,
                            d.get_limit() as usize,
                            stop_for_paging,
                        )?
                        .collect_summary(summary_slot_index),
                    )
                }
            }
            ExecType::TypeIndexLookUp => {
                EXECUTOR_COUNT_METRICS.batch_index_lookup.inc();
                if children.len() != 1 {
                    return Err(other_err!(
                        "IndexLookUp should have one child executor, but got {}",
                        children.len()
                    ));
                }

                let (_, mut child) = children.pop().unwrap();
                if child.get_tp() != ExecType::TypeTableScan {
                    return Err(other_err!(
                        "IndexLookup's child should be TableScan, but got {:?}",
                        child.get_tp()
                    ));
                }

                let channel_ids = intermediate_output_descriptors
                    .iter()
                    .enumerate()
                    .filter(|(_, ch)| {
                        ch.has_executor_idx() && ch.get_executor_idx() == summary_slot_index as u32
                    })
                    .map(|(i, _)| i)
                    .collect_vec();
                if channel_ids.len() != 1 {
                    return Err(other_err!(
                        "IndexLookup should have exactly one intermediate output channel, but got {}, {:?}",
                        channel_ids.len(),
                        channel_ids
                    ));
                }

                let tbl_scan = child.take_tbl_scan();
                let is_common_handle = !tbl_scan.get_primary_column_ids().is_empty();
                let options = BuildIndexLookUpExecutorOptions {
                    config: config.clone(),
                    src: executor,
                    index_lookup: ed.take_index_lookup(),
                    tbl_scan,
                    accessor: extra_storage_accessor.clone(),
                    intermediate_channel_index: channel_ids[0],
                    table_scan_child_index: summary_slot_index - 1,
                };

                if is_common_handle {
                    let e = build_index_lookup_executor::<_, CommonHandle, F, _, _>(options)?
                        .collect_summary(summary_slot_index);
                    Box::new(e)
                } else {
                    let e = build_index_lookup_executor::<_, IntHandle, F, _, _>(options)?
                        .collect_summary(summary_slot_index);
                    Box::new(e)
                }
            }
            _ => {
                return Err(other_err!(
                    "Unexpected non-first executor {:?}",
                    ed.get_tp()
                ));
            }
        };

        if !children.is_empty() {
            return Err(other_err!(
                "Children not handled for executor: {:?}, index: {}",
                ed.get_tp(),
                summary_slot_index
            ));
        }

        next_parent_index = match ed.get_parent_idx() as usize {
            // 0 means the natural next executor.
            0 => summary_slot_index + 1,
            parent_idx if parent_idx > summary_slot_index && parent_idx < executors_len => {
                parent_idx
            }
            parent_idx => {
                return Err(other_err!(
                    "Invalid parent index: {} for executor at index {}",
                    parent_idx,
                    summary_slot_index
                ));
            }
        };

        is_src_scan_executor = false;
    }

    Ok(executor)
}

impl<SS: 'static> BatchExecutorsRunner<SS> {
    pub fn from_request<S: Storage<Statistics = SS> + 'static, F: KvFormat>(
        mut req: DagRequest,
        ranges: Vec<KeyRange>,
        storage: S,
        extra_storage_accessor: Option<impl RegionStorageAccessor<Storage = S> + 'static>,
        deadline: Deadline,
        stream_row_limit: usize,
        is_streaming: bool,
        paging_size: Option<u64>,
        max_keys_read: Option<u64>,
        paging_size_bytes: Option<u64>,
        quota_limiter: Arc<QuotaLimiter>,
    ) -> Result<Self> {
        let executors_len = req.get_executors().len();
        let collect_exec_summary = req.get_collect_execution_summaries();
        let paging_size_bytes = if paging_size_bytes.is_some()
            && !can_resume_by_scanned_range_only(req.get_executors())
        {
            // Range-only resume is safe for scan + stateless operators, but not
            // for executors with cross-batch state (aggregation, TopN, Limit,
            // IndexLookUp, etc.): stopping outside one would drop rows already
            // buffered into in-memory state when the next page rebuilds the tree
            // from the returned range. Treat unknown executor types as unsafe.
            // (Unlike paging_size/max_keys_read, which degrade IndexLookUp via
            // force_no_index_lookup; here we just drop the budget and keep the
            // pushdown.)
            //
            // TODO(@JmPotato): emit a metric/log when the budget is dropped, to
            // tell "drained naturally" from "gated off" when debugging RU
            // pre-charging.
            None
        } else {
            paging_size_bytes
        };
        let mut config = EvalConfig::from_request(&req)?;
        config.paging_size = paging_size;
        config.max_keys_read = max_keys_read;
        let config = Arc::new(config);
        let intermediate_output_descriptors = req.take_intermediate_output_channels();
        let out_most_executor = build_executors::<_, F>(
            req.take_executors().into(),
            &intermediate_output_descriptors,
            storage,
            extra_storage_accessor,
            ranges,
            config.clone(),
            // `continuable` = true tells the executor tree to track the scanned
            // range so that the caller can resume from where scanning stopped.
            // Required whenever the runner may return a partial result:
            //   - streaming: caller fetches multiple pages
            //   - paging: paging_size limits rows per page
            //   - paging_size_bytes: byte budget may stop the scan early
            // If none of these apply the executor can skip range tracking.
            is_streaming || paging_size.is_some() || paging_size_bytes.is_some(),
            is_streaming,
        )?;

        let req_encode_type = req.get_encode_type();
        let get_encode_type_with_check =
            |schema: &[FieldType], output_offsets: &[u32]| -> Result<EncodeType> {
                // Check output offsets
                let schema_len = schema.len();
                for offset in output_offsets {
                    if (*offset as usize) >= schema_len {
                        return Err(other_err!(
                            "Invalid output offset (schema has {} columns, access index {})",
                            schema_len,
                            offset
                        ));
                    }
                }

                // Only check output schema field types
                let new_schema = output_offsets.iter().map(|&i| &schema[i as usize]);
                Ok(if !is_arrow_encodable(new_schema) {
                    EncodeType::TypeDefault
                } else {
                    req_encode_type
                })
            };

        let output_offsets = req.take_output_offsets();
        let encode_type = get_encode_type_with_check(out_most_executor.schema(), &output_offsets)?;
        let exec_stats = ExecuteStats::new(executors_len);
        let intermediate_channels = if !intermediate_output_descriptors.is_empty() {
            let mut channels = Vec::with_capacity(intermediate_output_descriptors.len());
            for (idx, mut ch) in intermediate_output_descriptors.into_iter().enumerate() {
                if !ch.has_executor_idx() || ch.get_executor_idx() >= executors_len as u32 {
                    return Err(other_err!(
                        "Invalid intermediate output channel idx: {}, executors len: {}",
                        if ch.has_executor_idx() {
                            format!("{}", ch.get_executor_idx())
                        } else {
                            "None".to_string()
                        },
                        executors_len
                    ));
                }

                let schema = out_most_executor.intermediate_schema(idx)?.to_vec();
                let encode_type = get_encode_type_with_check(&schema, ch.get_output_offsets())?;
                let output_offsets = ch.take_output_offsets();
                channels.push(IntermediateOutputChannel {
                    encode_type,
                    output_offsets,
                    schema,
                });
            }
            channels
        } else {
            vec![]
        };

        Ok(Self {
            deadline,
            out_most_executor,
            output_offsets,
            config,
            collect_exec_summary,
            exec_stats,
            stream_row_limit,
            encode_type,
            paging_size,
            max_keys_read,
            stopped_by_max_keys_read: false,
            paging_size_bytes,
            quota_limiter,
            intermediate_channels,
            reserved_intermediate_results: None,
        })
    }

    fn batch_initial_size() -> usize {
        fail_point!("copr_batch_initial_size", |r| r
            .map_or(1, |e| e.parse().unwrap()));
        BATCH_INITIAL_SIZE
    }

    #[inline]
    fn set_response_intermediate_outputs(
        &self,
        sel_resp: &mut SelectResponse,
        chunks: Vec<Vec<Chunk>>,
    ) {
        sel_resp.set_intermediate_outputs(
            self.intermediate_channels
                .iter()
                .zip(chunks)
                .map(|(ch, chunks)| {
                    let mut inter_output = tipb::IntermediateOutput::default();
                    inter_output.set_encode_type(ch.encode_type);
                    inter_output.set_chunks(chunks.into());
                    inter_output
                })
                .collect(),
        )
    }

    /// handle_request returns the response of selection and an optional range,
    /// only paging request will return Some(IntervalRange),
    /// this should be used when calculating ranges of the next batch.
    /// IntervalRange records whole range scanned though there are gaps in multi
    /// ranges. e.g.: [(k1 -> k2), (k4 -> k5)] may got response (k1, k2, k4)
    /// with IntervalRange like (k1, k4).
    pub async fn handle_request(&mut self) -> Result<(SelectResponse, Option<IntervalRange>)> {
        let mut chunks = vec![];
        let mut batch_size = Self::batch_initial_size();
        let mut warnings = self.config.new_eval_warnings();
        let mut ctx = EvalContext::new(self.config.clone());
        let mut record_all = 0;
        // Running total of physical KV keys scanned (sum of scanned_rows_per_range),
        // used for max_keys_read enforcement.
        let mut scanned_keys_total: u64 = 0;
        // Running total of MVCC scanned bytes (processed_size) from the storage
        // layer, peeked via peek_scanned_bytes_sum for paging_size_bytes.
        let mut scanned_bytes_all: usize = 0;
        let mut intermediate_output_chunks = if self.intermediate_channels.is_empty() {
            vec![]
        } else {
            iter::repeat_with(Vec::new)
                .take(self.intermediate_channels.len())
                .collect_vec()
        };

        self.stopped_by_max_keys_read = false;

        loop {
            let mut chunk = Chunk::default();
            let mut sample = self.quota_limiter.new_sample(true);
            // Ask for at most remaining budget + 1 rows, so a streaming pipeline
            // reads at most one key past it (aggregation and TopN still pull
            // BATCH_MAX_SIZE rows from their child).
            let scan_rows = match self.max_keys_read {
                Some(m) => {
                    let remaining = m.saturating_add(1).saturating_sub(scanned_keys_total);
                    batch_size.min(remaining.max(1).try_into().unwrap_or(usize::MAX))
                }
                None => batch_size,
            };
            let (drained, record_len, read_bytes_len) = {
                let (cpu_time, res) = sample
                    .observe_cpu_async(self.internal_handle_request(
                        false,
                        scan_rows,
                        &mut chunk,
                        &mut intermediate_output_chunks,
                        &mut warnings,
                        &mut ctx,
                    ))
                    .await;
                sample.add_cpu_time(cpu_time);
                res?
            };

            if read_bytes_len > 0 {
                sample.add_read_bytes(read_bytes_len);
            }

            let quota_delay = self.quota_limiter.consume_sample(sample, true).await;
            if !quota_delay.is_zero() {
                NON_TXN_COMMAND_THROTTLE_TIME_COUNTER_VEC_STATIC
                    .get(ThrottleType::dag)
                    .inc_by(quota_delay.as_micros() as u64);
            }

            if record_len > 0 {
                record_all += record_len;
            }

            // When max_keys_read is active, peek at accumulated scanned rows without
            // draining scanner state, so collect_exec_stats can still be called once
            // at the end of the loop.
            //
            // For IndexLookUp pushdown, the buffered index-then-table-fetch
            // pipeline would make this counter under-report. We dodge that by
            // disabling IndexLookUp pushdown when max_keys_read is set
            // (see BatchIndexLookUpExecutor::new force_no_index_lookup guard).
            if self.max_keys_read.is_some() {
                scanned_keys_total = self.out_most_executor.peek_scanned_rows_sum() as u64;
            }

            // Likewise peek the accumulated scanned bytes (MVCC processed_size:
            // encoded key + value) for paging_size_bytes without draining state.
            if self.paging_size_bytes.is_some() {
                scanned_bytes_all = self.out_most_executor.peek_scanned_bytes_sum();
            }

            if chunk.has_rows_data() {
                chunks.push(chunk);
            }

            let paging_stop = self.paging_size.is_some_and(|p| record_all >= p as usize)
                || self
                    .paging_size_bytes
                    .is_some_and(|p| scanned_bytes_all >= p as usize);
            // Exceeded, not reached: a scan ending exactly at the budget completes.
            let budget_stop = self.max_keys_read.is_some_and(|m| scanned_keys_total > m);
            if drained.stop() || paging_stop || budget_stop {
                // An exceeded budget wins over a drain or paging stop in the same
                // batch, so an over-budget result is never returned or cached.
                self.stopped_by_max_keys_read = budget_stop;
                self.out_most_executor
                    .collect_exec_stats(&mut self.exec_stats);
                tidb_query_common::metrics::record_coprocessor_executor_iterations(
                    self.exec_stats
                        .summary_per_executor
                        .iter()
                        .map(|s| s.num_iterations as u64)
                        .sum(),
                );
                let range = if drained == BatchExecIsDrain::Drain || self.stopped_by_max_keys_read {
                    None
                } else if self.paging_size.is_some() || self.paging_size_bytes.is_some() {
                    // It's not allowed to stop paging when BatchExecIsDrain::PagingDrain.
                    // Return the scanned range whenever the scan stopped early due to a
                    // paging row/byte budget, so the caller can resume.
                    Some(self.out_most_executor.take_scanned_range())
                } else {
                    None
                };

                let mut sel_resp = SelectResponse::default();
                sel_resp.set_encode_type(self.encode_type);
                // Built here instead of returning an evaluate error, which would
                // drop output_counts and execution summaries (EXPLAIN ANALYZE).
                if self.stopped_by_max_keys_read {
                    sel_resp.mut_error().set_code(ERR_MAX_KEYS_READ_EXCEEDED);
                    sel_resp
                        .mut_error()
                        .set_msg(ERR_MAX_KEYS_READ_EXCEEDED_MSG.to_owned());
                } else {
                    sel_resp.set_chunks(chunks.into());
                    if !self.intermediate_channels.is_empty() {
                        self.set_response_intermediate_outputs(
                            &mut sel_resp,
                            intermediate_output_chunks,
                        );
                    }
                }

                // TODO: output_counts should not be i64. Let's fix it in Coprocessor DAG V2.
                sel_resp.set_output_counts(
                    self.exec_stats
                        .scanned_rows_per_range
                        .iter()
                        .map(|v| *v as i64)
                        .collect(),
                );

                if self.collect_exec_summary {
                    let summaries = self
                        .exec_stats
                        .summary_per_executor
                        .iter()
                        .map(|summary| {
                            let mut ret = ExecutorExecutionSummary::default();
                            ret.set_num_iterations(summary.num_iterations as u64);
                            ret.set_num_produced_rows(summary.num_produced_rows as u64);
                            ret.set_time_processed_ns(summary.time_processed_ns as u64);
                            ret
                        })
                        .collect::<Vec<_>>();
                    sel_resp.set_execution_summaries(summaries.into());
                }

                sel_resp.set_warnings(warnings.warnings.into());
                sel_resp.set_warning_count(warnings.warning_cnt as i64);
                return Ok((sel_resp, range));
            }

            // Grow batch size
            grow_batch_size(&mut batch_size);
        }
    }

    pub async fn handle_streaming_request(
        &mut self,
    ) -> Result<(Option<(StreamResponse, IntervalRange)>, bool)> {
        if !self.intermediate_channels.is_empty() {
            return Err(other_err!(
                "Intermediate result is not supported in streaming request"
            ));
        }

        let mut warnings = self.config.new_eval_warnings();

        let (mut record_len, mut is_drained) = (0, false);
        let mut chunk = Chunk::default();
        let mut ctx = EvalContext::new(self.config.clone());
        let batch_size = self.stream_row_limit.min(BATCH_MAX_SIZE);

        // record count less than batch size and is not drained
        while record_len < self.stream_row_limit && !is_drained {
            let mut current_chunk = Chunk::default();
            // TODO: Streaming coprocessor on TiKV is just not enabled in TiDB now.
            let (drained, len, _) = self
                .internal_handle_request(
                    true,
                    batch_size.min(self.stream_row_limit - record_len),
                    &mut current_chunk,
                    &mut [],
                    &mut warnings,
                    &mut ctx,
                )
                .await?;
            chunk
                .mut_rows_data()
                .extend_from_slice(current_chunk.get_rows_data());
            record_len += len;
            is_drained = drained.stop();
        }

        if !is_drained || record_len > 0 {
            let range = self.out_most_executor.take_scanned_range();
            return self
                .make_stream_response(chunk, warnings)
                .map(|r| (Some((r, range)), is_drained));
        }
        Ok((None, true))
    }

    pub fn collect_storage_stats(&mut self, dest: &mut SS) {
        self.out_most_executor.collect_storage_stats(dest);
    }

    pub fn can_be_cached(&self) -> bool {
        !self.stopped_by_max_keys_read && self.out_most_executor.can_be_cached()
    }

    pub fn collect_scan_summary(&mut self, dest: &mut ExecSummary) {
        // Get the first executor which is always the scan executor
        if let Some(exec_stat) = self.exec_stats.summary_per_executor.first() {
            dest.clone_from(exec_stat);
        }
    }

    #[inline]
    fn consume_and_encode_intermediate_results(
        &mut self,
        chunks: &mut [Vec<Chunk>],
        ctx: &mut EvalContext,
        is_streaming: bool,
    ) -> Result<(usize, usize)> {
        if self.reserved_intermediate_results.is_none() {
            self.reserved_intermediate_results = Some(
                iter::repeat_with(Vec::new)
                    .take(self.intermediate_channels.len())
                    .collect(),
            );
        }

        let reserved_intermediate_results = self.reserved_intermediate_results.as_mut().unwrap();
        let mut intermediate_record_len = 0;
        let mut chk_byte_size = 0;
        self.out_most_executor
            .consume_and_fill_intermediate_results(reserved_intermediate_results)?;
        for (i, results) in reserved_intermediate_results.iter_mut().enumerate() {
            if results.is_empty() {
                continue;
            }

            let ch = &self.intermediate_channels[i];
            for mut r in results.drain(..) {
                let local_rows_len = r.logical_rows.len();
                if local_rows_len > 0 {
                    let mut chk = Chunk::default();
                    encode_result_to_chunk(
                        ctx,
                        is_streaming,
                        ch.encode_type,
                        &ch.schema,
                        &ch.output_offsets,
                        &mut r,
                        &mut chk,
                    )?;
                    intermediate_record_len += local_rows_len;
                    chk_byte_size += chk.get_rows_data().len();
                    chunks[i].push(chk);
                }
            }
        }
        Ok((intermediate_record_len, chk_byte_size))
    }

    async fn internal_handle_request(
        &mut self,
        is_streaming: bool,
        batch_size: usize,
        chunk: &mut Chunk,
        intermediate_chunks: &mut [Vec<Chunk>],
        warnings: &mut EvalWarnings,
        ctx: &mut EvalContext,
    ) -> Result<(BatchExecIsDrain, usize, usize)> {
        let mut record_len = 0;
        let mut read_bytes_len = 0;

        self.deadline.check()?;

        let mut result = self.out_most_executor.next_batch(batch_size).await;
        let is_drained = match result.is_drained {
            Err(err) => return Err(err),
            Ok(is_drained) => is_drained,
        };

        if !result.logical_rows.is_empty() {
            assert_eq!(
                result.physical_columns.columns_len(),
                self.out_most_executor.schema().len()
            );
            encode_result_to_chunk(
                ctx,
                is_streaming,
                self.encode_type,
                self.out_most_executor.schema(),
                &self.output_offsets,
                &mut result,
                chunk,
            )?;
            record_len += result.logical_rows.len();
            if chunk.has_rows_data() {
                read_bytes_len += chunk.get_rows_data().len();
            }
        }

        warnings.merge(&mut result.warnings);
        if !self.intermediate_channels.is_empty() {
            let (r_len, bytes_len) = self.consume_and_encode_intermediate_results(
                intermediate_chunks,
                ctx,
                is_streaming,
            )?;
            record_len += r_len;
            read_bytes_len += bytes_len;
        }
        Ok((is_drained, record_len, read_bytes_len))
    }

    fn make_stream_response(
        &mut self,
        chunk: Chunk,
        warnings: EvalWarnings,
    ) -> Result<StreamResponse> {
        self.out_most_executor
            .collect_exec_stats(&mut self.exec_stats);
        tidb_query_common::metrics::record_coprocessor_executor_iterations(
            self.exec_stats
                .summary_per_executor
                .iter()
                .map(|s| s.num_iterations as u64)
                .sum(),
        );

        let mut s_resp = StreamResponse::default();
        s_resp.set_data(box_try!(chunk.write_to_bytes()));

        s_resp.set_output_counts(
            self.exec_stats
                .scanned_rows_per_range
                .iter()
                .map(|v| *v as i64)
                .collect(),
        );

        s_resp.set_warnings(warnings.warnings.into());
        s_resp.set_warning_count(warnings.warning_cnt as i64);

        self.exec_stats.clear();

        Ok(s_resp)
    }
}

#[inline]
fn encode_result_to_chunk(
    ctx: &mut EvalContext,
    is_streaming: bool,
    encode_type: EncodeType,
    schema: &[FieldType],
    output_offsets: &[u32],
    result: &mut BatchExecuteResult,
    chunk: &mut Chunk,
) -> Result<()> {
    let data = chunk.mut_rows_data();
    // Although `schema()` can be deeply nested, it is ok since we process data in
    // batch.
    if is_streaming || encode_type == EncodeType::TypeDefault {
        data.reserve(
            result
                .physical_columns
                .maximum_encoded_size(&result.logical_rows, output_offsets),
        );
        result
            .physical_columns
            .encode(&result.logical_rows, output_offsets, schema, data, ctx)?;
    } else {
        data.reserve(
            result
                .physical_columns
                .maximum_encoded_size_chunk(&result.logical_rows, output_offsets),
        );
        result.physical_columns.encode_chunk(
            &result.logical_rows,
            output_offsets,
            schema,
            data,
            ctx,
        )?;
    }

    Ok(())
}

#[inline]
fn batch_grow_factor() -> usize {
    fail_point!("copr_batch_grow_size", |r| r
        .map_or(1, |e| e.parse().unwrap()));
    BATCH_GROW_FACTOR
}

#[inline]
fn grow_batch_size(batch_size: &mut usize) {
    if *batch_size < BATCH_MAX_SIZE {
        *batch_size *= batch_grow_factor();
        if *batch_size > BATCH_MAX_SIZE {
            *batch_size = BATCH_MAX_SIZE
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{any::type_name, time::Duration};

    use api_version::ApiV1;
    use futures::executor::block_on;
    use kvproto::metapb::Region;
    use tidb_query_common::{
        execute_stats::ExecSummaryCollectorEnabled,
        storage::{StubAccessor, test_fixture::FixtureStorage},
    };
    use tidb_query_datatype::{
        FieldTypeTp,
        codec::{
            Datum,
            batch::LazyBatchColumnVec,
            chunk,
            data_type::{Real, VectorValue},
            datum,
            mysql::{Time, TimeType},
            table,
        },
        expr::{Flag, SqlMode},
    };
    use tipb::*;
    use tipb_helper::ExprDefBuilder;

    use super::*;
    use crate::{
        index_lookup_executor::{AccessorTableTaskIterBuilder, IndexLayout, TableScanParams},
        interface::WithSummaryCollector,
        util::{
            mock_executor::{MockExecutor, MockRegionStorageAccessor, MockStorage},
            scan_executor::field_type_from_column_info,
        },
    };

    fn check_chunk(
        ctx: &mut EvalContext,
        expect_rows: Vec<Vec<Datum>>,
        chk: Chunk,
        field_types: &[FieldType],
        encode_type: EncodeType,
    ) {
        let mut expect_rows_iter = expect_rows.into_iter();
        let mut rows_data = chk.get_rows_data();
        assert!(!rows_data.is_empty());
        match encode_type {
            EncodeType::TypeDefault => {
                let mut datum_iter = datum::decode(&mut rows_data).unwrap().into_iter();
                for expect_row in expect_rows_iter {
                    let mut actual_row = Vec::with_capacity(field_types.len());
                    for field_type in field_types {
                        let mut datum = datum_iter.next().unwrap();
                        if field_type.tp() == FieldTypeTp::Date
                            || field_type.tp() == FieldTypeTp::DateTime
                            || field_type.tp() == FieldTypeTp::Timestamp
                        {
                            if let Datum::U64(n) = &mut datum {
                                let t = Time::from_packed_u64(
                                    ctx,
                                    *n,
                                    TimeType::try_from(field_type.tp()).unwrap(),
                                    0,
                                )
                                .unwrap();
                                datum = Datum::Time(t);
                            } else {
                                panic!("expect u64, got {:?}", datum);
                            }
                        }
                        actual_row.push(datum);
                    }
                    assert_eq!(expect_row, actual_row);
                }
                assert!(datum_iter.next().is_none());
            }
            EncodeType::TypeChunk => {
                let rows = chunk::Chunk::decode_for_test(&mut rows_data, field_types).unwrap();
                let row_iter = chunk::RowIterator::new(&rows);
                for row in row_iter {
                    assert_eq!(row.len(), field_types.len());
                    let actual_row = (0..field_types.len())
                        .map(|i| row.get_datum(i, &field_types[i]).unwrap())
                        .collect_vec();
                    let expect_row = expect_rows_iter.next().unwrap();
                    assert_eq!(expect_row, actual_row);
                }
                assert!(expect_rows_iter.next().is_none());
            }
            _ => {
                panic!("unsupported encode type {:?}", encode_type);
            }
        }
    }

    type BoxedExecutor = Box<dyn BatchExecutor<StorageStats = ()>>;

    type IndexScanExecutor = BatchIndexScanExecutor<MockStorage, ApiV1>;

    fn index_scan_descriptor(
        table_id: i64,
        index_id: i64,
        columns_info: Vec<ColumnInfo>,
    ) -> Executor {
        let mut exec = Executor::default();
        exec.set_tp(ExecType::TypeIndexScan);
        let mut idx_scan = IndexScan::default();
        idx_scan.set_table_id(table_id);
        idx_scan.set_index_id(index_id);
        idx_scan.set_columns(columns_info.into());
        exec.set_idx_scan(idx_scan);
        exec
    }

    fn table_scan_descriptor(table_id: i64, columns_info: Vec<ColumnInfo>) -> Executor {
        let mut exec = Executor::default();
        exec.set_tp(ExecType::TypeTableScan);
        let mut tbl_scan = TableScan::default();
        tbl_scan.set_table_id(table_id);
        tbl_scan.set_columns(columns_info.into());
        exec.set_tbl_scan(tbl_scan);
        exec
    }

    type IndexLookupExecutor = BatchIndexLookUpExecutor<
        MockStorage,
        BoxedExecutor,
        AccessorTableTaskIterBuilder<MockRegionStorageAccessor, IntHandle>,
        ApiV1,
    >;

    fn index_lookup_descriptor(index_handle_offsets: Vec<u32>) -> Executor {
        use tipb::{ExecType, IndexLookUp};
        let mut exec = Executor::default();
        exec.set_tp(ExecType::TypeIndexLookUp);
        let mut idx_lookup = IndexLookUp::default();
        idx_lookup.set_index_handle_offsets(index_handle_offsets);
        exec.set_index_lookup(idx_lookup);
        exec
    }

    type LimitExecutor = BatchLimitExecutor<BoxedExecutor>;

    fn limit_descriptor(limit: u64) -> Executor {
        let mut exec = Executor::default();
        exec.set_tp(ExecType::TypeLimit);
        let mut limit_exec = Limit::default();
        limit_exec.set_limit(limit);
        exec.set_limit(limit_exec);
        exec
    }

    type SelectionExecutor = BatchSelectionExecutor<BoxedExecutor>;

    fn selection_descriptor(conditions: Vec<Expr>) -> Executor {
        let mut exec = Executor::default();
        exec.set_tp(ExecType::TypeSelection);
        let mut selection = Selection::default();
        selection.set_conditions(conditions.into());
        exec.set_selection(selection);
        exec
    }

    type ProjectionExecutor = BatchProjectionExecutor<BoxedExecutor>;

    fn projection_descriptor(exprs: Vec<Expr>) -> Executor {
        let mut exec = Executor::default();
        exec.set_tp(ExecType::TypeProjection);
        let mut projection = Projection::default();
        projection.set_exprs(exprs.into());
        exec.set_projection(projection);
        exec
    }

    fn aggregation_descriptor() -> Executor {
        let mut exec = Executor::default();
        exec.set_tp(ExecType::TypeAggregation);
        exec.set_aggregation(Aggregation::default());
        exec
    }

    fn top_n_descriptor() -> Executor {
        let mut exec = Executor::default();
        exec.set_tp(ExecType::TypeTopN);
        exec.set_top_n(TopN::default());
        exec
    }

    #[test]
    fn test_paging_partition_top_n_under_top_n() {
        const TABLE_ID: i64 = 1;
        const ROWS: i64 = 3000;
        const PAGING_SIZE: u64 = 4;

        // Rows are (handle, partition, value). Two rows per partition, and the
        // values decrease, so the smallest ones are scanned last.
        let mut ctx = EvalContext::default();
        let data = (0..ROWS)
            .map(|handle| {
                let key = table::encode_row_key(TABLE_ID, handle);
                let row = vec![Datum::I64(handle / 2), Datum::I64(ROWS - handle)];
                (key, Ok(table::encode_row(&mut ctx, row, &[2, 3]).unwrap()))
            })
            .collect();
        let storage = FixtureStorage::new(data);

        let mut handle_column = column_with_type(1, FieldTypeTp::LongLong);
        handle_column.set_pk_handle(true);
        let table_scan = table_scan_descriptor(
            TABLE_ID,
            vec![
                handle_column,
                column_with_type(2, FieldTypeTp::LongLong),
                column_with_type(3, FieldTypeTp::LongLong),
            ],
        );
        let by_item = |offset| {
            let mut item = ByItem::default();
            item.set_expr(ExprDefBuilder::column_ref(offset, FieldTypeTp::LongLong).build());
            item
        };
        let top_n = |limit, partition_by: Vec<ByItem>| {
            let mut descriptor = top_n_descriptor();
            descriptor.mut_top_n().set_limit(limit);
            descriptor.mut_top_n().set_order_by(vec![by_item(2)].into());
            descriptor.mut_top_n().set_partition_by(partition_by.into());
            descriptor
        };
        let partition_top_n = top_n(2, vec![by_item(1)]);
        let mut partition_limit = limit_descriptor(2);
        partition_limit
            .mut_limit()
            .set_partition_by(vec![by_item(1)].into());
        let selection = selection_descriptor(vec![
            ExprDefBuilder::column_ref(0, FieldTypeTp::LongLong).build(),
        ]);

        // Runs the plan until it stops, as the runner does with a page that is
        // never filled, and returns the values and the final drain state.
        let run = |above: Vec<Executor>| {
            let mut descriptors = vec![table_scan.clone()];
            descriptors.extend(above);
            let mut config = EvalConfig::default();
            config.paging_size = Some(PAGING_SIZE);
            let mut range = kvproto::coprocessor::KeyRange::default();
            range.set_start(table::encode_row_key(TABLE_ID, 0));
            range.set_end(table::encode_row_key(TABLE_ID, ROWS));
            let mut executor = build_executors::<_, ApiV1>(
                descriptors,
                &[],
                storage.clone(),
                StubAccessor::none(),
                vec![range],
                Arc::new(config),
                true,
                false,
            )
            .unwrap();

            let mut values = vec![];
            loop {
                let mut r = block_on(executor.next_batch(BATCH_MAX_SIZE));
                if !r.logical_rows.is_empty() {
                    r.physical_columns[2]
                        .ensure_all_decoded_for_test(
                            &mut EvalContext::default(),
                            &executor.schema()[2],
                        )
                        .unwrap();
                    let column = r.physical_columns[2].decoded().to_int_vec();
                    values.extend(r.logical_rows.iter().map(|&i| column[i].unwrap()));
                }
                let drained = r.is_drained.unwrap();
                if drained.stop() {
                    return (values, drained);
                }
            }
        };

        // Nothing holds rows back, so the page stops after the first batch and
        // returns every row scanned so far.
        let first_page = (0..BATCH_MAX_SIZE as i64)
            .map(|handle| ROWS - handle)
            .collect_vec();
        for above in [
            vec![partition_top_n.clone()],
            vec![partition_limit.clone()],
            // This TopN passes batches through.
            vec![partition_top_n.clone(), top_n(PAGING_SIZE + 1, vec![])],
            // A partitioned TopN is a PartitionTopN and passes the stop on.
            vec![partition_top_n.clone(), top_n(2, vec![by_item(1)])],
        ] {
            let (mut values, drained) = run(above);
            assert_eq!(drained, BatchExecIsDrain::PagingDrain);
            // The partitioned operators may reorder rows within a partition.
            values.sort_unstable_by(|a, b| b.cmp(a));
            assert_eq!(values, first_page);
        }

        // A buffering TopN must see the whole input.
        for above in [
            vec![partition_top_n.clone(), top_n(2, vec![])],
            vec![partition_top_n.clone(), selection, top_n(2, vec![])],
            vec![partition_limit, top_n(2, vec![])],
        ] {
            assert_eq!(run(above), (vec![1, 2], BatchExecIsDrain::Drain));
        }
        let (values, drained) = run(vec![partition_top_n, top_n(PAGING_SIZE, vec![])]);
        assert_eq!(values, [1, 2, 3, 4]);
        assert_eq!(drained, BatchExecIsDrain::Drain);
    }

    #[test]
    fn test_paging_partition_top_n_streaming() {
        const TABLE_ID: i64 = 1;
        const ROWS: i64 = 3000;

        // Rows are (handle, partition), with two rows per partition.
        let mut ctx = EvalContext::default();
        let data = (0..ROWS)
            .map(|handle| {
                let key = table::encode_row_key(TABLE_ID, handle);
                let row = vec![Datum::I64(handle / 2)];
                (key, Ok(table::encode_row(&mut ctx, row, &[2]).unwrap()))
            })
            .collect();

        let mut handle_column = column_with_type(1, FieldTypeTp::LongLong);
        handle_column.set_pk_handle(true);
        let mut by_partition = ByItem::default();
        by_partition.set_expr(ExprDefBuilder::column_ref(1, FieldTypeTp::LongLong).build());
        let mut partition_top_n = top_n_descriptor();
        partition_top_n.mut_top_n().set_limit(2);
        partition_top_n
            .mut_top_n()
            .set_order_by(vec![by_partition.clone()].into());
        partition_top_n
            .mut_top_n()
            .set_partition_by(vec![by_partition].into());
        let mut dag = DagRequest::default();
        dag.set_executors(
            vec![
                table_scan_descriptor(
                    TABLE_ID,
                    vec![handle_column, column_with_type(2, FieldTypeTp::LongLong)],
                ),
                partition_top_n,
            ]
            .into(),
        );
        dag.set_output_offsets(vec![0]);

        let mut range = kvproto::coprocessor::KeyRange::default();
        range.set_start(table::encode_row_key(TABLE_ID, 0));
        range.set_end(table::encode_row_key(TABLE_ID, ROWS));
        let mut runner = BatchExecutorsRunner::from_request::<_, ApiV1>(
            dag,
            vec![range],
            FixtureStorage::new(data),
            StubAccessor::none(),
            Deadline::from_now(Duration::from_secs(300)),
            // Odd, so that a response can end in the middle of a partition.
            129,
            true,
            Some(4),
            None,
            None,
            Arc::new(QuotaLimiter::default()),
        )
        .unwrap();

        let mut handles = vec![];
        loop {
            let (resp, finished) = block_on(runner.handle_streaming_request()).unwrap();
            if let Some((resp, _)) = resp {
                let mut chunk = Chunk::default();
                chunk.merge_from_bytes(resp.get_data()).unwrap();
                let datums = datum::decode(&mut chunk.get_rows_data()).unwrap();
                handles.extend(datums.iter().map(|d| d.i64()));
            }
            if finished {
                break;
            }
        }
        // The stream runs to the end of the range, past `paging_size`.
        handles.sort_unstable();
        assert_eq!(handles, (0..ROWS).collect_vec());
    }

    fn column_with_type(col_id: i64, tp: FieldTypeTp) -> ColumnInfo {
        let mut col = ColumnInfo::default();
        col.set_column_id(col_id);
        col.set_tp(tp as i32);
        col
    }

    fn cast_as_summary<T: BatchExecutor<StorageStats = ()>>(
        executor: Box<dyn BatchExecutor<StorageStats = ()>>,
    ) -> Box<WithSummaryCollector<ExecSummaryCollectorEnabled, T>> {
        unsafe {
            let exec = Box::into_raw(executor)
                as *mut WithSummaryCollector<ExecSummaryCollectorEnabled, T>;
            let summary = Box::from_raw(exec);
            assert_eq!(type_name::<T>(), summary.inner_type);
            summary
        }
    }

    fn build_runner_for_test(req: DagRequest) -> Result<BatchExecutorsRunner<()>> {
        build_runner_for_test_with_paging_size_bytes(req, None)
    }

    fn build_runner_for_test_with_paging_size_bytes(
        req: DagRequest,
        paging_size_bytes: Option<u64>,
    ) -> Result<BatchExecutorsRunner<()>> {
        BatchExecutorsRunner::from_request::<_, ApiV1>(
            req,
            vec![],
            MockStorage(Region::default(), vec![]),
            Some(MockRegionStorageAccessor::with_expect_mode()),
            Deadline::from_now(Duration::from_secs(300)),
            1024,
            false,
            None,
            None,
            paging_size_bytes,
            Arc::new(QuotaLimiter::default()),
        )
    }

    fn build_simple_runner_for_test() -> BatchExecutorsRunner<()> {
        let mut dag = DagRequest::default();
        dag.set_executors(
            vec![table_scan_descriptor(
                1,
                vec![column_with_type(1, FieldTypeTp::Long)],
            )]
            .into(),
        );
        dag.set_output_offsets(vec![0]);
        dag.set_encode_type(EncodeType::TypeChunk);
        build_runner_for_test(dag).unwrap()
    }

    #[test]
    fn test_paging_size_bytes_range_only_resume_capability() {
        let table_scan = table_scan_descriptor(1, vec![column_with_type(1, FieldTypeTp::Long)]);
        let selection = selection_descriptor(vec![
            ExprDefBuilder::column_ref(0, FieldTypeTp::Long).build(),
        ]);
        let projection = projection_descriptor(vec![
            ExprDefBuilder::column_ref(0, FieldTypeTp::Long).build(),
        ]);

        assert!(can_resume_by_scanned_range_only(&[
            table_scan.clone(),
            selection,
            projection
        ]));
        assert!(can_resume_by_scanned_range_only(&[index_scan_descriptor(
            1,
            2,
            vec![column_with_type(1, FieldTypeTp::Long)]
        ),]));
        assert!(!can_resume_by_scanned_range_only(&[]));
        assert!(!can_resume_by_scanned_range_only(&[selection_descriptor(
            vec![ExprDefBuilder::column_ref(0, FieldTypeTp::Long).build()]
        )]));
        assert!(!can_resume_by_scanned_range_only(&[
            table_scan.clone(),
            index_scan_descriptor(1, 2, vec![column_with_type(1, FieldTypeTp::Long)]),
        ]));

        for unsafe_executor in [
            limit_descriptor(1),
            aggregation_descriptor(),
            top_n_descriptor(),
            index_lookup_descriptor(vec![]),
        ] {
            assert!(!can_resume_by_scanned_range_only(&[
                table_scan.clone(),
                unsafe_executor
            ]));
        }
    }

    #[test]
    fn test_paging_size_bytes_gating_in_from_request() {
        // from_request gates paging_size_bytes on range-only resumability: a
        // non-resumable plan (Limit) drops the byte budget, a resumable one
        // keeps it and gets a fully wired executor tree.

        // A non-resumable executor (Limit) drops the byte budget.
        let mut dag = DagRequest::default();
        dag.set_executors(
            vec![
                table_scan_descriptor(1, vec![column_with_type(1, FieldTypeTp::Long)]),
                limit_descriptor(10),
            ]
            .into(),
        );
        dag.set_output_offsets(vec![0]);
        dag.set_encode_type(EncodeType::TypeChunk);
        let runner = build_runner_for_test_with_paging_size_bytes(dag, Some(1500)).unwrap();
        assert_eq!(runner.paging_size_bytes, None);

        // A range-resumable plan keeps the budget; the tree must be built
        // scanned-range aware (take_scanned_range would panic otherwise) and
        // the byte/row peeks must flow through the real Projection ->
        // Selection -> TableScan -> RangesScanner -> Storage chain.
        let mut dag = DagRequest::default();
        dag.set_executors(
            vec![
                table_scan_descriptor(1, vec![column_with_type(1, FieldTypeTp::Long)]),
                selection_descriptor(vec![
                    ExprDefBuilder::column_ref(0, FieldTypeTp::Long).build(),
                ]),
                projection_descriptor(vec![
                    ExprDefBuilder::column_ref(0, FieldTypeTp::Long).build(),
                ]),
            ]
            .into(),
        );
        dag.set_output_offsets(vec![0]);
        dag.set_encode_type(EncodeType::TypeChunk);

        let data: &[(&'static [u8], &'static [u8])] = &[];
        let mut runner = BatchExecutorsRunner::from_request::<_, ApiV1>(
            dag,
            vec![],
            FixtureStorage::from(data),
            StubAccessor::none(),
            Deadline::from_now(Duration::from_secs(300)),
            1024,
            false,
            None,
            None,
            Some(1500),
            Arc::new(QuotaLimiter::default()),
        )
        .unwrap();
        assert_eq!(runner.paging_size_bytes, Some(1500));
        // Peeks flow through the real executor chain; nothing scanned yet.
        assert_eq!(runner.out_most_executor.peek_scanned_bytes_sum(), 0);
        assert_eq!(runner.out_most_executor.peek_scanned_rows_sum(), 0);
        // Must not panic: range tracking has to be enabled when only the
        // byte budget is set.
        let _ = runner.out_most_executor.take_scanned_range();
    }

    fn build_simple_result_for_test(cols: Vec<VectorValue>) -> BatchExecuteResult {
        let logical_rows = if cols.is_empty() {
            vec![]
        } else {
            (0..cols[0].len()).collect()
        };
        BatchExecuteResult {
            physical_columns: LazyBatchColumnVec::from(cols),
            logical_rows,
            warnings: EvalWarnings::default(),
            is_drained: Ok(BatchExecIsDrain::Remain),
        }
    }

    fn build_int_result_for_test(vals: Vec<i64>) -> BatchExecuteResult {
        build_simple_result_for_test(vec![VectorValue::Int(
            vals.iter().map(|&v| Some(v)).collect_vec().into(),
        )])
    }

    fn build_n_rows_int_result(base: i64, n: i64) -> BatchExecuteResult {
        build_int_result_for_test((0..n).map(|v| v + base).collect())
    }

    #[test]
    fn test_build_index_lookup_executors() {
        let index_columns = vec![
            column_with_type(2, FieldTypeTp::String),
            column_with_type(1, FieldTypeTp::LongLong),
        ];
        let table_columns = vec![
            column_with_type(1, FieldTypeTp::LongLong),
            column_with_type(2, FieldTypeTp::String),
        ];
        let descriptors = vec![
            index_scan_descriptor(123, 456, index_columns.clone()),
            {
                let mut descriptor = limit_descriptor(128);
                descriptor.set_parent_idx(3);
                descriptor
            },
            table_scan_descriptor(456, table_columns.clone()),
            index_lookup_descriptor(vec![1]),
            selection_descriptor(vec![
                ExprDefBuilder::column_ref(0, FieldTypeTp::LongLong).build(),
            ]),
            projection_descriptor(vec![
                ExprDefBuilder::column_ref(0, FieldTypeTp::LongLong).build(),
            ]),
        ];

        let intermediate_output_channels = vec![
            {
                let mut ch = tipb::IntermediateOutputChannel::default();
                ch.set_executor_idx(2);
                ch.set_output_offsets(vec![2, 3]);
                ch
            },
            {
                let mut ch = tipb::IntermediateOutputChannel::default();
                ch.set_executor_idx(3);
                ch.set_output_offsets(vec![2, 3]);
                ch
            },
        ];

        let mut cfg = EvalConfig::default();
        cfg.set_sql_mode(SqlMode::NO_ZERO_DATE | SqlMode::INVALID_DATES);
        cfg.set_flag(Flag::IN_UPDATE_OR_DELETE_STMT);
        cfg.set_div_precision_incr(1);

        fn build_executors_for_test(
            cfg: &EvalConfig,
            descriptors: Vec<Executor>,
            intermediate_output_channels: &[tipb::IntermediateOutputChannel],
        ) -> Result<Box<dyn BatchExecutor<StorageStats = ()>>> {
            build_executors::<_, ApiV1>(
                descriptors,
                intermediate_output_channels,
                MockStorage(Region::default(), vec![]),
                Some(MockRegionStorageAccessor::with_expect_mode()),
                vec![],
                Arc::new(cfg.clone()),
                false,
                false,
            )
        }

        let mut executor =
            build_executors_for_test(&cfg, descriptors.clone(), &intermediate_output_channels)
                .unwrap();

        // intermediate_schema 1 should work
        assert_eq!(
            executor.intermediate_schema(1).unwrap(),
            index_columns
                .iter()
                .map(field_type_from_column_info)
                .collect_vec()
                .as_slice()
        );

        // other intermediate_schema should return error
        let err = executor.intermediate_schema(0).unwrap_err();
        assert!(
            err.to_string()
                .contains("The intermediate schema is not found until root executor, index: 0")
        );
        let err = executor.intermediate_schema(2).unwrap_err();
        assert!(
            err.to_string()
                .contains("The intermediate schema is not found until root executor, index: 2")
        );

        let check_index_lookup_executor =
            |executor: &IndexLookupExecutor, table_scan_child_idx: usize| {
                // schema should use the table scan's schema
                assert_eq!(
                    executor.schema(),
                    table_columns
                        .iter()
                        .map(field_type_from_column_info)
                        .collect_vec()
                        .as_slice()
                );

                // cfg should equal
                let config = executor.config();
                assert_eq!(config.flag, cfg.flag);
                assert_eq!(config.div_precision_increment, cfg.div_precision_increment);
                assert_eq!(config.sql_mode, cfg.sql_mode);

                // check table scan params
                assert_eq!(
                    &TableScanParams {
                        columns_info: table_columns.clone(),
                        primary_column_ids: vec![],
                        primary_prefix_column_ids: vec![],
                    },
                    executor.get_table_scan_params()
                );

                // check table task iter builder
                let builder = executor.get_table_task_builder().unwrap();
                assert_eq!(456, builder.table_id());
                assert_eq!(
                    &IndexLayout {
                        handle_types: vec![field_type_from_column_info(
                            index_columns.get(1).unwrap()
                        )],
                        handle_offsets: vec![1],
                    },
                    builder.get_index_layout()
                );

                // check intermediate channel index
                assert_eq!(1, executor.intermediate_channel_index());

                // check the lookup executor's index
                assert_eq!(table_scan_child_idx, executor.table_scan_child_index());
            };

        // check the executors from top to down:
        // Projection <- Selection <- IndexLookUp <- Limit <- IndexScan
        let summary = cast_as_summary::<ProjectionExecutor>(executor);
        assert_eq!(5, summary.summary_collector.get_output_index());
        executor = summary.into_inner().into_child();
        let summary = cast_as_summary::<SelectionExecutor>(executor);
        assert_eq!(4, summary.summary_collector.get_output_index());
        executor = summary.into_inner().into_child();
        let summary = cast_as_summary::<IndexLookupExecutor>(executor);
        assert_eq!(3, summary.summary_collector.get_output_index());
        let index_lookup = summary.into_inner();
        check_index_lookup_executor(&index_lookup, 2);
        executor = index_lookup.into_index_child();
        let summary = cast_as_summary::<LimitExecutor>(executor);
        assert_eq!(1, summary.summary_collector.get_output_index());
        executor = summary.into_inner().into_child();
        let summary = cast_as_summary::<IndexScanExecutor>(executor);
        assert_eq!(0, summary.summary_collector.get_output_index());

        // intermediate channels don't match
        assert!(
            build_executors_for_test(&cfg, descriptors.clone(), &[])
                .err()
                .unwrap()
                .to_string()
                .contains("IndexLookup should have exactly one intermediate output channel")
        );
        assert!(
            build_executors_for_test(
                &cfg,
                descriptors.clone(),
                &[intermediate_output_channels[0].clone()],
            )
            .err()
            .unwrap()
            .to_string()
            .contains("IndexLookup should have exactly one intermediate output channel")
        );
        assert!(
            build_executors_for_test(
                &cfg,
                descriptors.clone(),
                &[intermediate_output_channels[1].clone(), {
                    let mut ch = tipb::IntermediateOutputChannel::default();
                    ch.set_executor_idx(3);
                    ch.set_output_offsets(vec![2, 3]);
                    ch
                }],
            )
            .err()
            .unwrap()
            .to_string()
            .contains("IndexLookup should have exactly one intermediate output channel")
        );

        // the IndexLookup's probe side has more than 1 executor
        let err = build_executors_for_test(
            &cfg,
            vec![
                index_scan_descriptor(123, 456, index_columns.clone()),
                {
                    let mut descriptor = limit_descriptor(128);
                    descriptor.set_parent_idx(4);
                    descriptor
                },
                table_scan_descriptor(456, table_columns.clone()),
                limit_descriptor(10),
                index_lookup_descriptor(vec![1]),
                selection_descriptor(vec![
                    ExprDefBuilder::column_ref(0, FieldTypeTp::LongLong).build(),
                ]),
            ],
            &intermediate_output_channels,
        )
        .err()
        .unwrap();
        assert!(
            err.to_string()
                .contains("IndexLookUp should have one child executor, but got 2")
        );

        // the IndexLookup's probe side executor is not TableScan
        let mut err_descriptors = descriptors.clone();
        err_descriptors[2] = index_scan_descriptor(123, 123, index_columns.clone());
        assert!(
            build_executors_for_test(&cfg, err_descriptors, &intermediate_output_channels)
                .err()
                .unwrap()
                .to_string()
                .contains("IndexLookup's child should be TableScan, but got TypeIndexScan")
        );
    }

    #[test]
    fn test_build_runner_with_index_lookup() {
        let index_columns = vec![
            column_with_type(3, FieldTypeTp::String),
            column_with_type(1, FieldTypeTp::LongLong),
            column_with_type(5, FieldTypeTp::Geometry),
        ];
        let table_columns = vec![
            column_with_type(1, FieldTypeTp::LongLong),
            column_with_type(2, FieldTypeTp::Float),
            column_with_type(3, FieldTypeTp::String),
            column_with_type(4, FieldTypeTp::Timestamp),
            column_with_type(5, FieldTypeTp::Geometry),
        ];
        let descriptors = vec![
            {
                let mut descriptor = index_scan_descriptor(123, 456, index_columns.clone());
                descriptor.set_parent_idx(2);
                descriptor
            },
            table_scan_descriptor(456, table_columns.clone()),
            index_lookup_descriptor(vec![1]),
        ];

        let mut req = DagRequest::default();
        req.set_executors(descriptors.clone().into());
        req.set_output_offsets(vec![0, 3]);
        req.set_intermediate_output_channels(
            vec![{
                let mut ch = tipb::IntermediateOutputChannel::default();
                ch.set_executor_idx(2);
                ch.set_output_offsets(vec![1, 0]);
                ch
            }]
            .into(),
        );
        req.set_encode_type(EncodeType::TypeChunk);
        // normal build
        let runner = build_runner_for_test(req.clone()).unwrap();
        assert_eq!(runner.encode_type, EncodeType::TypeChunk);
        assert_eq!(runner.output_offsets, vec![0, 3]);
        let mut expected_intermediate_channels = vec![runner::IntermediateOutputChannel {
            encode_type: EncodeType::TypeChunk,
            output_offsets: vec![1, 0],
            schema: index_columns
                .iter()
                .map(field_type_from_column_info)
                .collect(),
        }];
        assert_eq!(runner.intermediate_channels, expected_intermediate_channels);
        assert!(runner.reserved_intermediate_results.is_none());

        // main output falls back to default encode
        req.set_output_offsets(vec![0, 4]);
        let runner = build_runner_for_test(req.clone()).unwrap();
        assert_eq!(runner.encode_type, EncodeType::TypeDefault);
        assert_eq!(runner.output_offsets, vec![0, 4]);
        assert_eq!(runner.intermediate_channels, expected_intermediate_channels);
        assert!(runner.reserved_intermediate_results.is_none());

        // intermediate output falls back to default encode
        req.set_output_offsets(vec![0, 3]);
        req.mut_intermediate_output_channels()
            .get_mut(0)
            .unwrap()
            .set_output_offsets(vec![2, 0]);
        let runner = build_runner_for_test(req.clone()).unwrap();
        assert_eq!(runner.encode_type, EncodeType::TypeChunk);
        assert_eq!(runner.output_offsets, vec![0, 3]);
        expected_intermediate_channels[0].encode_type = EncodeType::TypeDefault;
        expected_intermediate_channels[0].output_offsets = vec![2, 0];
        assert_eq!(runner.intermediate_channels, expected_intermediate_channels);
        assert!(runner.reserved_intermediate_results.is_none());

        // both fall back to default encode
        req.set_output_offsets(vec![0, 4]);
        let runner = build_runner_for_test(req.clone()).unwrap();
        assert_eq!(runner.encode_type, EncodeType::TypeDefault);
        assert_eq!(runner.output_offsets, vec![0, 4]);
        assert_eq!(runner.intermediate_channels, expected_intermediate_channels);
        assert!(runner.reserved_intermediate_results.is_none());

        // an intermediate channel doesn't refer to any executor
        req.mut_intermediate_output_channels().push({
            let mut ch = tipb::IntermediateOutputChannel::default();
            ch.set_executor_idx(3);
            ch.set_output_offsets(vec![0]);
            ch
        });
        let err = build_runner_for_test(req.clone()).err().unwrap();
        assert!(
            err.to_string()
                .contains("Invalid intermediate output channel idx: 3")
        );
        req.mut_intermediate_output_channels()[1].clear_executor_idx();
        let err = build_runner_for_test(req.clone()).err().unwrap();
        assert!(
            err.to_string()
                .contains("Invalid intermediate output channel idx: None")
        );
    }

    fn parse_timestamp(s: &str) -> Time {
        Time::parse_timestamp(&mut EvalContext::default(), s, 0, false).unwrap()
    }

    #[test]
    fn test_encode_result_to_chunk() {
        let mut cfg = EvalConfig::default();
        // set the time zone to test the time zone conversion
        cfg.set_time_zone_by_offset(3 * 3600).unwrap();
        let mut ctx = EvalContext::new(Arc::new(cfg));

        let field_types: Vec<FieldType> = vec![
            FieldTypeTp::LongLong.into(),
            FieldTypeTp::String.into(),
            FieldTypeTp::LongLong.into(),
            FieldTypeTp::Timestamp.into(),
        ];
        let output_offsets = vec![3, 0, 1];
        let output_field_types = output_offsets
            .iter()
            .map(|&i| field_types[i as usize].clone())
            .collect_vec();

        let mut result = BatchExecuteResult {
            physical_columns: LazyBatchColumnVec::from(vec![
                VectorValue::Int(vec![Some(1), Some(2), Some(3), Some(4), Some(5)].into()),
                VectorValue::Bytes(
                    vec![
                        Some(b"1a".to_vec()),
                        Some(b"2b".to_vec()),
                        Some(b"3c".to_vec()),
                        Some(b"4d".to_vec()),
                        Some(b"5e".to_vec()),
                    ]
                    .into(),
                ),
                VectorValue::Int(vec![Some(11), Some(21), Some(31), Some(14), Some(15)].into()),
                VectorValue::DateTime(
                    vec![
                        Some(parse_timestamp("2021-07-01 01:02:01")),
                        Some(parse_timestamp("2021-07-01 01:02:02")),
                        Some(parse_timestamp("2021-07-01 01:02:03")),
                        Some(parse_timestamp("2021-07-01 01:02:04")),
                        Some(parse_timestamp("2021-07-01 01:02:05")),
                    ]
                    .into(),
                ),
            ]),
            logical_rows: vec![4, 1, 2],
            warnings: EvalWarnings::default(),
            is_drained: Ok(BatchExecIsDrain::Remain),
        };

        let expected_rows = vec![
            vec![
                Datum::Time(parse_timestamp("2021-07-01 01:02:05")),
                Datum::I64(5),
                Datum::Bytes(b"5e".to_vec()),
            ],
            vec![
                Datum::Time(parse_timestamp("2021-07-01 01:02:02")),
                Datum::I64(2),
                Datum::Bytes(b"2b".to_vec()),
            ],
            vec![
                Datum::Time(parse_timestamp("2021-07-01 01:02:03")),
                Datum::I64(3),
                Datum::Bytes(b"3c".to_vec()),
            ],
        ];

        let mut check_encode_with_type = |tp| {
            let mut chk = Chunk::default();
            encode_result_to_chunk(
                &mut ctx,
                false,
                tp,
                &field_types,
                &output_offsets,
                &mut result,
                &mut chk,
            )
            .unwrap();
            check_chunk(
                &mut ctx,
                expected_rows.clone(),
                chk,
                &output_field_types,
                tp,
            )
        };

        check_encode_with_type(EncodeType::TypeDefault);
        check_encode_with_type(EncodeType::TypeChunk);
    }

    #[test]
    fn test_consume_and_encode_intermediate_results() {
        let mut runner = build_simple_runner_for_test();
        runner.intermediate_channels = vec![
            runner::IntermediateOutputChannel {
                encode_type: EncodeType::TypeDefault,
                output_offsets: vec![0, 2],
                schema: vec![
                    FieldTypeTp::Long.into(),
                    FieldTypeTp::Float.into(),
                    FieldTypeTp::String.into(),
                ],
            },
            runner::IntermediateOutputChannel {
                encode_type: EncodeType::TypeChunk,
                output_offsets: vec![2, 1],
                schema: vec![
                    FieldTypeTp::String.into(),
                    FieldTypeTp::Long.into(),
                    FieldTypeTp::Timestamp.into(),
                ],
            },
        ];

        let output_types = [
            vec![FieldTypeTp::Long.into(), FieldTypeTp::String.into()],
            vec![FieldTypeTp::Timestamp.into(), FieldTypeTp::Long.into()],
        ];

        let mut executor1 = MockExecutor::new(
            vec![FieldTypeTp::Long.into()],
            vec![BatchExecuteResult {
                physical_columns: LazyBatchColumnVec::empty(),
                logical_rows: vec![],
                warnings: EvalWarnings::default(),
                is_drained: Ok(BatchExecIsDrain::Remain),
            }],
        );
        executor1.intermediate_schema = Some((1, runner.intermediate_channels[1].schema.clone()));
        executor1.set_next_intermediate_results(vec![build_simple_result_for_test(vec![
            VectorValue::Bytes(
                vec![
                    Some(b"10a".to_vec()),
                    Some(b"20b".to_vec()),
                    Some(b"30c".to_vec()),
                ]
                .into(),
            ),
            VectorValue::Int(vec![Some(101), Some(102), Some(103)].into()),
            VectorValue::DateTime(
                vec![
                    Some(parse_timestamp("2025-07-01 01:02:01")),
                    Some(parse_timestamp("2025-07-01 01:02:02")),
                    Some(parse_timestamp("2025-07-01 01:02:03")),
                ]
                .into(),
            ),
        ])]);

        let mut executor0 = MockExecutor::new_with_child(executor1);
        executor0.intermediate_schema = Some((0, runner.intermediate_channels[0].schema.clone()));
        executor0.set_next_intermediate_results(vec![
            build_simple_result_for_test(vec![
                VectorValue::Int(vec![Some(1), Some(2), Some(3)].into()),
                VectorValue::Real(
                    vec![
                        Real::new(2.1).ok(),
                        Real::new(2.2).ok(),
                        Real::new(2.3).ok(),
                    ]
                    .into(),
                ),
                VectorValue::Bytes(
                    vec![
                        Some(b"1a".to_vec()),
                        Some(b"2b".to_vec()),
                        Some(b"3c".to_vec()),
                    ]
                    .into(),
                ),
            ]),
            // empty result should not encode to chunk
            build_simple_result_for_test(vec![]),
            build_simple_result_for_test(vec![
                VectorValue::Int(vec![Some(11), Some(12), Some(13)].into()),
                VectorValue::Real(
                    vec![
                        Real::new(12.1).ok(),
                        Real::new(12.2).ok(),
                        Real::new(12.3).ok(),
                    ]
                    .into(),
                ),
                VectorValue::Bytes(
                    vec![
                        Some(b"1d".to_vec()),
                        Some(b"2e".to_vec()),
                        Some(b"3f".to_vec()),
                    ]
                    .into(),
                ),
            ]),
        ]);

        let mut exist_chk = Chunk::default();
        exist_chk.mut_rows_data().push(97);
        runner.out_most_executor = Box::new(executor0);
        let mut ctx = EvalContext::default();
        let mut chunks = vec![vec![exist_chk], vec![]];
        let (record_len, bytes_len) = runner
            .consume_and_encode_intermediate_results(&mut chunks, &mut ctx, false)
            .unwrap();

        assert_eq!(record_len, 9);
        assert_eq!(
            bytes_len,
            chunks[0][1].get_rows_data().len()
                + chunks[0][2].get_rows_data().len()
                + chunks[1][0].get_rows_data().len()
        );
        assert_eq!(chunks[0].len(), 3);
        assert_eq!(chunks[1].len(), 1);

        // exist chunk should not change
        assert_eq!(chunks[0][0].get_rows_data(), &[97]);
        check_chunk(
            &mut ctx,
            vec![
                vec![Datum::I64(1), Datum::Bytes(b"1a".to_vec())],
                vec![Datum::I64(2), Datum::Bytes(b"2b".to_vec())],
                vec![Datum::I64(3), Datum::Bytes(b"3c".to_vec())],
            ],
            chunks[0][1].clone(),
            &output_types[0],
            runner.intermediate_channels[0].encode_type,
        );
        check_chunk(
            &mut ctx,
            vec![
                vec![Datum::I64(11), Datum::Bytes(b"1d".to_vec())],
                vec![Datum::I64(12), Datum::Bytes(b"2e".to_vec())],
                vec![Datum::I64(13), Datum::Bytes(b"3f".to_vec())],
            ],
            chunks[0][2].clone(),
            &output_types[0],
            runner.intermediate_channels[0].encode_type,
        );
        check_chunk(
            &mut ctx,
            vec![
                vec![
                    Datum::Time(parse_timestamp("2025-07-01 01:02:01")),
                    Datum::I64(101),
                ],
                vec![
                    Datum::Time(parse_timestamp("2025-07-01 01:02:02")),
                    Datum::I64(102),
                ],
                vec![
                    Datum::Time(parse_timestamp("2025-07-01 01:02:03")),
                    Datum::I64(103),
                ],
            ],
            chunks[1][0].clone(),
            &output_types[1],
            runner.intermediate_channels[1].encode_type,
        );
        // reserved_intermediate_results should be cleared
        runner
            .reserved_intermediate_results
            .unwrap()
            .iter()
            .for_each(|r| {
                assert!(r.is_empty());
            });
    }

    #[test]
    fn test_set_response_intermediate_outputs() {
        let mut runner = build_simple_runner_for_test();
        runner.intermediate_channels = vec![
            runner::IntermediateOutputChannel {
                encode_type: EncodeType::TypeDefault,
                output_offsets: vec![1, 0],
                schema: vec![FieldTypeTp::Long.into(), FieldTypeTp::Float.into()],
            },
            runner::IntermediateOutputChannel {
                encode_type: EncodeType::TypeChunk,
                output_offsets: vec![0],
                schema: vec![FieldTypeTp::Timestamp.into()],
            },
        ];

        let mut resp = SelectResponse::default();
        let chunks = vec![
            vec![
                {
                    let mut chk = Chunk::default();
                    chk.mut_rows_data().extend_from_slice(&[1, 2, 3]);
                    chk
                },
                {
                    let mut chk = Chunk::default();
                    chk.mut_rows_data().extend_from_slice(&[11, 12, 13, 14]);
                    chk
                },
            ],
            vec![{
                let mut chk = Chunk::default();
                chk.mut_rows_data().extend_from_slice(&[21, 22]);
                chk
            }],
        ];
        runner.set_response_intermediate_outputs(&mut resp, chunks);
        assert_eq!(2, resp.get_intermediate_outputs().len());
        let output0 = &resp.get_intermediate_outputs()[0];
        assert_eq!(EncodeType::TypeDefault, output0.get_encode_type());
        assert_eq!(vec![1, 2, 3], output0.get_chunks()[0].get_rows_data());
        assert_eq!(
            vec![11, 12, 13, 14],
            output0.get_chunks()[1].get_rows_data()
        );
        let output1 = &resp.get_intermediate_outputs()[1];
        assert_eq!(EncodeType::TypeChunk, output1.get_encode_type());
        assert_eq!(vec![21, 22], output1.get_chunks()[0].get_rows_data());
    }

    #[test]
    fn test_handle_request() {
        let mut runner = build_simple_runner_for_test();
        let mut ctx = EvalContext {
            cfg: runner.config.clone(),
            ..Default::default()
        };
        let field_types = vec![FieldTypeTp::Long.into()];
        let mut mock_executor = MockExecutor::new(
            field_types.clone(),
            vec![
                // first loop, empty main result, some intermediate results
                build_simple_result_for_test(vec![]),
                // second loop, main result with 3 rows, some intermediate results
                build_n_rows_int_result(0, 3),
                // third loop, main result with 2 rows, no intermediate result
                {
                    let mut r = build_n_rows_int_result(10, 2);
                    r.is_drained = Ok(BatchExecIsDrain::Drain);
                    r
                },
            ],
        );
        mock_executor.intermediate_schema = Some((0, field_types.clone()));
        mock_executor.intermediate_results = vec![
            // first loop, 2 intermediate result with 1 and 2 rows
            vec![
                build_n_rows_int_result(1000, 1),
                build_n_rows_int_result(1010, 2),
            ],
            // second loop, 1 intermediate result with 3 rows
            vec![build_n_rows_int_result(1100, 3)],
            // third loop, no intermediate result
        ]
        .into_iter();

        runner.out_most_executor = Box::new(mock_executor);
        runner.intermediate_channels = vec![runner::IntermediateOutputChannel {
            encode_type: EncodeType::TypeChunk,
            output_offsets: vec![0],
            schema: field_types.clone(),
        }];
        let (mut resp, range) = block_on(runner.handle_request()).unwrap();
        // no paging
        assert!(range.is_none());
        // check the main result
        let main_chunks = resp.take_chunks();
        assert_eq!(2, main_chunks.len());
        check_chunk(
            &mut ctx,
            vec![
                vec![Datum::I64(0)],
                vec![Datum::I64(1)],
                vec![Datum::I64(2)],
            ],
            main_chunks[0].clone(),
            &field_types,
            resp.get_encode_type(),
        );
        check_chunk(
            &mut ctx,
            vec![vec![Datum::I64(10)], vec![Datum::I64(11)]],
            main_chunks[1].clone(),
            &field_types,
            resp.get_encode_type(),
        );
        // check the intermediate result
        assert_eq!(1, resp.get_intermediate_outputs().len());
        let mut outputs = resp.take_intermediate_outputs().to_vec();
        let chunks = outputs[0].take_chunks().to_vec();
        let encode_type = outputs[0].get_encode_type();
        assert_eq!(3, chunks.len());
        check_chunk(
            &mut ctx,
            vec![vec![Datum::I64(1000)]],
            chunks[0].clone(),
            &field_types,
            encode_type,
        );
        check_chunk(
            &mut ctx,
            vec![vec![Datum::I64(1010)], vec![Datum::I64(1011)]],
            chunks[1].clone(),
            &field_types,
            encode_type,
        );
        check_chunk(
            &mut ctx,
            vec![
                vec![Datum::I64(1100)],
                vec![Datum::I64(1101)],
                vec![Datum::I64(1102)],
            ],
            chunks[2].clone(),
            &field_types,
            encode_type,
        );

        // test paging
        let mut paging_runner = build_simple_runner_for_test();
        paging_runner.paging_size = Some(5);
        let mut mock_executor = MockExecutor::new(
            field_types.clone(),
            vec![
                // first loop, 1 row
                build_n_rows_int_result(0, 1),
                // second loop, 1 row
                build_n_rows_int_result(10, 1),
                // third loop, 1 row
                build_n_rows_int_result(100, 1),
            ],
        );
        let expected_range: IntervalRange = (b"a".to_vec(), b"c".to_vec()).into();
        mock_executor.scanned_range = Some(expected_range.clone());
        mock_executor.intermediate_schema = Some((0, field_types.clone()));
        mock_executor.intermediate_results = vec![
            // first loop, 1 intermediate result with 1 row
            vec![build_n_rows_int_result(1000, 1)],
            // second loop, 2 intermediate result with 2 rows
            vec![
                build_n_rows_int_result(1100, 1),
                build_n_rows_int_result(1200, 1),
            ],
            // third loop, 1 intermediate result with 1 row
            vec![build_n_rows_int_result(1300, 1)],
        ]
        .into_iter();
        paging_runner.out_most_executor = Box::new(mock_executor);
        paging_runner.intermediate_channels = vec![runner::IntermediateOutputChannel {
            encode_type: EncodeType::TypeChunk,
            output_offsets: vec![0],
            schema: field_types.clone(),
        }];
        let (mut resp, range) = block_on(paging_runner.handle_request()).unwrap();
        assert_eq!(Some(expected_range), range);
        let main_chunks = resp.take_chunks();
        // the results should stop for paging in the second loop
        assert_eq!(2, main_chunks.len());
        check_chunk(
            &mut ctx,
            vec![vec![Datum::I64(0)]],
            main_chunks[0].clone(),
            &field_types,
            resp.get_encode_type(),
        );
        check_chunk(
            &mut ctx,
            vec![vec![Datum::I64(10)]],
            main_chunks[1].clone(),
            &field_types,
            resp.get_encode_type(),
        );
        let mut outputs = resp.take_intermediate_outputs();
        assert_eq!(1, outputs.len());
        let chunks = outputs[0].take_chunks().to_vec();
        let encode_type = outputs[0].get_encode_type();
        assert_eq!(3, chunks.len());
        check_chunk(
            &mut ctx,
            vec![vec![Datum::I64(1000)]],
            chunks[0].clone(),
            &field_types,
            encode_type,
        );
        check_chunk(
            &mut ctx,
            vec![vec![Datum::I64(1100)]],
            chunks[1].clone(),
            &field_types,
            encode_type,
        );
        check_chunk(
            &mut ctx,
            vec![vec![Datum::I64(1200)]],
            chunks[2].clone(),
            &field_types,
            encode_type,
        );
    }

    #[test]
    fn test_is_executor_under_parent_tp() {
        fn new_executor(tp: ExecType, parent_idx: u32) -> Executor {
            let mut exec = Executor::default();
            exec.set_tp(tp);
            exec.set_parent_idx(parent_idx);
            exec
        }

        let executors = [
            new_executor(ExecType::TypeIndexScan, 0),
            new_executor(ExecType::TypeSelection, 0),
            new_executor(ExecType::TypeLimit, 5),
            new_executor(ExecType::TypeTableScan, 0),
            new_executor(ExecType::TypeAggregation, 0),
            new_executor(ExecType::TypeIndexLookUp, 0),
            new_executor(ExecType::TypeLimit, 0),
        ];

        let test_executor_with_index = |idx: usize, expect: bool| {
            assert_eq!(
                expect,
                is_executor_under_parent_tp(
                    ExecType::TypeIndexLookUp,
                    &executors[idx],
                    idx,
                    &executors[idx + 1..]
                )
                .unwrap()
            )
        };

        test_executor_with_index(0, true);
        test_executor_with_index(1, true);
        test_executor_with_index(2, true);
        test_executor_with_index(3, true);
        test_executor_with_index(4, true);
        test_executor_with_index(5, false);
        test_executor_with_index(6, false);

        // invalid case 1
        let executors = [
            new_executor(ExecType::TypeIndexScan, 2),
            new_executor(ExecType::TypeSelection, 0),
        ];
        let err = is_executor_under_parent_tp(
            ExecType::TypeIndexLookUp,
            &executors[0],
            0,
            &executors[1..],
        )
        .unwrap_err();
        assert!(
            err.to_string()
                .contains("invalid parent index: 2, for executor with index: 0, executors len: 2")
        );

        // invalid case 2
        let executors = [
            new_executor(ExecType::TypeIndexScan, 0),
            new_executor(ExecType::TypeSelection, 0),
            new_executor(ExecType::TypeLimit, 0),
            new_executor(ExecType::TypeTableScan, 3),
            new_executor(ExecType::TypeIndexLookUp, 0),
        ];
        let err = is_executor_under_parent_tp(
            ExecType::TypeIndexLookUp,
            &executors[0],
            0,
            &executors[1..],
        )
        .unwrap_err();
        assert!(
            err.to_string()
                .contains("invalid parent index: 3, for executor with index: 3, executors len: 5")
        );
    }

    /// A budget stop: 8274, no rows, no range, not cacheable.
    fn assert_budget_exceeded_response(
        runner: &BatchExecutorsRunner<()>,
        resp: &SelectResponse,
        range: Option<IntervalRange>,
    ) {
        assert_eq!(resp.get_error().get_code(), ERR_MAX_KEYS_READ_EXCEEDED);
        assert!(resp.get_chunks().is_empty());
        assert!(!resp.get_output_counts().is_empty());
        assert!(range.is_none());
        assert!(!runner.can_be_cached());
    }

    #[test]
    fn test_max_keys_read_stops_early() {
        // Verify that max_keys_read causes handle_request() to stop early, once
        // the budget is exceeded.
        let field_types = vec![FieldTypeTp::Long.into()];

        let mut runner = build_simple_runner_for_test();
        runner.max_keys_read = Some(2);

        let mut mock_executor = MockExecutor::new(
            field_types.clone(),
            vec![
                // first batch: 1 row
                build_n_rows_int_result(0, 1),
                // second batch: 1 row (cumulative = 2, reaches the limit)
                build_n_rows_int_result(10, 1),
                // third batch: 1 row (cumulative = 3, exceeds the limit)
                build_n_rows_int_result(100, 1),
            ],
        );
        mock_executor.cacheable = true;
        runner.out_most_executor = Box::new(mock_executor);

        let (resp, range) = block_on(runner.handle_request()).unwrap();
        assert_budget_exceeded_response(&runner, &resp, range);
    }

    #[test]
    fn test_max_keys_read_zero_means_unlimited() {
        // max_keys_read = None (disabled) should not limit rows.
        let field_types = vec![FieldTypeTp::Long.into()];

        let mut runner = build_simple_runner_for_test();
        runner.max_keys_read = None;

        let mock_executor = MockExecutor::new(
            field_types.clone(),
            vec![
                build_n_rows_int_result(0, 3),
                build_n_rows_int_result(10, 3),
                {
                    // Final batch: mark as drained.
                    let mut result = build_n_rows_int_result(100, 2);
                    result.is_drained = Ok(BatchExecIsDrain::Drain);
                    result
                },
            ],
        );
        runner.out_most_executor = Box::new(mock_executor);

        let (mut resp, range) = block_on(runner.handle_request()).unwrap();
        let chunks = resp.take_chunks();
        // All 3 batches (3 + 3 + 2 = 8 rows) should be returned.
        assert_eq!(
            3,
            chunks.len(),
            "All batches should be returned when unlimited"
        );
        // Range should be None because executor drained.
        assert!(range.is_none(), "Range should be None when fully drained");
    }

    #[test]
    fn test_max_keys_read_large_limit_does_not_affect() {
        // max_keys_read set very high should not interfere with normal execution.
        let field_types = vec![FieldTypeTp::Long.into()];

        let mut runner = build_simple_runner_for_test();
        runner.max_keys_read = Some(1000000);

        let mock_executor = MockExecutor::new(
            field_types.clone(),
            vec![build_n_rows_int_result(0, 5), {
                let mut result = build_n_rows_int_result(10, 3);
                result.is_drained = Ok(BatchExecIsDrain::Drain);
                result
            }],
        );
        runner.out_most_executor = Box::new(mock_executor);

        let (mut resp, range) = block_on(runner.handle_request()).unwrap();
        let chunks = resp.take_chunks();
        assert_eq!(
            2,
            chunks.len(),
            "All batches should be returned under high limit"
        );
        assert!(range.is_none(), "Range should be None when fully drained");
    }

    #[test]
    fn test_max_keys_read_exact_limit() {
        // When row count exactly equals limit, the scan completes.
        let field_types = vec![FieldTypeTp::Long.into()];

        let mut runner = build_simple_runner_for_test();
        runner.max_keys_read = Some(3);

        let mut mock_executor = MockExecutor::new(
            field_types.clone(),
            vec![
                // 3 rows in first batch - hits limit exactly.
                build_n_rows_int_result(0, 3),
                {
                    let mut result = build_n_rows_int_result(100, 0);
                    result.is_drained = Ok(BatchExecIsDrain::Drain);
                    result
                },
            ],
        );
        mock_executor.cacheable = true;
        runner.out_most_executor = Box::new(mock_executor);

        let (mut resp, range) = block_on(runner.handle_request()).unwrap();
        assert!(!resp.has_error());
        assert_eq!(1, resp.take_chunks().len());
        assert!(range.is_none());
        assert!(runner.can_be_cached());
    }

    #[test]
    fn test_max_keys_read_drain_and_budget_exceeded() {
        // The source drains in the batch that exceeds the budget: still 8274.
        let field_types = vec![FieldTypeTp::Long.into()];

        let mut runner = build_simple_runner_for_test();
        runner.max_keys_read = Some(2);

        let mut mock_executor = MockExecutor::new(
            field_types.clone(),
            vec![{
                let mut result = build_n_rows_int_result(0, 3);
                result.is_drained = Ok(BatchExecIsDrain::Drain);
                result
            }],
        );
        mock_executor.cacheable = true;
        runner.out_most_executor = Box::new(mock_executor);

        let (resp, range) = block_on(runner.handle_request()).unwrap();
        assert_budget_exceeded_response(&runner, &resp, range);
    }

    #[test]
    fn test_max_keys_read_page_full_and_budget_exceeded() {
        // Budget and page size 128: the batch clamp asks for 32, 64, 33 rows, so
        // the third batch fills the page and exceeds the budget. Still 8274.
        let field_types = vec![FieldTypeTp::Long.into()];

        let mut runner = build_simple_runner_for_test();
        runner.paging_size = Some(128);
        runner.max_keys_read = Some(128);

        let mut mock_executor = MockExecutor::new(
            field_types.clone(),
            vec![
                build_n_rows_int_result(0, 32),
                build_n_rows_int_result(100, 64),
                build_n_rows_int_result(1000, 33),
            ],
        );
        mock_executor.cacheable = true;
        mock_executor.scanned_range = Some((b"a".to_vec(), b"c".to_vec()).into());
        let requested = mock_executor.requested_scan_rows.clone();
        runner.out_most_executor = Box::new(mock_executor);

        let (resp, range) = block_on(runner.handle_request()).unwrap();
        assert_eq!(*requested.lock().unwrap(), vec![32, 64, 33]);
        assert_budget_exceeded_response(&runner, &resp, range);
    }

    #[test]
    fn test_max_keys_read_natural_drain_before_limit() {
        // When the executor exhausts all data before reaching max_keys_read,
        // the runner should return all rows normally and report a None range
        // (fully drained, not stopped by the limit).
        let field_types = vec![FieldTypeTp::Long.into()];

        let mut runner = build_simple_runner_for_test();
        // Limit higher than total row count (1 + 2 + 1 = 4 rows).
        runner.max_keys_read = Some(10);

        let mock_executor = MockExecutor::new(
            field_types.clone(),
            vec![
                build_n_rows_int_result(0, 1),
                build_n_rows_int_result(10, 2),
                {
                    // Final batch: mark as drained.
                    let mut result = build_n_rows_int_result(100, 1);
                    result.is_drained = Ok(BatchExecIsDrain::Drain);
                    result
                },
            ],
        );
        runner.out_most_executor = Box::new(mock_executor);

        let (mut resp, range) = block_on(runner.handle_request()).unwrap();
        let chunks = resp.take_chunks();
        // All 3 batches (4 rows total) should be returned — limit was not hit.
        assert_eq!(
            3,
            chunks.len(),
            "All batches should be returned when limit > row count"
        );
        // Range should be None because the executor drained naturally.
        assert!(
            range.is_none(),
            "Range should be None when executor drained before limit"
        );
    }

    // --- Tests for paging_size_bytes ---

    #[test]
    fn test_paging_size_bytes_stop_conditions() {
        // One matrix over the budget stop conditions of the handle_request
        // loop: which budget (row, byte, or none) stops the scan first, and
        // whether a resumable range is returned. The budgets are independent
        // — whichever threshold is reached first wins.
        fn run_case(
            paging_size: Option<u64>,
            paging_size_bytes: Option<u64>,
            bytes_per_batch: Vec<usize>,
            expected_chunks: usize,
            expect_range: bool,
            case: &str,
        ) {
            let mut runner = build_simple_runner_for_test();
            runner.paging_size = paging_size;
            runner.paging_size_bytes = paging_size_bytes;
            let mut mock_executor = MockExecutor::new(
                vec![FieldTypeTp::Long.into()],
                vec![
                    build_n_rows_int_result(0, 1),
                    build_n_rows_int_result(10, 1),
                    {
                        let mut result = build_n_rows_int_result(100, 1);
                        result.is_drained = Ok(BatchExecIsDrain::Drain);
                        result
                    },
                ],
            );
            mock_executor.set_scanned_bytes_per_batch(bytes_per_batch);
            mock_executor.scanned_range = Some((b"a".to_vec(), b"z".to_vec()).into());
            runner.out_most_executor = Box::new(mock_executor);

            let (resp, range) = block_on(runner.handle_request()).unwrap();
            assert_eq!(expected_chunks, resp.get_chunks().len(), "{}", case);
            assert_eq!(expect_range, range.is_some(), "{}", case);
        }

        // Both budgets set: 1000 + 1000 bytes >= 1500 stops the second batch
        // while only 2 of the 100 budgeted rows are returned.
        run_case(
            Some(100),
            Some(1500),
            vec![1000, 1000, 1000],
            2,
            true,
            "The byte budget should stop the scan first",
        );
        // Both budgets set: the first batch already returns 1 >= 1 rows while
        // the byte budget is far away.
        run_case(
            Some(1),
            Some(1_000_000),
            vec![100, 100, 100],
            1,
            true,
            "The row budget should stop the scan first",
        );
        // Byte budget present but not reached: natural drain returns no range.
        run_case(
            None,
            Some(100_000),
            vec![100, 100, 100],
            3,
            false,
            "Natural drain before the byte budget must not return a range",
        );
        // Byte budget disabled: large increments must not stop the scan.
        run_case(
            None,
            None,
            vec![10_000, 10_000, 10_000],
            3,
            false,
            "A disabled byte budget must not limit scanning",
        );
    }
}
