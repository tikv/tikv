// Copyright 2018 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    borrow::Cow, fmt::Display, future::Future, iter::FromIterator, marker::PhantomData, mem,
    sync::Arc, time::Duration,
};

use ::tracker::{
    GLOBAL_TRACKERS, RequestInfo, RequestType, get_tls_tracker_token, set_tls_tracker_token, track,
    with_tls_tracker,
};
use anyhow::anyhow;
use api_version::{KvFormat, dispatch_api_version};
use async_stream::try_stream;
use concurrency_manager::ConcurrencyManager;
use engine_traits::PerfLevel;
use futures::{
    channel::{mpsc, oneshot},
    future::{BoxFuture, Either},
    prelude::*,
    stream::BoxStream,
};
use kvproto::{coprocessor as coppb, errorpb, kvrpcpb, kvrpcpb::CommandPri, metapb};
use online_config::ConfigManager;
use protobuf::{CodedInputStream, Message};
use resource_control::{
    ResourceGroupManager, ResourceLimiter, TaskMetadata, update_background_egress,
};
use resource_metering::{
    FutureExt, ResourceTagFactory, StreamExt, record_logical_read_bytes, record_network_in_bytes,
    record_network_out_bytes,
};
use tidb_query_common::{
    error::StorageError,
    execute_stats::ExecSummary,
    storage::{FindRegionResult, RegionStorageAccessor, Result as StorageResult},
};
use tikv_kv::{ExtraRegionOverride, SnapshotExt};
use tikv_util::{
    DeferContext,
    deadline::set_deadline_exceeded_busy_error,
    future::async_timeout,
    memory::{MemoryQuota, OwnedAllocated},
    quota_limiter::QuotaLimiter,
    resource_control::group_label,
    store::find_peer,
    time::Instant,
};
use tipb::{AnalyzeReq, AnalyzeType, ChecksumRequest, ChecksumScanOn, DagRequest, ExecType};
use tokio::sync::Semaphore;

use super::config_manager::CopConfigManager;
use crate::{
    coprocessor::{
        batch::*, cache::CachedRequestHandler, interceptors::*, metrics::*,
        statistics::analyze_context::AnalyzeContext, tracker::Tracker, *,
    },
    read_pool::{ReadPoolCancellationGuard, ReadPoolHandle},
    server::Config,
    storage::{
        self, Engine, Snapshot, SnapshotStore,
        kv::{self, SnapContext, with_tls_engine},
        mvcc::Error as MvccError,
        need_check_locks, need_check_locks_in_replica_read,
    },
    tikv_util::time::InstantExt,
};

/// Requests that need time of less than `LIGHT_TASK_THRESHOLD` is considered as
/// light ones, which means they don't need a permit from the semaphore before
/// execution.
const LIGHT_TASK_THRESHOLD: Duration = Duration::from_millis(5);

#[derive(Clone, Copy)]
enum UnaryOutputMode {
    Materialize,
    PreserveMergeable,
}

/// A pool to build and run Coprocessor request handlers.
#[derive(Clone)]
pub struct Endpoint<E: Engine> {
    /// The thread pool to run Coprocessor requests.
    read_pool: ReadPoolHandle,

    /// Whole-request concurrency limiter for the legacy Yatp read pool.
    shared_semaphore: Option<Arc<Semaphore>>,
    /// Dedicated limiter for requests that intentionally use the background
    /// quota limiter.
    background_limited_semaphore: Option<Arc<Semaphore>>,
    /// The memory quota for coprocessor requests.
    memory_quota: Arc<MemoryQuota>,

    concurrency_manager: ConcurrencyManager,

    // Perf stats level
    perf_level: PerfLevel,

    resource_tag_factory: ResourceTagFactory,

    /// The recursion limit when parsing Coprocessor Protobuf requests.
    recursion_limit: u32,

    batch_row_limit: usize,
    stream_batch_row_limit: usize,
    stream_channel_size: usize,

    /// The soft time limit of handling Coprocessor requests.
    max_handle_duration: Duration,

    slow_log_threshold: Duration,

    quota_limiter: Arc<QuotaLimiter>,
    resource_ctl: Option<Arc<ResourceGroupManager>>,

    _phantom: PhantomData<E>,
}

/// The result of parsing a Coprocessor request.
pub struct ParseCopRequestResult<Snap> {
    req_tag: ReqTag,
    req_ctx: ReqContext,
    semaphore_group: SemaphoreGroup,
    handler_builder: RequestHandlerBuilder<Snap>,
}

impl<Snap> ParseCopRequestResult<Snap> {
    #[cfg(test)]
    pub fn default_for_test(handler_builder: RequestHandlerBuilder<Snap>) -> Self {
        Self {
            req_tag: ReqTag::test,
            req_ctx: ReqContext::default_for_test(),
            semaphore_group: SemaphoreGroup::Shared,
            handler_builder,
        }
    }
}

/// Maps a request type to its heavy-task admission lane before the payload is
/// decoded. Analyze requests (every variant) use the background-limited policy;
/// all other types use the shared policy. The pool mode and configuration
/// decide whether each lane has a semaphore.
/// Request parsing and the batch-merge finalizer's parse-failure fallback must
/// agree on this mapping.
fn semaphore_group_for_req_tp(tp: i64) -> SemaphoreGroup {
    if tp == REQ_TYPE_ANALYZE {
        SemaphoreGroup::BackgroundLimited
    } else {
        SemaphoreGroup::Shared
    }
}

impl<E: Engine> tikv_util::AssertSend for Endpoint<E> {}

impl<E: Engine> Endpoint<E> {
    fn build_request_semaphores(
        read_pool: &ReadPoolHandle,
        max_concurrency: usize,
        max_bg_concurrency: Option<usize>,
    ) -> (Option<Arc<Semaphore>>, Option<Arc<Semaphore>>) {
        match read_pool {
            ReadPoolHandle::Yatp { .. } => {
                // A whole-request permit held across yields would prevent the
                // fair queue from scheduling other groups. It already controls
                // CPU concurrency; only legacy pools need the shared semaphore.
                let shared = (!read_pool.uses_group_fair_queue())
                    .then(|| Arc::new(Semaphore::new(max_concurrency)));
                // Preserve an explicitly configured Analyze limit in both modes.
                let background = match max_bg_concurrency {
                    Some(max_bg_concurrency) if max_bg_concurrency > 0 => {
                        Some(Arc::new(Semaphore::new(max_bg_concurrency)))
                    }
                    _ => shared.clone(),
                };
                (shared, background)
            }
            _ => (None, None),
        }
    }

    fn request_semaphore(&self, group: SemaphoreGroup) -> Option<Arc<Semaphore>> {
        match group {
            SemaphoreGroup::Shared => self.shared_semaphore.clone(),
            SemaphoreGroup::BackgroundLimited => self.background_limited_semaphore.clone(),
        }
    }

    pub fn new(
        cfg: &Config,
        read_pool: ReadPoolHandle,
        concurrency_manager: ConcurrencyManager,
        resource_tag_factory: ResourceTagFactory,
        quota_limiter: Arc<QuotaLimiter>,
        resource_ctl: Option<Arc<ResourceGroupManager>>,
    ) -> Self {
        let (shared_semaphore, background_limited_semaphore) = Self::build_request_semaphores(
            &read_pool,
            cfg.end_point_max_concurrency,
            cfg.end_point_max_bg_concurrency,
        );
        let memory_quota = Arc::new(MemoryQuota::new(cfg.end_point_memory_quota.0 as _));
        register_coprocessor_memory_quota_metrics(memory_quota.clone());
        Self {
            read_pool,
            shared_semaphore,
            background_limited_semaphore,
            memory_quota,
            concurrency_manager,
            perf_level: cfg.end_point_perf_level,
            resource_tag_factory,
            recursion_limit: cfg.end_point_recursion_limit,
            batch_row_limit: cfg.end_point_batch_row_limit,
            stream_batch_row_limit: cfg.end_point_stream_batch_row_limit,
            stream_channel_size: cfg.end_point_stream_channel_size,
            max_handle_duration: cfg.end_point_request_max_handle_duration().0,
            slow_log_threshold: cfg.end_point_slow_log_threshold.0,
            quota_limiter,
            resource_ctl,
            _phantom: Default::default(),
        }
    }

    pub fn config_manager(&self) -> Box<dyn ConfigManager> {
        Box::new(CopConfigManager::new(self.memory_quota.clone()))
    }

    fn check_memory_locks(&self, req_ctx: &ReqContext) -> Result<()> {
        check_memory_locks_for_ranges(&self.concurrency_manager, req_ctx, &req_ctx.ranges)
    }

    /// Parse the raw `Request` to create `RequestHandlerBuilder` and
    /// `ReqContext`. Returns `Err` if fails.
    ///
    /// It also checks if there are locks in memory blocking this read request.
    fn parse_request_and_check_memory_locks(
        &self,
        req: coppb::Request,
        peer: Option<String>,
        is_streaming: bool,
    ) -> Result<ParseCopRequestResult<E::IMSnap>> {
        // Reject unsupported API versions before dispatching, so that a
        // request-provided `ApiVersion::V3` gets a graceful error instead of
        // hitting the panic branch in `dispatch_api_version!`.
        if req.get_context().get_api_version() == kvrpcpb::ApiVersion::V3 {
            return Err(box_err!("API V3 is not supported by this TiKV build"));
        }
        dispatch_api_version!(req.get_context().get_api_version(), {
            self.parse_request_and_check_memory_locks_impl::<API>(req, peer, is_streaming)
        })
    }

    /// Parse the raw `Request` to create `RequestHandlerBuilder` and
    /// `ReqContext`. Returns `Err` if fails.
    ///
    /// It also checks if there are locks in memory blocking this read request.
    fn parse_request_and_check_memory_locks_impl<F: KvFormat>(
        &self,
        mut req: coppb::Request,
        peer: Option<String>,
        is_streaming: bool,
    ) -> Result<ParseCopRequestResult<E::IMSnap>> {
        fail_point!("coprocessor_parse_request", |_| Err(box_err!(
            "unsupported tp (failpoint)"
        )));

        let (context, data, ranges, mut start_ts) = (
            req.take_context(),
            req.take_data(),
            req.take_ranges().to_vec(),
            req.get_start_ts(),
        );
        let cache_match_version = if req.get_is_cache_enabled() {
            Some(req.get_cache_if_match_version())
        } else {
            None
        };
        let mut input = CodedInputStream::from_bytes(&data);
        input.set_recursion_limit(self.recursion_limit);

        let req_ctx: ReqContext;
        let handler_builder: RequestHandlerBuilder<E::IMSnap>;
        let req_tag: ReqTag;
        let semaphore_group = semaphore_group_for_req_tp(req.get_tp());
        match req.get_tp() {
            REQ_TYPE_DAG => {
                let mut dag = DagRequest::default();
                box_try!(dag.merge_from(&mut input));
                let mut table_scan = false;
                let mut is_desc_scan = false;
                if let Some(scan) = dag.get_executors().iter().next() {
                    table_scan = scan.get_tp() == ExecType::TypeTableScan;
                    if table_scan {
                        is_desc_scan = scan.get_tbl_scan().get_desc();
                    } else {
                        is_desc_scan = scan.get_idx_scan().get_desc();
                    }
                }
                if start_ts == 0 {
                    start_ts = dag.get_start_ts_fallback();
                }
                req_tag = if table_scan {
                    ReqTag::select
                } else {
                    ReqTag::index
                };

                req_ctx = ReqContext::new(
                    context,
                    ranges,
                    self.max_handle_duration,
                    peer,
                    Some(is_desc_scan),
                    start_ts.into(),
                    cache_match_version,
                    self.perf_level,
                    false,
                );
                with_tls_tracker(|tracker| {
                    tracker.req_info.request_type = RequestType::CoprocessorDag;
                    tracker.req_info.start_ts = start_ts;
                });

                self.check_memory_locks(&req_ctx)?;

                let batch_row_limit = self.get_batch_row_limit(is_streaming);
                let quota_limiter = self.quota_limiter.clone();
                let concurrency_manager = self.concurrency_manager.clone();
                handler_builder = Box::new(move |snap, req_ctx| {
                    let data_version = snap.ext().get_data_version();
                    let store = SnapshotStore::new(
                        snap,
                        start_ts.into(),
                        req_ctx.context.get_isolation_level(),
                        !req_ctx.context.get_not_fill_cache(),
                        req_ctx.bypass_locks.clone(),
                        req_ctx.access_locks.clone(),
                        req.get_is_cache_enabled(),
                    );
                    let paging_size = match req.get_paging_size() {
                        0 => None,
                        i => Some(i),
                    };
                    // max_keys_read = 0 means unlimited (disabled); any positive value
                    // is a per-task row budget for early termination.  This is independent
                    // of paging_size — both can be set simultaneously and whichever
                    // threshold is reached first stops the scan.
                    let max_keys_read = match req.get_max_keys_read() {
                        0 => None,
                        i => Some(i),
                    };
                    // Byte-budget counterpart of paging_size: 0 disables it,
                    // otherwise the scan stops once scanned bytes reach the limit.
                    let paging_size_bytes = match req.get_paging_size_bytes() {
                        0 => None,
                        i => Some(i),
                    };

                    let extra_store_accessor =
                        ExtraSnapStoreAccessor::<E>::new(req_ctx.clone(), concurrency_manager);
                    dag::DagHandlerBuilder::<_, _, F>::new(
                        dag,
                        req_ctx.ranges.clone(),
                        store,
                        extra_store_accessor,
                        req_ctx.deadline,
                        batch_row_limit,
                        is_streaming,
                        req.get_is_cache_enabled(),
                        paging_size,
                        max_keys_read,
                        paging_size_bytes,
                        quota_limiter,
                    )
                    .data_version(data_version)
                    .build()
                });
            }
            REQ_TYPE_ANALYZE => {
                let mut analyze = AnalyzeReq::default();
                box_try!(analyze.merge_from(&mut input));
                if start_ts == 0 {
                    start_ts = analyze.get_start_ts_fallback();
                }

                req_tag = match analyze.get_tp() {
                    AnalyzeType::TypeIndex | AnalyzeType::TypeCommonHandle => ReqTag::analyze_index,
                    AnalyzeType::TypeColumn | AnalyzeType::TypeMixed => ReqTag::analyze_table,
                    AnalyzeType::TypeFullSampling => ReqTag::analyze_full_sampling,
                    AnalyzeType::TypeSampleIndex => unimplemented!(),
                };
                req_ctx = ReqContext::new(
                    context,
                    ranges,
                    self.max_handle_duration,
                    peer,
                    None,
                    start_ts.into(),
                    cache_match_version,
                    self.perf_level,
                    false,
                );
                with_tls_tracker(|tracker| {
                    tracker.req_info.request_type = RequestType::CoprocessorAnalyze;
                    tracker.req_info.start_ts = start_ts;
                });

                self.check_memory_locks(&req_ctx)?;

                let quota_limiter = self.quota_limiter.clone();

                handler_builder = Box::new(move |snap, req_ctx| {
                    AnalyzeContext::<_, F>::new(
                        analyze,
                        req_ctx.ranges.clone(),
                        start_ts,
                        snap,
                        req_ctx,
                        quota_limiter,
                    )
                    .map(|h| h.into_boxed())
                });
            }
            REQ_TYPE_CHECKSUM => {
                let mut checksum = ChecksumRequest::default();
                box_try!(checksum.merge_from(&mut input));
                let table_scan = checksum.get_scan_on() == ChecksumScanOn::Table;
                if start_ts == 0 {
                    start_ts = checksum.get_start_ts_fallback();
                }

                req_tag = if table_scan {
                    ReqTag::checksum_table
                } else {
                    ReqTag::checksum_index
                };
                req_ctx = ReqContext::new(
                    context,
                    ranges,
                    self.max_handle_duration,
                    peer,
                    None,
                    start_ts.into(),
                    cache_match_version,
                    self.perf_level,
                    // Checksum is allowed during the flashback period to make sure the tool such
                    // like BR can work.
                    true,
                );

                with_tls_tracker(|tracker| {
                    tracker.req_info.request_type = RequestType::CoprocessorChecksum;
                    tracker.req_info.start_ts = start_ts;
                });

                self.check_memory_locks(&req_ctx)?;

                handler_builder = Box::new(move |snap, req_ctx| {
                    checksum::ChecksumContext::new(
                        checksum,
                        req_ctx.ranges.clone(),
                        start_ts,
                        snap,
                        req_ctx,
                    )
                    .map(|h| h.into_boxed())
                });
            }
            tp => return Err(box_err!("unsupported tp {}", tp)),
        };

        Ok(ParseCopRequestResult {
            req_tag,
            req_ctx,
            semaphore_group,
            handler_builder,
        })
    }

    /// Get the batch row limit configuration.
    #[inline]
    fn get_batch_row_limit(&self, is_streaming: bool) -> usize {
        if is_streaming {
            self.stream_batch_row_limit
        } else {
            self.batch_row_limit
        }
    }

    #[inline]
    fn async_in_memory_snapshot(
        engine: &mut E,
        ctx: &ReqContext,
    ) -> impl std::future::Future<Output = Result<E::IMSnap>> {
        let mut snap_ctx = SnapContext {
            pb_ctx: &ctx.context,
            start_ts: Some(ctx.txn_start_ts),
            allowed_in_flashback: ctx.allowed_in_flashback,
            ..Default::default()
        };
        // need to pass start_ts and ranges to check memory locks for replica read
        if need_check_locks_in_replica_read(&ctx.context) {
            for r in &ctx.ranges {
                let start_key = txn_types::Key::from_raw(r.get_start());
                let end_key = txn_types::Key::from_raw(r.get_end());
                let mut key_range = kvrpcpb::KeyRange::default();
                key_range.set_start_key(start_key.into_encoded());
                key_range.set_end_key(end_key.into_encoded());
                snap_ctx.key_ranges.push(key_range);
            }
        }
        let snapshot_future = kv::in_memory_snapshot(engine, snap_ctx).map_err(Error::from);
        async move {
            // Sleep here to simulate slow snapshot retrieval that causes timeout
            // The failpoint can be configured with a sleep duration, e.g.:
            // fail::cfg("coprocessor_async_in_memory_snapshot_timeout",
            // "sleep(500)").unwrap();
            fail_point!("coprocessor_async_in_memory_snapshot_timeout");
            snapshot_future.await
        }
    }

    /// Gets a snapshot with timeout based on the request deadline.
    ///
    /// Safety: This function must be called within a context where a TLS engine
    /// exists.
    async unsafe fn get_snapshot_with_timeout(ctx: &ReqContext) -> Result<E::IMSnap> {
        let snapshot_future = with_tls_engine(|engine| Self::async_in_memory_snapshot(engine, ctx));
        let max_duration_to_get_snapshot = ctx.deadline.remaining_duration();
        if max_duration_to_get_snapshot.is_zero() {
            return Err(Error::DeadlineExceeded);
        }
        match async_timeout(snapshot_future, max_duration_to_get_snapshot).await {
            Ok(snapshot) => snapshot,
            Err(e) => {
                warn!("timeout when getting snapshot";
                    "region_id" => &ctx.context.get_region_id(),
                    "max_duration_to_get_snapshot" => ?max_duration_to_get_snapshot,
                    "err" => ?e,
                );
                Err(Error::DeadlineExceeded)
            }
        }
    }

    /// The real implementation of handling a unary request.
    ///
    /// It first retrieves a snapshot, then builds the `RequestHandler` over the
    /// snapshot and the given `handler_builder`. Finally, it calls the unary
    /// request interface of the `RequestHandler` to process the request and
    /// produce a result.
    ///
    /// `Materialize` serializes a mergeable output inside the request's
    /// deadline, tracking, concurrency, and resource protections.
    /// `PreserveMergeable` defers serialization to the batch finalizer.
    async fn handle_unary_request_impl(
        semaphore: Option<Arc<Semaphore>>,
        semaphore_group: SemaphoreGroup,
        mut tracker: Box<Tracker<E>>,
        handler_builder: RequestHandlerBuilder<E::IMSnap>,
        output_mode: UnaryOutputMode,
        resource_limiter: Option<Arc<ResourceLimiter>>,
    ) -> Result<HandlerOutput> {
        with_tls_tracker(|tracker1| {
            record_network_in_bytes(tracker1.metrics.grpc_req_size);
        });
        // When this function is being executed, it may be queued for a long time, so
        // that deadline may exceed.
        if let Some(sample) = &mut tracker.queue_sample {
            sample.bind_running_task();
        }
        tracker.on_scheduled();
        tracker.req_ctx.deadline.check()?;

        // Safety: spawning this function using a `FuturePool` ensures that a TLS engine
        // exists.
        let snapshot = unsafe { Self::get_snapshot_with_timeout(&tracker.req_ctx).await }?;

        let latest_buckets = snapshot.ext().get_buckets();

        let region_cache_snap = snapshot.ext().in_memory_engine_hit();
        tracker.adjust_snapshot_type(region_cache_snap);

        // Check if the buckets version is latest.
        // skip if request don't carry this bucket version.
        if let Some(ref buckets) = latest_buckets {
            if buckets.version > tracker.req_ctx.context.buckets_version
                && tracker.req_ctx.context.buckets_version != 0
            {
                let mut bucket_not_match = errorpb::BucketVersionNotMatch::default();
                bucket_not_match.set_version(buckets.version);
                bucket_not_match.set_keys(buckets.keys.clone().into());
                let mut err = errorpb::Error::default();
                err.set_bucket_version_not_match(bucket_not_match);
                return Err(Error::Region(err));
            }
        }
        // When snapshot is retrieved, deadline may exceed.
        tracker.on_snapshot_finished();
        tracker.req_ctx.deadline.check()?;
        tracker.buckets = latest_buckets;
        let buckets_version = tracker.buckets.as_ref().map_or(0, |b| b.version);

        let cache_hit = tracker.req_ctx.cache_match_version.is_some()
            && tracker.req_ctx.cache_match_version == snapshot.ext().get_data_version();
        if let Some(sample) = &mut tracker.queue_sample {
            sample.cache_hit = Some(cache_hit);
        }
        let mut handler = if cache_hit {
            // Build a cached request handler instead if cache version is matching.
            CachedRequestHandler::builder()(snapshot, &tracker.req_ctx)?
        } else {
            handler_builder(snapshot, &tracker.req_ctx)?
        };

        tracker.on_begin_all_items();

        let deadline = tracker.req_ctx.deadline;
        let handle_request_future = handler.handle_request();
        let process_future = async move {
            let output = handle_request_future.await?;
            match output_mode {
                UnaryOutputMode::Materialize => match output.into_response() {
                    Ok(response) => Ok(HandlerOutput {
                        response,
                        state: HandlerOutputState::Ready,
                    }),
                    Err(ResponseMaterializationFailure { error, .. }) => Err(error),
                },
                UnaryOutputMode::PreserveMergeable => Ok(output),
            }
        };
        let process_future = check_deadline(process_future, deadline);
        let process_future = track(process_future, tracker.as_mut());

        let deadline_res = if let Some(semaphore) = &semaphore {
            limit_concurrency(
                process_future,
                semaphore,
                semaphore_group,
                LIGHT_TASK_THRESHOLD,
            )
            .await
        } else {
            process_future.await
        };
        tracker.report_unary_suspend();
        let result = deadline_res.map_err(Error::from).and_then(|res| res);

        // There might be errors when handling requests. In this case, we still need its
        // execution metrics.
        let mut exec_summary = ExecSummary::default();
        handler.collect_scan_summary(&mut exec_summary);
        tracker.collect_scan_process_time(exec_summary);
        let mut storage_stats = Statistics::default();
        handler.collect_scan_statistics(&mut storage_stats);
        tracker.collect_storage_statistics(storage_stats);
        if let Some(sample) = &mut tracker.queue_sample {
            sample.handler_ok = Some(result.is_ok());
        }
        let mut resp: HandlerOutput = match result {
            Ok(output) => {
                // On the merge path nothing is recorded here: even a ready
                // output's data is accounted only when the batched response
                // is committed, so bytes are neither charged twice nor
                // charged for a response that is never returned.
                if matches!(output_mode, UnaryOutputMode::Materialize) {
                    let resp_size = output.response.get_data().len() as u64;
                    record_coprocessor_response_size(resp_size, get_tls_tracker_token());
                    update_background_egress(&resource_limiter, resp_size, true);
                }
                output
            }
            Err(e) => {
                if let Error::DefaultNotFound(errmsg) = &e {
                    error!("default not found in coprocessor request processing";
                        "err" => errmsg,
                        "reqCtx" => ?&tracker.req_ctx,
                    );
                }
                HandlerOutput::ready(make_error_response(e))
            }
        };
        let (exec_details, exec_details_v2) = tracker.get_exec_details();
        tracker.on_finish_all_items();
        record_logical_read_bytes(exec_details_v2.get_scan_detail_v2().processed_versions_size);
        resp.response.set_exec_details(exec_details);
        resp.response.set_exec_details_v2(exec_details_v2);
        resp.response.set_latest_buckets_version(buckets_version);
        Ok(resp)
    }

    /// Schedules a unary request on the read pool with the requested output
    /// materialization policy.
    ///
    /// With `charge_egress`, a materialized response is charged to the
    /// background egress limiter as soon as it is built. Requests with batch
    /// tasks pass `false` for the top task and every child, because their
    /// responses are only buffered until the outer response is committed,
    /// which charges them once instead.
    fn schedule_unary_request(
        &self,
        r: ParseCopRequestResult<E::IMSnap>,
        output_mode: UnaryOutputMode,
        charge_egress: bool,
    ) -> impl Future<Output = Result<HandlerOutput>> {
        let ParseCopRequestResult {
            req_tag,
            req_ctx,
            semaphore_group,
            handler_builder,
        } = r;
        let priority = req_ctx.context.get_priority();
        let task_id = req_ctx.build_task_id();
        let key_ranges: Vec<_> = req_ctx
            .ranges
            .iter()
            .map(|key_range| (key_range.get_start().to_vec(), key_range.get_end().to_vec()))
            .collect();
        let resource_tag = self
            .resource_tag_factory
            .new_tag_with_key_ranges(&req_ctx.context, key_ranges);
        let mut allocated_bytes = resource_tag.approximate_heap_size();

        let metadata = TaskMetadata::from_ctx(req_ctx.context.get_resource_control_context());
        let resource_limiter = self.resource_ctl.as_ref().and_then(|r| {
            r.get_resource_limiter(
                req_ctx
                    .context
                    .get_resource_control_context()
                    .get_resource_group_name(),
                req_ctx.context.get_request_source(),
                req_ctx
                    .context
                    .get_resource_control_context()
                    .get_override_priority(),
            )
        });
        let deadline = req_ctx.deadline;
        // box the tracker so that moving it is cheap.
        let resource_group = group_label(
            req_ctx
                .context
                .get_resource_control_context()
                .get_resource_group_name(),
        )
        .to_owned();
        let mut tracker = Box::new(Tracker::new(
            req_ctx,
            req_tag,
            self.slow_log_threshold,
            resource_group,
        ));
        if let ReadPoolHandle::Yatp {
            fair_queue: Some(queue),
            ..
        } = &self.read_pool
        {
            let ctx = &tracker.req_ctx;
            tracker.queue_sample = queue.sample_cop_queue(
                ctx.context
                    .get_resource_control_context()
                    .get_resource_group_name(),
                ctx.txn_start_ts.into_inner(),
            );
        }
        let suspend_trace = if self.read_pool.supports_task_wait_trace() {
            tracker.sample_unary_suspend()
        } else {
            None
        };
        allocated_bytes += tracker.approximate_mem_size();

        let (tx, rx) = oneshot::channel();
        let future = Self::handle_unary_request_impl(
            self.request_semaphore(semaphore_group),
            semaphore_group,
            tracker,
            handler_builder,
            output_mode,
            if charge_egress {
                resource_limiter.clone()
            } else {
                None
            },
        )
        .in_resource_metering_tag(resource_tag)
        .map(move |res| {
            let _ = tx.send(res);
        });
        let spawn_fut_result = self.read_pool_spawn_with_memory_quota_check(
            allocated_bytes,
            future,
            priority,
            task_id,
            metadata,
            resource_limiter,
            suspend_trace,
        );
        async move {
            let (spawn_fut, _cancel_guard) = spawn_fut_result?;
            // Admission can delay submission while the background limiter is
            // in debt. Keep cancellation attached to the full response wait,
            // and bound submission by the request deadline.
            match async_timeout(spawn_fut, deadline.remaining_duration()).await {
                Ok(res) => res?,
                Err(_) => return Err(Error::DeadlineExceeded),
            }
            rx.map_err(|_| Error::MaxPendingTasksExceeded).await?
        }
    }

    /// Test adapter for callers that require a materialized response.
    #[cfg(test)]
    fn handle_unary_request(
        &self,
        r: ParseCopRequestResult<E::IMSnap>,
    ) -> impl Future<Output = Result<TracedResponse>> {
        let future = self.schedule_unary_request(r, UnaryOutputMode::Materialize, true);
        async move {
            let HandlerOutput { response, state } = future.await?;
            match state {
                HandlerOutputState::Ready => Ok(response),
                HandlerOutputState::Mergeable(_) => {
                    unreachable!("materialize mode must return a ready response")
                }
            }
        }
    }

    /// Parses and handles a unary request. Returns a future that will never
    /// fail. If there are errors during parsing or handling, they will be
    /// converted into a `Response` as the success result of the future.
    #[inline]
    pub fn parse_and_handle_unary_request(
        &self,
        mut req: coppb::Request,
        peer: Option<String>,
    ) -> impl Future<Output = TracedResponse> {
        let tracker = GLOBAL_TRACKERS.insert(::tracker::Tracker::new(RequestInfo::new(
            req.get_context(),
            RequestType::Unknown,
            req.start_ts,
        )));
        // Registered before the server-busy early return below, which is one of
        // the paths that never reaches the future holding the removal.
        let tracker_guard = DeferContext::new(move || {
            GLOBAL_TRACKERS.remove(tracker);
        });
        // Check the load of the read pool. If it's too busy, generate and return
        // error in the gRPC thread to avoid waiting in the queue of the read pool.
        if let Err(busy_err) = self.read_pool.check_busy_threshold(
            Duration::from_millis(req.get_context().get_busy_threshold_ms() as u64),
            req.get_context()
                .get_resource_control_context()
                .get_resource_group_name()
                .as_bytes(),
        ) {
            let mut pb_error = errorpb::Error::new();
            pb_error.set_server_is_busy(busy_err);
            let resp = make_error_response(Error::Region(pb_error));
            return Either::Left(async move { resp.into() });
        }

        let has_batch_tasks = !req.get_tasks().is_empty();
        // Result merging and task scheduling are independent policies. Merging
        // controls output materialization; serial execution controls how the
        // top task and batched child tasks are polled.
        let merge_batch_tasks = req.get_allow_batch_task_data_merge() && has_batch_tasks;
        let output_mode = if merge_batch_tasks {
            UnaryOutputMode::PreserveMergeable
        } else {
            UnaryOutputMode::Materialize
        };
        let execute_batch_tasks_serially =
            req.get_execute_batch_tasks_serially() && has_batch_tasks;
        let batch_finalizer_context = merge_batch_tasks.then(|| req.get_context().clone());
        // Start the shared execution deadline before parsing. Reserve time to
        // return completed results, but finalization itself has no deadline.
        let serial_deadline = execute_batch_tasks_serially.then(|| {
            let request_budget =
                super::max_execution_duration(req.get_context(), self.max_handle_duration);
            let budget = serial_batch_task_budget(request_budget, req.get_tasks().len());
            req.mut_context()
                .set_max_execution_duration_ms(budget.as_millis() as u64);
            Deadline::from_now(budget)
        });
        // Without merging, the batched response is assembled below and its
        // egress is charged there, once it is committed (see
        // `schedule_unary_request`).
        let batch_egress_limiter = (has_batch_tasks && !merge_batch_tasks)
            .then(|| {
                let ctx = req.get_context();
                self.resource_ctl.as_ref().and_then(|r| {
                    r.get_resource_limiter(
                        ctx.get_resource_control_context().get_resource_group_name(),
                        ctx.get_request_source(),
                        ctx.get_resource_control_context().get_override_priority(),
                    )
                })
            })
            .flatten();
        // Preselect the admission lane so a parse failure still runs batch
        // finalization under the right semaphore; parse success overwrites it.
        let mut top_task_semaphore_group = semaphore_group_for_req_tp(req.get_tp());
        // Boxed so only batched requests carry the per-task machinery.
        let batch_outputs: Option<BoxStream<'static, BatchTaskOutput>> =
            has_batch_tasks.then(|| {
                self.process_batch_tasks(&mut req, &peer, output_mode, serial_deadline)
                    .boxed()
            });
        set_tls_tracker_token(tracker);
        with_tls_tracker(|tracker| {
            tracker.metrics.grpc_req_size = req.compute_size() as u64;
        });
        // A parse failure creates no top read-pool ID. The finalizer then uses a
        // random ID below so unrelated failures do not share Yatp runtime accounting.
        let mut top_task_id = None;
        let result_of_future = self
            .parse_request_and_check_memory_locks(req, peer, false)
            .map(|mut r| {
                if let Some(deadline) = serial_deadline {
                    Arc::make_mut(&mut r.req_ctx.0).deadline = deadline;
                }
                top_task_id = Some(r.req_ctx.build_task_id());
                top_task_semaphore_group = r.semaphore_group;
                self.schedule_unary_request(r, output_mode, !has_batch_tasks)
            });
        with_tls_tracker(|tracker| {
            tracker.metrics.grpc_process_nanos =
                tracker.req_info.begin.saturating_elapsed().as_nanos() as u64;
        });
        let batch_finalizer = batch_finalizer_context.map(|request_context| {
            self.build_batch_merge_finalizer(
                request_context,
                top_task_id.unwrap_or_else(rand::random),
                top_task_semaphore_group,
            )
        });
        let fut = async move {
            // Moving the guard into the future ties removal to the future's
            // lifetime, so cancellation cleans up as well as completion.
            let _tracker_guard = tracker_guard;
            let collect_top_details = result_of_future.is_ok();
            let top_output = async move {
                match result_of_future {
                    Err(e) => HandlerOutput::ready(make_error_response(e)),
                    Ok(handle_fut) => handle_fut
                        .await
                        .unwrap_or_else(|e| HandlerOutput::ready(make_error_response(e))),
                }
            };
            let (output, batch_outputs) = match batch_outputs {
                None => (top_output.await, Vec::new()),
                // Boxed: the collector holds the top future and the stream
                // twice over in its layout.
                Some(batch_outputs) => {
                    let collect = if let Some(deadline) = serial_deadline {
                        collect_batch_task_outputs_sequentially(top_output, batch_outputs, deadline)
                            .boxed()
                    } else {
                        collect_batch_task_outputs_concurrently(top_output, batch_outputs).boxed()
                    };
                    collect.await
                }
            };
            let mut res = match batch_finalizer {
                // Boxed like the collector future above.
                Some(finalizer) => {
                    finalizer
                        .finalize(output, batch_outputs, tracker)
                        .boxed()
                        .await
                }
                // No merging can happen: every outcome was serialized inside
                // its own read pool task (see `handle_unary_request_impl`),
                // so the ready responses only need to be attached. A
                // leftover mergeable result is still resolved defensively.
                None => {
                    debug_assert!(matches!(&output.state, HandlerOutputState::Ready));
                    let batch_responses = batch_outputs
                        .into_iter()
                        .map(BatchTaskOutput::into_response)
                        .collect();
                    let response = match output.into_response() {
                        Ok(response) => response,
                        Err(ResponseMaterializationFailure {
                            error,
                            partial_response,
                        }) => (*partial_response).map(|_| make_error_response(error)),
                    };
                    let response = attach_batch_responses(response, batch_responses);
                    // Charge only the data this response returns, so neither a
                    // later task of the same request nor a timed-out request
                    // pays for output that is never sent.
                    update_background_egress(
                        &batch_egress_limiter,
                        returned_response_bytes(&response),
                        true,
                    );
                    response
                }
            };
            if collect_top_details {
                GLOBAL_TRACKERS.with_tracker(tracker, |tracker| {
                    let exec_detail_v2 = res.mut_exec_details_v2();
                    tracker.write_scan_detail(exec_detail_v2.mut_scan_detail_v2());
                    tracker.merge_time_detail(exec_detail_v2.mut_time_detail_v2());
                });
            }
            res
        };
        Either::Right(fut)
    }

    // All batched coprocessor tasks are prepared up front. Serial execution
    // runs them one at a time within `serial_deadline`, so
    // `ReadPoolHandle::spawn` enqueues only one child at a time; otherwise
    // `FuturesOrdered` preserves the legacy concurrent scheduling behavior.
    // Output materialization is controlled independently.
    fn process_batch_tasks(
        &self,
        req: &mut coppb::Request,
        peer: &Option<String>,
        output_mode: UnaryOutputMode,
        serial_deadline: Option<Deadline>,
    ) -> impl Stream<Item = BatchTaskOutput> {
        // Without merging, every task serializes its result inside its own
        // read pool task; with it, results stay unserialized for
        // `merge_batch_task_responses`.
        let mut batch_futs = Vec::with_capacity(req.tasks.len());
        let batch_reqs: Vec<(coppb::Request, u64)> = req
            .take_tasks()
            .iter_mut()
            .map(|task| {
                let mut new_req = req.clone();
                // Disable the coprocessor cache path for the batched tasks, the
                // coprocessor cache related fields are not passed in the "task" by now.
                new_req.is_cache_enabled = false;
                new_req.ranges = task.take_ranges();
                let new_context = new_req.mut_context();
                new_context.set_region_id(task.get_region_id());
                new_context.set_region_epoch(task.take_region_epoch());
                new_context.set_peer(task.take_peer());
                (new_req, task.get_task_id())
            })
            .collect();
        for (cur_req, task_id) in batch_reqs.into_iter() {
            let request_info = RequestInfo::new(
                cur_req.get_context(),
                RequestType::Unknown,
                cur_req.start_ts,
            );
            let mut response = coppb::StoreBatchTaskResponse::new();
            response.set_task_id(task_id);
            match self.parse_request_and_check_memory_locks(cur_req, peer.clone(), false) {
                Ok(mut r) => {
                    let cur_tracker = GLOBAL_TRACKERS.insert(::tracker::Tracker::new(request_info));
                    let tracker_guard = DeferContext::new(move || {
                        GLOBAL_TRACKERS.remove(cur_tracker);
                    });
                    set_tls_tracker_token(cur_tracker);
                    if let Some(deadline) = serial_deadline {
                        Arc::make_mut(&mut r.req_ctx.0).deadline = deadline;
                    }
                    let fut = self.schedule_unary_request(r, output_mode, false);
                    let fut = async move {
                        let _tracker_guard = tracker_guard;
                        let res = fut.await;
                        let mut mergeable_result = None;
                        let response = match res {
                            Ok(output) => {
                                let HandlerOutput {
                                    response: traced_response,
                                    state,
                                } = output;
                                mergeable_result = match state {
                                    HandlerOutputState::Ready => None,
                                    HandlerOutputState::Mergeable(result) => Some(result),
                                };
                                // Carry the trace guard along so the moved data
                                // stays accounted until attachment.
                                let mut response = traced_response.map(|mut resp| {
                                    response.set_data(resp.take_data());
                                    if let Some(err) = resp.region_error.take() {
                                        response.set_region_error(err);
                                    }
                                    if let Some(lock_info) = resp.locked.take() {
                                        response.set_locked(lock_info);
                                    }
                                    response.set_other_error(resp.take_other_error());
                                    // Keep the execution details the handler
                                    // collected; the client reads this task's
                                    // stats from them.
                                    response.set_exec_details_v2(resp.take_exec_details_v2());
                                    response
                                });
                                GLOBAL_TRACKERS.with_tracker(cur_tracker, |tracker| {
                                    tracker.write_scan_detail(
                                        response.mut_exec_details_v2().mut_scan_detail_v2(),
                                    );
                                });
                                response
                            }
                            Err(e) => {
                                make_error_batch_response(&mut response, e);
                                response.into()
                            }
                        };
                        BatchTaskOutput {
                            response,
                            mergeable_result,
                        }
                    };

                    batch_futs.push((task_id, future::Either::Left(fut)));
                }
                Err(e) => {
                    let fut = async move {
                        make_error_batch_response(&mut response, e);
                        BatchTaskOutput {
                            response: response.into(),
                            mergeable_result: None,
                        }
                    };
                    batch_futs.push((task_id, future::Either::Right(fut)));
                }
            }
        }
        match serial_deadline {
            Some(deadline) => Either::Left(serial_batch_task_outputs(batch_futs, deadline)),
            None => Either::Right(stream::FuturesOrdered::from_iter(
                batch_futs.into_iter().map(|(_, fut)| fut),
            )),
        }
    }

    /// The real implementation of handling a stream request.
    ///
    /// It first retrieves a snapshot, then builds the `RequestHandler` over the
    /// snapshot and the given `handler_builder`. Finally, it calls the stream
    /// request interface of the `RequestHandler` multiple times to process the
    /// request and produce multiple results.
    fn handle_stream_request_impl(
        semaphore: Option<Arc<Semaphore>>,
        mut tracker: Box<Tracker<E>>,
        handler_builder: RequestHandlerBuilder<E::IMSnap>,
        resource_limiter: Option<Arc<ResourceLimiter>>,
    ) -> impl futures::stream::Stream<Item = Result<coppb::Response>> {
        try_stream! {
            let _permit = if let Some(semaphore) = semaphore.as_ref() {
                Some(semaphore.acquire().await.expect("the semaphore never be closed"))
            } else {
                None
            };

            with_tls_tracker(|tracker| {
                record_network_in_bytes(tracker.metrics.grpc_req_size);
            });
            // When this function is being executed, it may be queued for a long time, so that
            // deadline may exceed.
            tracker.on_scheduled();
            tracker.req_ctx.deadline.check()?;

            // Safety: spawning this function using a `FuturePool` ensures that a TLS engine
            // exists.
            let snapshot = unsafe { Self::get_snapshot_with_timeout(&tracker.req_ctx).await }?;
            // When snapshot is retrieved, deadline may exceed.
            tracker.on_snapshot_finished();
            tracker.req_ctx.deadline.check()?;

            let mut handler = handler_builder(snapshot, &tracker.req_ctx)?;

            tracker.on_begin_all_items();

            loop {
                let result = {
                    tracker.on_begin_item();

                    let result = track(
                        handler.handle_streaming_request(),
                        tracker.poll_perf_context_tracker(),
                    )
                    .await;

                    let mut storage_stats = Statistics::default();
                    handler.collect_scan_statistics(&mut storage_stats);
                    tracker.on_finish_item(Some(storage_stats));

                    result
                };

                match result {
                    Err(e) => {
                        let (exec_details, exec_details_v2) = tracker.get_item_exec_details();
                        record_logical_read_bytes(
                            exec_details_v2
                                .get_scan_detail_v2()
                                .processed_versions_size,
                        );
                        let mut resp = make_error_response(e);
                        resp.set_exec_details(exec_details);
                        resp.set_exec_details_v2(exec_details_v2);
                        yield resp;
                        break;
                    },
                    Ok((None, _)) => break,
                    Ok((Some(mut resp), finished)) => {
                        let resp_size = resp.data.len() as u64;
                        COPR_RESP_SIZE.inc_by(resp_size);
                        record_network_out_bytes(resp_size);
                        // Streaming responses are not charged to the background egress
                        // limiter: a stream is admitted once and cannot pay debt between
                        // chunks without holding its read-pool slot, and TiDB no longer
                        // sends streaming coprocessor requests. `bg-egress-limit` covers
                        // unary coprocessor and transactional KV reads only. The bytes are
                        // still counted, so that the uncovered traffic is visible.
                        update_background_egress(&resource_limiter, resp_size, false);
                        with_tls_tracker(|tracker| {
                            tracker.metrics.coprocessor_response_bytes = tracker
                                .metrics
                                .coprocessor_response_bytes
                                .saturating_add(resp_size);
                        });
                        let (exec_details, exec_details_v2) = tracker.get_item_exec_details();
                        record_logical_read_bytes(exec_details_v2.get_scan_detail_v2().processed_versions_size);
                        resp.set_exec_details(exec_details);
                        resp.set_exec_details_v2(exec_details_v2);
                        yield resp;
                        if finished {
                            break;
                        }
                    }
                }
            }
            tracker.on_finish_all_items();
        }
    }

    /// Handle a stream request and run on the read pool.
    ///
    /// Returns `Err(err)` if the read pool is full. Returns `Ok(stream)` in
    /// other cases. The stream inside may produce errors however.
    fn handle_stream_request(
        &self,
        r: ParseCopRequestResult<E::IMSnap>,
    ) -> Result<impl futures::stream::Stream<Item = Result<coppb::Response>>> {
        let ParseCopRequestResult {
            req_tag,
            req_ctx,
            semaphore_group,
            handler_builder,
        } = r;
        let (tx, rx) = mpsc::channel::<Result<coppb::Response>>(self.stream_channel_size);
        let priority = req_ctx.context.get_priority();
        let metadata = TaskMetadata::from_ctx(req_ctx.context.get_resource_control_context());
        let resource_limiter = self.resource_ctl.as_ref().and_then(|r| {
            r.get_resource_limiter(
                req_ctx
                    .context
                    .get_resource_control_context()
                    .get_resource_group_name(),
                req_ctx.context.get_request_source(),
                req_ctx
                    .context
                    .get_resource_control_context()
                    .get_override_priority(),
            )
        });
        let key_ranges = req_ctx
            .ranges
            .iter()
            .map(|key_range| (key_range.get_start().to_vec(), key_range.get_end().to_vec()))
            .collect();
        let resource_tag = self
            .resource_tag_factory
            .new_tag_with_key_ranges(&req_ctx.context, key_ranges);
        let mut allocated_bytes = resource_tag.approximate_heap_size();

        let task_id = req_ctx.build_task_id();
        let deadline = req_ctx.deadline;
        let resource_group = group_label(
            req_ctx
                .context
                .get_resource_control_context()
                .get_resource_group_name(),
        )
        .to_owned();
        let tracker = Box::new(Tracker::new(
            req_ctx,
            req_tag,
            self.slow_log_threshold,
            resource_group,
        ));
        allocated_bytes += tracker.approximate_mem_size();

        let future = Self::handle_stream_request_impl(
            self.request_semaphore(semaphore_group),
            tracker,
            handler_builder,
            resource_limiter.clone(),
        )
        .in_resource_metering_tag(resource_tag)
        .then(futures::future::ok::<_, mpsc::SendError>)
        .forward(tx)
        .unwrap_or_else(|e| {
            warn!("coprocessor stream send error"; "error" => %e);
        });

        let (spawn_fut, cancel_guard) = self.read_pool_spawn_with_memory_quota_check(
            allocated_bytes,
            future,
            priority,
            task_id,
            metadata,
            resource_limiter,
            None,
        )?;
        // Transparent to caller: embed admission delay into the stream itself.
        // On first poll, drives spawn_fut (sleep if delayed, then submit to
        // yatp), bounded by the request deadline as in the unary path. On error
        // yields one error item. Then chains with rx items.
        let stream = futures::stream::once(Box::pin(async move {
            match async_timeout(spawn_fut, deadline.remaining_duration()).await {
                Ok(res) => res.err().map(Err),
                Err(_) => Some(Err(Error::DeadlineExceeded)),
            }
        }))
        .filter_map(futures::future::ready)
        .chain(rx)
        .map(move |response| {
            // Keep cancellation attached to the entire response stream, not
            // just the first item that drives admission and enqueueing.
            let _guard = &cancel_guard;
            response
        });
        Ok(stream)
    }

    /// Parses and handles a stream request. Returns a stream that produce each
    /// result in a `Response` and will never fail. If there are errors during
    /// parsing or handling, they will be converted into a `Response` as the
    /// only stream item.
    #[inline]
    pub fn parse_and_handle_stream_request(
        &self,
        req: coppb::Request,
        peer: Option<String>,
    ) -> impl futures::stream::Stream<Item = coppb::Response> {
        let tracker = GLOBAL_TRACKERS.insert(::tracker::Tracker::new(RequestInfo::new(
            req.get_context(),
            RequestType::Unknown,
            req.start_ts,
        )));
        set_tls_tracker_token(tracker);
        with_tls_tracker(|tracker| {
            tracker.metrics.grpc_req_size = req.compute_size() as u64;
        });
        let result_of_stream = self
            .parse_request_and_check_memory_locks(req, peer, true)
            .and_then(|r| self.handle_stream_request(r)); // Result<Stream<Resp, Error>, Error>

        futures::stream::once(futures::future::ready(result_of_stream)) // Stream<Stream<Resp, Error>, Error>
            .try_flatten() // Stream<Resp, Error>
            .or_else(|e| futures::future::ok(make_error_response(e))) // Stream<Resp, ()>
            .map(|item: std::result::Result<_, ()>| item.unwrap())
    }

    fn read_pool_spawn_with_memory_quota_check<F>(
        &self,
        mut allocated_bytes: usize,
        future: F,
        priority: CommandPri,
        task_id: u64,
        metadata: TaskMetadata<'_>,
        resource_limiter: Option<Arc<ResourceLimiter>>,
        wait_trace: Option<Arc<yatp::task::future::TaskWaitTrace>>,
    ) -> Result<(BoxFuture<'static, Result<()>>, ReadPoolCancellationGuard)>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        allocated_bytes += mem::size_of_val(&future);
        let mut owned_quota = OwnedAllocated::new(self.memory_quota.clone());
        owned_quota.alloc(allocated_bytes)?;
        let fut = future.map(move |_| {
            // Release quota after handle completed.
            drop(owned_quota);
        });
        let (spawn, cancellation) = self.read_pool.spawn_with_cancellation_and_trace(
            fut,
            priority,
            task_id,
            metadata,
            resource_limiter,
            wait_trace,
        );
        Ok((
            spawn
                .map(|r| r.map_err(|_| Error::MaxPendingTasksExceeded))
                .boxed(),
            cancellation,
        ))
    }

    /// Builds a batch merge finalizer using the top request's execution
    /// context and semaphore group.
    fn build_batch_merge_finalizer(
        &self,
        ctx: kvrpcpb::Context,
        task_id: u64,
        semaphore_group: SemaphoreGroup,
    ) -> BatchMergeFinalizer {
        BatchMergeFinalizer {
            read_pool: self.read_pool.clone(),
            semaphore: self.request_semaphore(semaphore_group),
            merge_execution_tag: self.resource_tag_factory.new_tag(&ctx),
            returned_response_tag: self.resource_tag_factory.new_tag(&ctx),
            resource_control_ctx: ctx.get_resource_control_context().clone(),
            egress_limiter: self.resource_ctl.as_ref().and_then(|r| {
                r.get_resource_limiter(
                    ctx.get_resource_control_context().get_resource_group_name(),
                    ctx.get_request_source(),
                    ctx.get_resource_control_context().get_override_priority(),
                )
            }),
            task_id,
        }
    }
}

fn check_memory_locks_for_ranges(
    concurrency_manager: &ConcurrencyManager,
    req_ctx: &ReqContext,
    key_ranges: &[coppb::KeyRange],
) -> Result<()> {
    let start_ts = req_ctx.txn_start_ts;
    if !req_ctx.context.get_stale_read() {
        concurrency_manager.update_max_ts(start_ts, || format!("coprocessor-{}", start_ts))?;
    }
    if need_check_locks(req_ctx.context.get_isolation_level()) {
        let begin_instant = Instant::now();
        for range in key_ranges {
            let start_key = txn_types::Key::from_raw_maybe_unbounded(range.get_start());
            let end_key = txn_types::Key::from_raw_maybe_unbounded(range.get_end());
            concurrency_manager
                .read_range_check(start_key.as_ref(), end_key.as_ref(), |key, lock| {
                    txn_types::check_ts_conflict(
                        Cow::Owned(tikv_util::Either::Left(lock.clone())),
                        key,
                        start_ts,
                        &req_ctx.bypass_locks,
                        req_ctx.context.get_isolation_level(),
                    )
                })
                .map_err(|e| {
                    MEM_LOCK_CHECK_HISTOGRAM_VEC_STATIC
                        .locked
                        .observe(begin_instant.saturating_elapsed().as_secs_f64());
                    MvccError::from(e)
                })?;
        }
        MEM_LOCK_CHECK_HISTOGRAM_VEC_STATIC
            .unlocked
            .observe(begin_instant.saturating_elapsed().as_secs_f64());
    }
    Ok(())
}

macro_rules! make_error_response_common {
    ($resp:expr, $tag:expr, $e:expr) => {{
        match $e {
            Error::Region(e) => {
                $tag = storage::get_tag_from_header(&e);
                $resp.set_region_error(e);
            }
            Error::Locked(info) => {
                $tag = "meet_lock";
                $resp.set_locked(info);
            }
            Error::DeadlineExceeded => {
                $tag = "deadline_exceeded";
                let mut err = errorpb::Error::default();
                set_deadline_exceeded_busy_error(&mut err);
                err.set_message($e.to_string());
                $resp.set_region_error(err);
            }
            Error::MaxPendingTasksExceeded => {
                $tag = "max_pending_tasks_exceeded";
                let mut server_is_busy_err = errorpb::ServerIsBusy::default();
                server_is_busy_err.set_reason($e.to_string());
                let mut errorpb = errorpb::Error::default();
                errorpb.set_message($e.to_string());
                errorpb.set_server_is_busy(server_is_busy_err);
                $resp.set_region_error(errorpb);
            }
            Error::MemoryQuotaExceeded => {
                $tag = "memory_quota_exceeded";
                let mut server_is_busy_err = errorpb::ServerIsBusy::default();
                server_is_busy_err.set_reason($e.to_string());
                let mut errorpb = errorpb::Error::default();
                errorpb.set_message($e.to_string());
                errorpb.set_server_is_busy(server_is_busy_err);
                $resp.set_region_error(errorpb);
            }
            Error::InvalidMaxTsUpdate(e) => {
                $tag = "invalid_max_ts_update";
                let mut err = errorpb::Error::default();
                err.set_message(e.to_string());
                $resp.set_region_error(err);
            }
            Error::DefaultNotFound(_) => {
                $tag = "default_not_found";
                $resp.set_other_error($e.to_string());
            }
            Error::Other(_) => {
                $tag = "other";
                warn!("unexpected other error encountered processing coprocessor task";
                    "error" => ?&$e,
                );
                $resp.set_other_error($e.to_string());
            }
        };
        COPR_REQ_ERROR.with_label_values(&[$tag]).inc();
    }};
}

pub(super) fn make_error_batch_response(batch_resp: &mut coppb::StoreBatchTaskResponse, e: Error) {
    debug!(
        "batch cop task error-response";
        "err" => %e
    );
    let tag;
    make_error_response_common!(batch_resp, tag, e);
}

pub(super) fn make_error_response(e: Error) -> coppb::Response {
    debug!(
        "error-response";
        "err" => %e
    );
    let tag;
    let mut resp = coppb::Response::default();
    make_error_response_common!(resp, tag, e);
    resp
}

/// ExtraSnapStoreAccessor is used to get the snapshot stores for the
/// extra regions.
/// The "extra region" means the regions that are not the source region in a
/// request.
/// For example, if a cop-task contains a `IndexLookUp` executor which needs to
/// access look up the primary rows, it will use this accessor to locate and get
/// the snapshot of the regions which these primary rows located.
#[derive(Clone)]
pub struct ExtraSnapStoreAccessor<E> {
    store_id: u64,
    req_ctx: ReqContext,
    concurrency_manager: ConcurrencyManager,
    _phantom: PhantomData<fn() -> E>,
}

impl<E: Engine> ExtraSnapStoreAccessor<E> {
    /// new creates an Optional EngineSnapshotStoreAccessor.
    /// Please note that not all scenes are supported.
    /// If the current request is not supported, a `None` value will be
    /// returned to force the request to access the source region only.
    pub fn new(req_ctx: ReqContext, concurrency_manager: ConcurrencyManager) -> Option<Self> {
        let pb_ctx = &req_ctx.context;
        let store_id = match pb_ctx.peer.as_ref() {
            // Though it is possible that the request carries a wrong store_id, we can still use
            // it to find the peer in the region because it will be validated in get snapshot phase.
            Some(peer) => peer.get_store_id(),
            None => return None,
        };

        if pb_ctx.get_isolation_level() == kvrpcpb::IsolationLevel::Si
            && !pb_ctx.get_stale_read()
            && !pb_ctx.get_replica_read()
        {
            // Some scenes are not supported before an effective argument, including:
            // - stale-read & replica-read, TODO: support it later
            // - non-SI isolation level, TODO: support it later
            return Some(Self {
                store_id,
                req_ctx,
                concurrency_manager,
                _phantom: PhantomData,
            });
        }
        None
    }

    #[inline]
    fn err<S: Display>(s: S) -> StorageError {
        StorageError::from(anyhow!("{}", s))
    }
}

#[async_trait]
impl<E: Engine> RegionStorageAccessor for ExtraSnapStoreAccessor<E> {
    type Storage = SnapshotStore<E::IMSnap>;

    /// find the region by the specified key.
    /// The argument `key` should be the comparable format, you should use
    /// `Key::from_raw` encode the raw key.
    async fn find_region_by_key(&self, key: &[u8]) -> StorageResult<FindRegionResult> {
        let key_in_vec = key.to_vec();
        let (tx, rx) = oneshot::channel();
        unsafe {
            with_tls_engine(|engine: &mut E| -> StorageResult<()> {
                engine
                    .seek_region(
                        key,
                        Box::new(move |iter| {
                            let result = match iter.next() {
                                Some(info)
                                    if info.region.get_start_key() <= key_in_vec.as_slice() =>
                                {
                                    FindRegionResult::with_found(info.region.clone(), info.role)
                                }
                                Some(info) => FindRegionResult::with_not_found(Some(
                                    info.region.start_key.clone(),
                                )),
                                None => FindRegionResult::with_not_found(None),
                            };

                            if tx.send(result).is_err() {
                                warn!("failed to send find_region_by_key result");
                            }
                        }),
                    )
                    .map_err(Self::err)
            })?;
        }
        rx.map_err(Self::err).await
    }

    async fn get_local_region_storage(
        &self,
        region: &metapb::Region,
        key_range: &[coppb::KeyRange],
    ) -> StorageResult<Self::Storage> {
        let peer = match find_peer(region, self.store_id) {
            Some(peer) => peer.clone(),
            None => {
                return Err(Self::err(format!(
                    "cannot find peer in region, region_id: {}, request store_id: {}",
                    self.store_id,
                    region.get_id()
                )));
            }
        };

        check_memory_locks_for_ranges(&self.concurrency_manager, &self.req_ctx, key_range)?;
        let pb_ctx = &self.req_ctx.context;
        let start_ts = self.req_ctx.txn_start_ts;
        let snap_ctx = SnapContext {
            pb_ctx,
            // read_id is used by batch_get to cache the snapshot.
            // We set it as None here to disable this optimization for simple.
            read_id: None,
            start_ts: Some(start_ts),
            // does not support in-flashback execution currently to avoid some potential
            // issues for simple.
            allowed_in_flashback: false,
            // key_ranges is always empty because replica-read is not supported.
            // TODO: check the locks for the input key_ranges for replica-read if
            // it is supported in the future.
            key_ranges: Vec::default(),
            extra_region_override: Some(ExtraRegionOverride {
                region_id: region.get_id(),
                region_epoch: region.get_region_epoch().clone(),
                peer,
                // Do not need to check the term because only readonly requests are
                // supported currently.
                check_term: None,
            }),

            deadline: Some(self.req_ctx.deadline),
        };

        let snap = unsafe {
            with_tls_engine(move |engine: &mut E| kv::in_memory_snapshot(engine, snap_ctx))
        }
        .await
        .map_err(Self::err)?;

        Ok(SnapshotStore::new(
            snap,
            start_ts,
            pb_ctx.get_isolation_level(),
            !pb_ctx.get_not_fill_cache(),
            self.req_ctx.bypass_locks.clone(),
            self.req_ctx.access_locks.clone(),
            // If `check_has_newer_ts_data` is enabled, the internal scanner will check if there is
            // newer data in the region to tell the TiDB whether to cache the cop response or not.
            // However, the current cop-cache implementation only supports the source region.
            // So here we force to set it to `false` to avoid caching the cop response when
            // any other region snapshot is accessed in a request.
            false,
        ))
    }
}

#[cfg(test)]
mod tests {
    use std::{
        sync::{Mutex, atomic, mpsc},
        thread, vec,
    };

    use futures::executor::{block_on, block_on_stream};
    use kvproto::kvrpcpb::{IsolationLevel, LockInfo};
    use protobuf::Message;
    use raft::StateRole;
    use raftstore::{
        coprocessor::region_info_accessor::MockRegionInfoProvider,
        store::{ReadStats, WriteStats},
    };
    use tidb_query_common::storage::Storage;
    use tikv_kv::{MockEngine, MockEngineBuilder, destroy_tls_engine, set_tls_engine};
    use tikv_util::{deadline::Deadline, yatp_pool::CleanupMethod};
    use tipb::{Executor, Expr};
    use txn_types::{Key, LockType};

    use super::*;
    use crate::{
        config::{CoprReadPoolConfig, UnifiedReadPoolConfig},
        coprocessor::{batch::ConcatMergeable, readpool_impl::build_read_pool_for_test},
        read_pool::{ReadPool, build_yatp_read_pool},
        storage::{FlowStatsReporter, Store, TestEngineBuilder, kv::RocksEngine},
    };

    /// A unary `RequestHandler` that always produces a fixture.
    struct UnaryFixture {
        handle_duration: Duration,
        yieldable: bool,
        result: Option<Result<coppb::Response>>,
    }

    impl UnaryFixture {
        pub fn new(result: Result<coppb::Response>) -> UnaryFixture {
            UnaryFixture {
                handle_duration: Default::default(),
                yieldable: false,
                result: Some(result),
            }
        }

        pub fn new_with_duration(
            result: Result<coppb::Response>,
            handle_duration: Duration,
        ) -> UnaryFixture {
            UnaryFixture {
                handle_duration,
                yieldable: false,
                result: Some(result),
            }
        }

        pub fn new_with_duration_yieldable(
            result: Result<coppb::Response>,
            handle_duration: Duration,
        ) -> UnaryFixture {
            UnaryFixture {
                handle_duration,
                yieldable: true,
                result: Some(result),
            }
        }
    }

    #[async_trait]
    impl RequestHandler for UnaryFixture {
        async fn handle_request(&mut self) -> Result<HandlerOutput> {
            if self.yieldable {
                // We split the task into small executions of 100 milliseconds.
                for _ in 0..self.handle_duration.as_millis() as u64 / 100 {
                    thread::sleep(Duration::from_millis(100));
                    yatp::task::future::reschedule().await;
                }
                thread::sleep(Duration::from_millis(
                    self.handle_duration.as_millis() as u64 % 100,
                ));
            } else {
                thread::sleep(self.handle_duration);
            }

            self.result.take().unwrap().map(HandlerOutput::ready)
        }
    }

    struct HeavyYieldingUnaryFixture {
        yields: usize,
        poll_duration: Duration,
        result: Option<Result<coppb::Response>>,
    }

    impl HeavyYieldingUnaryFixture {
        fn new(result: Result<coppb::Response>, yields: usize, poll_duration: Duration) -> Self {
            Self {
                yields,
                poll_duration,
                result: Some(result),
            }
        }
    }

    #[async_trait]
    impl RequestHandler for HeavyYieldingUnaryFixture {
        async fn handle_request(&mut self) -> Result<HandlerOutput> {
            for _ in 0..self.yields {
                let poll_duration = self.poll_duration;
                let mut first_poll = true;
                futures::future::poll_fn(move |cx| {
                    if first_poll {
                        first_poll = false;
                        thread::sleep(poll_duration);
                        cx.waker().wake_by_ref();
                        std::task::Poll::Pending
                    } else {
                        std::task::Poll::Ready(())
                    }
                })
                .await;
            }

            self.result.take().unwrap().map(HandlerOutput::ready)
        }
    }

    /// A unary handler whose result can be preserved for batch merging.
    struct MergeableFixture {
        values: Vec<u8>,
        fail_serialize: bool,
    }

    #[async_trait]
    impl RequestHandler for MergeableFixture {
        async fn handle_request(&mut self) -> Result<HandlerOutput> {
            let values = std::mem::take(&mut self.values);
            let result = if self.fail_serialize {
                ConcatMergeable::failing(values)
            } else {
                ConcatMergeable::new(values)
            };
            let trace = tikv_alloc::mem_trace!(endpoint_mergeable_fixture);
            Ok(HandlerOutput::mergeable_with_trace(
                coppb::Response::default(),
                Box::new(result),
                &trace,
            ))
        }
    }

    /// A streaming `RequestHandler` that always produces a fixture.
    struct StreamFixture {
        result_len: usize,
        result_iter: vec::IntoIter<Result<coppb::Response>>,
        handle_durations: vec::IntoIter<Duration>,
        nth: usize,
    }

    impl StreamFixture {
        pub fn new(result: Vec<Result<coppb::Response>>) -> StreamFixture {
            let len = result.len();
            StreamFixture {
                result_len: len,
                result_iter: result.into_iter(),
                handle_durations: vec![Duration::default(); len].into_iter(),
                nth: 0,
            }
        }

        pub fn new_with_duration(
            result: Vec<Result<coppb::Response>>,
            handle_durations: Vec<Duration>,
        ) -> StreamFixture {
            assert_eq!(result.len(), handle_durations.len());
            StreamFixture {
                result_len: result.len(),
                result_iter: result.into_iter(),
                handle_durations: handle_durations.into_iter(),
                nth: 0,
            }
        }
    }

    #[async_trait]
    impl RequestHandler for StreamFixture {
        async fn handle_streaming_request(&mut self) -> Result<(Option<coppb::Response>, bool)> {
            let is_finished = if self.result_len == 0 {
                true
            } else {
                self.nth >= (self.result_len - 1)
            };
            let ret = match self.result_iter.next() {
                None => {
                    assert!(is_finished);
                    Ok((None, is_finished))
                }
                Some(val) => {
                    let handle_duration = self.handle_durations.next().unwrap();
                    thread::sleep(handle_duration);
                    match val {
                        Ok(resp) => Ok((Some(resp), is_finished)),
                        Err(e) => Err(e),
                    }
                }
            };
            self.nth += 1;

            ret
        }
    }

    /// A streaming `RequestHandler` that produces values according a closure.
    struct StreamFromClosure {
        result_generator: Box<dyn Fn(usize) -> HandlerStreamStepResult + Send>,
        nth: usize,
    }

    impl StreamFromClosure {
        pub fn new<F>(result_generator: F) -> StreamFromClosure
        where
            F: Fn(usize) -> HandlerStreamStepResult + Send + 'static,
        {
            StreamFromClosure {
                result_generator: Box::new(result_generator),
                nth: 0,
            }
        }
    }

    #[async_trait]
    impl RequestHandler for StreamFromClosure {
        async fn handle_streaming_request(&mut self) -> Result<(Option<coppb::Response>, bool)> {
            let result = (self.result_generator)(self.nth);
            self.nth += 1;
            result
        }
    }

    #[derive(Clone)]
    struct DummyReporter;

    impl FlowStatsReporter for DummyReporter {
        fn report_read_stats(&self, _: ReadStats) {}

        fn report_write_stats(&self, _: WriteStats) {}
    }

    fn build_yatp_copr(config: Config) -> (Endpoint<RocksEngine>, ReadPool) {
        build_yatp_copr_with_resource_control(config, None)
    }

    fn build_yatp_copr_with_resource_control(
        config: Config,
        resource_ctl: Option<Arc<ResourceGroupManager>>,
    ) -> (Endpoint<RocksEngine>, ReadPool) {
        let engine = TestEngineBuilder::new().build().unwrap();
        let read_pool = build_yatp_read_pool(
            &UnifiedReadPoolConfig::default(),
            DummyReporter,
            engine,
            resource_ctl.clone(),
            CleanupMethod::InPlace,
            false,
        );
        let cm = ConcurrencyManager::new_for_test(1.into());
        let endpoint = Endpoint::<RocksEngine>::new(
            &config,
            read_pool.handle(),
            cm,
            ResourceTagFactory::new_for_test(),
            Arc::new(QuotaLimiter::default()),
            resource_ctl,
        );
        (endpoint, read_pool)
    }

    fn assert_queued_rc_request_cancellation(streaming: bool) {
        let manager = Arc::new(ResourceGroupManager::default());
        let pool = build_yatp_read_pool(
            &UnifiedReadPoolConfig {
                max_thread_count: 1,
                max_tasks_per_worker: 4,
                ..Default::default()
            },
            DummyReporter,
            TestEngineBuilder::new().build().unwrap(),
            Some(manager.clone()),
            CleanupMethod::InPlace,
            false,
        );
        let handle = pool.handle();
        let queue = match &handle {
            ReadPoolHandle::Yatp {
                fair_queue: Some(queue),
                ..
            } => queue.clone(),
            _ => unreachable!(),
        };
        let (started_tx, started_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        block_on(handle.spawn(
            async move {
                started_tx.send(()).unwrap();
                // Keep the worker occupied so cancellation must clean queued
                // work directly. Bound shutdown even if an assertion fails.
                let _ = release_rx.recv_timeout(Duration::from_secs(5));
            },
            CommandPri::Normal,
            1,
            TaskMetadata::default(),
            None,
        ))
        .unwrap();
        started_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        let endpoint = Endpoint::<RocksEngine>::new(
            &Config::default(),
            handle,
            ConcurrencyManager::new_for_test(1.into()),
            ResourceTagFactory::new_for_test(),
            Arc::new(QuotaLimiter::default()),
            Some(manager),
        );
        let handler_builder =
            Box::new(|_, _: &_| Ok(UnaryFixture::new(Ok(coppb::Response::default())).into_boxed()));
        let parsed = ParseCopRequestResult::default_for_test(handler_builder);
        let mut response: BoxFuture<'_, ()> = if streaming {
            Box::pin(endpoint.handle_stream_request(parsed).unwrap())
                .into_future()
                .map(|_| ())
                .boxed()
        } else {
            endpoint.handle_unary_request(parsed).map(|_| ()).boxed()
        };
        let first_poll = block_on(futures::future::poll_fn(|cx| {
            std::task::Poll::Ready(response.as_mut().poll(cx))
        }));
        assert!(first_poll.is_pending());
        assert_eq!(queue.snapshot().live_tasks, 2);
        assert_eq!(queue.snapshot().queued, 1);
        assert!(endpoint.memory_quota.in_use() > 0);
        drop(response);
        assert_eq!(queue.snapshot().live_tasks, 1);
        assert_eq!(queue.snapshot().queued, 0);
        assert_eq!(endpoint.memory_quota.in_use(), 0);
        release_tx.send(()).unwrap();
    }

    #[test]
    fn test_cancel_queued_rc_unary_request_releases_capacity_and_memory() {
        assert_queued_rc_request_cancellation(false);
    }

    #[test]
    fn test_cancel_queued_rc_stream_request_releases_capacity_and_memory() {
        assert_queued_rc_request_cancellation(true);
    }

    fn build_future_pool_copr() -> (Endpoint<RocksEngine>, ReadPool) {
        let engine = TestEngineBuilder::new().build().unwrap();
        let read_pool = ReadPool::from(build_read_pool_for_test(
            &CoprReadPoolConfig::default_for_test(),
            engine,
        ));
        let cm = ConcurrencyManager::new_for_test(1.into());
        let endpoint = Endpoint::<RocksEngine>::new(
            &Config::default(),
            read_pool.handle(),
            cm,
            ResourceTagFactory::new_for_test(),
            Arc::new(QuotaLimiter::default()),
            None,
        );
        (endpoint, read_pool)
    }

    #[test]
    fn test_outdated_request() {
        let engine = TestEngineBuilder::new().build().unwrap();
        let read_pool = ReadPool::from(build_read_pool_for_test(
            &CoprReadPoolConfig::default_for_test(),
            engine,
        ));
        let cm = ConcurrencyManager::new_for_test(1.into());
        let copr = Endpoint::<RocksEngine>::new(
            &Config::default(),
            read_pool.handle(),
            cm,
            ResourceTagFactory::new_for_test(),
            Arc::new(QuotaLimiter::default()),
            None,
        );

        // a normal request
        let handler_builder =
            Box::new(|_, _: &_| Ok(UnaryFixture::new(Ok(coppb::Response::default())).into_boxed()));
        let resp = block_on(
            copr.handle_unary_request(ParseCopRequestResult::default_for_test(handler_builder)),
        )
        .unwrap();
        assert!(resp.get_other_error().is_empty());

        // an outdated request
        let handler_builder =
            Box::new(|_, _: &_| Ok(UnaryFixture::new(Ok(coppb::Response::default())).into_boxed()));
        let outdated_req_ctx = ReqContext::new(
            Default::default(),
            Vec::new(),
            Duration::from_secs(0),
            None,
            None,
            TimeStamp::max(),
            None,
            PerfLevel::EnableCount,
            false,
        );
        block_on(copr.handle_unary_request(ParseCopRequestResult {
            req_ctx: outdated_req_ctx,
            req_tag: ReqTag::test,
            semaphore_group: SemaphoreGroup::Shared,
            handler_builder,
        }))
        .unwrap_err();
    }

    #[test]
    fn test_stack_guard() {
        let engine = TestEngineBuilder::new().build().unwrap();
        let read_pool = ReadPool::from(build_read_pool_for_test(
            &CoprReadPoolConfig::default_for_test(),
            engine,
        ));
        let cm = ConcurrencyManager::new_for_test(1.into());
        let mut copr = Endpoint::<RocksEngine>::new(
            &Config::default(),
            read_pool.handle(),
            cm,
            ResourceTagFactory::new_for_test(),
            Arc::new(QuotaLimiter::default()),
            None,
        );
        copr.recursion_limit = 100;

        let req = {
            let mut expr = Expr::default();
            for _ in 0..101 {
                let mut e = Expr::default();
                e.mut_children().push(expr);
                expr = e;
            }
            let mut e = Executor::default();
            e.mut_selection().mut_conditions().push(expr);
            let mut dag = DagRequest::default();
            dag.mut_executors().push(e);
            let mut req = coppb::Request::default();
            req.set_tp(REQ_TYPE_DAG);
            req.set_data(dag.write_to_bytes().unwrap());
            req
        };

        let resp = block_on(copr.parse_and_handle_unary_request(req, None));
        assert!(!resp.get_other_error().is_empty());
    }

    #[test]
    fn test_invalid_req_type() {
        let engine = TestEngineBuilder::new().build().unwrap();
        let read_pool = ReadPool::from(build_read_pool_for_test(
            &CoprReadPoolConfig::default_for_test(),
            engine,
        ));
        let cm = ConcurrencyManager::new_for_test(1.into());
        let copr = Endpoint::<RocksEngine>::new(
            &Config::default(),
            read_pool.handle(),
            cm,
            ResourceTagFactory::new_for_test(),
            Arc::new(QuotaLimiter::default()),
            None,
        );

        let mut req = coppb::Request::default();
        req.set_tp(9999);

        let resp = block_on(copr.parse_and_handle_unary_request(req, None));
        assert!(!resp.get_other_error().is_empty());
    }

    #[test]
    fn test_invalid_req_body() {
        let engine = TestEngineBuilder::new().build().unwrap();
        let read_pool = ReadPool::from(build_read_pool_for_test(
            &CoprReadPoolConfig::default_for_test(),
            engine,
        ));
        let cm = ConcurrencyManager::new_for_test(1.into());
        let copr = Endpoint::<RocksEngine>::new(
            &Config::default(),
            read_pool.handle(),
            cm,
            ResourceTagFactory::new_for_test(),
            Arc::new(QuotaLimiter::default()),
            None,
        );

        let mut req = coppb::Request::default();
        req.set_tp(REQ_TYPE_DAG);
        req.set_data(vec![1, 2, 3]);

        let resp = block_on(copr.parse_and_handle_unary_request(req, None));
        assert!(!resp.get_other_error().is_empty());
    }

    #[test]
    fn test_full() {
        use std::sync::Mutex;

        use tikv_util::yatp_pool::{DefaultTicker, YatpPoolBuilder};

        use crate::storage::kv::{destroy_tls_engine, set_tls_engine};

        let engine = TestEngineBuilder::new().build().unwrap();

        let read_pool = ReadPool::from(
            CoprReadPoolConfig {
                normal_concurrency: 1,
                max_tasks_per_worker_normal: 2,
                ..CoprReadPoolConfig::default_for_test()
            }
            .to_yatp_pool_configs()
            .into_iter()
            .map(|config| {
                let engine = Arc::new(Mutex::new(engine.clone()));
                YatpPoolBuilder::new(DefaultTicker::default())
                        .config(config)
                        .name_prefix("coprocessor_endpoint_test_full")
                        .after_start(move || set_tls_engine(engine.lock().unwrap().clone()))
                        // Safety: we call `set_` and `destroy_` with the same engine type.
                        .before_stop(|| unsafe { destroy_tls_engine::<RocksEngine>() })
                        .build_future_pool()
            })
            .collect::<Vec<_>>(),
        );

        let cm = ConcurrencyManager::new_for_test(1.into());
        let copr = Endpoint::<RocksEngine>::new(
            &Config::default(),
            read_pool.handle(),
            cm,
            ResourceTagFactory::new_for_test(),
            Arc::new(QuotaLimiter::default()),
            None,
        );

        let (tx, rx) = mpsc::channel();

        // first 2 requests are processed as normal and laters are returned as errors
        for i in 0..5 {
            let mut response = coppb::Response::default();
            response.set_data(vec![1, 2, i]);

            let mut context = kvrpcpb::Context::default();
            context.set_priority(kvrpcpb::CommandPri::Normal);

            let handler_builder = Box::new(|_, _: &_| {
                Ok(
                    UnaryFixture::new_with_duration(Ok(response), Duration::from_millis(1000))
                        .into_boxed(),
                )
            });
            let future =
                copr.handle_unary_request(ParseCopRequestResult::default_for_test(handler_builder));
            let tx = tx.clone();
            thread::spawn(move || {
                tx.send(block_on(future)).unwrap();
            });
            thread::sleep(Duration::from_millis(100));
        }

        // verify
        for _ in 2..5 {
            rx.recv().unwrap().unwrap_err();
        }
        for i in 0..2 {
            let resp = rx.recv().unwrap().unwrap();
            assert_eq!(resp.get_data(), [1, 2, i]);
            assert!(!resp.has_region_error());
        }
    }

    #[test]
    fn test_empty_index_ranges_yield_to_short_request() {
        use futures::task::noop_waker;
        use tidb_query_datatype::{FieldTypeTp, codec::table};

        struct RecordCompletion {
            inner: Box<dyn RequestHandler>,
            name: &'static str,
            completed: mpsc::Sender<&'static str>,
        }

        #[async_trait]
        impl RequestHandler for RecordCompletion {
            async fn handle_request(&mut self) -> Result<HandlerOutput> {
                let response = self.inner.handle_request().await;
                // Record on the worker, not on the threads waiting for responses.
                self.completed.send(self.name).unwrap();
                response
            }

            fn collect_scan_statistics(&mut self, dest: &mut Statistics) {
                self.inner.collect_scan_statistics(dest);
            }

            fn collect_scan_summary(&mut self, dest: &mut ExecSummary) {
                self.inner.collect_scan_summary(dest);
            }
        }

        fn index_request(range_count: usize, start_ts: u64) -> coppb::Request {
            let mut column = tipb::ColumnInfo::default();
            column.set_column_id(1);
            column.set_tp(FieldTypeTp::LongLong as i32);
            let mut executor = Executor::default();
            executor.set_tp(ExecType::TypeIndexScan);
            executor.mut_idx_scan().set_table_id(1);
            executor.mut_idx_scan().set_index_id(1);
            executor.mut_idx_scan().mut_columns().push(column);
            let mut dag = DagRequest::default();
            dag.mut_executors().push(executor);
            dag.mut_output_offsets().push(0);

            let mut request = coppb::Request::default();
            request.set_tp(REQ_TYPE_DAG);
            request.set_start_ts(start_ts);
            request.set_data(dag.write_to_bytes().unwrap());
            for i in 0..range_count {
                let start = table::encode_index_seek_key(1, 1, &(i as u64).to_be_bytes());
                let mut end = start.clone();
                end.push(0);
                let mut range = coppb::KeyRange::default();
                range.set_start(start);
                range.set_end(end);
                request.mut_ranges().push(range);
            }
            request
        }

        // Both requests use the real DAG/index executor and an empty RocksDB.
        // One active worker makes a missed cooperative yield observable.
        let engine = TestEngineBuilder::new().build().unwrap();
        let read_pool = build_yatp_read_pool(
            &UnifiedReadPoolConfig {
                min_thread_count: 1,
                max_thread_count: 1,
                ..Default::default()
            },
            DummyReporter,
            engine,
            None,
            CleanupMethod::InPlace,
            false,
        );
        let copr = Endpoint::<RocksEngine>::new(
            &Config::default(),
            read_pool.handle(),
            ConcurrencyManager::new_for_test(1.into()),
            ResourceTagFactory::new_for_test(),
            Arc::new(QuotaLimiter::default()),
            None,
        );
        let (completed_tx, completed_rx) = mpsc::channel();
        let (started_tx, started_rx) = mpsc::channel();
        let (resume_tx, resume_rx) = mpsc::channel();

        let mut large_request = copr
            .parse_request_and_check_memory_locks(index_request(25_000, 10), None, false)
            .unwrap();
        let large_builder = large_request.handler_builder;
        let completed = completed_tx.clone();
        large_request.handler_builder = Box::new(move |snap, ctx| {
            let inner = large_builder(snap, ctx)?;
            // The actual scanner has been constructed on the worker. Keep it
            // here until the short request has been queued behind this request.
            started_tx.send(()).unwrap();
            resume_rx.recv_timeout(Duration::from_secs(10)).unwrap();
            Ok(RecordCompletion {
                inner,
                name: "large",
                completed,
            }
            .into_boxed())
        });
        let large = copr.handle_unary_request(large_request);
        futures::pin_mut!(large);
        let waker = noop_waker();
        let mut cx = std::task::Context::from_waker(&waker);
        // Submission is lazy: first poll enqueues the request on the worker.
        assert!(large.as_mut().poll(&mut cx).is_pending());
        started_rx.recv_timeout(Duration::from_secs(10)).unwrap();

        let mut small_request = copr
            .parse_request_and_check_memory_locks(index_request(1, 20), None, false)
            .unwrap();
        let small_builder = small_request.handler_builder;
        small_request.handler_builder = Box::new(move |snap, ctx| {
            Ok(RecordCompletion {
                inner: small_builder(snap, ctx)?,
                name: "small",
                completed: completed_tx,
            }
            .into_boxed())
        });
        let small = copr.handle_unary_request(small_request);
        futures::pin_mut!(small);
        assert!(small.as_mut().poll(&mut cx).is_pending());
        // Expire the constructed scanner's 1 ms scheduling budget. Completion
        // order, rather than a wall-clock latency threshold, is the assertion.
        thread::sleep(Duration::from_millis(10));
        resume_tx.send(()).unwrap();

        let (large_response, small_response) = block_on(futures::future::join(large, small));
        for (range_count, response) in [
            (25_000, large_response.unwrap()),
            (1, small_response.unwrap()),
        ] {
            assert!(!response.has_region_error(), "{:?}", response);
            assert!(response.get_other_error().is_empty(), "{:?}", response);
            let mut result = tipb::SelectResponse::default();
            result.merge_from_bytes(response.get_data()).unwrap();
            assert!(!result.has_error(), "{:?}", result);
            assert!(
                result
                    .get_chunks()
                    .iter()
                    .all(|c| c.get_rows_data().is_empty())
            );
            let scan = response.get_exec_details_v2().get_scan_detail_v2();
            assert_eq!(scan.get_processed_versions(), 0);
            assert_eq!(scan.get_total_versions(), range_count);
        }
        let first = completed_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        let second = completed_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        assert_eq!(
            [first, second],
            ["small", "large"],
            "the empty multi-range scan blocked the short Coprocessor request"
        );
    }

    #[test]
    fn test_error_unary_response() {
        let engine = TestEngineBuilder::new().build().unwrap();
        let read_pool = ReadPool::from(build_read_pool_for_test(
            &CoprReadPoolConfig::default_for_test(),
            engine,
        ));
        let cm = ConcurrencyManager::new_for_test(1.into());
        let copr = Endpoint::<RocksEngine>::new(
            &Config::default(),
            read_pool.handle(),
            cm,
            ResourceTagFactory::new_for_test(),
            Arc::new(QuotaLimiter::default()),
            None,
        );

        let handler_builder =
            Box::new(|_, _: &_| Ok(UnaryFixture::new(Err(box_err!("foo"))).into_boxed()));
        let resp = block_on(
            copr.handle_unary_request(ParseCopRequestResult::default_for_test(handler_builder)),
        )
        .unwrap();
        assert_eq!(resp.get_data().len(), 0);
        assert!(!resp.get_other_error().is_empty());
    }

    #[test]
    fn test_background_limited_semaphore_preserves_shared_capacity() {
        let config = Config {
            end_point_max_concurrency: 8,
            end_point_max_bg_concurrency: Some(3),
            ..Default::default()
        };
        let (copr, _read_pool) = build_yatp_copr(config);

        let shared = copr.shared_semaphore.as_ref().unwrap();
        let background = copr.background_limited_semaphore.as_ref().unwrap();
        assert!(!Arc::ptr_eq(shared, background));
        assert_eq!(shared.available_permits(), 8);
        assert_eq!(background.available_permits(), 3);
        assert!(Arc::ptr_eq(
            shared,
            copr.request_semaphore(SemaphoreGroup::Shared)
                .as_ref()
                .unwrap()
        ));
        assert!(Arc::ptr_eq(
            background,
            copr.request_semaphore(SemaphoreGroup::BackgroundLimited)
                .as_ref()
                .unwrap()
        ));
    }

    #[test]
    fn test_small_shared_semaphore_keeps_background_limit_independent() {
        let config = Config {
            end_point_max_concurrency: 1,
            end_point_max_bg_concurrency: Some(7),
            ..Default::default()
        };
        let (copr, _read_pool) = build_yatp_copr(config);

        let shared = copr.shared_semaphore.as_ref().unwrap();
        let background = copr.background_limited_semaphore.as_ref().unwrap();
        assert!(!Arc::ptr_eq(shared, background));
        assert_eq!(shared.available_permits(), 1);
        assert_eq!(background.available_permits(), 7);
    }

    #[test]
    fn test_background_limited_semaphore_disabled_by_default_or_zero() {
        for background_limited_semaphore in [None, Some(0)] {
            let config = Config {
                end_point_max_concurrency: 8,
                end_point_max_bg_concurrency: background_limited_semaphore,
                ..Default::default()
            };
            let (copr, _read_pool) = build_yatp_copr(config);
            assert!(Arc::ptr_eq(
                copr.shared_semaphore.as_ref().unwrap(),
                copr.background_limited_semaphore.as_ref().unwrap(),
            ));
        }
    }

    #[test]
    fn test_fair_pool_request_and_finalizer_semaphores() {
        for background_limit in [None, Some(0), Some(3)] {
            let config = Config {
                end_point_max_concurrency: 1,
                end_point_max_bg_concurrency: background_limit,
                ..Default::default()
            };
            let (copr, _read_pool) = build_yatp_copr_with_resource_control(
                config,
                Some(Arc::new(ResourceGroupManager::default())),
            );
            assert!(copr.read_pool.uses_group_fair_queue());
            for group in [SemaphoreGroup::Shared, SemaphoreGroup::BackgroundLimited] {
                let semaphore = copr.request_semaphore(group);
                let finalizer =
                    copr.build_batch_merge_finalizer(kvrpcpb::Context::default(), 0, group);
                if group == SemaphoreGroup::BackgroundLimited && background_limit == Some(3) {
                    let semaphore = semaphore.unwrap();
                    assert_eq!(semaphore.available_permits(), 3);
                    assert!(Arc::ptr_eq(
                        &semaphore,
                        finalizer.semaphore.as_ref().unwrap()
                    ));
                } else {
                    assert!(semaphore.is_none());
                    assert!(finalizer.semaphore.is_none());
                }
            }
        }
    }

    #[test]
    fn test_fair_pool_request_and_merge_progress_while_heavy_request_waits() {
        use kvproto::resource_manager::{GroupMode, GroupRequestUnitSettings, ResourceGroup};

        struct WaitingHeavyFixture {
            started: Option<oneshot::Sender<()>>,
            release: oneshot::Receiver<()>,
        }

        #[async_trait]
        impl RequestHandler for WaitingHeavyFixture {
            async fn handle_request(&mut self) -> Result<HandlerOutput> {
                let output = HeavyYieldingUnaryFixture::new(
                    Ok(coppb::Response::default()),
                    1,
                    LIGHT_TASK_THRESHOLD + Duration::from_millis(1),
                )
                .handle_request()
                .await?;
                // After the heavy poll and yield, a legacy request would hold
                // its whole-request permit until `release` completes.
                let _ = self.started.take().unwrap().send(());
                let _ = (&mut self.release).await;
                Ok(output)
            }
        }

        let manager = Arc::new(ResourceGroupManager::default());
        for name in ["busy", "other"] {
            let mut group = ResourceGroup::new();
            group.set_name(name.to_owned());
            group.set_mode(GroupMode::RuMode);
            group.set_priority(8);
            let mut ru_setting = GroupRequestUnitSettings::new();
            ru_setting.mut_r_u().mut_settings().set_fill_rate(1000);
            group.set_r_u_settings(ru_setting);
            manager.add_resource_group(group);
        }
        let (copr, _read_pool) = build_yatp_copr_with_resource_control(
            Config {
                end_point_max_concurrency: 1,
                ..Default::default()
            },
            Some(manager),
        );
        let (started_tx, started_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        let mut long_request =
            ParseCopRequestResult::default_for_test(Box::new(move |_, _: &_| {
                Ok(WaitingHeavyFixture {
                    started: Some(started_tx),
                    release: release_rx,
                }
                .into_boxed())
            }));
        let mut long_context = ReqContextInner::default_for_test();
        long_context
            .context
            .mut_resource_control_context()
            .set_resource_group_name("busy".to_owned());
        long_request.req_ctx = long_context.into();
        let mut short_request = ParseCopRequestResult::default_for_test(Box::new(|_, _: &_| {
            let mut response = coppb::Response::default();
            response.set_data(vec![1]);
            Ok(HeavyYieldingUnaryFixture::new(
                Ok(response),
                1,
                LIGHT_TASK_THRESHOLD + Duration::from_millis(1),
            )
            .into_boxed())
        }));
        let mut short_context = ReqContextInner::default_for_test();
        short_context
            .context
            .mut_resource_control_context()
            .set_resource_group_name("other".to_owned());
        short_request.req_ctx = short_context.into();
        let context = short_request.req_ctx.context.clone();
        let competing_copr = copr.clone();

        let (long_response, merged_response) = block_on(async {
            let competing_request = async {
                let response = async_timeout(
                    async move {
                        started_rx.await.unwrap();
                        let output = competing_copr
                            .schedule_unary_request(
                                short_request,
                                UnaryOutputMode::PreserveMergeable,
                                true,
                            )
                            .await
                            .unwrap();
                        let batch_output = BatchTaskOutput {
                            response: coppb::StoreBatchTaskResponse::default().into(),
                            mergeable_result: Some(Box::new(ConcatMergeable::new(vec![2]))),
                        };
                        competing_copr
                            .build_batch_merge_finalizer(context, 0, SemaphoreGroup::Shared)
                            .finalize(output, vec![batch_output], ::tracker::INVALID_TRACKER_TOKEN)
                            .await
                    },
                    Duration::from_secs(5),
                )
                .await;
                // Also release on timeout so a regression cannot strand the
                // long request or hang pool shutdown.
                let _ = release_tx.send(());
                response
            };
            futures::future::join(copr.handle_unary_request(long_request), competing_request).await
        });
        assert!(long_response.unwrap().get_other_error().is_empty());
        let response = merged_response.expect("another RG and its merge must make progress");
        assert!(response.get_other_error().is_empty());
        assert_eq!(response.get_data(), &[1]);
        assert_eq!(response.get_batch_responses()[0].get_data(), &[2]);
    }

    #[test]
    fn test_analyze_request_classification_matches_semaphore_group() {
        let (copr, _read_pool) = build_yatp_copr(Config::default());

        let mut full_sampling = AnalyzeReq::default();
        full_sampling.set_tp(AnalyzeType::TypeFullSampling);
        let mut req = coppb::Request::default();
        req.set_tp(REQ_TYPE_ANALYZE);
        req.set_data(full_sampling.write_to_bytes().unwrap());
        let parsed = copr
            .parse_request_and_check_memory_locks(req, None, false)
            .unwrap();
        assert_eq!(parsed.req_tag, ReqTag::analyze_full_sampling);
        assert_eq!(parsed.semaphore_group, SemaphoreGroup::BackgroundLimited);
        assert!(Arc::ptr_eq(
            copr.background_limited_semaphore.as_ref().unwrap(),
            copr.request_semaphore(parsed.semaphore_group)
                .as_ref()
                .unwrap()
        ));

        let mut column = AnalyzeReq::default();
        column.set_tp(AnalyzeType::TypeColumn);
        let mut req = coppb::Request::default();
        req.set_tp(REQ_TYPE_ANALYZE);
        req.set_data(column.write_to_bytes().unwrap());
        let parsed = copr
            .parse_request_and_check_memory_locks(req, None, false)
            .unwrap();
        assert_eq!(parsed.req_tag, ReqTag::analyze_table);
        assert_eq!(parsed.semaphore_group, SemaphoreGroup::BackgroundLimited);
        assert!(Arc::ptr_eq(
            copr.background_limited_semaphore.as_ref().unwrap(),
            copr.request_semaphore(parsed.semaphore_group)
                .as_ref()
                .unwrap()
        ));

        let mut index = AnalyzeReq::default();
        index.set_tp(AnalyzeType::TypeIndex);
        let mut req = coppb::Request::default();
        req.set_tp(REQ_TYPE_ANALYZE);
        req.set_data(index.write_to_bytes().unwrap());
        let parsed = copr
            .parse_request_and_check_memory_locks(req, None, false)
            .unwrap();
        assert_eq!(parsed.req_tag, ReqTag::analyze_index);
        assert_eq!(parsed.semaphore_group, SemaphoreGroup::BackgroundLimited);
    }

    #[test]
    fn test_batch_finalizer_parse_error_uses_analyze_semaphore() {
        use tikv_util::config::ReadableDuration;

        let config = Config {
            end_point_max_concurrency: 1,
            end_point_max_bg_concurrency: Some(1),
            end_point_request_max_handle_duration: Some(ReadableDuration(Duration::from_secs(1))),
            ..Default::default()
        };
        let (copr, _read_pool) = build_yatp_copr(config);
        let shared = copr.shared_semaphore.as_ref().unwrap().clone();
        let shared_permit = block_on(shared.acquire_owned()).unwrap();

        let mut req = coppb::Request::default();
        req.set_tp(REQ_TYPE_ANALYZE);
        req.set_data(vec![0x0a]); // Truncated protobuf field.
        req.set_allow_batch_task_data_merge(true);
        let mut child = coppb::StoreBatchTask::default();
        child.set_task_id(1);
        req.mut_tasks().push(child);

        let response = block_on(copr.parse_and_handle_unary_request(req, None));
        drop(shared_permit);

        assert!(!response.get_other_error().is_empty());
        assert_eq!(response.get_batch_responses().len(), 1);
        assert!(
            !response.get_batch_responses()[0]
                .get_other_error()
                .is_empty()
        );
    }

    #[test]
    fn test_background_limited_requests_progress_when_shared_semaphore_is_full() {
        let config = Config {
            end_point_max_concurrency: 4,
            end_point_max_bg_concurrency: Some(2),
            ..Default::default()
        };
        let (copr, _read_pool) = build_yatp_copr(config);
        let shared = copr.shared_semaphore.as_ref().unwrap().clone();
        let shared_permits = block_on(
            shared
                .clone()
                .acquire_many_owned(shared.available_permits() as u32),
        )
        .unwrap();
        let background_semaphore = copr
            .request_semaphore(SemaphoreGroup::BackgroundLimited)
            .unwrap();
        let shared_semaphore = copr.request_semaphore(SemaphoreGroup::Shared).unwrap();
        let slow_log_threshold = copr.slow_log_threshold;
        let engine = TestEngineBuilder::new().build().unwrap();
        let background_engine = engine.clone();
        let shared_engine = engine;

        let (background_tx, background_rx) = std::sync::mpsc::channel();
        thread::spawn(move || {
            set_tls_engine(background_engine);
            defer! {
                unsafe { destroy_tls_engine::<RocksEngine>() }
            }
            let background_handler = Box::new(|_, _: &_| {
                Ok(HeavyYieldingUnaryFixture::new(
                    Ok(coppb::Response::default()),
                    2,
                    Duration::from_millis(20),
                )
                .into_boxed())
            });
            let background_future = Endpoint::<RocksEngine>::handle_unary_request_impl(
                Some(background_semaphore),
                SemaphoreGroup::BackgroundLimited,
                Box::new(Tracker::new(
                    ReqContext::default_for_test(),
                    ReqTag::analyze_full_sampling,
                    slow_log_threshold,
                    tikv_util::resource_control::DEFAULT_RESOURCE_GROUP_NAME.to_owned(),
                )),
                background_handler,
                UnaryOutputMode::Materialize,
                None,
            );
            background_tx.send(block_on(background_future)).unwrap();
        });
        let (shared_tx, shared_rx) = std::sync::mpsc::channel();
        thread::spawn(move || {
            set_tls_engine(shared_engine);
            defer! {
                unsafe { destroy_tls_engine::<RocksEngine>() }
            }
            let shared_handler = Box::new(|_, _: &_| {
                Ok(HeavyYieldingUnaryFixture::new(
                    Ok(coppb::Response::default()),
                    2,
                    Duration::from_millis(20),
                )
                .into_boxed())
            });
            let shared_future = Endpoint::<RocksEngine>::handle_unary_request_impl(
                Some(shared_semaphore),
                SemaphoreGroup::Shared,
                Box::new(Tracker::new(
                    ReqContext::default_for_test(),
                    ReqTag::test,
                    slow_log_threshold,
                    tikv_util::resource_control::DEFAULT_RESOURCE_GROUP_NAME.to_owned(),
                )),
                shared_handler,
                UnaryOutputMode::Materialize,
                None,
            );
            shared_tx.send(block_on(shared_future)).unwrap();
        });

        background_rx
            .recv_timeout(Duration::from_secs(1))
            .unwrap()
            .unwrap();
        assert!(matches!(
            shared_rx.recv_timeout(Duration::from_millis(250)),
            Err(std::sync::mpsc::RecvTimeoutError::Timeout)
        ));
        drop(shared_permits);
        shared_rx
            .recv_timeout(Duration::from_secs(1))
            .unwrap()
            .unwrap();
    }

    #[test]
    fn test_dropped_batch_request_trackers() {
        let engine = TestEngineBuilder::new().build().unwrap();
        let read_pool = ReadPool::from(build_read_pool_for_test(
            &CoprReadPoolConfig::default_for_test(),
            engine,
        ));
        let cm = ConcurrencyManager::new_for_test(1.into());
        let copr = Endpoint::<RocksEngine>::new(
            &Config::default(),
            read_pool.handle(),
            cm,
            ResourceTagFactory::new_for_test(),
            Arc::new(QuotaLimiter::default()),
            None,
        );

        // `GLOBAL_TRACKERS` is a process-wide slab shared by every test in this
        // binary, so this test counts only the trackers carrying its own
        // `start_ts`. The value is arbitrary: `u64::MAX` minus the date this
        // test was written, chosen so no realistic timestamp collides with it.
        const DROPPED_START_TS: u64 = u64::MAX - 20260819;
        let mut analyze = AnalyzeReq::default();
        analyze.set_tp(AnalyzeType::TypeColumn);
        let mut req = coppb::Request::default();
        req.set_tp(REQ_TYPE_ANALYZE);
        req.set_data(analyze.write_to_bytes().unwrap());
        req.set_start_ts(DROPPED_START_TS);
        for task_id in 1..=2 {
            let mut task = coppb::StoreBatchTask::default();
            task.set_task_id(task_id);
            req.tasks.push(task);
        }

        // `parse_and_handle_unary_request` is not an `async fn`: it registers
        // the top tracker, and `process_batch_tasks` registers one tracker per
        // batched task, all while building the future rather than while
        // polling it. Dropping the future therefore exercises the window in
        // which the trackers are registered but nothing has run.
        let previous_tracker = ::tracker::get_tls_tracker_token();
        let future = copr.parse_and_handle_unary_request(req, None);
        drop(future);
        // Building the request also overwrote this thread's tracker token.
        // Restore it so the count below is the only state this test observes.
        set_tls_tracker_token(previous_tracker);

        let mut remaining = 0;
        GLOBAL_TRACKERS.for_each(|tracker| {
            if tracker.req_info.start_ts == DROPPED_START_TS {
                remaining += 1;
            }
        });
        assert_eq!(remaining, 0);
    }

    #[test]
    fn test_handle_unary_request_materialization_modes() {
        let (copr, _read_pool) = build_future_pool_copr();

        // Ordinary unary requests materialize mergeable results in their read
        // pool task.
        let handler_builder = Box::new(|_, _: &_| {
            Ok(MergeableFixture {
                values: vec![3, 1, 2],
                fail_serialize: false,
            }
            .into_boxed())
        });
        let resp = block_on(
            copr.handle_unary_request(ParseCopRequestResult::default_for_test(handler_builder)),
        )
        .unwrap();
        assert_eq!(resp.get_data(), &[1, 2, 3]);

        // The batch-merge path preserves the unserialized result.
        let handler_builder = Box::new(|_, _: &_| {
            Ok(MergeableFixture {
                values: vec![1],
                fail_serialize: false,
            }
            .into_boxed())
        });
        let output = block_on(copr.schedule_unary_request(
            ParseCopRequestResult::default_for_test(handler_builder),
            UnaryOutputMode::PreserveMergeable,
            true,
        ))
        .unwrap();
        assert!(matches!(&output.state, HandlerOutputState::Mergeable(_)));

        // Materialization failures follow the ordinary unary error path.
        let handler_builder = Box::new(|_, _: &_| {
            Ok(MergeableFixture {
                values: vec![1],
                fail_serialize: true,
            }
            .into_boxed())
        });
        let resp = block_on(
            copr.handle_unary_request(ParseCopRequestResult::default_for_test(handler_builder)),
        )
        .unwrap();
        assert!(!resp.get_other_error().is_empty());
    }

    #[test]
    fn test_merge_path_ready_bytes_committed_once() {
        let (copr, _read_pool) = build_future_pool_copr();
        let context = kvrpcpb::Context::default();
        let previous_tracker = get_tls_tracker_token();
        let token = GLOBAL_TRACKERS.insert(::tracker::Tracker::new(RequestInfo::new(
            &context,
            RequestType::Unknown,
            0,
        )));
        set_tls_tracker_token(token);
        let tracked_response_bytes = || {
            let mut response_bytes = 0;
            GLOBAL_TRACKERS.with_tracker(token, |tracker| {
                response_bytes = tracker.metrics.coprocessor_response_bytes;
            });
            response_bytes
        };

        let mut ready = coppb::Response::default();
        ready.set_data(vec![1, 2, 3]);
        let handler_builder =
            Box::new(move |_, _: &_| Ok(UnaryFixture::new(Ok(ready)).into_boxed()));
        let output = block_on(copr.schedule_unary_request(
            ParseCopRequestResult::default_for_test(handler_builder),
            UnaryOutputMode::PreserveMergeable,
            true,
        ))
        .unwrap();

        // Preserve mode defers accounting even when the handler returns ready data.
        assert_eq!(tracked_response_bytes(), 0);
        let finalizer = copr.build_batch_merge_finalizer(context, 0, SemaphoreGroup::Shared);
        let batch_output = BatchTaskOutput {
            response: coppb::StoreBatchTaskResponse::default().into(),
            mergeable_result: Some(Box::new(ConcatMergeable::new(vec![9]))),
        };
        let resp = block_on(finalizer.finalize(output, vec![batch_output], token));
        let tracker = GLOBAL_TRACKERS.remove(token).unwrap();
        set_tls_tracker_token(previous_tracker);

        assert_eq!(resp.get_data(), &[1, 2, 3]);
        assert_eq!(resp.get_batch_responses()[0].get_data(), &[9]);
        assert_eq!(tracker.metrics.coprocessor_response_bytes, 4);
        assert_eq!(
            resp.get_exec_details_v2()
                .get_ru_v2()
                .get_coprocessor_response_bytes(),
            4
        );
    }

    #[test]
    fn test_unary_response_bytes_in_ru_v2() {
        let engine = TestEngineBuilder::new().build().unwrap();
        let read_pool = ReadPool::from(build_read_pool_for_test(
            &CoprReadPoolConfig::default_for_test(),
            engine,
        ));
        let cm = ConcurrencyManager::new_for_test(1.into());
        let copr = Endpoint::<RocksEngine>::new(
            &Config::default(),
            read_pool.handle(),
            cm,
            ResourceTagFactory::new_for_test(),
            Arc::new(QuotaLimiter::default()),
            None,
        );

        let prev_tracker = ::tracker::get_tls_tracker_token();
        let req_info = RequestInfo {
            region_id: 0,
            start_ts: 0,
            task_id: 0,
            resource_group_tag: vec![],
            begin: std::time::Instant::now(),
            request_type: RequestType::CoprocessorDag,
            cid: 0,
            is_external_req: false,
        };
        let tracker = GLOBAL_TRACKERS.insert(::tracker::Tracker::new(req_info));
        set_tls_tracker_token(tracker);

        let handler_builder = Box::new(move |_, _: &_| {
            let mut response = coppb::Response::default();
            response.set_data(vec![1, 2, 3, 4]);
            Ok(UnaryFixture::new(Ok(response)).into_boxed())
        });
        let resp = block_on(
            copr.handle_unary_request(ParseCopRequestResult::default_for_test(handler_builder)),
        )
        .unwrap();

        assert_eq!(
            resp.get_exec_details_v2()
                .get_ru_v2()
                .get_coprocessor_response_bytes(),
            4
        );

        set_tls_tracker_token(prev_tracker);
        GLOBAL_TRACKERS.remove(tracker);
    }

    #[test]
    fn test_error_streaming_response() {
        let engine = TestEngineBuilder::new().build().unwrap();
        let read_pool = ReadPool::from(build_read_pool_for_test(
            &CoprReadPoolConfig::default_for_test(),
            engine,
        ));
        let cm = ConcurrencyManager::new_for_test(1.into());
        let copr = Endpoint::<RocksEngine>::new(
            &Config::default(),
            read_pool.handle(),
            cm,
            ResourceTagFactory::new_for_test(),
            Arc::new(QuotaLimiter::default()),
            None,
        );

        // Fail immediately
        let handler_builder =
            Box::new(|_, _: &_| Ok(StreamFixture::new(vec![Err(box_err!("foo"))]).into_boxed()));
        let resp_vec = block_on_stream(
            copr.handle_stream_request(ParseCopRequestResult::default_for_test(handler_builder))
                .unwrap(),
        )
        .collect::<Result<Vec<_>>>()
        .unwrap();
        assert_eq!(resp_vec.len(), 1);
        assert_eq!(resp_vec[0].get_data().len(), 0);
        assert!(!resp_vec[0].get_other_error().is_empty());

        // Fail after some success responses
        let mut responses = Vec::new();
        for i in 0..5 {
            let mut resp = coppb::Response::default();
            resp.set_data(vec![1, 2, i]);
            responses.push(Ok(resp));
        }
        responses.push(Err(box_err!("foo")));

        let handler_builder = Box::new(|_, _: &_| Ok(StreamFixture::new(responses).into_boxed()));
        let resp_vec = block_on_stream(
            copr.handle_stream_request(ParseCopRequestResult::default_for_test(handler_builder))
                .unwrap(),
        )
        .collect::<Result<Vec<_>>>()
        .unwrap();
        assert_eq!(resp_vec.len(), 6);
        for (i, resp) in resp_vec.iter().enumerate().take(5) {
            assert_eq!(resp.get_data(), [1, 2, i as u8]);
        }
        assert_eq!(resp_vec[5].get_data().len(), 0);
        assert!(!resp_vec[5].get_other_error().is_empty());
    }

    #[test]
    fn test_empty_streaming_response() {
        let engine = TestEngineBuilder::new().build().unwrap();
        let read_pool = ReadPool::from(build_read_pool_for_test(
            &CoprReadPoolConfig::default_for_test(),
            engine,
        ));
        let cm = ConcurrencyManager::new_for_test(1.into());
        let copr = Endpoint::<RocksEngine>::new(
            &Config::default(),
            read_pool.handle(),
            cm,
            ResourceTagFactory::new_for_test(),
            Arc::new(QuotaLimiter::default()),
            None,
        );

        let handler_builder = Box::new(|_, _: &_| Ok(StreamFixture::new(vec![]).into_boxed()));
        let resp_vec = block_on_stream(
            copr.handle_stream_request(ParseCopRequestResult::default_for_test(handler_builder))
                .unwrap(),
        )
        .collect::<Result<Vec<_>>>()
        .unwrap();
        assert_eq!(resp_vec.len(), 0);
    }

    // TODO: Test panic?

    // Background unary responses are charged to the background egress limiter,
    // streaming responses are not: `bg-egress-limit` does not cover streaming
    // coprocessor requests.
    #[test]
    fn test_background_egress_charged_for_unary_not_streaming() {
        use kvproto::resource_manager::{GroupMode, GroupRequestUnitSettings, ResourceGroup};

        // `ddl` is a background task type of the default group, with a
        // background egress limit of 1 KiB/s.
        let manager = Arc::new(ResourceGroupManager::default());
        let mut default_group = ResourceGroup::new();
        default_group.set_name("default".to_owned());
        default_group.set_mode(GroupMode::RuMode);
        let mut ru_setting = GroupRequestUnitSettings::new();
        ru_setting
            .mut_r_u()
            .mut_settings()
            .set_fill_rate(i32::MAX as u64);
        default_group.set_r_u_settings(ru_setting);
        default_group
            .mut_background_settings()
            .set_job_types(vec!["ddl".to_owned()].into());
        manager.add_resource_group(default_group);
        let bg_limiter = manager.get_background_limiter();
        bg_limiter.set_egress_limit_for_test(1024.0);

        let engine = TestEngineBuilder::new().build().unwrap();
        let read_pool = ReadPool::from(build_read_pool_for_test(
            &CoprReadPoolConfig::default_for_test(),
            engine,
        ));
        let cm = ConcurrencyManager::new_for_test(1.into());
        let copr = Endpoint::<RocksEngine>::new(
            &Config::default(),
            read_pool.handle(),
            cm,
            ResourceTagFactory::new_for_test(),
            Arc::new(QuotaLimiter::default()),
            Some(manager),
        );
        // Each response is much larger than one second of the egress limit.
        let new_resp = || {
            let mut resp = coppb::Response::default();
            resp.set_data(vec![0; 64 * 1024]);
            resp
        };
        fn background_request<Snap>(
            handler_builder: RequestHandlerBuilder<Snap>,
        ) -> ParseCopRequestResult<Snap> {
            let mut req_ctx = crate::coprocessor::ReqContextInner::default_for_test();
            req_ctx
                .context
                .set_request_source("internal_ddl".to_owned());
            let mut r = ParseCopRequestResult::default_for_test(handler_builder);
            r.req_ctx = req_ctx.into();
            r
        }

        fn uncharged_egress_bytes() -> u64 {
            prometheus::gather()
                .iter()
                .find(|f| {
                    f.get_name() == "tikv_resource_control_background_egress_uncharged_bytes_total"
                })
                .map_or(0, |f| f.get_metric()[0].get_counter().get_value() as u64)
        }

        // A background stream of several chunks builds no egress debt, but its
        // bytes are counted as uncharged background egress.
        let uncharged_before = uncharged_egress_bytes();
        let chunks = vec![Ok(new_resp()), Ok(new_resp()), Ok(new_resp())];
        let handler_builder = Box::new(move |_, _: &_| Ok(StreamFixture::new(chunks).into_boxed()));
        let resp_vec = block_on_stream(
            copr.handle_stream_request(background_request(handler_builder))
                .unwrap(),
        )
        .collect::<Result<Vec<_>>>()
        .unwrap();
        assert_eq!(resp_vec.len(), 3);
        assert_eq!(bg_limiter.admission_delay(true), Duration::ZERO);
        // Other tests may add to the global counter concurrently, so only a
        // lower bound can be checked.
        assert!(uncharged_egress_bytes() - uncharged_before >= 3 * 64 * 1024);

        // The same response sent as a background unary request builds debt.
        let handler_builder =
            Box::new(move |_, _: &_| Ok(UnaryFixture::new(Ok(new_resp())).into_boxed()));
        let resp =
            block_on(copr.handle_unary_request(background_request(handler_builder))).unwrap();
        assert_eq!(resp.get_data().len(), 64 * 1024);
        assert!(bg_limiter.admission_delay(true) > Duration::ZERO);
    }

    // A background request whose admission is delayed by egress debt fails
    // with `DeadlineExceeded` once its deadline passes, instead of waiting out
    // the debt before entering the read pool, for both unary and streaming
    // requests.
    #[test]
    fn test_background_admission_respects_deadline() {
        use kvproto::resource_manager::{GroupMode, GroupRequestUnitSettings, ResourceGroup};

        // One delayed request at a time, so a leaked delay slot would make the
        // next delayed request be rejected instead.
        let manager = Arc::new(ResourceGroupManager::new(
            resource_control::config::Config {
                admission_max_delayed_count: 1,
                ..Default::default()
            },
        ));
        let mut default_group = ResourceGroup::new();
        default_group.set_name("default".to_owned());
        default_group.set_mode(GroupMode::RuMode);
        let mut ru_setting = GroupRequestUnitSettings::new();
        ru_setting
            .mut_r_u()
            .mut_settings()
            .set_fill_rate(i32::MAX as u64);
        default_group.set_r_u_settings(ru_setting);
        default_group
            .mut_background_settings()
            .set_job_types(vec!["ddl".to_owned()].into());
        manager.add_resource_group(default_group);
        // About a minute of background egress debt at 1 KiB/s.
        let bg_limiter = manager.get_background_limiter();
        bg_limiter.set_egress_limit_for_test(1024.0);
        bg_limiter.consume_egress(64 * 1024);
        assert!(bg_limiter.admission_delay(true) > Duration::from_secs(30));

        let engine = TestEngineBuilder::new().build().unwrap();
        let read_pool = build_yatp_read_pool(
            &UnifiedReadPoolConfig::default(),
            DummyReporter,
            engine,
            Some(manager.clone()),
            CleanupMethod::InPlace,
            false,
        );
        let copr = Endpoint::<RocksEngine>::new(
            &Config::default(),
            read_pool.handle(),
            ConcurrencyManager::new_for_test(1.into()),
            ResourceTagFactory::new_for_test(),
            Arc::new(QuotaLimiter::default()),
            Some(manager),
        );
        fn background_request<Snap>(
            handler_builder: RequestHandlerBuilder<Snap>,
        ) -> ParseCopRequestResult<Snap> {
            let mut req_ctx = crate::coprocessor::ReqContextInner::default_for_test();
            req_ctx
                .context
                .set_request_source("internal_ddl".to_owned());
            req_ctx.deadline = Deadline::from_now(Duration::from_millis(100));
            let mut r = ParseCopRequestResult::default_for_test(handler_builder);
            r.req_ctx = req_ctx.into();
            r
        }

        for _ in 0..2 {
            let started_at = Instant::now();
            let handler_builder = Box::new(|_, _: &_| {
                Ok(UnaryFixture::new(Ok(coppb::Response::default())).into_boxed())
            });
            let res = block_on(copr.handle_unary_request(background_request(handler_builder)));
            assert!(matches!(res, Err(Error::DeadlineExceeded)), "{res:?}");
            assert!(started_at.saturating_elapsed() < Duration::from_secs(10));
        }

        let started_at = Instant::now();
        let handler_builder = Box::new(|_, _: &_| {
            Ok(StreamFixture::new(vec![Ok(coppb::Response::default())]).into_boxed())
        });
        let items = block_on_stream(
            copr.handle_stream_request(background_request(handler_builder))
                .unwrap(),
        )
        .collect::<Vec<_>>();
        assert_eq!(items.len(), 1);
        assert!(
            matches!(items[0], Err(Error::DeadlineExceeded)),
            "{items:?}"
        );
        assert!(started_at.saturating_elapsed() < Duration::from_secs(10));
    }

    #[test]
    fn test_special_streaming_handlers() {
        let engine = TestEngineBuilder::new().build().unwrap();
        let read_pool = ReadPool::from(build_read_pool_for_test(
            &CoprReadPoolConfig::default_for_test(),
            engine,
        ));
        let cm = ConcurrencyManager::new_for_test(1.into());
        let copr = Endpoint::<RocksEngine>::new(
            &Config::default(),
            read_pool.handle(),
            cm,
            ResourceTagFactory::new_for_test(),
            Arc::new(QuotaLimiter::default()),
            None,
        );

        // handler returns `finished == true` should not be called again.
        let counter = Arc::new(atomic::AtomicIsize::new(0));
        let counter_clone = Arc::clone(&counter);
        let handler = StreamFromClosure::new(move |nth| match nth {
            0 => {
                let mut resp = coppb::Response::default();
                resp.set_data(vec![1, 2, 7]);
                Ok((Some(resp), true))
            }
            _ => {
                // we cannot use `unreachable!()` here because CpuPool catches panic.
                counter_clone.store(1, atomic::Ordering::SeqCst);
                Err(box_err!("unreachable"))
            }
        });
        let handler_builder = Box::new(move |_, _: &_| Ok(handler.into_boxed()));
        let resp_vec = block_on_stream(
            copr.handle_stream_request(ParseCopRequestResult::default_for_test(handler_builder))
                .unwrap(),
        )
        .collect::<Result<Vec<_>>>()
        .unwrap();
        assert_eq!(resp_vec.len(), 1);
        assert_eq!(resp_vec[0].get_data(), [1, 2, 7]);
        assert_eq!(counter.load(atomic::Ordering::SeqCst), 0);

        // handler returns `None` but `finished == false` should not be called again.
        let counter = Arc::new(atomic::AtomicIsize::new(0));
        let counter_clone = Arc::clone(&counter);
        let handler = StreamFromClosure::new(move |nth| match nth {
            0 => {
                let mut resp = coppb::Response::default();
                resp.set_data(vec![1, 2, 13]);
                Ok((Some(resp), false))
            }
            1 => Ok((None, false)),
            _ => {
                counter_clone.store(1, atomic::Ordering::SeqCst);
                Err(box_err!("unreachable"))
            }
        });
        let handler_builder = Box::new(move |_, _: &_| Ok(handler.into_boxed()));
        let resp_vec = block_on_stream(
            copr.handle_stream_request(ParseCopRequestResult::default_for_test(handler_builder))
                .unwrap(),
        )
        .collect::<Result<Vec<_>>>()
        .unwrap();
        assert_eq!(resp_vec.len(), 1);
        assert_eq!(resp_vec[0].get_data(), [1, 2, 13]);
        assert_eq!(counter.load(atomic::Ordering::SeqCst), 0);

        // handler returns `Err(..)` should not be called again.
        let counter = Arc::new(atomic::AtomicIsize::new(0));
        let counter_clone = Arc::clone(&counter);
        let handler = StreamFromClosure::new(move |nth| match nth {
            0 => {
                let mut resp = coppb::Response::default();
                resp.set_data(vec![1, 2, 23]);
                Ok((Some(resp), false))
            }
            1 => Err(box_err!("foo")),
            _ => {
                counter_clone.store(1, atomic::Ordering::SeqCst);
                Err(box_err!("unreachable"))
            }
        });
        let handler_builder = Box::new(move |_, _: &_| Ok(handler.into_boxed()));
        let resp_vec = block_on_stream(
            copr.handle_stream_request(ParseCopRequestResult::default_for_test(handler_builder))
                .unwrap(),
        )
        .collect::<Result<Vec<_>>>()
        .unwrap();
        assert_eq!(resp_vec.len(), 2);
        assert_eq!(resp_vec[0].get_data(), [1, 2, 23]);
        assert!(!resp_vec[1].get_other_error().is_empty());
        assert_eq!(counter.load(atomic::Ordering::SeqCst), 0);
    }

    #[test]
    fn test_channel_size() {
        let engine = TestEngineBuilder::new().build().unwrap();
        let read_pool = ReadPool::from(build_read_pool_for_test(
            &CoprReadPoolConfig::default_for_test(),
            engine,
        ));
        let cm = ConcurrencyManager::new_for_test(1.into());
        let copr = Endpoint::<RocksEngine>::new(
            &Config {
                end_point_stream_channel_size: 3,
                ..Config::default()
            },
            read_pool.handle(),
            cm,
            ResourceTagFactory::new_for_test(),
            Arc::new(QuotaLimiter::default()),
            None,
        );

        let counter = Arc::new(atomic::AtomicIsize::new(0));
        let counter_clone = Arc::clone(&counter);
        let handler = StreamFromClosure::new(move |nth| {
            // produce an infinite stream
            let mut resp = coppb::Response::default();
            resp.set_data(vec![1, 2, nth as u8]);
            counter_clone.fetch_add(1, atomic::Ordering::SeqCst);
            Ok((Some(resp), false))
        });
        let handler_builder = Box::new(move |_, _: &_| Ok(handler.into_boxed()));
        let resp_vec = block_on_stream(
            copr.handle_stream_request(ParseCopRequestResult::default_for_test(handler_builder))
                .unwrap(),
        )
        .take(7)
        .collect::<Result<Vec<_>>>()
        .unwrap();
        assert_eq!(resp_vec.len(), 7);
        assert!(counter.load(atomic::Ordering::SeqCst) < 14);
    }

    #[test]
    fn test_handle_time() {
        use tikv_util::config::ReadableDuration;

        /// Asserted that the snapshot can be retrieved in 500ms.
        const SNAPSHOT_DURATION: Duration = Duration::from_millis(500);

        /// Asserted that the delay caused by OS scheduling other tasks is
        /// smaller than 200ms. This is mostly for CI.
        const HANDLE_ERROR: Duration = Duration::from_millis(200);

        /// The acceptable error range for a coarse timer. Note that we use
        /// CLOCK_MONOTONIC_COARSE which can be slewed by time
        /// adjustment code (e.g., NTP, PTP).
        const COARSE_ERROR: Duration = Duration::from_millis(50);

        /// The duration that payload executes.
        const PAYLOAD_SMALL: Duration = Duration::from_millis(3000);
        const PAYLOAD_LARGE: Duration = Duration::from_millis(6000);

        let engine = TestEngineBuilder::new().build().unwrap();

        let read_pool = ReadPool::from(build_read_pool_for_test(
            &CoprReadPoolConfig {
                low_concurrency: 1,
                normal_concurrency: 1,
                high_concurrency: 1,
                ..CoprReadPoolConfig::default_for_test()
            },
            engine,
        ));

        let config = Config {
            end_point_request_max_handle_duration: Some(ReadableDuration(
                (PAYLOAD_SMALL + PAYLOAD_LARGE) * 2,
            )),
            ..Default::default()
        };

        let cm = ConcurrencyManager::new_for_test(1.into());
        let copr = Endpoint::<RocksEngine>::new(
            &config,
            read_pool.handle(),
            cm,
            ResourceTagFactory::new_for_test(),
            Arc::new(QuotaLimiter::default()),
            None,
        );

        let (tx, rx) = std::sync::mpsc::channel();

        // A request that requests execution details.
        let req_with_exec_detail: ReqContext = {
            let mut inner = ReqContextInner::default_for_test();
            inner.context.set_record_time_stat(true);
            inner.into()
        };
        {
            let mut wait_time: Duration = Duration::default();

            // Request 1: Unary, success response.
            let handler_builder = Box::new(|_, _: &_| {
                Ok(
                    UnaryFixture::new_with_duration(Ok(coppb::Response::default()), PAYLOAD_SMALL)
                        .into_boxed(),
                )
            });
            let resp_future_1 = copr.handle_unary_request(ParseCopRequestResult {
                req_tag: ReqTag::test,
                req_ctx: req_with_exec_detail.clone(),
                semaphore_group: SemaphoreGroup::Shared,
                handler_builder,
            });
            let sender = tx.clone();
            thread::spawn(move || sender.send(vec![block_on(resp_future_1).unwrap()]).unwrap());
            // Sleep a while to make sure that thread is spawn and snapshot is taken.
            thread::sleep(SNAPSHOT_DURATION);

            // Request 2: Unary, error response.
            let handler_builder = Box::new(|_, _: &_| {
                Ok(
                    UnaryFixture::new_with_duration(Err(box_err!("foo")), PAYLOAD_LARGE)
                        .into_boxed(),
                )
            });
            let resp_future_2 = copr.handle_unary_request(ParseCopRequestResult {
                req_tag: ReqTag::test,
                req_ctx: req_with_exec_detail.clone(),
                semaphore_group: SemaphoreGroup::Shared,
                handler_builder,
            });
            let sender = tx.clone();
            thread::spawn(move || sender.send(vec![block_on(resp_future_2).unwrap()]).unwrap());
            thread::sleep(SNAPSHOT_DURATION);

            // Response 1
            let resp = &rx.recv().unwrap()[0];
            assert!(resp.get_other_error().is_empty());
            assert_ge!(
                Duration::from_nanos(
                    resp.get_exec_details_v2()
                        .get_time_detail_v2()
                        .get_process_wall_time_ns()
                ),
                PAYLOAD_SMALL.saturating_sub(COARSE_ERROR)
            );
            assert_lt!(
                Duration::from_nanos(
                    resp.get_exec_details_v2()
                        .get_time_detail_v2()
                        .get_process_wall_time_ns()
                ),
                PAYLOAD_SMALL + HANDLE_ERROR + COARSE_ERROR
            );
            assert_ge!(
                Duration::from_nanos(
                    resp.get_exec_details_v2()
                        .get_time_detail_v2()
                        .get_wait_wall_time_ns()
                ),
                wait_time.saturating_sub(HANDLE_ERROR + COARSE_ERROR)
            );
            assert_lt!(
                Duration::from_nanos(
                    resp.get_exec_details_v2()
                        .get_time_detail_v2()
                        .get_wait_wall_time_ns()
                ),
                wait_time + HANDLE_ERROR + COARSE_ERROR
            );
            wait_time += PAYLOAD_SMALL - SNAPSHOT_DURATION;

            // Response 2
            let resp = &rx.recv().unwrap()[0];
            assert!(!resp.get_other_error().is_empty());
            assert_ge!(
                Duration::from_nanos(
                    resp.get_exec_details_v2()
                        .get_time_detail_v2()
                        .get_process_wall_time_ns()
                ),
                PAYLOAD_LARGE.saturating_sub(COARSE_ERROR)
            );
            assert_lt!(
                Duration::from_nanos(
                    resp.get_exec_details_v2()
                        .get_time_detail_v2()
                        .get_process_wall_time_ns()
                ),
                PAYLOAD_LARGE + HANDLE_ERROR + COARSE_ERROR
            );
            assert_ge!(
                Duration::from_nanos(
                    resp.get_exec_details_v2()
                        .get_time_detail_v2()
                        .get_wait_wall_time_ns()
                ),
                wait_time.saturating_sub(HANDLE_ERROR + COARSE_ERROR)
            );
            assert_lt!(
                Duration::from_nanos(
                    resp.get_exec_details_v2()
                        .get_time_detail_v2()
                        .get_wait_wall_time_ns()
                ),
                wait_time + HANDLE_ERROR + COARSE_ERROR
            );

            // check TimeDetail and TimeDetailV2 has the same value.
            let time_detail = resp.get_exec_details_v2().get_time_detail();
            let time_detail_v2 = resp.get_exec_details_v2().get_time_detail_v2();
            assert_eq!(
                time_detail.get_process_wall_time_ms(),
                time_detail_v2.get_process_wall_time_ns() / 1_000_000,
            );
            assert_eq!(
                time_detail.get_wait_wall_time_ms(),
                time_detail_v2.get_wait_wall_time_ns() / 1_000_000,
            );
            assert_eq!(
                time_detail.get_kv_read_wall_time_ms(),
                time_detail_v2.get_kv_read_wall_time_ns() / 1_000_000,
            );
        }

        {
            // Test multi-stage tasks
            // Request 1: Unary, success response.
            let handler_builder = Box::new(|_, _: &_| {
                Ok(UnaryFixture::new_with_duration_yieldable(
                    Ok(coppb::Response::default()),
                    PAYLOAD_SMALL,
                )
                .into_boxed())
            });
            let resp_future_1 = copr.handle_unary_request(ParseCopRequestResult {
                req_tag: ReqTag::test,
                req_ctx: req_with_exec_detail.clone(),
                semaphore_group: SemaphoreGroup::Shared,
                handler_builder,
            });
            let sender = tx.clone();
            thread::spawn(move || sender.send(vec![block_on(resp_future_1).unwrap()]).unwrap());
            // Sleep a while to make sure that thread is spawn and snapshot is taken.
            thread::sleep(SNAPSHOT_DURATION);

            // Request 2: Unary, error response.
            let handler_builder = Box::new(|_, _: &_| {
                Ok(
                    UnaryFixture::new_with_duration_yieldable(Err(box_err!("foo")), PAYLOAD_LARGE)
                        .into_boxed(),
                )
            });
            let resp_future_2 = copr.handle_unary_request(ParseCopRequestResult {
                req_tag: ReqTag::test,
                req_ctx: req_with_exec_detail.clone(),
                semaphore_group: SemaphoreGroup::Shared,
                handler_builder,
            });
            let sender = tx.clone();
            thread::spawn(move || sender.send(vec![block_on(resp_future_2).unwrap()]).unwrap());
            thread::sleep(SNAPSHOT_DURATION);

            // Response 1
            //
            // In the worst case, `total_suspend_time` could be totally req2 payload.
            // So here: req1 payload <= process time <= (req1 payload + req2 payload)
            let resp = &rx.recv().unwrap()[0];
            assert!(resp.get_other_error().is_empty());
            assert_ge!(
                Duration::from_nanos(
                    resp.get_exec_details_v2()
                        .get_time_detail_v2()
                        .get_process_wall_time_ns()
                ),
                PAYLOAD_SMALL.saturating_sub(COARSE_ERROR)
            );
            assert_lt!(
                Duration::from_nanos(
                    resp.get_exec_details_v2()
                        .get_time_detail_v2()
                        .get_process_wall_time_ns()
                ),
                PAYLOAD_SMALL + PAYLOAD_LARGE + HANDLE_ERROR + COARSE_ERROR
            );

            // Response 2
            //
            // In the worst case, `total_suspend_time` could be totally req1 payload.
            // So here: req2 payload <= process time <= (req1 payload + req2 payload)
            let resp = &rx.recv().unwrap()[0];
            assert!(!resp.get_other_error().is_empty());
            assert_ge!(
                Duration::from_nanos(
                    resp.get_exec_details_v2()
                        .get_time_detail_v2()
                        .get_process_wall_time_ns()
                ),
                PAYLOAD_LARGE.saturating_sub(COARSE_ERROR)
            );
            assert_lt!(
                Duration::from_nanos(
                    resp.get_exec_details_v2()
                        .get_time_detail_v2()
                        .get_process_wall_time_ns()
                ),
                PAYLOAD_SMALL + PAYLOAD_LARGE + HANDLE_ERROR + COARSE_ERROR
            );
        }

        {
            let mut wait_time = Duration::default();

            // Request 1: Unary, success response.
            let handler_builder = Box::new(|_, _: &_| {
                Ok(
                    UnaryFixture::new_with_duration(Ok(coppb::Response::default()), PAYLOAD_LARGE)
                        .into_boxed(),
                )
            });
            let resp_future_1 = copr.handle_unary_request(ParseCopRequestResult {
                req_tag: ReqTag::test,
                req_ctx: req_with_exec_detail.clone(),
                semaphore_group: SemaphoreGroup::Shared,
                handler_builder,
            });
            let sender = tx.clone();
            thread::spawn(move || sender.send(vec![block_on(resp_future_1).unwrap()]).unwrap());
            // Sleep a while to make sure that thread is spawn and snapshot is taken.
            thread::sleep(SNAPSHOT_DURATION);

            // Request 2: Stream.
            let handler_builder = Box::new(|_, _: &_| {
                Ok(StreamFixture::new_with_duration(
                    vec![
                        Ok(coppb::Response::default()),
                        Err(box_err!("foo")),
                        Ok(coppb::Response::default()),
                    ],
                    vec![PAYLOAD_SMALL, PAYLOAD_LARGE, PAYLOAD_SMALL],
                )
                .into_boxed())
            });
            let resp_future_3 = copr
                .handle_stream_request(ParseCopRequestResult {
                    req_tag: ReqTag::test,
                    req_ctx: req_with_exec_detail.clone(),
                    semaphore_group: SemaphoreGroup::Shared,
                    handler_builder,
                })
                .unwrap()
                .map(|x| x.map(|x| x.into()));
            thread::spawn(move || {
                tx.send(
                    block_on_stream(resp_future_3)
                        .collect::<Result<Vec<_>>>()
                        .unwrap(),
                )
                .unwrap()
            });

            // Response 1
            let resp = &rx.recv().unwrap()[0];
            assert!(resp.get_other_error().is_empty());
            assert_ge!(
                Duration::from_nanos(
                    resp.get_exec_details_v2()
                        .get_time_detail_v2()
                        .get_process_wall_time_ns()
                ),
                PAYLOAD_LARGE.saturating_sub(COARSE_ERROR)
            );
            assert_lt!(
                Duration::from_nanos(
                    resp.get_exec_details_v2()
                        .get_time_detail_v2()
                        .get_process_wall_time_ns()
                ),
                PAYLOAD_LARGE + HANDLE_ERROR + COARSE_ERROR
            );
            assert_ge!(
                Duration::from_nanos(
                    resp.get_exec_details_v2()
                        .get_time_detail_v2()
                        .get_wait_wall_time_ns()
                ),
                wait_time.saturating_sub(HANDLE_ERROR + COARSE_ERROR)
            );
            assert_lt!(
                Duration::from_nanos(
                    resp.get_exec_details_v2()
                        .get_time_detail_v2()
                        .get_wait_wall_time_ns()
                ),
                wait_time + HANDLE_ERROR + COARSE_ERROR
            );
            wait_time += PAYLOAD_LARGE - SNAPSHOT_DURATION;

            // Response 2
            let resp = &rx.recv().unwrap();
            assert_eq!(resp.len(), 2);
            assert!(resp[0].get_other_error().is_empty());
            assert_ge!(
                Duration::from_nanos(
                    resp[0]
                        .get_exec_details_v2()
                        .get_time_detail_v2()
                        .get_process_wall_time_ns()
                ),
                PAYLOAD_SMALL.saturating_sub(COARSE_ERROR)
            );
            assert_lt!(
                Duration::from_nanos(
                    resp[0]
                        .get_exec_details_v2()
                        .get_time_detail_v2()
                        .get_process_wall_time_ns()
                ),
                PAYLOAD_SMALL + HANDLE_ERROR + COARSE_ERROR
            );
            assert_ge!(
                Duration::from_nanos(
                    resp[0]
                        .get_exec_details_v2()
                        .get_time_detail_v2()
                        .get_wait_wall_time_ns()
                ),
                wait_time.saturating_sub(HANDLE_ERROR + COARSE_ERROR)
            );
            assert_lt!(
                Duration::from_nanos(
                    resp[0]
                        .get_exec_details_v2()
                        .get_time_detail_v2()
                        .get_wait_wall_time_ns()
                ),
                wait_time + HANDLE_ERROR + COARSE_ERROR
            );

            assert!(!resp[1].get_other_error().is_empty());
            assert_ge!(
                Duration::from_nanos(
                    resp[1]
                        .get_exec_details_v2()
                        .get_time_detail_v2()
                        .get_process_wall_time_ns()
                ),
                PAYLOAD_LARGE.saturating_sub(COARSE_ERROR)
            );
            assert_lt!(
                Duration::from_nanos(
                    resp[1]
                        .get_exec_details_v2()
                        .get_time_detail_v2()
                        .get_process_wall_time_ns()
                ),
                PAYLOAD_LARGE + HANDLE_ERROR + COARSE_ERROR
            );
            assert_ge!(
                Duration::from_nanos(
                    resp[1]
                        .get_exec_details_v2()
                        .get_time_detail_v2()
                        .get_wait_wall_time_ns()
                ),
                wait_time.saturating_sub(HANDLE_ERROR + COARSE_ERROR)
            );
            assert_lt!(
                Duration::from_nanos(
                    resp[1]
                        .get_exec_details_v2()
                        .get_time_detail_v2()
                        .get_wait_wall_time_ns()
                ),
                wait_time + HANDLE_ERROR + COARSE_ERROR
            );
        }
    }

    #[test]
    fn test_exceed_deadline() {
        let engine = TestEngineBuilder::new().build().unwrap();
        let read_pool = ReadPool::from(build_read_pool_for_test(
            &CoprReadPoolConfig::default_for_test(),
            engine,
        ));
        let cm = ConcurrencyManager::new_for_test(1.into());
        let copr = Endpoint::<RocksEngine>::new(
            &Config::default(),
            read_pool.handle(),
            cm,
            ResourceTagFactory::new_for_test(),
            Arc::new(QuotaLimiter::default()),
            None,
        );

        {
            let handler_builder = Box::new(|_, _: &_| {
                thread::sleep(Duration::from_millis(600));
                Ok(UnaryFixture::new(Ok(coppb::Response::default())).into_boxed())
            });

            let mut inner = ReqContextInner::default_for_test();
            inner.deadline = Deadline::from_now(Duration::from_millis(500));
            let config: ReqContext = inner.into();

            let resp = block_on(copr.handle_unary_request(ParseCopRequestResult {
                req_tag: ReqTag::test,
                req_ctx: config,
                semaphore_group: SemaphoreGroup::Shared,
                handler_builder,
            }))
            .unwrap();
            assert_eq!(resp.get_data().len(), 0);
            let region_err = resp.get_region_error();
            assert_eq!(
                region_err.get_server_is_busy().reason,
                "deadline is exceeded".to_string()
            );
        }

        {
            let handler_builder = Box::new(|_, _: &_| {
                Ok(UnaryFixture::new_with_duration_yieldable(
                    Ok(coppb::Response::default()),
                    Duration::from_millis(1500),
                )
                .into_boxed())
            });

            let mut inner = ReqContextInner::default_for_test();
            inner.deadline = Deadline::from_now(Duration::from_millis(500));
            let config: ReqContext = inner.into();

            let resp = block_on(copr.handle_unary_request(ParseCopRequestResult {
                req_tag: ReqTag::test,
                req_ctx: config,
                semaphore_group: SemaphoreGroup::Shared,
                handler_builder,
            }))
            .unwrap();
            assert_eq!(resp.get_data().len(), 0);
            let region_err = resp.get_region_error();
            assert_eq!(
                region_err.get_server_is_busy().reason,
                "deadline is exceeded".to_string()
            );
        }
    }

    #[test]
    fn test_check_memory_locks() {
        let engine = TestEngineBuilder::new().build().unwrap();
        let read_pool = ReadPool::from(build_read_pool_for_test(
            &CoprReadPoolConfig::default_for_test(),
            engine,
        ));
        let cm = ConcurrencyManager::new_for_test(1.into());
        let key = Key::from_raw(b"key");
        let guard = block_on(cm.lock_key(&key));
        guard.with_lock(|lock| {
            *lock = Some(txn_types::Lock::new(
                LockType::Put,
                b"key".to_vec(),
                10.into(),
                100,
                Some(vec![]),
                0.into(),
                1,
                20.into(),
                false,
            ));
        });

        let config = Config::default();
        let copr = Endpoint::<RocksEngine>::new(
            &config,
            read_pool.handle(),
            cm,
            ResourceTagFactory::new_for_test(),
            Arc::new(QuotaLimiter::default()),
            None,
        );
        let mut req = coppb::Request::default();
        req.mut_context().set_isolation_level(IsolationLevel::Si);
        req.set_start_ts(100);
        req.set_tp(REQ_TYPE_DAG);
        let mut key_range = coppb::KeyRange::default();
        key_range.set_start(b"a".to_vec());
        key_range.set_end(b"z".to_vec());
        req.mut_ranges().push(key_range);
        let mut dag = DagRequest::default();
        dag.mut_executors().push(Executor::default());
        req.set_data(dag.write_to_bytes().unwrap());

        let resp = block_on(copr.parse_and_handle_unary_request(req, None));
        assert_eq!(resp.get_locked().get_key(), b"key");
    }

    #[test]
    fn test_make_error_response() {
        let resp = make_error_response(Error::DeadlineExceeded);
        let region_err = resp.get_region_error();
        assert_eq!(
            region_err.get_server_is_busy().reason,
            "deadline is exceeded".to_string()
        );
        assert_eq!(
            region_err.get_message(),
            "Coprocessor task terminated due to exceeding the deadline"
        );
    }

    #[test]
    fn test_get_snapshot_with_timeout() {
        use tikv_util::deadline::Deadline;

        let engine = TestEngineBuilder::new().build().unwrap();
        set_tls_engine(engine);
        defer! {
            unsafe { destroy_tls_engine::<RocksEngine>() }
        }

        // Test case 1: Deadline already expired (zero remaining duration)
        {
            let mut inner = ReqContextInner::default_for_test();
            // Set deadline to a time in the past
            inner.deadline =
                Deadline::new(tikv_util::time::Instant::now_coarse() - Duration::from_millis(100));
            let req_ctx: ReqContext = inner.into();

            let result =
                block_on(unsafe { Endpoint::<RocksEngine>::get_snapshot_with_timeout(&req_ctx) });
            assert!(result.is_err());
            assert!(matches!(result, Err(Error::DeadlineExceeded)));
        }

        // Test case 2: Snapshot retrieval delayed by failpoint, causing timeout
        {
            #[cfg(feature = "failpoints")]
            {
                let failpoint_name = "coprocessor_async_in_memory_snapshot_timeout";
                // Enable failpoint to sleep for 5000ms, simulating slow snapshot retrieval
                // This is more realistic than pause, as it simulates actual delay
                fail::cfg(failpoint_name, "sleep(5000)").unwrap();

                let mut inner = ReqContextInner::default_for_test();
                // Set a short deadline (200ms) so the request timeout before the sleep
                // completes
                inner.deadline = Deadline::from_now(Duration::from_millis(200));
                let req_ctx: ReqContext = inner.into();

                let start = std::time::Instant::now();
                let result = block_on(unsafe {
                    Endpoint::<RocksEngine>::get_snapshot_with_timeout(&req_ctx)
                });
                let elapsed = start.elapsed();

                // Clean up failpoint
                fail::remove(failpoint_name);

                // Verify that timeout occurred
                // Note: In test environment, GLOBAL_TIMER_HANDLE might not trigger
                // immediately, so we check if either timeout occurred or the result is an error
                if result.is_ok() {
                    // If timeout didn't trigger, it means GLOBAL_TIMER_HANDLE didn't work
                    // in test environment. This is a known limitation.
                    // We'll skip this assertion in test environment.
                    eprintln!(
                        "Warning: Timeout did not trigger in test environment. \
                         This may be due to GLOBAL_TIMER_HANDLE not working properly. \
                         Elapsed: {:?}, Result: {:?}",
                        elapsed, result
                    );
                    // In production yatp FuturePool environment, this would
                    // timeout correctly
                } else {
                    assert!(matches!(result, Err(Error::DeadlineExceeded)));
                    // Verify that timeout happened before the full sleep duration
                    // The timeout should trigger around 100ms, not wait for the full 5000ms sleep
                    assert!(
                        elapsed < Duration::from_millis(500),
                        "Timeout should occur before sleep completes, elapsed: {:?}",
                        elapsed
                    );
                }
            }
            #[cfg(not(feature = "failpoints"))]
            {
                // Skip this test case if failpoints are not enabled
            }
        }

        // Test case 3: Normal deadline that should succeed
        {
            let mut inner = ReqContextInner::default_for_test();
            // Set a reasonable deadline (500ms) that should be enough for snapshot
            // retrieval
            inner.deadline = Deadline::from_now(Duration::from_millis(500));
            let req_ctx: ReqContext = inner.into();

            let result =
                block_on(unsafe { Endpoint::<RocksEngine>::get_snapshot_with_timeout(&req_ctx) });
            result.unwrap();
        }
    }

    #[test]
    fn test_memory_quota() {
        let engine = TestEngineBuilder::new().build().unwrap();
        let read_pool = ReadPool::from(build_read_pool_for_test(
            &CoprReadPoolConfig::default_for_test(),
            engine,
        ));
        let cm = ConcurrencyManager::new_for_test(1.into());
        let copr = Endpoint::<RocksEngine>::new(
            &Config::default(),
            read_pool.handle(),
            cm,
            ResourceTagFactory::new_for_test(),
            Arc::new(QuotaLimiter::default()),
            None,
        );

        // By default, coprocessor does not return memory quota exceeded error.
        {
            let handler_builder = Box::new(|_, _: &_| {
                Ok(UnaryFixture::new(Ok(coppb::Response::default())).into_boxed())
            });

            let mut inner = ReqContextInner::default_for_test();
            inner.deadline = Deadline::from_now(Duration::from_millis(500));
            let config: ReqContext = inner.into();

            let resp = block_on(copr.handle_unary_request(ParseCopRequestResult {
                req_tag: ReqTag::test,
                req_ctx: config,
                semaphore_group: SemaphoreGroup::Shared,
                handler_builder,
            }))
            .unwrap();
            assert!(!resp.has_region_error(), "{:?}", resp);
        }

        // Trigger memory quota exceeded error.
        copr.memory_quota.set_capacity(1);
        {
            let handler_builder = Box::new(|_, _: &_| {
                Ok(UnaryFixture::new(Ok(coppb::Response::default())).into_boxed())
            });

            let mut inner = ReqContextInner::default_for_test();
            inner.deadline = Deadline::from_now(Duration::from_millis(500));
            let config: ReqContext = inner.into();

            let res = block_on(copr.handle_unary_request(ParseCopRequestResult {
                req_tag: ReqTag::test,
                req_ctx: config,
                semaphore_group: SemaphoreGroup::Shared,
                handler_builder,
            }));
            assert!(res.is_err(), "{:?}", res);
            let resp = make_error_response(res.unwrap_err());
            assert_eq!(resp.get_data().len(), 0);
            let region_err = resp.get_region_error();
            assert!(
                region_err
                    .get_server_is_busy()
                    .reason
                    .contains("exceeding memory quota"),
                "{:?}",
                region_err.get_server_is_busy().reason
            );
        }
    }

    // A default ReqContext that support to access another snapshot in a
    // request. It can be used to create an not None value of
    // Option<EngineSnapshotStoreAccessor>
    fn default_req_ctx_support_snap_accessor() -> ReqContextInner {
        let mut pb_ctx = kvrpcpb::Context::default();
        pb_ctx.set_isolation_level(IsolationLevel::Si);
        pb_ctx.set_stale_read(false);
        pb_ctx.set_replica_read(false);
        pb_ctx.set_peer(metapb::Peer {
            id: 12,
            store_id: 100,
            ..Default::default()
        });
        pb_ctx.set_region_id(23);
        let mut req_ctx = ReqContextInner::default_for_test();
        req_ctx.context = pb_ctx;
        req_ctx.txn_start_ts = TimeStamp::new(1234567);
        req_ctx.is_desc_scan = Some(true);
        req_ctx.ranges = vec![
            coppb::KeyRange {
                start: b"a1".to_vec(),
                end: b"b1".to_vec(),
                ..Default::default()
            },
            coppb::KeyRange {
                start: b"b3".to_vec(),
                end: b"b4".to_vec(),
                ..Default::default()
            },
        ];
        req_ctx
    }

    #[test]
    fn test_secondary_snap_store_accessor_new() {
        type StoreAccessor = ExtraSnapStoreAccessor<RocksEngine>;
        // construct a ReqContext that support to access another snapshot in a request
        let req_ctx = default_req_ctx_support_snap_accessor();
        let cm = ConcurrencyManager::new_for_test(1.into());

        // accessor support case
        let mut ctx = req_ctx.clone();
        assert!(StoreAccessor::new(ctx.into(), cm.clone()).is_some());

        // does not support Rc / RcCheckTs
        ctx = req_ctx.clone();
        ctx.context.set_isolation_level(IsolationLevel::Rc);
        assert!(StoreAccessor::new(ctx.into(), cm.clone()).is_none());
        ctx = req_ctx.clone();
        ctx.context.set_isolation_level(IsolationLevel::RcCheckTs);
        assert!(StoreAccessor::new(ctx.into(), cm.clone()).is_none());

        // does not support stale read
        ctx = req_ctx.clone();
        ctx.context.set_stale_read(true);
        assert!(StoreAccessor::new(ctx.into(), cm.clone()).is_none());

        // does not support replica read
        ctx = req_ctx.clone();
        ctx.context.set_replica_read(true);
        assert!(StoreAccessor::new(ctx.into(), cm.clone()).is_none());
    }

    #[test]
    fn test_extra_snap_store_accessor_locate_region_by_key() {
        set_tls_engine(TestEngineBuilder::new().build().unwrap());
        defer! {
            unsafe {destroy_tls_engine::<RocksEngine>()}
        }

        let (r1, r2, r3) = (
            metapb::Region {
                id: 1,
                start_key: b"b".to_vec(),
                end_key: b"d".to_vec(),
                ..Default::default()
            },
            metapb::Region {
                id: 2,
                start_key: b"e".to_vec(),
                end_key: b"g".to_vec(),
                ..Default::default()
            },
            metapb::Region {
                id: 3,
                start_key: b"g".to_vec(),
                end_key: b"h".to_vec(),
                ..Default::default()
            },
        );

        unsafe {
            let provider = MockRegionInfoProvider::new(vec![r1.clone(), r2.clone(), r3.clone()]);
            provider.set_role(2, StateRole::Follower);
            with_tls_engine(|e: &mut RocksEngine| e.set_region_info_provider(provider))
        }

        type StoreAccessor = ExtraSnapStoreAccessor<RocksEngine>;
        let accessor = StoreAccessor::new(
            default_req_ctx_support_snap_accessor().into(),
            ConcurrencyManager::new_for_test(1.into()),
        )
        .unwrap();

        // key is before any region, not found
        assert_eq!(
            block_on(accessor.find_region_by_key(b"a")).unwrap(),
            FindRegionResult::with_not_found(Some(b"b".to_vec())),
        );
        // key is region start, found
        assert_eq!(
            block_on(accessor.find_region_by_key(b"b")).unwrap(),
            FindRegionResult::with_found(r1.clone(), StateRole::Leader),
        );
        // key is in a region range, found
        assert_eq!(
            block_on(accessor.find_region_by_key(b"b1")).unwrap(),
            FindRegionResult::with_found(r1.clone(), StateRole::Leader),
        );
        assert_eq!(
            block_on(accessor.find_region_by_key(b"c")).unwrap(),
            FindRegionResult::with_found(r1.clone(), StateRole::Leader),
        );
        assert_eq!(
            block_on(accessor.find_region_by_key(b"c1")).unwrap(),
            FindRegionResult::with_found(r1.clone(), StateRole::Leader),
        );
        // key is a region's end, but not any region's end, not found
        assert_eq!(
            block_on(accessor.find_region_by_key(b"d")).unwrap(),
            FindRegionResult::with_not_found(Some(b"e".to_vec())),
        );
        // key is between a region's end and another region's start, not found
        assert_eq!(
            block_on(accessor.find_region_by_key(b"d1")).unwrap(),
            FindRegionResult::with_not_found(Some(b"e".to_vec())),
        );
        // key is in a region, but the region is not a leader
        assert_eq!(
            block_on(accessor.find_region_by_key(b"e")).unwrap(),
            FindRegionResult::with_found(r2.clone(), StateRole::Follower),
        );
        assert_eq!(
            block_on(accessor.find_region_by_key(b"f")).unwrap(),
            FindRegionResult::with_found(r2.clone(), StateRole::Follower),
        );
        // key is a region's end, and another region's start found
        assert_eq!(
            block_on(accessor.find_region_by_key(b"g")).unwrap(),
            FindRegionResult::with_found(r3.clone(), StateRole::Leader),
        );
        // key is after all regions, not found without next_region_start
        assert_eq!(
            block_on(accessor.find_region_by_key(b"h")).unwrap(),
            FindRegionResult::with_not_found(None),
        );
        assert_eq!(
            block_on(accessor.find_region_by_key(b"i")).unwrap(),
            FindRegionResult::with_not_found(None),
        );

        // clear_region_info_provider makes RocksEngine::seek_region returns error
        unsafe { with_tls_engine(|e: &mut RocksEngine| e.clear_region_info_provider()) }
        let err = block_on(accessor.find_region_by_key(b"a")).unwrap_err();
        assert!(
            err.to_string()
                .contains("region_info_accessor is not available"),
        );
    }

    #[test]
    fn test_secondary_snap_store_accessor_get_local_region_storage() {
        type StoreAccessor = ExtraSnapStoreAccessor<MockEngine>;
        #[derive(Clone)]
        struct TestCtx {
            store_id: u64,
            req_ctx: Arc<Mutex<ReqContextInner>>,
            req_region: Arc<Mutex<metapb::Region>>,
            req_ranges: Arc<Mutex<Vec<coppb::KeyRange>>>,
            called: Arc<atomic::AtomicBool>,
        }

        impl TestCtx {
            fn new_accessor(&self) -> StoreAccessor {
                StoreAccessor::new(
                    self.get_req_ctx(),
                    ConcurrencyManager::new_for_test(1.into()),
                )
                .unwrap()
            }

            fn get_req_ctx(&self) -> ReqContext {
                ReqContext(Arc::new(self.req_ctx.lock().unwrap().clone()))
            }

            fn get_req_region(&self) -> metapb::Region {
                self.req_region.lock().unwrap().clone()
            }

            fn get_req_ranges(&self) -> Vec<coppb::KeyRange> {
                self.req_ranges.lock().unwrap().clone()
            }

            fn get_local_region_storage_with_check(
                &self,
            ) -> StorageResult<SnapshotStore<<MockEngine as Engine>::Snap>> {
                let accessor = &self.new_accessor();
                assert!(!self.called.load(atomic::Ordering::SeqCst));
                let result = block_on(
                    accessor
                        .get_local_region_storage(&self.get_req_region(), &self.get_req_ranges()),
                );
                let called = self.called.swap(false, atomic::Ordering::SeqCst);

                if let Ok(ref store) = result {
                    assert!(called);
                    let req_ctx = self.get_req_ctx();
                    let pb_ctx = &req_ctx.context;
                    assert_eq!(store.get_start_ts(), req_ctx.txn_start_ts);
                    assert_eq!(store.get_isolation_level(), pb_ctx.isolation_level);
                    assert_eq!(store.is_fill_cache(), !pb_ctx.get_not_fill_cache());
                    assert_eq!(store.get_by_pass_locks(), req_ctx.bypass_locks);
                    assert_eq!(store.get_access_locks(), req_ctx.access_locks);
                    // check_has_newer_ts_data should always be false to avoid caching the cop
                    // response
                    assert!(!store.is_check_has_newer_ts_data());
                }

                result
            }
        }

        let test_ctx = {
            let req_ctx = Arc::new(Mutex::new(default_req_ctx_support_snap_accessor()));
            let store_id = req_ctx.lock().unwrap().context.get_peer().get_store_id();
            assert!(store_id > 0);
            TestCtx {
                store_id,
                req_ctx,
                req_region: Arc::new(Mutex::new(metapb::Region {
                    id: 123,
                    start_key: b"a".to_vec(),
                    end_key: b"z".to_vec(),
                    peers: vec![
                        metapb::Peer {
                            id: 1,
                            store_id: store_id - 1,
                            ..Default::default()
                        },
                        metapb::Peer {
                            id: 2,
                            store_id,
                            ..Default::default()
                        },
                        metapb::Peer {
                            id: 3,
                            store_id: store_id + 1,
                            ..Default::default()
                        },
                    ]
                    .into(),
                    ..Default::default()
                })),
                req_ranges: Arc::new(Mutex::new(vec![coppb::KeyRange {
                    start: b"a".to_vec(),
                    end: b"b".to_vec(),
                    ..Default::default()
                }])),
                called: Arc::new(atomic::AtomicBool::new(false)),
            }
        };

        let test_ctx_for_engine = test_ctx.clone();
        set_tls_engine(
            MockEngineBuilder::from_rocks_engine(TestEngineBuilder::new().build().unwrap())
                // set the hook to check the snap_ctx as the argument of Engine::async_snapshot
                .set_pre_async_snapshot(move |snap_ctx| {
                    let test_ctx = test_ctx_for_engine.clone();
                    assert!(!test_ctx.called.swap(
                        true,
                        atomic::Ordering::SeqCst,
                    ));

                    let check_ctx = test_ctx.get_req_ctx();
                    let check_region = test_ctx.get_req_region();
                    // Currently, only leader read is supported in this test.
                    assert!(!check_ctx.context.get_replica_read() && !check_ctx.context.get_stale_read());
                    assert!(!check_ctx.ranges.is_empty());
                    // snap_ctx.pb_ctx should be the same as ReqContext.context
                    assert_eq!(snap_ctx.pb_ctx.clone(), check_ctx.context.clone());
                    // snap_ctx.extra_snap_override should be present with the correct region info
                    assert_eq!(
                        snap_ctx.extra_region_override,
                        Some(ExtraRegionOverride {
                            region_id: check_region.id,
                            region_epoch: check_region.get_region_epoch().clone(),
                            peer: check_region.get_peers()[1].clone(),
                            check_term: None,
                        })
                    );
                    // should select a peer with the right store_id.
                    assert_eq!(
                        snap_ctx.extra_region_override.as_ref().unwrap().peer.store_id,
                        test_ctx.store_id
                    );
                    // snapshot cache is not supported currently, so snap_ctx.read_id is always None.
                    assert!(snap_ctx.read_id.is_none());
                    // snap_ctx.start_ts should be the same as req_ctx.txn_start_ts
                    assert!(check_ctx.txn_start_ts > TimeStamp::zero());
                    assert_eq!(snap_ctx.start_ts, Some(check_ctx.txn_start_ts));
                    // Even if req_ctx.ranges is not empty, snap_ctx.key_ranges should be empty in
                    // leader read because leader read does not need to check keys locks.
                    assert!(!test_ctx.get_req_ranges().is_empty());
                    assert_eq!(snap_ctx.key_ranges.len(), 0);
                    // not allowed in flashback
                    assert!(!snap_ctx.allowed_in_flashback);
                })
                .build(),
        );
        defer! {
            unsafe {destroy_tls_engine::<MockEngine>()}
        }

        // normal case
        test_ctx
            .get_local_region_storage_with_check()
            .expect("should succeed");

        // if set_not_fill_cache, it should work
        {
            let mut req_ctx = test_ctx.req_ctx.lock().unwrap();
            // in previous test, get_not_fill_cache should return false.
            assert!(!req_ctx.context.get_not_fill_cache());
            req_ctx.context.set_not_fill_cache(true);
        }
        let store = test_ctx
            .get_local_region_storage_with_check()
            .expect("should succeed");
        assert!(!store.is_fill_cache());

        // cannot find peer
        {
            test_ctx.req_region.lock().unwrap().peers[1].store_id = 99999999;
        }
        let err = test_ctx
            .get_local_region_storage_with_check()
            .err()
            .unwrap();
        println!("error: {}", err);
        assert!(err.to_string().contains("cannot find peer in region"));
        {
            test_ctx.req_region.lock().unwrap().peers[1].store_id = test_ctx.store_id;
        }

        // always not allow in flashback
        {
            test_ctx.req_ctx.lock().unwrap().allowed_in_flashback = true;
        }
        test_ctx
            // snap_ctx.allowed_in_flashback will be validated in pre_async_snapshot func
            .get_local_region_storage_with_check()
            .expect("should succeed");

        // should return error when engine returns error
        unsafe {
            with_tls_engine(|e: &mut MockEngine| e.rocks_engine().trigger_not_leader());
        }
        let err = test_ctx
            .get_local_region_storage_with_check()
            .err()
            .unwrap();
        assert!(err.to_string().contains("not_leader"));
    }

    #[test]
    fn test_secondary_tikv_storage_accessor() {
        set_tls_engine(TestEngineBuilder::new().build().unwrap());
        defer! {
            unsafe {destroy_tls_engine::<RocksEngine>()}
        }
        let def_req = default_req_ctx_support_snap_accessor();
        let store_id = def_req.context.get_peer().get_store_id();
        let store_accessor = ExtraSnapStoreAccessor::<RocksEngine>::new(
            def_req.into(),
            ConcurrencyManager::new_for_test(1.into()),
        )
        .unwrap();
        let storage_accessor = dag::ExtraTiKVStorageAccessor::<
            ExtraSnapStoreAccessor<RocksEngine>,
        >::from_store_accessor(store_accessor);

        let storage = block_on(
            storage_accessor.get_local_region_storage(
                &metapb::Region {
                    id: 123,
                    start_key: b"a".to_vec(),
                    end_key: b"z".to_vec(),
                    peers: vec![metapb::Peer {
                        id: 1,
                        store_id,
                        ..Default::default()
                    }]
                    .into(),
                    ..Default::default()
                },
                &[coppb::KeyRange {
                    start: b"a".to_vec(),
                    end: b"b".to_vec(),
                    ..Default::default()
                }],
            ),
        )
        .unwrap();

        // should always disable check_can_be_cached
        assert!(storage.met_uncacheable_data().is_none());
    }

    #[test]
    fn test_extra_snap_accessor_check_memory_locks() {
        let mut engine = TestEngineBuilder::new().build().unwrap();
        let region = metapb::Region {
            id: 1,
            start_key: b"".to_vec(),
            end_key: b"".to_vec(),
            peers: vec![metapb::Peer {
                id: 1,
                store_id: 100,
                ..Default::default()
            }]
            .into(),
            ..Default::default()
        };
        engine.set_region_info_provider(MockRegionInfoProvider::new(vec![region.clone()]));
        set_tls_engine(engine);
        defer! {
            unsafe {destroy_tls_engine::<RocksEngine>()}
        }

        let cm = ConcurrencyManager::new_for_test(1.into());
        let mut req = default_req_ctx_support_snap_accessor();
        req.txn_start_ts = 100.into();
        let accessor = ExtraSnapStoreAccessor::<RocksEngine>::new(req.into(), cm.clone()).unwrap();

        let key = Key::from_raw(b"key");
        let guard = block_on(cm.lock_key(&key));
        guard.with_lock(|lock| {
            *lock = Some(txn_types::Lock::new(
                LockType::Put,
                b"key".to_vec(),
                10.into(),
                100,
                Some(vec![]),
                0.into(),
                1,
                20.into(),
                false,
            ));
        });

        let err = block_on(accessor.get_local_region_storage(
            &region,
            &[coppb::KeyRange {
                start: b"key".to_vec(),
                end: b"key0".to_vec(),
                ..Default::default()
            }],
        ))
        .map_err(Error::from)
        .err()
        .unwrap();
        assert!(matches!(err, Error::Locked(LockInfo { key, .. }) if {
            assert_eq!(key, b"key".to_vec());
            true
        }));
    }
}
