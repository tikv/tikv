// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Batched unary request collection, result merging, and response finalization.

use std::{future::Future, sync::Arc, time::Duration};

use ::tracker::{PollTimeTracker, TrackerToken, track};
use async_stream::stream;
use futures::{
    channel::oneshot,
    future::{self, Either},
    prelude::*,
};
use kvproto::{
    coprocessor as coppb,
    kvrpcpb::{CommandPri, ResourceControlContext},
};
use resource_control::{HIGH_PRIORITY, ResourceLimiter, TaskMetadata, update_background_egress};
use resource_metering::{FutureExt, ResourceMeteringTag};
use tikv_alloc::trace::MemoryTraceGuard;
use tikv_util::{deadline::Deadline, defer, future::async_timeout};
use tokio::{sync::Semaphore, task::yield_now};

use super::{
    Error, HandlerOutput, HandlerOutputState, MergeableResult, ResponseMaterializationFailure,
    TracedResponse,
    endpoint::{make_error_batch_response, make_error_response},
    metrics::record_coprocessor_response_size,
};
use crate::read_pool::{ReadPoolCancellationGuard, ReadPoolHandle};

/// A batched task response with an optional unserialized result. While the
/// result is present, `response.data` is empty; it is either merged into the
/// top task or serialized by `into_response`. The response rides in its trace
/// guard so its data stays accounted until it is attached or dropped.
pub(super) struct BatchTaskOutput {
    pub(super) response: MemoryTraceGuard<coppb::StoreBatchTaskResponse>,
    pub(super) mergeable_result: Option<Box<dyn MergeableResult>>,
}

impl BatchTaskOutput {
    /// Materializes an unmerged result, confining serialization errors to this
    /// task.
    pub(super) fn into_response(mut self) -> MemoryTraceGuard<coppb::StoreBatchTaskResponse> {
        if let Some(result) = self.mergeable_result {
            match result.into_data() {
                Ok(data) => {
                    let data_capacity = data.capacity();
                    self.response.set_data(data);
                    self.response.retrace(data_capacity);
                }
                Err(e) => make_error_batch_response(&mut self.response, e),
            }
        }
        self.response
    }
}

/// Runs batch-result merging in the read pool under the request's concurrency
/// constraints, without an execution deadline, scheduled as delivery of
/// completed work rather than as new work.
///
/// Dropping the caller cancels a queued merge. Once the pool task takes the
/// results, finalization runs to completion so elapsed scan time cannot discard
/// completed work.
pub(super) struct BatchMergeFinalizer {
    pub(super) read_pool: ReadPoolHandle,
    pub(super) semaphore: Option<Arc<Semaphore>>,
    /// Attributes resource usage while the merge executes.
    pub(super) merge_execution_tag: ResourceMeteringTag,
    /// Attributes bytes in the response returned to the caller.
    pub(super) returned_response_tag: ResourceMeteringTag,
    /// The request's resource group, which the merge's CPU is charged to.
    pub(super) resource_control_ctx: ResourceControlContext,
    /// The request's resource limiter, used only to charge the returned
    /// response to the background egress limiter; the merge itself is not
    /// admitted through it.
    pub(super) egress_limiter: Option<Arc<ResourceLimiter>>,
    pub(super) task_id: u64,
}

impl BatchMergeFinalizer {
    pub(super) async fn finalize(
        self,
        output: HandlerOutput,
        batch_outputs: Vec<BatchTaskOutput>,
        tracker: TrackerToken,
    ) -> TracedResponse {
        let Self {
            read_pool,
            semaphore,
            merge_execution_tag,
            returned_response_tag,
            mut resource_control_ctx,
            egress_limiter,
            task_id,
        } = self;
        // Attribute merge work and pool wait time to the top request.
        let poll_tracker = PollTimeTracker::new(tracker);
        let merge_work = track(
            async move {
                let _permit = match &semaphore {
                    Some(semaphore) => Some(
                        semaphore
                            .acquire()
                            .await
                            .expect("the semaphore never be closed"),
                    ),
                    None => None,
                };
                merge_batch_task_responses(output, batch_outputs).await
            },
            poll_tracker,
        )
        .in_resource_metering_tag(merge_execution_tag);
        // Transfer work and cancellation ownership together. Before the pool
        // task takes this slot, caller cancellation releases both the results
        // and its fair-pool capacity. After that handoff the merge is detached
        // from the caller and runs to completion, including across yields.
        let merge_slot = Arc::new(std::sync::Mutex::new((
            Some(merge_work),
            None::<ReadPoolCancellationGuard>,
        )));
        defer!({
            let abandoned = {
                let mut slot = merge_slot.lock().unwrap();
                (slot.0.take(), slot.1.take())
            };
            // Canceling can drop the pool task, which also owns this slot.
            // Never run either destructor while holding the slot lock.
            drop(abandoned);
        });
        let pool_merge_slot = Arc::clone(&merge_slot);
        let (response_tx, response_rx) = oneshot::channel();
        let pool_task = async move {
            let (merge, cancellation) = {
                let mut slot = pool_merge_slot.lock().unwrap();
                (slot.0.take(), slot.1.take())
            };
            if let Some(mut cancellation) = cancellation {
                cancellation.disarm();
            }
            if let Some(merge) = merge {
                let _ = response_tx.send(merge.await);
            }
        };
        // The results were admitted and charged when produced, so the merge
        // pays neither memory admission nor background-limiter admission
        // again. Fair-pool live-task limits and its global CPU gate still
        // apply; `response_rx` reports completion.
        // It is queued as delivery of completed work rather than new work:
        // high command priority and the highest group priority put it in
        // the top level and tier so a throttled group's finished results
        // are not starved behind other groups' scans. The group name stays,
        // so the merge charges the request's resource group at either priority.
        resource_control_ctx.override_priority = HIGH_PRIORITY as u64;
        let metadata = TaskMetadata::from_ctx(&resource_control_ctx);
        let (submission, cancellation) =
            read_pool.spawn_with_cancellation(pool_task, CommandPri::High, task_id, metadata, None);
        // Submission is lazy on every pool backend, so the pool task cannot
        // take the slot before its cancellation guard is published here.
        merge_slot.lock().unwrap().1 = Some(cancellation);
        // Error returns here and below drop the completed outputs along with
        // their execution details; the endpoint refills only the top task's
        // scan and time details from the tracker. Accepted for atomic retries.
        if submission.await.is_err() {
            return make_error_response(Error::MaxPendingTasksExceeded).into();
        }

        match response_rx.await {
            Ok(response) => account_returned_response(
                response,
                &returned_response_tag,
                tracker,
                &egress_limiter,
            ),
            Err(_) => make_error_response(Error::MaxPendingTasksExceeded).into(),
        }
    }
}

/// Records bytes for a response accepted by the caller, charges them to the
/// background egress limiter, and updates its wire RU details.
/// Returns the data bytes a returned response carries: its own data and the
/// data of every attached batch response.
pub(super) fn returned_response_bytes(response: &coppb::Response) -> u64 {
    response.get_data().len() as u64
        + response
            .get_batch_responses()
            .iter()
            .map(|resp| resp.get_data().len() as u64)
            .sum::<u64>()
}

fn account_returned_response(
    mut response: TracedResponse,
    returned_response_tag: &ResourceMeteringTag,
    tracker: TrackerToken,
    resource_limiter: &Option<Arc<ResourceLimiter>>,
) -> TracedResponse {
    let bytes = returned_response_bytes(&response);
    let _tag_guard = returned_response_tag.attach();
    record_coprocessor_response_size(bytes, tracker);
    update_background_egress(resource_limiter, bytes, true);
    // The handler built these details before deferred materialization knew the
    // returned byte count. Keep the wire value in sync with the tracker here.
    ::tracker::GLOBAL_TRACKERS.with_tracker(tracker, |tracker| {
        response
            .mut_exec_details_v2()
            .mut_ru_v2()
            .set_coprocessor_response_bytes(tracker.metrics.coprocessor_response_bytes);
    });
    response
}

/// Collects top and batch outputs concurrently, preserving batch order.
///
/// Polling batch tasks alongside the top task promptly schedules lazy read-pool
/// implementations and prevents scheduling delays that could exhaust deadlines.
pub(super) async fn collect_batch_task_outputs_concurrently(
    top_output: impl Future<Output = HandlerOutput>,
    batch_outputs: impl Stream<Item = BatchTaskOutput>,
) -> (HandlerOutput, Vec<BatchTaskOutput>) {
    let mut completed_outputs = Vec::new();
    let batch_outputs = batch_outputs.fuse();
    futures::pin_mut!(top_output, batch_outputs);
    let output = loop {
        match future::select(top_output.as_mut(), batch_outputs.next()).await {
            Either::Left((output, _)) => break output,
            Either::Right((Some(batch_output), _)) => completed_outputs.push(batch_output),
            Either::Right((None, _)) => break top_output.await,
        }
    };
    while let Some(batch_output) = batch_outputs.next().await {
        completed_outputs.push(batch_output);
    }
    (output, completed_outputs)
}

/// Shared execution budget for the top task and children in a serial batch.
///
/// Reserves one share for finalization to help return completed results before
/// the client times out, even though finalization itself has no deadline.
/// Uses whole milliseconds to match `max_execution_duration_ms`. Rounds down
/// the reserved share so a 1 ms budget stays 1 ms instead of becoming zero,
/// which would select the configured default timeout.
pub(super) fn serial_batch_task_budget(request_budget: Duration, task_count: usize) -> Duration {
    let budget_ms = request_budget.as_millis() as u64;
    Duration::from_millis(budget_ms - budget_ms / (task_count as u64 + 1))
}

/// Runs the batch tasks one at a time until `deadline`, yielding one output per
/// task in order. Each task is `(task_id, output)`, and a task starts when its
/// output is first polled, as `ReadPoolHandle::spawn` makes it.
///
/// The outputs of the tasks that complete in time are kept. The first task that
/// does not is abandoned, and it and the tasks after it, which never start, are
/// answered as deadline exceeded, so the client retries exactly those.
pub(super) fn serial_batch_task_outputs<F>(
    tasks: Vec<(u64, F)>,
    deadline: Deadline,
) -> impl Stream<Item = BatchTaskOutput>
where
    F: Future<Output = BatchTaskOutput> + Send,
{
    stream! {
        let mut tasks = tasks.into_iter();
        for (task_id, output) in &mut tasks {
            // The timeout polls once before arming its timer, so a task must
            // find time left before it starts.
            let remaining = deadline.remaining_duration();
            let completed = if remaining.is_zero() {
                None
            } else {
                async_timeout(output, remaining).await.ok()
            };
            match completed {
                Some(batch_output) => yield batch_output,
                None => {
                    yield deadline_exceeded_output(task_id);
                    break;
                }
            }
        }
        for (task_id, _) in tasks {
            yield deadline_exceeded_output(task_id);
        }
    }
}

/// Collects the top output before the batch outputs within a shared deadline.
///
/// The caller must provide lazily scheduled tasks in a sequential stream using
/// the same deadline, so no child starts after the top task times out.
pub(super) async fn collect_batch_task_outputs_sequentially(
    top_output: impl Future<Output = HandlerOutput> + Send,
    batch_outputs: impl Stream<Item = BatchTaskOutput>,
    deadline: Deadline,
) -> (HandlerOutput, Vec<BatchTaskOutput>) {
    // Admission and queueing do not observe the task's deadline. Bound the
    // caller's wait too, just as the serial stream does for child tasks.
    let remaining = deadline.remaining_duration();
    let completed = if remaining.is_zero() {
        None
    } else {
        async_timeout(top_output, remaining).await.ok()
    };
    let output = completed
        .unwrap_or_else(|| HandlerOutput::ready(make_error_response(Error::DeadlineExceeded)));
    (output, batch_outputs.collect().await)
}

/// The output of a batched task that the batch ran out of time for.
fn deadline_exceeded_output(task_id: u64) -> BatchTaskOutput {
    let mut response = coppb::StoreBatchTaskResponse::new();
    response.set_task_id(task_id);
    make_error_batch_response(&mut response, Error::DeadlineExceeded);
    BatchTaskOutput {
        response: response.into(),
        mergeable_result: None,
    }
}

/// Merges compatible batch results into the top result and serializes the rest
/// as per-task responses identified by task ID.
///
/// It yields between tasks but does not enforce the execution deadline: the
/// scans have already finished. The caller records bytes only for the response
/// it returns.
async fn merge_batch_task_responses(
    mut output: HandlerOutput,
    batch_outputs: Vec<BatchTaskOutput>,
) -> TracedResponse {
    let merge_batch_results = matches!(&output.state, HandlerOutputState::Mergeable(_))
        && !unary_response_has_error(&output.response);
    let mut batch_responses = Vec::with_capacity(batch_outputs.len());

    for mut batch_output in batch_outputs {
        let can_merge = merge_batch_results
            && !batch_response_has_error(&batch_output.response)
            && batch_output.mergeable_result.is_some();
        if can_merge {
            debug_assert!(batch_output.response.get_data().is_empty());
            let HandlerOutputState::Mergeable(result) = &mut output.state else {
                unreachable!("batch merging requires a mergeable top result");
            };
            result.merge(batch_output.mergeable_result.take().unwrap());
            batch_output.response.set_data_merged_into_response(true);
        }
        batch_responses.push(batch_output.into_response());
        yield_now().await;
    }

    finalize_batch_merge_response(output, batch_responses)
}

/// Materializes the response produced by the batch merge path.
fn finalize_batch_merge_response(
    output: HandlerOutput,
    batch_responses: Vec<MemoryTraceGuard<coppb::StoreBatchTaskResponse>>,
) -> TracedResponse {
    let merged_batch_result = batch_responses
        .iter()
        .any(|response| response.get_data_merged_into_response());
    let response = match output.into_response() {
        Ok(response) => response,
        // Once a child result has been merged it cannot be recovered for an
        // individual response. No acknowledgments or partial data are returned,
        // so a retry cannot lose or double-count results.
        Err(ResponseMaterializationFailure { error, .. }) if merged_batch_result => {
            return make_error_response(error).into();
        }
        // Without a merged child, confine serialization failure to the top task
        // and preserve its trace guard for the attached batch responses.
        Err(ResponseMaterializationFailure {
            error,
            partial_response,
        }) => (*partial_response).map(|_| make_error_response(error)),
    };
    attach_batch_responses(response, batch_responses)
}

/// Attaches per-task responses and rebuilds the trace guard so the combined
/// data stays accounted until the response drops. The guard keeps the top
/// response's node, adopting the first tracked batch response's node when the
/// top is untracked (e.g. a top task error); with no tracked participant the
/// response stays untracked. Attaching nothing returns the response unchanged.
pub(super) fn attach_batch_responses(
    mut response: TracedResponse,
    batch_responses: Vec<MemoryTraceGuard<coppb::StoreBatchTaskResponse>>,
) -> TracedResponse {
    // Ordinary unary requests carry no batch tasks; keep their original guard
    // rather than rebuilding an identical one.
    if batch_responses.is_empty() {
        return response;
    }
    let node = response
        .trace_node()
        .or_else(|| batch_responses.iter().find_map(|r| r.trace_node()));
    // Batched tasks are clones of the top request, so every tracked
    // participant shares one node and adoption cannot misattribute memory.
    debug_assert!(node.as_ref().is_none_or(|node| {
        batch_responses
            .iter()
            .filter_map(|r| r.trace_node())
            .all(|child| Arc::ptr_eq(node, &child))
    }));
    let mut response = response.consume();
    response.set_batch_responses(
        batch_responses
            .into_iter()
            .map(|mut r| r.consume())
            .collect::<Vec<_>>()
            .into(),
    );
    let mut data_capacity = response.mut_data().capacity();
    for batch_response in response.mut_batch_responses().iter_mut() {
        data_capacity = data_capacity.saturating_add(batch_response.mut_data().capacity());
    }
    match node {
        Some(node) => node.trace_guard(response, data_capacity),
        None => response.into(),
    }
}

macro_rules! response_has_error {
    ($resp:expr) => {
        $resp.has_region_error() || $resp.has_locked() || !$resp.get_other_error().is_empty()
    };
}

fn unary_response_has_error(resp: &coppb::Response) -> bool {
    response_has_error!(resp)
}

fn batch_response_has_error(resp: &coppb::StoreBatchTaskResponse) -> bool {
    response_has_error!(resp)
}

#[cfg(test)]
pub(crate) use tests::ConcatMergeable;

#[cfg(test)]
mod tests {
    use std::{
        future::Future,
        sync::{
            atomic::{AtomicUsize, Ordering},
            mpsc,
        },
        task::Poll,
        thread,
        time::{Duration, Instant},
    };

    use ::tracker::{GLOBAL_TRACKERS, RequestInfo, RequestType, Tracker, TrackerToken};
    use futures::{StreamExt, channel::oneshot, executor::block_on, future, stream};
    use kvproto::kvrpcpb;
    use raftstore::store::{ReadStats, WriteStats};
    use resource_control::ResourceGroupManager;
    use resource_metering::ResourceTagFactory;
    use tikv_alloc::trace::{MemoryTrace, MemoryTraceGuard};
    use tikv_util::yatp_pool::{CleanupMethod, fair_queue::FairQueue};

    use super::*;
    use crate::{
        config::{CoprReadPoolConfig, UnifiedReadPoolConfig},
        coprocessor::readpool_impl::build_read_pool_for_test,
        read_pool::{ReadPool, build_yatp_read_pool},
        storage::{FlowStatsReporter, TestEngineBuilder},
    };

    pub(crate) struct ConcatMergeable {
        values: Vec<u8>,
        fail_serialize: bool,
        serialize_gate: Option<mpsc::Receiver<()>>,
        _trace_guard: MemoryTraceGuard<()>,
    }

    impl ConcatMergeable {
        pub(crate) fn new(values: Vec<u8>) -> Self {
            Self {
                values,
                fail_serialize: false,
                serialize_gate: None,
                _trace_guard: MemoryTraceGuard::default(),
            }
        }

        pub(crate) fn failing(values: Vec<u8>) -> Self {
            Self {
                fail_serialize: true,
                ..Self::new(values)
            }
        }
    }

    impl MergeableResult for ConcatMergeable {
        fn merge(&mut self, other: Box<dyn MergeableResult>) {
            let other = (other as Box<dyn std::any::Any>)
                .downcast::<ConcatMergeable>()
                .unwrap();
            self.values.extend(other.values);
        }

        fn into_data(mut self: Box<Self>) -> super::super::Result<Vec<u8>> {
            if self.fail_serialize {
                return Err(Error::Other("cannot serialize".to_owned()));
            }
            if let Some(gate) = self.serialize_gate.take() {
                gate.recv_timeout(Duration::from_secs(5)).unwrap();
            }
            self.values.sort_unstable();
            // Serialize into an exact-capacity buffer like real results do.
            let mut data = Vec::with_capacity(self.values.len());
            data.extend_from_slice(&self.values);
            Ok(data)
        }
    }

    fn batch_output(task_id: u64) -> BatchTaskOutput {
        let mut response = coppb::StoreBatchTaskResponse::default();
        response.set_task_id(task_id);
        BatchTaskOutput {
            response: response.into(),
            mergeable_result: None,
        }
    }

    fn server_is_busy_reason(output: &BatchTaskOutput) -> &str {
        output
            .response
            .get_region_error()
            .get_server_is_busy()
            .get_reason()
    }

    fn tracked_future<T>(
        output: T,
        active: Arc<AtomicUsize>,
        max_active: Arc<AtomicUsize>,
    ) -> impl Future<Output = T> {
        let mut output = Some(output);
        let mut started = false;
        future::poll_fn(move |cx| {
            if !started {
                started = true;
                let active = active.fetch_add(1, Ordering::SeqCst) + 1;
                max_active.fetch_max(active, Ordering::SeqCst);
                cx.waker().wake_by_ref();
                return Poll::Pending;
            }
            active.fetch_sub(1, Ordering::SeqCst);
            Poll::Ready(output.take().unwrap())
        })
    }

    fn exec_details_v2(value: u64) -> kvrpcpb::ExecDetailsV2 {
        let mut details = kvrpcpb::ExecDetailsV2::default();
        details.mut_scan_detail_v2().processed_versions = value;
        details.mut_time_detail_v2().process_wall_time_ns = value;
        details
    }

    fn mergeable_batch_output(values: Vec<u8>) -> BatchTaskOutput {
        BatchTaskOutput {
            response: coppb::StoreBatchTaskResponse::default().into(),
            mergeable_result: Some(Box::new(ConcatMergeable::new(values))),
        }
    }

    fn mergeable_output_with_held_trace(
        values: Vec<u8>,
        trace: &Arc<MemoryTrace>,
        held_bytes: usize,
    ) -> HandlerOutput {
        let result = ConcatMergeable {
            values,
            fail_serialize: false,
            serialize_gate: None,
            _trace_guard: trace.trace_guard((), held_bytes),
        };
        HandlerOutput::mergeable_with_trace(coppb::Response::default(), Box::new(result), trace)
    }

    fn mergeable_batch_output_with_exec_details(
        values: Vec<u8>,
        exec_details: u64,
    ) -> BatchTaskOutput {
        let mut output = mergeable_batch_output(values);
        output
            .response
            .set_exec_details_v2(exec_details_v2(exec_details));
        output
    }

    fn merge_batch_task_responses_for_test(
        output: HandlerOutput,
        batch_outputs: Vec<BatchTaskOutput>,
    ) -> TracedResponse {
        block_on(merge_batch_task_responses(output, batch_outputs))
    }

    /// Builds separate pools with a single worker in the pool finalization
    /// uses.
    fn build_single_thread_read_pool() -> ReadPool {
        let engine = TestEngineBuilder::new().build().unwrap();
        ReadPool::from(build_read_pool_for_test(
            &CoprReadPoolConfig {
                high_concurrency: 1,
                ..CoprReadPoolConfig::default_for_test()
            },
            engine,
        ))
    }

    fn build_single_thread_fair_read_pool() -> (ReadPool, Arc<FairQueue>) {
        #[derive(Clone)]
        struct DummyReporter;
        impl FlowStatsReporter for DummyReporter {
            fn report_read_stats(&self, _read_stats: ReadStats) {}
            fn report_write_stats(&self, _write_stats: WriteStats) {}
        }

        let pool = build_yatp_read_pool(
            &UnifiedReadPoolConfig {
                max_thread_count: 1,
                max_tasks_per_worker: 4,
                ..Default::default()
            },
            DummyReporter,
            TestEngineBuilder::new().build().unwrap(),
            Some(Arc::new(ResourceGroupManager::new(
                resource_control::config::Config {
                    read_scheduler: resource_control::config::ReadScheduler::GroupFair,
                    ..Default::default()
                },
            ))),
            CleanupMethod::InPlace,
            false,
        );
        let queue = pool.handle().group_fair_queue().unwrap().clone();
        (pool, queue)
    }

    /// Holds the only worker of the pool finalization uses so a queued task
    /// cannot start; sending on the returned channel (or dropping it) releases
    /// the worker.
    fn hold_single_thread_read_pool(handle: &ReadPoolHandle) -> mpsc::Sender<()> {
        let (started_tx, started_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        block_on(handle.spawn(
            async move {
                started_tx.send(()).unwrap();
                let _ = release_rx.recv_timeout(Duration::from_secs(5));
            },
            CommandPri::High,
            1,
            TaskMetadata::default(),
            None,
        ))
        .unwrap();
        started_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        release_tx
    }

    fn batch_merge_finalizer_for_test(
        read_pool: &ReadPool,
        context: &kvrpcpb::Context,
        semaphore: Option<Arc<Semaphore>>,
    ) -> BatchMergeFinalizer {
        BatchMergeFinalizer {
            read_pool: read_pool.handle(),
            semaphore,
            merge_execution_tag: ResourceTagFactory::new_for_test().new_tag(context),
            returned_response_tag: ResourceTagFactory::new_for_test().new_tag(context),
            resource_control_ctx: context.get_resource_control_context().clone(),
            egress_limiter: None,
            task_id: 0,
        }
    }

    fn tracked_response_bytes(token: TrackerToken) -> u64 {
        let mut response_bytes = 0;
        GLOBAL_TRACKERS.with_tracker(token, |tracker| {
            response_bytes = tracker.metrics.coprocessor_response_bytes;
        });
        response_bytes
    }

    #[test]
    fn test_batch_merge_finalizer() {
        let engine = TestEngineBuilder::new().build().unwrap();
        let read_pool = ReadPool::from(build_read_pool_for_test(
            &CoprReadPoolConfig::default_for_test(),
            engine,
        ));
        let context = kvrpcpb::Context::default();
        let trace = tikv_alloc::mem_trace!(test_batch_merge_finalizer);
        let top_output = || {
            HandlerOutput::mergeable_with_trace(
                coppb::Response::default(),
                Box::new(ConcatMergeable::new(vec![1])),
                &trace,
            )
        };
        let token = GLOBAL_TRACKERS.insert(Tracker::new(RequestInfo::new(
            &context,
            RequestType::Unknown,
            0,
        )));

        let resp = block_on(
            batch_merge_finalizer_for_test(&read_pool, &context, Some(Arc::new(Semaphore::new(1))))
                .finalize(top_output(), vec![mergeable_batch_output(vec![2])], token),
        );
        let tracker = GLOBAL_TRACKERS.remove(token).unwrap();

        assert_eq!(resp.get_data(), &[1, 2]);
        let batch_responses = resp.get_batch_responses();
        assert_eq!(batch_responses.len(), 1);
        assert!(batch_responses[0].get_data_merged_into_response());
        assert!(batch_responses[0].get_data().is_empty());
        // Poll time from the foreign read-pool task is attributed to the top
        // request's tracker.
        assert!(tracker.metrics.future_process_nanos > 0);

        let semaphore = Arc::new(Semaphore::new(0));
        let mut finalize = Box::pin(
            batch_merge_finalizer_for_test(&read_pool, &context, Some(semaphore.clone())).finalize(
                top_output(),
                vec![mergeable_batch_output(vec![2])],
                ::tracker::INVALID_TRACKER_TOKEN,
            ),
        );
        // Waiting for a permit has no deadline, so the merge stays pending and
        // keeps its completed results. This timeout only bounds the test's wait.
        block_on(async_timeout(&mut finalize, Duration::from_millis(50))).unwrap_err();
        semaphore.add_permits(1);
        let resp = block_on(async_timeout(finalize, Duration::from_secs(5))).unwrap();
        assert!(!resp.has_region_error());
        assert_eq!(resp.get_data(), &[1, 2]);
        assert!(resp.get_batch_responses()[0].get_data_merged_into_response());
    }

    #[test]
    fn test_batch_merge_finalizer_pool_rejection() {
        // Zero capacity makes spawn rejection deterministic without occupying a worker.
        let engine = TestEngineBuilder::new().build().unwrap();
        let read_pool = ReadPool::from(build_read_pool_for_test(
            &CoprReadPoolConfig {
                max_tasks_per_worker_high: 0,
                ..CoprReadPoolConfig::default_for_test()
            },
            engine,
        ));
        let context = kvrpcpb::Context::default();
        let token = GLOBAL_TRACKERS.insert(Tracker::new(RequestInfo::new(
            &context,
            RequestType::Unknown,
            0,
        )));
        let trace = tikv_alloc::mem_trace!(test_batch_merge_pool_rejection);
        let output = mergeable_output_with_held_trace(vec![1], &trace, 5);
        assert_eq!(trace.sum(), 5);

        let resp = block_on(
            batch_merge_finalizer_for_test(&read_pool, &context, None).finalize(
                output,
                vec![mergeable_batch_output(vec![2])],
                token,
            ),
        );
        let tracker = GLOBAL_TRACKERS.remove(token).unwrap();

        assert!(resp.get_region_error().has_server_is_busy());
        assert!(resp.get_data().is_empty());
        assert!(resp.get_batch_responses().is_empty());
        assert_eq!(trace.sum(), 0);
        assert_eq!(tracker.metrics.coprocessor_response_bytes, 0);
    }

    #[test]
    fn test_batch_merge_finalizer_waits_for_worker() {
        let read_pool = build_single_thread_read_pool();
        let release_tx = hold_single_thread_read_pool(&read_pool.handle());

        let context = kvrpcpb::Context::default();
        let trace = tikv_alloc::mem_trace!(test_batch_merge_queue);
        let output = mergeable_output_with_held_trace(vec![1], &trace, 5);
        assert_eq!(trace.sum(), 5);
        let finalizer = batch_merge_finalizer_for_test(&read_pool, &context, None);
        let mut finalize = Box::pin(finalizer.finalize(
            output,
            vec![mergeable_batch_output(vec![2])],
            ::tracker::INVALID_TRACKER_TOKEN,
        ));

        // A queued merge has no deadline: it stays pending behind the held
        // worker and completes with its results once the worker is released.
        block_on(async_timeout(&mut finalize, Duration::from_millis(50))).unwrap_err();
        assert_eq!(trace.sum(), 5);
        release_tx.send(()).unwrap();
        let resp = block_on(async_timeout(finalize, Duration::from_secs(5))).unwrap();

        assert!(!resp.has_region_error());
        assert_eq!(resp.get_data(), &[1, 2]);
        assert!(resp.get_batch_responses()[0].get_data_merged_into_response());
        assert_eq!(trace.sum(), 2);
        drop(resp);
        assert_eq!(trace.sum(), 0);
    }

    #[test]
    fn test_batch_merge_finalizer_preserves_completed_response() {
        let read_pool = build_single_thread_read_pool();
        let context = kvrpcpb::Context::default();
        let token = GLOBAL_TRACKERS.insert(Tracker::new(RequestInfo::new(
            &context,
            RequestType::Unknown,
            0,
        )));
        let finalizer = batch_merge_finalizer_for_test(&read_pool, &context, None);
        let trace = tikv_alloc::mem_trace!(test_batch_merge_completed_response);
        let (serialize_tx, serialize_rx) = mpsc::channel();
        let mut result = ConcatMergeable::new(vec![1]);
        result.serialize_gate = Some(serialize_rx);
        let output = HandlerOutput::mergeable_with_trace(
            coppb::Response::default(),
            Box::new(result),
            &trace,
        );
        let mut finalize =
            Box::pin(finalizer.finalize(output, vec![mergeable_batch_output(vec![2])], token));

        let state = block_on(future::poll_fn(|cx| {
            Poll::Ready(finalize.as_mut().poll(cx))
        }));
        assert!(state.is_pending());
        serialize_tx.send(()).unwrap();
        // Materialization retraces the top result to its serialized size, but
        // response-byte accounting remains zero until the caller receives it.
        let wait_started = Instant::now();
        while trace.sum() == 0 {
            assert!(
                wait_started.elapsed() < Duration::from_secs(5),
                "merge response did not complete"
            );
            thread::sleep(Duration::from_millis(1));
        }

        // The response is complete but the caller has not received it yet.
        // Bytes must remain unrecorded until it is returned.
        assert_eq!(tracked_response_bytes(token), 0);
        let resp = block_on(finalize);
        let tracker = GLOBAL_TRACKERS.remove(token).unwrap();

        assert_eq!(resp.get_data(), &[1, 2]);
        assert_eq!(tracker.metrics.coprocessor_response_bytes, 2);
    }

    #[test]
    fn test_batch_merge_finalizer_dropped_caller_cancels_queued_merge() {
        let read_pool = build_single_thread_read_pool();
        assert_dropped_caller_cancels_queued_merge(read_pool, None);
    }

    #[test]
    fn test_batch_merge_finalizer_cancel_releases_fair_pool_capacity() {
        let (read_pool, queue) = build_single_thread_fair_read_pool();
        assert_dropped_caller_cancels_queued_merge(read_pool, Some(queue));
    }

    fn assert_dropped_caller_cancels_queued_merge(
        read_pool: ReadPool,
        queue: Option<Arc<FairQueue>>,
    ) {
        let release_tx = hold_single_thread_read_pool(&read_pool.handle());

        let context = kvrpcpb::Context::default();
        let trace = tikv_alloc::mem_trace!(test_batch_merge_dropped_caller);
        let output = mergeable_output_with_held_trace(vec![1], &trace, 5);
        assert_eq!(trace.sum(), 5);
        let finalizer = batch_merge_finalizer_for_test(&read_pool, &context, None);
        let mut finalize = Box::pin(finalizer.finalize(
            output,
            vec![mergeable_batch_output(vec![2])],
            ::tracker::INVALID_TRACKER_TOKEN,
        ));

        // One poll admits and enqueues the pool task behind the held worker.
        let state = block_on(future::poll_fn(|cx| {
            Poll::Ready(finalize.as_mut().poll(cx))
        }));
        assert!(state.is_pending());
        if let Some(queue) = &queue {
            assert_eq!(queue.snapshot().live_tasks, 2);
            assert_eq!(queue.snapshot().queued, 1);
        }
        // A client cancellation drops the caller future while its merge is
        // still queued; the queued merge must drop with it, releasing its
        // held result before the worker is ever released.
        drop(finalize);
        assert_eq!(
            trace.sum(),
            0,
            "the dropped caller retained its queued merge"
        );
        if let Some(queue) = &queue {
            assert_eq!(queue.snapshot().live_tasks, 1);
            assert_eq!(queue.snapshot().queued, 0);
        }
        release_tx.send(()).unwrap();
    }

    #[test]
    fn test_batch_merge_finalizer_started_fair_merge_survives_caller_cancel() {
        struct StartedMerge {
            started: mpsc::Sender<()>,
            release: mpsc::Receiver<()>,
            finished: mpsc::Sender<()>,
        }

        impl MergeableResult for StartedMerge {
            fn merge(&mut self, _other: Box<dyn MergeableResult>) {
                self.started.send(()).unwrap();
                self.release.recv_timeout(Duration::from_secs(5)).unwrap();
            }

            fn into_data(self: Box<Self>) -> super::super::Result<Vec<u8>> {
                self.finished.send(()).unwrap();
                Ok(vec![1, 2])
            }
        }

        let (read_pool, queue) = build_single_thread_fair_read_pool();
        let context = kvrpcpb::Context::default();
        let (started_tx, started_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let (finished_tx, finished_rx) = mpsc::channel();
        let result = StartedMerge {
            started: started_tx,
            release: release_rx,
            finished: finished_tx,
        };
        let output = HandlerOutput::mergeable_with_trace(
            coppb::Response::default(),
            Box::new(result),
            &tikv_alloc::mem_trace!(test_batch_merge_started_caller_cancel),
        );
        let finalizer = batch_merge_finalizer_for_test(&read_pool, &context, None);
        let mut finalize = Box::pin(finalizer.finalize(
            output,
            vec![mergeable_batch_output(vec![2])],
            ::tracker::INVALID_TRACKER_TOKEN,
        ));
        let state = block_on(future::poll_fn(|cx| {
            Poll::Ready(finalize.as_mut().poll(cx))
        }));
        assert!(state.is_pending());
        started_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        drop(finalize);
        assert_eq!(queue.snapshot().live_tasks, 1);
        release_tx.send(()).unwrap();
        // merge_batch_task_responses yields after merging the child. The
        // detached task must survive that poll boundary and serialize even
        // though its response receiver has gone away.
        finished_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    }

    #[test]
    fn test_collect_batch_task_outputs_polls_batch_tasks_concurrently() {
        // The top task waits for the first batch task to be polled. Awaiting the
        // top task first would therefore deadlock.
        let (batch_polled_tx, batch_polled_rx) = oneshot::channel::<()>();
        let top = async move {
            batch_polled_rx.await.unwrap();
            HandlerOutput::ready(coppb::Response::default())
        };
        let mut batch_polled_tx = Some(batch_polled_tx);
        let batch_outputs = stream::iter([2, 3]).then(move |task_id| {
            if let Some(tx) = batch_polled_tx.take() {
                tx.send(()).unwrap();
            }
            future::ready(batch_output(task_id))
        });

        let (output, batch_outputs) =
            block_on(collect_batch_task_outputs_concurrently(top, batch_outputs));

        assert!(matches!(&output.state, HandlerOutputState::Ready));
        let task_ids: Vec<_> = batch_outputs
            .into_iter()
            .map(|output| output.response.get_task_id())
            .collect();
        assert_eq!(task_ids, vec![2, 3]);
    }

    #[test]
    fn test_collect_batch_task_outputs_does_not_increase_concurrency() {
        let active = Arc::new(AtomicUsize::new(0));
        let max_active = Arc::new(AtomicUsize::new(0));
        let top = tracked_future(
            HandlerOutput::ready(coppb::Response::default()),
            active.clone(),
            max_active.clone(),
        );
        let batch_tasks = vec![
            (
                2,
                tracked_future(batch_output(2), active.clone(), max_active.clone()),
            ),
            (
                3,
                tracked_future(batch_output(3), active.clone(), max_active.clone()),
            ),
        ];
        let deadline = Deadline::from_now(Duration::from_secs(60));
        let batch_outputs = serial_batch_task_outputs(batch_tasks, deadline);

        let (_, batch_outputs) = block_on(collect_batch_task_outputs_sequentially(
            top,
            batch_outputs,
            deadline,
        ));

        assert_eq!(batch_outputs.len(), 2);
        assert_eq!(max_active.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn test_collect_batch_task_outputs_sequentially_at_deadline() {
        let top = future::ready(HandlerOutput::ready(coppb::Response::default()));
        // The second task never completes, so the deadline passes during it.
        let batch_tasks = vec![
            (2, future::ready(batch_output(2)).boxed()),
            (3, future::pending().boxed()),
            (4, future::ready(batch_output(4)).boxed()),
        ];
        let deadline = Deadline::from_now(Duration::from_millis(50));
        let batch_outputs = serial_batch_task_outputs(batch_tasks, deadline);

        let (output, batch_outputs) = block_on(collect_batch_task_outputs_sequentially(
            top,
            batch_outputs,
            deadline,
        ));

        // The completed task is kept; the running task and the one never
        // started are reported for retry.
        assert!(!unary_response_has_error(&output.response));
        let task_ids: Vec<_> = batch_outputs
            .iter()
            .map(|output| output.response.get_task_id())
            .collect();
        assert_eq!(task_ids, vec![2, 3, 4]);
        assert!(!batch_response_has_error(&batch_outputs[0].response));
        assert_eq!(
            server_is_busy_reason(&batch_outputs[1]),
            "deadline is exceeded"
        );
        assert_eq!(
            server_is_busy_reason(&batch_outputs[2]),
            "deadline is exceeded"
        );
    }

    #[test]
    fn test_serial_batch_task_outputs_after_deadline() {
        let active = Arc::new(AtomicUsize::new(0));
        let max_active = Arc::new(AtomicUsize::new(0));
        let batch_tasks = vec![(
            2,
            tracked_future(batch_output(2), active, max_active.clone()),
        )];

        let batch_outputs: Vec<_> = block_on(
            serial_batch_task_outputs(batch_tasks, Deadline::from_now(Duration::ZERO)).collect(),
        );

        // No task starts once the deadline has passed.
        assert_eq!(max_active.load(Ordering::SeqCst), 0);
        assert_eq!(batch_outputs.len(), 1);
        assert_eq!(
            server_is_busy_reason(&batch_outputs[0]),
            "deadline is exceeded"
        );
    }

    #[test]
    fn test_serial_batch_task_budget() {
        let ms = Duration::from_millis;
        // One of `task_count + 1` shares is held back, in whole milliseconds.
        assert_eq!(serial_batch_task_budget(ms(60_000), 1), ms(30_000));
        assert_eq!(serial_batch_task_budget(ms(60_000), 8), ms(53_334));
        // A short budget is not rounded down to zero, which means no budget.
        assert_eq!(serial_batch_task_budget(ms(1), 8), ms(1));
    }

    #[test]
    fn test_merge_batch_task_responses_merge() {
        // Successful mergeable results are merged into the top result and
        // acknowledged data-less while keeping their own execution details.
        // Serializing the merged result charges its bytes to the top
        // result's trace node until the response drops.
        let mut response = coppb::Response::default();
        response.set_exec_details_v2(exec_details_v2(1));
        let batch_outputs = vec![
            mergeable_batch_output_with_exec_details(vec![3], 100),
            mergeable_batch_output_with_exec_details(vec![2], 10),
        ];

        let trace = tikv_alloc::mem_trace!(test_merge_batch_responses);
        let output = HandlerOutput::mergeable_with_trace(
            response,
            Box::new(ConcatMergeable::new(vec![1])),
            &trace,
        );
        let resp = merge_batch_task_responses_for_test(output, batch_outputs);

        assert_eq!(resp.get_data(), &[1, 2, 3]);
        assert!(!unary_response_has_error(&resp));
        assert_eq!(resp.get_exec_details_v2(), &exec_details_v2(1));
        let batch_resps = resp.get_batch_responses();
        assert_eq!(batch_resps.len(), 2);
        for (batch_resp, value) in batch_resps.iter().zip([100, 10]) {
            assert!(batch_resp.get_data_merged_into_response());
            assert!(batch_resp.get_data().is_empty());
            assert_eq!(batch_resp.get_exec_details_v2(), &exec_details_v2(value));
        }
        // The response guard owns all serialized data until the response drops.
        assert_eq!(trace.sum(), 3);
        drop(resp);
        assert_eq!(trace.sum(), 0);
    }

    #[test]
    fn test_merge_batch_task_responses_top_error_blocks_merge() {
        // A failed top task blocks merging even when every batched task kept a
        // mergeable result. A real top failure is an untracked error response,
        // so the attached child data must be adopted by the child's own trace
        // node to stay accounted until the response drops.
        let mut response = coppb::Response::default();
        response.set_other_error("top failed".to_owned());
        let output = HandlerOutput::ready(response);
        let trace = tikv_alloc::mem_trace!(test_top_error_blocks_merge);
        let child = BatchTaskOutput {
            response: trace.trace_guard(coppb::StoreBatchTaskResponse::default(), 0),
            mergeable_result: Some(Box::new(ConcatMergeable::new(vec![2]))),
        };

        let resp = merge_batch_task_responses_for_test(output, vec![child]);

        assert_eq!(resp.get_other_error(), "top failed");
        assert!(resp.get_data().is_empty());
        let batch_resps = resp.get_batch_responses();
        assert_eq!(batch_resps.len(), 1);
        assert!(!batch_resps[0].get_data_merged_into_response());
        assert_eq!(batch_resps[0].get_data(), &[2]);
        assert_eq!(trace.sum(), 1);
        drop(resp);
        assert_eq!(trace.sum(), 0);
    }

    #[test]
    fn test_merge_batch_task_responses_partial_merge_and_accounting() {
        // A successful child is merged while a failed child stays separate;
        // byte and memory accounting cover both exactly once.
        let token = GLOBAL_TRACKERS.insert(Tracker::new(RequestInfo::new(
            &kvrpcpb::Context::default(),
            RequestType::Unknown,
            0,
        )));
        let mut failed = mergeable_batch_output_with_exec_details(vec![9], 100);
        failed.response.set_other_error("boom".to_owned());
        let trace = tikv_alloc::mem_trace!(test_partial_merge_and_accounting);
        let output = HandlerOutput::mergeable_with_trace(
            coppb::Response::default(),
            Box::new(ConcatMergeable::new(vec![1])),
            &trace,
        );

        let resp = block_on(merge_batch_task_responses(
            output,
            vec![mergeable_batch_output(vec![2]), failed],
        ));
        // Merging records nothing; the caller accounts for the returned response.
        assert_eq!(tracked_response_bytes(token), 0);
        let resp = account_returned_response(
            resp,
            &ResourceTagFactory::new_for_test().new_tag(&kvrpcpb::Context::default()),
            token,
            &None,
        );
        let tracker = GLOBAL_TRACKERS.remove(token).unwrap();

        assert_eq!(resp.get_data(), &[1, 2]);
        let batch_responses = resp.get_batch_responses();
        assert_eq!(batch_responses.len(), 2);
        // The successful child is acknowledged without duplicating merged data.
        assert!(batch_responses[0].get_data_merged_into_response());
        assert!(batch_responses[0].get_data().is_empty());
        // The failed child remains standalone with its error and task details.
        assert!(!batch_responses[1].get_data_merged_into_response());
        assert_eq!(batch_responses[1].get_data(), &[9]);
        assert_eq!(batch_responses[1].get_other_error(), "boom");
        assert_eq!(
            batch_responses[1].get_exec_details_v2(),
            &exec_details_v2(100)
        );
        let batch_data_len: u64 = batch_responses
            .iter()
            .map(|response| response.get_data().len() as u64)
            .sum();
        let response_data_len = resp.get_data().len() as u64 + batch_data_len;
        // Both accounting paths cover every byte retained by the response.
        assert_eq!(
            tracker.metrics.coprocessor_response_bytes,
            response_data_len
        );
        assert_eq!(trace.sum() as u64, response_data_len);
        drop(resp);
        assert_eq!(trace.sum(), 0);
    }

    #[test]
    fn test_merge_batch_task_responses_serialize_errors_confined() {
        // A child serialization failure stays on that child and does not
        // affect successful siblings or the top response.
        let failing_child = BatchTaskOutput {
            response: coppb::StoreBatchTaskResponse::default().into(),
            mergeable_result: Some(Box::new(ConcatMergeable::failing(vec![2]))),
        };
        let resp = merge_batch_task_responses_for_test(
            HandlerOutput::ready(coppb::Response::default()),
            vec![failing_child, mergeable_batch_output(vec![3])],
        );

        assert!(!unary_response_has_error(&resp));
        let batch_responses = resp.get_batch_responses();
        assert_eq!(batch_responses.len(), 2);
        assert!(!batch_responses[0].get_other_error().is_empty());
        assert!(batch_responses[0].get_data().is_empty());
        // A ready top never merges, so the sibling is serialized on its own.
        assert!(!batch_responses[1].get_data_merged_into_response());
        assert_eq!(batch_responses[1].get_data(), &[3]);

        // A top serialization failure can retain batch responses while no
        // child result has been merged into it.
        let trace = tikv_alloc::mem_trace!(test_serialize_errors);
        let output = HandlerOutput::mergeable_with_trace(
            coppb::Response::default(),
            Box::new(ConcatMergeable::failing(vec![1])),
            &trace,
        );
        let resp = merge_batch_task_responses_for_test(
            output,
            vec![BatchTaskOutput {
                response: coppb::StoreBatchTaskResponse::default().into(),
                mergeable_result: None,
            }],
        );

        assert!(!resp.get_other_error().is_empty());
        assert_eq!(resp.get_batch_responses().len(), 1);

        // Once a child has been merged, a top serialization failure must not
        // acknowledge the now-consumed child separately.
        let output = HandlerOutput::mergeable_with_trace(
            coppb::Response::default(),
            Box::new(ConcatMergeable::failing(vec![1])),
            &trace,
        );
        let resp =
            merge_batch_task_responses_for_test(output, vec![mergeable_batch_output(vec![2])]);

        assert!(!resp.get_other_error().is_empty());
        assert!(resp.get_batch_responses().is_empty());
    }
}
