// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.

use std::{marker::PhantomData, sync::Arc, time::Duration};

use engine_traits::{CF_DEFAULT, CF_LOCK, CF_WRITE, KvEngine};
use kvproto::{kvrpcpb::ExtraOp, metapb::Region, raft_cmdpb::CmdType};
use raftstore::{
    coprocessor::{ObserveHandle, ObserveId},
    router::CdcHandle,
    store::{Callback, fsm::ChangeObserver},
};
use tikv::storage::{
    Snapshot, Statistics,
    kv::StatisticsSummary,
    mvcc::{DeltaScanner, ScannerBuilder},
    txn::{TxnEntry, TxnEntryScanner},
};
use tikv_util::{
    box_err,
    memory::{MemoryQuota, OwnedAllocated},
    time::{Instant, Limiter},
    worker::Scheduler,
};
use tokio::sync::{Semaphore, oneshot};
use tracing::instrument;
use tracing_active_tree::frame;
use txn_types::{Key, TimeStamp};

use crate::{
    Task, annotate, debug,
    errors::{ContextualResultExt, Error, Result},
    metrics,
    router::{ApplyEvent, ApplyEvents},
    utils,
};

const MAX_GET_SNAPSHOT_RETRY: usize = 5;
/// The threshold of slowing down initial scanning.
/// While the memory usage reaches this ratio, we will consume the result of
/// initial scanning more frequently.
const SLOW_DOWN_INITIAL_SCAN_RATIO: f64 = 0.7;

struct ScanResult {
    more: bool,
    out_of_memory: bool,
    statistics: Statistics,
}

/// The quota follows a snapshot batch through Endpoint and Collector.
/// Only batches that hit the quota carry a barrier.
pub struct ScanData {
    pub(crate) id: ObserveId,
    pub(crate) events: ApplyEvents,
    pub(crate) quota: OwnedAllocated,
    pub(crate) metrics: metrics::DataMetrics,
    pub(crate) barrier: Option<oneshot::Sender<()>>,
}

/// EventLoader transforms data from the snapshot into ApplyEvent.
pub struct EventLoader<S: Snapshot> {
    scanner: DeltaScanner<S>,
    entry_batch: Vec<TxnEntry>,
}

const ENTRY_BATCH_SIZE: usize = 1024;

impl<S: Snapshot> EventLoader<S> {
    pub fn load_from(
        snapshot: S,
        from_ts: TimeStamp,
        to_ts: TimeStamp,
        region: &Region,
    ) -> Result<Self> {
        let region_id = region.get_id();
        let scanner = ScannerBuilder::new(snapshot, to_ts)
            .range(
                (!region.start_key.is_empty()).then(|| Key::from_encoded_slice(&region.start_key)),
                (!region.end_key.is_empty()).then(|| Key::from_encoded_slice(&region.end_key)),
            )
            .hint_min_ts(Some(from_ts))
            .fill_cache(false)
            .build_delta_scanner(from_ts, ExtraOp::Noop)
            .map_err(|err| Error::Txn(err.into()))
            .context(format_args!(
                "failed to create entry scanner from_ts = {}, to_ts = {}, region = {}",
                from_ts, to_ts, region_id
            ))?;

        Ok(Self {
            scanner,
            entry_batch: Vec::with_capacity(ENTRY_BATCH_SIZE),
        })
    }

    fn scan_result(&mut self, more: bool) -> ScanResult {
        ScanResult {
            more,
            out_of_memory: false,
            statistics: self.scanner.take_statistics(),
        }
    }

    fn out_of_memory(&mut self) -> ScanResult {
        ScanResult {
            more: true,
            out_of_memory: true,
            statistics: self.scanner.take_statistics(),
        }
    }

    /// Scan a batch of events from the snapshot, and save them into the
    /// internal buffer.
    fn fill_entries(&mut self, memory_quota: &mut OwnedAllocated) -> Result<ScanResult> {
        assert!(
            self.entry_batch.is_empty(),
            "EventLoader: the entry batch isn't empty when filling entries, which is error-prone, please call `emit_entries_to` first. (len = {})",
            self.entry_batch.len()
        );
        let batch = &mut self.entry_batch;
        while batch.len() < batch.capacity() {
            match self.scanner.next_entry()? {
                Some(entry) => {
                    let size = entry.size();
                    batch.push(entry);
                    if memory_quota.alloc(size).is_err()
                        || memory_quota.source().used_ratio() > SLOW_DOWN_INITIAL_SCAN_RATIO
                    {
                        return Ok(self.out_of_memory());
                    }
                }
                None => return Ok(self.scan_result(false)),
            }
        }
        Ok(self.scan_result(true))
    }

    /// Include prewrite locks even when the value is inlined in the lock.
    fn emit_entries_to(&mut self, result: &mut ApplyEvents) {
        for entry in self.entry_batch.drain(..) {
            match entry {
                TxnEntry::Prewrite {
                    default: (key, value),
                    lock: (lock_at, lock_value),
                    ..
                } => {
                    if !key.is_empty() {
                        result.push(ApplyEvent {
                            key,
                            value,
                            cf: CF_DEFAULT,
                            cmd_type: CmdType::Put,
                        });
                    }
                    result.push(ApplyEvent {
                        key: lock_at,
                        value: lock_value,
                        cf: CF_LOCK,
                        cmd_type: CmdType::Put,
                    });
                }
                TxnEntry::Commit { default, write, .. } => {
                    result.push(ApplyEvent {
                        key: write.0,
                        value: write.1,
                        cf: CF_WRITE,
                        cmd_type: CmdType::Put,
                    });
                    if !default.0.is_empty() {
                        result.push(ApplyEvent {
                            key: default.0,
                            value: default.1,
                            cf: CF_DEFAULT,
                            cmd_type: CmdType::Put,
                        });
                    }
                }
            }
        }
    }
}

/// The context for loading incremental data between range.
/// Like [`cdc::Initializer`].
/// Note: maybe we can merge those two structures?
#[derive(Clone)]
pub struct InitialDataLoader<E: KvEngine, H> {
    scheduler: Scheduler<Task>,
    pub(crate) quota: Arc<MemoryQuota>,
    pub(crate) limit: Limiter,
    // If there are too many concurrent initial scanning, the limit of disk speed or pending memory
    // quota will probably be triggered. Then the whole scanning will be pretty slow. And when
    // we are holding a iterator for a long time, the memtable may not be able to be flushed.
    // Using this to restrict the possibility of that.
    concurrency_limit: Arc<Semaphore>,

    cdc_handle: H,

    _engine: PhantomData<E>,
}

impl<E, H> InitialDataLoader<E, H>
where
    E: KvEngine,
    H: CdcHandle<E> + Sync,
{
    pub fn new(
        scheduler: Scheduler<Task>,
        quota: Arc<MemoryQuota>,
        limiter: Limiter,
        cdc_handle: H,
        concurrency_limit: Arc<Semaphore>,
    ) -> Self {
        Self {
            scheduler,
            _engine: PhantomData,
            quota,
            cdc_handle,
            concurrency_limit,
            limit: limiter,
        }
    }

    #[instrument(skip_all)]
    pub async fn capture_change(
        &self,
        region: &Region,
        cmd: ChangeObserver,
    ) -> Result<impl Snapshot> {
        let (callback, fut) =
            tikv_util::future::paired_future_callback::<std::result::Result<_, Error>>();

        self.cdc_handle
            .capture_change(
                region.get_id(),
                region.get_region_epoch().clone(),
                cmd,
                Callback::read(Box::new(|snapshot| {
                    if snapshot.response.get_header().has_error() {
                        callback(Err(Error::RaftRequest(
                            snapshot.response.get_header().get_error().clone(),
                        )));
                        return;
                    }
                    if let Some(snap) = snapshot.snapshot {
                        callback(Ok(snap));
                        return;
                    }
                    callback(Err(Error::Other(box_err!(
                        "PROBABLY BUG: the response contains neither error nor snapshot"
                    ))))
                })),
            )
            .context(format_args!(
                "failed to register the observer to region {}",
                region.get_id()
            ))?;

        let snap = fut
            .await
            .map_err(|err| {
                annotate!(
                    err,
                    "message 'CaptureChange' dropped for region {}",
                    region.id
                )
            })
            .flatten()
            .context(format_args!(
                "failed to get initial snapshot: failed to get the snapshot (region_id = {})",
                region.get_id(),
            ))?;
        // Note: maybe warp the snapshot via `RegionSnapshot`?
        Ok(snap)
    }

    #[instrument(skip_all)]
    pub async fn observe_over_with_retry(
        &self,
        region: &Region,
        handle: &ObserveHandle,
    ) -> Result<impl Snapshot> {
        let mut last_err = None;
        for _ in 0..MAX_GET_SNAPSHOT_RETRY {
            if !handle.is_observing() {
                return Err(Error::ObserveCanceled(
                    region.id,
                    region.get_region_epoch().clone(),
                ));
            }
            let c = ChangeObserver::from_pitr(region.id, handle.clone());
            let r = self.capture_change(region, c).await;
            match r {
                Ok(s) => {
                    return Ok(s);
                }
                Err(e) => {
                    let can_retry = match e.without_context() {
                        Error::RaftRequest(pbe) => {
                            !(pbe.has_epoch_not_match()
                                || pbe.has_not_leader()
                                || pbe.get_message().contains("stale observe id")
                                || pbe.has_region_not_found())
                        }
                        Error::RaftStore(raftstore::Error::RegionNotFound(_))
                        | Error::RaftStore(raftstore::Error::NotLeader(..)) => false,
                        _ => true,
                    };
                    e.report(format_args!(
                        "during getting initial snapshot for region {:?}; can retry = {}",
                        region, can_retry
                    ));
                    last_err = match last_err {
                        None => Some(e),
                        Some(err) => Some(Error::Contextual {
                            context: format!("and error {}", err),
                            inner_error: Box::new(e),
                        }),
                    };

                    if !can_retry {
                        break;
                    }
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    continue;
                }
            }
        }
        Err(last_err.expect("BUG: max retry time exceed but no error"))
    }

    #[instrument(skip_all)]
    async fn scan_and_async_send(
        &self,
        region: &Region,
        handle: &ObserveHandle,
        mut event_loader: EventLoader<impl Snapshot>,
    ) -> Result<Statistics> {
        let mut stats = StatisticsSummary::default();
        let start = Instant::now();
        loop {
            fail::fail_point!("scan_and_async_send", |msg| Err(Error::Other(box_err!(
                "{:?}", msg
            ))));
            if !handle.is_observing() {
                return Err(Error::ObserveCanceled(
                    region.id,
                    region.get_region_epoch().clone(),
                ));
            }
            let mut events = ApplyEvents::with_capacity(1024, region.id);
            // Note: the call of `fill_entries` is the only step which would read the disk.
            //       we only need to record the disk throughput of this.
            let mut allocated = OwnedAllocated::new(Arc::clone(&self.quota));
            let (res, disk_read) =
                utils::with_record_read_throughput(|| event_loader.fill_entries(&mut allocated));
            let res = res?;
            event_loader.emit_entries_to(&mut events);
            stats.add_statistics(&res.statistics);
            let region_id = region.get_id();
            let event_size = events.size();
            self.limit.consume(disk_read as _).await;
            // The observation may have stopped during disk IO or rate limiting.
            if !handle.is_observing() {
                return Err(Error::ObserveCanceled(
                    region.id,
                    region.get_region_epoch().clone(),
                ));
            }
            debug!("sending scan events to endpoint"; "size" => %event_size, "region" => %region_id);
            metrics::INCREMENTAL_SCAN_SIZE.observe(event_size as f64);
            metrics::INCREMENTAL_SCAN_DISK_READ.inc_by(disk_read as f64);
            let metrics = metrics::DataMetrics::new(event_size, None);
            fail::fail_point!("scan_and_async_send::about_to_consume");
            let (barrier, written) = res.out_of_memory.then(oneshot::channel).unzip();
            self.scheduler.schedule(Task::ScanData(ScanData {
                id: handle.id,
                events,
                quota: allocated,
                metrics,
                barrier,
            }))?;
            if !res.more {
                metrics::INITIAL_SCAN_DURATION.observe(start.saturating_elapsed_secs());
                return Ok(stats.stat);
            }
            if let Some(written) = written {
                // Even a lock-only batch must wait for earlier writes.
                let _ = written.await;
            }
        }
    }

    #[instrument(skip_all)]
    pub async fn do_initial_scan(
        &self,
        region: &Region,
        // We are using this handle for checking whether the initial scan is stale.
        handle: ObserveHandle,
        start_ts: TimeStamp,
        snap: impl Snapshot,
    ) -> Result<Statistics> {
        let _permit = frame!(self.concurrency_limit.acquire())
            .await
            .expect("BUG: semaphore closed");

        // It is ok to sink more data than needed. So scan to +inf TS for convenance.
        let event_loader = EventLoader::load_from(snap, start_ts, TimeStamp::max(), region)?;
        // ScanDone uses the same Endpoint scheduler as every ScanData batch.
        self.scan_and_async_send(region, &handle, event_loader)
            .await
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use futures::executor::block_on;
    use kvproto::metapb::*;
    use tikv::storage::{TestEngineBuilder, txn::tests::*};
    use tikv_kv::SnapContext;
    use tikv_util::memory::{MemoryQuota, OwnedAllocated};
    use txn_types::TimeStamp;

    use super::EventLoader;
    use crate::{router::ApplyEvents, utils::with_record_read_throughput};

    #[test]
    fn test_disk_read() {
        let mut engine = TestEngineBuilder::new().build_without_cache().unwrap();
        for i in 0..100 {
            let owned_key = format!("{:06}", i);
            let key = owned_key.as_bytes();
            let owned_value = [i as u8; 512];
            let value = owned_value.as_slice();
            must_prewrite_put(&mut engine, key, value, key, i * 2);
            must_commit(&mut engine, key, i * 2, i * 2 + 1);
        }
        // let compact the memtable to disk so we can see the disk read.
        engine.get_rocksdb().as_inner().compact_range(None, None);

        let mut r = Region::new();
        r.set_id(42);
        r.set_start_key(b"".to_vec());
        r.set_end_key(b"".to_vec());

        let snap = block_on(async { tikv_kv::snapshot(&mut engine, SnapContext::default()).await })
            .unwrap();
        let quota_inf = Arc::new(MemoryQuota::new(usize::MAX));
        let mut loader =
            EventLoader::load_from(snap, TimeStamp::zero(), TimeStamp::max(), &r).unwrap();

        let (r, data_load) = with_record_read_throughput(|| {
            loader.fill_entries(&mut OwnedAllocated::new(quota_inf))
        });
        r.unwrap();
        let mut events = ApplyEvents::with_capacity(1024, 42);
        loader.emit_entries_to(&mut events);
        assert_ne!(events.len(), 0);
        assert_ne!(data_load, 0);
    }
}
