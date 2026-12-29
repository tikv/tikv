// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    cell::RefCell,
    collections::{HashMap, HashSet},
    future::poll_fn,
    pin::Pin,
    sync::Arc,
    task::ready,
    time::Duration,
};

use futures::{Sink, SinkExt};
use grpcio::WriteFlags;
use kvproto::{
    errorpb::{Error as PbError, *},
    logbackuppb::{FlushEvent, SubscribeFlushEventResponse},
    metapb::Region,
};
use pd_client::PdClient;
use tikv_util::{box_err, defer, thread_name_prefix::BACKUP_STREAM_THREAD, warn};
use tokio::sync::{
    mpsc::{self, Receiver, Sender, error::TrySendError},
    oneshot,
};
use tracing::instrument;
use txn_types::TimeStamp;

use crate::{collector::FlushResult, errors::Error, metrics, subscription_track::ResolveResult};

#[derive(Debug)]
pub enum RegionSet {
    /// The universal set.
    Universal,
    /// A subset.
    Regions(HashSet<(u64, u64)>),
}

#[allow(dead_code)]
#[derive(Debug)]
enum SampleCheckpoint {
    NotFound {
        region_id: u64,
        region_epoch_version: u64,
    },
    EpochNotMatch {
        region_id: u64,
        region_epoch_version: u64,
    },
}

impl SampleCheckpoint {
    fn from_checkpoint_result(checkpoint: &GetCheckpointResult) -> Option<Self> {
        match checkpoint {
            GetCheckpointResult::EpochNotMatch { region, .. } => Some(Self::EpochNotMatch {
                region_id: region.id,
                region_epoch_version: region.get_region_epoch().get_version(),
            }),
            GetCheckpointResult::NotFound { id, .. } => Some(Self::NotFound {
                region_id: id.region_id,
                region_epoch_version: id.region_epoch_version,
            }),
            _ => None,
        }
    }
}

pub type RegionCheckpoints = HashMap<u64, LastFlushTsOfRegion>;

/// A manager for maintaining the last flush ts.
/// This information is provided for the `advancer` in checkpoint V3,
/// which involved a central node (typically TiDB) for collecting all regions'
/// checkpoint then advancing the global checkpoint.
#[derive(Default)]
pub struct CheckpointManager {
    checkpoint_ts: RegionCheckpoints,
}

impl std::fmt::Debug for CheckpointManager {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CheckpointManager")
            .field("checkpoints", &self.checkpoint_ts)
            .finish()
    }
}

pub type Subscription = grpcio::ServerStreamingSink<SubscribeFlushEventResponse>;
type FlushReply = (Sender<FlushResult>, FlushResult);

pub(crate) struct Notification {
    events: Arc<[FlushEvent]>,
    done: Option<oneshot::Sender<()>>,
}

impl Notification {
    fn complete(self) {
        if let Some(done) = self.done {
            let _ = done.send(());
        }
    }
}

/// One RPC owns its sink. Only the Collector sends notifications to this queue.
pub(crate) struct Subscriber<S> {
    sink: S,
    input: Receiver<Notification>,
}

impl<S: Sink<(SubscribeFlushEventResponse, WriteFlags), Error = grpcio::Error> + Unpin>
    Subscriber<S>
{
    pub(crate) fn new(sink: S) -> (Sender<Notification>, Self) {
        let (tx, input) = mpsc::channel(1024);
        (tx, Self { sink, input })
    }

    pub(crate) async fn run(mut self, snapshot: Arc<[FlushEvent]>) {
        metrics::ACTIVE_SUBSCRIPTION_NUMBER.inc();
        defer! { metrics::ACTIVE_SUBSCRIPTION_NUMBER.dec() }
        if let Err(err) = self.main_loop(snapshot).await {
            self.input.close();
            Error::from(err).report("sending subscription");
            // FlushNow skips disconnected peers. A later publication may
            // already be queued when the preceding send detects disconnect.
            while let Some(notification) = self.input.recv().await {
                notification.complete();
            }
        }
    }

    async fn main_loop(&mut self, snapshot: Arc<[FlushEvent]>) -> grpcio::Result<()> {
        self.emit_events(&snapshot).await?;
        drop(snapshot);
        while let Some(notification) = self.next_notification().await? {
            let result = self.emit_events(&notification.events).await;
            // FlushNow waits for the local send attempt, even if the peer disconnected.
            notification.complete();
            result?;
        }
        Ok(())
    }

    async fn next_notification(&mut self) -> grpcio::Result<Option<Notification>> {
        poll_fn(|cx| {
            // grpcio polls the RPC close future in poll_ready. Register its
            // waker even while idle so disconnects need no subsequent flush.
            ready!(Pin::new(&mut self.sink).poll_ready(cx))?;
            self.input.poll_recv(cx).map(Ok)
        })
        .await
    }

    #[instrument(skip_all, fields(length = events.len()))]
    async fn emit_events(&mut self, events: &[FlushEvent]) -> grpcio::Result<()> {
        if events.is_empty() {
            return Ok(());
        }
        for es in events.chunks(1024) {
            let mut resp = SubscribeFlushEventResponse::new();
            resp.set_events(es.to_vec().into());
            self.sink.feed((resp, WriteFlags::default())).await?;
        }
        self.sink.flush().await
    }
}

/// Enqueue in the Collector turn that published the checkpoints. Only the RPC
/// reply waits for completion, so a stalled sink cannot stall the Collector.
pub(crate) fn notify_subscribers<'a>(
    subscribers: impl IntoIterator<Item = &'a Sender<Notification>>,
    events: Arc<[FlushEvent]>,
    reply: Option<FlushReply>,
) {
    let mut completions = Vec::new();
    let mut full = false;
    for tx in subscribers {
        let (done, completion) = reply.as_ref().map(|_| oneshot::channel()).unzip();
        match tx.try_send(Notification {
            events: events.clone(),
            done,
        }) {
            Ok(()) => completions.extend(completion),
            // The Collector may still be waiting to reap this Subscriber.
            Err(TrySendError::Closed(_)) => {}
            Err(TrySendError::Full(_)) => {
                full = true;
                warn!("failed to queue checkpoint events"; "length" => events.len());
            }
        }
    }
    let Some((sender, mut result)) = reply else {
        return;
    };
    if full {
        result.error.get_or_insert_with(|| {
            Box::new(Error::Other(box_err!("failed to queue flush notification")))
        });
    }
    if completions.is_empty() {
        let _ = sender.try_send(result);
        return;
    }
    tokio::spawn(async move {
        for done in completions {
            if done.await.is_err() {
                // The Collector or subscriber exited before attempting this notification.
                result.error.get_or_insert_with(|| {
                    Box::new(Error::Other(box_err!("flush notification canceled")))
                });
            }
        }
        let _ = sender.try_send(result);
    });
}

#[derive(Debug)]
pub enum GetCheckpointResult {
    Ok {
        region: Region,
        checkpoint: TimeStamp,
    },
    NotFound {
        id: RegionIdWithVersion,
        err: PbError,
    },
    EpochNotMatch {
        region: Region,
        err: PbError,
    },
}

impl GetCheckpointResult {
    /// create an "ok" variant with region.
    pub fn ok(region: Region, checkpoint: TimeStamp) -> Self {
        Self::Ok { region, checkpoint }
    }

    fn not_found(id: RegionIdWithVersion) -> Self {
        Self::NotFound {
            id,
            err: not_leader(id.region_id),
        }
    }

    /// create a epoch not match variant with region
    fn epoch_not_match(provided: RegionIdWithVersion, real: &Region) -> Self {
        Self::EpochNotMatch {
            region: real.clone(),
            err: epoch_not_match(
                provided.region_id,
                provided.region_epoch_version,
                real.get_region_epoch().get_version(),
            ),
        }
    }
}

impl CheckpointManager {
    pub(crate) fn get(&self, regions: &RegionSet) -> Vec<GetCheckpointResult> {
        match regions {
            RegionSet::Universal => self
                .checkpoint_ts
                .values()
                .map(|c| GetCheckpointResult::ok(c.region.clone(), c.checkpoint))
                .collect(),
            RegionSet::Regions(rs) => {
                const SAMPLE_COUNT: usize = 3;
                let mut samples = Vec::with_capacity(SAMPLE_COUNT);
                let checkpoints = rs
                    .iter()
                    .map(|(id, version)| {
                        let checkpoint =
                            self.get_from_region(RegionIdWithVersion::new(*id, *version));
                        if samples.len() < SAMPLE_COUNT {
                            if let Some(sample) =
                                SampleCheckpoint::from_checkpoint_result(&checkpoint)
                            {
                                samples.push(sample);
                            }
                        }
                        checkpoint
                    })
                    .collect::<Vec<_>>();
                if !samples.is_empty() {
                    warn!("log backup get region checkpoints has failed regions";
                        "requested" => rs.len(),
                        "checkpoint_count" => self.checkpoint_count(),
                        "samples" => ?samples,
                    );
                }
                checkpoints
            }
        }
    }

    pub(crate) fn merge_resolved(checkpoints: &mut RegionCheckpoints, results: Vec<ResolveResult>) {
        for res in results {
            Self::update_ts(checkpoints, res.region, res.checkpoint);
        }
    }

    pub(crate) fn publish(&mut self, checkpoints: RegionCheckpoints) {
        self.checkpoint_ts = checkpoints;
    }

    pub(crate) fn events(&self) -> Arc<[FlushEvent]> {
        self.checkpoint_ts
            .values()
            .map(|v| FlushEvent {
                start_key: v.region.start_key.clone(),
                end_key: v.region.end_key.clone(),
                checkpoint: v.checkpoint.into_inner(),
                ..Default::default()
            })
            .collect()
    }

    /// update a region checkpoint in need.
    #[cfg(test)]
    fn update_region_checkpoint(&mut self, region: &Region, checkpoint: TimeStamp) {
        Self::update_ts(&mut self.checkpoint_ts, region.clone(), checkpoint)
    }

    fn update_ts(
        container: &mut HashMap<u64, LastFlushTsOfRegion>,
        region: Region,
        checkpoint: TimeStamp,
    ) {
        let e = container.entry(region.get_id());
        let ver = region.get_region_epoch().get_version();
        // A hacky way to allow the two closures move out the region.
        // It is safe given the two closures would only be called once.
        let r = RefCell::new(Some(region));
        e.and_modify(|old_cp| {
            let old_ver = old_cp.region.get_region_epoch().get_version();
            let checkpoint_is_newer = old_cp.checkpoint < checkpoint;
            // Shouldn't log when checkpoint is the same or it can be really verbose when
            // checkpoint stuck due to pending txn...
            if !checkpoint_is_newer && old_cp.checkpoint != checkpoint {
                warn!("received older checkpoint, maybe region merge.";
                    "region_id" => old_cp.region.get_id(),
                    "old_ver" => old_ver,
                    "new_ver" => ver,
                    "old_checkpoint" => old_cp.checkpoint.into_inner(),
                    "new_checkpoint" => checkpoint.into_inner()
                );
            }
            if old_ver < ver || (old_ver == ver && checkpoint_is_newer) {
                *old_cp = LastFlushTsOfRegion {
                    checkpoint,
                    region: r.borrow_mut().take().expect(
                        "unreachable: `and_modify` and `or_insert_with` called at the same time.",
                    ),
                };
            }
        })
        .or_insert_with(|| LastFlushTsOfRegion {
            checkpoint,
            region: r
                .borrow_mut()
                .take()
                .expect("unreachable: `and_modify` and `or_insert_with` called at the same time."),
        });
    }

    /// get checkpoint from a region.
    pub fn get_from_region(&self, region: RegionIdWithVersion) -> GetCheckpointResult {
        let checkpoint = self.checkpoint_ts.get(&region.region_id);
        if checkpoint.is_none() {
            return GetCheckpointResult::not_found(region);
        }
        let checkpoint = checkpoint.unwrap();
        if checkpoint.region.get_region_epoch().get_version() != region.region_epoch_version {
            return GetCheckpointResult::epoch_not_match(region, &checkpoint.region);
        }
        GetCheckpointResult::ok(checkpoint.region.clone(), checkpoint.checkpoint)
    }

    pub fn checkpoint_count(&self) -> usize {
        self.checkpoint_ts.len()
    }
}

fn not_leader(r: u64) -> PbError {
    let mut err = PbError::new();
    let mut nl = NotLeader::new();
    nl.set_region_id(r);
    err.set_not_leader(nl);
    err.set_message(
        format!("the region {} isn't in the region_manager of log backup, maybe not leader or not flushed yet.", r));
    err
}

fn epoch_not_match(id: u64, sent: u64, real: u64) -> PbError {
    let mut err = PbError::new();
    let en = EpochNotMatch::new();
    err.set_epoch_not_match(en);
    err.set_message(format!(
        "the region {} has recorded version {}, but you sent {}",
        id, real, sent,
    ));
    err
}

#[derive(Debug, PartialEq, Hash, Clone, Copy)]
/// A simple region id, but versioned.
pub struct RegionIdWithVersion {
    pub region_id: u64,
    pub region_epoch_version: u64,
}

impl RegionIdWithVersion {
    pub fn new(id: u64, version: u64) -> Self {
        Self {
            region_id: id,
            region_epoch_version: version,
        }
    }
}

#[derive(Debug, Clone)]
pub struct LastFlushTsOfRegion {
    pub region: Region,
    pub checkpoint: TimeStamp,
}

fn flush_safe_point_service_id(task: &str, store_id: u64) -> String {
    format!("{}-{}-{}", BACKUP_STREAM_THREAD, task, store_id)
}

pub(crate) async fn remove_flush_safe_point(pd_cli: &impl PdClient, store_id: u64, task: &str) {
    if let Err(err) = pd_cli
        .update_service_safe_point(
            flush_safe_point_service_id(task, store_id),
            TimeStamp::zero(),
            Duration::new(0, 0),
        )
        .await
        .map_err(Error::from)
    {
        err.report(format!(
            "failed to remove flush safe point for task {}",
            task
        ));
    }
}

pub(crate) async fn update_flush_safe_point(
    pd_cli: &impl PdClient,
    store_id: u64,
    task: &str,
    checkpoint: u64,
) {
    if let Err(err) = pd_cli
        .update_service_safe_point(
            flush_safe_point_service_id(task, store_id),
            TimeStamp::new(checkpoint.saturating_sub(1)),
            // Keep the same grace period as a fatal error in case TiKV exits
            // before it can register the pause guard.
            Duration::from_secs(2 * 60 * 60),
        )
        .await
    {
        Error::from(err).report("failed to update service safe point!");
    }
    metrics::STORE_CHECKPOINT_TS
        .with_label_values(&[task])
        .set(checkpoint as _);
}

#[cfg(test)]
pub mod tests {
    use futures::{Sink, sink};
    use grpcio::{RpcStatus, RpcStatusCode, WriteFlags};
    use kvproto::{logbackuppb::SubscribeFlushEventResponse, metapb::*};
    use tokio::sync::{mpsc, oneshot};
    use txn_types::TimeStamp;

    use super::RegionIdWithVersion;
    use crate::{
        GetCheckpointResult,
        subscription_track::{CheckpointType, ResolveResult},
    };

    fn region(id: u64, version: u64, conf_version: u64) -> Region {
        let mut r = Region::new();
        let mut e = RegionEpoch::new();
        e.set_version(version);
        e.set_conf_ver(conf_version);
        r.set_id(id);
        r.set_region_epoch(e);
        r
    }

    fn mock_sink(
        mut gate: Option<oneshot::Receiver<()>>,
    ) -> (
        impl Sink<(SubscribeFlushEventResponse, WriteFlags), Error = grpcio::Error> + Unpin,
        mpsc::UnboundedReceiver<SubscribeFlushEventResponse>,
    ) {
        let (tx, rx) = mpsc::unbounded_channel();
        let sink = sink::unfold((), move |_, (resp, _)| {
            tx.send(resp).unwrap();
            let gate = gate.take();
            async move {
                if let Some(gate) = gate {
                    gate.await.map_err(|_| {
                        grpcio::Error::RpcFailure(RpcStatus::new(RpcStatusCode::CANCELLED))
                    })?;
                }
                Ok(())
            }
        });
        (Box::pin(sink), rx)
    }

    fn flush_reply() -> (super::FlushReply, mpsc::Receiver<super::FlushResult>) {
        let (tx, rx) = mpsc::channel(1);
        (
            (
                tx,
                super::FlushResult {
                    task: "test".into(),
                    error: None,
                },
            ),
            rx,
        )
    }

    #[tokio::test]
    async fn test_flush_completion_waits_for_subscriber_without_blocking_collector() {
        let mut mgr = super::CheckpointManager::default();
        mgr.update_region_checkpoint(&region(1, 1, 1), 42.into());
        let (release, gate) = oneshot::channel();
        let (slow, mut slow_rx) = mock_sink(Some(gate));
        let (fast, mut fast_rx) = mock_sink(None);
        let (a, slow) = super::Subscriber::new(slow);
        let (b, fast) = super::Subscriber::new(fast);
        let slow = tokio::spawn(slow.run(mgr.events()));
        let fast = tokio::spawn(fast.run(mgr.events()));
        assert_eq!(slow_rx.recv().await.unwrap().events[0].checkpoint, 42);
        mgr.update_region_checkpoint(&region(1, 1, 1), 64.into());
        let (reply, mut rx) = flush_reply();
        super::notify_subscribers([&a, &b], mgr.events(), Some(reply));
        // The slow subscriber is still sending its initial snapshot.
        assert_eq!(fast_rx.recv().await.unwrap().events[0].checkpoint, 42);
        assert_eq!(fast_rx.recv().await.unwrap().events[0].checkpoint, 64);
        assert!(matches!(
            rx.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
        release.send(()).unwrap();
        assert!(rx.recv().await.unwrap().error.is_none());
        assert_eq!(slow_rx.try_recv().unwrap().events[0].checkpoint, 64);
        drop((a, b));
        slow.await.unwrap();
        fast.await.unwrap();
    }

    #[tokio::test]
    async fn cancel_blocked_subscriber_releases_flush_waiter() {
        let mut mgr = super::CheckpointManager::default();
        let (release, gate) = oneshot::channel();
        let (sink, mut received) = mock_sink(Some(gate));
        let (tx, sub) = super::Subscriber::new(sink);
        let mut tasks = tokio::task::JoinSet::new();
        tasks.spawn(sub.run(mgr.events()));
        mgr.update_region_checkpoint(&region(1, 1, 1), 42.into());
        let (reply, mut rx) = flush_reply();
        super::notify_subscribers([&tx], mgr.events(), Some(reply));
        received.recv().await.unwrap();
        // Collector teardown must cancel an in-flight send without waiting
        // for the peer or reporting a completed notification.
        drop(tasks);
        assert!(rx.recv().await.unwrap().error.is_some());
        assert!(release.is_closed());
    }

    #[tokio::test]
    async fn full_subscriber_queue_reports_flush_error() {
        let mut mgr = super::CheckpointManager::default();
        mgr.update_region_checkpoint(&region(1, 1, 1), 42.into());
        let (tx, _rx) = mpsc::channel(1);
        super::notify_subscribers([&tx], mgr.events(), None);
        let (reply, mut rx) = flush_reply();
        super::notify_subscribers([&tx], mgr.events(), Some(reply));
        assert!(rx.recv().await.unwrap().error.is_some());
    }

    #[tokio::test]
    async fn test_rpc_failure() {
        let mut mgr = super::CheckpointManager::default();
        let (fail, gate) = oneshot::channel();
        let (sink, mut received) = mock_sink(Some(gate));
        let (tx, sub) = super::Subscriber::new(sink);
        let worker = tokio::spawn(sub.run(mgr.events()));
        mgr.update_region_checkpoint(&region(1, 1, 1), 42.into());
        let (reply, mut rx) = flush_reply();
        super::notify_subscribers([&tx], mgr.events(), Some(reply));
        received.recv().await.unwrap();
        // A second publication can be queued while the first one is still
        // sending. The disconnected peer must be skipped for both replies.
        let (next_reply, mut next_rx) = flush_reply();
        super::notify_subscribers([&tx], mgr.events(), Some(next_reply));
        drop(fail);
        worker.await.unwrap();
        assert!(tx.is_closed());
        assert!(rx.recv().await.unwrap().error.is_none());
        assert!(next_rx.recv().await.unwrap().error.is_none());
    }

    fn resolve(id: u64, version: u64, ts: u64) -> ResolveResult {
        ResolveResult {
            region: region(id, version, 8),
            checkpoint: TimeStamp::new(ts),
            checkpoint_type: CheckpointType::MinTs,
        }
    }

    #[test]
    fn test_flush() {
        let mut mgr = super::CheckpointManager::default();
        let mut frozen = Default::default();
        super::CheckpointManager::merge_resolved(
            &mut frozen,
            vec![
                resolve(1, 32, 8),
                resolve(2, 34, 15),
                resolve(2, 35, 16),
                resolve(2, 35, 14),
            ],
        );
        let r = mgr.get_from_region(RegionIdWithVersion::new(1, 32));
        assert!(matches!(r, GetCheckpointResult::NotFound { .. }));

        mgr.publish(frozen);
        let r = mgr.get_from_region(RegionIdWithVersion::new(1, 32));
        assert!(
            matches!(r, GetCheckpointResult::Ok { checkpoint , .. } if checkpoint.into_inner() == 8)
        );
        let r = mgr.get_from_region(RegionIdWithVersion::new(2, 35));
        assert!(
            matches!(r, GetCheckpointResult::Ok { checkpoint , .. } if checkpoint.into_inner() == 16)
        );
        mgr.publish(Default::default());
        let r = mgr.get_from_region(RegionIdWithVersion::new(1, 32));
        assert!(matches!(r, GetCheckpointResult::NotFound { .. }));
    }

    #[test]
    fn test_mgr() {
        let mut mgr = super::CheckpointManager::default();
        mgr.update_region_checkpoint(&region(1, 32, 8), TimeStamp::new(8));
        mgr.update_region_checkpoint(&region(2, 34, 8), TimeStamp::new(15));
        let r = mgr.get_from_region(RegionIdWithVersion::new(1, 32));
        assert!(
            matches!(r, GetCheckpointResult::Ok{checkpoint, ..} if checkpoint.into_inner() == 8)
        );
        let r = mgr.get_from_region(RegionIdWithVersion::new(2, 33));
        assert!(matches!(r, GetCheckpointResult::EpochNotMatch { .. }));
        let r = mgr.get_from_region(RegionIdWithVersion::new(3, 44));
        assert!(matches!(r, GetCheckpointResult::NotFound { .. }));

        mgr.update_region_checkpoint(&region(1, 30, 8), TimeStamp::new(16));
        let r = mgr.get_from_region(RegionIdWithVersion::new(1, 32));
        assert!(
            matches!(r, GetCheckpointResult::Ok{checkpoint, ..} if checkpoint.into_inner() == 8)
        );

        mgr.update_region_checkpoint(&region(1, 30, 8), TimeStamp::new(16));
        let r = mgr.get_from_region(RegionIdWithVersion::new(1, 32));
        assert!(
            matches!(r, GetCheckpointResult::Ok{checkpoint, ..} if checkpoint.into_inner() == 8)
        );
        mgr.update_region_checkpoint(&region(1, 32, 8), TimeStamp::new(16));
        let r = mgr.get_from_region(RegionIdWithVersion::new(1, 32));
        assert!(
            matches!(r, GetCheckpointResult::Ok{checkpoint, ..} if checkpoint.into_inner() == 16)
        );
        mgr.update_region_checkpoint(&region(1, 33, 8), TimeStamp::new(24));
        let r = mgr.get_from_region(RegionIdWithVersion::new(1, 33));
        assert!(
            matches!(r, GetCheckpointResult::Ok{checkpoint, ..} if checkpoint.into_inner() == 24)
        );
    }
}
