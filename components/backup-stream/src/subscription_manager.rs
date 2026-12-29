// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.

use std::{sync::Arc, time::Duration};

use engine_traits::KvEngine;
use kvproto::metapb::Region;
use raftstore::{
    coprocessor::{ObserveHandle, ObserveId},
    router::CdcHandle,
};
use tikv::storage::txn::txn_status_cache::TxnStatusCache;
use tikv_util::{info, warn, worker::Scheduler};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender};
use txn_types::TimeStamp;

use crate::{
    Task,
    endpoint::{BackupStreamResolver, ObserveOp, ResolveRegionsCallback},
    metrics,
    subscription_track::{CheckpointType, ResolveResult, SubscriptionTracer},
    try_send,
};

/// A scan and its resolver always start at the same timestamp.
pub(crate) struct ScanCmd {
    pub region: Region,
    pub handle: ObserveHandle,
    pub start_ts: TimeStamp,
}

/// The response of requesting resolve the new checkpoint of regions.
#[derive(Clone)]
pub struct ResolvedRegions {
    items: Vec<ResolveResult>,
    checkpoint: TimeStamp,
}

impl ResolvedRegions {
    /// Compose the calculated global checkpoint and region checkpoints.
    /// Note: Maybe we can compute the global checkpoint internal and getting
    /// the interface clear. However we must take the `min_ts` or we cannot
    /// provide valid global checkpoint if there isn't any region checkpoint.
    pub const fn new(checkpoint: TimeStamp, checkpoints: Vec<ResolveResult>) -> Self {
        Self {
            items: checkpoints,
            checkpoint,
        }
    }

    /// take the resolve result from this struct.
    pub fn take_resolve_result(&mut self) -> Vec<ResolveResult> {
        std::mem::take(&mut self.items)
    }

    /// Get the resolve results.
    pub fn resolve_results(&self) -> &[ResolveResult] {
        &self.items
    }

    /// get the global checkpoint.
    pub fn global_checkpoint(&self) -> TimeStamp {
        self.checkpoint
    }
}

/// The background worker owns the reusable leadership resolver. It only sees
/// the observation IDs that were active when the check was requested.
pub(crate) struct LeadershipCheck {
    pub min_ts: TimeStamp,
    pub regions: Vec<(u64, ObserveId)>,
    pub callback: ResolveRegionsCallback,
}

pub(crate) async fn check_leadership<E: KvEngine, RT: CdcHandle<E> + 'static>(
    mut resolver: BackupStreamResolver<RT, E>,
    mut requests: UnboundedReceiver<LeadershipCheck>,
    scheduler: Scheduler<Task>,
    advance_ts_interval: Duration,
) {
    while let Some(mut check) = requests.recv().await {
        fail::fail_point!("subscription_manager_resolve_regions");
        let ids = check.regions.iter().map(|(id, _)| *id).collect();
        let leaders = resolver
            .resolve(ids, check.min_ts, Some(advance_ts_interval))
            .await;
        let leaders = leaders
            .into_iter()
            .collect::<std::collections::HashSet<_>>();
        check.regions.retain(|(id, _)| {
            let leader = leaders.contains(id);
            if !leader {
                metrics::MISC_EVENTS.skip_resolve_non_leader.inc();
            }
            leader
        });
        if !try_send!(
            scheduler,
            Task::ModifyObserve(ObserveOp::LeadershipChecked {
                regions: check.regions,
                min_ts: check.min_ts,
                callback: check.callback
            })
        ) {
            return;
        }
    }
}

/// Region state is mutated synchronously on the Endpoint worker.
pub(crate) struct RegionSubscriptionManager {
    pub(crate) subs: SubscriptionTracer,
    leadership: UnboundedSender<LeadershipCheck>,
}

impl RegionSubscriptionManager {
    pub(crate) fn new(leadership: UnboundedSender<LeadershipCheck>) -> Self {
        Self {
            subs: Default::default(),
            leadership,
        }
    }

    pub(crate) fn start_observe(
        &mut self,
        region: Region,
        id: ObserveId,
        start_ts: TimeStamp,
        txn_status_cache: Arc<TxnStatusCache>,
    ) -> Option<ScanCmd> {
        let handle = self
            .subs
            .activate_region(&region, id, start_ts, txn_status_cache)?;
        Some(ScanCmd {
            region,
            handle,
            start_ts,
        })
    }

    pub(crate) fn finish_scan(&mut self, region_id: u64, id: ObserveId) -> bool {
        let Some(sub) = self.subs.get_subscription_of(region_id) else {
            return false;
        };
        if sub.handle.id != id {
            return false;
        }
        sub.resolver.phase_one_done();
        true
    }

    pub(crate) fn resolve_regions(&self, min_ts: TimeStamp, callback: ResolveRegionsCallback) {
        let regions = self.subs.current_regions();
        if self
            .leadership
            .send(LeadershipCheck {
                min_ts,
                regions,
                callback,
            })
            .is_err()
        {
            warn!("backup stream leadership worker stopped");
        }
    }

    pub(crate) fn leadership_checked(
        &mut self,
        regions: Vec<(u64, ObserveId)>,
        min_ts: TimeStamp,
        callback: ResolveRegionsCallback,
    ) {
        let cps = self.subs.resolve_with(min_ts, regions);
        let min_region = cps.iter().min_by_key(|rs| rs.checkpoint);
        // If there isn't any region observed, the `min_ts` can be used as resolved ts
        // safely.
        let rts = min_region.map(|rs| rs.checkpoint).unwrap_or(min_ts);
        if let Some(mr) = min_region.as_ref() {
            metrics::STORE_SMALLEST_CHECKPOINT_REGION_ID.set(mr.region.id as _);
            metrics::STORE_SMALLEST_CHECKPOINT_TS.set(rts.into_inner() as _);
        }
        if min_region
            .map(|mr| mr.checkpoint_type != CheckpointType::MinTs)
            .unwrap_or(false)
        {
            info!("getting non-trivial checkpoint"; "defined_by_region" => ?min_region);
        }
        callback(ResolvedRegions::new(rts, cps));
    }
}
