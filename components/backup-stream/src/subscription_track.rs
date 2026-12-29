// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::{HashMap, hash_map::Entry},
    sync::Arc,
};

use kvproto::metapb::Region;
use raftstore::coprocessor::{ObserveHandle, ObserveId};
use resolved_ts::{Resolver, TsSource, TxnLocks};
use tikv::storage::txn::txn_status_cache::TxnStatusCache;
use tikv_util::{
    info,
    memory::{MemoryQuota, MemoryQuotaExceeded},
};
use txn_types::TimeStamp;

use crate::{debug, metrics::TRACK_REGION, utils};

/// All subscription state transitions run on the endpoint worker.
#[derive(Default, Debug)]
pub struct SubscriptionTracer(HashMap<u64, SubscribeState>);

/// The state of the subscription state machine:
/// Initial state is `ABSENT`, the subscription isn't in the tracer.
/// Once it becomes the leader, it would be in `PENDING` state, where we would
/// prepare the information needed for doing initial scanning.
/// When we are able to start execute initial scanning, it would be in `RUNNING`
/// state, where it starts to handle events.
/// You may notice there are also some state transforms in the
/// [`TwoPhaseResolver`] struct, states there are sub-states of the `RUNNING`
/// stage here.
pub enum SubscribeState {
    Pending(Region, ObserveHandle),
    Running(ActiveSubscription),
}

impl SubscribeState {
    fn pending_for(&self, id: ObserveId) -> bool {
        matches!(self, SubscribeState::Pending(_, current) if current.id == id)
    }
}

impl std::fmt::Debug for SubscribeState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Pending(arg0, _) => f
                .debug_tuple("Pending")
                .field(&utils::debug_region(arg0))
                .finish(),
            Self::Running(arg0) => f.debug_tuple("Running").field(arg0).finish(),
        }
    }
}

pub struct ActiveSubscription {
    pub meta: Region,
    pub(crate) handle: ObserveHandle,
    pub(crate) resolver: TwoPhaseResolver,
}

impl std::fmt::Debug for ActiveSubscription {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("RegionSubscription")
            .field(&self.meta.get_id())
            .field(&self.handle)
            .finish()
    }
}

impl Drop for ActiveSubscription {
    fn drop(&mut self) {
        self.handle.stop_observing();
        TRACK_REGION.dec();
    }
}

impl ActiveSubscription {
    #[cfg(test)]
    pub fn is_observing(&self) -> bool {
        self.handle.is_observing()
    }

    pub fn resolver(&mut self) -> &mut TwoPhaseResolver {
        &mut self.resolver
    }
}

#[derive(PartialEq, Eq, Clone)]
pub enum CheckpointType {
    MinTs,
    StartTsOfInitialScan,
    StartTsOfTxn(Option<(TimeStamp, TxnLocks)>),
}

impl std::fmt::Debug for CheckpointType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::MinTs => write!(f, "MinTs"),
            Self::StartTsOfInitialScan => write!(f, "StartTsOfInitialScan"),
            Self::StartTsOfTxn(arg0) => f
                .debug_tuple("StartTsOfTxn")
                .field(&format_args!("{:?}", arg0))
                .finish(),
        }
    }
}

#[derive(Clone)]
pub struct ResolveResult {
    pub region: Region,
    pub checkpoint: TimeStamp,
    pub checkpoint_type: CheckpointType,
}

impl std::fmt::Debug for ResolveResult {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ResolveResult")
            .field("region", &self.region.get_id())
            .field("checkpoint", &self.checkpoint)
            .field("checkpoint_type", &self.checkpoint_type)
            .finish()
    }
}

impl ResolveResult {
    fn resolve(sub: &mut ActiveSubscription, min_ts: TimeStamp) -> Self {
        let ts = sub.resolver.resolve(min_ts);
        let ty = if ts == min_ts {
            CheckpointType::MinTs
        } else if sub.resolver.in_phase_one() {
            CheckpointType::StartTsOfInitialScan
        } else {
            CheckpointType::StartTsOfTxn(sub.resolver.sample_far_lock())
        };
        Self {
            region: sub.meta.clone(),
            checkpoint: ts,
            checkpoint_type: ty,
        }
    }
}

impl Drop for SubscriptionTracer {
    fn drop(&mut self) {
        self.clear();
    }
}

impl SubscriptionTracer {
    /// clear the current `SubscriptionTracer`.
    pub fn clear(&mut self) {
        for (_, state) in self.0.drain() {
            // Cancel queued and in-flight preparation before the task is replaced.
            if let SubscribeState::Pending(_, handle) = state {
                handle.stop_observing();
            }
        }
    }

    pub fn is_ready(&self) -> bool {
        self.0
            .values()
            .all(|s| matches!(s, SubscribeState::Running(sub) if !sub.resolver.in_phase_one()))
    }

    /// Reserve a Region while Endpoint prepares its start timestamp. Stop,
    /// refresh and unload invalidate the reservation before a delayed Start
    /// or RetryObserve can take effect.
    pub fn add_pending_region(&mut self, region: &Region, handle: &ObserveHandle) -> bool {
        let Entry::Vacant(entry) = self.0.entry(region.id) else {
            return false;
        };
        entry.insert(SubscribeState::Pending(region.clone(), handle.clone()));
        true
    }

    pub fn is_pending(&self, region_id: u64, id: ObserveId) -> bool {
        self.0.get(&region_id).is_some_and(|s| s.pending_for(id))
    }

    pub fn take_pending(&mut self, region_id: u64, id: ObserveId) -> Option<Region> {
        if !self.is_pending(region_id, id) {
            return None;
        }
        let SubscribeState::Pending(region, handle) = self.0.remove(&region_id)? else {
            unreachable!()
        };
        handle.stop_observing();
        Some(region)
    }

    pub fn activate_region(
        &mut self,
        region: &Region,
        id: ObserveId,
        start_ts: TimeStamp,
        txn_status_cache: Arc<TxnStatusCache>,
    ) -> Option<ObserveHandle> {
        let state = self.0.get_mut(&region.id)?;
        let SubscribeState::Pending(_, handle) = state else {
            return None;
        };
        if handle.id != id {
            return None;
        }
        let handle = handle.clone();
        info!("start listen stream from store"; "observer" => ?handle, utils::slog_region(region));
        TRACK_REGION.inc();
        *state = SubscribeState::Running(ActiveSubscription {
            meta: region.clone(),
            handle: handle.clone(),
            resolver: TwoPhaseResolver::new(region.id, Some(start_ts), txn_status_cache),
        });
        Some(handle)
    }

    #[cfg(test)]
    pub fn register_region(
        &mut self,
        region: &Region,
        handle: ObserveHandle,
        start_ts: Option<TimeStamp>,
    ) {
        assert!(self.add_pending_region(region, &handle));
        self.activate_region(
            region,
            handle.id,
            start_ts.unwrap_or_default(),
            Arc::new(TxnStatusCache::new_for_test()),
        )
        .unwrap();
        if start_ts.is_none() {
            self.get_subscription_of(region.id)
                .unwrap()
                .resolver
                .phase_one_done();
        }
    }

    pub fn current_regions(&self) -> Vec<(u64, ObserveId)> {
        self.0
            .iter()
            .filter_map(|(&id, state)| match state {
                SubscribeState::Running(sub) => Some((id, sub.handle.id)),
                SubscribeState::Pending(..) => None,
            })
            .collect()
    }

    /// A Region can be re-observed during the asynchronous leadership check.
    pub fn resolve_with(
        &mut self,
        min_ts: TimeStamp,
        regions: Vec<(u64, ObserveId)>,
    ) -> Vec<ResolveResult> {
        regions
            .into_iter()
            .filter_map(|(region_id, id)| {
                let sub = self.get_subscription_of(region_id)?;
                (sub.handle.id == id).then(|| ResolveResult::resolve(sub, min_ts))
            })
            .collect()
    }

    pub fn set_pending_if(&mut self, region_id: u64, id: ObserveId) -> bool {
        let Some(state) = self.0.get_mut(&region_id) else {
            return false;
        };
        let SubscribeState::Running(sub) = state else {
            return false;
        };
        if sub.handle.id != id {
            return false;
        }
        info!("Inactivating subscription."; "observer" => ?sub, "region_id"=> %region_id);
        *state = SubscribeState::Pending(sub.meta.clone(), sub.handle.clone());
        true
    }

    /// try to mark a region no longer be tracked by this observer.
    /// returns whether success (it failed if the region hasn't been observed
    /// when calling this.)
    pub fn deregister_region_if(
        &mut self,
        region: &Region,
        if_cond: impl FnOnce(&ActiveSubscription, &Region) -> bool,
    ) -> bool {
        let region_id = region.get_id();
        let remove_result = self.0.entry(region_id);
        match remove_result {
            Entry::Vacant(_) => false,
            Entry::Occupied(mut o) => match o.get_mut() {
                SubscribeState::Pending(r, handle) => {
                    handle.stop_observing();
                    info!("remove pending subscription"; "region_id"=> %region_id, utils::slog_region(r));

                    o.remove();
                    true
                }
                SubscribeState::Running(s) => {
                    if if_cond(s, region) {
                        info!("stop listen stream from store"; "observer" => ?s, "region_id"=> %region_id);

                        o.remove();
                        return true;
                    }
                    false
                }
            },
        }
    }

    /// try update the subscription status by the new region info.
    ///
    /// # return
    ///
    /// Whether the status can be updated internally without
    /// deregister-and-register.
    pub fn try_update_region(&mut self, new_region: &Region) -> bool {
        let subscription = match self.get_subscription_of(new_region.get_id()) {
            Some(sub) => sub,
            None => {
                debug!("backup stream observer refreshing pending / absent subscription."; utils::slog_region(new_region));
                return false;
            }
        };

        let old_epoch = subscription.meta.get_region_epoch();
        let new_epoch = new_region.get_region_epoch();
        if old_epoch.version == new_epoch.version {
            subscription.meta = new_region.clone();
            return true;
        }

        false
    }

    /// check whether the region_id should be observed by this observer.
    #[cfg(test)]
    pub fn is_observing(&self, region_id: u64) -> bool {
        matches!(self.0.get(&region_id), Some(SubscribeState::Running(s)) if s.is_observing())
    }

    pub fn get_subscription_of(&mut self, region_id: u64) -> Option<&mut ActiveSubscription> {
        match self.0.get_mut(&region_id)? {
            SubscribeState::Running(s) => Some(s),
            SubscribeState::Pending(..) => None,
        }
    }
}

/// Endpoint applies snapshot locks directly and buffers concurrent apply
/// changes. An unlock can reach Endpoint before its snapshot lock.
pub struct TwoPhaseResolver {
    resolver: Box<Resolver>,
    future_locks: Vec<FutureLock>,
    /// Keep resolution at the scan start until all snapshot batches arrive.
    stable_ts: Option<TimeStamp>,
}

enum FutureLock {
    Lock(Vec<u8>, TimeStamp, u64 /* generation */),
    Unlock(Vec<u8>),
}

impl std::fmt::Debug for FutureLock {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Lock(arg0, arg1, generation) => f
                .debug_tuple("Lock")
                .field(&format_args!("{}", utils::redact(arg0)))
                .field(arg1)
                .field(generation)
                .finish(),
            Self::Unlock(arg0) => f
                .debug_tuple("Unlock")
                .field(&format_args!("{}", utils::redact(arg0)))
                .finish(),
        }
    }
}

impl TwoPhaseResolver {
    /// try to get one of the key of the oldest lock in the resolver.
    pub fn sample_far_lock(&self) -> Option<(TimeStamp, TxnLocks)> {
        self.resolver
            .locks()
            .first_key_value()
            .map(|(ts, txn_locks)| (*ts, txn_locks.clone()))
    }

    pub fn in_phase_one(&self) -> bool {
        self.stable_ts.is_some()
    }

    pub fn track_phase_one_lock(
        &mut self,
        start_ts: TimeStamp,
        key: Vec<u8>,
        generation: u64,
    ) -> Result<(), MemoryQuotaExceeded> {
        debug_assert!(self.in_phase_one());
        self.resolver.track_lock(start_ts, key, None, generation)?;
        Ok(())
    }

    pub fn track_lock(
        &mut self,
        start_ts: TimeStamp,
        key: Vec<u8>,
        generation: u64,
    ) -> Result<(), MemoryQuotaExceeded> {
        if self.in_phase_one() {
            self.future_locks
                .push(FutureLock::Lock(key, start_ts, generation));
            return Ok(());
        }
        self.resolver.track_lock(start_ts, key, None, generation)?;
        Ok(())
    }

    pub fn untrack_lock(&mut self, key: &[u8]) {
        if self.in_phase_one() {
            self.future_locks.push(FutureLock::Unlock(key.to_owned()));
            return;
        }
        self.resolver.untrack_lock(key, None)
    }

    fn handle_future_lock(&mut self, lock: FutureLock) {
        match lock {
            FutureLock::Lock(key, ts, generation) => {
                // TODO: handle memory quota exceed, for now, quota is set to usize::MAX.
                self.resolver.track_lock(ts, key, None, generation).unwrap();
            }
            FutureLock::Unlock(key) => self.resolver.untrack_lock(&key, None),
        }
    }

    pub fn resolve(&mut self, min_ts: TimeStamp) -> TimeStamp {
        if let Some(stable_ts) = self.stable_ts {
            return min_ts.min(stable_ts);
        }

        self.resolver.resolve(min_ts, None, TsSource::BackupStream)
    }

    pub fn resolved_ts(&self) -> TimeStamp {
        if let Some(stable_ts) = self.stable_ts {
            return stable_ts;
        }

        self.resolver.resolved_ts()
    }

    pub fn new(
        region_id: u64,
        stable_ts: Option<TimeStamp>,
        txn_status_cache: Arc<TxnStatusCache>,
    ) -> Self {
        // TODO: limit the memory usage of the resolver.
        let memory_quota = Arc::new(MemoryQuota::new(usize::MAX));
        Self {
            resolver: Box::new(Resolver::new(region_id, memory_quota, txn_status_cache)),
            future_locks: Default::default(),
            stable_ts,
        }
    }

    pub fn phase_one_done(&mut self) {
        for lock in std::mem::take(&mut self.future_locks).into_iter() {
            self.handle_future_lock(lock);
        }
        let ts = self.stable_ts.take().expect("scan completed twice");
        self.resolver.resolve(ts, None, TsSource::BackupStream);
    }
}

impl std::fmt::Debug for TwoPhaseResolver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TwoPhaseResolver")
            .field("resolved_ts", &self.resolved_ts())
            .field("in_phase_one", &self.in_phase_one())
            .finish()
    }
}

#[cfg(test)]
mod test {
    use std::sync::Arc;

    use kvproto::metapb::{Region, RegionEpoch};
    use raftstore::coprocessor::ObserveHandle;
    use resolved_ts::TxnLocks;
    use tikv::storage::txn::txn_status_cache::TxnStatusCache;
    use txn_types::TimeStamp;

    use super::{SubscriptionTracer, TwoPhaseResolver};

    #[test]
    fn test_two_phase_resolver() {
        let key = b"somewhere_over_the_rainbow";
        let ts = TimeStamp::new;
        let mut r =
            TwoPhaseResolver::new(42, Some(ts(42)), Arc::new(TxnStatusCache::new_for_test()));
        // The live unlock arrives before the lock in the snapshot.
        r.untrack_lock(&key[..]);
        r.track_phase_one_lock(ts(48), key.to_vec(), 0).unwrap();
        assert_eq!(r.resolve(ts(50)), ts(42));

        // Even new lock tracked...
        r.track_lock(ts(52), key.to_vec(), 0).unwrap();
        r.untrack_lock(&key[..]);
        assert_eq!(r.resolve(ts(53)), ts(42));

        // Replay the live changes after all snapshot locks.
        r.phase_one_done();
        assert_eq!(r.resolve(ts(54)), ts(54));

        // It should be able to track incremental locks.
        r.track_lock(ts(55), key.to_vec(), 0).unwrap();
        assert_eq!(r.resolve(ts(56)), ts(55));
        r.untrack_lock(&key[..]);
        assert_eq!(r.resolve(ts(57)), ts(57));
    }

    fn region(id: u64, version: u64, conf_version: u64) -> Region {
        let mut r = Region::new();
        let mut e = RegionEpoch::new();
        e.set_version(version);
        e.set_conf_ver(conf_version);
        r.set_id(id);
        r.set_region_epoch(e);
        r
    }

    #[test]
    fn test_delay_remove() {
        let mut subs = SubscriptionTracer::default();
        let handle = ObserveHandle::new();
        subs.register_region(&region(1, 1, 1), handle, Some(TimeStamp::new(42)));
        assert!(subs.get_subscription_of(1).is_some());
        assert!(subs.is_observing(1));
        subs.deregister_region_if(&region(1, 1, 1), |_, _| true);
        assert!(!subs.is_observing(1));
    }

    #[test]
    fn stale_leadership_check_after_resubscribe() {
        let mut subs = SubscriptionTracer::default();
        let region = region(1, 1, 1);
        subs.register_region(&region, ObserveHandle::new(), None);
        let checked = subs.current_regions();
        subs.deregister_region_if(&region, |_, _| true);
        subs.register_region(&region, ObserveHandle::new(), None);
        assert!(subs.resolve_with(TimeStamp::new(42), checked).is_empty());
    }

    #[test]
    fn test_cal_checkpoint() {
        let mut subs = SubscriptionTracer::default();
        subs.register_region(
            &region(1, 1, 1),
            ObserveHandle::new(),
            Some(TimeStamp::new(42)),
        );
        subs.register_region(&region(2, 2, 1), ObserveHandle::new(), None);
        subs.register_region(
            &region(3, 4, 1),
            ObserveHandle::new(),
            Some(TimeStamp::new(88)),
        );
        subs.get_subscription_of(3)
            .unwrap()
            .resolver
            .phase_one_done();
        subs.register_region(
            &region(4, 8, 1),
            ObserveHandle::new(),
            Some(TimeStamp::new(92)),
        );
        let region4_sub = subs.get_subscription_of(4).unwrap();
        region4_sub.resolver.phase_one_done();
        region4_sub
            .resolver
            .track_lock(TimeStamp::new(128), b"Alpi".to_vec(), 0)
            .unwrap();
        subs.register_region(&region(5, 8, 1), ObserveHandle::new(), None);
        subs.deregister_region_if(&region(5, 8, 1), |_, _| true);

        let mut rs = subs
            .resolve_with(TimeStamp::new(1000), subs.current_regions())
            .into_iter()
            .map(|r| (r.region, r.checkpoint, r.checkpoint_type))
            .collect::<Vec<_>>();
        rs.sort_by_key(|k| k.0.get_id());
        use crate::subscription_track::CheckpointType::*;
        assert_eq!(
            rs,
            vec![
                (region(1, 1, 1), 42.into(), StartTsOfInitialScan),
                (region(2, 2, 1), 1000.into(), MinTs),
                (region(3, 4, 1), 1000.into(), MinTs),
                (
                    region(4, 8, 1),
                    128.into(),
                    StartTsOfTxn(Some((
                        TimeStamp::new(128),
                        TxnLocks {
                            lock_count: 1,
                            sample_lock: Some(Arc::from(b"Alpi".as_slice())),
                        }
                    )))
                ),
            ]
        );
    }
}
