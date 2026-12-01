// Copyright 2019 TiKV Project Authors. Licensed under Apache-2.0.

mod client;
mod config;
pub mod deadlock;
mod metrics;
pub mod waiter_manager;

use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    thread::JoinHandle,
};

use engine_traits::KvEngine;
use kvproto::metapb::RegionEpoch;
use pd_client::PdClient;
use raftstore::coprocessor::CoprocessorHost;
use security::SecurityManager;
use tikv_util::{
    config::ReadableDuration,
    thread_name_prefix::{DEADLOCK_DETECTOR_THREAD, WAITER_MANAGER_THREAD},
    worker::FutureWorker,
};
use txn_types::TimeStamp;

pub use self::{
    config::{Config, LockManagerConfigManager},
    deadlock::{Scheduler as DetectorScheduler, Service as DeadlockService},
    waiter_manager::Scheduler as WaiterMgrScheduler,
};
use self::{
    deadlock::Detector,
    waiter_manager::{Waiter, WaiterManager},
};
use crate::{
    server::{
        Error, Result, lock_manager::deadlock::RoleChangeNotifier, resolve::StoreAddrResolver,
    },
    storage::{
        DynamicConfigs as StorageDynamicConfigs,
        lock_manager::{
            CancellationCallback, DiagnosticContext, KeyLockWaitInfo,
            LockManager as LockManagerTrait, LockWaitToken, UpdateWaitForEvent, WaitTimeout,
        },
    },
};

/// `LockManager` has two components working in two threads:
///   * One is the `WaiterManager` which manages transactions waiting for locks.
///   * The other one is the `Detector` which detects deadlocks between
///     transactions.
pub struct LockManager {
    waiter_mgr_worker: Option<FutureWorker<waiter_manager::Task>>,
    detector_worker: Option<FutureWorker<deadlock::Task>>,

    waiter_mgr_scheduler: WaiterMgrScheduler,
    detector_scheduler: DetectorScheduler,

    waiter_count: Arc<AtomicUsize>,

    token_allocator: Arc<AtomicU64>,

    pipelined: Arc<AtomicBool>,

    in_memory: Arc<AtomicBool>,

    wake_up_delay_duration_ms: Arc<AtomicU64>,

    wait_for_lock_timeout_ms: Arc<AtomicU64>,
    wait_for_lock_timeout: ReadableDuration,

    in_memory_peer_size_limit: Arc<AtomicU64>,
    in_memory_instance_size_limit: Arc<AtomicU64>,
}

impl Clone for LockManager {
    fn clone(&self) -> Self {
        Self {
            waiter_mgr_worker: None,
            detector_worker: None,
            waiter_mgr_scheduler: self.waiter_mgr_scheduler.clone(),
            detector_scheduler: self.detector_scheduler.clone(),
            waiter_count: self.waiter_count.clone(),
            token_allocator: self.token_allocator.clone(),
            pipelined: self.pipelined.clone(),
            in_memory: self.in_memory.clone(),
            wake_up_delay_duration_ms: self.wake_up_delay_duration_ms.clone(),
            wait_for_lock_timeout_ms: self.wait_for_lock_timeout_ms.clone(),
            wait_for_lock_timeout: self.wait_for_lock_timeout,
            in_memory_peer_size_limit: self.in_memory_peer_size_limit.clone(),
            in_memory_instance_size_limit: self.in_memory_instance_size_limit.clone(),
        }
    }
}

impl LockManager {
    pub fn new(cfg: &Config) -> Self {
        let waiter_mgr_worker = FutureWorker::new(WAITER_MANAGER_THREAD);
        let detector_worker = FutureWorker::new(DEADLOCK_DETECTOR_THREAD);

        Self {
            waiter_mgr_scheduler: WaiterMgrScheduler::new(waiter_mgr_worker.scheduler()),
            waiter_mgr_worker: Some(waiter_mgr_worker),
            detector_scheduler: DetectorScheduler::new(detector_worker.scheduler()),
            detector_worker: Some(detector_worker),
            waiter_count: Arc::new(AtomicUsize::new(0)),
            token_allocator: Arc::new(AtomicU64::new(0)),
            pipelined: Arc::new(AtomicBool::new(cfg.pipelined)),
            in_memory: Arc::new(AtomicBool::new(cfg.in_memory)),
            wake_up_delay_duration_ms: Arc::new(AtomicU64::new(
                cfg.wake_up_delay_duration.as_millis(),
            )),
            wait_for_lock_timeout_ms: Arc::new(AtomicU64::new(
                cfg.wait_for_lock_timeout.as_millis(),
            )),
            wait_for_lock_timeout: cfg.wait_for_lock_timeout,
            in_memory_peer_size_limit: Arc::new(AtomicU64::new(cfg.in_memory_peer_size_limit.0)),
            in_memory_instance_size_limit: Arc::new(AtomicU64::new(
                cfg.in_memory_instance_size_limit.0,
            )),
        }
    }

    /// Starts `WaiterManager` and `Detector`.
    pub fn start<S, P>(
        &mut self,
        store_id: u64,
        pd_client: Arc<P>,
        resolver: S,
        security_mgr: Arc<SecurityManager>,
        cfg: &Config,
    ) -> Result<()>
    where
        S: StoreAddrResolver + 'static,
        P: PdClient + 'static,
    {
        self.start_waiter_manager(cfg)?;
        self.start_deadlock_detector(store_id, pd_client, resolver, security_mgr, cfg)?;
        Ok(())
    }

    /// Stops `WaiterManager` and `Detector`.
    pub fn stop(&mut self) {
        self.stop_waiter_manager();
        self.stop_deadlock_detector();
    }

    fn start_waiter_manager(&mut self, cfg: &Config) -> Result<()> {
        let waiter_mgr_runner = WaiterManager::new(
            Arc::clone(&self.waiter_count),
            self.detector_scheduler.clone(),
            cfg,
        );
        self.waiter_mgr_worker
            .as_mut()
            .expect("worker should be some")
            .start(waiter_mgr_runner)?;
        Ok(())
    }

    fn stop_waiter_manager(&mut self) {
        if let Some(Err(e)) = self
            .waiter_mgr_worker
            .take()
            .and_then(|mut w| w.stop())
            .map(JoinHandle::join)
        {
            info!(
                "ignore failure when stopping waiter manager worker";
                "err" => ?e
            );
        }
    }

    fn start_deadlock_detector<S, P>(
        &mut self,
        store_id: u64,
        pd_client: Arc<P>,
        resolver: S,
        security_mgr: Arc<SecurityManager>,
        cfg: &Config,
    ) -> Result<()>
    where
        S: StoreAddrResolver + 'static,
        P: PdClient + 'static,
    {
        let detector_runner = Detector::new(
            store_id,
            pd_client,
            resolver,
            security_mgr,
            self.waiter_mgr_scheduler.clone(),
            cfg,
        );
        self.detector_worker
            .as_mut()
            .expect("worker should be some")
            .start(detector_runner)?;
        Ok(())
    }

    fn stop_deadlock_detector(&mut self) {
        if let Some(Err(e)) = self
            .detector_worker
            .take()
            .and_then(|mut w| w.stop())
            .map(JoinHandle::join)
        {
            info!(
                "ignore failure when stopping deadlock detector worker";
                "err" => ?e
            );
        }
    }

    /// Creates a `RoleChangeNotifier` of the deadlock detector worker and
    /// registers it to the `CoprocessorHost` to observe the role change
    /// events of the leader region.
    pub fn register_detector_role_change_observer(
        &self,
        host: &mut CoprocessorHost<impl KvEngine>,
    ) {
        let role_change_notifier = RoleChangeNotifier::new(self.detector_scheduler.clone());
        role_change_notifier.register(host);
    }

    /// Creates a `DeadlockService` to handle deadlock detect requests from
    /// other nodes.
    pub fn deadlock_service(&self) -> DeadlockService {
        DeadlockService::new(
            self.waiter_mgr_scheduler.clone(),
            self.detector_scheduler.clone(),
        )
    }

    pub fn config_manager(&self) -> LockManagerConfigManager {
        LockManagerConfigManager::new(
            self.waiter_mgr_scheduler.clone(),
            self.detector_scheduler.clone(),
            self.pipelined.clone(),
            self.in_memory.clone(),
            self.wake_up_delay_duration_ms.clone(),
            self.wait_for_lock_timeout_ms.clone(),
            self.wait_for_lock_timeout,
            self.in_memory_peer_size_limit.clone(),
            self.in_memory_instance_size_limit.clone(),
        )
    }

    pub fn get_storage_dynamic_configs(&self) -> StorageDynamicConfigs {
        StorageDynamicConfigs {
            pipelined_pessimistic_lock: self.pipelined.clone(),
            in_memory_pessimistic_lock: self.in_memory.clone(),
            wake_up_delay_duration_ms: self.wake_up_delay_duration_ms.clone(),
            in_memory_peer_size_limit: self.in_memory_peer_size_limit.clone(),
            in_memory_instance_size_limit: self.in_memory_instance_size_limit.clone(),
        }
    }
}

impl LockManagerTrait for LockManager {
    fn allocate_token(&self) -> LockWaitToken {
        LockWaitToken(Some(self.token_allocator.fetch_add(1, Ordering::Relaxed)))
    }

    fn wait_for(
        &self,
        token: LockWaitToken,
        region_id: u64,
        region_epoch: RegionEpoch,
        term: u64,
        start_ts: TimeStamp,
        wait_info: KeyLockWaitInfo,
        is_first_lock: bool,
        timeout: Option<WaitTimeout>,
        cancel_callback: CancellationCallback,
        diag_ctx: DiagnosticContext,
    ) {
        let timeout = match timeout {
            Some(t) => t,
            None => {
                Waiter::cancel_no_timeout(wait_info, cancel_callback);
                return;
            }
        };

        // Increase `waiter_count` here to prevent there is an on-the-fly WaitFor msg
        // but the waiter_mgr haven't processed it, subsequent WakeUp msgs may be lost.
        self.waiter_count.fetch_add(1, Ordering::SeqCst);

        // Initial Detect is emitted by `WaiterManager::handle_wait_for` under
        // its edge refcount table so all Detect / CleanUpWaitFor mutations are
        // strictly ordered and deduplicated in one place.
        self.waiter_mgr_scheduler.wait_for(
            token,
            region_id,
            region_epoch,
            term,
            start_ts,
            wait_info,
            timeout,
            cancel_callback,
            diag_ctx,
            is_first_lock,
        );
    }

    fn update_wait_for(&self, updated_items: Vec<UpdateWaitForEvent>) {
        self.waiter_mgr_scheduler.update_wait_for(updated_items);
    }

    fn remove_lock_wait(&self, token: LockWaitToken) {
        if self.has_waiter() {
            self.waiter_mgr_scheduler.remove_lock_wait(token);
        }
    }

    fn has_waiter(&self) -> bool {
        self.waiter_count.load(Ordering::SeqCst) > 0
    }

    fn dump_wait_for_entries(&self, cb: waiter_manager::Callback) {
        self.waiter_mgr_scheduler.dump_wait_table(cb);
    }

    fn wait_for_lock_timeout_ms(&self) -> Option<u64> {
        Some(self.wait_for_lock_timeout_ms.load(Ordering::Relaxed))
    }
}

#[cfg(test)]
mod tests {
    use std::{
        pin::Pin,
        task::{Context, Poll},
        thread,
        time::Duration,
    };

    use engine_test::kv::KvTestEngine;
    use futures::executor::block_on;
    use kvproto::metapb::{Peer, Region};
    use raft::StateRole;
    use raftstore::coprocessor::RegionChangeEvent;
    use security::SecurityConfig;
    use tikv_util::config::{ReadableDuration, ReadableSize};
    use tracker::{INVALID_TRACKER_TOKEN, TrackerToken};
    use txn_types::Key;

    use self::{deadlock::tests::*, metrics::*, waiter_manager::tests::*};
    use super::*;
    use crate::{
        server::resolve::MockStoreAddrResolver,
        storage::lock_manager::{KeyLockWaitInfo, LockDigest, UpdateWaitForEvent},
    };

    fn start_lock_manager() -> LockManager {
        let mut coprocessor_host = CoprocessorHost::<KvTestEngine>::default();

        let cfg = Config {
            wait_for_lock_timeout: ReadableDuration::millis(3000),
            wake_up_delay_duration: ReadableDuration::millis(100),
            pipelined: false,
            in_memory: false,
            in_memory_peer_size_limit: ReadableSize::kb(512),
            in_memory_instance_size_limit: ReadableSize::mb(100),
        };
        let mut lock_mgr = LockManager::new(&cfg);

        lock_mgr.register_detector_role_change_observer(&mut coprocessor_host);
        lock_mgr
            .start(
                1,
                Arc::new(MockPdClient {}),
                MockStoreAddrResolver::default(),
                Arc::new(SecurityManager::new(&SecurityConfig::default()).unwrap()),
                &cfg,
            )
            .unwrap();

        // Make sure the deadlock detector is the leader.
        let mut leader_region = Region::default();
        leader_region.set_start_key(b"".to_vec());
        leader_region.set_end_key(b"foo".to_vec());
        leader_region.set_peers(vec![Peer::default()].into());
        coprocessor_host.on_region_changed(
            &leader_region,
            RegionChangeEvent::Create,
            StateRole::Leader,
        );
        thread::sleep(Duration::from_millis(100));

        lock_mgr
    }

    fn diag_ctx(key: &[u8], resource_group_tag: &[u8], tracker: TrackerToken) -> DiagnosticContext {
        DiagnosticContext {
            key: key.to_owned(),
            resource_group_tag: resource_group_tag.to_owned(),
            requested_lock_mode: Default::default(),
            tracker,
        }
    }

    #[test]
    fn test_single_lock_manager() {
        let lock_mgr = start_lock_manager();

        // Timeout
        assert!(!lock_mgr.has_waiter());
        let (waiter, lock_info, f) = new_test_waiter(10.into(), 20.into(), 20);
        lock_mgr.wait_for(
            lock_mgr.allocate_token(),
            1,
            RegionEpoch::default(),
            1,
            waiter.start_ts,
            waiter.wait_info,
            true,
            Some(WaitTimeout::Default),
            waiter.cancel_callback,
            DiagnosticContext::default(),
        );
        assert!(lock_mgr.has_waiter());
        assert_elapsed(
            || expect_key_is_locked(block_on(f).unwrap(), lock_info),
            2500,
            3500,
        );
        assert!(!lock_mgr.has_waiter());

        // Removal
        let (waiter_ts, lock) = (
            10.into(),
            LockDigest {
                ts: 20.into(),
                hash: 20,
            },
        );
        let (waiter, _lock_info, f) = new_test_waiter(waiter_ts, lock.ts, lock.hash);
        let token = lock_mgr.allocate_token();
        lock_mgr.wait_for(
            token,
            1,
            RegionEpoch::default(),
            1,
            waiter.start_ts,
            waiter.wait_info,
            true,
            Some(WaitTimeout::Default),
            waiter.cancel_callback,
            DiagnosticContext::default(),
        );
        assert!(lock_mgr.has_waiter());
        lock_mgr.remove_lock_wait(token);
        // The waiter will be directly dropped.
        // In normal cases, when `remove_lock_wait` is invoked, the request's callback
        // must be called somewhere else.
        assert_elapsed(
            || {
                block_on(f).unwrap_err();
            },
            0,
            500,
        );
        assert!(!lock_mgr.has_waiter());

        // Deadlock
        let (waiter1, _lock_info1, f1) = new_test_waiter_with_key(10.into(), 20.into(), b"k1");
        let token1 = lock_mgr.allocate_token();
        lock_mgr.wait_for(
            token1,
            1,
            RegionEpoch::default(),
            1,
            waiter1.start_ts,
            waiter1.wait_info,
            false,
            Some(WaitTimeout::Default),
            waiter1.cancel_callback,
            diag_ctx(b"k1", b"tag1", INVALID_TRACKER_TOKEN),
        );
        assert!(lock_mgr.has_waiter());
        let (waiter2, lock_info2, f2) = new_test_waiter_with_key(20.into(), 10.into(), b"k2");
        lock_mgr.wait_for(
            lock_mgr.allocate_token(),
            1,
            RegionEpoch::default(),
            1,
            waiter2.start_ts,
            waiter2.wait_info,
            false,
            Some(WaitTimeout::Default),
            waiter2.cancel_callback,
            diag_ctx(b"k2", b"tag2", INVALID_TRACKER_TOKEN),
        );
        assert!(lock_mgr.has_waiter());
        assert_elapsed(
            || {
                expect_deadlock(
                    block_on(f2).unwrap(),
                    20.into(),
                    lock_info2,
                    Key::from_raw(b"k1").gen_hash(),
                    &[(10, 20, b"k1", b"tag1"), (20, 10, b"k2", b"tag2")],
                )
            },
            0,
            500,
        );
        // Simulating waiter2 releases its lock so that waiter1 is removed
        lock_mgr.remove_lock_wait(token1);
        assert_elapsed(
            || {
                block_on(f1).unwrap_err();
            },
            0,
            500,
        );
        assert!(!lock_mgr.has_waiter());

        // If it's the first lock, no detect.
        // If it's not, detect deadlock.
        // Note that if txn 30 is writing its first lock, there should never be another
        // transaction waiting for txn 30's lock. We added this waiter (40
        // waiting for 30) just for checking whether the lock manager does the
        // detection internally.
        let (waiter1, _, f1) = new_test_waiter_with_key(40.into(), 30.into(), b"k1");
        let token1 = lock_mgr.allocate_token();
        lock_mgr.wait_for(
            token1,
            1,
            RegionEpoch::default(),
            1,
            waiter1.start_ts,
            waiter1.wait_info,
            false,
            Some(WaitTimeout::Default),
            waiter1.cancel_callback,
            diag_ctx(b"k1", b"tag1", INVALID_TRACKER_TOKEN),
        );
        for is_first_lock in &[true, false] {
            let (waiter, lock_info2, f2) = new_test_waiter_with_key(30.into(), 40.into(), b"k2");
            let token2 = lock_mgr.allocate_token();
            lock_mgr.wait_for(
                token2,
                1,
                RegionEpoch::default(),
                1,
                waiter.start_ts,
                waiter.wait_info,
                *is_first_lock,
                Some(WaitTimeout::Default),
                waiter.cancel_callback,
                diag_ctx(b"k2", b"tag2", INVALID_TRACKER_TOKEN),
            );
            assert!(lock_mgr.has_waiter());
            if *is_first_lock {
                lock_mgr.remove_lock_wait(token2);
                block_on(f2).unwrap_err();
            } else {
                assert_elapsed(
                    || {
                        expect_deadlock(
                            block_on(f2).unwrap(),
                            30.into(),
                            lock_info2,
                            Key::from_raw(b"k1").gen_hash(),
                            &[(40, 30, b"k1", b"tag1"), (30, 40, b"k2", b"tag2")],
                        )
                    },
                    0,
                    500,
                );
            }
        }
        lock_mgr.remove_lock_wait(token1);
        block_on(f1).unwrap_err();
        assert!(!lock_mgr.has_waiter());

        // If timeout is none, no wait for.
        let (waiter, lock_info, f) = new_test_waiter(10.into(), 20.into(), 20);
        let prev_wait_for = TASK_COUNTER_METRICS.wait_for.get();
        lock_mgr.wait_for(
            lock_mgr.allocate_token(),
            1,
            RegionEpoch::default(),
            1,
            waiter.start_ts,
            waiter.wait_info,
            false,
            None,
            waiter.cancel_callback,
            DiagnosticContext::default(),
        );
        assert_elapsed(
            || expect_key_is_locked(block_on(f).unwrap(), lock_info),
            0,
            500,
        );
        assert_eq!(TASK_COUNTER_METRICS.wait_for.get(), prev_wait_for,);
    }

    fn assert_pending<F: std::future::Future + Unpin>(f: &mut F, msg: &str) {
        let waker = futures::task::noop_waker();
        let mut cx = Context::from_waker(&waker);
        assert!(matches!(Pin::new(f).poll(&mut cx), Poll::Pending), "{msg}");
    }

    fn fair_wait_info_for_owner(
        mut wait_info: KeyLockWaitInfo,
        new_owner: TimeStamp,
    ) -> KeyLockWaitInfo {
        wait_info.allow_lock_with_conflict = true;
        wait_info.lock_digest.ts = new_owner;
        let mut lock_info = (*wait_info.lock_info).clone();
        lock_info.lock_version = new_owner.into_inner();
        wait_info.lock_info = Arc::new(lock_info);
        wait_info
    }

    /// After the owner change, W no longer has W→A. A still-live waiting for
    /// W must not be reported as deadlock.
    #[test]
    fn test_dropped_edge_does_not_false_deadlock_on_old_owner() {
        let lock_mgr = start_lock_manager();
        let (mut w, _, mut f_w) = new_test_waiter_with_key(10.into(), 20.into(), b"hot");
        w.wait_info.allow_lock_with_conflict = true;
        let token_w = lock_mgr.allocate_token();
        lock_mgr.wait_for(
            token_w,
            1,
            RegionEpoch::default(),
            1,
            w.start_ts,
            w.wait_info.clone(),
            false,
            Some(WaitTimeout::Millis(3000)),
            w.cancel_callback,
            diag_ctx(b"hot", b"tag-w", INVALID_TRACKER_TOKEN),
        );
        thread::sleep(Duration::from_millis(50));
        lock_mgr.update_wait_for(vec![UpdateWaitForEvent {
            token: token_w,
            start_ts: 10.into(),
            is_first_lock: false,
            wait_info: fair_wait_info_for_owner(w.wait_info.clone(), 30.into()),
        }]);
        thread::sleep(Duration::from_millis(50));

        let (a, _, mut f_a) = new_test_waiter_with_key(20.into(), 10.into(), b"wkey");
        lock_mgr.wait_for(
            lock_mgr.allocate_token(),
            1,
            RegionEpoch::default(),
            1,
            a.start_ts,
            a.wait_info,
            false,
            Some(WaitTimeout::Millis(3000)),
            a.cancel_callback,
            diag_ctx(b"wkey", b"tag-a", INVALID_TRACKER_TOKEN),
        );
        thread::sleep(Duration::from_millis(150));
        assert_pending(&mut f_a, "stale W→A would false-deadlock A waiting for W");
        assert_pending(&mut f_w, "W should still be waiting");

        lock_mgr.remove_lock_wait(token_w);
        block_on(f_w).unwrap_err();
    }

    /// Handoff then cycle: this wait must not report deadlock; a new Detect of
    /// the current owner (retry) must.
    #[test]
    fn test_owner_change_misses_cycle_until_retry_detect() {
        let lock_mgr = start_lock_manager();
        let (mut w, _, f_w1) = new_test_waiter_with_key(10.into(), 20.into(), b"hot");
        w.wait_info.allow_lock_with_conflict = true;
        let token_w = lock_mgr.allocate_token();
        lock_mgr.wait_for(
            token_w,
            1,
            RegionEpoch::default(),
            1,
            w.start_ts,
            w.wait_info.clone(),
            false,
            Some(WaitTimeout::Millis(3000)),
            w.cancel_callback,
            diag_ctx(b"hot", b"tag-w", INVALID_TRACKER_TOKEN),
        );
        thread::sleep(Duration::from_millis(50));
        lock_mgr.update_wait_for(vec![UpdateWaitForEvent {
            token: token_w,
            start_ts: 10.into(),
            is_first_lock: false,
            wait_info: fair_wait_info_for_owner(w.wait_info.clone(), 30.into()),
        }]);
        thread::sleep(Duration::from_millis(50));

        let (c, _lock_info_c, mut f_c) = new_test_waiter_with_key(30.into(), 10.into(), b"wkey");
        lock_mgr.wait_for(
            lock_mgr.allocate_token(),
            1,
            RegionEpoch::default(),
            1,
            c.start_ts,
            c.wait_info,
            false,
            Some(WaitTimeout::Millis(3000)),
            c.cancel_callback,
            diag_ctx(b"wkey", b"tag-c", INVALID_TRACKER_TOKEN),
        );
        thread::sleep(Duration::from_millis(150));
        assert_pending(
            &mut f_c,
            "W→C was never registered; cycle must not be visible yet",
        );

        // End this wait (timeout / retry) and Detect the current owner.
        lock_mgr.remove_lock_wait(token_w);
        block_on(f_w1).unwrap_err();

        let (w2, lock_info_w, f_w2) = new_test_waiter_with_key(10.into(), 30.into(), b"hot");
        lock_mgr.wait_for(
            lock_mgr.allocate_token(),
            1,
            RegionEpoch::default(),
            1,
            w2.start_ts,
            w2.wait_info,
            false,
            Some(WaitTimeout::Millis(3000)),
            w2.cancel_callback,
            diag_ctx(b"hot", b"tag-w2", INVALID_TRACKER_TOKEN),
        );
        assert_elapsed(
            || {
                expect_deadlock(
                    block_on(f_w2).unwrap(),
                    10.into(),
                    lock_info_w,
                    Key::from_raw(b"wkey").gen_hash(),
                    &[(30, 10, b"wkey", b"tag-c"), (10, 30, b"hot", b"tag-w2")],
                )
            },
            0,
            500,
        );
        let _ = f_c;
    }

    #[test]
    fn test_duplicate_wait_removal_preserves_deadlock_detection() {
        let lock_mgr = start_lock_manager();
        let (w1, _, f1) = new_test_waiter_with_key(10.into(), 20.into(), b"k1");
        let token1 = lock_mgr.allocate_token();
        lock_mgr.wait_for(
            token1,
            1,
            RegionEpoch::default(),
            1,
            w1.start_ts,
            w1.wait_info,
            false,
            Some(WaitTimeout::Millis(3000)),
            w1.cancel_callback,
            diag_ctx(b"k1", b"tag1", INVALID_TRACKER_TOKEN),
        );
        let (w2, _, f2) = new_test_waiter_with_key(10.into(), 20.into(), b"k1");
        let token2 = lock_mgr.allocate_token();
        lock_mgr.wait_for(
            token2,
            1,
            RegionEpoch::default(),
            1,
            w2.start_ts,
            w2.wait_info,
            false,
            Some(WaitTimeout::Millis(3000)),
            w2.cancel_callback,
            diag_ctx(b"k1", b"tag1", INVALID_TRACKER_TOKEN),
        );
        // Removing the duplicate token must keep 10 -> 20 alive in DetectTable
        // while token1 is still waiting.
        lock_mgr.remove_lock_wait(token2);
        block_on(f2).unwrap_err();
        thread::sleep(Duration::from_millis(50));

        let (b, lock_info_b, f_b) = new_test_waiter_with_key(20.into(), 10.into(), b"k2");
        lock_mgr.wait_for(
            lock_mgr.allocate_token(),
            1,
            RegionEpoch::default(),
            1,
            b.start_ts,
            b.wait_info,
            false,
            Some(WaitTimeout::Millis(3000)),
            b.cancel_callback,
            diag_ctx(b"k2", b"tag-b", INVALID_TRACKER_TOKEN),
        );
        assert_elapsed(
            || {
                expect_deadlock(
                    block_on(f_b).unwrap(),
                    20.into(),
                    lock_info_b,
                    Key::from_raw(b"k1").gen_hash(),
                    &[(10, 20, b"k1", b"tag1"), (20, 10, b"k2", b"tag-b")],
                )
            },
            0,
            500,
        );

        // Once the last surviving token leaves, 10 -> 20 must be cleaned up so
        // a later 20 -> 10 wait does not false-deadlock.
        lock_mgr.remove_lock_wait(token1);
        block_on(f1).unwrap_err();
        thread::sleep(Duration::from_millis(50));

        let (b2, _, mut f_b2) = new_test_waiter_with_key(20.into(), 10.into(), b"k2");
        let token_b2 = lock_mgr.allocate_token();
        lock_mgr.wait_for(
            token_b2,
            1,
            RegionEpoch::default(),
            1,
            b2.start_ts,
            b2.wait_info,
            false,
            Some(WaitTimeout::Millis(3000)),
            b2.cancel_callback,
            diag_ctx(b"k2", b"tag-b2", INVALID_TRACKER_TOKEN),
        );
        thread::sleep(Duration::from_millis(150));
        assert_pending(
            &mut f_b2,
            "10 -> 20 should be cleaned up after token1 leaves",
        );
        lock_mgr.remove_lock_wait(token_b2);
        block_on(f_b2).unwrap_err();
    }

    #[test]
    fn test_shared_lock_delta_update_deadlock_detection() {
        use kvproto::kvrpcpb::{LockInfo, Op};
        use tikv_util::future::paired_future_callback;

        let mut lock_mgr = start_lock_manager();
        let flush_all = |lm: &LockManager| {
            let (tx1, rx1) = std::sync::mpsc::channel();
            lm.waiter_mgr_scheduler.validate(Box::new(move |_| {
                tx1.send(()).unwrap();
            }));
            rx1.recv().unwrap();
            let (tx2, rx2) = std::sync::mpsc::channel();
            lm.detector_scheduler.validate(Box::new(move |_| {
                tx2.send(()).unwrap();
            }));
            rx2.recv().unwrap();
        };
        let make_shared_wi = |raw_key: &[u8], holders: &[u64]| {
            let key = Key::from_raw(raw_key);
            let hash = key.gen_hash();
            let mut info = LockInfo::default();
            info.set_lock_type(Op::SharedLock);
            info.set_key(raw_key.to_vec());
            let shared: Vec<LockInfo> = holders
                .iter()
                .map(|&ts| {
                    let mut child = LockInfo::default();
                    child.set_key(raw_key.to_vec());
                    child.set_lock_version(ts);
                    child.set_lock_type(Op::PessimisticLock);
                    child
                })
                .collect();
            info.set_shared_lock_infos(shared.into());
            KeyLockWaitInfo {
                key,
                lock_digest: LockDigest {
                    ts: TimeStamp::zero(),
                    hash,
                },
                lock_info: Arc::new(info),
                allow_lock_with_conflict: false,
            }
        };

        // Txn 10 waits on shared lock `hot` held by [20, 30].
        let token_10 = lock_mgr.allocate_token();
        let (cb_10, f_10) = paired_future_callback();
        lock_mgr.wait_for(
            token_10,
            1,
            RegionEpoch::default(),
            1,
            10.into(),
            make_shared_wi(b"hot", &[20, 30]),
            false,
            Some(WaitTimeout::Millis(3000)),
            cb_10,
            diag_ctx(b"hot", b"tag-10", INVALID_TRACKER_TOKEN),
        );
        flush_all(&lock_mgr);

        // Reader 20 leaves -> delta cleans up 10 -> 20 while keeping 10 -> 30.
        lock_mgr.update_wait_for(vec![UpdateWaitForEvent {
            token: token_10,
            start_ts: 10.into(),
            is_first_lock: false,
            wait_info: make_shared_wi(b"hot", &[30]),
        }]);
        flush_all(&lock_mgr);

        // 20 waiting on 10 must NOT false-deadlock after 20 left.
        let (w20, _, mut f_20) = new_test_waiter_with_key(20.into(), 10.into(), b"k20");
        let token_20 = lock_mgr.allocate_token();
        lock_mgr.wait_for(
            token_20,
            1,
            RegionEpoch::default(),
            1,
            w20.start_ts,
            w20.wait_info,
            false,
            Some(WaitTimeout::Millis(3000)),
            w20.cancel_callback,
            diag_ctx(b"k20", b"tag-20", INVALID_TRACKER_TOKEN),
        );
        flush_all(&lock_mgr);
        assert_pending(&mut f_20, "10 -> 20 was cleaned up via delta");
        lock_mgr.remove_lock_wait(token_20);
        block_on(f_20).unwrap_err();
        flush_all(&lock_mgr);

        // Txn 40 waits on 10, then 40 joins shared lock [30, 40].
        // Delta Detect(10 -> 40) must detect the cycle and cancel waiter 10.
        let (w40, _, f_40) = new_test_waiter_with_key(40.into(), 10.into(), b"k40");
        let token_40 = lock_mgr.allocate_token();
        lock_mgr.wait_for(
            token_40,
            1,
            RegionEpoch::default(),
            1,
            w40.start_ts,
            w40.wait_info,
            false,
            Some(WaitTimeout::Millis(3000)),
            w40.cancel_callback,
            diag_ctx(b"k40", b"tag-40", INVALID_TRACKER_TOKEN),
        );
        flush_all(&lock_mgr);

        lock_mgr.update_wait_for(vec![UpdateWaitForEvent {
            token: token_10,
            start_ts: 10.into(),
            is_first_lock: false,
            wait_info: make_shared_wi(b"hot", &[30, 40]),
        }]);
        let mut expected_lock_info = kvproto::kvrpcpb::LockInfo::default();
        expected_lock_info.set_key(b"hot".to_vec());
        expected_lock_info.set_lock_version(40);
        assert_elapsed(
            || {
                expect_deadlock(
                    block_on(f_10).unwrap(),
                    10.into(),
                    expected_lock_info,
                    Key::from_raw(b"k40").gen_hash(),
                    &[(40, 10, b"k40", b"tag-40"), (10, 40, b"hot", b"tag-10")],
                )
            },
            0,
            500,
        );
        flush_all(&lock_mgr);

        // After waiter 10 was cancelled for deadlock, its surviving edge 10 -> 30
        // must also have been cleaned up so 30 waiting on 10 does not false-deadlock.
        let (w30, _, mut f_30) = new_test_waiter_with_key(30.into(), 10.into(), b"k30");
        let token_30 = lock_mgr.allocate_token();
        lock_mgr.wait_for(
            token_30,
            1,
            RegionEpoch::default(),
            1,
            w30.start_ts,
            w30.wait_info,
            false,
            Some(WaitTimeout::Millis(3000)),
            w30.cancel_callback,
            diag_ctx(b"k30", b"tag-30", INVALID_TRACKER_TOKEN),
        );
        flush_all(&lock_mgr);
        assert_pending(&mut f_30, "10 -> 30 must be cleaned up after 10 deadlocks");
        lock_mgr.remove_lock_wait(token_30);
        lock_mgr.remove_lock_wait(token_40);
        block_on(f_30).unwrap_err();
        block_on(f_40).unwrap_err();
        lock_mgr.stop();
    }

    #[test]
    fn test_local_detector_shared_deadlock_registers_remaining_blockers() {
        use kvproto::kvrpcpb::{LockInfo, Op};
        use tikv_util::future::paired_future_callback;

        let mut lock_mgr = start_lock_manager();
        let flush_wm = |lm: &LockManager| {
            let (tx, rx) = std::sync::mpsc::channel();
            lm.waiter_mgr_scheduler.validate(Box::new(move |_| {
                tx.send(()).unwrap();
            }));
            rx.recv().unwrap();
        };
        let flush_det = |lm: &LockManager| {
            let (tx, rx) = std::sync::mpsc::channel();
            lm.detector_scheduler.validate(Box::new(move |_| {
                tx.send(()).unwrap();
            }));
            rx.recv().unwrap();
        };
        let make_shared_wi = |raw_key: &[u8], holders: &[u64]| {
            let key = Key::from_raw(raw_key);
            let hash = key.gen_hash();
            let mut info = LockInfo::default();
            info.set_lock_type(Op::SharedLock);
            info.set_key(raw_key.to_vec());
            let shared: Vec<LockInfo> = holders
                .iter()
                .map(|&ts| {
                    let mut child = LockInfo::default();
                    child.set_key(raw_key.to_vec());
                    child.set_lock_version(ts);
                    child.set_lock_type(Op::PessimisticLock);
                    child
                })
                .collect();
            info.set_shared_lock_infos(shared.into());
            KeyLockWaitInfo {
                key,
                lock_digest: LockDigest {
                    ts: TimeStamp::zero(),
                    hash,
                },
                lock_info: Arc::new(info),
                allow_lock_with_conflict: false,
            }
        };

        // Holder A (20) is already waiting on waiter W (10).
        let (wa, _, fa) = new_test_waiter_with_key(20.into(), 10.into(), b"k_a");
        let tok_a = lock_mgr.allocate_token();
        lock_mgr.wait_for(
            tok_a,
            1,
            RegionEpoch::default(),
            1,
            wa.start_ts,
            wa.wait_info,
            false,
            Some(WaitTimeout::Millis(3000)),
            wa.cancel_callback,
            diag_ctx(b"k_a", b"tag-a", INVALID_TRACKER_TOKEN),
        );
        flush_wm(&lock_mgr);
        flush_det(&lock_mgr);

        // Pause Detector so WaiterManager processes both WaitFor([20, 30]) and
        // the shrink UpdateWaitFor([30]) before Deadlock(20) can return.
        let (ready_tx, ready_rx) = std::sync::mpsc::channel();
        let (gate_tx, gate_rx) = std::sync::mpsc::channel();
        lock_mgr.detector_scheduler.validate(Box::new(move |_| {
            ready_tx.send(()).unwrap();
            gate_rx.recv().unwrap();
        }));
        ready_rx.recv().unwrap();

        let tok_w = lock_mgr.allocate_token();
        let (cb_w, mut f_w) = paired_future_callback();
        lock_mgr.wait_for(
            tok_w,
            1,
            RegionEpoch::default(),
            1,
            10.into(),
            make_shared_wi(b"k_sh", &[20, 30]),
            false,
            Some(WaitTimeout::Millis(3000)),
            cb_w,
            diag_ctx(b"k_sh", b"tag-w", INVALID_TRACKER_TOKEN),
        );
        lock_mgr.update_wait_for(vec![UpdateWaitForEvent {
            token: tok_w,
            start_ts: 10.into(),
            is_first_lock: false,
            wait_info: make_shared_wi(b"k_sh", &[30]),
        }]);
        flush_wm(&lock_mgr);

        // Release Detector: Detect([20, 30]) reports Deadlock(20) AND must still
        // register 10 -> 30 without breaking out of the blocker loop.
        gate_tx.send(()).unwrap();
        flush_det(&lock_mgr);
        flush_wm(&lock_mgr);

        // Stale Deadlock(20) must be ignored because W already shrank to [30].
        assert_pending(&mut f_w, "stale Deadlock(20) after shrink must be ignored");

        // Now B (30) waits on W (10): must detect deadlock via the registered 10 -> 30
        // edge.
        let (wb, lock_info_b, fb) = new_test_waiter_with_key(30.into(), 10.into(), b"k_b");
        lock_mgr.wait_for(
            lock_mgr.allocate_token(),
            1,
            RegionEpoch::default(),
            1,
            wb.start_ts,
            wb.wait_info,
            false,
            Some(WaitTimeout::Millis(3000)),
            wb.cancel_callback,
            diag_ctx(b"k_b", b"tag-b", INVALID_TRACKER_TOKEN),
        );
        assert_elapsed(
            || {
                expect_deadlock(
                    block_on(fb).unwrap(),
                    30.into(),
                    lock_info_b,
                    Key::from_raw(b"k_sh").gen_hash(),
                    &[(10, 30, b"k_sh", b"tag-w"), (30, 10, b"k_b", b"tag-b")],
                )
            },
            0,
            500,
        );

        lock_mgr.remove_lock_wait(tok_w);
        lock_mgr.remove_lock_wait(tok_a);
        block_on(f_w).unwrap_err();
        block_on(fa).unwrap_err();
        lock_mgr.stop();
    }

    #[test]
    fn test_duplicate_waiter_deadlock_reissues_detect_for_survivor() {
        let mut lock_mgr = start_lock_manager();
        let flush_wm = |lm: &LockManager| {
            let (tx, rx) = std::sync::mpsc::channel();
            lm.waiter_mgr_scheduler.validate(Box::new(move |_| {
                tx.send(()).unwrap();
            }));
            rx.recv().unwrap();
        };
        let flush_det = |lm: &LockManager| {
            let (tx, rx) = std::sync::mpsc::channel();
            lm.detector_scheduler.validate(Box::new(move |_| {
                tx.send(()).unwrap();
            }));
            rx.recv().unwrap();
        };

        // Case 1: Cycle persists when token1's Detect deadlocks -> surviving
        // duplicate token2 must also receive Deadlock via reissued Detect.
        {
            let (w_rev, _, f_rev) = new_test_waiter_with_key(20.into(), 10.into(), b"k_rev1");
            let tok_rev = lock_mgr.allocate_token();
            lock_mgr.wait_for(
                tok_rev,
                1,
                RegionEpoch::default(),
                1,
                w_rev.start_ts,
                w_rev.wait_info,
                false,
                Some(WaitTimeout::Millis(3000)),
                w_rev.cancel_callback,
                diag_ctx(b"k_rev1", b"tag-rev1", INVALID_TRACKER_TOKEN),
            );
            flush_wm(&lock_mgr);
            flush_det(&lock_mgr);

            let (ready_tx, ready_rx) = std::sync::mpsc::channel();
            let (gate_tx, gate_rx) = std::sync::mpsc::channel();
            lock_mgr.detector_scheduler.validate(Box::new(move |_| {
                ready_tx.send(()).unwrap();
                gate_rx.recv().unwrap();
            }));
            ready_rx.recv().unwrap();

            let (w1, lock_info_1, f1) = new_test_waiter_with_key(10.into(), 20.into(), b"k_dup1");
            let (w2, lock_info_2, f2) = new_test_waiter_with_key(10.into(), 20.into(), b"k_dup1");
            lock_mgr.wait_for(
                lock_mgr.allocate_token(),
                1,
                RegionEpoch::default(),
                1,
                w1.start_ts,
                w1.wait_info,
                false,
                Some(WaitTimeout::Millis(3000)),
                w1.cancel_callback,
                diag_ctx(b"k_dup1", b"tag-1", INVALID_TRACKER_TOKEN),
            );
            // Shorter timeout so token2 shares token1's Detect in edge_refs.
            lock_mgr.wait_for(
                lock_mgr.allocate_token(),
                1,
                RegionEpoch::default(),
                1,
                w2.start_ts,
                w2.wait_info,
                false,
                Some(WaitTimeout::Millis(2000)),
                w2.cancel_callback,
                diag_ctx(b"k_dup1", b"tag-2", INVALID_TRACKER_TOKEN),
            );
            flush_wm(&lock_mgr);

            gate_tx.send(()).unwrap();
            assert_elapsed(
                || {
                    expect_deadlock(
                        block_on(f2).unwrap(),
                        10.into(),
                        lock_info_2,
                        Key::from_raw(b"k_rev1").gen_hash(),
                        &[
                            (20, 10, b"k_rev1", b"tag-rev1"),
                            (10, 20, b"k_dup1", b"tag-1"),
                        ],
                    );
                    expect_deadlock(
                        block_on(f1).unwrap(),
                        10.into(),
                        lock_info_1,
                        Key::from_raw(b"k_rev1").gen_hash(),
                        &[
                            (20, 10, b"k_rev1", b"tag-rev1"),
                            (10, 20, b"k_dup1", b"tag-1"),
                        ],
                    );
                },
                0,
                500,
            );
            lock_mgr.remove_lock_wait(tok_rev);
            block_on(f_rev).unwrap_err();
            flush_wm(&lock_mgr);
            flush_det(&lock_mgr);
        }

        // Case 2: Reverse edge disappears before the reissued Detect runs ->
        // surviving token re-establishes 10 -> 20 in DetectTable so a later
        // reverse wait detects deadlock.
        {
            let (w_rev, _, f_rev) = new_test_waiter_with_key(20.into(), 10.into(), b"k_rev2");
            let tok_rev = lock_mgr.allocate_token();
            lock_mgr.wait_for(
                tok_rev,
                1,
                RegionEpoch::default(),
                1,
                w_rev.start_ts,
                w_rev.wait_info,
                false,
                Some(WaitTimeout::Millis(3000)),
                w_rev.cancel_callback,
                diag_ctx(b"k_rev2", b"tag-rev2", INVALID_TRACKER_TOKEN),
            );
            flush_wm(&lock_mgr);
            flush_det(&lock_mgr);

            let (ready_tx, ready_rx) = std::sync::mpsc::channel();
            let (gate_tx, gate_rx) = std::sync::mpsc::channel();
            lock_mgr.detector_scheduler.validate(Box::new(move |_| {
                ready_tx.send(()).unwrap();
                gate_rx.recv().unwrap();
            }));
            ready_rx.recv().unwrap();

            let (w1, _, mut f1) = new_test_waiter_with_key(10.into(), 20.into(), b"k_dup2");
            let (w2, lock_info_2, f2) = new_test_waiter_with_key(10.into(), 20.into(), b"k_dup2");
            let tok1 = lock_mgr.allocate_token();
            lock_mgr.wait_for(
                tok1,
                1,
                RegionEpoch::default(),
                1,
                w1.start_ts,
                w1.wait_info,
                false,
                Some(WaitTimeout::Millis(3000)),
                w1.cancel_callback,
                diag_ctx(b"k_dup2", b"tag-w1", INVALID_TRACKER_TOKEN),
            );
            lock_mgr.wait_for(
                lock_mgr.allocate_token(),
                1,
                RegionEpoch::default(),
                1,
                w2.start_ts,
                w2.wait_info,
                false,
                Some(WaitTimeout::Millis(2000)),
                w2.cancel_callback,
                diag_ctx(b"k_dup2", b"tag-w2", INVALID_TRACKER_TOKEN),
            );
            // Queue removal of 20 -> 10 behind token1's Detect so the initial
            // Detect hits the cycle, CleanUpWaitFor removes 20 -> 10, and the
            // reissued Detect for surviving token1 inserts 10 -> 20 cleanly.
            lock_mgr.remove_lock_wait(tok_rev);
            flush_wm(&lock_mgr);

            gate_tx.send(()).unwrap();
            block_on(f_rev).unwrap_err();
            assert_elapsed(
                || {
                    expect_deadlock(
                        block_on(f2).unwrap(),
                        10.into(),
                        lock_info_2,
                        Key::from_raw(b"k_rev2").gen_hash(),
                        &[
                            (20, 10, b"k_rev2", b"tag-rev2"),
                            (10, 20, b"k_dup2", b"tag-w1"),
                        ],
                    )
                },
                0,
                500,
            );
            // Drain WaiterManager -> Detector (reissued Detect) -> WaiterManager.
            flush_wm(&lock_mgr);
            flush_det(&lock_mgr);
            flush_wm(&lock_mgr);
            assert_pending(&mut f1, "surviving token1 should stay waiting");

            // A subsequent reverse wait 20 -> 10 must now detect deadlock against
            // the re-established 10 -> 20 edge.
            let (w_rev_new, lock_info_rev_new, f_rev_new) =
                new_test_waiter_with_key(20.into(), 10.into(), b"k_rev3");
            lock_mgr.wait_for(
                lock_mgr.allocate_token(),
                1,
                RegionEpoch::default(),
                1,
                w_rev_new.start_ts,
                w_rev_new.wait_info,
                false,
                Some(WaitTimeout::Millis(3000)),
                w_rev_new.cancel_callback,
                diag_ctx(b"k_rev3", b"tag-rev3", INVALID_TRACKER_TOKEN),
            );
            assert_elapsed(
                || {
                    expect_deadlock(
                        block_on(f_rev_new).unwrap(),
                        20.into(),
                        lock_info_rev_new,
                        Key::from_raw(b"k_dup2").gen_hash(),
                        &[
                            (10, 20, b"k_dup2", b"tag-w1"),
                            (20, 10, b"k_rev3", b"tag-rev3"),
                        ],
                    )
                },
                0,
                500,
            );

            lock_mgr.remove_lock_wait(tok1);
            block_on(f1).unwrap_err();
        }

        lock_mgr.stop();
    }

    #[test]
    fn test_detector_reset_recovers_retained_shared_edge_on_update() {
        use kvproto::kvrpcpb::{LockInfo, Op};
        use raftstore::coprocessor::RegionChangeReason;
        use tikv_util::future::paired_future_callback;

        let mut coprocessor_host = CoprocessorHost::<KvTestEngine>::default();
        let cfg = Config {
            wait_for_lock_timeout: ReadableDuration::millis(3000),
            wake_up_delay_duration: ReadableDuration::millis(100),
            pipelined: false,
            in_memory: false,
            in_memory_peer_size_limit: ReadableSize::kb(512),
            in_memory_instance_size_limit: ReadableSize::mb(100),
        };
        let mut lock_mgr = LockManager::new(&cfg);
        lock_mgr.register_detector_role_change_observer(&mut coprocessor_host);
        lock_mgr
            .start(
                1,
                Arc::new(MockPdClient {}),
                MockStoreAddrResolver::default(),
                Arc::new(SecurityManager::new(&SecurityConfig::default()).unwrap()),
                &cfg,
            )
            .unwrap();

        let mut leader_region = Region::default();
        leader_region.set_id(1);
        leader_region.set_start_key(b"".to_vec());
        leader_region.set_end_key(b"zzzzzzzz".to_vec());
        leader_region.set_peers(vec![Peer::default()].into());
        coprocessor_host.on_region_changed(
            &leader_region,
            RegionChangeEvent::Create,
            StateRole::Leader,
        );
        let flush_wm = |lm: &LockManager| {
            let (tx, rx) = std::sync::mpsc::channel();
            lm.waiter_mgr_scheduler.validate(Box::new(move |_| {
                tx.send(()).unwrap();
            }));
            rx.recv().unwrap();
        };
        let flush_det = |lm: &LockManager| {
            let (tx, rx) = std::sync::mpsc::channel();
            lm.detector_scheduler.validate(Box::new(move |_| {
                tx.send(()).unwrap();
            }));
            rx.recv().unwrap();
        };
        flush_det(&lock_mgr);
        flush_wm(&lock_mgr);

        let make_shared_wi = |raw_key: &[u8], holders: &[u64]| {
            let key = Key::from_raw(raw_key);
            let hash = key.gen_hash();
            let mut info = LockInfo::default();
            info.set_lock_type(Op::SharedLock);
            info.set_key(raw_key.to_vec());
            let shared: Vec<LockInfo> = holders
                .iter()
                .map(|&ts| {
                    let mut child = LockInfo::default();
                    child.set_key(raw_key.to_vec());
                    child.set_lock_version(ts);
                    child.set_lock_type(Op::PessimisticLock);
                    child
                })
                .collect();
            info.set_shared_lock_infos(shared.into());
            KeyLockWaitInfo {
                key,
                lock_digest: LockDigest {
                    ts: TimeStamp::zero(),
                    hash,
                },
                lock_info: Arc::new(info),
                allow_lock_with_conflict: false,
            }
        };

        // 1. Register waiter 10 on shared lock [20, 30].
        let tok_10 = lock_mgr.allocate_token();
        let (cb_10, f_10) = paired_future_callback();
        lock_mgr.wait_for(
            tok_10,
            1,
            RegionEpoch::default(),
            1,
            10.into(),
            make_shared_wi(b"k_failover", &[20, 30]),
            false,
            Some(WaitTimeout::Millis(3000)),
            cb_10,
            diag_ctx(b"k_failover", b"tag-10", INVALID_TRACKER_TOKEN),
        );
        flush_wm(&lock_mgr);
        flush_det(&lock_mgr);

        // 2. Trigger detector reset (clears DetectTable and sends DetectorReset).
        coprocessor_host.on_region_changed(
            &leader_region,
            RegionChangeEvent::Update(RegionChangeReason::ChangePeer),
            StateRole::Leader,
        );
        flush_det(&lock_mgr);
        flush_wm(&lock_mgr);

        // 3. Apply shrink [20, 30] -> [30]: retained 30 must be re-registered on the
        //    reset detector.
        lock_mgr.update_wait_for(vec![UpdateWaitForEvent {
            token: tok_10,
            start_ts: 10.into(),
            is_first_lock: false,
            wait_info: make_shared_wi(b"k_failover", &[30]),
        }]);
        flush_wm(&lock_mgr);
        flush_det(&lock_mgr);

        // 4. Reverse wait 30 -> 10 must now detect deadlock.
        let (w30, lock_info_30, f_30) = new_test_waiter_with_key(30.into(), 10.into(), b"k_rev");
        lock_mgr.wait_for(
            lock_mgr.allocate_token(),
            1,
            RegionEpoch::default(),
            1,
            w30.start_ts,
            w30.wait_info,
            false,
            Some(WaitTimeout::Millis(3000)),
            w30.cancel_callback,
            diag_ctx(b"k_rev", b"tag-30", INVALID_TRACKER_TOKEN),
        );
        assert_elapsed(
            || {
                expect_deadlock(
                    block_on(f_30).unwrap(),
                    30.into(),
                    lock_info_30,
                    Key::from_raw(b"k_failover").gen_hash(),
                    &[
                        (10, 30, b"k_failover", b"tag-10"),
                        (30, 10, b"k_rev", b"tag-30"),
                    ],
                )
            },
            0,
            500,
        );

        lock_mgr.remove_lock_wait(tok_10);
        block_on(f_10).unwrap_err();
        lock_mgr.stop();
    }

    #[bench]
    fn bench_lock_mgr_clone(b: &mut test::Bencher) {
        let lock_mgr = LockManager::new(&Config {
            pipelined: false,
            in_memory: false,
            ..Default::default()
        });
        b.iter(|| {
            test::black_box(lock_mgr.clone());
        });
    }

    #[bench]
    fn bench_shared_lock_single_reader_transition_1024x16(b: &mut test::Bencher) {
        use kvproto::kvrpcpb::{LockInfo, Op};
        use tikv_util::future::paired_future_callback;

        let mut coprocessor_host = CoprocessorHost::<KvTestEngine>::default();
        let cfg = Config {
            wait_for_lock_timeout: ReadableDuration::millis(60_000),
            wake_up_delay_duration: ReadableDuration::millis(100),
            pipelined: false,
            in_memory: false,
            in_memory_peer_size_limit: ReadableSize::kb(512),
            in_memory_instance_size_limit: ReadableSize::mb(100),
        };
        let mut lock_mgr = LockManager::new(&cfg);
        lock_mgr.register_detector_role_change_observer(&mut coprocessor_host);
        lock_mgr
            .start(
                1,
                Arc::new(MockPdClient {}),
                MockStoreAddrResolver::default(),
                Arc::new(SecurityManager::new(&SecurityConfig::default()).unwrap()),
                &cfg,
            )
            .unwrap();
        let mut leader_region = Region::default();
        leader_region.set_start_key(b"".to_vec());
        leader_region.set_end_key(b"zzzzzzzz".to_vec());
        leader_region.set_peers(vec![Peer::default()].into());
        coprocessor_host.on_region_changed(
            &leader_region,
            RegionChangeEvent::Create,
            StateRole::Leader,
        );
        let (tx, rx) = std::sync::mpsc::channel();
        lock_mgr.detector_scheduler.get_role(Box::new(move |role| {
            tx.send(role).unwrap();
        }));
        assert_eq!(rx.recv().unwrap(), deadlock::Role::Leader);

        let flush_all = |lm: &LockManager| {
            let (tx1, rx1) = std::sync::mpsc::channel();
            lm.waiter_mgr_scheduler.validate(Box::new(move |_| {
                tx1.send(()).unwrap();
            }));
            rx1.recv().unwrap();
            let (tx2, rx2) = std::sync::mpsc::channel();
            lm.detector_scheduler.validate(Box::new(move |_| {
                tx2.send(()).unwrap();
            }));
            rx2.recv().unwrap();
        };

        let make_wait_info = |raw_key: &[u8], holders: &[u64]| -> KeyLockWaitInfo {
            let key = Key::from_raw(raw_key);
            let hash = key.gen_hash();
            let primary = vec![b'p'; 32];
            let mut info = LockInfo::default();
            info.set_lock_type(Op::SharedLock);
            info.set_key(raw_key.to_vec());
            let shared: Vec<LockInfo> = holders
                .iter()
                .map(|&ts| {
                    let mut child = LockInfo::default();
                    child.set_key(raw_key.to_vec());
                    child.set_primary_lock(primary.clone());
                    child.set_lock_version(ts);
                    child.set_lock_for_update_ts(ts);
                    child.set_lock_ttl(3000);
                    child.set_lock_type(Op::PessimisticLock);
                    child
                })
                .collect();
            info.set_shared_lock_infos(shared.into());
            KeyLockWaitInfo {
                key,
                lock_digest: LockDigest {
                    ts: TimeStamp::zero(),
                    hash,
                },
                lock_info: Arc::new(info),
                allow_lock_with_conflict: false,
            }
        };

        let raw_key = vec![b'k'; 32];
        let holders_full: Vec<u64> = (1..=1024).collect();
        let holders_minus_1: Vec<u64> = (1..=1023).collect();
        let wi_full = make_wait_info(&raw_key, &holders_full);
        let wi_minus_1 = make_wait_info(&raw_key, &holders_minus_1);

        let mut tokens = Vec::with_capacity(16);
        let mut _receivers = Vec::with_capacity(16);
        for i in 0..16 {
            let token = lock_mgr.allocate_token();
            let start_ts = TimeStamp::new(100_000 + i as u64);
            let (cb, rx) = paired_future_callback();
            lock_mgr.wait_for(
                token,
                1,
                RegionEpoch::default(),
                1,
                start_ts,
                wi_full.clone(),
                false,
                Some(WaitTimeout::Millis(60_000)),
                cb,
                diag_ctx(&raw_key, b"tag", INVALID_TRACKER_TOKEN),
            );
            tokens.push((token, start_ts));
            _receivers.push(rx);
        }
        flush_all(&lock_mgr);

        let mut step = 0usize;
        b.iter(|| {
            let wi = if step.is_multiple_of(2) {
                &wi_minus_1
            } else {
                &wi_full
            };
            step = step.wrapping_add(1);
            let events: Vec<UpdateWaitForEvent> = tokens
                .iter()
                .map(|&(token, start_ts)| UpdateWaitForEvent {
                    token,
                    start_ts,
                    is_first_lock: false,
                    wait_info: wi.clone(),
                })
                .collect();
            lock_mgr.update_wait_for(events);
            flush_all(&lock_mgr);
        });

        lock_mgr.stop();
    }
}
