// Copyright 2017 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
        mpsc::{RecvTimeoutError, channel},
    },
    thread,
    time::Duration,
};

use api_version::{ApiV1, ApiV2, KvFormat};
use collections::HashMap;
use errors::{extract_key_error, extract_region_error};
use futures::executor::block_on;
use grpcio::*;
use kvproto::{
    kvrpcpb::{
        self, AssertionLevel, BatchRollbackRequest, CommandPri, CommitRequest, Context, GetRequest,
        Op, PrewriteRequest, PrewriteRequestPessimisticAction::*, RawPutRequest,
    },
    tikvpb::TikvClient,
};
use raftstore::store::TxnExt;
use resource_control::ResourceGroupManager;
use test_raftstore::*;
use test_raftstore_macro::test_case;
use tikv::{
    config::{ConfigController, Module},
    storage::{
        self, Error as StorageError, ErrorInner as StorageErrorInner,
        config_manager::StorageConfigManger,
        kv::{Error as KvError, ErrorInner as KvErrorInner, SnapContext, SnapshotExt},
        lock_manager::MockLockManager,
        mvcc::{Error as MvccError, ErrorInner as MvccErrorInner, MvccReader},
        test_util::*,
        txn::{
            Error as TxnError, ErrorInner as TxnErrorInner, commands,
            flow_controller::{EngineFlowController, FlowController},
        },
        *,
    },
};
use tikv_util::{Either, HandyRwLock, future::paired_future_callback, worker::dummy_scheduler};
use txn_types::{Key, Mutation, TimeStamp};

#[test_case(test_raftstore::new_server_cluster)]
#[test_case(test_raftstore_v2::new_server_cluster)]
fn test_scheduler_leader_change_twice() {
    let snapshot_fp = "scheduler_async_snapshot_finish";
    let mut cluster = new_cluster(0, 2);
    cluster.run();
    let region0 = cluster.get_region(b"");
    let peers = region0.get_peers();
    cluster.must_transfer_leader(region0.get_id(), peers[0].clone());
    let engine0 = cluster.sim.rl().storages[&peers[0].get_id()].clone();
    let storage0 =
        TestStorageBuilderApiV1::from_engine_and_lock_mgr(engine0, MockLockManager::new())
            .build()
            .unwrap();

    let mut ctx0 = Context::default();
    ctx0.set_region_id(region0.get_id());
    ctx0.set_region_epoch(region0.get_region_epoch().clone());
    ctx0.set_peer(peers[0].clone());
    let (prewrite_tx, prewrite_rx) = channel();
    fail::cfg(snapshot_fp, "pause").unwrap();
    storage0
        .sched_txn_command(
            commands::Prewrite::new(
                vec![Mutation::make_put(Key::from_raw(b"k"), b"v".to_vec())],
                b"k".to_vec(),
                10.into(),
                0,
                false,
                0,
                TimeStamp::default(),
                TimeStamp::default(),
                None,
                false,
                AssertionLevel::Off,
                ctx0,
            ),
            Box::new(move |res: storage::Result<_>| {
                prewrite_tx.send(res).unwrap();
            }),
        )
        .unwrap();
    // Sleep to make sure the failpoint is triggered.
    thread::sleep(Duration::from_millis(2000));
    // Transfer leader twice, then unblock snapshot.
    cluster.must_transfer_leader(region0.get_id(), peers[1].clone());
    cluster.must_transfer_leader(region0.get_id(), peers[0].clone());
    fail::remove(snapshot_fp);

    match prewrite_rx.recv_timeout(Duration::from_secs(5)).unwrap() {
        Err(Error(box ErrorInner::Txn(TxnError(box TxnErrorInner::Engine(KvError(
            box KvErrorInner::Request(ref e),
        ))))))
        | Err(Error(box ErrorInner::Txn(TxnError(box TxnErrorInner::Mvcc(MvccError(
            box MvccErrorInner::Kv(KvError(box KvErrorInner::Request(ref e))),
        ))))))
        | Err(Error(box ErrorInner::Kv(KvError(box KvErrorInner::Request(ref e))))) => {
            assert!(e.has_stale_command(), "{:?}", e);
        }
        res => {
            panic!("expect stale command, but got {:?}", res);
        }
    }
}

#[test_case(test_raftstore::new_server_cluster)]
#[test_case(test_raftstore_v2::new_server_cluster)]
fn test_server_catching_api_error() {
    let raftkv_fp = "raftkv_early_error_report";
    let mut cluster = new_cluster(0, 1);
    cluster.run();
    let region = cluster.get_region(b"");
    let leader = region.get_peers()[0].clone();

    fail::cfg(raftkv_fp, "return").unwrap();

    let env = Arc::new(Environment::new(1));
    let channel =
        ChannelBuilder::new(env).connect(&cluster.sim.rl().get_addr(leader.get_store_id()));
    let client = TikvClient::new(channel);

    let mut ctx = Context::default();
    ctx.set_region_id(region.get_id());
    ctx.set_region_epoch(region.get_region_epoch().clone());
    ctx.set_peer(leader);

    let mut prewrite_req = PrewriteRequest::default();
    prewrite_req.set_context(ctx.clone());
    let mutation = kvrpcpb::Mutation {
        op: Op::Put,
        key: b"k3".to_vec(),
        value: b"v3".to_vec(),
        ..Default::default()
    };
    prewrite_req.set_mutations(vec![mutation].into_iter().collect());
    prewrite_req.primary_lock = b"k3".to_vec();
    prewrite_req.start_version = 1;
    prewrite_req.lock_ttl = prewrite_req.start_version + 1;
    let prewrite_resp = client.kv_prewrite(&prewrite_req).unwrap();
    assert!(prewrite_resp.has_region_error(), "{:?}", prewrite_resp);
    assert!(
        prewrite_resp.get_region_error().has_region_not_found(),
        "{:?}",
        prewrite_resp
    );
    must_get_none(&cluster.get_engine(1), b"k3");

    let mut put_req = RawPutRequest::default();
    put_req.set_context(ctx);
    put_req.key = b"k3".to_vec();
    put_req.value = b"v3".to_vec();
    let put_resp = client.raw_put(&put_req).unwrap();
    assert!(put_resp.has_region_error(), "{:?}", put_resp);
    assert!(
        put_resp.get_region_error().has_region_not_found(),
        "{:?}",
        put_resp
    );
    must_get_none(&cluster.get_engine(1), b"k3");

    fail::remove(raftkv_fp);
    let put_resp = client.raw_put(&put_req).unwrap();
    assert!(!put_resp.has_region_error(), "{:?}", put_resp);
    must_get_equal(&cluster.get_engine(1), b"k3", b"v3");
}

#[test_case(test_raftstore::new_server_cluster)]
#[test_case(test_raftstore_v2::new_server_cluster)]
fn test_raftkv_early_error_report() {
    let raftkv_fp = "raftkv_early_error_report";
    let mut cluster = new_cluster(0, 1);
    cluster.run();
    cluster.must_split(&cluster.get_region(b"k0"), b"k1");

    let env = Arc::new(Environment::new(1));
    let mut clients: HashMap<&[u8], (Context, TikvClient)> = HashMap::default();
    for &k in &[b"k0", b"k1"] {
        let region = cluster.get_region(k);
        let leader = region.get_peers()[0].clone();
        let mut ctx = Context::default();
        let channel = ChannelBuilder::new(env.clone())
            .connect(&cluster.sim.rl().get_addr(leader.get_store_id()));
        let client = TikvClient::new(channel);
        ctx.set_region_id(region.get_id());
        ctx.set_region_epoch(region.get_region_epoch().clone());
        ctx.set_peer(leader);
        clients.insert(k, (ctx, client));
    }

    // Inject error to all regions.
    fail::cfg(raftkv_fp, "return").unwrap();
    for (k, (ctx, client)) in &clients {
        let mut put_req = RawPutRequest::default();
        put_req.set_context(ctx.clone());
        put_req.key = k.to_vec();
        put_req.value = b"v".to_vec();
        let put_resp = client.raw_put(&put_req).unwrap();
        assert!(put_resp.has_region_error(), "{:?}", put_resp);
        assert!(
            put_resp.get_region_error().has_region_not_found(),
            "{:?}",
            put_resp
        );
        must_get_none(&cluster.get_engine(1), k);
    }
    fail::remove(raftkv_fp);

    // Inject only one region
    let injected_region_id = clients[b"k0".as_ref()].0.get_region_id();
    fail::cfg(raftkv_fp, &format!("return({})", injected_region_id)).unwrap();
    for (k, (ctx, client)) in &clients {
        let mut put_req = RawPutRequest::default();
        put_req.set_context(ctx.clone());
        put_req.key = k.to_vec();
        put_req.value = b"v".to_vec();
        let put_resp = client.raw_put(&put_req).unwrap();
        if ctx.get_region_id() == injected_region_id {
            assert!(put_resp.has_region_error(), "{:?}", put_resp);
            assert!(
                put_resp.get_region_error().has_region_not_found(),
                "{:?}",
                put_resp
            );
            must_get_none(&cluster.get_engine(1), k);
        } else {
            assert!(!put_resp.has_region_error(), "{:?}", put_resp);
            must_get_equal(&cluster.get_engine(1), k, b"v");
        }
    }
    fail::remove(raftkv_fp);
}

// FIXME: #[test_case(test_raftstore_v2::new_server_cluster)]
// Raftstore-v2 not support get the storage engine, returning `None` currently.
#[test_case(test_raftstore::new_server_cluster)]
fn test_scale_scheduler_pool() {
    let snapshot_fp = "scheduler_start_execute";
    let mut cluster = new_cluster(0, 1);
    cluster.run();
    let origin_pool_size = cluster.cfg.storage.scheduler_worker_pool_size;

    let engine = cluster
        .sim
        .read()
        .unwrap()
        .storages
        .get(&1)
        .unwrap()
        .clone();
    let storage = TestStorageBuilderApiV1::from_engine_and_lock_mgr(engine, MockLockManager::new())
        .config(cluster.cfg.tikv.storage.clone())
        .build()
        .unwrap();

    let cfg = new_tikv_config(1);
    let kv_engine = storage.get_engine().kv_engine().unwrap();
    let (_tx, rx) = std::sync::mpsc::channel();
    let flow_controller = Arc::new(FlowController::Singleton(EngineFlowController::new(
        &cfg.storage.flow_control,
        kv_engine.clone(),
        rx,
    )));

    let cfg_controller = ConfigController::new(cfg);
    let (scheduler, _receiver) = dummy_scheduler();
    cfg_controller.register(
        Module::Storage,
        Box::new(StorageConfigManger::new(
            kv_engine,
            scheduler,
            flow_controller,
            storage.get_scheduler(),
            storage.get_concurrency_manager(),
        )),
    );
    let scheduler = storage.get_scheduler();

    let region = cluster.get_region(b"k1");
    let mut ctx = Context::default();
    ctx.set_region_id(region.id);
    ctx.set_region_epoch(region.get_region_epoch().clone());
    ctx.set_peer(cluster.leader_of_region(region.id).unwrap());
    let do_prewrite = |key: &[u8], val: &[u8]| {
        // prewrite
        let (prewrite_tx, prewrite_rx) = channel();
        storage
            .sched_txn_command(
                commands::Prewrite::new(
                    vec![Mutation::make_put(Key::from_raw(key), val.to_vec())],
                    key.to_vec(),
                    10.into(),
                    100,
                    false,
                    2,
                    TimeStamp::default(),
                    TimeStamp::default(),
                    None,
                    false,
                    AssertionLevel::Off,
                    ctx.clone(),
                ),
                Box::new(move |res: storage::Result<_>| {
                    let _ = prewrite_tx.send(res);
                }),
            )
            .unwrap();
        prewrite_rx.recv_timeout(Duration::from_secs(2))
    };

    let scale_pool = |size: usize| {
        cfg_controller
            .update_config("storage.scheduler-worker-pool-size", &format!("{}", size))
            .unwrap();
        assert_eq!(
            scheduler.get_sched_pool().get_pool_size(CommandPri::Normal),
            size
        );
    };

    scale_pool(1);
    fail::cfg(snapshot_fp, "1*pause").unwrap();
    // propose one prewrite to block the only worker
    do_prewrite(b"k1", b"v1").unwrap_err();

    scale_pool(2);

    // do prewrite again, as we scale another worker, this request should success
    do_prewrite(b"k2", b"v2").unwrap().unwrap();

    // restore to original config.
    scale_pool(origin_pool_size);
    fail::remove(snapshot_fp);
}

#[test_case(test_raftstore::new_server_cluster)]
#[test_case(test_raftstore_v2::new_server_cluster)]
fn test_scheduler_pool_auto_switch_for_resource_ctl() {
    let mut cluster = new_cluster(0, 1);
    cluster.run();

    let engine = cluster
        .sim
        .read()
        .unwrap()
        .storages
        .get(&1)
        .unwrap()
        .clone();
    let resource_manager = Arc::new(ResourceGroupManager::default());
    let resource_ctl = resource_manager.derive_controller("test".to_string(), true);

    let storage = TestStorageBuilderApiV1::from_engine_and_lock_mgr(engine, MockLockManager::new())
        .config(cluster.cfg.tikv.storage.clone())
        .build_for_resource_controller(resource_manager.clone(), resource_ctl)
        .unwrap();

    let region = cluster.get_region(b"k1");
    let mut ctx = Context::default();
    ctx.set_region_id(region.id);
    ctx.set_region_epoch(region.get_region_epoch().clone());
    ctx.set_peer(cluster.leader_of_region(region.id).unwrap());

    let do_prewrite = |key: &[u8], val: &[u8], request_source: &str| {
        // prewrite
        let (prewrite_tx, prewrite_rx) = channel();
        let mut request_ctx = ctx.clone();
        request_ctx.set_request_source(request_source.to_owned());
        storage
            .sched_txn_command(
                commands::Prewrite::new(
                    vec![Mutation::make_put(Key::from_raw(key), val.to_vec())],
                    key.to_vec(),
                    10.into(),
                    100,
                    false,
                    2,
                    TimeStamp::default(),
                    TimeStamp::default(),
                    None,
                    false,
                    AssertionLevel::Off,
                    request_ctx,
                ),
                Box::new(move |res: storage::Result<_>| {
                    let _ = prewrite_tx.send(res);
                }),
            )
            .unwrap();
        prewrite_rx.recv_timeout(Duration::from_secs(2))
    };

    let (sender, receiver) = channel();
    let priority_queue_sender = Mutex::new(sender.clone());
    let single_queue_sender = Mutex::new(sender);
    fail::cfg_callback("priority_pool_task", move || {
        let sender = priority_queue_sender.lock().unwrap();
        sender.send("priority_queue").unwrap();
    })
    .unwrap();
    fail::cfg_callback("single_queue_pool_task", move || {
        let sender = single_queue_sender.lock().unwrap();
        sender.send("single_queue").unwrap();
    })
    .unwrap();

    // Default is use single queue
    assert_eq!(do_prewrite(b"k1", b"v1", "").is_ok(), true);
    assert_eq!(
        receiver.recv_timeout(Duration::from_millis(500)).unwrap(),
        "single_queue"
    );

    // Background control alone keeps using the single queue. The background
    // limiter is applied independently of queue selection.
    use kvproto::resource_manager::{GroupMode, GroupRequestUnitSettings, ResourceGroup};
    let mut default_group = ResourceGroup::new();
    default_group.set_name("default".to_string());
    default_group.set_mode(GroupMode::RuMode);
    default_group.set_priority(8);
    let mut default_ru_setting = GroupRequestUnitSettings::new();
    default_ru_setting
        .mut_r_u()
        .mut_settings()
        .set_fill_rate(i32::MAX as u64);
    default_group.set_r_u_settings(default_ru_setting);
    default_group
        .mut_background_settings()
        .set_job_types(vec!["br".to_string()].into());
    resource_manager.add_resource_group(default_group);
    assert!(
        resource_manager
            .get_background_resource_limiter("default", "br")
            .is_some()
    );
    assert_eq!(do_prewrite(b"k2", b"v2", "br").is_ok(), true);
    assert_eq!(
        receiver.recv_timeout(Duration::from_millis(500)).unwrap(),
        "single_queue"
    );

    // Add a custom group to switch to the priority queue.
    let mut group = ResourceGroup::new();
    group.set_name("rg1".to_string());
    group.set_mode(GroupMode::RuMode);
    let mut ru_setting = GroupRequestUnitSettings::new();
    ru_setting.mut_r_u().mut_settings().set_fill_rate(100000);
    group.set_r_u_settings(ru_setting);
    resource_manager.add_resource_group(group);
    thread::sleep(Duration::from_millis(200));
    assert_eq!(do_prewrite(b"k3", b"v3", "").is_ok(), true);
    assert_eq!(
        receiver.recv_timeout(Duration::from_millis(500)).unwrap(),
        "priority_queue"
    );

    // Delete group use single queue
    resource_manager.remove_resource_group("rg1");
    thread::sleep(Duration::from_millis(200));
    assert_eq!(do_prewrite(b"k4", b"v4", "br").is_ok(), true);
    assert_eq!(
        receiver.recv_timeout(Duration::from_millis(500)).unwrap(),
        "single_queue"
    );

    // Scale pool size
    let scheduler = storage.get_scheduler();
    let pool = scheduler.get_sched_pool();
    assert_eq!(pool.get_pool_size(CommandPri::Normal), 1);
    pool.scale_pool_size(2);
    assert_eq!(pool.get_pool_size(CommandPri::Normal), 2);
}

#[test]
fn test_failed_mixed_write_restores_in_memory_lock() {
    let ext = Arc::new(TxnExt::default());
    let storage = TestStorageBuilderApiV1::new(MockLockManager::new())
        .pipelined_pessimistic_lock(true)
        .in_memory_pessimistic_lock(true)
        .build_for_txn(ext.clone())
        .unwrap();
    let x = Key::from_raw(b"x");
    acquire_pessimistic_lock(&storage, x.clone(), 10, 20);
    for (fp, premarked) in [
        ("rockskv_async_write", false),
        ("rockskv_write_modifies", false),
        ("rockskv_write_modifies", true),
    ] {
        ext.pessimistic_locks.write().get_mut(&x).unwrap().1 = premarked;
        let req = new_acquire_pessimistic_lock_command_with_pk_with_shared(
            vec![
                (Key::from_raw(b"s"), false, true),
                (x.clone(), false, false),
            ],
            Some(b"x"),
            10,
            40,
            false,
            false,
        );
        let (cb, f) = paired_future_callback();
        fail::cfg(fp, "return()").unwrap();
        storage.sched_txn_command(req, cb).unwrap();
        let result = tikv_util::future::block_on_timeout(f, Duration::from_secs(5));
        fail::remove(fp);
        assert!(matches!(
            result.unwrap().unwrap(),
            Err(StorageError(box StorageErrorInner::Kv(_)))
        ));
        let locks = ext.pessimistic_locks.read();
        let (lock, deleted) = locks.get(&x).unwrap();
        assert_eq!(*deleted, premarked);
        assert_eq!(lock.for_update_ts, 20.into());
    }
}

#[test]
fn test_failed_resolve_lock_preserves_pending_upgrade() {
    let mgr = MockLockManager::new();
    let storage = TestStorageBuilderApiV1::new(mgr.clone()).build().unwrap();
    let acquire = |ts, upgrade| {
        let mut req = kvrpcpb::PessimisticLockRequest::default();
        req.set_primary_lock(b"k".to_vec());
        req.set_start_version(ts);
        req.set_for_update_ts(ts);
        req.set_lock_ttl(3000);
        req.set_wait_timeout(10000);
        req.set_is_shared_lock_upgrade(upgrade);
        let op = if upgrade {
            Op::PessimisticLock
        } else {
            Op::SharedPessimisticLock
        };
        req.set_mutations(vec![new_mutation(op, b"k", b"")].into());
        let (tx, rx) = channel();
        storage
            .sched_txn_command(req.into(), Box::new(move |r| tx.send(r).unwrap()))
            .unwrap();
        rx
    };
    let timeout = Duration::from_secs(5);
    for ts in [10, 20] {
        acquire(ts, false)
            .recv_timeout(timeout)
            .unwrap()
            .unwrap()
            .unwrap();
    }
    let upgrade = acquire(10, true);
    let deadline = std::time::Instant::now() + timeout;
    while mgr.get_all_tokens().is_empty() {
        assert!(std::time::Instant::now() < deadline);
        thread::sleep(Duration::from_millis(1));
    }
    let resolve = |txns: &[u64]| {
        let statuses = txns
            .iter()
            .copied()
            .map(|ts| (ts.into(), TimeStamp::zero()))
            .collect();
        let (cb, f) = paired_future_callback();
        storage
            .sched_txn_command(
                commands::ResolveLockReadPhase::new(statuses, None, Context::default()),
                cb,
            )
            .unwrap();
        tikv_util::future::block_on_timeout(f, timeout)
            .unwrap()
            .unwrap()
    };
    fail::cfg("rockskv_write_modifies", "return()").unwrap();
    // Neither a failed partial release nor a failed deletion may refresh k.
    let (tx, rx) = channel();
    fail::cfg_callback("lock_wait_queue_before_refresh", move || {
        tx.send(()).unwrap()
    })
    .unwrap();
    for txns in [&[20][..], &[10, 20]] {
        assert!(matches!(
            resolve(txns),
            Err(StorageError(box StorageErrorInner::Kv(_)))
        ));
    }
    assert!(matches!(
        rx.try_recv(),
        Err(std::sync::mpsc::TryRecvError::Empty)
    ));
    fail::remove("lock_wait_queue_before_refresh");
    fail::remove("rockskv_write_modifies");
    assert!(matches!(
        upgrade.try_recv(),
        Err(std::sync::mpsc::TryRecvError::Empty)
    ));

    // Only the successful retry may remove and notify the original waiter.
    resolve(&[10, 20]).unwrap();
    let err = upgrade.recv_timeout(timeout).unwrap().unwrap_err();
    assert!(extract_key_error(&err).has_shared_lock_lost());
}

#[test]
fn test_shared_pessimistic_locks_report_apply_failure_in_memory() {
    shared_pessimistic_locks_report_apply_failure(true);
}

#[test]
fn test_shared_pessimistic_locks_report_apply_failure_pipelined() {
    shared_pessimistic_locks_report_apply_failure(false);
}

fn shared_pessimistic_locks_report_apply_failure(in_memory: bool) {
    let txn_ext = Arc::new(TxnExt::default());
    let storage = TestStorageBuilderApiV1::new(MockLockManager::new())
        .pipelined_pessimistic_lock(true)
        .in_memory_pessimistic_lock(in_memory)
        .build_for_txn(txn_ext.clone())
        .unwrap();
    let key = b"shared-apply";
    let acquire = |op, start_ts, upgrade, fail_apply| {
        let mut req = kvrpcpb::PessimisticLockRequest::default();
        req.set_primary_lock(key.to_vec());
        req.set_start_version(start_ts);
        req.set_for_update_ts(start_ts);
        req.set_lock_ttl(3000);
        req.set_wait_timeout(1000);
        req.set_is_shared_lock_upgrade(upgrade);
        req.set_mutations(vec![new_mutation(op, key, b"")].into());

        let write_failpoint = "rockskv_write_modifies";
        if fail_apply {
            fail::cfg(write_failpoint, "return()").unwrap();
        }
        let (cb, fut) = paired_future_callback();
        storage.sched_txn_command(req.into(), cb).unwrap();
        let result = tikv_util::future::block_on_timeout(fut, Duration::from_secs(5));
        fail::remove(write_failpoint);
        result.unwrap().unwrap()
    };

    let assert_apply_failed = |op, start_ts, upgrade| {
        assert!(matches!(
            acquire(op, start_ts, upgrade, true),
            Err(StorageError(box StorageErrorInner::Kv(_)))
        ));
    };
    // A response at Proposed would hide the injected apply error.
    assert_apply_failed(Op::SharedPessimisticLock, 10, false);
    acquire(Op::SharedPessimisticLock, 10, false, false)
        .unwrap()
        .unwrap();
    // A competing X must persist the shrink-only change before reporting a
    // conflict.
    assert_apply_failed(Op::PessimisticLock, 20, false);
    assert_apply_failed(Op::PessimisticLock, 10, true);
    acquire(Op::PessimisticLock, 10, true, false)
        .unwrap()
        .unwrap();
    assert!(txn_ext.pessimistic_locks.read().is_empty());
}

#[test]
fn test_pipelined_pessimistic_lock() {
    let rockskv_async_write_fp = "rockskv_async_write";
    let rockskv_write_modifies_fp = "rockskv_write_modifies";
    let scheduler_async_write_finish_fp = "scheduler_async_write_finish";
    let before_pipelined_write_finish_fp = "before_pipelined_write_finish";

    {
        let storage = TestStorageBuilderApiV1::new(MockLockManager::new())
            .pipelined_pessimistic_lock(false)
            .build()
            .unwrap();
        let (tx, rx) = channel();
        // If storage fails to write the lock to engine, client should
        // receive the error when pipelined locking is disabled.
        fail::cfg(rockskv_write_modifies_fp, "return()").unwrap();
        storage
            .sched_txn_command(
                new_acquire_pessimistic_lock_command(
                    vec![(Key::from_raw(b"key"), false)],
                    10,
                    10,
                    true,
                    false,
                ),
                Box::new(move |res| {
                    res.unwrap_err();
                    tx.send(()).unwrap();
                }),
            )
            .unwrap();
        rx.recv().unwrap();
        fail::remove(rockskv_write_modifies_fp);
    }

    let storage = TestStorageBuilderApiV1::new(MockLockManager::new())
        .pipelined_pessimistic_lock(true)
        .build()
        .unwrap();

    let (tx, rx) = channel();
    let (key, val) = (Key::from_raw(b"key"), b"val".to_vec());

    // Even if storage fails to write the lock to engine, client should
    // receive the successful response.
    fail::cfg(rockskv_write_modifies_fp, "return()").unwrap();
    fail::cfg(scheduler_async_write_finish_fp, "pause").unwrap();
    storage
        .sched_txn_command(
            new_acquire_pessimistic_lock_command(vec![(key.clone(), false)], 10, 10, true, false),
            expect_pessimistic_lock_res_callback(
                tx.clone(),
                PessimisticLockResults(vec![PessimisticLockKeyResult::Value(
                    None,
                    TimeStamp::zero(),
                )]),
            ),
        )
        .unwrap();
    rx.recv().unwrap();
    fail::remove(rockskv_write_modifies_fp);
    fail::remove(scheduler_async_write_finish_fp);
    storage
        .sched_txn_command(
            commands::PrewritePessimistic::new(
                vec![(
                    Mutation::make_put(key.clone(), val.clone()),
                    DoPessimisticCheck,
                )],
                key.to_raw().unwrap(),
                10.into(),
                3000,
                10.into(),
                1,
                11.into(),
                TimeStamp::default(),
                None,
                false,
                AssertionLevel::Off,
                vec![],
                Context::default(),
            ),
            expect_ok_callback(tx.clone(), 0),
        )
        .unwrap();
    rx.recv().unwrap();
    storage
        .sched_txn_command(
            commands::Commit::new(
                vec![key.clone()],
                10.into(),
                20.into(),
                None,
                Context::default(),
            ),
            expect_ok_callback(tx.clone(), 0),
        )
        .unwrap();
    rx.recv().unwrap();

    // Should report failure if storage fails to schedule write request to engine.
    fail::cfg(rockskv_async_write_fp, "return()").unwrap();
    storage
        .sched_txn_command(
            new_acquire_pessimistic_lock_command(vec![(key.clone(), false)], 30, 30, true, false),
            expect_fail_callback(tx.clone(), 0, |_| ()),
        )
        .unwrap();
    rx.recv().unwrap();
    fail::remove(rockskv_async_write_fp);

    // Shouldn't release latches until async write finished.
    fail::cfg(scheduler_async_write_finish_fp, "pause").unwrap();
    for blocked in &[false, true] {
        storage
            .sched_txn_command(
                new_acquire_pessimistic_lock_command(
                    vec![(key.clone(), false)],
                    40,
                    40,
                    true,
                    false,
                ),
                expect_pessimistic_lock_res_callback(
                    tx.clone(),
                    PessimisticLockResults(vec![PessimisticLockKeyResult::Value(
                        Some(val.clone()),
                        20.into(),
                    )]),
                ),
            )
            .unwrap();

        if !*blocked {
            rx.recv().unwrap();
        } else {
            // Blocked by latches.
            rx.recv_timeout(Duration::from_millis(500)).unwrap_err();
        }
    }
    fail::remove(scheduler_async_write_finish_fp);
    rx.recv().unwrap();
    delete_pessimistic_lock(&storage, key.clone(), 40, 40);

    // Pipelined write is finished before async write.
    fail::cfg(scheduler_async_write_finish_fp, "pause").unwrap();
    storage
        .sched_txn_command(
            new_acquire_pessimistic_lock_command(vec![(key.clone(), false)], 50, 50, true, false),
            expect_pessimistic_lock_res_callback(
                tx.clone(),
                PessimisticLockResults(vec![PessimisticLockKeyResult::Value(
                    Some(val.clone()),
                    20.into(),
                )]),
            ),
        )
        .unwrap();
    rx.recv().unwrap();
    fail::remove(scheduler_async_write_finish_fp);
    delete_pessimistic_lock(&storage, key.clone(), 50, 50);

    // The proposed callback, which is responsible for returning response, is not
    // guaranteed to be invoked. In this case it should still be continued
    // properly.
    fail::cfg(before_pipelined_write_finish_fp, "return()").unwrap();
    storage
        .sched_txn_command(
            new_acquire_pessimistic_lock_command(
                vec![(key.clone(), false), (Key::from_raw(b"nonexist"), false)],
                60,
                60,
                true,
                false,
            ),
            expect_pessimistic_lock_res_callback(
                tx,
                PessimisticLockResults(vec![
                    PessimisticLockKeyResult::Value(Some(val), 20.into()),
                    PessimisticLockKeyResult::Value(None, TimeStamp::zero()),
                ]),
            ),
        )
        .unwrap();
    rx.recv_timeout(Duration::from_secs(5)).unwrap();
    fail::remove(before_pipelined_write_finish_fp);
    delete_pessimistic_lock(&storage, key, 60, 60);
}

fn test_pessimistic_lock_resumable_blocked_twice_impl(canceled_when_resumed: bool) {
    let lock_mgr = MockLockManager::new();
    let storage = TestStorageBuilderApiV1::new(lock_mgr.clone())
        .pipelined_pessimistic_lock(false)
        .wake_up_delay_duration(100)
        .build()
        .unwrap();
    let (tx, rx) = channel();

    let empty = PessimisticLockResults(vec![PessimisticLockKeyResult::Empty]);

    fail::cfg("lock_waiting_queue_before_delayed_notify_all", "pause").unwrap();
    let (first_resume_tx, first_resume_rx) = channel();
    let (first_resume_continue_tx, first_resume_continue_rx) = channel();
    let first_resume_tx = Mutex::new(first_resume_tx);
    let first_resume_continue_rx = Mutex::new(first_resume_continue_rx);
    fail::cfg_callback(
        "acquire_pessimistic_lock_resumed_before_process_write",
        move || {
            // Notify that the failpoint is reached, and block until it receives a continue
            // signal.
            first_resume_tx.lock().unwrap().send(()).unwrap();
            first_resume_continue_rx.lock().unwrap().recv().unwrap();
        },
    )
    .unwrap();

    let key = Key::from_raw(b"key");

    // Lock the key.
    storage
        .sched_txn_command(
            new_acquire_pessimistic_lock_command(vec![(key.clone(), false)], 10, 10, false, false),
            expect_pessimistic_lock_res_callback(tx, empty.clone()),
        )
        .unwrap();
    rx.recv_timeout(Duration::from_secs(1)).unwrap();

    // Another non-resumable request blocked.
    let (tx_blocked_1, rx_blocked_1) = channel();
    storage
        .sched_txn_command(
            new_acquire_pessimistic_lock_command(vec![(key.clone(), false)], 11, 11, false, false),
            expect_fail_callback(tx_blocked_1, 0, |e| match e {
                Error(box ErrorInner::Txn(TxnError(box TxnErrorInner::Mvcc(mvcc::Error(
                    box mvcc::ErrorInner::WriteConflict { .. },
                ))))) => (),
                e => panic!("unexpected error chain: {:?}", e),
            }),
        )
        .unwrap();
    rx_blocked_1
        .recv_timeout(Duration::from_millis(50))
        .unwrap_err();

    let tokens_before = lock_mgr.get_all_tokens();
    // Another resumable request blocked, and is queued behind the above one.
    let (tx_blocked_2, rx_blocked_2) = channel();
    storage
        .sched_txn_command(
            new_acquire_pessimistic_lock_command(vec![(key.clone(), false)], 12, 12, false, false)
                .allow_lock_with_conflict(true),
            if !canceled_when_resumed {
                expect_pessimistic_lock_res_callback(tx_blocked_2, empty.clone())
            } else {
                expect_value_with_checker_callback(
                    tx_blocked_2,
                    0,
                    |res: storage::Result<PessimisticLockResults>| {
                        let res = res.unwrap().0;
                        assert_eq!(res.len(), 1);
                        let e = res[0].unwrap_err();
                        match e.inner() {
                            ErrorInner::Txn(TxnError(box TxnErrorInner::Mvcc(mvcc::Error(
                                box mvcc::ErrorInner::KeyIsLocked(_),
                            )))) => (),
                            e => panic!("unexpected error chain: {:?}", e),
                        }
                    },
                )
            },
        )
        .unwrap();
    rx_blocked_2
        .recv_timeout(Duration::from_millis(50))
        .unwrap_err();
    // Find the lock wait token of the above request.
    let tokens_after = lock_mgr.get_all_tokens();
    let token_of_12 = {
        use std::ops::Sub;
        let diff = tokens_after.sub(&tokens_before);
        assert_eq!(diff.len(), 1);
        diff.into_iter().next().unwrap()
    };

    // Release the lock, so that the former (non-resumable) request will be woken
    // up, and the other one (resumable) will be woken up after delaying for
    // `wake_up_delay_duration`.
    delete_pessimistic_lock(&storage, key.clone(), 10, 10);
    rx_blocked_1.recv_timeout(Duration::from_secs(1)).unwrap();

    // The key should be unlocked at this time.
    must_have_locks(&storage, 100, b"", b"\xff\xff\xff", &[]);

    // The exclusive retry must reply before refreshing waiter 12, but keep
    // the key latch until the refresh finishes.
    let timeout = Duration::from_secs(5);
    let (refresh_tx, refresh_rx) = crossbeam::channel::bounded(0);
    fail::cfg_callback("lock_wait_queue_before_refresh", move || {
        refresh_tx.send_timeout((), timeout).unwrap();
        refresh_tx.send_timeout((), timeout).unwrap();
    })
    .unwrap();
    let (tx, rx) = channel();
    storage
        .sched_txn_command(
            new_acquire_pessimistic_lock_command(vec![(key.clone(), false)], 11, 11, false, false),
            expect_pessimistic_lock_res_callback(tx, empty),
        )
        .unwrap();
    refresh_rx.recv_timeout(timeout).unwrap();
    rx.try_recv().unwrap();
    let (blocked_tx, blocked_rx) = channel();
    fail::cfg_callback("txn_scheduler_acquire_fail", move || {
        blocked_tx.send(()).unwrap()
    })
    .unwrap();
    let (cb, f) = paired_future_callback();
    storage
        .sched_txn_command(
            new_acquire_pessimistic_lock_command(vec![(key.clone(), false)], 11, 11, false, false),
            cb,
        )
        .unwrap();
    blocked_rx.recv_timeout(timeout).unwrap();
    fail::remove("txn_scheduler_acquire_fail");
    refresh_rx.recv_timeout(timeout).unwrap();
    fail::remove("lock_wait_queue_before_refresh");
    tikv_util::future::block_on_timeout(f, timeout)
        .unwrap()
        .unwrap()
        .unwrap()
        .unwrap();

    // Remove `pause` in delayed wake up, so that the request of txn 12 can be woken
    // up.
    fail::remove("lock_waiting_queue_before_delayed_notify_all");
    first_resume_rx.recv().unwrap();

    if canceled_when_resumed {
        lock_mgr.simulate_timeout(token_of_12);
    }

    fail::remove("acquire_pessimistic_lock_resumed_before_process_write");
    first_resume_continue_tx.send(()).unwrap();

    if canceled_when_resumed {
        rx_blocked_2.recv_timeout(Duration::from_secs(1)).unwrap();
        must_have_locks(
            &storage,
            100,
            b"",
            b"\xff\xff\xff",
            &[(&key.to_raw().unwrap(), Op::PessimisticLock, 11, 11)],
        );
    } else {
        rx_blocked_2
            .recv_timeout(Duration::from_millis(100))
            .unwrap_err();
        must_have_locks(
            &storage,
            100,
            b"",
            b"\xff\xff\xff",
            &[(&key.to_raw().unwrap(), Op::PessimisticLock, 11, 11)],
        );
        delete_pessimistic_lock(&storage, key.clone(), 11, 11);
        rx_blocked_2.recv_timeout(Duration::from_secs(1)).unwrap();
        must_have_locks(
            &storage,
            100,
            b"",
            b"\xff\xff\xff",
            &[(&key.to_raw().unwrap(), Op::PessimisticLock, 12, 12)],
        );
    }
}

#[test]
fn test_pessimistic_lock_resumable_blocked_twice() {
    test_pessimistic_lock_resumable_blocked_twice_impl(false);
    test_pessimistic_lock_resumable_blocked_twice_impl(true);
}

#[test]
fn test_async_commit_prewrite_with_stale_max_ts() {
    test_async_commit_prewrite_with_stale_max_ts_impl::<ApiV1>();
    test_async_commit_prewrite_with_stale_max_ts_impl::<ApiV2>();
}

fn test_async_commit_prewrite_with_stale_max_ts_impl<F: KvFormat>() {
    let mut cluster = new_server_cluster_with_api_ver(0, 2, F::TAG);
    cluster.run();

    let mut engine = cluster
        .sim
        .read()
        .unwrap()
        .storages
        .get(&1)
        .unwrap()
        .clone();
    let storage = TestStorageBuilder::<_, _, F>::from_engine_and_lock_mgr(
        engine.clone(),
        MockLockManager::new(),
    )
    .build()
    .unwrap();

    // Fail to get timestamp from PD at first
    fail::cfg("test_raftstore_get_tso", "pause").unwrap();
    cluster.must_transfer_leader(1, new_peer(2, 2));
    cluster.must_transfer_leader(1, new_peer(1, 1));

    let mut ctx = Context::default();
    ctx.set_region_id(1);
    ctx.set_api_version(F::TAG);
    ctx.set_region_epoch(cluster.get_region_epoch(1));
    ctx.set_peer(cluster.leader_of_region(1).unwrap());

    let check_max_timestamp_not_synced = |expected: bool| {
        // prewrite
        let (prewrite_tx, prewrite_rx) = channel();
        storage
            .sched_txn_command(
                commands::Prewrite::new(
                    vec![Mutation::make_put(Key::from_raw(b"xk1"), b"v".to_vec())],
                    b"xk1".to_vec(),
                    10.into(),
                    100,
                    false,
                    2,
                    TimeStamp::default(),
                    TimeStamp::default(),
                    Some(vec![b"xk2".to_vec()]),
                    false,
                    AssertionLevel::Off,
                    ctx.clone(),
                ),
                Box::new(move |res: storage::Result<_>| {
                    prewrite_tx.send(res).unwrap();
                }),
            )
            .unwrap();
        let res = prewrite_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        let region_error = extract_region_error(&res);
        assert_eq!(
            region_error
                .map(|e| e.has_max_timestamp_not_synced())
                .unwrap_or(false),
            expected
        );

        // pessimistic prewrite
        let (prewrite_tx, prewrite_rx) = channel();
        storage
            .sched_txn_command(
                commands::PrewritePessimistic::new(
                    vec![(
                        Mutation::make_put(Key::from_raw(b"xk1"), b"v".to_vec()),
                        DoPessimisticCheck,
                    )],
                    b"xk1".to_vec(),
                    10.into(),
                    100,
                    20.into(),
                    2,
                    TimeStamp::default(),
                    TimeStamp::default(),
                    Some(vec![b"xk2".to_vec()]),
                    false,
                    AssertionLevel::Off,
                    vec![],
                    ctx.clone(),
                ),
                Box::new(move |res: storage::Result<_>| {
                    prewrite_tx.send(res).unwrap();
                }),
            )
            .unwrap();
        let res = prewrite_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        let region_error = extract_region_error(&res);
        assert_eq!(
            region_error
                .map(|e| e.has_max_timestamp_not_synced())
                .unwrap_or(false),
            expected
        );
    };

    // should get max timestamp not synced error
    check_max_timestamp_not_synced(true);

    // can get timestamp from PD
    fail::remove("test_raftstore_get_tso");

    // wait for timestamp synced
    let snap_ctx = SnapContext {
        pb_ctx: &ctx,
        ..Default::default()
    };
    let snapshot = engine.snapshot(snap_ctx).unwrap();
    let txn_ext = snapshot.txn_ext.clone().unwrap();
    for retry in 0..10 {
        if txn_ext.is_max_ts_synced() {
            break;
        }
        thread::sleep(Duration::from_millis(1 << retry));
    }
    assert!(snapshot.ext().is_max_ts_synced());

    // should NOT get max timestamp not synced error
    check_max_timestamp_not_synced(false);
}

fn expect_locked(err: tikv::storage::Error, key: &[u8], lock_ts: TimeStamp) {
    let lock_info = extract_key_error(&err).take_locked();
    assert_eq!(lock_info.get_key(), key);
    assert_eq!(lock_info.get_lock_version(), lock_ts.into_inner());
}

fn test_async_apply_prewrite_impl<E: Engine, F: KvFormat>(
    storage: &Storage<E, MockLockManager, F>,
    ctx: Context,
    key: &[u8],
    value: &[u8],
    start_ts: u64,
    commit_ts: Option<u64>,
    is_pessimistic: bool,
    need_lock: bool,
    use_async_commit: bool,
    expect_async_apply: bool,
) {
    let on_handle_apply = "on_handle_apply";

    let start_ts = TimeStamp::from(start_ts);

    // Acquire the pessimistic lock if needed
    if need_lock {
        let (tx, rx) = channel();
        storage
            .sched_txn_command(
                commands::AcquirePessimisticLock::new(
                    vec![],
                    false,
                    vec![(Key::from_raw(key), false, false)],
                    key.to_vec(),
                    start_ts,
                    0,
                    true,
                    start_ts,
                    None,
                    false,
                    0.into(),
                    false,
                    false,
                    false,
                    false,
                    ctx.clone(),
                ),
                Box::new(move |r| tx.send(r).unwrap()),
            )
            .unwrap();
        rx.recv_timeout(Duration::from_secs(5))
            .unwrap()
            .unwrap()
            .unwrap();
    }

    // Prewrite and block it at apply phase.
    fail::cfg(on_handle_apply, "pause").unwrap();
    let (tx, rx) = channel();
    let secondaries = if use_async_commit { Some(vec![]) } else { None };
    if !is_pessimistic {
        storage
            .sched_txn_command(
                commands::Prewrite::new(
                    vec![Mutation::make_put(Key::from_raw(key), value.to_vec())],
                    key.to_vec(),
                    start_ts,
                    0,
                    false,
                    1,
                    0.into(),
                    0.into(),
                    secondaries,
                    false,
                    AssertionLevel::Off,
                    ctx.clone(),
                ),
                Box::new(move |r| tx.send(r).unwrap()),
            )
            .unwrap();
    } else {
        storage
            .sched_txn_command(
                commands::PrewritePessimistic::new(
                    vec![(
                        Mutation::make_put(Key::from_raw(key), value.to_vec()),
                        if need_lock {
                            DoPessimisticCheck
                        } else {
                            SkipPessimisticCheck
                        },
                    )],
                    key.to_vec(),
                    start_ts,
                    0,
                    start_ts,
                    1,
                    0.into(),
                    0.into(),
                    secondaries,
                    false,
                    AssertionLevel::Off,
                    vec![],
                    ctx.clone(),
                ),
                Box::new(move |r| tx.send(r).unwrap()),
            )
            .unwrap();
    }

    if expect_async_apply {
        // The result should be able to be returned.
        let res = rx.recv_timeout(Duration::from_secs(5)).unwrap().unwrap();
        assert_eq!(res.locks.len(), 0);
        assert!(use_async_commit);
        assert!(commit_ts.is_none());
        let min_commit_ts = res.min_commit_ts;
        assert!(
            min_commit_ts > start_ts,
            "min_commit_ts({}) not greater than start_ts({})",
            min_commit_ts,
            start_ts
        );

        // The memory lock is not released so reading will encounter the lock.
        thread::sleep(Duration::from_millis(300));
        let err = block_on(storage.get(ctx.clone(), Key::from_raw(key), min_commit_ts.next()))
            .unwrap_err();
        expect_locked(err, key, start_ts);
        // Commit command will be blocked.
        let (tx, rx) = channel();
        storage
            .sched_txn_command(
                commands::Commit::new(
                    vec![Key::from_raw(key)],
                    start_ts,
                    min_commit_ts,
                    None,
                    ctx.clone(),
                ),
                Box::new(move |r| tx.send(r).unwrap()),
            )
            .unwrap();
        assert_eq!(
            rx.recv_timeout(Duration::from_millis(300)).unwrap_err(),
            RecvTimeoutError::Timeout
        );

        // Continue applying and then the commit command can continue.
        fail::remove(on_handle_apply);
        rx.recv_timeout(Duration::from_secs(5)).unwrap().unwrap();

        let got_value = block_on(storage.get(ctx, Key::from_raw(key), min_commit_ts.next()))
            .unwrap()
            .0;
        assert_eq!(got_value.unwrap().as_slice(), value);
    } else {
        assert_eq!(
            rx.recv_timeout(Duration::from_millis(300)).unwrap_err(),
            RecvTimeoutError::Timeout
        );

        fail::remove(on_handle_apply);
        let res = rx.recv_timeout(Duration::from_secs(5)).unwrap().unwrap();
        assert_eq!(res.locks.len(), 0);
        assert_eq!(res.min_commit_ts, 0.into());

        // Commit it.
        let commit_ts = commit_ts.unwrap().into();
        let (tx, rx) = channel();
        storage
            .sched_txn_command(
                commands::Commit::new(
                    vec![Key::from_raw(key)],
                    start_ts,
                    commit_ts,
                    None,
                    ctx.clone(),
                ),
                Box::new(move |r| tx.send(r).unwrap()),
            )
            .unwrap();
        rx.recv_timeout(Duration::from_secs(5)).unwrap().unwrap();

        let got_value = block_on(storage.get(ctx, Key::from_raw(key), commit_ts.next()))
            .unwrap()
            .0;
        assert_eq!(got_value.unwrap().as_slice(), value);
    }
}

#[test_case(test_raftstore::new_server_cluster)]
#[test_case(test_raftstore_v2::new_server_cluster)]
fn test_async_apply_prewrite() {
    let mut cluster = new_cluster(0, 1);
    cluster.run();

    let engine = cluster
        .sim
        .read()
        .unwrap()
        .storages
        .get(&1)
        .unwrap()
        .clone();
    let storage = TestStorageBuilderApiV1::from_engine_and_lock_mgr(engine, MockLockManager::new())
        .async_apply_prewrite(true)
        .build()
        .unwrap();

    let mut ctx = Context::default();
    ctx.set_region_id(1);
    ctx.set_region_epoch(cluster.get_region_epoch(1));
    ctx.set_peer(cluster.leader_of_region(1).unwrap());

    test_async_apply_prewrite_impl(
        &storage,
        ctx.clone(),
        b"key",
        b"value1",
        10,
        None,
        false,
        false,
        true,
        true,
    );
    test_async_apply_prewrite_impl(
        &storage,
        ctx.clone(),
        b"key",
        b"value2",
        20,
        None,
        true,
        false,
        true,
        true,
    );
    test_async_apply_prewrite_impl(
        &storage,
        ctx.clone(),
        b"key",
        b"value3",
        30,
        None,
        true,
        true,
        true,
        true,
    );
    test_async_apply_prewrite_impl(
        &storage,
        ctx.clone(),
        b"key",
        b"value1",
        40,
        Some(45),
        false,
        false,
        false,
        false,
    );
    test_async_apply_prewrite_impl(
        &storage,
        ctx.clone(),
        b"key",
        b"value2",
        50,
        Some(55),
        true,
        false,
        false,
        false,
    );
    test_async_apply_prewrite_impl(
        &storage,
        ctx,
        b"key",
        b"value3",
        60,
        Some(65),
        true,
        true,
        false,
        false,
    );
}

#[test_case(test_raftstore::new_server_cluster)]
#[test_case(test_raftstore_v2::new_server_cluster)]
fn test_async_apply_prewrite_fallback() {
    let mut cluster = new_cluster(0, 1);
    cluster.run();

    let engine = cluster
        .sim
        .read()
        .unwrap()
        .storages
        .get(&1)
        .unwrap()
        .clone();
    let storage = TestStorageBuilderApiV1::from_engine_and_lock_mgr(engine, MockLockManager::new())
        .async_apply_prewrite(true)
        .build()
        .unwrap();

    let mut ctx = Context::default();
    ctx.set_region_id(1);
    ctx.set_region_epoch(cluster.get_region_epoch(1));
    ctx.set_peer(cluster.leader_of_region(1).unwrap());

    let before_async_apply_prewrite_finish = "before_async_apply_prewrite_finish";
    let on_handle_apply = "on_handle_apply";

    fail::cfg(before_async_apply_prewrite_finish, "return()").unwrap();
    fail::cfg(on_handle_apply, "pause").unwrap();

    let (key, value) = (b"k1", b"v1");
    let (tx, rx) = channel();
    storage
        .sched_txn_command(
            commands::Prewrite::new(
                vec![Mutation::make_put(Key::from_raw(key), value.to_vec())],
                key.to_vec(),
                10.into(),
                0,
                false,
                1,
                0.into(),
                0.into(),
                Some(vec![]),
                false,
                AssertionLevel::Off,
                ctx.clone(),
            ),
            Box::new(move |r| tx.send(r).unwrap()),
        )
        .unwrap();

    assert_eq!(
        rx.recv_timeout(Duration::from_millis(200)).unwrap_err(),
        RecvTimeoutError::Timeout
    );

    fail::remove(on_handle_apply);

    let res = rx.recv().unwrap().unwrap();
    assert!(res.min_commit_ts > 10.into());

    fail::remove(before_async_apply_prewrite_finish);

    let (tx, rx) = channel();
    storage
        .sched_txn_command(
            commands::Commit::new(
                vec![Key::from_raw(key)],
                10.into(),
                res.min_commit_ts,
                None,
                ctx,
            ),
            Box::new(move |r| tx.send(r).unwrap()),
        )
        .unwrap();

    rx.recv_timeout(Duration::from_secs(5)).unwrap().unwrap();
}

fn test_async_apply_prewrite_1pc_impl<E: Engine, F: KvFormat>(
    storage: &Storage<E, MockLockManager, F>,
    ctx: Context,
    key: &[u8],
    value: &[u8],
    start_ts: u64,
    is_pessimistic: bool,
) {
    let on_handle_apply = "on_handle_apply";

    let start_ts = TimeStamp::from(start_ts);

    if is_pessimistic {
        let (tx, rx) = channel();
        storage
            .sched_txn_command(
                commands::AcquirePessimisticLock::new(
                    vec![],
                    false,
                    vec![(Key::from_raw(key), false, false)],
                    key.to_vec(),
                    start_ts,
                    0,
                    true,
                    start_ts,
                    None,
                    false,
                    0.into(),
                    false,
                    false,
                    false,
                    false,
                    ctx.clone(),
                ),
                Box::new(move |r| tx.send(r).unwrap()),
            )
            .unwrap();
        rx.recv_timeout(Duration::from_secs(5))
            .unwrap()
            .unwrap()
            .unwrap();
    }

    // Prewrite and block it at apply phase.
    fail::cfg(on_handle_apply, "pause").unwrap();
    let (tx, rx) = channel();
    if !is_pessimistic {
        storage
            .sched_txn_command(
                commands::Prewrite::new(
                    vec![Mutation::make_put(Key::from_raw(key), value.to_vec())],
                    key.to_vec(),
                    start_ts,
                    0,
                    false,
                    1,
                    0.into(),
                    0.into(),
                    None,
                    true,
                    AssertionLevel::Off,
                    ctx.clone(),
                ),
                Box::new(move |r| tx.send(r).unwrap()),
            )
            .unwrap();
    } else {
        storage
            .sched_txn_command(
                commands::PrewritePessimistic::new(
                    vec![(
                        Mutation::make_put(Key::from_raw(key), value.to_vec()),
                        DoPessimisticCheck,
                    )],
                    key.to_vec(),
                    start_ts,
                    0,
                    start_ts,
                    1,
                    0.into(),
                    0.into(),
                    None,
                    true,
                    AssertionLevel::Off,
                    vec![],
                    ctx.clone(),
                ),
                Box::new(move |r| tx.send(r).unwrap()),
            )
            .unwrap();
    }

    let res = rx.recv_timeout(Duration::from_secs(5)).unwrap().unwrap();
    assert_eq!(res.locks.len(), 0);
    assert!(res.one_pc_commit_ts > start_ts);
    let commit_ts = res.one_pc_commit_ts;

    let err = block_on(storage.get(ctx.clone(), Key::from_raw(key), commit_ts.next())).unwrap_err();
    expect_locked(err, key, start_ts);

    fail::remove(on_handle_apply);
    // The key may need some time to be applied.
    for retry in 0.. {
        let res = block_on(storage.get(ctx.clone(), Key::from_raw(key), commit_ts.next()));
        match res {
            Ok(v) => {
                assert_eq!(v.0.unwrap().as_slice(), value);
                break;
            }
            Err(e) => expect_locked(e, key, start_ts),
        }

        if retry > 20 {
            panic!("the key is not applied for too long time");
        }
        thread::sleep(Duration::from_millis(200));
    }
}

#[test_case(test_raftstore::new_server_cluster)]
#[test_case(test_raftstore_v2::new_server_cluster)]
fn test_async_apply_prewrite_1pc() {
    let mut cluster = new_cluster(0, 1);
    cluster.run();

    let engine = cluster
        .sim
        .read()
        .unwrap()
        .storages
        .get(&1)
        .unwrap()
        .clone();
    let storage = TestStorageBuilderApiV1::from_engine_and_lock_mgr(engine, MockLockManager::new())
        .async_apply_prewrite(true)
        .build()
        .unwrap();

    let mut ctx = Context::default();
    ctx.set_region_id(1);
    ctx.set_region_epoch(cluster.get_region_epoch(1));
    ctx.set_peer(cluster.leader_of_region(1).unwrap());

    test_async_apply_prewrite_1pc_impl(&storage, ctx.clone(), b"key", b"value1", 10, false);
    test_async_apply_prewrite_1pc_impl(&storage, ctx, b"key", b"value2", 20, true);
}

#[test_case(test_raftstore::new_server_cluster)]
#[test_case(test_raftstore_v2::new_server_cluster)]
fn test_atomic_cas_lock_by_latch() {
    let mut cluster = new_cluster(0, 1);
    cluster.run();

    let engine = cluster
        .sim
        .read()
        .unwrap()
        .storages
        .get(&1)
        .unwrap()
        .clone();
    let storage = TestStorageBuilderApiV1::from_engine_and_lock_mgr(engine, MockLockManager::new())
        .build()
        .unwrap();

    let mut ctx = Context::default();
    ctx.set_region_id(1);
    ctx.set_region_epoch(cluster.get_region_epoch(1));
    ctx.set_peer(cluster.leader_of_region(1).unwrap());

    let latch_acquire_success_fp = "txn_scheduler_acquire_success";
    let latch_acquire_fail_fp = "txn_scheduler_acquire_fail";
    let pending_cas_fp = "txn_commands_compare_and_swap";
    let wakeup_latch_fp = "txn_scheduler_try_to_wake_up";
    let acquire_flag = Arc::new(AtomicBool::new(false));
    let acquire_flag1 = acquire_flag.clone();
    let acquire_flag_fail = Arc::new(AtomicBool::new(false));
    let acquire_flag_fail1 = acquire_flag_fail.clone();
    let wakeup_latch_flag = Arc::new(AtomicBool::new(false));
    let wakeup1 = wakeup_latch_flag.clone();

    fail::cfg(pending_cas_fp, "pause").unwrap();
    fail::cfg_callback(latch_acquire_success_fp, move || {
        acquire_flag1.store(true, Ordering::Release);
    })
    .unwrap();
    fail::cfg_callback(latch_acquire_fail_fp, move || {
        acquire_flag_fail1.store(true, Ordering::Release);
    })
    .unwrap();
    fail::cfg_callback(wakeup_latch_fp, move || {
        wakeup1.store(true, Ordering::Release);
    })
    .unwrap();
    let (cb, f1) = paired_future_callback();
    storage
        .raw_compare_and_swap_atomic(
            ctx.clone(),
            "".to_string(),
            b"key".to_vec(),
            None,
            b"v1".to_vec(),
            0,
            cb,
            false,
        )
        .unwrap();
    thread::sleep(Duration::from_secs(1));
    assert!(acquire_flag.load(Ordering::Acquire));
    assert!(!acquire_flag_fail.load(Ordering::Acquire));
    acquire_flag.store(false, Ordering::Release);
    let (cb, f2) = paired_future_callback();
    storage
        .raw_compare_and_swap_atomic(
            ctx.clone(),
            "".to_string(),
            b"key".to_vec(),
            Some(b"v1".to_vec()),
            b"v2".to_vec(),
            0,
            cb,
            false,
        )
        .unwrap();
    thread::sleep(Duration::from_secs(1));
    assert!(acquire_flag_fail.load(Ordering::Acquire));
    assert!(!acquire_flag.load(Ordering::Acquire));
    fail::remove(pending_cas_fp);
    let _ = block_on(f1).unwrap();
    let (prev_val, succeed) = block_on(f2).unwrap().unwrap();
    assert!(wakeup_latch_flag.load(Ordering::Acquire));
    assert!(succeed);
    assert_eq!(prev_val, Some(b"v1".to_vec()));
    let f = storage.raw_get(ctx, "".to_string(), b"key".to_vec());
    let ret = block_on(f).unwrap().unwrap();
    assert_eq!(b"v2".to_vec(), ret);
}

#[test_case(test_raftstore::new_server_cluster)]
#[test_case(test_raftstore_v2::new_server_cluster)]
fn test_before_async_write_deadline() {
    let mut cluster = new_cluster(0, 1);
    cluster.run();

    let engine = cluster
        .sim
        .read()
        .unwrap()
        .storages
        .get(&1)
        .unwrap()
        .clone();
    let storage = TestStorageBuilderApiV1::from_engine_and_lock_mgr(engine, MockLockManager::new())
        .build()
        .unwrap();

    let mut ctx = Context::default();
    ctx.set_region_id(1);
    ctx.set_region_epoch(cluster.get_region_epoch(1));
    ctx.set_peer(cluster.leader_of_region(1).unwrap());
    ctx.max_execution_duration_ms = 200;
    let (tx, rx) = channel();
    fail::cfg("cleanup", "sleep(500)").unwrap();
    storage
        .sched_txn_command(
            commands::Rollback::new(vec![Key::from_raw(b"k")], 10.into(), ctx),
            Box::new(move |res: storage::Result<_>| {
                tx.send(res).unwrap();
            }),
        )
        .unwrap();

    assert!(matches!(
        rx.recv().unwrap(),
        Err(StorageError(box StorageErrorInner::DeadlineExceeded))
    ));
}

#[test_case(test_raftstore::new_server_cluster)]
#[test_case(test_raftstore_v2::new_server_cluster)]
fn test_deadline_exceeded_on_get_and_batch_get() {
    use tikv_util::time::Instant;
    use tracker::INVALID_TRACKER_TOKEN;

    let mut cluster = new_cluster(0, 1);
    cluster.run();

    let engine = cluster
        .sim
        .read()
        .unwrap()
        .storages
        .get(&1)
        .unwrap()
        .clone();
    let storage = TestStorageBuilderApiV1::from_engine_and_lock_mgr(engine, MockLockManager::new())
        .build()
        .unwrap();

    fail::cfg("after-snapshot", "sleep(100)").unwrap();
    let mut ctx = Context::default();
    ctx.set_region_id(1);
    ctx.set_region_epoch(cluster.get_region_epoch(1));
    ctx.set_peer(cluster.leader_of_region(1).unwrap());
    ctx.max_execution_duration_ms = 20;
    let f = storage.get(ctx.clone(), Key::from_raw(b"a"), 1.into());
    assert!(matches!(
        block_on(f),
        Err(StorageError(box StorageErrorInner::DeadlineExceeded))
    ));
    let f = storage.batch_get(ctx.clone(), vec![Key::from_raw(b"a")], 1.into(), false);
    assert!(matches!(
        block_on(f),
        Err(StorageError(box StorageErrorInner::DeadlineExceeded))
    ));

    let consumer = GetConsumer::new();
    let mut get_req = GetRequest::default();
    get_req.set_key(b"a".to_vec());
    get_req.set_version(1_u64);
    get_req.set_context(ctx.clone());
    block_on(storage.batch_get_command(
        vec![get_req],
        vec![1],
        vec![INVALID_TRACKER_TOKEN; 1],
        consumer.clone(),
        Instant::now(),
    ))
    .unwrap();
    let result = consumer.take_data();
    assert_eq!(1, result.len());
    assert!(matches!(
        result[0],
        Err(StorageError(box StorageErrorInner::DeadlineExceeded))
    ));
    fail::remove("after-snapshot");
}

#[test_case(test_raftstore::new_server_cluster)]
#[test_case(test_raftstore_v2::new_server_cluster)]
fn test_before_propose_deadline() {
    let mut cluster = new_cluster(0, 1);
    cluster.run();

    let engine = cluster.sim.read().unwrap().storages[&1].clone();
    let storage = TestStorageBuilderApiV1::from_engine_and_lock_mgr(engine, MockLockManager::new())
        .build()
        .unwrap();

    let mut ctx = Context::default();
    ctx.set_region_id(1);
    ctx.set_region_epoch(cluster.get_region_epoch(1));
    ctx.set_peer(cluster.leader_of_region(1).unwrap());
    ctx.max_execution_duration_ms = 200;
    let (tx, rx) = channel();
    fail::cfg("pause_on_peer_collect_message", "sleep(500)").unwrap();
    storage
        .sched_txn_command(
            commands::Rollback::new(vec![Key::from_raw(b"k")], 10.into(), ctx),
            Box::new(move |res: storage::Result<_>| {
                tx.send(res).unwrap();
            }),
        )
        .unwrap();
    let res = rx.recv().unwrap();
    assert!(
        matches!(
            res,
            Err(StorageError(box StorageErrorInner::Kv(KvError(box KvErrorInner::Request(_)))))
        ),
        "actual: {:?}",
        res
    );
}

#[test_case(test_raftstore::new_server_cluster)]
#[test_case(test_raftstore_v2::new_server_cluster)]
fn test_resolve_lock_deadline() {
    let mut cluster = new_cluster(0, 1);
    cluster.run();

    let engine = cluster.sim.read().unwrap().storages[&1].clone();
    let storage = TestStorageBuilderApiV1::from_engine_and_lock_mgr(engine, MockLockManager::new())
        .build()
        .unwrap();

    let mut ctx = Context::default();
    ctx.set_region_id(1);
    ctx.set_region_epoch(cluster.get_region_epoch(1));
    ctx.set_peer(cluster.leader_of_region(1).unwrap());

    // One resolve lock batch is 256 keys. So we need to prewrite more than that.
    let mutations = (1i32..300)
        .map(|i| {
            let data = i.to_le_bytes();
            Mutation::make_put(Key::from_raw(&data), data.to_vec())
        })
        .collect();
    let cmd = commands::Prewrite::new(
        mutations,
        1i32.to_le_bytes().to_vec(),
        10.into(),
        1,
        false,
        299,
        15.into(),
        20.into(),
        None,
        false,
        AssertionLevel::Off,
        ctx.clone(),
    );
    let (tx, rx) = channel();
    storage
        .sched_txn_command(
            cmd,
            Box::new(move |res: storage::Result<_>| {
                tx.send(res).unwrap();
            }),
        )
        .unwrap();
    rx.recv().unwrap().unwrap();

    // Resolve lock, this needs two rounds, two process_read and two process_write.
    // So it needs more than 400ms. It will exceed the deadline.
    ctx.max_execution_duration_ms = 300;
    fail::cfg("txn_before_process_read", "1*sleep(100)->sleep(200)").unwrap();
    fail::cfg("txn_before_process_write", "1*sleep(100)->sleep(500)").unwrap();
    let (tx, rx) = channel();
    let mut txn_status = HashMap::default();
    txn_status.insert(TimeStamp::new(10), TimeStamp::new(0));
    storage
        .sched_txn_command(
            commands::ResolveLockReadPhase::new(txn_status, None, ctx),
            Box::new(move |res: storage::Result<_>| {
                tx.send(res).unwrap();
            }),
        )
        .unwrap();
    assert!(matches!(
        rx.recv().unwrap(),
        Err(StorageError(box StorageErrorInner::DeadlineExceeded))
    ));
}

/// Checks if concurrent transaction works correctly during shutdown.
///
/// During shutdown, all pending writes will fail with error so its latch will
/// be released. Then other writes in the latch queue will be continued to be
/// processed, which can break the correctness of latch: underlying command
/// result is always determined, it should be either always success written or
/// never be written.
#[test]
fn test_mvcc_concurrent_commit_and_rollback_at_shutdown() {
    let (mut cluster, mut client, mut ctx) = must_new_cluster_and_kv_client_mul(3);
    let k = b"key".to_vec();
    // Use big value to force it in default cf.
    let v = vec![0; 10240];

    let mut ts = 0;

    // Prewrite
    ts += 1;
    let prewrite_start_version = ts;
    let mut mutation = kvrpcpb::Mutation::default();
    mutation.set_op(Op::Put);
    mutation.set_key(k.clone());
    mutation.set_value(v.clone());
    must_kv_prewrite(
        &client,
        ctx.clone(),
        vec![mutation],
        k.clone(),
        prewrite_start_version,
    );

    // So all following operation will not be committed by this leader.
    let leader_fp = "before_leader_handle_committed_entries";
    fail::cfg(leader_fp, "pause").unwrap();

    // Commit
    ts += 1;
    let commit_version = ts;
    let mut commit_req = CommitRequest::default();
    commit_req.set_context(ctx.clone());
    commit_req.start_version = prewrite_start_version;
    commit_req.mut_keys().push(k.clone());
    commit_req.commit_version = commit_version;
    let _commit_resp = client.kv_commit_async(&commit_req).unwrap();

    // Rollback
    let rollback_start_version = prewrite_start_version;
    let mut rollback_req = BatchRollbackRequest::default();
    rollback_req.set_context(ctx.clone());
    rollback_req.start_version = rollback_start_version;
    rollback_req.mut_keys().push(k.clone());
    let _rollback_resp = client.kv_batch_rollback_async(&rollback_req).unwrap();

    // Sleep some time to make sure both commit and rollback are queued in latch.
    thread::sleep(Duration::from_millis(100));
    let shutdown_fp = "after_shutdown_apply";
    fail::cfg_callback(shutdown_fp, move || {
        fail::remove(leader_fp);
        // Sleep some time to ensure all logs can be replicated.
        thread::sleep(Duration::from_millis(300));
    })
    .unwrap();
    let mut leader = cluster.leader_of_region(1).unwrap();
    cluster.stop_node(leader.get_store_id());

    // So a new leader should be elected.
    cluster.must_put(b"k2", b"v2");
    leader = cluster.leader_of_region(1).unwrap();
    ctx.set_peer(leader.clone());
    let env = Arc::new(Environment::new(1));
    let channel =
        ChannelBuilder::new(env).connect(&cluster.sim.rl().get_addr(leader.get_store_id()));
    client = TikvClient::new(channel);

    // The first request is commit, the second is rollback, the first one should
    // succeed.
    ts += 1;
    let get_version = ts;
    let mut get_req = GetRequest::default();
    get_req.set_context(ctx);
    get_req.key = k;
    get_req.version = get_version;
    let get_resp = client.kv_get(&get_req).unwrap();
    assert!(
        !get_resp.has_region_error() && !get_resp.has_error(),
        "{:?}",
        get_resp
    );
    assert_eq!(get_resp.value, v);
}

#[test_case(test_raftstore::new_server_cluster)]
#[test_case(test_raftstore_v2::new_server_cluster)]
fn test_raw_put_deadline() {
    let deadline_fp = "deadline_check_fail";
    let mut cluster = new_cluster(0, 1);
    cluster.run();
    let region = cluster.get_region(b"");
    let leader = region.get_peers()[0].clone();

    let env = Arc::new(Environment::new(1));
    let channel =
        ChannelBuilder::new(env).connect(&cluster.sim.rl().get_addr(leader.get_store_id()));
    let client = TikvClient::new(channel);

    let mut ctx = Context::default();
    ctx.set_region_id(region.get_id());
    ctx.set_region_epoch(region.get_region_epoch().clone());
    ctx.set_peer(leader);

    let mut put_req = RawPutRequest::default();
    put_req.set_context(ctx);
    put_req.key = b"k3".to_vec();
    put_req.value = b"v3".to_vec();
    fail::cfg(deadline_fp, "return()").unwrap();
    let put_resp = client.raw_put(&put_req).unwrap();
    assert!(put_resp.has_region_error(), "{:?}", put_resp);
    must_get_none(&cluster.get_engine(1), b"k3");

    fail::remove(deadline_fp);
    let put_resp = client.raw_put(&put_req).unwrap();
    assert!(!put_resp.has_region_error(), "{:?}", put_resp);
    must_get_equal(&cluster.get_engine(1), b"k3", b"v3");
}

#[test]
#[allow(unused)]
fn test_shared_exclusive_lock_conflict() {
    let storage = TestStorageBuilderApiV1::new(MockLockManager::new())
        .build()
        .unwrap();
    let shared_key = b"shared-lock-key".to_vec();
    let pk = b"shared-lock-pk".to_vec();

    let acquire_lock = |start_ts: u64, is_shared_lock: bool| {
        let (done_tx, done_rx) = channel();
        storage
            .sched_txn_command(
                new_acquire_pessimistic_lock_command_with_pk_with_shared(
                    vec![(Key::from_raw(&shared_key), false, is_shared_lock)],
                    Some(&pk),
                    start_ts,
                    start_ts,
                    false,
                    false,
                ),
                Box::new(
                    move |res: storage::Result<
                        std::result::Result<PessimisticLockResults, StorageError>,
                    >| done_tx.send(res).unwrap(),
                ),
            )
            .unwrap();
        done_rx
    };

    let prewrite = |start_ts: u64, is_shared: bool| {
        let (done_tx, done_rx) = channel::<i32>();
        storage
            .sched_txn_command(
                commands::PrewritePessimistic::new(
                    vec![(
                        if is_shared {
                            Mutation::make_shared_lock(Key::from_raw(&shared_key))
                        } else {
                            Mutation::make_lock(Key::from_raw(&shared_key))
                        },
                        DoPessimisticCheck,
                    )],
                    pk.clone(),
                    start_ts.into(),
                    3000,
                    start_ts.into(),
                    1,
                    TimeStamp::default(),
                    TimeStamp::default(),
                    None,
                    false,
                    AssertionLevel::Off,
                    vec![],
                    Context::default(),
                ),
                expect_ok_callback(done_tx, 0),
            )
            .unwrap();
        done_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    };

    let prewrite_optimistic = |start_ts: u64| {
        let (done_tx, done_rx) = channel();
        storage
            .sched_txn_command(
                commands::Prewrite::new(
                    vec![Mutation::make_lock(Key::from_raw(&shared_key))],
                    pk.clone(),
                    start_ts.into(),
                    3000,
                    false,
                    1,
                    TimeStamp::default(),
                    TimeStamp::default(),
                    None,
                    false,
                    AssertionLevel::Off,
                    Context::default(),
                ),
                Box::new(move |res: storage::Result<PrewriteResult>| done_tx.send(res).unwrap()),
            )
            .unwrap();
        done_rx.recv_timeout(Duration::from_secs(5)).unwrap()
    };

    let commit = |start_ts: u64, commit_ts: u64| {
        let (done_tx, done_rx) = channel::<i32>();
        storage
            .sched_txn_command(
                commands::Commit::new(
                    vec![Key::from_raw(&shared_key)],
                    start_ts.into(),
                    commit_ts.into(),
                    None,
                    Context::default(),
                ),
                expect_ok_callback(done_tx, 0),
            )
            .unwrap();
        done_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    };

    let load_shared_lock = || {
        let mut engine = storage.get_engine();
        let snapshot = engine.snapshot(Default::default()).unwrap();
        let mut reader = MvccReader::new(snapshot, None, true);
        match reader
            .load_lock(&Key::from_raw(&shared_key))
            .unwrap()
            .expect("shared lock should exist")
        {
            tikv_util::Either::Right(shared_locks) => shared_locks,
            tikv_util::Either::Left(_) => panic!("expected shared locks, found exclusive lock"),
        }
    };

    acquire_lock(10, true).recv().unwrap().unwrap();
    let mut shared_lock = load_shared_lock();
    assert_eq!(shared_lock.len(), 1);
    assert!(
        shared_lock
            .get_lock(&TimeStamp::from(10))
            .unwrap()
            .is_some()
    );

    // A different transaction should be merged into the same shared lock entry.
    acquire_lock(20, true).recv().unwrap().unwrap();
    let mut shared_lock = load_shared_lock();
    assert_eq!(shared_lock.len(), 2);
    assert!(
        shared_lock
            .get_lock(&TimeStamp::from(10))
            .unwrap()
            .is_some()
    );
    assert!(
        shared_lock
            .get_lock(&TimeStamp::from(20))
            .unwrap()
            .is_some()
    );

    // Exclusive lock gets KeyIsLocked immediately at first time. It sets the shared
    // lock shrink-only.
    let exclusive_lock = acquire_lock(30, false);
    let err = exclusive_lock
        .recv_timeout(Duration::from_millis(100))
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert!(matches!(
        err,
        storage::Error(box ErrorInner::Txn(TxnError(box TxnErrorInner::Mvcc(mvcc::Error(
            box mvcc::ErrorInner::KeyIsLocked { .. },
        )))))
    ));

    // Exclusive lock is blocked by shrink-only shared lock when re-acquiring.
    let exclusive_lock = acquire_lock(30, false);
    exclusive_lock
        .recv_timeout(Duration::from_millis(100))
        .unwrap_err();

    // New shared lock is also blocked by shrink-only shared lock.
    let shared_lock = acquire_lock(40, true);
    shared_lock
        .recv_timeout(Duration::from_millis(100))
        .unwrap_err();

    // Previous lock requests are still blocked.
    exclusive_lock
        .recv_timeout(Duration::from_millis(100))
        .unwrap_err();
    shared_lock
        .recv_timeout(Duration::from_millis(100))
        .unwrap_err();

    prewrite(10, true);
    prewrite(20, true);
    commit(10, 15);
    commit(20, 25);

    // acquire pessimistic lock return conflict after all shared lock txns are
    // committed.
    assert!(matches!(
        exclusive_lock
            .recv_timeout(Duration::from_millis(100))
            .unwrap()
            .unwrap_err(),
        storage::Error(box ErrorInner::Txn(TxnError(box TxnErrorInner::Mvcc(mvcc::Error(
            box mvcc::ErrorInner::WriteConflict { .. },
        ))))),
    ));

    // acquire pessimistic lock again after exclusive lock failed.
    acquire_lock(40, false)
        .recv_timeout(Duration::from_secs(5))
        .unwrap()
        .unwrap();

    // shared locks should be blocked by exclusive lock.
    let shared_lock1 = acquire_lock(50, true);
    let shared_lock2 = acquire_lock(60, true);
    shared_lock1
        .recv_timeout(Duration::from_millis(100))
        .unwrap_err();
    shared_lock2
        .recv_timeout(Duration::from_millis(100))
        .unwrap_err();

    prewrite(40, false);
    commit(40, 70);

    // acquire shared lock return conflict after exclusive lock is committed.
    for shared_lock in &[shared_lock1, shared_lock2] {
        assert!(matches!(
            shared_lock
                .recv_timeout(Duration::from_millis(100))
                .unwrap()
                .unwrap_err(),
            storage::Error(box ErrorInner::Txn(TxnError(box TxnErrorInner::Mvcc(mvcc::Error(
                box mvcc::ErrorInner::WriteConflict { .. },
            ))))),
        ));
    }

    // Now exclusive lock is committed, new shared locks can be acquired.
    acquire_lock(80, true).recv().unwrap().unwrap();
    acquire_lock(90, true).recv().unwrap().unwrap();
    acquire_lock(100, true).recv().unwrap().unwrap();
    prewrite(90, true);
    commit(90, 120);
    prewrite(100, true);

    // start_ts  status
    // 80        shared pessimistic lock
    // 90        committed
    // 100       shared prewrite lock
    let prewrite_result = prewrite_optimistic(110).unwrap();
    assert_eq!(prewrite_result.locks.len(), 1);
    match prewrite_result.locks[0].as_ref().unwrap_err() {
        storage::Error(box ErrorInner::Txn(TxnError(box TxnErrorInner::Mvcc(mvcc::Error(
            box mvcc::ErrorInner::KeyIsLocked(lock),
        ))))) => {
            assert_eq!(lock.get_lock_type(), kvrpcpb::Op::SharedLock);
            let shared_lock_infos = lock.get_shared_lock_infos();
            assert_eq!(shared_lock_infos.len(), 2);
            for shared_lock in shared_lock_infos {
                assert_eq!(shared_lock.get_key(), &shared_key);
                assert_eq!(shared_lock.get_primary_lock(), &pk);
                let start_ts = shared_lock.get_lock_version();
                assert!([80, 100].contains(&start_ts));
                assert_eq!(
                    shared_lock.get_lock_type(),
                    match start_ts {
                        80 => kvrpcpb::Op::PessimisticLock,
                        100 => kvrpcpb::Op::Lock,
                        _ => unreachable!(),
                    }
                );
            }
        }
        other => panic!("unexpected lock error: {:?}", other),
    }
}

#[test]
#[allow(unused)]
fn test_resolve_shared_locks() {
    let storage = TestStorageBuilderApiV1::new(MockLockManager::new())
        .build()
        .unwrap();
    let shared_key = b"resolve-shared-lock".to_vec();
    let pk = b"resolve-shared-lock-pk".to_vec();

    let acquire_lock = |start_ts: u64, is_shared: bool| {
        let (done_tx, done_rx) = channel();
        storage
            .sched_txn_command(
                new_acquire_pessimistic_lock_command_with_pk_with_shared(
                    vec![(Key::from_raw(&shared_key), false, is_shared)],
                    Some(&pk.clone()),
                    start_ts,
                    start_ts,
                    false,
                    false,
                ),
                Box::new(
                    move |res: storage::Result<
                        std::result::Result<PessimisticLockResults, StorageError>,
                    >| done_tx.send(res).unwrap(),
                ),
            )
            .unwrap();
        done_rx
    };

    for ts in [10, 20] {
        acquire_lock(ts, true).recv().unwrap().unwrap();
    }

    // Try to acquire exclusive lock first time, which turns shared locks into
    // shrink-only and receives KeyIsLocked immediately.
    let exclusive_lock = acquire_lock(30, false);
    let err = exclusive_lock
        .recv_timeout(Duration::from_millis(100))
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert!(matches!(
        err,
        storage::Error(box ErrorInner::Txn(TxnError(box TxnErrorInner::Mvcc(mvcc::Error(
            box mvcc::ErrorInner::KeyIsLocked { .. },
        )))))
    ));

    // Try to acquire exclusive lock again, which will be blocked by shrink-only
    // shared locks.
    let exclusive_lock = acquire_lock(30, false);
    exclusive_lock.try_recv().unwrap_err();

    let load_lock = || {
        let snapshot = storage.get_engine().snapshot(Default::default()).unwrap();
        let mut reader = MvccReader::new(snapshot, None, true);
        reader.load_lock(&Key::from_raw(&shared_key)).unwrap()
    };

    let mut shared_locks = match load_lock().unwrap() {
        Either::Right(shared_locks) => shared_locks,
        _ => panic!("expected SharedLocks"),
    };
    assert_eq!(shared_locks.len(), 2);

    let resolve_lock = |txn_status: HashMap<TimeStamp, TimeStamp>,
                        key_locks: Vec<(Key, txn_types::Lock)>| {
        let (tx, rx) = channel();
        storage
            .sched_txn_command(
                commands::ResolveLock::new(txn_status, None, key_locks, Context::default()),
                expect_ok_callback(tx, 0),
            )
            .unwrap();
        rx.recv_timeout(Duration::from_secs(5)).unwrap();
    };

    let mut txn_status = HashMap::default();
    txn_status.insert(TimeStamp::from(10), 0.into());
    resolve_lock(
        txn_status,
        vec![(
            Key::from_raw(&shared_key),
            shared_locks.get_lock(&10.into()).unwrap().unwrap().clone(),
        )],
    );
    let mut shared_locks = match load_lock().unwrap() {
        Either::Right(shared_locks) => shared_locks,
        _ => panic!("expected SharedLocks"),
    };
    assert_eq!(shared_locks.len(), 1);
    assert!(shared_locks.contains_start_ts(20.into()));
    exclusive_lock.try_recv().unwrap_err();

    let mut txn_status = HashMap::default();
    txn_status.insert(TimeStamp::from(20), 0.into());
    resolve_lock(
        txn_status,
        vec![(
            Key::from_raw(&shared_key),
            shared_locks.get_lock(&20.into()).unwrap().unwrap().clone(),
        )],
    );
    assert!(load_lock().is_none());
    exclusive_lock.try_recv().unwrap();
}

#[test]
fn test_scan_lock_shared_lock_infos_filtered_by_max_ts() {
    let storage = TestStorageBuilderApiV1::new(MockLockManager::new())
        .build()
        .unwrap();
    let key = b"scan-shared-lock-key".to_vec();
    let pk = b"scan-shared-lock-pk".to_vec();

    let pessimistic_lock_shared_lock = |start_ts: u64| {
        let (done_tx, done_rx) = channel();
        storage
            .sched_txn_command(
                new_acquire_pessimistic_lock_command_with_pk_with_shared(
                    vec![(Key::from_raw(&key), false, true)],
                    Some(&pk),
                    start_ts,
                    start_ts + 1,
                    false,
                    false,
                ),
                Box::new(
                    move |res: storage::Result<
                        std::result::Result<PessimisticLockResults, StorageError>,
                    >| done_tx.send(res).unwrap(),
                ),
            )
            .unwrap();
        done_rx
            .recv_timeout(Duration::from_secs(5))
            .unwrap()
            .unwrap()
            .unwrap();
    };

    let prewrite_shared_lock = |start_ts: u64| {
        let (done_tx, done_rx) = channel::<i32>();
        storage
            .sched_txn_command(
                commands::PrewritePessimistic::new(
                    vec![(
                        Mutation::make_shared_lock(Key::from_raw(&key)),
                        DoPessimisticCheck,
                    )],
                    pk.clone(),
                    start_ts.into(),
                    3000,
                    (start_ts + 1).into(),
                    1,
                    TimeStamp::default(),
                    TimeStamp::default(),
                    None,
                    false,
                    AssertionLevel::Off,
                    vec![],
                    Context::default(),
                ),
                expect_ok_callback(done_tx, 0),
            )
            .unwrap();
        done_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    };

    let scan_lock_start_ts_set = |max_ts: u64| -> Vec<(u64, Op)> {
        let mut locks = block_on(storage.scan_lock(
            Context::default(),
            max_ts.into(),
            Some(Key::from_raw(&key)),
            None,
            100,
        ))
        .unwrap();
        assert_eq!(locks.len(), 1);
        let lock = locks.pop().unwrap();
        assert_eq!(lock.get_key(), &key);
        assert_eq!(lock.get_lock_type(), Op::SharedLock);
        let mut start_ts_set: Vec<_> = lock
            .get_shared_lock_infos()
            .iter()
            .map(|l| (l.get_lock_version(), l.get_lock_type()))
            .collect();
        start_ts_set.sort_by_key(|(ts, _)| *ts);
        start_ts_set
    };

    pessimistic_lock_shared_lock(10);
    pessimistic_lock_shared_lock(20);
    pessimistic_lock_shared_lock(30);

    assert_eq!(scan_lock_start_ts_set(15), vec![(10, Op::PessimisticLock)]);
    assert_eq!(
        scan_lock_start_ts_set(25),
        vec![(10, Op::PessimisticLock), (20, Op::PessimisticLock)]
    );
    assert_eq!(
        scan_lock_start_ts_set(35),
        vec![
            (10, Op::PessimisticLock),
            (20, Op::PessimisticLock),
            (30, Op::PessimisticLock)
        ]
    );

    prewrite_shared_lock(10);
    prewrite_shared_lock(20);
    prewrite_shared_lock(30);

    assert_eq!(scan_lock_start_ts_set(15), vec![(10, Op::Lock)]);
    assert_eq!(
        scan_lock_start_ts_set(25),
        vec![(10, Op::Lock), (20, Op::Lock)]
    );
    assert_eq!(
        scan_lock_start_ts_set(35),
        vec![(10, Op::Lock), (20, Op::Lock), (30, Op::Lock)]
    );
}

// This test verifies that when a resumable pessimistic lock request
// (allow_lock_with_conflict=true) is woken up and then encounters a shared lock
// during AcquirePessimisticLockResumed execution, the scheduler returns
// KeyIsLocked error directly instead of waiting again.
//
// The test scenario:
// 1. T1 acquires an exclusive lock
// 2. T2 (legacy, non-resumable) tries to acquire exclusive lock, gets blocked
// 3. T3 (resumable) tries to acquire exclusive lock, gets blocked behind T2
// 4. Release T1's lock -> T2 wakes up (WriteConflict), delayed wake up
//    scheduled for T3
// 5. T4 acquires a shared lock on the same key
// 6. T3 wakes up via AcquirePessimisticLockResumed, encounters T4's shared lock
// 7. T3 receives KeyIsLocked error (instead of waiting or panicking)
#[test]
fn test_resumable_pessimistic_lock_encounters_shared_lock_returns_error() {
    let lock_mgr = MockLockManager::new();
    let storage = TestStorageBuilderApiV1::new(lock_mgr.clone())
        .wake_up_delay_duration(100)
        .build()
        .unwrap();

    let key = b"shared-lock-key".to_vec();
    let pk = b"shared-lock-pk".to_vec();

    // Set up failpoint to pause before AcquirePessimisticLockResumed executes
    fail::cfg("lock_waiting_queue_before_delayed_notify_all", "pause").unwrap();

    let (resume_tx, resume_rx) = channel();
    let (resume_continue_tx, resume_continue_rx) = channel();
    let resume_tx = Mutex::new(resume_tx);
    let resume_continue_rx = Mutex::new(resume_continue_rx);
    fail::cfg_callback(
        "acquire_pessimistic_lock_resumed_before_process_write",
        move || {
            // Notify that the failpoint is reached, and block until it receives a continue
            // signal.
            resume_tx.lock().unwrap().send(()).unwrap();
            resume_continue_rx.lock().unwrap().recv().unwrap();
        },
    )
    .unwrap();

    // Helper to acquire a shared or exclusive pessimistic lock.
    let acquire_lock = |start_ts: u64, is_shared_lock: bool| {
        let (done_tx, done_rx) = channel();
        storage
            .sched_txn_command(
                new_acquire_pessimistic_lock_command_with_pk_with_shared(
                    vec![(Key::from_raw(&key), false, is_shared_lock)],
                    Some(&pk),
                    start_ts,
                    start_ts,
                    false,
                    false,
                ),
                Box::new(
                    move |res: storage::Result<
                        std::result::Result<PessimisticLockResults, StorageError>,
                    >| done_tx.send(res).unwrap(),
                ),
            )
            .unwrap();
        done_rx
    };

    // Helper to acquire an exclusive lock with allow_lock_with_conflict=true.
    let acquire_resumable_exclusive_lock = |start_ts: u64| {
        let (done_tx, done_rx) = channel();
        storage
            .sched_txn_command(
                new_acquire_pessimistic_lock_command_with_pk_with_shared(
                    vec![(Key::from_raw(&key), false, false)],
                    Some(&pk),
                    start_ts,
                    start_ts,
                    false,
                    false,
                )
                .allow_lock_with_conflict(true),
                Box::new(
                    move |res: storage::Result<
                        std::result::Result<PessimisticLockResults, StorageError>,
                    >| done_tx.send(res).unwrap(),
                ),
            )
            .unwrap();
        done_rx
    };

    // Step 1: T1 acquires an exclusive lock.
    let _t1 = acquire_lock(10, false).recv().unwrap().unwrap();

    // Step 2: T2 (legacy) tries to acquire an exclusive lock, gets blocked.
    let (tx_t2, rx_t2) = channel();
    storage
        .sched_txn_command(
            new_acquire_pessimistic_lock_command_with_pk_with_shared(
                vec![(Key::from_raw(&key), false, false)],
                Some(&pk),
                11,
                11,
                false,
                false,
            ),
            expect_fail_callback(tx_t2, 0, |e| match e {
                StorageError(box StorageErrorInner::Txn(TxnError(box TxnErrorInner::Mvcc(
                    MvccError(box MvccErrorInner::WriteConflict { .. }),
                )))) => (),
                e => panic!("unexpected error chain: {:?}", e),
            }),
        )
        .unwrap();
    rx_t2.recv_timeout(Duration::from_millis(50)).unwrap_err();

    // Step 3: T3 (resumable) tries to acquire an exclusive lock, gets blocked.
    let rx_t3 = acquire_resumable_exclusive_lock(12);
    rx_t3.recv_timeout(Duration::from_millis(50)).unwrap_err();

    // Step 4: Release T1's exclusive lock.
    // This will wake up T2 (legacy) first, and schedule delayed wake up for T3.
    delete_pessimistic_lock(&storage, Key::from_raw(&key), 10, 10);
    rx_t2.recv_timeout(Duration::from_secs(1)).unwrap();

    // Step 5: T4 acquires a shared lock before T3 resumes.
    // (The key is unlocked at this point since T2 got WriteConflict error)
    let _t4 = acquire_lock(40, true).recv().unwrap().unwrap();

    // Step 6: Remove the pause to allow delayed wake up, T3 will be woken up
    // via AcquirePessimisticLockResumed.
    fail::remove("lock_waiting_queue_before_delayed_notify_all");
    resume_rx.recv().unwrap();

    // Step 7: Now T3's AcquirePessimisticLockResumed is about to execute.
    // When it runs, it will encounter T4's shared lock and return KeyIsLocked
    // error.
    fail::remove("acquire_pessimistic_lock_resumed_before_process_write");
    resume_continue_tx.send(()).unwrap();

    // T3 should receive KeyIsLocked error for the shared lock.
    let res = rx_t3.recv_timeout(Duration::from_secs(5)).unwrap();
    let res = res.unwrap().unwrap();
    assert_eq!(res.0.len(), 1);
    let err = res.0[0].unwrap_err();
    assert!(
        matches!(
            err.inner(),
            StorageErrorInner::Txn(TxnError(box TxnErrorInner::Mvcc(MvccError(
                box MvccErrorInner::KeyIsLocked(lock_info)
            )))) if lock_info.get_lock_type() == Op::SharedLock
        ),
        "expected KeyIsLocked error with SharedLock type, got: {:?}",
        err
    );
}
