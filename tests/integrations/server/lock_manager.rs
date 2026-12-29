// Copyright 2019 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    sync::{
        Arc, mpsc,
        mpsc::{RecvTimeoutError, TryRecvError},
    },
    thread,
    time::Duration,
};

use grpcio::{ChannelBuilder, Environment};
use kvproto::{
    kvrpcpb::*,
    metapb::{Peer, Region},
    tikvpb::TikvClient,
};
use test_raftstore::*;
use tikv_util::{HandyRwLock, config::ReadableDuration};

fn deadlock(client: &TikvClient, ctx: Context, key1: &[u8], ts: u64) -> bool {
    let key1 = key1.to_vec();
    let mut key2 = key1.clone();
    key2.push(0);
    must_kv_pessimistic_lock(client, ctx.clone(), key1.clone(), ts);
    must_kv_pessimistic_lock(client, ctx.clone(), key2.clone(), ts + 1);

    let (client_clone, mut ctx_clone, key1_clone) = (client.clone(), ctx.clone(), key1.clone());
    let handle = thread::spawn(move || {
        // `resource_group_tag` is set to check if the wait chain reported by the
        // deadlock error carries the correct information.
        ctx_clone.set_resource_group_tag(b"tag1".to_vec());
        let resp = kv_pessimistic_lock(
            &client_clone,
            ctx_clone,
            vec![key1_clone],
            ts + 1,
            ts + 1,
            false,
        );
        assert_eq!(resp.errors.len(), 1);
        assert!(resp.errors[0].has_locked(), "{:?}", resp.errors[0]);
    });
    // Sleep to make sure txn(ts+1) is waiting for txn(ts)
    thread::sleep(Duration::from_millis(300));
    let mut ctx2 = ctx.clone();
    ctx2.set_resource_group_tag(b"tag2".to_vec());
    let resp = kv_pessimistic_lock(client, ctx2, vec![key2.clone()], ts, ts, false);
    handle.join().unwrap();

    // Clean up

    must_kv_pessimistic_rollback(client, ctx.clone(), key1.clone(), ts, ts);
    must_kv_pessimistic_rollback(client, ctx, key2.clone(), ts + 1, ts + 1);

    assert_eq!(resp.errors.len(), 1);
    if resp.errors[0].has_deadlock() {
        let wait_chain = resp.errors[0].get_deadlock().get_wait_chain();
        assert_eq!(wait_chain[0].get_txn(), ts + 1);
        assert_eq!(wait_chain[0].get_wait_for_txn(), ts);
        assert_eq!(wait_chain[0].get_key(), key1.as_slice());
        assert_eq!(wait_chain[0].get_resource_group_tag(), b"tag1");
        assert_eq!(wait_chain[1].get_txn(), ts);
        assert_eq!(wait_chain[1].get_wait_for_txn(), ts + 1);
        assert_eq!(wait_chain[1].get_key(), key2.as_slice());
        assert_eq!(wait_chain[1].get_resource_group_tag(), b"tag2");
    }
    resp.errors[0].has_deadlock()
}

fn kv_shared_pessimistic_lock(
    client: &TikvClient,
    ctx: Context,
    keys: Vec<Vec<u8>>,
    ts: u64,
    for_update_ts: u64,
) -> PessimisticLockResponse {
    let mut req = PessimisticLockRequest::default();
    req.set_context(ctx);
    let primary = keys[0].clone();
    let mut mutations = vec![];
    for key in keys {
        let mut mutation = Mutation::default();
        mutation.set_op(Op::SharedPessimisticLock);
        mutation.set_key(key);
        mutations.push(mutation);
    }
    req.set_mutations(mutations.into());
    req.primary_lock = primary;
    req.start_version = ts;
    req.for_update_ts = for_update_ts;
    req.lock_ttl = 20;
    req.is_first_lock = false;
    req.return_values = false;
    client.kv_pessimistic_lock(&req).unwrap()
}

pub(super) fn must_kv_shared_pessimistic_lock(
    client: &TikvClient,
    ctx: Context,
    key: Vec<u8>,
    ts: u64,
) {
    let resp = kv_shared_pessimistic_lock(client, ctx.clone(), vec![key], ts, ts);
    assert!(
        !resp.has_region_error(),
        "{:?}, ctx:{:?}",
        resp.get_region_error(),
        ctx
    );
    assert!(resp.errors.is_empty(), "{:?}", resp.get_errors());
}

fn async_pessimistic_lock_resumable(
    client: Arc<TikvClient>,
    ctx: Context,
    key: &[u8],
    ts: u64,
) -> mpsc::Receiver<PessimisticLockResponse> {
    async_pessimistic_lock_resumable_timeout(client, ctx, key, ts, 1000)
}

fn async_pessimistic_lock_resumable_timeout(
    client: Arc<TikvClient>,
    ctx: Context,
    key: &[u8],
    ts: u64,
    wait_timeout_ms: i64,
) -> mpsc::Receiver<PessimisticLockResponse> {
    let (tx, rx) = mpsc::channel();
    let key = vec![key.to_vec()];
    thread::spawn(move || {
        let resp = kv_pessimistic_lock_resumable(
            &client,
            ctx,
            key,
            ts,
            ts,
            Some(wait_timeout_ms),
            false,
            false,
        );
        tx.send(resp).unwrap();
    });
    rx
}

fn build_leader_client(cluster: &mut Cluster<ServerCluster>, key: &[u8]) -> (TikvClient, Context) {
    let region_id = cluster.get_region_id(key);
    let leader = cluster.leader_of_region(region_id).unwrap();
    let epoch = cluster.get_region_epoch(region_id);

    let env = Arc::new(Environment::new(1));
    let channel =
        ChannelBuilder::new(env).connect(&cluster.sim.rl().get_addr(leader.get_store_id()));
    let client = TikvClient::new(channel);

    let mut ctx = Context::default();
    ctx.set_region_id(region_id);
    ctx.set_peer(leader);
    ctx.set_region_epoch(epoch);

    (client, ctx)
}

/// Creates a deadlock on the store containing key.
fn must_detect_deadlock(cluster: &mut Cluster<ServerCluster>, key: &[u8], ts: u64) {
    // Sometimes, deadlocks can't be detected at once due to leader change, but it
    // will be detected.
    for _ in 0..5 {
        let (client, ctx) = build_leader_client(cluster, key);
        if deadlock(&client, ctx, key, ts) {
            return;
        }
    }
    panic!("failed to detect deadlock");
}

fn deadlock_detector_leader_must_be(cluster: &mut Cluster<ServerCluster>, store_id: u64) {
    let leader_region = cluster.get_region(b"");
    assert_eq!(
        cluster
            .leader_of_region(leader_region.get_id())
            .unwrap()
            .get_store_id(),
        store_id
    );
    let leader_peer = find_peer_of_store(&leader_region, store_id);
    cluster
        .pd_client
        .region_leader_must_be(leader_region.get_id(), leader_peer);
}

fn must_transfer_leader(cluster: &mut Cluster<ServerCluster>, region_key: &[u8], store_id: u64) {
    let region = cluster.get_region(region_key);
    let target_peer = find_peer_of_store(&region, store_id);
    cluster.must_transfer_leader(region.get_id(), target_peer.clone());
    cluster
        .pd_client
        .region_leader_must_be(region.get_id(), target_peer);
    cluster.must_put(region_key, b"v");
}

/// Transfers the region containing region_key from source store to target peer.
///
/// REQUIRE: The source store must be the leader the region and the target store
/// must not have this region.
fn must_transfer_region(
    cluster: &mut Cluster<ServerCluster>,
    region_key: &[u8],
    source_store_id: u64,
    target_store_id: u64,
    target_peer_id: u64,
) {
    let target_peer = new_peer(target_store_id, target_peer_id);
    let region = cluster.get_region(region_key);
    cluster
        .pd_client
        .must_add_peer(region.get_id(), target_peer);
    must_transfer_leader(cluster, region_key, target_store_id);
    let source_peer = find_peer_of_store(&region, source_store_id);
    cluster
        .pd_client
        .must_remove_peer(region.get_id(), source_peer);
    cluster.must_put(region_key, b"v");
}

fn must_split_region(cluster: &mut Cluster<ServerCluster>, region_key: &[u8], split_key: &[u8]) {
    let region = cluster.get_region(region_key);
    cluster.must_split(&region, split_key);
    cluster.must_put(split_key, b"v");
}

fn must_merge_region(
    cluster: &mut Cluster<ServerCluster>,
    source_region_key: &[u8],
    target_region_key: &[u8],
) {
    let (source_id, target_id) = (
        cluster.get_region(source_region_key).get_id(),
        cluster.get_region(target_region_key).get_id(),
    );
    cluster.pd_client.must_merge(source_id, target_id);
    cluster.must_put(target_region_key, b"v");
}

fn find_peer_of_store(region: &Region, store_id: u64) -> Peer {
    region
        .get_peers()
        .iter()
        .find(|p| p.get_store_id() == store_id)
        .unwrap()
        .clone()
}

/// Creates a cluster with only one region and store(1) is the leader of the
/// region.
fn new_cluster_for_deadlock_test(count: usize) -> Cluster<ServerCluster> {
    new_cluster_for_deadlock_test_with_lock_wait_timeout(count, 500)
}

fn new_cluster_for_deadlock_test_with_lock_wait_timeout(
    count: usize,
    wait_timeout_ms: u64,
) -> Cluster<ServerCluster> {
    let mut cluster = new_server_cluster(0, count);
    cluster.cfg.pessimistic_txn.wait_for_lock_timeout = ReadableDuration::millis(wait_timeout_ms);
    cluster.cfg.pessimistic_txn.pipelined = false;
    let pd_client = Arc::clone(&cluster.pd_client);
    // Disable default max peer count check.
    pd_client.disable_default_operator();
    // Region 1 has 3 peers. And peer(1, 1) is the leader of region 1.
    let region_id = cluster.run_conf_change();
    pd_client.must_add_peer(region_id, new_peer(2, 2));
    pd_client.must_add_peer(region_id, new_peer(3, 3));
    cluster.must_transfer_leader(region_id, new_peer(1, 1));
    cluster.must_put(b"a", b"a");
    deadlock_detector_leader_must_be(&mut cluster, 1);
    must_detect_deadlock(&mut cluster, b"k", 10);
    cluster
}

#[test]
fn test_detect_deadlock_basic() {
    let mut cluster = new_cluster_for_deadlock_test(3);
    must_split_region(&mut cluster, b"k", b"k");
    must_transfer_leader(&mut cluster, b"", 1);
    must_transfer_leader(&mut cluster, b"k", 1);
    deadlock_detector_leader_must_be(&mut cluster, 1);

    // Detect on leader
    must_detect_deadlock(&mut cluster, b"k1", 10);
    // Detect on follower
    must_transfer_leader(&mut cluster, b"", 2);
    deadlock_detector_leader_must_be(&mut cluster, 2);
    must_detect_deadlock(&mut cluster, b"k1", 20);
}

#[test]
fn test_detect_deadlock_when_transfer_leader() {
    let mut cluster = new_cluster_for_deadlock_test(3);
    // Transfer the leader of region 1 to store(2).
    // The leader of deadlock detector should also be transfered to store(2).
    must_transfer_leader(&mut cluster, b"", 2);
    deadlock_detector_leader_must_be(&mut cluster, 2);
    must_detect_deadlock(&mut cluster, b"k", 10);
}

#[test]
fn test_detect_deadlock_when_split_region() {
    let mut cluster = new_cluster_for_deadlock_test(3);
    must_split_region(&mut cluster, b"", b"k1");
    // After split, the leader is still store(1).
    deadlock_detector_leader_must_be(&mut cluster, 1);
    must_detect_deadlock(&mut cluster, b"k", 10);
    // Transfer the new region's leader to store(2) and deadlock occours on it.
    must_transfer_leader(&mut cluster, b"k1", 2);
    deadlock_detector_leader_must_be(&mut cluster, 1);
    must_detect_deadlock(&mut cluster, b"k1", 10);
}

#[test]
fn test_detect_deadlock_when_transfer_region() {
    let mut cluster = new_cluster_for_deadlock_test(4);
    // Transfer the leader region to store(4) and the leader of deadlock detector
    // should be also transferred.
    must_transfer_region(&mut cluster, b"k", 1, 4, 4);
    deadlock_detector_leader_must_be(&mut cluster, 4);
    must_detect_deadlock(&mut cluster, b"k", 10);

    must_split_region(&mut cluster, b"", b"k1");
    // Transfer the new region to store(1). It shouldn't affect deadlock detector.
    must_transfer_region(&mut cluster, b"k1", 4, 1, 5);
    deadlock_detector_leader_must_be(&mut cluster, 4);
    must_detect_deadlock(&mut cluster, b"k", 10);
    must_detect_deadlock(&mut cluster, b"k1", 10);

    // Transfer the new region back to store(4) which will send a role change
    // message with empty key range. It shouldn't affect deadlock detector.
    must_transfer_region(&mut cluster, b"k1", 1, 4, 6);
    deadlock_detector_leader_must_be(&mut cluster, 4);
    must_detect_deadlock(&mut cluster, b"k", 10);
    must_detect_deadlock(&mut cluster, b"k1", 10);
}

#[test]
fn test_detect_deadlock_when_merge_region() {
    let mut cluster = new_cluster_for_deadlock_test(3);

    // Source region will be destroyed.
    for as_target in &[false, true] {
        must_split_region(&mut cluster, b"", b"k1");
        if *as_target {
            must_merge_region(&mut cluster, b"k1", b"");
        } else {
            must_merge_region(&mut cluster, b"", b"k1");
        }
        deadlock_detector_leader_must_be(&mut cluster, 1);
        must_detect_deadlock(&mut cluster, b"k", 10);
    }

    // Leaders of two regions are on different store.
    for as_target in &[false, true] {
        must_split_region(&mut cluster, b"", b"k1");
        must_transfer_leader(&mut cluster, b"k1", 2);
        if *as_target {
            must_merge_region(&mut cluster, b"k1", b"");
            deadlock_detector_leader_must_be(&mut cluster, 1);
        } else {
            must_merge_region(&mut cluster, b"", b"k1");
            deadlock_detector_leader_must_be(&mut cluster, 2);
        }
        must_detect_deadlock(&mut cluster, b"k", 10);
        must_transfer_leader(&mut cluster, b"", 1);
    }
}

#[test]
fn test_detect_deadlock_when_updating_wait_info() {
    use kvproto::kvrpcpb::PessimisticLockKeyResultType::*;
    // An owner change no longer Detects the new owner in this wait. The
    // cycle is visible only after this wait ends and the client retries.
    // Keep 11→12 alive longer than 12's first wait so the retry is not a race
    // against 11's key2 timeout.
    let mut cluster = new_cluster_for_deadlock_test_with_lock_wait_timeout(3, 2000);

    let key1 = b"key1";
    let key2 = b"key2";
    let (client, ctx) = build_leader_client(&mut cluster, key1);
    let client = Arc::new(client);

    fn async_pessimistic_lock(
        client: Arc<TikvClient>,
        ctx: Context,
        key: &[u8],
        ts: u64,
        wait_timeout_ms: i64,
    ) -> mpsc::Receiver<PessimisticLockResponse> {
        let (tx, rx) = mpsc::channel();
        let key = vec![key.to_vec()];
        thread::spawn(move || {
            let resp = kv_pessimistic_lock_resumable(
                &client,
                ctx,
                key,
                ts,
                ts,
                Some(wait_timeout_ms),
                false,
                false,
            );
            tx.send(resp).unwrap();
        });
        rx
    }

    // key1: txn 11 and 12 waits for 10
    // key2: txn 11 waits for 12
    let resp = kv_pessimistic_lock_resumable(
        &client,
        ctx.clone(),
        vec![key1.to_vec()],
        10,
        10,
        Some(2000),
        false,
        false,
    );
    assert!(resp.region_error.is_none());
    assert!(resp.errors.is_empty());
    assert_eq!(resp.results[0].get_type(), LockResultNormal);
    let resp = kv_pessimistic_lock_resumable(
        &client,
        ctx.clone(),
        vec![key2.to_vec()],
        12,
        12,
        Some(2000),
        false,
        false,
    );
    assert!(resp.region_error.is_none());
    assert!(resp.errors.is_empty());
    assert_eq!(resp.results[0].get_type(), LockResultNormal);
    let rx_txn11_k1 = async_pessimistic_lock(client.clone(), ctx.clone(), key1, 11, 2000);
    let rx_txn12_k1 = async_pessimistic_lock(client.clone(), ctx.clone(), key1, 12, 400);
    let rx_txn11_k2 = async_pessimistic_lock(client.clone(), ctx.clone(), key2, 11, 2000);
    // All blocked.
    assert_eq!(
        rx_txn11_k1
            .recv_timeout(Duration::from_millis(50))
            .unwrap_err(),
        RecvTimeoutError::Timeout
    );
    assert_eq!(rx_txn12_k1.try_recv().unwrap_err(), TryRecvError::Empty);
    assert_eq!(rx_txn11_k2.try_recv().unwrap_err(), TryRecvError::Empty);

    // Release lock at ts=10 on key1 so that txn 11 will be granted the lock.
    must_kv_pessimistic_rollback(&client, ctx.clone(), key1.to_vec(), 10, 10);
    let resp = rx_txn11_k1
        .recv_timeout(Duration::from_millis(200))
        .unwrap();
    assert!(resp.region_error.is_none());
    assert!(resp.errors.is_empty());
    assert_eq!(resp.results[0].get_type(), LockResultNormal);
    // 12 now waits for 11 on key1, which would form a cycle with 11→12, but
    // this wait does not register 12→11 on the owner change.
    let resp = rx_txn12_k1.recv_timeout(Duration::from_secs(1)).unwrap();
    assert!(resp.region_error.is_none());
    assert!(
        resp.errors[0].has_locked(),
        "first wait must time out, not deadlock: {:?}",
        resp.errors[0]
    );
    assert!(
        !resp.errors[0].has_deadlock(),
        "owner change must not report deadlock on this wait: {:?}",
        resp.errors[0]
    );
    // Retry Detects the current owner and finds 12→11→12.
    let resp = kv_pessimistic_lock_resumable(
        &client,
        ctx.clone(),
        vec![key1.to_vec()],
        12,
        12,
        Some(2000),
        false,
        false,
    );
    assert!(resp.region_error.is_none());
    assert!(resp.errors[0].has_deadlock(), "{:?}", resp.errors[0]);
    assert_eq!(resp.results[0].get_type(), LockResultFailed);
    // Check correctness of the wait chain.
    let wait_chain = resp.errors[0].get_deadlock().get_wait_chain();
    assert_eq!(wait_chain[0].get_txn(), 11);
    assert_eq!(wait_chain[0].get_wait_for_txn(), 12);
    assert_eq!(wait_chain[0].get_key(), key2);
    assert_eq!(wait_chain[1].get_txn(), 12);
    assert_eq!(wait_chain[1].get_wait_for_txn(), 11);
    assert_eq!(wait_chain[1].get_key(), key1);

    // Clean up.
    must_kv_pessimistic_rollback(&client, ctx.clone(), key1.to_vec(), 11, 11);
    must_kv_pessimistic_rollback(&client, ctx.clone(), key2.to_vec(), 12, 12);
    let resp = rx_txn11_k2
        .recv_timeout(Duration::from_millis(500))
        .unwrap();
    assert!(resp.region_error.is_none());
    assert!(resp.errors.is_empty());
    assert_eq!(resp.results[0].get_type(), LockResultNormal);
    must_kv_pessimistic_rollback(&client, ctx, key2.to_vec(), 11, 11);
}

#[test]
fn test_shared_lock_writer_timeout_reopens_admission() {
    let mut cluster = new_cluster_for_deadlock_test_with_lock_wait_timeout(3, 2000);
    let key = b"writer-timeout";
    let (client, ctx) = build_leader_client(&mut cluster, key);
    must_kv_shared_pessimistic_lock(&client, ctx.clone(), key.to_vec(), 10);

    let mut req = PessimisticLockRequest::default();
    req.set_context(ctx.clone());
    req.set_primary_lock(key.to_vec());
    req.set_start_version(20);
    req.set_for_update_ts(20);
    req.set_wait_timeout(1000);
    let mut mutation = Mutation::default();
    mutation.set_op(Op::PessimisticLock);
    mutation.set_key(key.to_vec());
    req.set_mutations(vec![mutation].into());
    let writer = client.kv_pessimistic_lock_async(&req).unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(1);
    loop {
        let waits = client
            .get_lock_wait_info(&GetLockWaitInfoRequest::default())
            .unwrap();
        if waits
            .entries
            .iter()
            .any(|e| e.txn == 20 && e.wait_for_txn == 10)
        {
            break;
        }
        assert!(std::time::Instant::now() < deadline);
        thread::sleep(Duration::from_millis(10));
    }

    req.mut_mutations()[0].set_op(Op::SharedPessimisticLock);
    req.set_start_version(30);
    req.set_for_update_ts(30);
    req.set_wait_timeout(-1);
    let nowait = client.kv_pessimistic_lock(&req).unwrap();
    assert!(nowait.errors[0].has_locked());

    req.set_wait_timeout(2000);
    let reader = client.kv_pessimistic_lock(&req).unwrap();
    assert_eq!(
        reader.errors[0].get_conflict().get_reason(),
        WriteConflictReason::PessimisticRetry
    );
    let timeout = futures::executor::block_on(writer).unwrap();
    assert!(timeout.errors[0].has_locked());

    req.set_wait_timeout(-1);
    let retry = client.kv_pessimistic_lock(&req).unwrap();
    assert!(
        !retry.has_region_error() && retry.errors.is_empty(),
        "{:?}",
        retry
    );
    for ts in [10, 30] {
        must_kv_pessimistic_rollback(&client, ctx.clone(), key.to_vec(), ts, ts);
    }
}

#[test]
fn test_shared_lock_deadlock_basic() {
    use kvproto::kvrpcpb::PessimisticLockKeyResultType::*;

    let mut cluster = new_cluster_for_deadlock_test(3);
    let key1 = b"slock_basic_k1";
    let key2 = b"slock_basic_k2";
    let (client, ctx) = build_leader_client(&mut cluster, key1);
    let client = Arc::new(client);

    must_kv_shared_pessimistic_lock(&client, ctx.clone(), key1.to_vec(), 10);
    must_kv_shared_pessimistic_lock(&client, ctx.clone(), key2.to_vec(), 20);

    // txn10 tries to lock key2 and should wait on txn20's shared lock.
    let rx_txn10_k2 = async_pessimistic_lock_resumable(client.clone(), ctx.clone(), key2, 10);
    thread::sleep(Duration::from_millis(100));
    // txn20 tries to lock key1 while txn10 is waiting on key2 -> deadlock detected
    // on txn20.
    let resp = kv_pessimistic_lock_resumable(
        &client,
        ctx.clone(),
        vec![key1.to_vec()],
        20,
        20,
        Some(1000),
        false,
        false,
    );
    assert!(resp.region_error.is_none());
    assert_eq!(resp.results[0].get_type(), LockResultFailed);
    assert!(resp.errors[0].has_deadlock());

    // Release txn20's lock so txn10 can proceed.
    must_kv_pessimistic_rollback(&client, ctx.clone(), key2.to_vec(), 20, 20);

    let resp = rx_txn10_k2
        .recv_timeout(Duration::from_millis(500))
        .unwrap();
    assert!(resp.region_error.is_none());
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(resp.results[0].get_type(), LockResultNormal);

    must_kv_pessimistic_rollback(&client, ctx.clone(), key1.to_vec(), 10, 10);
    must_kv_pessimistic_rollback(&client, ctx, key2.to_vec(), 10, 10);
}

#[test]
fn test_shared_lock_deadlock_cleanup_partial_edges() {
    use kvproto::kvrpcpb::PessimisticLockKeyResultType::*;

    let mut cluster = new_cluster_for_deadlock_test(3);
    let key_a = b"slock_multi_key";
    let key_b = b"slock_block_key";
    let (client, ctx) = build_leader_client(&mut cluster, key_a);
    let client = Arc::new(client);

    must_kv_shared_pessimistic_lock(&client, ctx.clone(), key_a.to_vec(), 10);
    must_kv_shared_pessimistic_lock(&client, ctx.clone(), key_a.to_vec(), 20);

    // txn30 holds key_b to form a cycle later.
    must_kv_pessimistic_lock(&client, ctx.clone(), key_b.to_vec(), 30);

    // txn20 waits on key_b (held by txn30).
    let rx_txn20_kb = async_pessimistic_lock_resumable(client.clone(), ctx.clone(), key_b, 20);
    assert_eq!(
        rx_txn20_kb
            .recv_timeout(Duration::from_millis(100))
            .unwrap_err(),
        RecvTimeoutError::Timeout
    );

    // txn30 tries key_a and should hit a deadlock after partially detecting shared
    // locks.
    let resp = kv_pessimistic_lock_resumable(
        &client,
        ctx.clone(),
        vec![key_a.to_vec()],
        30,
        30,
        Some(1000),
        false,
        false,
    );
    assert!(resp.region_error.is_none());
    assert_eq!(resp.results[0].get_type(), LockResultFailed);
    assert!(resp.errors[0].has_deadlock());
    thread::sleep(Duration::from_millis(100));

    // txn10 also waits on key_b; it should not see edge(txn30 wait for txn10 on
    // key_a), thus no deadlock.
    let rx_txn10_kb = async_pessimistic_lock_resumable(client.clone(), ctx.clone(), key_b, 10);
    assert_eq!(
        rx_txn10_kb
            .recv_timeout(Duration::from_millis(100))
            .unwrap_err(),
        RecvTimeoutError::Timeout
    );

    // rollback txn30 to release key_b and let txn10 and txn20 proceed.
    must_kv_pessimistic_rollback(&client, ctx.clone(), key_b.to_vec(), 30, 30);

    match (
        rx_txn10_kb.recv_timeout(Duration::from_millis(100)),
        rx_txn20_kb.recv_timeout(Duration::from_millis(100)),
    ) {
        (Ok(resp), Err(RecvTimeoutError::Timeout)) => {
            // txn10 got the lock, txn20 is still waiting
            assert!(resp.region_error.is_none());
            assert_eq!(resp.results[0].get_type(), LockResultNormal);
        }
        (Err(RecvTimeoutError::Timeout), Ok(resp)) => {
            // txn20 got the lock, txn10 is still waiting
            assert!(resp.region_error.is_none());
            assert_eq!(resp.results[0].get_type(), LockResultNormal);
        }
        _ => panic!("one of txn10 and txn20 should get the lock"),
    }

    must_kv_pessimistic_rollback(&client, ctx.clone(), key_b.to_vec(), 20, 20);
    must_kv_pessimistic_rollback(&client, ctx.clone(), key_b.to_vec(), 10, 10);
    must_kv_pessimistic_rollback(&client, ctx.clone(), key_a.to_vec(), 10, 10);
    must_kv_pessimistic_rollback(&client, ctx, key_a.to_vec(), 20, 20);
}

#[test]
fn test_shared_lock_deadlock_with_update_waiter() {
    use kvproto::kvrpcpb::PessimisticLockKeyResultType::*;

    // Owner change drops txn40's registered edge. The cycle is visible only
    // after that wait ends and txn40 retries Detect of the current owner.
    let mut cluster = new_cluster_for_deadlock_test_with_lock_wait_timeout(3, 2000);
    let key_a = b"slock_update_key";
    let key_b = b"slock_wait_key";
    let (client, ctx) = build_leader_client(&mut cluster, key_a);
    let client = Arc::new(client);

    must_kv_shared_pessimistic_lock(&client, ctx.clone(), key_a.to_vec(), 10);
    must_kv_shared_pessimistic_lock(&client, ctx.clone(), key_a.to_vec(), 20);

    // txn40 holds key_b, then waits on key_a. txn30 also waits on key_a and has
    // higher priority. Keep 40's first wait shorter than 30 so 40 times out
    // first after the owner change.
    must_kv_pessimistic_lock(&client, ctx.clone(), key_b.to_vec(), 40);
    let rx_txn30_ka =
        async_pessimistic_lock_resumable_timeout(client.clone(), ctx.clone(), key_a, 30, 2000);
    assert_eq!(
        rx_txn30_ka
            .recv_timeout(Duration::from_millis(100))
            .unwrap_err(),
        RecvTimeoutError::Timeout
    );
    let rx_txn40_ka =
        async_pessimistic_lock_resumable_timeout(client.clone(), ctx.clone(), key_a, 40, 400);
    assert_eq!(
        rx_txn40_ka
            .recv_timeout(Duration::from_millis(100))
            .unwrap_err(),
        RecvTimeoutError::Timeout
    );

    // Remove shared locks so txn30 gets key_a and txn40 keeps waiting on txn30.
    must_kv_pessimistic_rollback(&client, ctx.clone(), key_a.to_vec(), 10, 10);
    must_kv_pessimistic_rollback(&client, ctx.clone(), key_a.to_vec(), 20, 20);

    let resp = rx_txn30_ka
        .recv_timeout(Duration::from_millis(100))
        .unwrap();
    assert!(resp.region_error.is_none());
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(resp.results[0].get_type(), LockResultNormal);

    let resp = rx_txn40_ka.recv_timeout(Duration::from_secs(1)).unwrap();
    assert!(resp.region_error.is_none());
    assert!(
        resp.errors[0].has_locked(),
        "first wait must time out, not deadlock: {:?}",
        resp.errors[0]
    );
    assert!(
        !resp.errors[0].has_deadlock(),
        "owner change must not report deadlock on this wait: {:?}",
        resp.errors[0]
    );

    // Retry registers 40→30. Then 30 waiting on key_b (held by 40) completes
    // the cycle.
    let rx_txn40_ka2 =
        async_pessimistic_lock_resumable_timeout(client.clone(), ctx.clone(), key_a, 40, 2000);
    assert_eq!(
        rx_txn40_ka2
            .recv_timeout(Duration::from_millis(100))
            .unwrap_err(),
        RecvTimeoutError::Timeout
    );
    let resp = kv_pessimistic_lock_resumable(
        &client,
        ctx.clone(),
        vec![key_b.to_vec()],
        30,
        30,
        Some(2000),
        false,
        false,
    );
    assert!(resp.region_error.is_none());
    assert_eq!(resp.results[0].get_type(), LockResultFailed);
    assert!(resp.errors[0].has_deadlock(), "{:?}", resp.errors[0]);

    // Release txn30 on key_a, then the retried txn40 can finish.
    must_kv_pessimistic_rollback(&client, ctx.clone(), key_a.to_vec(), 30, 30);

    let resp = rx_txn40_ka2
        .recv_timeout(Duration::from_millis(500))
        .unwrap();
    assert!(resp.region_error.is_none());
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    assert_eq!(resp.results[0].get_type(), LockResultNormal);

    must_kv_pessimistic_rollback(&client, ctx.clone(), key_a.to_vec(), 40, 40);
    must_kv_pessimistic_rollback(&client, ctx, key_b.to_vec(), 40, 40);
}
