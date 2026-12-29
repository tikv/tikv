// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.

use std::{sync::Arc, thread, time::Duration};

use grpcio::{ChannelBuilder, Environment};
use kvproto::{
    kvrpcpb::{Context, RawGetRequest},
    tikvpb_grpc::TikvClient,
};
use test_raftstore::{
    must_get_equal, must_get_none, must_raw_get, must_raw_put, new_peer, new_server_cluster,
};
use tikv_util::HandyRwLock;

// The test mocks the situation that just after passing the lease check, even
// when lease expires, we can read the correct value.
#[test]
fn test_consistency_after_lease_pass() {
    let mut cluster = new_server_cluster(0, 3);
    let pd_client = Arc::clone(&cluster.pd_client);
    pd_client.disable_default_operator();
    cluster.run();
    let leader = new_peer(1, 1);
    cluster.must_transfer_leader(1, leader);

    // Create clients.
    let env = Arc::new(Environment::new(1));
    let channel = ChannelBuilder::new(Arc::clone(&env)).connect(&cluster.sim.rl().get_addr(1));
    let client = TikvClient::new(channel);

    let region = cluster.get_region(&b"key1"[..]);
    let region_id = region.id;
    let leader = cluster.leader_of_region(region_id).unwrap();

    let mut ctx = Context::default();
    ctx.set_region_id(region_id);
    ctx.set_peer(leader.clone());
    ctx.set_region_epoch(region.get_region_epoch().clone());

    must_raw_put(&client, ctx.clone(), b"key1".to_vec(), b"value1".to_vec());
    must_get_equal(&cluster.get_engine(1), b"key1", b"value1");

    // Ensure the request is executed by the local reader
    fail::cfg("localreader_before_redirect", "panic").unwrap();

    // Lease read works correctly
    assert_eq!(
        must_raw_get(&client, ctx.clone(), b"key1".to_vec()).unwrap(),
        b"value1".to_vec()
    );

    // we pause just after pass the lease check, and then remove the peer. We can
    // still read the relevant value as we should have already got the snapshot when
    // passing the lease check.
    fail::cfg("after_pass_lease_check", "pause").unwrap();

    let mut get_req = RawGetRequest::default();
    get_req.set_context(ctx);
    get_req.key = b"key1".to_vec();
    let mut receiver = client.raw_get_async(&get_req).unwrap();

    thread::sleep(Duration::from_millis(200));

    let mut peer = leader.clone();
    cluster.must_transfer_leader(1, new_peer(2, 2));
    pd_client.must_remove_peer(region_id, leader);
    peer.id = 1000;
    // After we pass the lease check, we should have got the snapshot, so the data
    // that the region contains cannot be deleted.
    // So we need to add the new peer for this region and stop before applying the
    // snapshot so that the old data will be deleted and the snapshot data has not
    // been written.
    fail::cfg("apply_snap_cleanup_range", "pause").unwrap();
    pd_client.must_add_peer(region_id, peer);

    // Wait for data to be cleaned
    must_get_none(&cluster.get_engine(1), b"key1");
    fail::cfg("after_pass_lease_check", "off").unwrap();

    assert_eq!(b"value1", receiver.receive_sync().unwrap().1.get_value());
}

#[test]
fn test_ptp_lease_quorum_fallback_and_recovery() {
    use std::{collections::HashSet, time::Instant};

    use raftstore::store::metrics::{PTP_FENCE, RAFT_READ_INDEX_PENDING_COUNT};
    use test_raftstore::{
        CloneFilterFactory, Cluster, LeaseReadFilter, configure_for_lease_read, must_get_value,
        new_get_cmd, new_node_cluster, new_request,
    };
    use tikv_util::{DeferContext, config::ReadableDuration, future::block_on_timeout};

    let timeout = Duration::from_secs(5);
    let lease_duration = Duration::from_secs(1);
    let point = "mock_ptp_offset_ns";
    fail::cfg(point, "return(0)").unwrap();
    let mut cluster = new_node_cluster(0, 3);
    cluster.cfg.raft_store.enable_ptp_lease_fence = true;
    cluster.cfg.raft_store.ptp_device_path = "/dev/ptp_test".into();
    configure_for_lease_read(&mut cluster.cfg, Some(100), Some(50));
    cluster.cfg.raft_store.raft_store_max_leader_lease = ReadableDuration(lease_duration);
    cluster.cfg.raft_store.check_leader_lease_interval = ReadableDuration::secs(30);
    cluster.run();
    cluster.must_put(b"k", b"v");
    let region = cluster.get_region(b"k");
    let peer = cluster.leader_of_region(region.id).unwrap();
    let leader_meta = Arc::clone(&cluster.store_metas[&peer.store_id]);
    let detector = LeaseReadFilter::default();
    cluster.add_send_filter(CloneFilterFactory(detector.clone()));

    let mut request = new_request(
        region.id,
        region.get_region_epoch().clone(),
        vec![new_get_cmd(b"k")],
        false,
    );
    request.mut_header().set_peer(peer);
    let check_read = |cluster: &Cluster<_>, id, expected: &[u8]| {
        detector.ctx.wl().clear();
        let response = cluster.read(id, request.clone(), timeout).unwrap();
        assert_eq!(must_get_value(&response), expected);
        !detector.ctx.rl().is_empty()
    };
    let wait_for_local_read = |cluster: &Cluster<_>, expected: &[u8]| {
        test_util::eventually(Duration::from_millis(10), timeout, || {
            !check_read(cluster, None, expected)
        });
    };
    wait_for_local_read(&cluster, b"v");

    let store_count = cluster.get_node_ids().len();
    let wait_for_samplers = |rx: &crossbeam::channel::Receiver<thread::ThreadId>| {
        let deadline = Instant::now() + timeout;
        let mut samplers = HashSet::new();
        while samplers.len() < store_count {
            let id = rx.recv_deadline(deadline).expect("PTP sampler timed out");
            samplers.insert(id);
        }
    };
    let (tx, rx) = crossbeam::channel::unbounded();
    fail::cfg_callback("delay_mock_ptp_read", move || {
        let _ = tx.send(thread::current().id());
        thread::sleep(Duration::from_millis(100));
    })
    .unwrap();
    wait_for_samplers(&rx);
    // On its next read each sampler has already processed its first slow sample.
    wait_for_samplers(&rx);
    assert!(!check_read(&cluster, None, b"v"));
    fail::remove("delay_mock_ptp_read");

    let inject_read_error = || {
        let handled = "after_ptp_read_error";
        let (tx, rx) = crossbeam::channel::unbounded();
        fail::cfg_callback(handled, move || {
            let _ = tx.send(thread::current().id());
        })
        .unwrap();
        fail::cfg(point, "return(error)").unwrap();
        wait_for_samplers(&rx);
        fail::remove(handled);
    };
    inject_read_error();
    assert!(!check_read(&cluster, None, b"v"));

    // Start with an expired lease. Later rounds request quorum reads explicitly.
    thread::sleep(lease_duration);
    let mut req = request.clone();
    for (expire, fence) in [(false, false), (true, false), (false, true)] {
        let retry = expire || fence;
        req.mut_header().set_read_quorum(retry);
        let pending = RAFT_READ_INDEX_PENDING_COUNT.get();
        fail::cfg("raft_before_follower_send", "pause").unwrap();
        let resume = DeferContext::new(|| fail::remove("raft_before_follower_send"));
        let reads = [(); 2].map(|_| cluster.async_request(req.clone()).unwrap());
        test_util::eventually(Duration::from_millis(10), timeout, || {
            RAFT_READ_INDEX_PENDING_COUNT.get() == pending + 2 && detector.ctx.rl().len() == 1
        });
        if expire {
            // The round can outlive the lease even without a PTP fence.
            thread::sleep(lease_duration);
        } else if fence {
            let before = PTP_FENCE.clock_backward.get();
            fail::cfg(point, "return(stalled)").unwrap();
            test_util::eventually(Duration::from_millis(10), timeout, || {
                PTP_FENCE.clock_backward.get() == before + store_count as u64
            });
        }
        drop(resume);
        for read in reads {
            let response = block_on_timeout(read, timeout).unwrap();
            assert_eq!(must_get_value(&response), b"v");
        }
        assert_eq!(detector.ctx.rl().len(), if retry { 2 } else { 1 });
        assert_eq!(check_read(&cluster, None, b"v"), fence);
    }

    cluster.must_put(b"k", b"new");
    // The first read after the device error needs a fresh quorum. The next
    // read can use the new lease even while the device is unavailable.
    inject_read_error();
    assert!(check_read(&cluster, None, b"new"));
    assert!(!check_read(&cluster, None, b"new"));

    // The recovered clock jumps forward from the stalled value of zero.
    let before = PTP_FENCE.offset_exceeded.get();
    fail::cfg(point, "return(0)").unwrap();
    test_util::eventually(Duration::from_millis(10), timeout, || {
        PTP_FENCE.offset_exceeded.get() == before + store_count as u64
    });
    wait_for_local_read(&cluster, b"new");

    // A normal write must leave this batch's cached snapshot reusable.
    let batch = tikv_util::time::ThreadReadId::new();
    fail::cfg("reading_from_leader", "panic").unwrap();
    check_read(&cluster, Some(batch.clone()), b"new");
    cluster.must_put(b"k", b"latest");
    check_read(&cluster, Some(batch.clone()), b"new");

    // Step PTP forward by 100 ms. Let a write replace the fenced grant
    // before any peer read can clear the old lease.
    let fences = PTP_FENCE.offset_exceeded.get();
    fail::cfg(point, "return(100000000)").unwrap();
    test_util::eventually(Duration::from_millis(10), lease_duration, || {
        cluster.must_put(b"k", b"latest");
        leader_meta.lock().unwrap().readers[&region.id].last_valid_ts > batch.create_time
    });
    assert!(PTP_FENCE.offset_exceeded.get() > fences);
    check_read(&cluster, Some(batch), b"latest");
    fail::remove("reading_from_leader");
    fail::remove(point);
}
