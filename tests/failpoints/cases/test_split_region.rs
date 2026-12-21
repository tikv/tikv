// Copyright 2018 TiKV Project Authors. Licensed under Apache-2.0.
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
        mpsc::{self, channel},
    },
    thread,
    time::Duration,
};

use collections::HashMap;
use engine_traits::CF_WRITE;
use grpcio::{ChannelBuilder, Environment};
use kvproto::{
    kvrpcpb::{
        Mutation, Op, PessimisticLockRequest, PrewriteRequest, PrewriteRequestPessimisticAction::*,
    },
    metapb::Region,
    pdpb::{CheckPolicy, RegionHeartbeatResponse},
    raft_serverpb::{PeerState, RaftMessage},
    tikvpb::TikvClient,
};
use pd_client::PdClient;
use raft::eraftpb::MessageType;
use raftstore::{
    Result,
    coprocessor::{get_region_approximate_keys, get_region_approximate_size},
    store::{
        Callback, PeerMsg, WriteResponse,
        config::Config as RaftstoreConfig,
        util::{is_initial_msg, is_vote_msg},
    },
};
use test_raftstore::*;
use test_raftstore_macro::test_case;
use tikv::storage::{Snapshot, kv::SnapshotExt};
use tikv_util::{
    HandyRwLock,
    config::{ReadableDuration, ReadableSize},
    mpsc::{Sender, unbounded},
    time::Instant,
};
use txn_types::{Key, LastChange, PessimisticLock, WriteRef, WriteType};

#[test]
fn test_meta_inconsistency() {
    let mut cluster = new_server_cluster(0, 3);
    cluster.cfg.raft_store.store_batch_system.pool_size = 2;
    cluster.cfg.raft_store.store_batch_system.max_batch_size = Some(1);
    cluster.cfg.raft_store.apply_batch_system.pool_size = 2;
    cluster.cfg.raft_store.apply_batch_system.max_batch_size = Some(1);
    cluster.cfg.raft_store.hibernate_regions = false;
    cluster.cfg.raft_store.raft_log_gc_threshold = 1000;
    let pd_client = Arc::clone(&cluster.pd_client);
    pd_client.disable_default_operator();
    let region_id = cluster.run_conf_change();
    pd_client.must_add_peer(region_id, new_peer(2, 2));
    cluster.must_transfer_leader(region_id, new_peer(1, 1));
    cluster.must_put(b"k1", b"v1");

    // Add new peer on node 3, its snapshot apply is paused.
    fail::cfg("before_set_region_on_peer_3", "pause").unwrap();
    pd_client.must_add_peer(region_id, new_peer(3, 3));

    // Let only heartbeat msg to pass so a replicate peer could be created on node 3
    // for peer 1003.
    let region_packet_filter_region_1000_peer_1003 =
        RegionPacketFilter::new(1000, 3).skip(MessageType::MsgHeartbeat);
    cluster
        .sim
        .wl()
        .add_recv_filter(3, Box::new(region_packet_filter_region_1000_peer_1003));

    // Trigger a region split to create region 1000 with peer 1001, 1002 and 1003.
    let region = cluster.get_region(b"");
    cluster.must_split(&region, b"k5");

    // Scheduler a larger peer id heartbeat msg to trigger peer destroy for peer
    // 1003, pause it before the meta.lock operation so new region insertions by
    // region split could go first.
    // Thus a inconsistency could happen because the destroy is handled
    // by a uninitialized peer but the new initialized region info is inserted into
    // the meta by region split.
    fail::cfg("before_destroy_peer_on_peer_1003", "pause").unwrap();
    let new_region = cluster.get_region(b"k4");
    let mut larger_id_msg = Box::<RaftMessage>::default();
    larger_id_msg.set_region_id(1000);
    larger_id_msg.set_to_peer(new_peer(3, 1113));
    larger_id_msg.set_region_epoch(new_region.get_region_epoch().clone());
    larger_id_msg
        .mut_region_epoch()
        .set_conf_ver(new_region.get_region_epoch().get_conf_ver() + 1);
    larger_id_msg.set_from_peer(new_peer(1, 1001));
    let raft_message = larger_id_msg.mut_message();
    raft_message.set_msg_type(MessageType::MsgHeartbeat);
    raft_message.set_from(1001);
    raft_message.set_to(1113);
    raft_message.set_term(6);
    cluster.sim.wl().send_raft_msg(*larger_id_msg).unwrap();
    thread::sleep(Duration::from_millis(500));

    // Let snapshot apply continue on peer 3 from region 0, then region split would
    // be applied too.
    fail::remove("before_set_region_on_peer_3");
    thread::sleep(Duration::from_millis(2000));

    // Let self destroy continue after the region split is finished.
    fail::remove("before_destroy_peer_on_peer_1003");
    sleep_ms(1000);

    // Clear the network partition nemesis, trigger a new region split, panic would
    // be encountered The thread 'raftstore-3-1::test_message_order_3' panicked
    // at 'meta corrupted: no region for 1000 7A6B35 when creating 1004
    // region_id: 1004 from_peer { id: 1005 store_id: 1 } to_peer { id: 1007
    // store_id: 3 } message { msg_type: MsgRequestPreVote to: 1007 from: 1005
    // term: 6 log_term: 5 index: 5 commit: 5 commit_term: 5 } region_epoch {
    // conf_ver: 3 version: 3 } end_key: 6B32'.
    cluster.sim.wl().clear_recv_filters(3);
    let region = cluster.get_region(b"k1");
    cluster.must_split(&region, b"k2");
    cluster.must_put(b"k1", b"v1");
}

#[test]
fn test_follower_slow_split() {
    let mut cluster = new_node_cluster(0, 3);
    let pd_client = Arc::clone(&cluster.pd_client);
    pd_client.disable_default_operator();
    cluster.run();
    let region = cluster.get_region(b"");

    // Only need peer 1 and 3. Stop node 2 to avoid extra vote messages.
    cluster.must_transfer_leader(1, new_peer(1, 1));
    pd_client.must_remove_peer(1, new_peer(2, 2));
    cluster.stop_node(2);

    // Use a channel to retrieve start_key and end_key in pre-vote messages.
    let (range_tx, range_rx) = mpsc::channel();
    let prevote_filter = PrevoteRangeFilter {
        // Only send 1 pre-vote message to peer 3 so if peer 3 drops it,
        // it needs to start a new election.
        filter: RegionPacketFilter::new(1000, 1) // new region id is 1000
            .msg_type(MessageType::MsgRequestPreVote)
            .direction(Direction::Send)
            .allow(1),
        before: Some(Mutex::new(range_tx)),
        after: None,
    };
    cluster
        .sim
        .wl()
        .add_send_filter(1, Box::new(prevote_filter));

    // Ensure pre-vote response is really sended.
    let (tx, rx) = mpsc::channel();
    let prevote_resp_notifier = Box::new(MessageTypeNotifier::new(
        MessageType::MsgRequestPreVoteResponse,
        tx,
        Arc::from(AtomicBool::new(true)),
    ));
    cluster.sim.wl().add_send_filter(3, prevote_resp_notifier);

    // After split, pre-vote message should be sent to peer 2.
    fail::cfg("apply_before_split_1_3", "pause").unwrap();
    cluster.must_split(&region, b"k2");
    let range = range_rx.recv_timeout(Duration::from_millis(100)).unwrap();
    assert_eq!(range.0, b"");
    assert_eq!(range.1, b"k2");

    // After the follower split success, it will response to the pending vote.
    fail::cfg("apply_before_split_1_3", "off").unwrap();
    rx.recv_timeout(Duration::from_millis(100)).unwrap();
}

#[test]
fn test_split_lost_request_vote() {
    let mut cluster = new_node_cluster(0, 3);
    let pd_client = Arc::clone(&cluster.pd_client);
    pd_client.disable_default_operator();
    cluster.run();
    let region = cluster.get_region(b"");

    // Only need peer 1 and 3. Stop node 2 to avoid extra vote messages.
    cluster.must_transfer_leader(1, new_peer(1, 1));
    pd_client.must_remove_peer(1, new_peer(2, 2));
    cluster.stop_node(2);

    // Use a channel to retrieve start_key and end_key in pre-vote messages.
    let (range_tx, range_rx) = mpsc::channel();
    let (after_sent_tx, after_sent_rx) = mpsc::channel();
    let prevote_filter = PrevoteRangeFilter {
        // Only send 1 pre-vote message to peer 3 so if peer 3 drops it,
        // it needs to start a new election.
        filter: RegionPacketFilter::new(1000, 1) // new region id is 1000
            .msg_type(MessageType::MsgRequestPreVote)
            .direction(Direction::Send)
            .allow(1),
        before: Some(Mutex::new(range_tx)),
        after: Some(Mutex::new(after_sent_tx)),
    };
    cluster
        .sim
        .wl()
        .add_send_filter(1, Box::new(prevote_filter));

    // Ensure pre-vote response is really sent.
    let (tx, rx) = mpsc::channel();
    let prevote_resp_notifier = Box::new(MessageTypeNotifier::new(
        MessageType::MsgRequestPreVoteResponse,
        tx,
        Arc::from(AtomicBool::new(true)),
    ));
    cluster.sim.wl().add_send_filter(3, prevote_resp_notifier);

    // After split, pre-vote message should be sent to peer 3.
    fail::cfg("apply_after_split_1_3", "pause").unwrap();
    cluster.must_split(&region, b"k2");
    let range = range_rx.recv_timeout(Duration::from_millis(100)).unwrap();
    assert_eq!(range.0, b"");
    assert_eq!(range.1, b"k2");

    // Make sure the message has sent to peer 3.
    after_sent_rx
        .recv_timeout(Duration::from_millis(100))
        .unwrap();

    // Make sure pre-vote is handled.
    let new_region = cluster.pd_client.get_region(b"").unwrap();
    let pending_create_peer = new_region
        .get_peers()
        .iter()
        .find(|p| p.get_store_id() == 3)
        .unwrap()
        .to_owned();
    let _ = read_on_peer(
        &mut cluster,
        pending_create_peer,
        region,
        b"k1",
        false,
        Duration::from_millis(100),
    );

    // Make sure pre-vote is cached in pending votes.
    {
        let store_meta = cluster.store_metas.get(&3).unwrap();
        let meta = store_meta.lock().unwrap();
        assert!(meta.pending_msgs.iter().any(|m| {
            m.region_id == new_region.id
                && raftstore::store::util::is_first_message(m.get_message())
        }));
    }

    // After the follower split success, it will response to the pending vote.
    fail::cfg("apply_after_split_1_3", "off").unwrap();
    rx.recv_timeout(Duration::from_millis(100)).unwrap();
}

fn gen_split_region() -> (Region, Region, Region) {
    let mut cluster = new_server_cluster(0, 2);
    let region_max_size = 50000;
    let region_split_size = 30000;
    cluster.cfg.raft_store.split_region_check_tick_interval = ReadableDuration::millis(20);
    cluster.cfg.coprocessor.region_max_size = Some(ReadableSize(region_max_size));
    cluster.cfg.coprocessor.region_split_size = Some(ReadableSize(region_split_size));

    let mut range = 1..;
    cluster.run();
    let pd_client = Arc::clone(&cluster.pd_client);
    let region = pd_client.get_region(b"").unwrap();
    let last_key = put_till_size(&mut cluster, region_split_size, &mut range);
    let target = pd_client.get_region(&last_key).unwrap();

    assert_eq!(region, target);

    let max_key = put_cf_till_size(&mut cluster, CF_WRITE, region_max_size, &mut range);

    let left = pd_client.get_region(b"").unwrap();
    let right = pd_client.get_region(&max_key).unwrap();
    if left == right {
        cluster.wait_region_split_max_cnt(&region, 20, 10, false);
    }

    let left = pd_client.get_region(b"").unwrap();
    let right = pd_client.get_region(&max_key).unwrap();

    (region, left, right)
}

#[test]
fn test_pause_split_when_snap_gen_will_split() {
    let is_generating_snapshot = "is_generating_snapshot";
    fail::cfg(is_generating_snapshot, "return()").unwrap();

    let (region, left, right) = gen_split_region();

    assert_ne!(left, right);
    assert_eq!(region.get_start_key(), left.get_start_key());
    assert_eq!(region.get_end_key(), right.get_end_key());

    fail::remove(is_generating_snapshot);
}

#[test]
fn test_pause_split_when_snap_gen_never_split() {
    let is_generating_snapshot = "is_generating_snapshot";
    let region_split_skip_max_count = "region_split_skip_max_count";
    fail::cfg(region_split_skip_max_count, "return()").unwrap();
    fail::cfg(is_generating_snapshot, "return()").unwrap();

    let (region, left, right) = gen_split_region();

    assert_eq!(region, left);
    assert_eq!(left, right);

    fail::remove(is_generating_snapshot);
    fail::remove(region_split_skip_max_count);
}

type FilterSender<T> = Mutex<mpsc::Sender<T>>;

// Filter prevote message and record the range.
struct PrevoteRangeFilter {
    filter: RegionPacketFilter,
    before: Option<FilterSender<(Vec<u8>, Vec<u8>)>>,
    after: Option<FilterSender<()>>,
}

impl Filter for PrevoteRangeFilter {
    fn before(&self, msgs: &mut Vec<RaftMessage>) -> Result<()> {
        self.filter.before(msgs)?;
        if let Some(msg) = msgs.iter().rfind(|m| is_vote_msg(m.get_message())) {
            let start_key = msg.get_start_key().to_owned();
            let end_key = msg.get_end_key().to_owned();
            if let Some(before) = self.before.as_ref() {
                let tx = before.lock().unwrap();
                let _ = tx.send((start_key, end_key));
            }
        }
        Ok(())
    }
    fn after(&self, _: Result<()>) -> Result<()> {
        if let Some(after) = self.after.as_ref() {
            let tx = after.lock().unwrap();
            let _ = tx.send(());
        }
        Ok(())
    }
}

#[test_case(test_raftstore::new_node_cluster)]
#[test_case(test_raftstore_v2::new_node_cluster)]
fn test_region_size_after_split() {
    let mut cluster = new_cluster(0, 1);
    cluster.cfg.raft_store.right_derive_when_split = true;
    cluster.cfg.raft_store.split_region_check_tick_interval = ReadableDuration::millis(100);
    cluster.cfg.raft_store.pd_heartbeat_tick_interval = ReadableDuration::millis(100);
    cluster.cfg.raft_store.region_split_check_diff = Some(ReadableSize(10));
    let region_max_size = 1440;
    let region_split_size = 960;
    cluster.cfg.coprocessor.region_max_size = Some(ReadableSize(region_max_size));
    cluster.cfg.coprocessor.region_split_size = Some(ReadableSize(region_split_size));
    let pd_client = cluster.pd_client.clone();
    pd_client.disable_default_operator();
    let _r = cluster.run_conf_change();

    // insert 20 key value pairs into the cluster.
    // from 000000001 to 000000020
    let mut range = 1..;
    put_till_size(&mut cluster, region_max_size - 100, &mut range);
    sleep_ms(100);
    // disable check split.
    fail::cfg("on_split_region_check_tick", "return").unwrap();
    let max_key = put_till_size(&mut cluster, region_max_size, &mut range);
    // split by use key, split region 1 to region 1 and region 2.
    // region 1: ["000000010",""]
    // region 2: ["","000000010")
    let region = pd_client.get_region(&max_key).unwrap();
    cluster.must_split(&region, b"000000010");
    let size = cluster
        .pd_client
        .get_region_approximate_size(region.get_id())
        .unwrap_or_default();
    assert!(size >= region_max_size - 100, "{}", size);

    let region = pd_client.get_region(b"000000009").unwrap();
    let size1 = cluster
        .pd_client
        .get_region_approximate_size(region.get_id())
        .unwrap_or_default();
    assert_eq!(0, size1, "{}", size1);

    // split region by size check, the region 1 will be split to region 1 and region
    // 3. and the region3 will contains one half region size data.
    let region = pd_client.get_region(&max_key).unwrap();
    pd_client.split_region(region.clone(), CheckPolicy::Scan, vec![]);
    sleep_ms(200);
    let size2 = cluster
        .pd_client
        .get_region_approximate_size(region.get_id())
        .unwrap_or_default();
    assert!(size > size2, "{}:{}", size, size2);
    fail::remove("on_split_region_check_tick");

    let region = pd_client.get_region(b"000000010").unwrap();
    let size3 = cluster
        .pd_client
        .get_region_approximate_size(region.get_id())
        .unwrap_or_default();
    assert!(size3 > 0, "{}", size3);
}

// Test if a peer is created from splitting when another initialized peer with
// the same region id has already existed. In previous implementation, it can be
// created and panic will happen because there are two initialized peer with the
// same region id.
#[test]
fn test_split_not_to_split_existing_region() {
    let mut cluster = new_node_cluster(0, 4);
    configure_for_merge(&mut cluster.cfg);
    cluster.cfg.raft_store.right_derive_when_split = true;
    cluster.cfg.raft_store.apply_batch_system.max_batch_size = Some(1);
    cluster.cfg.raft_store.apply_batch_system.pool_size = 2;
    let pd_client = Arc::clone(&cluster.pd_client);
    pd_client.disable_default_operator();

    let r1 = cluster.run_conf_change();
    pd_client.must_add_peer(r1, new_peer(2, 2));
    pd_client.must_add_peer(r1, new_peer(3, 3));

    let mut region_a = pd_client.get_region(b"k1").unwrap();
    // [-∞, k2), [k2, +∞)
    //    b         a
    cluster.must_split(&region_a, b"k2");

    cluster.put(b"k0", b"v0").unwrap();
    must_get_equal(&cluster.get_engine(3), b"k0", b"v0");

    let region_b = pd_client.get_region(b"k0").unwrap();
    let peer_b_1 = find_peer(&region_b, 1).cloned().unwrap();
    cluster.must_transfer_leader(region_b.get_id(), peer_b_1);

    let peer_b_3 = find_peer(&region_b, 3).cloned().unwrap();
    assert_eq!(peer_b_3.get_id(), 1003);
    let on_handle_apply_1003_fp = "on_handle_apply_1003";
    fail::cfg(on_handle_apply_1003_fp, "pause").unwrap();
    // [-∞, k1), [k1, k2), [k2, +∞)
    //    c         b          a
    cluster.must_split(&region_b, b"k1");

    pd_client.must_remove_peer(region_b.get_id(), peer_b_3);
    pd_client.must_add_peer(region_b.get_id(), new_peer(4, 4));

    let mut region_c = pd_client.get_region(b"k0").unwrap();
    let peer_c_3 = find_peer(&region_c, 3).cloned().unwrap();
    pd_client.must_remove_peer(region_c.get_id(), peer_c_3);
    pd_client.must_add_peer(region_c.get_id(), new_peer(4, 5));
    // [-∞, k2), [k2, +∞)
    //     c        a
    pd_client.must_merge(region_b.get_id(), region_c.get_id());

    region_a = pd_client.get_region(b"k2").unwrap();
    let peer_a_3 = find_peer(&region_a, 3).cloned().unwrap();
    pd_client.must_remove_peer(region_a.get_id(), peer_a_3);
    pd_client.must_add_peer(region_a.get_id(), new_peer(4, 6));
    // [-∞, +∞)
    //    c
    pd_client.must_merge(region_a.get_id(), region_c.get_id());

    region_c = pd_client.get_region(b"k1").unwrap();
    // [-∞, k2), [k2, +∞)
    //     d        c
    cluster.must_split(&region_c, b"k2");

    let peer_c_4 = find_peer(&region_c, 4).cloned().unwrap();
    pd_client.must_remove_peer(region_c.get_id(), peer_c_4);
    pd_client.must_add_peer(region_c.get_id(), new_peer(3, 7));

    cluster.put(b"k2", b"v2").unwrap();
    must_get_equal(&cluster.get_engine(3), b"k2", b"v2");

    fail::remove(on_handle_apply_1003_fp);

    // If peer_c_3 is created, `must_get_none` will fail.
    must_get_none(&cluster.get_engine(3), b"k0");
}

// Test if a peer is created from splitting when another initialized peer with
// the same region id existed before and has been destroyed now.
#[test]
fn test_split_not_to_split_existing_tombstone_region() {
    let mut cluster = new_node_cluster(0, 3);
    configure_for_merge(&mut cluster.cfg);
    cluster.cfg.raft_store.right_derive_when_split = true;
    cluster.cfg.raft_store.store_batch_system.max_batch_size = Some(1);
    cluster.cfg.raft_store.store_batch_system.pool_size = 2;
    cluster.cfg.raft_store.apply_batch_system.max_batch_size = Some(1);
    cluster.cfg.raft_store.apply_batch_system.pool_size = 2;
    let pd_client = Arc::clone(&cluster.pd_client);
    pd_client.disable_default_operator();

    fail::cfg("on_raft_gc_log_tick", "return()").unwrap();
    let r1 = cluster.run_conf_change();

    pd_client.must_add_peer(r1, new_peer(3, 3));

    assert_eq!(r1, 1);
    let before_check_snapshot_1_2_fp = "before_check_snapshot_1_2";
    fail::cfg(before_check_snapshot_1_2_fp, "pause").unwrap();
    pd_client.must_add_peer(r1, new_peer(2, 2));

    cluster.must_put(b"k1", b"v1");
    cluster.must_put(b"k2", b"v2");

    let region = pd_client.get_region(b"k1").unwrap();
    cluster.must_split(&region, b"k2");
    cluster.must_put(b"k22", b"v22");

    must_get_equal(&cluster.get_engine(2), b"k1", b"v1");

    let left = pd_client.get_region(b"k1").unwrap();
    let left_peer_2 = find_peer(&left, 2).cloned().unwrap();
    pd_client.must_remove_peer(left.get_id(), left_peer_2);
    must_get_none(&cluster.get_engine(2), b"k1");

    let on_handle_apply_2_fp = "on_handle_apply_2";
    fail::cfg("on_handle_apply_2", "pause").unwrap();

    fail::remove(before_check_snapshot_1_2_fp);

    // Wait for the logs
    sleep_ms(100);

    // If left_peer_2 can be created, dropping all msg to make it exist.
    cluster.add_send_filter(IsolationFilterFactory::new(2));
    // Also don't send check stale msg to PD
    let peer_check_stale_state_fp = "peer_check_stale_state";
    fail::cfg(peer_check_stale_state_fp, "return()").unwrap();

    fail::remove(on_handle_apply_2_fp);

    // If value of `k22` is equal to `v22`, the previous split log must be applied.
    must_get_equal(&cluster.get_engine(2), b"k22", b"v22");

    // If left_peer_2 is created, `must_get_none` will fail.
    must_get_none(&cluster.get_engine(2), b"k1");

    cluster.clear_send_filters();

    pd_client.must_add_peer(left.get_id(), new_peer(2, 4));

    must_get_equal(&cluster.get_engine(2), b"k1", b"v1");
}

#[test]
fn test_stale_peer_handle_snap() {
    test_stale_peer_handle_raft_msg("on_snap_msg_1000_2");
}

#[test]
fn test_stale_peer_handle_vote() {
    test_stale_peer_handle_raft_msg("on_vote_msg_1000_2");
}

#[test]
fn test_stale_peer_handle_append() {
    test_stale_peer_handle_raft_msg("on_append_msg_1000_2");
}

#[test]
fn test_stale_peer_handle_heartbeat() {
    test_stale_peer_handle_raft_msg("on_heartbeat_msg_1000_2");
}

fn test_stale_peer_handle_raft_msg(on_handle_raft_msg_1000_2_fp: &str) {
    // The following diagram represents the final state of the test:
    //
    //                    ┌───────────┐  ┌───────────┐  ┌───────────┐
    //                    │           │  │           │  │           │
    //      Region 1      │ Peer 1    │  │ Peer 2    │  │ Peer 3    │
    //      [k2, +∞)      │           │  │           │  │           │
    // ───────────────────┼───────────┼──┼───────────┼──┼───────────┼──
    //                    │           │  │           │  │           │
    //      Region 1000   │ Peer 1001 │  │ Peer 1003 │  │ Peer 1002 │
    //      (-∞, k2)      │           │  │           │  │           │
    //                    └───────────┘  └───────────┘  └───────────┘
    //                       Store 1        Store 2        Store 3
    //
    // In this test, there is a split operation and Peer 1003 will be created
    // twice (by raft message and by split). The new Peer 1003 will replace the
    // old Peer 1003 and but it will be immediately removed. This test verifies
    // that TiKV would not panic if the old Peer 1003 continues to process a
    // remaining raft message (which may be a snapshot/vote/heartbeat/append
    // message).

    let mut cluster = new_node_cluster(0, 3);
    configure_for_merge(&mut cluster.cfg);
    cluster.cfg.raft_store.right_derive_when_split = true;
    cluster.cfg.raft_store.store_batch_system.max_batch_size = Some(1);
    cluster.cfg.raft_store.store_batch_system.pool_size = 2;
    cluster.cfg.raft_store.apply_batch_system.max_batch_size = Some(1);
    cluster.cfg.raft_store.apply_batch_system.pool_size = 2;
    let pd_client = Arc::clone(&cluster.pd_client);
    pd_client.disable_default_operator();

    fail::cfg("on_raft_gc_log_tick", "return()").unwrap();
    let r1 = cluster.run_conf_change();
    // Add Peer 3
    pd_client.must_add_peer(r1, new_peer(3, 3));
    assert_eq!(r1, 1);

    // Pause the snapshot apply of Peer 2.
    let before_check_snapshot_1_2_fp = "before_check_snapshot_1_2";
    fail::cfg(before_check_snapshot_1_2_fp, "pause").unwrap();

    // Add Peer 2. The peer will be created but stuck at applying snapshot due
    // to the failpoint above.
    pd_client.must_add_peer(r1, new_peer(2, 2));
    cluster.must_put(b"k1", b"v1");

    // Before the split, pause Peer 1003 when processing a certain raft message.
    // The message type depends on the failpoint name input.
    fail::cfg(on_handle_raft_msg_1000_2_fp, "pause").unwrap();

    // Split the region into Region 1 and Region 1000. Peer 1003 will be created
    // for the first time when it receives a raft message from Peer 1001, but it
    // will remain uninitialized because it's paused due to the failpoint above.
    let region = pd_client.get_region(b"k1").unwrap();

    cluster.must_split(&region, b"k2");
    cluster.must_put(b"k22", b"v22");

    // Check that Store 2 doesn't have any data yet.
    must_get_none(&cluster.get_engine(2), b"k1");
    must_get_none(&cluster.get_engine(2), b"k22");

    // Unblock Peer 2. It will proceed to apply the split operation, which
    // creates Peer 1003 for the second time and replaces the old Peer 1003.
    fail::remove(before_check_snapshot_1_2_fp);

    // Verify that data can be accessed from Peer 2 and the new Peer 1003.
    must_get_equal(&cluster.get_engine(2), b"k1", b"v1");
    must_get_equal(&cluster.get_engine(2), b"k22", b"v22");

    // Immediately remove the new Peer 1003. This removes the region metadata.
    let left = pd_client.get_region(b"k1").unwrap();
    let left_peer_2 = find_peer(&left, 2).cloned().unwrap();
    pd_client.must_remove_peer(left.get_id(), left_peer_2);
    must_get_none(&cluster.get_engine(2), b"k1");
    must_get_equal(&cluster.get_engine(2), b"k22", b"v22");

    // Unblock the old Peer 1003 so that it can continue to process its raft
    // message. It would lead to a panic when it processes a snapshot message if
    // #17469 is not fixed.
    fail::remove(on_handle_raft_msg_1000_2_fp);

    // Waiting for the stale peer to handle its raft message.
    sleep_ms(300);

    must_get_none(&cluster.get_engine(2), b"k1");
    must_get_equal(&cluster.get_engine(2), b"k22", b"v22");
}

// TiKV uses memory lock to control the order between spliting and creating
// new peer. This case test if tikv continues split if the peer is destroyed
// after memory lock check.
#[test]
fn test_split_continue_when_destroy_peer_after_mem_check() {
    let mut cluster = new_node_cluster(0, 3);
    configure_for_merge(&mut cluster.cfg);
    cluster.cfg.raft_store.right_derive_when_split = true;
    cluster.cfg.raft_store.store_batch_system.max_batch_size = Some(1);
    cluster.cfg.raft_store.store_batch_system.pool_size = 2;
    cluster.cfg.raft_store.apply_batch_system.max_batch_size = Some(1);
    cluster.cfg.raft_store.apply_batch_system.pool_size = 2;
    let pd_client = Arc::clone(&cluster.pd_client);
    pd_client.disable_default_operator();

    fail::cfg("on_raft_gc_log_tick", "return()").unwrap();
    let r1 = cluster.run_conf_change();

    pd_client.must_add_peer(r1, new_peer(3, 3));

    assert_eq!(r1, 1);
    let before_check_snapshot_1_2_fp = "before_check_snapshot_1_2";
    fail::cfg(before_check_snapshot_1_2_fp, "pause").unwrap();
    let before_check_snapshot_1000_2_fp = "before_check_snapshot_1000_2";
    fail::cfg(before_check_snapshot_1000_2_fp, "pause").unwrap();
    pd_client.must_add_peer(r1, new_peer(2, 2));

    cluster.must_put(b"k1", b"v1");
    cluster.must_put(b"k2", b"v2");

    let region = pd_client.get_region(b"k1").unwrap();
    cluster.must_split(&region, b"k2");
    cluster.must_put(b"k22", b"v22");

    must_get_none(&cluster.get_engine(2), b"k1");

    let left = pd_client.get_region(b"k1").unwrap();
    let left_peer_2 = find_peer(&left, 2).cloned().unwrap();
    pd_client.must_remove_peer(left.get_id(), left_peer_2);

    // Make sure it finish mem check before destroying.
    let (mem_check_tx, mem_check_rx) = crossbeam::channel::bounded(0);
    let on_handle_apply_split_2_fp = "on_handle_apply_split_2_after_mem_check";
    fail::cfg_callback(on_handle_apply_split_2_fp, move || {
        let _ = mem_check_tx.send(());
        let _ = mem_check_tx.send(());
    })
    .unwrap();

    // So region 1 will start apply snapshot and split.
    fail::remove(before_check_snapshot_1_2_fp);

    // Wait for split mem check
    mem_check_rx.recv_timeout(Duration::from_secs(3)).unwrap();

    let (destroy_tx, destroy_rx) = crossbeam::channel::bounded(0);
    fail::cfg_callback("raft_store_finish_destroy_peer", move || {
        let _ = destroy_tx.send(());
    })
    .unwrap();

    // Resume region 1000 processing and wait till it's destroyed.
    fail::remove(before_check_snapshot_1000_2_fp);
    destroy_rx.recv_timeout(Duration::from_secs(3)).unwrap();

    // If left_peer_2 can be created, dropping all msg to make it exist.
    cluster.add_send_filter(IsolationFilterFactory::new(2));
    // Also don't send check stale msg to PD
    let peer_check_stale_state_fp = "peer_check_stale_state";
    fail::cfg(peer_check_stale_state_fp, "return()").unwrap();

    // Resume split.
    fail::remove(on_handle_apply_split_2_fp);
    mem_check_rx.recv_timeout(Duration::from_secs(3)).unwrap();

    // If value of `k22` is equal to `v22`, the previous split log must be applied.
    must_get_equal(&cluster.get_engine(2), b"k22", b"v22");

    // Once it's marked split in memcheck, destroy should not write tombstone
    // otherwise it will break the region states. Hence split should continue.
    must_get_equal(&cluster.get_engine(2), b"k1", b"v1");

    cluster.clear_send_filters();
    fail::remove(peer_check_stale_state_fp);

    must_get_none(&cluster.get_engine(2), b"k1");
}

#[test]
fn test_async_destroy_completion_after_same_id_split() {
    check_async_destroy_completion_during_same_id_split(false);
}

#[test]
fn test_async_destroy_finalization_after_same_id_split() {
    check_async_destroy_completion_during_same_id_split(true);
}

fn check_async_destroy_completion_during_same_id_split(completion_received: bool) {
    let mut cluster = new_node_cluster(0, 3);
    configure_for_merge(&mut cluster.cfg);
    cluster.cfg.raft_store.right_derive_when_split = true;
    cluster.cfg.raft_store.store_batch_system.max_batch_size = Some(1);
    cluster.cfg.raft_store.store_batch_system.pool_size = 2;
    cluster.cfg.raft_store.apply_batch_system.max_batch_size = Some(1);
    cluster.cfg.raft_store.apply_batch_system.pool_size = 2;
    let pd_client = Arc::clone(&cluster.pd_client);
    pd_client.disable_default_operator();
    fail::cfg("on_raft_gc_log_tick", "return()").unwrap();
    let region_id = cluster.run_conf_change();
    assert_eq!(region_id, 1);
    pd_client.must_add_peer(region_id, new_peer(3, 3));

    // Store 2 first creates an uninitialized split child from Raft messages.
    // Hold both snapshots until the parent can replay its split log.
    let parent_snapshot = "before_check_snapshot_1_2";
    let child_snapshot = "before_check_snapshot_1000_2";
    fail::cfg(parent_snapshot, "pause").unwrap();
    fail::cfg(child_snapshot, "pause").unwrap();
    pd_client.must_add_peer(region_id, new_peer(2, 2));
    cluster.must_put(b"k1", b"v1");
    cluster.must_put(b"k2", b"v2");
    let region = pd_client.get_region(b"k1").unwrap();
    cluster.must_split(&region, b"k2");
    cluster.must_put(b"k22", b"v22");
    must_get_none(&cluster.get_engine(2), b"k1");
    let left = pd_client.get_region(b"k1").unwrap();
    let child_peer = find_peer(&left, 2).cloned().unwrap();
    pd_client.must_remove_peer(left.get_id(), child_peer.clone());

    // Mark the child for split replacement, but let its removal start before
    // the parent persists and registers that replacement.
    let (split_tx, split_rx) = crossbeam::channel::bounded(0);
    let split_check = "on_handle_apply_split_2_after_mem_check";
    fail::cfg_callback(split_check, move || {
        let _ = split_tx.send(());
        let _ = split_tx.send(());
    })
    .unwrap();
    fail::remove(parent_snapshot);
    split_rx.recv_timeout(Duration::from_secs(5)).unwrap();

    // Exercise both routing to a replacement and finalizing the old FSM after
    // it has already received completion. Neither may touch the replacement.
    let completion_gate = if completion_received {
        "raft_store_after_destroy_peer"
    } else {
        "before_clear_peer_meta"
    };
    let (started_tx, started_rx) = crossbeam::channel::bounded(0);
    let (resume_tx, resume_rx) = crossbeam::channel::bounded::<()>(0);
    fail::cfg_callback(completion_gate, move || {
        let _ = started_tx.send(());
        let _ = resume_rx.recv();
    })
    .unwrap();
    let (stale_tx, stale_rx) = mpsc::channel();
    fail::cfg_callback("on_stale_destroy_peer_completion", move || {
        stale_tx.send(()).unwrap();
    })
    .unwrap();
    fail::remove(child_snapshot);
    started_rx.recv_timeout(Duration::from_secs(5)).unwrap();

    // Keep the split-created child alive even though PD has already removed it.
    cluster.add_send_filter(IsolationFilterFactory::new(2));
    fail::cfg("peer_check_stale_state", "return()").unwrap();
    fail::remove(split_check);
    split_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    must_get_equal(&cluster.get_engine(2), b"k22", b"v22");
    must_get_equal(&cluster.get_engine(2), b"k1", b"v1");
    for _ in 0..500 {
        let ready = cluster.store_metas[&2]
            .lock()
            .unwrap()
            .regions
            .get(&left.get_id())
            .is_some_and(|r| !r.get_peers().is_empty());
        if ready {
            break;
        }
        sleep_ms(10);
    }
    let replacement = cluster.store_metas[&2].lock().unwrap().regions[&left.get_id()].clone();
    assert_eq!(find_peer(&replacement, 2), Some(&child_peer));

    drop(resume_tx);
    stale_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    fail::remove(completion_gate);
    fail::remove("on_stale_destroy_peer_completion");

    // Check routing as well as data: a stale completion must not close the new
    // mailbox or erase its shared Region/read metadata.
    let response = cluster
        .call_command_on_node(
            2,
            new_status_request(left.get_id(), child_peer, new_region_leader_cmd()),
            Duration::from_secs(5),
        )
        .unwrap();
    assert!(!response.get_header().has_error(), "{:?}", response);
    {
        let meta = cluster.store_metas[&2].lock().unwrap();
        assert_eq!(meta.regions[&left.get_id()], replacement);
        assert!(meta.readers.contains_key(&left.get_id()));
        assert!(meta.region_read_progress.get(&left.get_id()).is_some());
    }
    must_get_equal(&cluster.get_engine(2), b"k1", b"v1");
    cluster.clear_send_filters();
    fail::remove("peer_check_stale_state");
    must_get_none(&cluster.get_engine(2), b"k1");
}

// Test if a peer can be created from splitting when another uninitialied peer
// with the same peer id has been created on this store.
#[test]
fn test_split_should_split_existing_same_uninitialied_peer() {
    let mut cluster = new_node_cluster(0, 3);
    configure_for_merge(&mut cluster.cfg);
    cluster.cfg.raft_store.right_derive_when_split = true;
    cluster.cfg.raft_store.store_batch_system.max_batch_size = Some(1);
    cluster.cfg.raft_store.store_batch_system.pool_size = 2;
    cluster.cfg.raft_store.apply_batch_system.max_batch_size = Some(1);
    cluster.cfg.raft_store.apply_batch_system.pool_size = 2;
    let pd_client = Arc::clone(&cluster.pd_client);
    pd_client.disable_default_operator();

    fail::cfg("on_raft_gc_log_tick", "return()").unwrap();
    fail::cfg("peer_check_stale_state", "return()").unwrap();

    let r1 = cluster.run_conf_change();

    pd_client.must_add_peer(r1, new_peer(3, 3));

    assert_eq!(r1, 1);

    let before_check_snapshot_1_2_fp = "before_check_snapshot_1_2";
    fail::cfg(before_check_snapshot_1_2_fp, "pause").unwrap();

    pd_client.must_add_peer(r1, new_peer(2, 2));

    cluster.must_put(b"k1", b"v1");
    cluster.must_put(b"k2", b"v2");

    let before_check_snapshot_1000_2_fp = "before_check_snapshot_1000_2";
    fail::cfg(before_check_snapshot_1000_2_fp, "pause").unwrap();

    let region = pd_client.get_region(b"k1").unwrap();
    cluster.must_split(&region, b"k2");
    let left = pd_client.get_region(b"k1").unwrap();
    assert_eq!(left.get_id(), 1000);

    cluster.must_put(b"k11", b"v11");

    // Wait for region 1000 sending heartbeat and snapshot to store 2
    sleep_ms(200);

    fail::remove(before_check_snapshot_1_2_fp);
    // peer 2 applied snapshot
    must_get_equal(&cluster.get_engine(2), b"k1", b"v1");

    fail::remove(before_check_snapshot_1000_2_fp);

    must_get_equal(&cluster.get_engine(2), b"k11", b"v11");
}

// Test if a peer can be created from splitting when another uninitialied peer
// with different peer id has been created on this store.
#[test]
fn test_split_not_to_split_existing_different_uninitialied_peer() {
    let mut cluster = new_node_cluster(0, 3);
    configure_for_merge(&mut cluster.cfg);
    cluster.cfg.raft_store.right_derive_when_split = true;
    cluster.cfg.raft_store.store_batch_system.max_batch_size = Some(1);
    cluster.cfg.raft_store.store_batch_system.pool_size = 2;
    cluster.cfg.raft_store.apply_batch_system.max_batch_size = Some(1);
    cluster.cfg.raft_store.apply_batch_system.pool_size = 2;
    let pd_client = Arc::clone(&cluster.pd_client);
    pd_client.disable_default_operator();

    fail::cfg("on_raft_gc_log_tick", "return()").unwrap();
    let r1 = cluster.run_conf_change();
    assert_eq!(r1, 1);

    cluster.must_put(b"k0", b"v0");
    pd_client.must_add_peer(r1, new_peer(3, 3));
    must_get_equal(&cluster.get_engine(3), b"k0", b"v0");

    let before_check_snapshot_1_2_fp = "before_check_snapshot_1_2";
    fail::cfg(before_check_snapshot_1_2_fp, "pause").unwrap();

    pd_client.must_add_peer(r1, new_peer(2, 2));

    cluster.must_put(b"k1", b"v1");
    cluster.must_put(b"k2", b"v2");

    // Wait for region 1 sending heartbeat and snapshot to store 2
    sleep_ms(200);

    cluster.add_send_filter(IsolationFilterFactory::new(2));

    let region = pd_client.get_region(b"k1").unwrap();
    cluster.must_split(&region, b"k2");
    let left = pd_client.get_region(b"k1").unwrap();
    assert_eq!(left.get_id(), 1000);
    let left_peer_2 = find_peer(&left, 2).cloned().unwrap();

    pd_client.must_remove_peer(left.get_id(), left_peer_2);
    pd_client.must_add_peer(left.get_id(), new_peer(2, 4));

    let before_check_snapshot_1000_2_fp = "before_check_snapshot_1000_2";
    fail::cfg(before_check_snapshot_1000_2_fp, "pause").unwrap();

    cluster.clear_send_filters();

    // Wait for region 1000 sending heartbeat and snapshot to store 2
    sleep_ms(200);

    fail::remove(before_check_snapshot_1_2_fp);

    // peer 2 applied snapshot
    must_get_equal(&cluster.get_engine(2), b"k2", b"v2");
    // But only the right part because there is a peer 4 of region 1000 on local
    // store
    must_get_none(&cluster.get_engine(2), b"k1");

    fail::remove(before_check_snapshot_1000_2_fp);
    must_get_equal(&cluster.get_engine(2), b"k1", b"v1");
}

/// A filter that collects all snapshots.
///
/// It's different from the one in simulate_transport in three aspects:
/// 1. It will not flush the collected snapshots.
/// 2. It will not report error when collecting snapshots.
/// 3. It callers can access the collected snapshots.
pub struct CollectSnapshotFilter {
    pending_msg: Arc<Mutex<HashMap<u64, RaftMessage>>>,
    pending_count_sender: Mutex<mpsc::Sender<usize>>,
}

impl CollectSnapshotFilter {
    pub fn new(sender: mpsc::Sender<usize>) -> CollectSnapshotFilter {
        CollectSnapshotFilter {
            pending_msg: Arc::default(),
            pending_count_sender: Mutex::new(sender),
        }
    }
}

impl Filter for CollectSnapshotFilter {
    fn before(&self, msgs: &mut Vec<RaftMessage>) -> Result<()> {
        let mut to_send = vec![];
        let mut pending_msg = self.pending_msg.lock().unwrap();
        for msg in msgs.drain(..) {
            let (is_pending, from_peer_id) = {
                if msg.get_message().get_msg_type() == MessageType::MsgSnapshot {
                    let from_peer_id = msg.get_from_peer().get_id();
                    if pending_msg.contains_key(&from_peer_id) {
                        // Drop this snapshot message directly since it's from a seen peer
                        continue;
                    } else {
                        // Pile the snapshot from unseen peer
                        (true, from_peer_id)
                    }
                } else {
                    (false, 0)
                }
            };
            if is_pending {
                pending_msg.insert(from_peer_id, msg);
                let sender = self.pending_count_sender.lock().unwrap();
                sender.send(pending_msg.len()).unwrap();
            } else {
                to_send.push(msg);
            }
        }
        msgs.extend(to_send);
        check_messages(msgs)?;
        Ok(())
    }
}

/// If the uninitialized peer and split peer are fetched into one batch, and the
/// first one doesn't generate ready, the second one does, ready should not be
/// mapped to the first one.
#[test]
fn test_split_duplicated_batch() {
    let mut cluster = new_node_cluster(0, 3);
    configure_for_request_snapshot(&mut cluster.cfg);
    // Disable raft log gc in this test case.
    cluster.cfg.raft_store.raft_log_gc_tick_interval = ReadableDuration::secs(60);
    // Use one thread to make it more possible to be fetched into one batch.
    cluster.cfg.raft_store.store_batch_system.pool_size = 1;

    let pd_client = Arc::clone(&cluster.pd_client);
    // Disable default max peer count check.
    pd_client.disable_default_operator();

    let r1 = cluster.run_conf_change();
    cluster.must_put(b"k1", b"v1");
    pd_client.must_add_peer(r1, new_peer(2, 2));
    // Force peer 2 to be followers all the way.
    cluster.add_send_filter(CloneFilterFactory(
        RegionPacketFilter::new(r1, 2)
            .msg_type(MessageType::MsgRequestVote)
            .direction(Direction::Send),
    ));
    cluster.must_transfer_leader(r1, new_peer(1, 1));
    cluster.must_put(b"k3", b"v3");

    // Pile up snapshots of overlapped region ranges
    let (tx, rx) = mpsc::channel();
    let filter = CollectSnapshotFilter::new(tx);
    let pending_msgs = filter.pending_msg.clone();
    cluster.sim.wl().add_recv_filter(3, Box::new(filter));
    pd_client.must_add_peer(r1, new_peer(3, 3));
    let region = cluster.get_region(b"k1");
    // Ensure the snapshot of range ("", "") is sent and piled in filter.
    if let Err(e) = rx.recv_timeout(Duration::from_secs(1)) {
        panic!("the snapshot is not sent before split, e: {:?}", e);
    }
    // Split the region range and then there should be another snapshot for the
    // split ranges.
    cluster.must_split(&region, b"k2");
    // Ensure second is also sent and piled in filter.
    if let Err(e) = rx.recv_timeout(Duration::from_secs(1)) {
        panic!("the snapshot is not sent before split, e: {:?}", e);
    }

    let (tx1, rx1) = mpsc::sync_channel(0);
    let tx1 = Mutex::new(tx1);
    fail::cfg_callback("on_split", move || {
        // First is for notification, second is waiting for configuration.
        let _ = tx1.lock().unwrap().send(());
        let _ = tx1.lock().unwrap().send(());
    })
    .unwrap();

    let r2 = cluster.get_region(b"k0");
    let filter_r2 = Arc::new(AtomicBool::new(true));
    // So uninitialized peer will not generate ready for response.
    cluster.add_send_filter(CloneFilterFactory(
        RegionPacketFilter::new(r2.get_id(), 3)
            .when(filter_r2.clone())
            .direction(Direction::Recv),
    ));
    // So peer can catch up logs and execute split
    cluster.add_send_filter(CloneFilterFactory(
        RegionPacketFilter::new(r1, 3)
            .msg_type(MessageType::MsgSnapshot)
            .direction(Direction::Recv),
    ));
    cluster.sim.wl().clear_recv_filters(3);
    // Start applying snapshot in source peer.
    for (peer_id, msg) in pending_msgs.lock().unwrap().iter() {
        if *peer_id < 1000 {
            cluster.sim.wl().send_raft_msg(msg.clone()).unwrap();
        }
    }

    let (tx2, rx2) = mpsc::sync_channel(0);
    // r1 has split.
    rx1.recv_timeout(Duration::from_secs(3)).unwrap();
    // Notify uninitialized peer to be ready be fetched at next try.
    for (peer_id, msg) in pending_msgs.lock().unwrap().iter() {
        if *peer_id >= 1000 {
            cluster.sim.wl().send_raft_msg(msg.clone()).unwrap();
        }
    }
    let tx2 = Mutex::new(tx2);
    fail::cfg_callback("after_split", move || {
        // First is for notification, second is waiting for configuration.
        let _ = tx2.lock().unwrap().send(());
        let _ = tx2.lock().unwrap().send(());
    })
    .unwrap();
    // Resume on_split hook.
    rx1.recv_timeout(Duration::from_secs(3)).unwrap();
    // Pause at the end of on_split.
    rx2.recv_timeout(Duration::from_secs(3)).unwrap();
    // New peer is generated, no need to filter any more.
    filter_r2.store(false, Ordering::SeqCst);
    // Force generating new messages so split peer will be notified and ready to
    // be fetched at next try.
    cluster.must_put(b"k11", b"v11");
    // Exit on_split hook.
    rx2.recv_timeout(Duration::from_secs(3)).unwrap();
    must_get_equal(&cluster.get_engine(3), b"k11", b"v11");
}

/// We depend on split-check task to update approximate size of region even if
/// this region does not need to split.
#[test]
fn test_report_approximate_size_after_split_check() {
    let mut cluster = new_server_cluster(0, 3);
    cluster.cfg.raft_store = RaftstoreConfig::default();
    cluster.cfg.raft_store.pd_heartbeat_tick_interval = ReadableDuration::millis(100);
    cluster.cfg.raft_store.split_region_check_tick_interval = ReadableDuration::millis(100);
    cluster.cfg.raft_store.region_split_check_diff = Some(ReadableSize::kb(64));
    cluster.cfg.raft_store.raft_base_tick_interval = ReadableDuration::millis(50);
    cluster.cfg.raft_store.raft_store_max_leader_lease = ReadableDuration::millis(300);
    cluster.run();
    cluster.must_put_cf("write", b"k0", b"k1");
    let region_id = cluster.get_region_id(b"k0");
    let approximate_size = cluster
        .pd_client
        .get_region_approximate_size(region_id)
        .unwrap_or_default();
    let approximate_keys = cluster
        .pd_client
        .get_region_approximate_keys(region_id)
        .unwrap_or_default();
    // It's either 0 for uninialized or 1 for 0.
    assert!(
        approximate_size <= 1 && approximate_keys <= 1,
        "{} {}",
        approximate_size,
        approximate_keys,
    );
    let (tx, rx) = mpsc::channel();
    let tx = Arc::new(Mutex::new(tx));

    fail::cfg_callback("on_split_region_check_tick", move || {
        // notify split region tick
        let _ = tx.lock().unwrap().send(());
        let tx1 = tx.clone();
        fail::cfg_callback("on_approximate_region_size", move || {
            // notify split check finished
            let _ = tx1.lock().unwrap().send(());
            let tx2 = tx1.clone();
            fail::cfg_callback("test_raftstore::pd::region_heartbeat", move || {
                // notify heartbeat region
                let _ = tx2.lock().unwrap().send(());
            })
            .unwrap();
        })
        .unwrap();
    })
    .unwrap();
    let value = vec![1_u8; 8096];
    for i in 0..10 {
        let mut reqs = vec![];
        for j in 0..10 {
            let k = format!("k{}", i * 10 + j);
            reqs.push(new_put_cf_cmd("write", k.as_bytes(), &value));
        }
        cluster.batch_put("k100".as_bytes(), reqs).unwrap();
    }
    rx.recv().unwrap();
    fail::remove("on_split_region_check_tick");
    rx.recv().unwrap();
    fail::remove("on_approximate_region_size");
    rx.recv().unwrap();
    fail::remove("test_raftstore::pd::region_heartbeat");
    // Notifications may belong to an earlier check or a retry-hint-only
    // update. Wait for PD to receive statistics reflecting the writes.
    test_util::eventually(Duration::from_millis(10), Duration::from_secs(5), || {
        cluster
            .pd_client
            .get_region_approximate_size(region_id)
            .is_some_and(|size| size > approximate_size)
    });
    let size = cluster
        .pd_client
        .get_region_approximate_size(region_id)
        .unwrap_or_default();
    // The region does not split, but it still refreshes the approximate_size.
    let region_number = cluster.pd_client.get_regions_number();
    assert_eq!(region_number, 1);
    assert!(size > approximate_size);
}

#[test_case(test_raftstore::new_node_cluster)]
#[test_case(test_raftstore::new_server_cluster)]
fn test_disable_split_check() {
    let mut cluster = new_cluster(0, 1);
    cluster.cfg.raft_store.split_region_check_tick_interval = ReadableDuration::millis(50);
    cluster.cfg.raft_store.pd_heartbeat_tick_interval = ReadableDuration::millis(100);
    cluster.cfg.raft_store.region_split_check_diff = Some(ReadableSize(10));
    cluster.cfg.coprocessor.region_max_size = Some(ReadableSize(1440));
    cluster.cfg.coprocessor.region_split_size = Some(ReadableSize(960));
    cluster.cfg.coprocessor.enable_region_bucket = Some(false);
    let pd_client = cluster.pd_client.clone();
    pd_client.disable_default_operator();
    // Wait for PD's disable notification before allowing any split checks.
    fail::cfg("on_split_region_check_tick", "return").unwrap();
    let region_id = cluster.run_conf_change();
    cluster.must_put_cf(CF_WRITE, b"k0", b"v0");
    let region = cluster.get_region(b"k0");
    let peer = region.get_peers()[0].clone();
    let (change_tx, change_rx) = mpsc::channel();
    fail::cfg_callback("pd_after_change_split", move || {
        let _ = change_tx.send(());
    })
    .unwrap();
    let change_split = |enabled| {
        let mut resp = RegionHeartbeatResponse::default();
        resp.set_region_id(region_id);
        resp.set_region_epoch(region.get_region_epoch().clone());
        resp.set_target_peer(peer.clone());
        resp.mut_change_split().set_auto_split_enabled(enabled);
        pd_client.send_region_heartbeat_response(peer.get_store_id(), resp);
        change_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    };
    change_split(false);

    let scans = Arc::new(AtomicUsize::new(0));
    let scans1 = scans.clone();
    fail::cfg_callback("scan_split_keys", move || {
        scans1.fetch_add(1, Ordering::SeqCst);
    })
    .unwrap();
    let (check_tx, check_rx) = mpsc::channel();
    fail::cfg_callback("split_check_disabled", move || {
        let _ = check_tx.send(());
    })
    .unwrap();
    fail::remove("on_split_region_check_tick");

    let value = vec![0; 1024];
    for i in 1..10 {
        cluster.must_put_cf(CF_WRITE, format!("k{i:04}").as_bytes(), &value);
    }
    cluster.must_flush_cf(CF_WRITE, true);
    let engine = cluster.get_engine(peer.get_store_id());
    let read_stats = || {
        (
            get_region_approximate_size(&engine, &region, 0).unwrap(),
            get_region_approximate_keys(&engine, &region, 0).unwrap(),
        )
    };
    // A check racing with a flush can count both the memtable and its SST.
    // Wait for the stable post-flush values before comparing two write batches.
    let (old_size, old_keys) = read_stats();
    assert!(old_size >= 9 * 1024);
    assert!(old_keys >= 10);
    // Discard notifications caused by the initial writes and flush. The
    // following receives must correspond to idle split-check ticks.
    while check_rx.try_recv().is_ok() {}
    // Multiple ticks must keep running without scanning or requiring new writes.
    for _ in 0..3 {
        check_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    }
    test_util::eventually(Duration::from_millis(10), Duration::from_secs(5), || {
        pd_client.get_region_approximate_size(region_id) == Some(old_size)
            && pd_client.get_region_approximate_keys(region_id) == Some(old_keys)
    });
    for i in 10..20 {
        cluster.must_put_cf(CF_WRITE, format!("k{i:04}").as_bytes(), &value);
    }
    cluster.must_flush_cf(CF_WRITE, true);
    let (size, keys) = read_stats();
    assert!(size > old_size);
    assert!(keys > old_keys);
    test_util::eventually(Duration::from_millis(10), Duration::from_secs(5), || {
        pd_client.get_region_approximate_size(region_id) == Some(size)
            && pd_client.get_region_approximate_keys(region_id) == Some(keys)
    });
    assert_eq!(scans.load(Ordering::SeqCst), 0);
    assert_eq!(pd_client.get_regions_number(), 1);

    // An idle oversized Region must resume automatic splitting after re-enabling.
    change_split(true);
    test_util::eventually(Duration::from_millis(10), Duration::from_secs(5), || {
        pd_client.get_regions_number() > 1
    });
    assert!(scans.load(Ordering::SeqCst) > 0);
    fail::remove("pd_after_change_split");
    fail::remove("scan_split_keys");
    fail::remove("split_check_disabled");
}

#[test]
fn test_split_with_concurrent_pessimistic_locking() {
    let mut cluster = new_server_cluster(0, 2);
    cluster.cfg.pessimistic_txn.pipelined = true;
    cluster.cfg.pessimistic_txn.in_memory = true;
    let pd_client = Arc::clone(&cluster.pd_client);
    pd_client.disable_default_operator();

    cluster.run();

    cluster.must_transfer_leader(1, new_peer(1, 1));

    let addr = cluster.sim.rl().get_addr(1);
    let env = Arc::new(Environment::new(1));
    let channel = ChannelBuilder::new(env).connect(&addr);
    let client = TikvClient::new(channel);

    let mut mutation = Mutation::default();
    mutation.set_op(Op::PessimisticLock);
    mutation.key = b"key".to_vec();
    let mut req = PessimisticLockRequest::default();
    req.set_context(cluster.get_ctx(b"key"));
    req.set_mutations(vec![mutation].into());
    req.set_start_version(10);
    req.set_for_update_ts(10);
    req.set_primary_lock(b"key".to_vec());

    // 1. Locking happens when split invalidates in-memory pessimistic locks.
    // The pessimistic lock request has to fallback to propose locks. It should find
    // that the epoch has changed.
    fail::cfg("on_split_invalidate_locks", "pause").unwrap();
    cluster.split_region(&cluster.get_region(b"key"), b"a", Callback::None);
    thread::sleep(Duration::from_millis(300));

    let client2 = client.clone();
    let req2 = req.clone();
    let res = thread::spawn(move || client2.kv_pessimistic_lock(&req2).unwrap());
    thread::sleep(Duration::from_millis(200));
    fail::remove("on_split_invalidate_locks");
    let resp = res.join().unwrap();
    assert!(resp.get_region_error().has_epoch_not_match(), "{:?}", resp);

    // 2. Locking happens when split has finished
    // It needs to be rejected due to incorrect epoch, otherwise the lock may be
    // written to the wrong region.
    fail::cfg("txn_before_process_write", "pause").unwrap();
    req.set_context(cluster.get_ctx(b"key"));
    let res = thread::spawn(move || client.kv_pessimistic_lock(&req).unwrap());
    thread::sleep(Duration::from_millis(200));

    cluster.split_region(&cluster.get_region(b"key"), b"b", Callback::None);
    thread::sleep(Duration::from_millis(300));

    fail::remove("txn_before_process_write");
    let resp = res.join().unwrap();
    assert!(resp.get_region_error().has_epoch_not_match(), "{:?}", resp);
}

#[test]
fn test_split_retained_lock_prewrite_retry() {
    let (mut cluster, client, ctx) = must_new_and_configure_cluster_and_kv_client(|cluster| {
        cluster.cfg.pessimistic_txn.pipelined = true;
        cluster.cfg.pessimistic_txn.in_memory = true;
        cluster.cfg.raft_store.right_derive_when_split = true;
    });
    let key = Key::from_raw(b"k");
    must_kv_pessimistic_lock(&client, ctx.clone(), b"k".to_vec(), 10);
    let ext = cluster
        .must_get_snapshot_of_region(ctx.region_id)
        .ext()
        .get_txn_ext()
        .unwrap()
        .clone();
    let marked = || ext.pessimistic_locks.read().get(&key).unwrap().1;
    assert!(!marked());

    // Take the old snapshot, then let split get ahead of the prewrite in Raft.
    let timeout = Duration::from_secs(5);
    let pause = |name| {
        let (tx, rx) = crossbeam::channel::bounded(0);
        fail::cfg_callback(name, move || {
            tx.send_timeout((), timeout).unwrap();
            tx.send_timeout((), timeout).unwrap();
        })
        .unwrap();
        rx
    };
    let prewrite = pause("txn_before_process_write");
    let mut req = PrewriteRequest::default();
    req.set_context(ctx.clone());
    req.set_mutations(vec![new_mutation(Op::Put, b"k", b"v")].into());
    req.set_pessimistic_actions(vec![DoPessimisticCheck]);
    req.set_start_version(10);
    req.set_for_update_ts(10);
    req.set_primary_lock(b"k".to_vec());
    let first = client.kv_prewrite_async(&req).unwrap();
    prewrite.recv_timeout(timeout).unwrap();
    let split = pause("apply_before_split");
    cluster.split_region(
        &cluster.get_region(b"k"),
        Key::from_raw(b"a").as_encoded(),
        Callback::None,
    );
    split.recv_timeout(timeout).unwrap();
    prewrite.recv_timeout(timeout).unwrap();
    fail::remove("txn_before_process_write");
    test_util::eventually(Duration::from_millis(1), timeout, marked);
    split.recv_timeout(timeout).unwrap();
    fail::remove("apply_before_split");
    let resp = futures::executor::block_on(first).unwrap();
    assert!(resp.get_region_error().has_epoch_not_match(), "{:?}", resp);

    // The original region keeps k and its deletion mark across the split.
    let region = cluster.get_region_with(b"k", |r| r.get_region_epoch() != ctx.get_region_epoch());
    assert_eq!(region.id, ctx.region_id);
    assert!(marked());
    let ctx = cluster.get_ctx(b"k");
    req.set_context(ctx.clone());
    let resp = client.kv_prewrite(&req).unwrap();
    assert!(
        !resp.has_region_error() && resp.errors.is_empty(),
        "{:?}",
        resp
    );
    let evicted = ext.pessimistic_locks.read().get(&key).is_none();
    must_kv_commit(&client, ctx.clone(), vec![b"k".to_vec()], 10, 20, 20);
    let write = cluster.get_cf(CF_WRITE, key.append_ts(20.into()).as_encoded());
    assert!(
        evicted,
        "stale in-memory lock after prewrite, committed write: {:?}",
        write
    );
    assert_eq!(
        WriteRef::parse(&write.unwrap()).unwrap().write_type,
        WriteType::Put
    );
    must_kv_read_equal(&client, ctx, b"k".to_vec(), b"v".to_vec(), 30);
}

#[test]
fn test_split_pessimistic_locks_with_concurrent_prewrite() {
    let peer_size_limit = 512 << 10;
    let instance_size_limit = 100 << 20;
    let mut cluster = new_server_cluster(0, 2);
    cluster.cfg.pessimistic_txn.pipelined = true;
    cluster.cfg.pessimistic_txn.in_memory = true;
    let pd_client = Arc::clone(&cluster.pd_client);
    pd_client.disable_default_operator();

    cluster.run();

    cluster.must_transfer_leader(1, new_peer(1, 1));

    let addr = cluster.sim.rl().get_addr(1);
    let env = Arc::new(Environment::new(1));
    let channel = ChannelBuilder::new(env).connect(&addr);
    let client = TikvClient::new(channel);

    let mut mutation = Mutation::default();
    mutation.set_op(Op::Put);
    mutation.set_key(b"a".to_vec());
    mutation.set_value(b"v".to_vec());
    let mut req = PrewriteRequest::default();
    req.set_context(cluster.get_ctx(b"a"));
    req.set_mutations(vec![mutation].into());
    req.set_try_one_pc(true);
    req.set_start_version(20);
    req.set_primary_lock(b"a".to_vec());
    let resp = client.kv_prewrite(&req).unwrap();
    let commit_ts = resp.one_pc_commit_ts;

    let txn_ext = cluster
        .must_get_snapshot_of_region(1)
        .ext()
        .get_txn_ext()
        .unwrap()
        .clone();
    let lock_a = PessimisticLock {
        primary: b"a".to_vec().into_boxed_slice(),
        start_ts: 10.into(),
        ttl: 3000,
        for_update_ts: (commit_ts + 10).into(),
        min_commit_ts: (commit_ts + 10).into(),
        last_change: LastChange::make_exist(5.into(), 3),
        is_locked_with_conflict: false,
    };
    let lock_c = PessimisticLock {
        primary: b"c".to_vec().into_boxed_slice(),
        start_ts: 15.into(),
        ttl: 3000,
        for_update_ts: (commit_ts + 10).into(),
        min_commit_ts: (commit_ts + 10).into(),
        last_change: LastChange::make_exist(5.into(), 3),
        is_locked_with_conflict: false,
    };
    {
        let mut locks = txn_ext.pessimistic_locks.write();
        locks
            .insert(
                vec![(Key::from_raw(b"a"), lock_a), (Key::from_raw(b"c"), lock_c)],
                peer_size_limit,
                instance_size_limit,
            )
            .unwrap();
    }

    let mut mutation = Mutation::default();
    mutation.set_op(Op::Put);
    mutation.set_key(b"a".to_vec());
    mutation.set_value(b"v2".to_vec());
    let mut req = PrewriteRequest::default();
    req.set_context(cluster.get_ctx(b"a"));
    req.set_mutations(vec![mutation].into());
    req.set_pessimistic_actions(vec![DoPessimisticCheck]);
    req.set_start_version(10);
    req.set_for_update_ts(commit_ts + 20);
    req.set_primary_lock(b"a".to_vec());

    // First let prewrite get snapshot
    fail::cfg("txn_before_process_write", "pause").unwrap();
    let resp = thread::spawn(move || client.kv_prewrite(&req).unwrap());
    thread::sleep(Duration::from_millis(150));

    // In the meantime, split region.
    fail::cfg("on_split_invalidate_locks", "pause").unwrap();
    cluster.split_region(&cluster.get_region(b"key"), b"a", Callback::None);
    thread::sleep(Duration::from_millis(300));

    // PrewriteResponse should contain an EpochNotMatch instead of
    // PessimisticLockNotFound.
    fail::remove("txn_before_process_write");
    let resp = resp.join().unwrap();
    assert!(resp.get_region_error().has_epoch_not_match(), "{:?}", resp);

    fail::remove("on_split_invalidate_locks");
}

/// Logs are gced asynchronously. If an uninitialized peer is destroyed before
/// being replaced by split, then the asynchronous log gc response may arrive
/// after the peer is replaced, hence it will lead to incorrect memory state.
/// Actually, there is nothing to be gc for uninitialized peer. The case is to
/// guarantee such incorrect state will not happen.
#[test]
fn test_split_replace_skip_log_gc() {
    let mut cluster = new_node_cluster(0, 3);
    cluster.cfg.raft_store.raft_log_gc_count_limit = Some(15);
    cluster.cfg.raft_store.raft_log_gc_threshold = 15;
    cluster.cfg.raft_store.right_derive_when_split = true;
    cluster.cfg.raft_store.store_batch_system.max_batch_size = Some(1);
    cluster.cfg.raft_store.store_batch_system.pool_size = 2;
    let pd_client = cluster.pd_client.clone();

    // Disable default max peer number check.
    pd_client.disable_default_operator();
    let r = cluster.run_conf_change();
    pd_client.must_add_peer(r, new_peer(3, 3));
    cluster.must_put(b"k1", b"v1");
    must_get_equal(&cluster.get_engine(3), b"k1", b"v1");

    let before_check_snapshot_1_2_fp = "before_check_snapshot_1_2";
    fail::cfg(before_check_snapshot_1_2_fp, "pause").unwrap();

    // So the split peer on store 2 always uninitialized.
    let filter = RegionPacketFilter::new(1000, 2).msg_type(MessageType::MsgSnapshot);
    cluster.add_send_filter(CloneFilterFactory(filter));

    pd_client.must_add_peer(r, new_peer(2, 2));
    let region = pd_client.get_region(b"k1").unwrap();
    // [-∞, k2), [k2, +∞)
    //    b         a
    cluster.must_split(&region, b"k2");

    cluster.must_put(b"k3", b"v3");

    // Because a is not initialized, so b must be created using heartbeat on store
    // 3.

    // Simulate raft log gc stall.
    let gc_fp = "worker_gc_raft_log_flush";
    let destroy_fp = "destroy_peer_after_pending_move";

    fail::cfg(gc_fp, "pause").unwrap();
    let (tx, rx) = crossbeam::channel::bounded(0);
    fail::cfg_callback(destroy_fp, move || {
        let _ = tx.send(());
        let _ = tx.send(());
    })
    .unwrap();

    let left = pd_client.get_region(b"k1").unwrap();
    let left_peer_on_store_2 = find_peer(&left, 2).unwrap();
    pd_client.must_remove_peer(left.get_id(), left_peer_on_store_2.clone());
    // Wait till destroy is triggered.
    rx.recv_timeout(Duration::from_secs(3)).unwrap();
    // Make it split.
    fail::remove(before_check_snapshot_1_2_fp);
    // Wait till split is finished.
    must_get_equal(&cluster.get_engine(2), b"k3", b"v3");
    // Wait a little bit so the uninitialized peer is replaced.
    thread::sleep(Duration::from_millis(10));
    // Resume destroy.
    rx.recv_timeout(Duration::from_secs(3)).unwrap();
    // Resume gc.
    fail::remove(gc_fp);
    // Check store 3 is still working correctly.
    cluster.must_put(b"k4", b"v4");
    must_get_equal(&cluster.get_engine(2), b"k4", b"v4");
}

#[test]
fn test_split_store_channel_full() {
    let mut cluster = new_node_cluster(0, 1);
    cluster.cfg.raft_store.notify_capacity = 10;
    cluster.cfg.raft_store.store_batch_system.max_batch_size = Some(1);
    cluster.cfg.raft_store.messages_per_tick = 1;
    let pd_client = cluster.pd_client.clone();
    pd_client.disable_default_operator();
    cluster.run();
    cluster.must_put(b"k1", b"v1");
    cluster.must_put(b"k2", b"v2");
    let region = pd_client.get_region(b"k2").unwrap();
    let apply_fp = "before_nofity_apply_res";
    fail::cfg(apply_fp, "pause").unwrap();
    let (tx, rx) = mpsc::channel();
    cluster.split_region(
        &region,
        b"k2",
        Callback::write(Box::new(move |_| tx.send(()).unwrap())),
    );
    rx.recv().unwrap();
    let sender_fp = "loose_bounded_sender_check_interval";
    fail::cfg(sender_fp, "return").unwrap();
    let store_fp = "begin_raft_poller";
    fail::cfg(store_fp, "pause").unwrap();
    let raft_router = cluster.sim.read().unwrap().get_router(1).unwrap();
    for _ in 0..50 {
        raft_router.force_send(1, PeerMsg::Noop).unwrap();
    }
    fail::remove(apply_fp);
    fail::remove(store_fp);
    sleep_ms(300);
    let region = pd_client.get_region(b"k1").unwrap();
    assert_ne!(region.id, 1);
    fail::remove(sender_fp);
}

#[test]
fn test_split_during_cluster_shutdown() {
    // test case for raftstore-v2
    use test_raftstore_v2::*;

    let test_split = |split_fp| {
        let count = 1;
        let mut cluster = new_server_cluster(0, count);
        cluster.run();
        cluster.must_put(b"k1", b"v1");
        cluster.must_put(b"k2", b"v2");
        cluster.must_put(b"k3", b"v3");
        fail::cfg_callback(split_fp, move || {
            // After one second, mailboxes will be cleared in shutdown
            thread::sleep(Duration::from_secs(1));
        })
        .unwrap();

        let pd_client = cluster.pd_client.clone();
        let region = pd_client.get_region(b"k2").unwrap();
        let c = Box::new(move |_write_resp: WriteResponse| {});
        cluster.split_region(&region, b"k2", Callback::write(c));

        cluster.shutdown();
    };

    test_split("before_cluster_shutdown1");
    test_split("before_cluster_shutdown2");
}

// Test that split is handled pretty slow in one node, say node 2. Before node 2
// handles the split, the peer of the new split region on node 2 has been
// removed and added back sooner. So, when the new split region on node 2
// receives a heartbeat from it's leader, it creates a peer with higher peer id
// than the peer created due to the split on this node.
#[test]
fn test_split_race_with_conf_change() {
    // test case for raftstore-v2
    use test_raftstore_v2::*;

    let mut cluster = new_node_cluster(0, 3);
    configure_for_snapshot(&mut cluster.cfg);
    cluster.cfg.raft_store.right_derive_when_split = false;
    let pd_client = Arc::clone(&cluster.pd_client);
    pd_client.disable_default_operator();
    cluster.run();

    let split_key1 = b"k05";
    let region = cluster.get_region(split_key1);
    cluster.must_transfer_leader(region.get_id(), new_peer(1, 1));

    fail::cfg("on_apply_batch_split", "pause").unwrap();
    cluster.must_split(&region, split_key1);

    let region = pd_client.get_region(b"k10").unwrap();
    cluster.add_send_filter(CloneFilterFactory(
        RegionPacketFilter::new(region.get_id(), 3)
            .msg_type(MessageType::MsgSnapshot)
            .msg_type(MessageType::MsgAppend)
            .direction(Direction::Recv),
    ));

    let mut peer3 = region
        .get_peers()
        .iter()
        .find(|p| p.get_store_id() == 3)
        .unwrap()
        .clone();
    pd_client.must_remove_peer(region.get_id(), peer3.clone());
    peer3.set_id(2000);
    pd_client.must_add_peer(region.get_id(), peer3.clone());

    fail::remove("on_apply_batch_split");
    std::thread::sleep(Duration::from_millis(200));
    cluster.clear_send_filters();

    cluster.stop_node(2);
    cluster.must_put(b"k06", b"val");
    assert_eq!(cluster.must_get(b"k06").unwrap(), b"val".to_vec());
}

// split init races with request prevote should not send messages to store 0.
//
// 1. split region.
// 2. send split init to store because peer is no exist.
// 3. store receives request prevote from normal peer.
// 4. store receives split init.
// 5. store creates peer via request prevote.
// 6. store sends empty raft message to peer.
// 7. store sends split init to peer.
// 7. peer inserts peer(0,0) to cache and step the empty meassge.
// 8. peer handles split snapshot from split init and response to peer(0,0).
// 9. transport tries to resolve store 0.
//
// We must prevent peer incorrectly inserting peer(0,0) to cache and send
// messages to store 0.
#[test]
fn test_split_init_race_with_initial_msg_v2() {
    // test case for raftstore-v2
    use test_raftstore_v2::*;

    let mut cluster = new_server_cluster(0, 3);
    cluster.run();

    let split_key1 = b"k01";
    let region = cluster.get_region(split_key1);
    cluster.must_transfer_leader(
        region.get_id(),
        region
            .get_peers()
            .iter()
            .find(|p| p.get_store_id() == 1)
            .unwrap()
            .to_owned(),
    );

    // Drop initial messages to store 2.
    cluster.add_recv_filter_on_node(
        2,
        Box::new(DropMessageFilter::new(Arc::new(|m| {
            !is_initial_msg(m.get_message())
        }))),
    );
    let (tx, rx) = unbounded();
    cluster.add_send_filter_on_node(2, Box::new(TeeFilter { pipe: tx }));

    fail::cfg("on_store_2_split_init_race_with_initial_message", "return").unwrap();
    cluster.must_split(&region, split_key1);

    // Wait for store 2 split.
    let new_region = cluster.get_region(b"k00");
    let start = Instant::now();
    loop {
        sleep_ms(500);
        let region_state = cluster.region_local_state(new_region.get_id(), 2);
        if region_state.get_state() == PeerState::Normal {
            break;
        }
        if start.saturating_elapsed() > Duration::from_secs(5) {
            panic!("timeout");
        }
    }
    cluster.clear_send_filter_on_node(2);
    while let Ok(msg) = rx.recv_timeout(Duration::from_millis(500)) {
        if msg.get_to_peer().get_store_id() == 0 {
            panic!("must not send messages to store 0");
        }
    }
}

struct TeeFilter {
    pipe: Sender<RaftMessage>,
}

impl Filter for TeeFilter {
    fn before(&self, msgs: &mut Vec<RaftMessage>) -> Result<()> {
        for msg in msgs {
            let _ = self.pipe.send(msg.clone());
        }
        Ok(())
    }
}

// Split regions as well as parent will set has_dirty_data be true after
// applying batch split. And after completing tablet trim, has_dirty_data will
// be reset to be false. We encounterred a case where has_dirty_data may be true
// forever which leads to it unable to send snapshot after it becomes leader:
//
// 1. split region
// 2. the splitted region set has_dirty_data be true in `apply_snapshot`
// 3. the splitted region schedule tablet trim task in `on_applied_snapshot`
//    with tablet index 5
// 4. the splitted region received a snapshot sent from its leader
// 5. after finishing applying this snapshot, the tablet index in storage
//    changed to 6
// 6. tablet trim complete and callbacked to raftstore
// 7. tablet index cannot be matched, so fail to reset has_dirty_data
#[test]
fn test_not_reset_has_dirty_data_due_to_slow_split() {
    let mut cluster = test_raftstore_v2::new_server_cluster(0, 3);
    cluster.cfg.raft_store.raft_log_gc_count_limit = Some(15);
    cluster.cfg.raft_store.raft_log_gc_tick_interval = ReadableDuration::millis(20);
    cluster.run();

    cluster.must_transfer_leader(1, new_peer(1, 1));
    // split will be blocked for store 3
    fail::cfg("apply_before_split_1_3", "pause").unwrap();
    fail::cfg("finish_receiving_snapshot", "pause").unwrap();

    let region = cluster.get_region(b"");
    cluster.must_split(&region, b"k0080");

    cluster.add_recv_filter_on_node(3, Box::new(DropMessageFilter::new(Arc::new(|_| false))));

    // prepare some data and split
    for i in 0..40 {
        let k = format!("k{:04}", i);
        cluster.must_put(k.as_bytes(), b"val");
    }

    fail::cfg("tablet_trimmed_finished", "pause").unwrap();
    cluster.clear_recv_filter_on_node(3);

    fail::remove("apply_before_split_1_3");
    let (tx, rx) = channel::<()>();
    let tx = Arc::new(Mutex::new(tx));
    fail::cfg_callback("post_split_init_complete", move || {
        tx.lock().unwrap().send(()).unwrap();
    })
    .unwrap();
    rx.recv_timeout(std::time::Duration::from_secs(50)).unwrap();
    fail::remove("finish_receiving_snapshot");

    let (tx, rx) = channel::<()>();
    let tx = Arc::new(Mutex::new(tx));
    fail::cfg_callback("apply_snapshot_complete", move || {
        tx.lock().unwrap().send(()).unwrap();
    })
    .unwrap();
    rx.recv_timeout(std::time::Duration::from_secs(50)).unwrap();

    let split_region = cluster.get_region(b"k0010");
    cluster.must_transfer_leader(
        split_region.get_id(),
        split_region
            .get_peers()
            .iter()
            .find(|p| p.get_store_id() == 3)
            .unwrap()
            .clone(),
    );

    // ensure node 3 can send snapshot to node 1
    cluster.stop_node(1);
    for i in 40..80 {
        let k = format!("k{:04}", i);
        cluster.must_put(k.as_bytes(), b"val");
    }
    cluster.stop_node(2);
    cluster.run_node(1).unwrap();

    cluster.must_put(b"k00001", b"val");
}

/// This test case test if a split failed for some reason,
/// it can continue run split check and eventually the split will finish
#[test_case(test_raftstore::new_node_cluster)]
fn test_split_by_split_check_on_size() {
    let mut cluster = new_cluster(0, 1);
    cluster.cfg.raft_store.right_derive_when_split = true;
    cluster.cfg.raft_store.split_region_check_tick_interval = ReadableDuration::millis(50);
    cluster.cfg.raft_store.pd_heartbeat_tick_interval = ReadableDuration::millis(100);
    cluster.cfg.raft_store.region_split_check_diff = Some(ReadableSize(10));
    let region_max_size = 1440;
    let region_split_size = 960;
    cluster.cfg.coprocessor.region_max_size = Some(ReadableSize(region_max_size));
    cluster.cfg.coprocessor.region_split_size = Some(ReadableSize(region_split_size));
    let pd_client = cluster.pd_client.clone();
    pd_client.disable_default_operator();
    let _r = cluster.run_conf_change();

    // make first split fail
    // 1*return means it would run "return" action once
    fail::cfg("fail_pre_propose_split", "1*return").unwrap();

    // Insert region_max_size into the cluster.
    // It should trigger the split
    let mut range = 1..;
    let key = put_till_size(&mut cluster, region_max_size / 2, &mut range);
    let region = pd_client.get_region(&key).unwrap();
    put_till_size(&mut cluster, region_max_size / 2 + 100, &mut range);
    // waiting the split,
    cluster.wait_region_split(&region);
}

/// This test case test if a split failed for some reason,
/// it can continue run split check and eventually the split will finish
#[test_case(test_raftstore::new_node_cluster)]
fn test_split_by_split_check_on_keys() {
    let mut cluster = new_cluster(0, 1);
    cluster.cfg.raft_store.right_derive_when_split = true;
    cluster.cfg.raft_store.split_region_check_tick_interval = ReadableDuration::millis(50);
    cluster.cfg.raft_store.pd_heartbeat_tick_interval = ReadableDuration::millis(100);
    cluster.cfg.raft_store.region_split_check_diff = Some(ReadableSize(10));
    let region_max_keys = 15;
    let region_split_keys = 10;
    cluster.cfg.coprocessor.region_max_keys = Some(region_max_keys);
    cluster.cfg.coprocessor.region_split_keys = Some(region_split_keys);
    let pd_client = cluster.pd_client.clone();
    pd_client.disable_default_operator();
    let _r = cluster.run_conf_change();

    // make first split fail
    // 1*return means it would run "return" action once
    fail::cfg("fail_pre_propose_split", "1*return").unwrap();

    // Insert region_max_size into the cluster.
    // It should trigger the split
    let mut range = 1..;
    let key = put_till_count(&mut cluster, region_max_keys / 2, &mut range);
    let region = pd_client.get_region(&key).unwrap();
    put_till_count(&mut cluster, region_max_keys / 2 + 3, &mut range);
    // waiting the split,
    cluster.wait_region_split(&region);
}

/// Test that if the original leader of the parent region is tranfered to
/// another peer, the new leader of the parent region will notify the new split
/// region to campaign.
#[test_case(test_raftstore::new_node_cluster)]
fn test_region_split_after_parent_leader_transfer() {
    let mut cluster = new_cluster(0, 3);
    cluster.cfg.raft_store.raft_base_tick_interval = ReadableDuration::millis(50);
    cluster.cfg.raft_store.raft_election_timeout_ticks = 10;

    let pd_client = cluster.pd_client.clone();
    pd_client.disable_default_operator();

    cluster.run();
    cluster.must_put(b"k1", b"v1");
    cluster.must_put(b"k2", b"v2");
    cluster.must_put(b"k3", b"v3");
    // Transfer leader to peer 3.
    let region = pd_client.get_region(b"k2").unwrap();
    cluster.must_transfer_leader(region.get_id(), new_peer(3, 3));

    // Setting: only peers on store 2 can become leader.
    for id in 1..=3 {
        if id == 2 {
            continue;
        }
        cluster.add_send_filter(CloneFilterFactory(
            RegionPacketFilter::new(region.get_id(), id)
                .msg_type(MessageType::MsgRequestPreVote)
                .direction(Direction::Send),
        ));
        cluster.add_send_filter(CloneFilterFactory(
            RegionPacketFilter::new(1000, id)
                .msg_type(MessageType::MsgRequestPreVote)
                .direction(Direction::Send),
        ));
    }

    // Split region to peer 1 & 2, not allow peer 3 (leader) to split.
    let no_split_on_store_3 = "on_split";
    fail::cfg(no_split_on_store_3, "pause").unwrap();
    cluster.split_region(
        &region,
        b"k2",
        Callback::write(Box::new(move |_write_resp: WriteResponse| {})),
    );
    // Wait the old lease of the leader timeout and peer 2 gets votes
    // to become the new leader.
    thread::sleep(
        cluster.cfg.raft_store.raft_base_tick_interval.0
            * cluster.cfg.raft_store.raft_election_timeout_ticks as u32
            * 2,
    );
    // As the split is paused, the leader of the parent region should
    // be peer 2, not peer 3. And peer 2 will notify the new split region
    //  `campaign` to become leader.
    cluster.reset_leader_of_region(region.get_id());
    assert_eq!(
        cluster.leader_of_region(region.get_id()).unwrap(),
        new_peer(2, 2)
    );
    // The leader of the new split region should be peer 1002.
    let new_region = pd_client.get_region(b"k1").unwrap();
    assert_eq!(
        cluster.leader_of_region(new_region.get_id()).unwrap(),
        new_peer(2, 1002)
    );
    fail::remove(no_split_on_store_3);
}

/// Test that the leader of the new split region will not be changed after
/// the leader of the parent region is transferred.
#[test_case(test_raftstore::new_node_cluster)]
fn test_region_split_after_new_leader_elected() {
    let mut cluster = new_cluster(0, 3);
    cluster.cfg.raft_store.raft_base_tick_interval = ReadableDuration::millis(50);
    cluster.cfg.raft_store.raft_election_timeout_ticks = 10;

    let pd_client = cluster.pd_client.clone();
    pd_client.disable_default_operator();

    cluster.run();
    cluster.must_put(b"k1", b"v1");
    cluster.must_put(b"k2", b"v2");
    cluster.must_put(b"k3", b"v3");
    // Transfer leader to peer 3.
    let region = pd_client.get_region(b"k2").unwrap();
    cluster.must_transfer_leader(region.get_id(), new_peer(3, 3));

    // Setting: only peers on store 2 can become leader.
    for id in 1..=3 {
        if id == 2 {
            continue;
        }
        cluster.add_send_filter(CloneFilterFactory(
            RegionPacketFilter::new(region.get_id(), id)
                .msg_type(MessageType::MsgRequestPreVote)
                .direction(Direction::Send),
        ));
    }

    // Split region to peer 1 & 2, not allow peer 3 (leader) to split.
    let skip_clear_uncampaign = "on_skip_check_uncampaigned_regions";
    fail::cfg(skip_clear_uncampaign, "return").unwrap();
    let no_split_on_store_3 = "on_split";
    fail::cfg(no_split_on_store_3, "pause").unwrap();
    cluster.split_region(
        &region,
        b"k2",
        Callback::write(Box::new(move |_write_resp: WriteResponse| {})),
    );
    // Wait the leader of the new split region has been elected.
    thread::sleep(
        cluster.cfg.raft_store.raft_base_tick_interval.0
            * cluster.cfg.raft_store.raft_election_timeout_ticks as u32
            * 2,
    );
    cluster.reset_leader_of_region(region.get_id());
    assert_eq!(
        cluster.leader_of_region(region.get_id()).unwrap(),
        new_peer(2, 2)
    );
    // The leader of the new split region should be elected.
    let new_region = pd_client.get_region(b"k1").unwrap();
    let new_region_leader = cluster.leader_of_region(new_region.get_id()).unwrap();
    // The new leader will notify the new split region  `campaign` to become
    // leader, but the leader of the new split region is already elected.
    fail::remove(no_split_on_store_3);
    // The leader of the new split region should not changed.
    cluster.reset_leader_of_region(new_region.get_id());
    assert_eq!(
        cluster.leader_of_region(new_region.get_id()).unwrap(),
        new_region_leader
    );
    fail::remove(skip_clear_uncampaign);
}

// Test that during a split, if a new peer hasn't been created it should always
// be marked as a pending peer in the region heartbeat.
#[test]
fn test_pending_peer_in_heartbeat_during_split() {
    let mut cluster = new_node_cluster(0, 3);
    configure_for_merge(&mut cluster.cfg);
    cluster.cfg.raft_store.store_batch_system.max_batch_size = Some(1);
    cluster.cfg.raft_store.store_batch_system.pool_size = 1;
    let pd_client = Arc::clone(&cluster.pd_client);
    pd_client.disable_default_operator();

    cluster.run();

    let pd_client_clone: Arc<test_pd_client::TestPdClient> = pd_client.clone();
    // Pause at the following failpoint so that peer 3 won't be able to split
    // and thus the new peer 1003 won't be created. Peer 1003 should always be
    // pending in the region heartbeat uploaded to PD.
    let apply_before_split_1_3_fp = "apply_before_split_1_3";
    fail::cfg(apply_before_split_1_3_fp, "pause").unwrap();
    let finish_hb_fp = "test_pd_client::finish_region_heartbeat";
    fail::cfg_callback(finish_hb_fp, move || {
        let region_id = 1000;
        // Check the heartbeat of new region to see if it has been created.
        if pd_client_clone
            .get_region_last_report_ts(region_id)
            .is_some()
        {
            let region = pd_client_clone.get_region(b"k1").unwrap();
            assert!(region.id == region_id);
            let new_peer_on_store_3 = find_peer(&region, 3).unwrap();

            let pending_peers = pd_client_clone.get_pending_peers();
            if !pending_peers.contains_key(&new_peer_on_store_3.id) {
                panic!("peer {} should still be pending", new_peer_on_store_3.id);
            }
        }
    })
    .unwrap();

    let region = pd_client.get_region(b"k1").unwrap();
    let peer_1 = find_peer(&region, 1).unwrap().to_owned();
    // region 1, leader is peer 1.
    cluster.must_transfer_leader(region.get_id(), peer_1);

    cluster.must_split(&region, b"k2");
    cluster.must_put(b"k1", b"v1");
    cluster.must_put(b"k3", b"v3");

    fail::remove(finish_hb_fp);
    fail::remove(apply_before_split_1_3_fp);
    must_get_equal(&cluster.get_engine(3), b"k1", b"v1");
    must_get_equal(&cluster.get_engine(3), b"k3", b"v3");
}
