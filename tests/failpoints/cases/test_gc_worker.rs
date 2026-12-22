// Copyright 2020 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    thread,
    time::Duration,
};

use crossbeam::channel::bounded;
use engine_rocks::RocksEngine;
use engine_traits::{
    CF_WRITE, Mutable, Peekable, RaftEngineReadOnly, SyncMutable, WriteBatch, WriteBatchExt,
};
use grpcio::{ChannelBuilder, Environment};
use keys::data_key;
use kvproto::{kvrpcpb::*, metapb::Region, raft_serverpb::PeerState, tikvpb::TikvClient};
use raftstore::coprocessor::{
    RegionInfo, RegionInfoCallback, RegionInfoProvider, Result as CopResult, SeekRegionCallback,
};
use test_raftstore::*;
use test_raftstore_macro::test_case;
use tikv::{
    server::gc_worker::{
        AutoGcConfig, GcSafePointProvider, GcTask, Result as GcWorkerResult, TestGcRunner, sync_gc,
    },
    storage::{
        kv::{Modify, TestEngineBuilder},
        mvcc::{MAX_TXN_WRITE_SIZE, tests::must_get_none},
        txn::tests::{must_commit, must_prewrite_delete, must_prewrite_put},
    },
};
use tikv_util::{HandyRwLock, config::ReadableSize, store::find_peer};
use txn_types::{Key, TimeStamp, Write, WriteType};

// Test write CF's compaction filter can call `orphan_versions_handler`
// correctly.
#[test]
fn test_error_in_compaction_filter() {
    let mut engine = TestEngineBuilder::new().build().unwrap();
    let raw_engine = engine.get_rocksdb();

    let large_value = vec![b'x'; 300];
    must_prewrite_put(&mut engine, b"zkey", &large_value, b"zkey", 101);
    must_commit(&mut engine, b"zkey", 101, 102);
    must_prewrite_put(&mut engine, b"zkey", &large_value, b"zkey", 103);
    must_commit(&mut engine, b"zkey", 103, 104);
    must_prewrite_delete(&mut engine, b"zkey", b"zkey", 105);
    must_commit(&mut engine, b"zkey", 105, 106);

    let fp = "write_compaction_filter_flush_write_batch";
    fail::cfg(fp, "return").unwrap();

    let mut gc_runner = TestGcRunner::new(200);
    gc_runner.gc(&raw_engine);

    match gc_runner.gc_receiver.recv().unwrap() {
        GcTask::OrphanVersions { wb, .. } => assert_eq!(wb.count(), 2),
        GcTask::GcKeys { .. } => {}
        _ => unreachable!(),
    }

    // Although versions on default CF is not cleaned, write CF is GCed correctly.
    must_get_none(&mut engine, b"zkey", 102);
    must_get_none(&mut engine, b"zkey", 104);

    fail::remove(fp);
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum GcSnapshotCase {
    SmallSnapshot,
    Merge,
    IntermediateFlush,
}

#[test]
fn test_gc_snapshot_apply_small_snapshot() {
    test_gc_snapshot_apply(GcSnapshotCase::SmallSnapshot);
}

#[test]
fn test_gc_snapshot_apply_after_merge() {
    test_gc_snapshot_apply(GcSnapshotCase::Merge);
}

#[test]
fn test_gc_snapshot_apply_during_intermediate_flush() {
    test_gc_snapshot_apply(GcSnapshotCase::IntermediateFlush);
}

// Seed enough versions to fill a GC write batch, and return the first version
// that GC can remove (the latest Put is kept).
fn seed_gc_history(db: &RocksEngine, raw_key: &[u8]) -> Key {
    let key = Key::from_raw(raw_key);
    let delete_size = Modify::Delete(CF_WRITE, key.clone().append_ts(1.into())).size();
    // Leave a version beyond the write limit so GC has to flush mid-key.
    let versions = MAX_TXN_WRITE_SIZE.div_ceil(delete_size) as u64 + 2;
    let mut wb = db.write_batch();
    for version in 1..=versions {
        let commit_ts = version * 2;
        let write = Write::new(WriteType::Put, (commit_ts - 1).into(), Some(vec![b'v']));
        let version_key = key.clone().append_ts(commit_ts.into());
        wb.put_cf(
            CF_WRITE,
            &data_key(version_key.as_encoded()),
            &write.as_ref().to_bytes(),
        )
        .unwrap();
    }
    wb.write().unwrap();
    key.append_ts(((versions - 1) * 2).into())
}

fn test_gc_snapshot_apply(case: GcSnapshotCase) {
    const FOLLOWER: u64 = 3;
    const SAFE_POINT: u64 = 10_000;
    const TIMEOUT: Duration = Duration::from_secs(30);

    let mut cluster = new_server_cluster(0, 3);
    configure_for_merge(&mut cluster.cfg);
    cluster.cfg.gc.enable_compaction_filter = false;
    cluster.cfg.gc.ratio_threshold = 0.0;
    // Use range deletion for cleanup so the ingest hook only observes the
    // snapshot data files.
    cluster.cfg.raft_store.use_delete_range = true;
    cluster.cfg.server.snap_min_ingest_size = if case == GcSnapshotCase::SmallSnapshot {
        ReadableSize::mb(2)
    } else {
        ReadableSize(0)
    };
    cluster.pd_client.disable_default_operator();
    cluster.run();

    let raw_key = b"b-deleted";
    let key = Key::from_raw(raw_key);
    let put_key = key.clone().append_ts(11.into());
    let delete_key = key.clone().append_ts(21.into());
    let put = Write::new(WriteType::Put, 10.into(), Some(b"value".to_vec()))
        .as_ref()
        .to_bytes();
    let delete = Write::new(WriteType::Delete, 20.into(), None)
        .as_ref()
        .to_bytes();
    cluster.must_put_cf(CF_WRITE, put_key.as_encoded(), &put);
    cluster.must_put_cf(CF_WRITE, delete_key.as_encoded(), &delete);

    if case == GcSnapshotCase::Merge {
        let region = cluster.get_region(key.as_encoded());
        cluster.must_split(&region, b"m");
    }
    let gc_region = cluster.get_region(key.as_encoded());
    let mut snap_region = cluster.get_region(b"z");
    for region in [&gc_region, &snap_region] {
        cluster.must_transfer_leader(region.id, find_peer(region, 1).unwrap().clone());
    }
    let db = cluster.get_engine(FOLLOWER);
    cluster.must_put(b"z", b"ready");
    must_get_equal(&db, b"z", b"ready");
    must_get_cf_equal(&db, CF_WRITE, delete_key.as_encoded(), &delete);
    // Simulate the earlier compaction on the follower. The leader's snapshot
    // still contains the Put, and only the Delete is visible to local GC.
    db.delete_cf(CF_WRITE, &data_key(put_key.as_encoded()))
        .unwrap();

    let first_flushed_key = if case == GcSnapshotCase::IntermediateFlush {
        // GC flushes a-history first. Its next intermediate flush includes
        // the tombstone for b-deleted when c-history fills the batch.
        let first_key = seed_gc_history(&db, b"a-history");
        seed_gc_history(&db, b"c-history");
        Some(first_key)
    } else {
        None
    };
    let pause_on_flush = if first_flushed_key.is_some() { 2 } else { 1 };
    let follower_index = cluster
        .apply_state(snap_region.id, FOLLOWER)
        .get_applied_index();
    cluster.add_send_filter(IsolationFilterFactory::new(FOLLOWER));

    let (paused_tx, paused_rx) = bounded(1);
    let (resume_tx, resume_rx) = bounded::<()>(1);
    let flushes = AtomicUsize::new(0);
    let _pause = fail::FailGuard::with_callback("gc_keys_before_write", move || {
        if flushes.fetch_add(1, Ordering::Relaxed) + 1 == pause_on_flush
            && paused_tx.send(()).is_ok()
        {
            // The sender is dropped if the test unwinds.
            let _ = resume_rx.recv();
        }
    })
    .unwrap();
    let scheduler = cluster.sim.rl().get_gc_worker(FOLLOWER).scheduler();
    let (result_tx, result_rx) = bounded(1);
    scheduler
        .schedule(GcTask::Gc {
            region: gc_region.clone(),
            safe_point: SAFE_POINT.into(),
            callback: Box::new(move |result| {
                let _ = result_tx.send(result);
            }),
        })
        .unwrap();
    paused_rx
        .recv_timeout(TIMEOUT)
        .expect("GC did not reach the expected flush");
    if let Some(first_key) = first_flushed_key {
        assert!(
            db.get_value_cf(CF_WRITE, &data_key(first_key.as_encoded()))
                .unwrap()
                .is_none(),
            "the first intermediate flush must have reached RocksDB"
        );
    }

    if case == GcSnapshotCase::Merge {
        assert_ne!(gc_region.id, snap_region.id);
        cluster.pd_client.must_merge(gc_region.id, snap_region.id);
        snap_region = cluster.get_region(key.as_encoded());
        assert_ne!(gc_region.id, snap_region.id);
    }

    // Advance and truncate the snapshot source's log past the isolated peer.
    // The follower will have to install a snapshot to catch up.
    for value in [b"one", b"two", b"end"] {
        cluster.must_put(b"z", value);
    }
    let leader = cluster.leader_of_region(snap_region.id).unwrap();
    let store_id = leader.get_store_id();
    let index = cluster
        .apply_state(snap_region.id, store_id)
        .get_applied_index();
    assert!(index > follower_index);
    let term = cluster
        .get_raft_engine(store_id)
        .get_entry(snap_region.id, index)
        .unwrap()
        .unwrap()
        .get_term();
    let request = new_admin_request(
        snap_region.id,
        snap_region.get_region_epoch(),
        new_compact_log_request(index, term),
    );
    let response = cluster.call_command_on_leader(request, TIMEOUT).unwrap();
    assert!(!is_error_response(&response), "{response:?}");
    cluster.wait_log_truncated(snap_region.id, store_id, index);
    let ingested = Arc::new(AtomicBool::new(false));
    let _ingest = fail::FailGuard::with_callback("after_apply_snapshot_ingest_latch_acquired", {
        let ingested = ingested.clone();
        move || ingested.store(true, Ordering::Relaxed)
    })
    .unwrap();
    cluster.clear_send_filters();
    // This Put had no log entry after follower isolation. Seeing it again
    // proves that the Raft snapshot restored it before GC was resumed.
    must_get_cf_equal(&db, CF_WRITE, put_key.as_encoded(), &put);
    cluster.wait_peer_state(snap_region.id, FOLLOWER, PeerState::Normal);
    assert_eq!(
        ingested.load(Ordering::Relaxed),
        case != GcSnapshotCase::SmallSnapshot,
    );
    if case == GcSnapshotCase::Merge {
        cluster.must_region_not_exist(gc_region.id, FOLLOWER);
    }

    resume_tx.send(()).unwrap();
    let gc_result = result_rx.recv_timeout(TIMEOUT).unwrap();
    must_get_cf_equal(&db, CF_WRITE, delete_key.as_encoded(), &delete);

    // A read served by the formerly isolated store must still see the deletion.
    let peer = find_peer(&snap_region, FOLLOWER).unwrap().clone();
    cluster.must_transfer_leader(snap_region.id, peer.clone());
    let client = TikvClient::new(
        ChannelBuilder::new(Arc::new(Environment::new(1))).connect(&cluster.get_addr(FOLLOWER)),
    );
    let mut ctx = Context::default();
    ctx.set_region_id(snap_region.id);
    ctx.set_region_epoch(snap_region.get_region_epoch().clone());
    ctx.set_peer(peer);
    must_kv_read_not_found(&client, ctx, raw_key.to_vec(), SAFE_POINT + 1);
    let err = gc_result.expect_err("snapshot apply must invalidate the pending GC write");
    assert!(
        err.to_string().contains("GC interrupted by snapshot apply"),
        "{err}"
    );
}

#[derive(Clone)]
struct MockSafePointProvider;
impl GcSafePointProvider for MockSafePointProvider {
    fn get_safe_point(&self) -> GcWorkerResult<TimeStamp> {
        Ok(TimeStamp::from(0))
    }
}

#[derive(Clone)]
struct MockRegionInfoProvider;
impl RegionInfoProvider for MockRegionInfoProvider {
    fn seek_region(&self, _: &[u8], _: SeekRegionCallback) -> CopResult<()> {
        Ok(())
    }
    fn find_region_by_id(
        &self,
        _: u64,
        _: RegionInfoCallback<Option<RegionInfo>>,
    ) -> CopResult<()> {
        Ok(())
    }
    fn get_regions_in_range(&self, _start_key: &[u8], _end_key: &[u8]) -> CopResult<Vec<Region>> {
        Ok(vec![])
    }
}

// Test GC worker can receive and handle orphan versions emit from write CF's
// compaction filter correctly.
#[test_case(test_raftstore::must_new_and_configure_cluster)]
#[test_case(test_raftstore_v2::must_new_and_configure_cluster)]
fn test_orphan_versions_from_compaction_filter() {
    let (cluster, leader, ctx) = new_cluster(|cluster| {
        cluster.cfg.gc.enable_compaction_filter = true;
        cluster.cfg.gc.compaction_filter_skip_version_check = true;
        cluster.pd_client.disable_default_operator();
    });

    let env = Arc::new(Environment::new(1));
    let leader_store = leader.get_store_id();
    let channel = ChannelBuilder::new(env).connect(&cluster.sim.rl().get_addr(leader_store));
    let client = TikvClient::new(channel);

    // Call `start_auto_gc` like `cmd/src/server.rs` does. It will combine
    // compaction filter and GC worker so that GC worker can help to process orphan
    // versions on default CF.
    {
        let sim = cluster.sim.rl();
        let gc_worker = sim.get_gc_worker(leader_store);
        gc_worker
            .start_auto_gc(
                AutoGcConfig::new(MockSafePointProvider, MockRegionInfoProvider, 1),
                Arc::new(AtomicU64::new(0)),
            )
            .unwrap();
    }
    let engine = cluster.get_engine(leader_store);

    let pk = b"k1".to_vec();
    let large_value = vec![b'x'; 300];
    for &start_ts in &[10, 20, 30, 40] {
        let commit_ts = start_ts + 5;
        let op = if start_ts < 40 { Op::Put } else { Op::Del };
        let muts = vec![new_mutation(op, b"k1", &large_value)];
        must_kv_prewrite(&client, ctx.clone(), muts, pk.clone(), start_ts);
        let keys = vec![pk.clone()];
        must_kv_commit(&client, ctx.clone(), keys, start_ts, commit_ts, commit_ts);
        if start_ts < 40 {
            let key = Key::from_raw(b"k1").append_ts(start_ts.into());
            let key = data_key(key.as_encoded());
            assert!(engine.get_value(&key).unwrap().is_some());
        }
    }

    let fp = "write_compaction_filter_flush_write_batch";
    fail::cfg(fp, "return").unwrap();

    let gc_safe_ponit = TimeStamp::from(100);
    let gc_scheduler = cluster.sim.rl().get_gc_worker(1).scheduler();
    let region = cluster.get_region(&pk);
    sync_gc(&gc_scheduler, region, gc_safe_ponit).unwrap();

    'IterKeys: for &start_ts in &[10, 20, 30] {
        let key = Key::from_raw(b"k1").append_ts(start_ts.into());
        let key = data_key(key.as_encoded());
        for _ in 0..100 {
            if engine.get_value(&key).unwrap().is_some() {
                thread::sleep(Duration::from_millis(20));
                continue;
            }
            continue 'IterKeys;
        }
        panic!("orphan versions should already been cleaned by GC worker");
    }

    fail::remove(fp);
}
