// Copyright 2020 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    sync::{Arc, Mutex, atomic::AtomicU64, mpsc},
    thread,
    time::Duration,
};

use engine_traits::{CF_WRITE, Peekable, SyncMutable};
use grpcio::{ChannelBuilder, Environment};
use keys::data_key;
use kvproto::{kvrpcpb::*, metapb::Region, tikvpb::TikvClient};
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
        kv::TestEngineBuilder,
        mvcc::tests::must_get_none,
        txn::tests::{must_commit, must_prewrite_delete, must_prewrite_put},
    },
};
use tikv_util::{HandyRwLock, config::ReadableDuration};
use txn_types::{Key, TimeStamp};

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

#[derive(Clone)]
struct FixedRegionInfoProvider(Region);
impl RegionInfoProvider for FixedRegionInfoProvider {
    fn find_region_by_key(&self, _: &[u8]) -> CopResult<Region> {
        Ok(self.0.clone())
    }

    fn get_regions_in_range(&self, _: &[u8], _: &[u8]) -> CopResult<Vec<Region>> {
        Ok(vec![self.0.clone()])
    }
}

// A `GcKeys` batch must not delete MVCC records that a Raft snapshot restores
// after the batch has read them (#20503).
#[test]
fn test_gc_keys_racing_apply_snapshot() {
    let mut cluster = test_raftstore::new_server_cluster(0, 3);
    // Truncate the raft log soon enough that an isolated peer needs a snapshot.
    // `configure_for_snapshot` is too aggressive here: it keeps sending
    // snapshots to a healthy peer.
    cluster.cfg.raft_store.raft_log_gc_tick_interval = ReadableDuration::millis(20);
    cluster.cfg.raft_store.raft_log_gc_threshold = 5;
    cluster.cfg.raft_store.raft_log_gc_count_limit = Some(10);
    cluster.cfg.raft_store.merge_max_log_gap = 1;
    let pd_client = Arc::clone(&cluster.pd_client);
    pd_client.disable_default_operator();
    let region_id = cluster.run_conf_change();
    pd_client.must_add_peer(region_id, new_peer(2, 2));
    pd_client.must_add_peer(region_id, new_peer(3, 3));

    let region = cluster.get_region(b"k1");
    let leader = new_peer(1, 1);
    cluster.must_transfer_leader(region_id, leader.clone());
    let mut ctx = Context::default();
    ctx.set_region_id(region_id);
    ctx.set_region_epoch(region.get_region_epoch().clone());
    ctx.set_peer(leader);
    let env = Arc::new(Environment::new(1));
    let channel = ChannelBuilder::new(env).connect(&cluster.sim.rl().get_addr(1));
    let client = TikvClient::new(channel);

    let muts = vec![new_mutation(Op::Put, b"k1", b"v")];
    must_kv_prewrite(&client, ctx.clone(), muts, b"k1".to_vec(), 10);
    must_kv_commit(&client, ctx.clone(), vec![b"k1".to_vec()], 10, 20, 20);
    let muts = vec![new_mutation(Op::Del, b"k1", b"")];
    must_kv_prewrite(&client, ctx.clone(), muts, b"k1".to_vec(), 30);
    must_kv_commit(&client, ctx.clone(), vec![b"k1".to_vec()], 30, 40, 40);

    let key = Key::from_raw(b"k1");
    let put = data_key(key.clone().append_ts(20.into()).as_encoded());
    let del = data_key(key.clone().append_ts(40.into()).as_encoded());
    let engine = cluster.get_engine(3);
    must_get_cf(&engine, CF_WRITE, &del);

    // Simulate a local compaction having dropped the older version, which leaves
    // a lone delete mark for `GcKeys` to remove.
    cluster.add_send_filter(IsolationFilterFactory::new(3));
    thread::sleep(Duration::from_millis(500));
    engine.delete_cf(CF_WRITE, &put).unwrap();
    // Force the leader to catch up the isolated peer with a snapshot.
    for i in 0..30 {
        cluster.must_put(format!("z{}", i).as_bytes(), b"v");
    }
    thread::sleep(Duration::from_millis(500));
    test_raftstore::must_get_none(&engine, b"z29");
    assert!(engine.get_value_cf(CF_WRITE, &put).unwrap().is_none());

    // Pause the batch after it has read the lone delete mark and before it writes.
    let flush_fp = "gc_keys_before_flush";
    let (flush_tx, flush_rx) = mpsc::channel();
    let (resume_tx, resume_rx) = mpsc::channel::<()>();
    let resume_rx = Mutex::new(resume_rx);
    fail::cfg_callback(flush_fp, move || {
        flush_tx.send(()).unwrap();
        let _ = resume_rx
            .lock()
            .unwrap()
            .recv_timeout(Duration::from_secs(30));
    })
    .unwrap();
    let scheduler = cluster.sim.rl().get_gc_worker(3).scheduler();
    scheduler
        .schedule(GcTask::GcKeys {
            keys: vec![key],
            safe_point: 100.into(),
            region_info_provider: Arc::new(FixedRegionInfoProvider(region)),
        })
        .unwrap();
    flush_rx.recv_timeout(Duration::from_secs(5)).unwrap();

    let (apply_tx, apply_rx) = mpsc::channel();
    fail::cfg_callback("region_apply_snap", move || {
        let _ = apply_tx.send(());
    })
    .unwrap();
    let (applied_tx, applied_rx) = mpsc::channel();
    fail::cfg_callback("apply_snapshot_finished", move || {
        let _ = applied_tx.send(());
    })
    .unwrap();
    cluster.clear_send_filters();
    apply_rx.recv_timeout(Duration::from_secs(10)).unwrap();
    // Without the fix the apply finishes here, while the batch is still paused.
    // With it the apply waits for the batch, so this times out.
    let applied_early = applied_rx.recv_timeout(Duration::from_secs(3)).is_ok();
    resume_tx.send(()).unwrap();
    if !applied_early {
        applied_rx.recv_timeout(Duration::from_secs(10)).unwrap();
    }
    // The GC worker runs tasks in order, so the batch has finished once this runs.
    let (done_tx, done_rx) = mpsc::channel();
    scheduler
        .schedule(GcTask::Validate(Box::new(move |_, _| {
            done_tx.send(()).unwrap();
        })))
        .unwrap();
    done_rx.recv_timeout(Duration::from_secs(10)).unwrap();
    fail::remove(flush_fp);
    fail::remove("region_apply_snap");
    fail::remove("apply_snapshot_finished");

    must_get_equal(&engine, b"z29", b"v");
    // Both versions were restored by the snapshot, so both must survive.
    must_get_cf(&engine, CF_WRITE, &put);
    must_get_cf(&engine, CF_WRITE, &del);
}

fn must_get_cf(engine: &engine_rocks::RocksEngine, cf: &str, key: &[u8]) {
    for _ in 0..100 {
        if engine.get_value_cf(cf, key).unwrap().is_some() {
            return;
        }
        thread::sleep(Duration::from_millis(50));
    }
    panic!("key {} is missing in {}", log_wrappers::Value::key(key), cf);
}
