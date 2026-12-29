// Copyright 2020 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

use api_version::{ApiV2, KvFormat, RawValue};
use crossbeam::channel::bounded;
use engine_rocks::RocksEngine;
use engine_traits::{
    CF_DEFAULT, CF_WRITE, ImportExt, Mutable, Peekable, RaftEngineReadOnly, SyncMutable,
    WriteBatch, WriteBatchExt,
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
        AutoGcConfig, GcSafePointProvider, GcTask, MAX_RAW_WRITE_SIZE, Result as GcWorkerResult,
        TestGcRunner, sync_gc,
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
    Writing,
    CrossRegionMerge,
    RawHistory { expired: bool },
}

#[test]
fn test_gc_snapshot_apply_waits_for_write() {
    test_gc_snapshot_apply(GcSnapshotCase::Writing, false);
}

#[test]
fn test_raw_gc_snapshot_apply_waits_for_write() {
    test_gc_snapshot_apply(GcSnapshotCase::Writing, true);
}

#[test]
fn test_gc_keys_snapshot_apply_cross_region_merge() {
    test_gc_snapshot_apply(GcSnapshotCase::CrossRegionMerge, false);
}

#[test]
fn test_raw_gc_snapshot_apply_single_key_flushes() {
    for expired in [false, true] {
        test_gc_snapshot_apply(GcSnapshotCase::RawHistory { expired }, true);
    }
}

#[test]
fn test_gc_rejected_during_snapshot_apply_and_retries() {
    let mut cluster = new_server_cluster(0, 1);
    cluster.cfg.gc.enable_compaction_filter = false;
    cluster.cfg.gc.ratio_threshold = 0.0;
    cluster.cfg.gc.num_threads = 1;
    cluster.run();
    let key = Key::from_raw(b"k");
    let marker = key.clone().append_ts(21.into());
    let delete = Write::new(WriteType::Delete, 20.into(), None)
        .as_ref()
        .to_bytes();
    cluster.must_put_cf(CF_WRITE, marker.as_encoded(), &delete);
    let region = cluster.get_region(key.as_encoded());
    let db = cluster.get_engine(1);
    let scheduler = cluster.sim.rl().get_gc_worker(1).scheduler();
    let applying = db
        .gc_ranges()
        .begin_snapshot_apply(keys::enc_start_key(&region)..keys::enc_end_key(&region));
    let err = sync_gc(&scheduler, region.clone(), 30.into()).unwrap_err();
    assert!(
        err.to_string().contains("GC overlaps snapshot apply"),
        "{err}"
    );
    must_get_cf_equal(&db, CF_WRITE, marker.as_encoded(), &delete);
    drop(applying);
    sync_gc(&scheduler, region, 30.into()).unwrap();
    must_get_cf_none(&db, CF_WRITE, marker.as_encoded());
}

#[test]
fn test_gc_retries_after_snapshot_apply_failure() {
    const FOLLOWER: u64 = 3;
    let mut cluster = new_server_cluster(0, 3);
    configure_for_merge(&mut cluster.cfg);
    cluster.cfg.gc.enable_compaction_filter = false;
    cluster.cfg.gc.ratio_threshold = 0.0;
    cluster.pd_client.disable_default_operator();
    let region_id = cluster.run_conf_change();
    cluster.pd_client.must_add_peer(region_id, new_peer(2, 2));

    let key = Key::from_raw(b"k");
    let marker = key.clone().append_ts(21.into());
    let delete = Write::new(WriteType::Delete, 20.into(), None)
        .as_ref()
        .to_bytes();
    cluster.must_put_cf(CF_WRITE, marker.as_encoded(), &delete);
    must_get_cf_equal(
        &cluster.get_engine(2),
        CF_WRITE,
        marker.as_encoded(),
        &delete,
    );

    let db = cluster.get_engine(FOLLOWER);
    let physical = data_key(key.as_encoded());
    let range = physical.clone()..keys::next_key(&physical);
    let stale = db.gc_ranges().track_gc(range.clone()).unwrap();
    let fault = fail::FailGuard::new("apply_snap_after_gc_fence", "return").unwrap();
    let failed_peer = new_peer(FOLLOWER, FOLLOWER);
    cluster
        .pd_client
        .must_add_peer(region_id, failed_peer.clone());
    test_util::eventually(Duration::from_millis(50), Duration::from_secs(10), || {
        cluster.must_send_store_heartbeat(FOLLOWER);
        cluster
            .pd_client
            .get_store_stats(FOLLOWER)
            .is_some_and(|stats| stats.damaged_regions_id.contains(&region_id))
    });
    assert!(stale.lock_for_write().is_none());
    assert!(db.gc_ranges().track_gc(range).is_some());
    drop(fault);

    // Replace the damaged peer. A fresh GC on the same store and range must
    // be able to collect the tombstone after the replacement snapshot.
    cluster
        .pd_client
        .must_remove_peer(region_id, failed_peer.clone());
    // A peer that failed its first snapshot cannot apply the removal log.
    cluster.must_gc_peer(region_id, FOLLOWER, failed_peer);
    cluster.must_region_not_exist(region_id, FOLLOWER);
    cluster
        .pd_client
        .must_add_peer(region_id, new_peer(FOLLOWER, 4));
    must_get_cf_equal(&db, CF_WRITE, marker.as_encoded(), &delete);
    cluster.wait_peer_state(region_id, FOLLOWER, PeerState::Normal);
    let scheduler = cluster.sim.rl().get_gc_worker(FOLLOWER).scheduler();
    sync_gc(&scheduler, cluster.get_region(key.as_encoded()), 30.into()).unwrap();
    must_get_cf_none(&db, CF_WRITE, marker.as_encoded());
    assert!(stale.lock_for_write().is_none());
}

#[test]
fn test_gc_snapshot_apply_small_snapshot() {
    test_gc_snapshot_apply(GcSnapshotCase::SmallSnapshot, false);
}

#[test]
fn test_gc_snapshot_apply_after_merge() {
    test_gc_snapshot_apply(GcSnapshotCase::Merge, false);
}

#[test]
fn test_gc_snapshot_apply_during_intermediate_flush() {
    test_gc_snapshot_apply(GcSnapshotCase::IntermediateFlush, false);
}

#[test]
fn test_raw_gc_snapshot_apply_small_snapshot() {
    test_gc_snapshot_apply(GcSnapshotCase::SmallSnapshot, true);
}

#[test]
fn test_raw_gc_snapshot_apply_after_merge() {
    test_gc_snapshot_apply(GcSnapshotCase::Merge, true);
}

#[test]
fn test_raw_gc_snapshot_apply_during_intermediate_flush() {
    test_gc_snapshot_apply(GcSnapshotCase::IntermediateFlush, true);
}

#[test]
fn test_raw_gc_single_key_across_flushes() {
    const TIMEOUT: Duration = Duration::from_secs(30);
    let mut cluster = new_server_cluster_with_api_ver(0, 1, ApiVersion::V2);
    cluster.cfg.gc.enable_compaction_filter = false;
    cluster.cfg.gc.num_threads = 1;
    cluster.run();
    cluster.must_put(b"z", b"ready");
    let db = cluster.get_engine(1);
    let scheduler = cluster.sim.rl().get_gc_worker(1).scheduler();
    let provider = cluster.sim.rl().region_info_accessors[&1].clone();

    let key = Key::from_raw(b"r-long-history");
    let version = |ts: u64| data_key(key.clone().append_ts(ts.into()).as_encoded());
    let delete_size = Modify::Delete(CF_DEFAULT, key.clone().append_ts(1.into())).size();
    let batch = MAX_RAW_WRITE_SIZE.div_ceil(delete_size) as u64;
    // Two full batches of old versions, then one more old version and
    // the newest version below the safe point.
    let latest = 2 * batch + 2;
    let safe_point = latest + 1;
    for (is_delete, expire_ts) in [(true, None), (false, Some(1)), (false, None)] {
        let mut wb = db.write_batch();
        for ts in 1..=safe_point {
            let value = ApiV2::encode_raw_value(RawValue {
                user_value: b"v".as_slice(),
                expire_ts: if ts == latest { expire_ts } else { None },
                is_delete: ts == latest && is_delete,
            });
            wb.put_cf(CF_DEFAULT, &version(ts), &value).unwrap();
        }
        wb.write().unwrap();

        let (tx, rx) = bounded(4);
        let _hook = fail::FailGuard::with_callback("gc_keys_before_write", {
            let db = db.clone();
            let marker = version(latest);
            let flushes = AtomicUsize::new(0);
            move || {
                if flushes.fetch_add(1, Ordering::Relaxed) >= 3 {
                    // Bound the regression even if GC keeps replaying its first batch.
                    let _apply = db
                        .gc_ranges()
                        .begin_snapshot_apply(marker.clone()..keys::next_key(&marker));
                }
                let _ = tx.try_send(db.get_value_cf(CF_DEFAULT, &marker).unwrap().is_some());
            }
        })
        .unwrap();
        scheduler
            .schedule(GcTask::RawGcKeys {
                keys: vec![key.clone()],
                safe_point: safe_point.into(),
                region_info_provider: Arc::new(provider.clone()),
            })
            .unwrap();
        // Wait for the task to start before queueing a completion barrier on
        // the single GC worker.
        assert!(rx.recv_timeout(TIMEOUT).unwrap());
        let (done_tx, done_rx) = bounded(1);
        scheduler
            .schedule(GcTask::Validate(Box::new(move |_, _| {
                let _ = done_tx.send(());
            })))
            .unwrap();
        done_rx.recv_timeout(TIMEOUT).unwrap();
        // The newest version must still exist before both remaining writes.
        assert_eq!(rx.try_iter().collect::<Vec<_>>(), vec![true, true]);
        for ts in 1..=safe_point {
            let keep = ts == safe_point || (ts == latest && !is_delete && expire_ts.is_none());
            assert_eq!(
                db.get_value_cf(CF_DEFAULT, &version(ts)).unwrap().is_some(),
                keep,
                "ts={ts}"
            );
        }
    }
}

// Seed enough versions to fill a GC write batch, and return the first version
// that GC can remove (the latest Put is kept).
fn seed_gc_history(db: &RocksEngine, raw_key: &[u8], is_raw: bool) -> Key {
    let key = Key::from_raw(raw_key);
    let cf = if is_raw { CF_DEFAULT } else { CF_WRITE };
    let delete_size = Modify::Delete(cf, key.clone().append_ts(1.into())).size();
    let versions = if is_raw {
        // Two adjacent histories fill a RawKV batch, but each fits in one
        // batch on its own when GC resumes the partially processed key.
        (MAX_RAW_WRITE_SIZE / delete_size * 3 / 4 + 2) as u64
    } else {
        MAX_TXN_WRITE_SIZE.div_ceil(delete_size) as u64 + 2
    };
    let mut wb = db.write_batch();
    for version in 1..=versions {
        let commit_ts = version * 2;
        let value = if is_raw {
            ApiV2::encode_raw_value(RawValue {
                user_value: b"v".as_slice(),
                expire_ts: None,
                is_delete: false,
            })
        } else {
            Write::new(WriteType::Put, (commit_ts - 1).into(), Some(vec![b'v']))
                .as_ref()
                .to_bytes()
        };
        let version_key = key.clone().append_ts(commit_ts.into());
        wb.put_cf(cf, &data_key(version_key.as_encoded()), &value)
            .unwrap();
    }
    wb.write().unwrap();
    key.append_ts(((versions - 1) * 2).into())
}

fn test_gc_snapshot_apply(case: GcSnapshotCase, is_raw: bool) {
    const FOLLOWER: u64 = 3;
    const SAFE_POINT: u64 = 10_000;
    const TIMEOUT: Duration = Duration::from_secs(30);

    let api_version = if is_raw {
        ApiVersion::V2
    } else {
        ApiVersion::V1
    };
    let mut cluster = new_server_cluster_with_api_ver(0, 3, api_version);
    configure_for_merge(&mut cluster.cfg);
    cluster.cfg.gc.enable_compaction_filter = false;
    cluster.cfg.gc.ratio_threshold = 0.0;
    // GcKeys and RawGcKeys have no callback. A Validate task on the
    // same worker provides a completion barrier.
    cluster.cfg.gc.num_threads = 1;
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

    let raw_key: &[u8] = if is_raw { b"rb-deleted" } else { b"b-deleted" };
    let history_a: &[u8] = if is_raw { b"ra-history" } else { b"a-history" };
    let history_c: &[u8] = if is_raw { b"rc-history" } else { b"c-history" };
    let cf = if is_raw { CF_DEFAULT } else { CF_WRITE };
    let key = Key::from_raw(raw_key);
    let put_key = key.clone().append_ts(11.into());
    let writing = case == GcSnapshotCase::Writing;
    let cross_region = case == GcSnapshotCase::CrossRegionMerge;
    let merge = cross_region || case == GcSnapshotCase::Merge;
    let long_history = matches!(case, GcSnapshotCase::RawHistory { .. });
    let delete_size = Modify::Delete(cf, put_key.clone()).size();
    let batch = MAX_RAW_WRITE_SIZE.div_ceil(delete_size) as u64;
    let latest = if long_history { 3 * batch + 22 } else { 21 };
    let delete_key = key.clone().append_ts(latest.into());
    let (put, delete) = if is_raw {
        let value = |is_delete| {
            ApiV2::encode_raw_value(RawValue {
                user_value: b"value".as_slice(),
                expire_ts: None,
                is_delete,
            })
        };
        let marker = if case == (GcSnapshotCase::RawHistory { expired: true }) {
            ApiV2::encode_raw_value(RawValue {
                user_value: b"value".as_slice(),
                expire_ts: Some(1),
                is_delete: false,
            })
        } else {
            value(true)
        };
        (value(false), marker)
    } else {
        (
            Write::new(WriteType::Put, 10.into(), Some(b"value".to_vec()))
                .as_ref()
                .to_bytes(),
            Write::new(WriteType::Delete, 20.into(), None)
                .as_ref()
                .to_bytes(),
        )
    };
    cluster.must_put_cf(cf, put_key.as_encoded(), &put);
    cluster.must_put_cf(cf, delete_key.as_encoded(), &delete);

    // Leave the first key outside the merged Region. Tracking only the
    // first Region would allow both deletes to land after the merge.
    let outside = Key::from_raw(b"a-outside");
    let outside_marker = outside.clone().append_ts(21.into());
    if cross_region {
        cluster.must_put_cf(cf, outside_marker.as_encoded(), &delete);
        cluster.must_split(&cluster.get_region(key.as_encoded()), b"b");
    }
    if merge {
        let region = cluster.get_region(key.as_encoded());
        let split_key = if is_raw {
            ApiV2::encode_raw_key(b"rm", None).into_encoded()
        } else {
            b"m".to_vec()
        };
        cluster.must_split(&region, &split_key);
    }
    let gc_region = cluster.get_region(key.as_encoded());
    let mut snap_region = cluster.get_region(b"z");
    for region in [&gc_region, &snap_region] {
        cluster.must_transfer_leader(region.id, find_peer(region, 1).unwrap().clone());
    }
    let db = cluster.get_engine(FOLLOWER);
    cluster.must_put(b"z", b"ready");
    must_get_equal(&db, b"z", b"ready");
    must_get_cf_equal(&db, cf, delete_key.as_encoded(), &delete);
    // Simulate the earlier compaction on the follower. The leader's snapshot
    // still contains the Put, and only the Delete is visible to local GC.
    db.delete_cf(cf, &data_key(put_key.as_encoded())).unwrap();

    if cross_region {
        assert_ne!(cluster.get_region_id(outside.as_encoded()), gc_region.id);
        must_get_cf_equal(&db, cf, outside_marker.as_encoded(), &delete);
    }
    let version = |ts: u64| key.clone().append_ts(ts.into());
    let first_flushed_key = if long_history {
        // The incoming snapshot must restore the flushed versions as well
        // as Put@11. Only the follower is missing Put@11 before GC.
        for store in 1..=3 {
            let engine = cluster.get_engine(store);
            let mut wb = engine.write_batch();
            for ts in 12..latest {
                wb.put_cf(cf, &data_key(version(ts).as_encoded()), &put)
                    .unwrap();
            }
            wb.write().unwrap();
        }
        Some(version(latest - batch))
    } else if case == GcSnapshotCase::IntermediateFlush {
        // GC flushes a-history first. Its next intermediate flush includes
        // the tombstone for b-deleted when c-history fills the batch.
        let first_key = seed_gc_history(&db, history_a, is_raw);
        if is_raw {
            seed_gc_history(&db, b"ra-history2", true);
        }
        seed_gc_history(&db, history_c, is_raw);
        Some(first_key)
    } else {
        None
    };
    let pause_on_flush = if long_history {
        3
    } else if first_flushed_key.is_some() {
        2
    } else {
        1
    };
    let follower_index = cluster
        .apply_state(snap_region.id, FOLLOWER)
        .get_applied_index();
    cluster.add_send_filter(IsolationFilterFactory::new(FOLLOWER));

    let (paused_tx, paused_rx) = bounded(1);
    let (resume_tx, resume_rx) = bounded::<()>(1);
    let flushes = AtomicUsize::new(0);
    let pause_at = if writing {
        "gc_keys_after_write_guard"
    } else {
        "gc_keys_before_write"
    };
    let _pause = fail::FailGuard::with_callback(pause_at, move || {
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
    let (interrupted_tx, interrupted_rx) = bounded(1);
    let _interrupted = fail::FailGuard::with_callback("gc_keys_write_interrupted", move || {
        let _ = interrupted_tx.try_send(());
    })
    .unwrap();
    let (raw_tx, raw_rx) = bounded(1);
    let _raw_success = fail::FailGuard::with_callback("raw_gc_keys_finished", move || {
        let _ = raw_tx.try_send(());
    })
    .unwrap();
    let provider = cluster.sim.rl().region_info_accessors[&FOLLOWER].clone();
    let schedule_keys = || {
        let region_info_provider = Arc::new(provider.clone());
        let safe_point = SAFE_POINT.into();
        let task = if cross_region {
            GcTask::GcKeys {
                keys: vec![outside.clone(), key.clone()],
                safe_point,
                region_info_provider,
            }
        } else {
            let keys = if case == GcSnapshotCase::IntermediateFlush {
                vec![
                    Key::from_raw(history_a),
                    Key::from_raw(b"ra-history2"),
                    key.clone(),
                    Key::from_raw(history_c),
                ]
            } else {
                vec![key.clone()]
            };
            GcTask::RawGcKeys {
                keys,
                safe_point,
                region_info_provider,
            }
        };
        scheduler.schedule(task).unwrap();
    };
    if is_raw || cross_region {
        schedule_keys();
    } else {
        let result_tx = result_tx.clone();
        scheduler
            .schedule(GcTask::Gc {
                region: gc_region.clone(),
                safe_point: SAFE_POINT.into(),
                callback: Box::new(move |result| {
                    let _ = result_tx.send(Some(result));
                }),
            })
            .unwrap();
    }
    paused_rx
        .recv_timeout(TIMEOUT)
        .expect("GC did not reach the expected flush");
    if let Some(first_key) = first_flushed_key {
        assert!(
            db.get_value_cf(cf, &data_key(first_key.as_encoded()))
                .unwrap()
                .is_none(),
            "the first intermediate flush must have reached RocksDB"
        );
    }

    if long_history {
        must_get_cf_none(&db, cf, version(latest - 2 * batch).as_encoded());
        must_get_cf_equal(&db, cf, version(latest - 2 * batch - 1).as_encoded(), &put);
        must_get_cf_equal(&db, cf, delete_key.as_encoded(), &delete);
    }
    if merge {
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
    let (fenced_tx, fenced_rx) = bounded(1);
    let _fenced = fail::FailGuard::with_callback("apply_snap_after_gc_fence", {
        let db = db.clone();
        let marker = data_key(delete_key.as_encoded());
        move || {
            let _ = fenced_tx.try_send(db.get_value_cf(cf, &marker).unwrap().is_none());
        }
    })
    .unwrap();
    cluster.clear_send_filters();
    if writing {
        // Wait for the actual range publication, before cleanup. The GC
        // still owns the write guard, so apply cannot have passed the fence.
        let marker = data_key(delete_key.as_encoded());
        let deadline = Instant::now() + TIMEOUT;
        while db
            .gc_ranges()
            .track_gc(marker.clone()..keys::next_key(&marker))
            .is_some()
        {
            assert!(
                Instant::now() < deadline,
                "snapshot never reached the fence"
            );
            thread::sleep(Duration::from_millis(5));
        }
        assert!(fenced_rx.is_empty());
        must_get_cf_equal(&db, cf, delete_key.as_encoded(), &delete);
        resume_tx.send(()).unwrap();
        // At the first instruction after the fence, GC has deleted the marker.
        assert!(fenced_rx.recv_timeout(TIMEOUT).unwrap());
    }
    // This Put had no log entry after follower isolation. Seeing it again
    // proves that the Raft snapshot restored it before GC was resumed.
    must_get_cf_equal(&db, cf, put_key.as_encoded(), &put);
    cluster.wait_peer_state(snap_region.id, FOLLOWER, PeerState::Normal);
    assert_eq!(
        ingested.load(Ordering::Relaxed),
        case != GcSnapshotCase::SmallSnapshot,
    );
    if merge {
        cluster.must_region_not_exist(gc_region.id, FOLLOWER);
    }

    if is_raw || cross_region {
        scheduler
            .schedule(GcTask::Validate(Box::new(move |_, _| {
                let _ = result_tx.send(None);
            })))
            .unwrap();
    }
    if !writing {
        resume_tx.send(()).unwrap();
    }
    let gc_result = result_rx.recv_timeout(TIMEOUT).unwrap();
    if let Some(result) = gc_result {
        if writing {
            result.unwrap();
        } else {
            let err = result.expect_err("snapshot apply must invalidate the pending GC write");
            assert!(
                err.to_string().contains("GC interrupted by snapshot apply"),
                "{err}"
            );
        }
    }
    assert_eq!(interrupted_rx.try_recv().is_ok(), !writing);
    assert_eq!(raw_rx.try_recv().is_ok(), is_raw && writing);
    must_get_cf_equal(&db, cf, delete_key.as_encoded(), &delete);
    if cross_region {
        assert!(outside.as_encoded().as_slice() < snap_region.get_start_key());
        must_get_cf_equal(&db, cf, outside_marker.as_encoded(), &delete);
    }
    if long_history {
        for ts in 11..latest {
            must_get_cf_equal(&db, cf, version(ts).as_encoded(), &put);
        }
    }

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
    if is_raw {
        ctx.set_api_version(ApiVersion::V2);
        assert_eq!(must_raw_get(&client, ctx, raw_key.to_vec()), None);
    } else {
        must_kv_read_not_found(&client, ctx, raw_key.to_vec(), SAFE_POINT + 1);
    }
    if cross_region || long_history {
        schedule_keys();
        if long_history {
            raw_rx.recv_timeout(TIMEOUT).unwrap();
            for ts in 11..=latest {
                must_get_cf_none(&db, cf, version(ts).as_encoded());
            }
        } else {
            must_get_cf_none(&db, cf, outside_marker.as_encoded());
            must_get_cf_none(&db, cf, put_key.as_encoded());
            must_get_cf_none(&db, cf, delete_key.as_encoded());
        }
    }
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
