// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.

#![feature(custom_test_frameworks)]
#![test_runner(test_util::run_failpoint_tests)]

#[path = "../suite.rs"]
mod suite;
pub use suite::*;

mod all {

    use core::panic;
    use std::{
        sync::{
            Arc, Mutex, Weak,
            atomic::{AtomicBool, Ordering},
            mpsc::sync_channel,
        },
        time::Duration,
    };

    use backup_stream::{
        GetCheckpointResult, RegionCheckpointOperation, RegionSet, Task,
        errors::Error,
        metadata::{
            PauseStatus,
            keys::{KeyValue, MetaKey},
            store::{Keys, MetaStore},
        },
        router::{CollectorHandle, FlushState, TaskSelector},
    };
    use encryption::{FileConfig, MasterKeyConfig};
    use futures::executor::block_on;
    use kvproto::encryptionpb::EncryptionMethod;
    use serde_json::Value;
    use tempfile::TempDir;
    use tikv_util::{
        HandyRwLock, box_err,
        config::{ReadableDuration, ReadableSize},
        defer,
        thread_name_prefix::BACKUP_STREAM_THREAD,
        time::Instant,
    };
    use txn_types::{Key, TimeStamp};
    use walkdir::WalkDir;

    use super::{
        SuiteBuilder, make_record_key, make_split_key_at_record, mutation, run_async_test,
    };
    use crate::{Suite, make_table_key};

    #[test]
    fn failed_register_task() {
        let suite = SuiteBuilder::new_named("failed_register_task").build();
        fail::cfg("load_task::error_when_fetching_ranges", "return").unwrap();
        let cli = suite.get_meta_cli();
        block_on(cli.insert_task_with_range(
            &suite.simple_task("failed_register_task"),
            &[(&make_table_key(1, b""), &make_table_key(2, b""))],
        ))
        .unwrap();

        for _ in 0..10 {
            if block_on(cli.get_last_error_of("failed_register_task", 1))
                .unwrap()
                .is_some()
            {
                return;
            }
            std::thread::sleep(Duration::from_millis(100));
        }

        suite.dump_slash_etc();
        panic!("No error uploaded when failed to comminate to PD.");
    }

    #[test]
    fn basic() {
        let mut suite = SuiteBuilder::new_named("basic").build();
        fail::cfg("try_start_observe", "1*return").unwrap();

        let (round1, round2) = run_async_test(async {
            // write data before the task starting, for testing incremental scanning.
            let round1 = suite.write_records(0, 128, 1).await;
            suite.must_register_task(1, "test_basic");
            suite.sync();
            let round2 = suite.write_records(256, 128, 1).await;
            suite.resolve_regions();
            suite.force_flush_files("test_basic");
            suite.wait_for_flush();
            (round1, round2)
        });
        suite.check_for_write_records(
            suite.flushed_files.path(),
            round1.union(&round2).map(Vec::as_slice),
        );

        suite.cluster.shutdown();
    }
    #[test]
    fn frequent_initial_scan() {
        let mut suite = SuiteBuilder::new_named("frequent_initial_scan")
            .cfg(|c| c.num_threads = 1)
            .build();
        let keys = (1..1024).map(|i| make_record_key(1, i)).collect::<Vec<_>>();
        let start_ts = suite.tso();
        suite.must_kv_prewrite(
            1,
            keys.clone()
                .into_iter()
                .map(|k| mutation(k, b"hello, world".to_vec()))
                .collect(),
            make_record_key(1, 886),
            start_ts,
        );
        fail::cfg("scan_after_get_snapshot", "pause").unwrap();
        suite.must_register_task(1, "frequent_initial_scan");
        let commit_ts = suite.tso();
        suite.commit_keys(keys, start_ts, commit_ts);
        suite.run(|| {
            Task::ModifyObserve(backup_stream::ObserveOp::Stop {
                region: suite.cluster.get_region(&make_record_key(1, 886)),
            })
        });
        suite.run(|| {
            Task::ModifyObserve(backup_stream::ObserveOp::BecomeLeader {
                region: suite.cluster.get_region(&make_record_key(1, 886)),
            })
        });
        fail::cfg("scan_after_get_snapshot", "off").unwrap();
        std::thread::sleep(Duration::from_secs(1));
        suite.resolve_regions();
        suite.force_flush_files("frequent_initial_scan");
        suite.wait_for_flush();
        std::thread::sleep(Duration::from_secs(1));
        let c = suite.global_checkpoint();
        assert!(c > commit_ts.into_inner(), "{} vs {}", c, commit_ts);
    }

    fn block_at(
        name: &str,
    ) -> (
        std::sync::mpsc::Receiver<()>,
        std::sync::mpsc::SyncSender<()>,
    ) {
        let (started_tx, started_rx) = sync_channel(1);
        let (release_tx, release_rx) = sync_channel(1);
        let release_rx = Mutex::new(release_rx);
        fail::cfg_callback(name, move || {
            started_tx.send(()).unwrap();
            release_rx
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(30))
                .unwrap();
        })
        .unwrap();
        (started_rx, release_tx)
    }

    #[test]
    fn register_regions_while_checkpoint_lookup_is_blocked() {
        let mut suite = SuiteBuilder::new_named("initial_region_scan_no_deadlock")
            .nodes(1)
            .build();
        defer! { fail::remove("get_last_checkpoint_of") }
        let (started, release) = block_at("get_last_checkpoint_of");
        for i in 1..=8 {
            suite.must_split(&make_split_key_at_record(1, i * 10));
        }

        let task = "initial_region_scan_no_deadlock";
        let cli = suite.get_meta_cli();
        block_on(cli.insert_task_with_range(
            &suite.simple_task(task),
            &[(&make_table_key(1, b""), &make_table_key(2, b""))],
        ))
        .unwrap();

        let timeout = Duration::from_secs(10);
        started.recv_timeout(timeout).unwrap();
        // The scan pool is waiting for the first checkpoint. Endpoint must
        // finish registering the remaining Regions and resolve without them.
        let (tx, rx) = sync_channel(1);
        suite.run(|| {
            let tx = tx.clone();
            Task::ModifyObserve(backup_stream::ObserveOp::ResolveRegions {
                min_ts: suite.tso(),
                callback: Box::new(move |r| tx.send(r.resolve_results().len()).unwrap()),
            })
        });
        assert_eq!(rx.recv_timeout(timeout).unwrap(), 0);
        fail::remove("get_last_checkpoint_of");
        release.send(()).unwrap();
        suite.resolve_regions();
        suite.cluster.shutdown();
    }
    #[test]
    fn region_failure() {
        defer! {{
            fail::remove("try_start_observe");
        }}
        let mut suite = SuiteBuilder::new_named("region_failure").build();
        let keys = run_async_test(suite.write_records(0, 128, 1));
        fail::cfg("try_start_observe", "1*return").unwrap();
        suite.must_register_task(1, "region_failure");
        suite.must_shuffle_leader(1);
        let keys2 = run_async_test(suite.write_records(256, 128, 1));
        suite.resolve_regions();
        suite.force_flush_files("region_failure");
        suite.wait_for_flush();
        suite.check_for_write_records(
            suite.flushed_files.path(),
            keys.union(&keys2).map(|s| s.as_slice()),
        );
    }
    #[test]
    fn initial_scan_failure() {
        defer! {{
            fail::remove("scan_and_async_send");
        }}

        let mut suite = SuiteBuilder::new_named("initial_scan_failure")
            .nodes(1)
            .build();
        let keys = run_async_test(suite.write_records(0, 128, 1));
        fail::cfg(
            "scan_and_async_send",
            "1*return(dive into the temporary dream, where the SLA never bothers)",
        )
        .unwrap();
        suite.must_register_task(1, "initial_scan_failure");
        let keys2 = run_async_test(suite.write_records(256, 128, 1));
        suite.resolve_regions();
        suite.force_flush_files("initial_scan_failure");
        suite.wait_for_flush();
        suite.check_for_write_records(
            suite.flushed_files.path(),
            keys.union(&keys2).map(|s| s.as_slice()),
        );
    }
    #[test]
    fn failed_during_refresh_region() {
        defer! {
            fail::remove("get_last_checkpoint_of")
        }

        let mut suite = SuiteBuilder::new_named("fail_to_refresh_region")
            .nodes(1)
            .build();

        suite.must_register_task(1, "fail_to_refresh_region");
        let keys = run_async_test(suite.write_records(0, 128, 1));
        fail::cfg(
            "get_last_checkpoint_of",
            "1*return(the stream handler wants to become a batch processor, and the batch processor wants to be a stream handler.)",
        ).unwrap();

        suite.must_split(b"SOLE");
        let keys2 = run_async_test(suite.write_records(256, 128, 1));
        // Let's make sure the retry has been triggered...
        std::thread::sleep(Duration::from_secs(2));
        suite.resolve_regions();
        suite.force_flush_files("fail_to_refresh_region");
        suite.wait_for_flush();
        suite.check_for_write_records(
            suite.flushed_files.path(),
            keys.union(&keys2).map(|s| s.as_slice()),
        );
        let leader = suite.cluster.leader_of_region(1).unwrap().store_id;
        let (tx, rx) = std::sync::mpsc::channel();
        suite.endpoints[&leader]
            .scheduler()
            .schedule(Task::RegionCheckpointsOp(RegionCheckpointOperation::Get(
                RegionSet::Universal,
                Box::new(move |rs| {
                    let _ = tx.send(rs);
                }),
            )))
            .unwrap();

        let regions = rx.recv_timeout(Duration::from_secs(10)).unwrap();
        assert!(
            regions.iter().all(|item| {
                matches!(item, GetCheckpointResult::Ok { checkpoint, .. } if checkpoint.into_inner() > 500)
            }),
            "{:?}",
            regions
        );
    }
    #[test]
    fn test_retry_abort() {
        let mut suite = SuiteBuilder::new_named("retry_abort").nodes(1).build();
        defer! {
            fail::list().into_iter().for_each(|(name, _)| fail::remove(name))
        };

        suite.must_register_task(1, "retry_abort");
        fail::cfg("subscribe_mgr_retry_start_observe_delay", "return(10)").unwrap();
        fail::cfg("try_start_observe", "return()").unwrap();

        suite.must_split(&make_split_key_at_record(1, 42));
        std::thread::sleep(Duration::from_secs(2));

        let error =
            run_async_test(suite.get_meta_cli().get_last_error_of("retry_abort", 1)).unwrap();
        let error = error.expect("no error uploaded");
        error
            .get_error_message()
            .find("retry")
            .expect("error doesn't contain retry");
        fail::cfg("try_start_observe", "10*return()").unwrap();
        // Resume the task manually...
        run_async_test(async {
            suite
                .meta_store
                .delete(Keys::Key(MetaKey::pause_of("retry_abort")))
                .await?;
            suite
                .meta_store
                .delete(Keys::Prefix(MetaKey::last_errors_of("retry_abort")))
                .await?;
            backup_stream::errors::Result::Ok(())
        })
        .unwrap();

        suite.sync();
        suite.wait_with_router(move |r| r.get_task_handler("retry_abort").is_ok());
        let items = run_async_test(suite.write_records(0, 128, 1));
        suite.resolve_regions();
        suite.force_flush_files("retry_abort");
        suite.wait_for_flush();
        suite.check_for_write_records(suite.flushed_files.path(), items.iter().map(Vec::as_slice));
    }
    #[test]
    fn failure_and_split() {
        let mut suite = SuiteBuilder::new_named("failure_and_split")
            .nodes(1)
            .build();
        fail::cfg("try_start_observe0", "pause").unwrap();

        // write data before the task starting, for testing incremental scanning.
        let round1 = run_async_test(suite.write_records(0, 128, 1));
        suite.must_register_task(1, "failure_and_split");
        suite.sync();

        suite.must_split(&make_split_key_at_record(1, 42));
        suite.sync();
        std::thread::sleep(Duration::from_millis(200));
        fail::cfg("try_start_observe", "2*return").unwrap();
        fail::cfg("try_start_observe0", "off").unwrap();

        // Let's wait enough time for observing the split operation.
        std::thread::sleep(Duration::from_secs(2));
        let round2 = run_async_test(suite.write_records(256, 128, 1));
        suite.resolve_regions();
        suite.force_flush_files("failure_and_split");
        suite.wait_for_flush();
        suite.check_for_write_records(
            suite.flushed_files.path(),
            round1.union(&round2).map(Vec::as_slice),
        );
        let cp = suite.global_checkpoint();
        assert!(cp > 512, "it is {}", cp);
        suite.cluster.shutdown();
    }

    #[test]
    fn flush_now_includes_apply_already_queued_on_endpoint() {
        let task = "flush_queued_apply";
        let mut suite = SuiteBuilder::new_named(task)
            .cfg(|c| c.num_threads = 4)
            .nodes(1)
            .build();
        suite.must_register_task(1, task);
        suite.resolve_regions();

        // Hold a committed batch between resolver update and Data enqueue.
        let (started, applying) = sync_channel(1);
        let (release, gate) = sync_channel(1);
        let gate = Mutex::new(gate);
        fail::cfg_callback("log_backup_batch_delay", move || {
            started.send(()).unwrap();
            gate.lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(20))
                .unwrap();
        })
        .unwrap();
        defer! { fail::remove("log_backup_batch_delay") }
        let records = run_async_test(suite.write_records(0, 1, 1));
        applying.recv_timeout(Duration::from_secs(10)).unwrap();
        suite.for_each_log_backup_cli(|_, client| {
            let mut response = client.flush_now_async(Default::default()).unwrap();
            let early = run_async_test(async {
                tokio::time::timeout(Duration::from_secs(1), &mut response).await
            });
            release.send(()).unwrap();
            assert!(
                early.is_err(),
                "FlushNow overtook an apply batch: {early:?}"
            );
            let result = block_on(response).unwrap();
            assert!(result.results[0].success);
        });
        suite.check_for_write_records(
            suite.flushed_files.path(),
            records.iter().map(Vec::as_slice),
        );
    }

    #[test]
    fn apply_enqueues_without_waiting_for_temp_file() {
        let task = "apply_without_ack";
        let mut suite = SuiteBuilder::new_named(task)
            .nodes(1)
            .cfg(|cfg| cfg.num_threads = 4)
            .build();
        suite.must_register_task(1, task);
        run_async_test(suite.force_flush_files_and_wait(task));

        let (started, writing) = sync_channel(1);
        let (resume, wait) = sync_channel(1);
        let wait = Mutex::new(wait);
        fail::cfg_callback("before_generate_temp_file", move || {
            started.send(()).unwrap();
            wait.lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(30))
                .unwrap();
        })
        .unwrap();
        defer! { fail::remove("before_generate_temp_file") }
        // One short value produces a single write to CF_WRITE.
        let records = run_async_test(suite.write_records(0, 1, 1));
        writing.recv_timeout(Duration::from_secs(10)).unwrap();
        let flush = suite.force_flush_files_and_wait(task);
        // Endpoint can process ForceFlush while the collector is in on_data.
        // The queued data must still precede the flush in the output.
        let progressed = suite.wait_with_timeout(|_| true, Duration::from_secs(5));
        resume.send(()).unwrap();
        assert!(progressed);
        run_async_test(flush);
        suite.check_for_write_records(
            suite.flushed_files.path(),
            records.iter().map(Vec::as_slice),
        );
    }

    #[test]
    fn write_error_during_upload() {
        let task = "write_error_during_upload";
        let mut suite = SuiteBuilder::new_named(task)
            .nodes(1)
            .cfg(|cfg| {
                cfg.num_threads = 4;
                cfg.min_ts_interval = ReadableDuration::days(1);
            })
            .build();
        let cli = suite.get_meta_cli();
        let mut definition = suite.simple_task(task);
        // Write directly to the temp file so the error occurs before seal.
        definition
            .info
            .set_compression_type(kvproto::brpb::CompressionType::Unknown);
        run_async_test(cli.insert_task_with_range(
            &definition,
            &[(&make_table_key(1, b""), &make_table_key(2, b""))],
        ))
        .unwrap();
        suite.wait_with_router(move |r| r.has_task(task));
        run_async_test(suite.force_flush_files_and_wait(task));

        fail::cfg("after_moving_to_flushing_files", "pause").unwrap();
        defer! { fail::remove("after_moving_to_flushing_files") }
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);
        suite.run(|| Task::ForceFlush(TaskSelector::All, tx.clone()));
        drop(tx);
        assert!(task_handler(&suite, task).is_flushing());

        std::fs::remove_dir(suite.temp_files.path().join("1").join(task)).unwrap();
        fail::cfg("log_backup_always_swap_out", "return").unwrap();
        defer! { fail::remove("log_backup_always_swap_out") }
        run_async_test(suite.write_records(0, 1, 1));

        let timeout = Duration::from_secs(10);
        let result = run_async_test(async {
            tokio::time::timeout(timeout, rx.recv())
                .await
                .unwrap()
                .unwrap()
        });
        assert!(
            result
                .error
                .unwrap()
                .to_string()
                .contains("waiting to be paused")
        );
        fail::remove("after_moving_to_flushing_files");
        assert!(suite.wait_with_router_timeout(move |r| !r.has_task(task), timeout));
        let err = run_async_test(cli.get_last_error_of(task, 1))
            .unwrap()
            .unwrap();
        assert!(err.error_message.contains("failed to record event"));
        assert_eq!(suite.global_checkpoint(), 0);
    }

    #[test]
    fn scan_locks_after_live_unlock() {
        let task = "scan_locks_after_live_unlock";
        let mut suite = SuiteBuilder::new_named(task)
            .nodes(1)
            .cfg(|cfg| {
                cfg.num_threads = 4;
                cfg.min_ts_interval = ReadableDuration::days(1);
                // Each short-value prewrite produces a lock-only batch and hits quota.
                cfg.initial_scan_pending_memory_quota = ReadableSize(1);
            })
            .build();
        let first = make_record_key(1, 1);
        let second = make_record_key(1, 2);
        let first_ts = suite.tso();
        let second_ts = suite.tso();
        for (key, ts) in [(&first, first_ts), (&second, second_ts)] {
            suite.must_kv_prewrite(
                1,
                vec![mutation(key.clone(), Suite::PROMISED_SHORT_VALUE.to_vec())],
                key.clone(),
                ts,
            );
        }

        let timeout = Duration::from_secs(10);
        let (snapshot, resume) = block_at("scan_after_get_snapshot");
        defer! { fail::remove("scan_after_get_snapshot") }
        let (writing, release) = block_at("before_generate_temp_file");
        defer! { fail::remove("before_generate_temp_file") }
        let (batch, batches) = std::sync::mpsc::channel();
        fail::cfg_callback("scan_and_async_send::about_to_consume", move || {
            batch.send(()).unwrap();
        })
        .unwrap();
        defer! { fail::remove("scan_and_async_send::about_to_consume") }

        suite.must_register_task(1, task);
        snapshot.recv_timeout(timeout).unwrap();
        let commit_ts = suite.tso();
        suite.just_commit_a_key(first.clone(), first_ts, commit_ts);
        // The unlock has reached Endpoint, but Collector is still writing the commit.
        writing.recv_timeout(timeout).unwrap();
        resume.send(()).unwrap();
        batches.recv_timeout(timeout).unwrap();
        // Forward the barrier even though no data survives lock filtering.
        let early = batches.recv_timeout(Duration::from_millis(500));
        release.send(()).unwrap();
        assert_eq!(early, Err(std::sync::mpsc::RecvTimeoutError::Timeout));
        batches.recv_timeout(timeout).unwrap();
        suite.resolve_regions();
        run_async_test(suite.force_flush_files_and_wait(task));
        // Replay must remove exactly the lock committed after the snapshot.
        assert_eq!(suite.global_checkpoint(), second_ts.into_inner());
        let encoded = Key::from_raw(&first).append_ts(commit_ts);
        suite.check_for_write_records(
            suite.flushed_files.path(),
            std::iter::once(encoded.as_encoded().as_slice()),
        );
    }

    #[test]
    fn stale_scan_data_after_resume() {
        let task = "stale_scan_after_resume";
        let mut suite = SuiteBuilder::new_named(task)
            .nodes(1)
            .cfg(|cfg| {
                cfg.num_threads = 4;
                cfg.initial_scan_concurrency = 2;
            })
            .build();
        let records = run_async_test(suite.write_records(0, 1, 1));
        let timeout = Duration::from_secs(10);
        // Pause after the old scan's last cancellation check but before it
        // schedules ScanData. The new scan observes the same Region and range.
        let point = "scan_and_async_send::about_to_consume";
        let (ready, release) = block_at(point);
        defer! { fail::remove(point) }
        suite.must_register_task(1, task);
        ready.recv_timeout(timeout).unwrap();
        fail::remove(point);
        let cli = suite.get_meta_cli();
        run_async_test(cli.pause(task)).unwrap();
        assert!(suite.wait_with_router_timeout(move |r| !r.has_task(task), timeout));
        run_async_test(cli.resume(task)).unwrap();
        assert!(suite.wait_with_router_timeout(move |r| r.has_task(task), timeout));
        suite.resolve_regions();
        run_async_test(suite.force_flush_files_and_wait(task));
        suite.check_for_write_records(
            suite.flushed_files.path(),
            records.iter().map(Vec::as_slice),
        );

        // The new Collector already has the record. A stale batch must never
        // reach its temp files, even with an identical task name.
        let written = Arc::new(AtomicBool::new(false));
        let recorded = written.clone();
        fail::cfg_callback("before_generate_temp_file", move || {
            recorded.store(true, Ordering::SeqCst);
        })
        .unwrap();
        defer! { fail::remove("before_generate_temp_file") }
        release.send(()).unwrap();
        assert!(suite.wait_with_timeout(
            |ep| ep.initial_scan_semaphore.available_permits() == 2,
            timeout
        ));
        run_async_test(suite.force_flush_files_and_wait(task));
        assert!(!written.load(Ordering::SeqCst));
    }

    #[test]
    fn idle_subscriber_disconnects_without_flush() {
        use backup_stream::metrics::ACTIVE_SUBSCRIPTION_NUMBER;

        let task = "idle_subscriber";
        let suite = SuiteBuilder::new_named(task).nodes(1).build();
        suite.must_register_task(1, task);
        let timeout = Duration::from_secs(10);
        suite.for_each_log_backup_cli(|_, client| {
            let mut stream = client.subscribe_flush_event(&Default::default()).unwrap();
            assert!(suite.wait_with_timeout(|_| ACTIVE_SUBSCRIPTION_NUMBER.get() == 1, timeout));
            stream.cancel();
            assert!(suite.wait_with_timeout(|_| ACTIVE_SUBSCRIPTION_NUMBER.get() == 0, timeout));
        });
    }

    #[test]
    fn memory_quota() {
        let mut suite = SuiteBuilder::new_named("memory_quota")
            .cfg(|cfg| cfg.initial_scan_pending_memory_quota = ReadableSize::kb(2))
            .build();
        let keys = run_async_test(suite.write_records(0, 128, 1));
        let failed = Arc::new(AtomicBool::new(false));
        fail::cfg_callback("scan_and_async_send::about_to_consume", {
            let failed = failed.clone();
            move || {
                let v = backup_stream::metrics::HEAP_MEMORY.get();
                // Not greater than max key length * concurrent initial scan number.
                if v > 4096 * 6 {
                    println!("[[ FAILED ]] The memory usage is {v} which exceeds the quota");
                    failed.store(true, Ordering::SeqCst);
                }
            }
        })
        .unwrap();
        suite.must_register_task(1, "memory_quota");
        suite.resolve_regions();
        suite.force_flush_files("memory_quota");
        suite.wait_for_flush();
        suite.check_for_write_records(
            suite.flushed_files.path(),
            keys.iter().map(|v| v.as_slice()),
        );
        assert!(!failed.load(Ordering::SeqCst));
    }

    #[test]
    fn resolve_during_flushing() {
        let mut suite = SuiteBuilder::new_named("resolve_during_flushing")
            .cfg(|cfg| {
                // Keep a worker free to resolve while the upload is blocked.
                cfg.num_threads = 4;
                cfg.min_ts_interval = ReadableDuration::days(1);
                cfg.initial_scan_concurrency = 1;
            })
            .nodes(2)
            .build();
        suite.must_register_task(1, "resolve_during_flushing");
        let key = make_record_key(1, 1);

        let start_ts = suite.tso();
        suite.must_kv_prewrite(
            1,
            vec![mutation(
                key.clone(),
                Suite::PROMISED_SHORT_VALUE.to_owned(),
            )],
            key.clone(),
            start_ts,
        );
        let leader = suite.cluster.leader_of_region(1).unwrap().store_id;
        let timeout = Duration::from_secs(10);
        let commit_ts;
        {
            // Both stores flush. The follower can reach the failpoint first.
            let (sealed_tx, sealed_rx) = sync_channel(suite.endpoints.len());
            let gate = Arc::new(Mutex::new(()));
            let upload = gate.clone();
            fail::cfg_callback("after_moving_to_flushing_files", move || {
                sealed_tx.send(()).unwrap();
                drop(upload.lock().unwrap());
            })
            .unwrap();
            defer! { fail::remove("after_moving_to_flushing_files") }
            let _pause = gate.lock().unwrap();
            suite.resolve_regions();
            suite.force_flush_files("resolve_during_flushing");
            commit_ts = suite.tso();
            for _ in &suite.endpoints {
                sealed_rx.recv_timeout(timeout).expect("flush did not seal");
            }

            suite.just_commit_a_key(key.clone(), start_ts, commit_ts);
            suite.run(|| {
                Task::RegionCheckpointsOp(RegionCheckpointOperation::PrepareMinTsForResolve)
            });

            // Only the leader resolves this Region. Its new progress must
            // arrive while the first batch is still waiting to upload.
            let (tx, rx) = sync_channel(1);
            suite.endpoints[&leader]
                .scheduler()
                .schedule(Task::Sync(
                    Box::new(move || tx.send(()).unwrap()),
                    Box::new(move |ep| {
                        let ep = ep.downcast_mut::<super::TestEndpoint>().unwrap();
                        ep.task_observer
                            .get_resolved_ts()
                            .is_some_and(|ts| ts > commit_ts)
                    }),
                ))
                .unwrap();
            rx.recv_timeout(timeout)
                .expect("resolve did not advance past the commit");
        }
        suite.wait_for_flush();
        assert_eq!(suite.global_checkpoint(), start_ts.into_inner());
        // transfer the leader, make sure everything has been flushed.
        suite.must_shuffle_leader(1);
        suite.wait_with(|cfg| cfg.initial_scan_semaphore.available_permits() > 0);
        suite.resolve_regions();
        suite.force_flush_files("resolve_during_flushing");
        suite.wait_for_flush();
        let enc_key = Key::from_raw(&key).append_ts(commit_ts);
        suite.check_for_write_records(
            suite.flushed_files.path(),
            std::iter::once(enc_key.as_encoded().as_slice()),
        );
    }

    #[test]
    fn commit_during_flushing() {
        let mut suite = SuiteBuilder::new_named("commit_during_flushing")
            .cfg(|cfg| {
                cfg.min_ts_interval = ReadableDuration::days(1);
                cfg.num_threads = 4;
            })
            .nodes(1)
            .build();
        suite.must_register_task(1, "commit_during_flushing");
        let key = make_record_key(1, 1);
        let start_ts = suite.tso();
        suite.must_kv_prewrite(
            1,
            vec![mutation(
                key.clone(),
                Suite::PROMISED_SHORT_VALUE.to_owned(),
            )],
            key.clone(),
            start_ts,
        );
        suite.resolve_regions();
        let commit_ts = suite.tso();
        fail::cfg("subscription_manager_resolve_regions", "pause").unwrap();
        defer! { fail::remove("subscription_manager_resolve_regions") }
        suite.run(|| Task::RegionCheckpointsOp(RegionCheckpointOperation::PrepareMinTsForResolve));
        suite.just_commit_a_key(key.clone(), start_ts, commit_ts);
        let enc_key = Key::from_raw(&key).append_ts(commit_ts);
        // A forced flush can finish while the next resolve is blocked.
        run_async_test(suite.force_flush_files_and_wait("commit_during_flushing"));
        assert_eq!(suite.global_checkpoint(), start_ts.into_inner());
        fail::remove("subscription_manager_resolve_regions");
        suite.resolve_regions();
        // Even without new data a later flush can publish the new checkpoint.
        run_async_test(suite.force_flush_files_and_wait("commit_during_flushing"));
        assert!(
            suite.global_checkpoint() > commit_ts.into_inner(),
            "{} {:?}",
            suite.global_checkpoint(),
            commit_ts
        );
        suite.check_for_write_records(
            suite.flushed_files.path(),
            std::iter::once(enc_key.as_encoded().as_slice()),
        )
    }

    #[test]
    fn encryption() {
        let key_folder = TempDir::new().unwrap();
        let key_file = key_folder.path().join("key.txt");
        fail::cfg("log_backup_always_swap_out", "return()").unwrap();
        std::fs::write(&key_file, "42".repeat(32) + "\n").unwrap();

        let mut suite = SuiteBuilder::new_named("encryption")
            .nodes(1)
            .cluster_cfg(move |cfg| {
                cfg.tikv.security.encryption.data_encryption_method = EncryptionMethod::Aes256Ctr;
                cfg.tikv.security.encryption.master_key = MasterKeyConfig::File {
                    config: FileConfig {
                        path: key_file
                            .to_str()
                            .expect("cannot convert OsStr to Rust string")
                            .to_owned(),
                    },
                };
            })
            .cfg(|cfg| cfg.temp_file_memory_quota = ReadableSize(16))
            .build();

        suite.must_register_task(1, "encryption");
        let items = run_async_test(suite.write_records_batched(0, 128, 1));
        // So the old files can be "flushed" to disk.
        let items2 = run_async_test(suite.write_records_batched(256, 128, 1));
        suite.sync();

        let files = WalkDir::new(suite.temp_files.path())
            .into_iter()
            .filter_map(|file| file.ok().filter(|f| f.file_type().is_file()))
            .collect::<Vec<_>>();
        assert!(!files.is_empty());
        for dir in files {
            let data = std::fs::read(dir.path()).unwrap();
            // assert it contains data...
            assert_ne!(data.len(), 0);
            // ... and is not plain zstd compression. (As it was encrypted.)
            assert_ne!(
                u32::from_le_bytes([data[0], data[1], data[2], data[3]]),
                0xFD2FB528,
                "not encrypted: found plain zstd header"
            );
            // ... and doesn't contains the raw value.
            assert!(
                !data
                    .windows(Suite::PROMISED_SHORT_VALUE.len())
                    .any(|w| w == Suite::PROMISED_SHORT_VALUE)
            );
            assert!(
                !data
                    .windows(Suite::PROMISED_LONG_VALUE.len())
                    .any(|w| w == Suite::PROMISED_LONG_VALUE)
            );
        }

        fail::remove("log_backup_always_swap_out");

        suite.resolve_regions();
        suite.force_flush_files("encryption");
        suite.sync();
        suite.wait_for_flush();
        suite.check_for_write_records(
            suite.flushed_files.path(),
            items.union(&items2).map(Vec::as_slice),
        );
    }

    fn task_handler(suite: &Suite, task: &'static str) -> Arc<CollectorHandle> {
        let (tx, rx) = sync_channel(1);
        suite.wait_with_router(move |router| {
            tx.send(router.get_task_handler(task).unwrap()).unwrap();
            true
        });
        rx.recv().unwrap()
    }

    #[test]
    fn pause_and_resume() {
        let task = "pause_and_resume";
        let mut suite = SuiteBuilder::new_named(task)
            .nodes(1)
            .cfg(|cfg| {
                cfg.num_threads = 4;
                // Drive resolves explicitly so we can replay one after resume.
                cfg.min_ts_interval = ReadableDuration::minutes(5);
            })
            .build();
        pause_during_checkpoint_lookup(&mut suite, task);
        pause_during_flush_retry(&mut suite, task);
    }

    fn pause_during_checkpoint_lookup(suite: &mut Suite, task: &'static str) {
        let keys = run_async_test(suite.write_records(0, 8, 1));
        let cli = suite.get_meta_cli();
        let timeout = Duration::from_secs(10);
        {
            let (started_rx, release_tx) = block_at("get_last_checkpoint_of");
            defer! { fail::remove("get_last_checkpoint_of") }

            suite.must_register_task(1, task);
            started_rx.recv_timeout(timeout).unwrap();
            run_async_test(cli.pause(task)).unwrap();
            assert!(suite.wait_with_router_timeout(move |router| !router.has_task(task), timeout));
            release_tx.send(()).unwrap();
        }

        // The paused task has no subscriptions, even if the old lookup is
        // still returning. Only a fresh scan on resume can back up the records.
        let (tx, rx) = sync_channel(1);
        suite.run(|| {
            let tx = tx.clone();
            Task::ModifyObserve(backup_stream::ObserveOp::ResolveRegions {
                min_ts: suite.tso(),
                callback: Box::new(move |_| tx.send(()).unwrap()),
            })
        });
        rx.recv_timeout(timeout).unwrap();
        // An earlier resume retry must not restart a task paused again since.
        suite.wait_with(move |ep| {
            ep.task_observer
                .on_resume(task.to_owned(), &mut ep.range_router);
            true
        });
        assert!(suite.wait_with_router_timeout(move |router| !router.has_task(task), timeout));
        run_async_test(cli.resume(task)).unwrap();
        assert!(suite.wait_with_router_timeout(move |router| router.has_task(task), timeout));
        suite.resolve_regions();
        run_async_test(suite.force_flush_files_and_wait(task));
        suite.check_for_write_records(suite.flushed_files.path(), keys.iter().map(Vec::as_slice));
    }

    fn pause_during_flush_retry(suite: &mut Suite, task: &'static str) {
        let published = suite.global_checkpoint();
        assert!(published > 0);
        run_async_test(suite.write_records(8, 2, 1));
        fail::cfg("log_backup_lost_metadata_ack", "31*return->off").unwrap();
        defer! { fail::remove("log_backup_lost_metadata_ack") }
        fail::cfg("log-backup-upload-error", "return").unwrap();
        defer! { fail::remove("log-backup-upload-error") }

        let force_flush = |suite: &Suite| {
            let (tx, rx) = tokio::sync::mpsc::channel(1);
            suite.run(|| Task::ForceFlush(TaskSelector::ByName(task.into()), tx.clone()));
            rx
        };
        let fail_flush = |suite: &Suite| {
            let mut rx = force_flush(suite);
            let result = run_async_test(async {
                tokio::time::timeout(Duration::from_secs(10), rx.recv())
                    .await
                    .unwrap()
                    .unwrap()
            });
            assert!(result.error.is_some());
        };
        fail_flush(suite);
        // These writes are outside the retained batch.
        let mut unflushed = run_async_test(suite.write_records(10, 2, 1));
        // Deliver the same resolve on either side of pause/resume to exercise
        // both the accumulated progress and an old callback still in flight.
        let old = task_handler(suite, task);
        let (tx, rx) = sync_channel(1);
        suite.run(|| {
            let tx = tx.clone();
            Task::ModifyObserve(backup_stream::ObserveOp::ResolveRegions {
                min_ts: suite.tso(),
                callback: Box::new(move |mut res| tx.send(res.take_resolve_result()).unwrap()),
            })
        });
        let checkpoints = rx.recv_timeout(Duration::from_secs(10)).unwrap();
        let resolved = || {
            Task::RegionCheckpointsOp(RegionCheckpointOperation::Resolved {
                instance_id: old.instance_id(),
                resolved: backup_stream::ResolvedRegions::new(
                    TimeStamp::zero(),
                    checkpoints.clone(),
                ),
                start_time: Instant::now(),
            })
        };
        suite.run(resolved);
        assert!(suite.wait_with_timeout(
            move |ep| {
                ep.task_observer
                    .get_resolved_ts()
                    .is_some_and(|ts| ts.into_inner() > published)
            },
            Duration::from_secs(5),
        ));

        // Deliver a delayed resume and a replayed AddTask while this handler
        // owns both a retained batch and newer unflushed writes.
        let definition = run_async_test(suite.get_meta_cli().get_task(task))
            .unwrap()
            .unwrap();
        suite.wait_with(move |ep| {
            ep.task_observer
                .on_resume(task.to_owned(), &mut ep.range_router);
            ep.task_observer
                .on_register(definition.clone(), &mut ep.range_router);
            true
        });
        assert!(Arc::ptr_eq(&old, &task_handler(suite, task)));

        // The 31st failure triggers a fatal pause. Keep the report failing
        // so the collector stays registered while more writes arrive.
        for _ in 0..30 {
            fail_flush(suite);
        }
        assert_eq!(old.flush_state(), Some(FlushState::PendingPause));
        let wrote = Arc::new(AtomicBool::new(false));
        let flag = wrote.clone();
        fail::cfg_callback("before_generate_temp_file", move || {
            flag.store(true, Ordering::SeqCst);
        })
        .unwrap();
        defer! { fail::remove("before_generate_temp_file") }
        unflushed.extend(run_async_test(suite.write_records(12, 2, 1)));
        let mut rx = force_flush(suite);
        // Inspect runs after Data and ForceFlush in the collector mailbox.
        suite.sync();
        assert_eq!(old.flush_state(), Some(FlushState::PendingPause));
        assert!(!wrote.load(Ordering::SeqCst));
        let error = rx.try_recv().unwrap().error.unwrap();
        assert!(error.to_string().contains("waiting to be paused"));
        assert!(rx.is_closed());
        fail::remove("log-backup-upload-error");
        let timeout = Duration::from_secs(15);
        assert!(suite.wait_with_router_timeout(move |router| !router.has_task(task), timeout));

        // Resume must retry the failed lookup and ignore the old resolve.
        fail::cfg("failed_to_get_task", "1*return").unwrap();
        defer! { fail::remove("failed_to_get_task") }
        run_async_test(suite.get_meta_cli().resume(task)).unwrap();
        assert!(suite.wait_with_router_timeout(move |router| router.has_task(task), timeout));
        // Holding a sender across pause/resume must not keep the actor alive.
        assert_eq!(old.flush_state(), None);
        // A retry from the old instance must not pause the resumed task.
        suite.run(|| {
            Task::FatalError(
                old.instance_id(),
                Box::new(Error::Other(box_err!("stale retry"))),
            )
        });
        suite.run(resolved);
        assert!(suite.wait_with_timeout(
            |ep| ep.task_observer.get_resolved_ts().is_none(),
            Duration::from_secs(5),
        ));
        assert_eq!(suite.global_checkpoint(), 0);
        assert!(!run_async_test(suite.get_meta_cli().check_task_paused(task)).unwrap());
        drop(old);
        suite.resolve_regions();
        run_async_test(suite.force_flush_files_and_wait(task));
        suite.check_for_write_records(
            suite.flushed_files.path(),
            unflushed.iter().map(Vec::as_slice),
        );
    }

    #[test]
    fn fatal_error() {
        let mut suite = SuiteBuilder::new_named("fatal_error").nodes(3).build();
        suite.must_register_task(1, "test_fatal_error");
        suite.sync();
        run_async_test(suite.write_records(0, 1, 1));
        suite.resolve_regions();
        suite.force_flush_files("test_fatal_error");
        suite.wait_for_flush();
        let checkpoint = suite.global_checkpoint();
        run_async_test(suite.advance_global_checkpoint("test_fatal_error")).unwrap();
        fail::cfg("log-backup-upload-error", "1*return(not my fault)->off").unwrap();
        let (victim, endpoint) = suite.endpoints.iter().next().unwrap();
        endpoint
            .scheduler()
            .schedule(Task::Sync(
                Box::new(|| ()),
                Box::new(|ep| {
                    let ep = ep.downcast_mut::<super::TestEndpoint>().unwrap();
                    let handler = ep
                        .range_router
                        .get_task_handler("test_fatal_error")
                        .unwrap();
                    ep.run_task(Task::FatalError(
                        handler.instance_id(),
                        Box::new(Error::Other(box_err!("everything is alright"))),
                    ));
                    true
                }),
            ))
            .unwrap();
        suite.sync();
        fail::remove("log-backup-upload-error");
        // Wait retry...
        std::thread::sleep(Duration::from_secs(6));
        suite.sync();
        let cli = suite.get_meta_cli();
        let err = run_async_test(cli.get_last_error_of("test_fatal_error", *victim))
            .unwrap()
            .unwrap();

        let pause = match run_async_test(cli.pause_status("test_fatal_error")).unwrap() {
            PauseStatus::PausedV2Json(pause) => pause,
            val => {
                panic!("not paused: {:?}", val);
            }
        };
        let val = serde_json::from_str::<Value>(&pause).unwrap();
        assert_eq!(val["severity"].as_str().unwrap(), "ERROR");
        assert_eq!(
            val["operation_hostname"].as_str().unwrap(),
            tikv_util::sys::hostname().unwrap()
        );
        assert_eq!(
            val["operation_pid"].as_u64().unwrap(),
            std::process::id() as u64
        );
        assert_eq!(
            val["payload_type"].as_str().unwrap(),
            "application/x-protobuf;messageType=brpb.StreamBackupError"
        );

        assert_eq!(err.error_code, error_code::backup_stream::OTHER.code);
        assert!(err.error_message.contains("everything is alright"));
        assert_eq!(err.store_id, *victim);
        let paused =
            run_async_test(suite.get_meta_cli().check_task_paused("test_fatal_error")).unwrap();
        assert!(paused);
        let safepoints = suite.cluster.pd_client.gc_safepoints.rl();
        assert_eq!(suite.global_checkpoint(), 0);

        assert!(
            safepoints.iter().any(|sp| {
                sp.service.contains(&format!("{}", victim))
                    && sp.ttl >= Duration::from_secs(60 * 60 * 24)
                    && sp.safepoint.into_inner() == checkpoint - 1
            }),
            "{:?}",
            safepoints
        );
    }

    #[test]
    fn pending_flush_when_force_flush() {
        let mut suite = SuiteBuilder::new_named("pending_flush").nodes(1).build();
        fail::cfg("delay_on_flush", "sleep(5000)").unwrap();
        suite.must_register_task(1, "pending_flush");
        suite.sync();
        let keyset = run_async_test(suite.write_records(0, 1, 1));
        suite.force_flush_files("pending_flush");
        suite.for_each_log_backup_cli(|_id, c| {
            let res = c.flush_now(Default::default()).unwrap();
            assert_eq!(res.results.len(), 1, "{:?}", res.results);
            assert!(res.results[0].error_message.is_empty(), "{:?}", res);
            assert!(res.results[0].success, "{:?}", res);
        });
        suite.check_for_write_records(
            suite.flushed_files.path(),
            keyset.iter().map(|v| v.as_slice()),
        )
    }

    fn set_global_checkpoint(suite: &Suite, task: &str, ts: TimeStamp) {
        run_async_test(suite.meta_store.set(KeyValue(
            MetaKey::central_global_checkpoint_of(task),
            ts.into_inner().to_be_bytes().to_vec(),
        )))
        .unwrap();
    }

    fn flush_safe_point(suite: &Suite, task: &str) -> TimeStamp {
        let service = format!("{}-{}-1", BACKUP_STREAM_THREAD, task);
        suite
            .cluster
            .pd_client
            .gc_safepoints
            .rl()
            .iter()
            .find(|sp| sp.service == service)
            .unwrap()
            .safepoint
    }

    #[test]
    fn keep_flush_admission_closed_until_publication() {
        let task = "delayed_flush_completion";
        let mut suite = SuiteBuilder::new_named(task)
            .cfg(|cfg| cfg.num_threads = 4)
            .nodes(1)
            .build();
        suite.must_register_task(1, task);
        run_async_test(suite.write_records(0, 2, 1));
        let global = suite.tso();
        set_global_checkpoint(&suite, task, global);

        let (ready, uploaded) = sync_channel(1);
        let (resume, wait) = sync_channel(1);
        let wait = Mutex::new(wait);
        fail::cfg_callback("before_update_flush_safe_point", move || {
            ready.send(()).unwrap();
            wait.lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(30))
                .unwrap();
        })
        .unwrap();
        defer! { fail::remove("before_update_flush_safe_point") }
        suite.resolve_regions();
        suite.force_flush_files(task);
        uploaded.recv_timeout(Duration::from_secs(10)).unwrap();
        // A new flush reuses the checkpoint read before uploading, even
        // when the global checkpoint changes during the upload.
        set_global_checkpoint(&suite, task, suite.tso());
        let next = suite.tso();
        run_async_test(suite.write_records(2, 2, 1));
        suite.run(|| Task::RegionCheckpointsOp(RegionCheckpointOperation::PrepareMinTsForResolve));
        let resolved = suite.wait_with_timeout(
            move |ep| {
                ep.task_observer
                    .get_resolved_ts()
                    .is_some_and(|ts| ts > next)
            },
            Duration::from_secs(10),
        );
        let still_flushing = suite.wait_with_router_timeout(
            move |router| router.get_task_handler(task).unwrap().is_flushing(),
            Duration::from_secs(1),
        );
        resume.send(()).unwrap();
        suite.wait_for_flush();
        fail::remove("before_update_flush_safe_point");
        assert!(resolved && still_flushing);
        assert_eq!(flush_safe_point(&suite, task), global.prev());
        let first = suite.global_checkpoint();
        assert!(first > 0 && first < next.into_inner());
        run_async_test(suite.force_flush_files_and_wait(task));
        assert!(suite.global_checkpoint() > next.into_inner());
    }

    #[test]
    fn retry_publishes_only_the_retained_batch() {
        let task = "retry_frozen_batch";
        let mut suite = SuiteBuilder::new_named(task).nodes(1).build();
        suite.must_register_task(1, task);
        let first = run_async_test(suite.write_records(0, 2, 1));
        let first_ts = suite.tso();
        suite.resolve_regions();

        // Simulate a successful PUT whose response was lost. Retrying must
        // preserve the original manifest, including the generated log paths.
        fail::cfg("log_backup_lost_metadata_ack", "1*return").unwrap();
        defer! { fail::remove("log_backup_lost_metadata_ack") }
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);
        suite.run(|| Task::ForceFlush(TaskSelector::ByName(task.into()), tx.clone()));
        let result = run_async_test(async {
            tokio::time::timeout(Duration::from_secs(30), rx.recv())
                .await
                .unwrap()
                .unwrap()
        });
        assert!(result.error.is_some());
        let meta_dir = suite.flushed_files.path().join("v1/backupmeta");
        let manifests = || {
            WalkDir::new(&meta_dir)
                .into_iter()
                .map(Result::unwrap)
                .filter(|entry| entry.path().extension().is_some_and(|ext| ext == "meta"))
                .map(|entry| {
                    (
                        entry.file_name().to_owned(),
                        std::fs::read(entry.path()).unwrap(),
                    )
                })
                .collect::<Vec<_>>()
        };
        let original = manifests();
        assert_eq!(original.len(), 1);

        let second_ts = suite.tso();
        let second = run_async_test(suite.write_records(2, 2, 1));
        suite.run(|| Task::RegionCheckpointsOp(RegionCheckpointOperation::PrepareMinTsForResolve));
        assert!(suite.wait_with_timeout(
            move |ep| {
                ep.task_observer
                    .get_resolved_ts()
                    .is_some_and(|ts| ts > second_ts)
            },
            Duration::from_secs(10)
        ));

        // A retry refreshes the safe point without rewriting the manifest.
        set_global_checkpoint(&suite, task, first_ts);
        run_async_test(suite.force_flush_files_and_wait(task));
        assert_eq!(flush_safe_point(&suite, task), first_ts.prev());
        assert_eq!(manifests(), original);
        let published = suite.global_checkpoint();
        assert!(
            published >= first_ts.into_inner() && published < second_ts.into_inner(),
            "{}",
            published
        );
        suite.check_for_write_records(suite.flushed_files.path(), first.iter().map(Vec::as_slice));

        run_async_test(suite.force_flush_files_and_wait(task));
        assert!(suite.global_checkpoint() > second_ts.into_inner());
        suite.check_for_write_records(
            suite.flushed_files.path(),
            first.union(&second).map(Vec::as_slice),
        );
    }

    // Unload releases the waiter before an in-flight upload finishes. The
    // upload drops its handler after scheduling cleanup and completion.
    fn wait_for_old_flush(suite: &Suite, old: Weak<CollectorHandle>) {
        assert!(suite.wait_with_timeout(move |_| old.strong_count() == 0, Duration::from_secs(30)));
        suite.sync();
    }

    #[test]
    fn pause_before_upload_cancels_only_the_old_flush() {
        let task = "pause_before_upload";
        let mut suite = SuiteBuilder::new_named(task)
            .nodes(1)
            .cfg(|cfg| cfg.num_threads = 4)
            .build();
        suite.must_register_task(1, task);
        let records = run_async_test(suite.write_records(0, 1, 1));
        suite.resolve_regions();

        let timeout = Duration::from_secs(10);
        let (paused, release) = block_at("delay_on_flush");
        defer! { fail::remove("delay_on_flush") }
        let (upload, uploads) = std::sync::mpsc::channel();
        fail::cfg_callback("after_moving_to_flushing_files", move || {
            upload.send(()).unwrap()
        })
        .unwrap();
        defer! { fail::remove("after_moving_to_flushing_files") }
        let old = Arc::downgrade(&task_handler(&suite, task));
        suite.force_flush_files(task);
        paused.recv_timeout(timeout).unwrap();

        // Release the old batch only after a same-name registration exists.
        let cli = suite.get_meta_cli();
        run_async_test(cli.pause(task)).unwrap();
        assert!(suite.wait_with_router_timeout(move |r| !r.has_task(task), timeout));
        run_async_test(cli.resume(task)).unwrap();
        assert!(suite.wait_with_router_timeout(move |r| r.has_task(task), timeout));
        fail::remove("delay_on_flush");
        release.send(()).unwrap();
        wait_for_old_flush(&suite, old);
        assert!(uploads.try_recv().is_err());

        suite.resolve_regions();
        run_async_test(suite.force_flush_files_and_wait(task));
        uploads.try_recv().unwrap();
        suite.check_for_write_records(
            suite.flushed_files.path(),
            records.iter().map(Vec::as_slice),
        );
    }

    #[test]
    fn unregister_during_flush_cleans_flush_safe_point() {
        let mut suite = SuiteBuilder::new_named("unregister_during_flush")
            .nodes(1)
            .build();
        let task = "unregister_during_flush";
        let service_id = format!("{}-{}-{}", BACKUP_STREAM_THREAD, task, 1);
        let (paused_tx, paused_rx) = sync_channel(0);
        let (resume_tx, resume_rx) = sync_channel(0);
        let resume_rx = Mutex::new(resume_rx);

        fail::cfg_callback("before_update_flush_safe_point", move || {
            paused_tx.send(()).unwrap();
            resume_rx.lock().unwrap().recv().unwrap();
        })
        .unwrap();
        defer! {
            fail::remove("before_update_flush_safe_point")
        }

        suite.must_register_task(1, task);
        suite.sync();
        run_async_test(suite.write_records(0, 1, 1));

        let old = Arc::downgrade(&task_handler(&suite, task));
        suite.resolve_regions();
        suite.force_flush_files(task);
        paused_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("flush should reach the safe point update");

        run_async_test(suite.meta_store.delete(Keys::Key(MetaKey::task_of(task)))).unwrap();
        suite.wait_with_router(|router| !router.has_task(task));

        resume_tx.send(()).unwrap();
        wait_for_old_flush(&suite, old);

        let safepoints = suite.cluster.pd_client.gc_safepoints.rl();
        assert!(
            !safepoints
                .iter()
                .any(|sp| sp.service == service_id && sp.safepoint.into_inner() > 0),
            "{:?}",
            safepoints
        );
    }

    #[test]
    fn cleanup_flush_safe_point_keeps_same_name_registered_task() {
        let mut suite = SuiteBuilder::new_named("cleanup_same_name_task")
            .nodes(1)
            .build();
        let task = "cleanup_same_name_task";
        let service_id = format!("{}-{}-{}", BACKUP_STREAM_THREAD, task, 1);
        let (update_paused_tx, update_paused_rx) = sync_channel(0);
        let (update_resume_tx, update_resume_rx) = sync_channel(0);
        let update_resume_rx = Mutex::new(update_resume_rx);
        let (cleanup_paused_tx, cleanup_paused_rx) = sync_channel(0);
        let (cleanup_resume_tx, cleanup_resume_rx) = sync_channel(0);
        let cleanup_resume_rx = Mutex::new(cleanup_resume_rx);

        fail::cfg_callback("before_update_flush_safe_point", move || {
            update_paused_tx.send(()).unwrap();
            update_resume_rx.lock().unwrap().recv().unwrap();
        })
        .unwrap();
        defer! {
            fail::remove("before_update_flush_safe_point")
        }
        fail::cfg_callback("before_schedule_cleanup_flush_safe_point", move || {
            cleanup_paused_tx.send(()).unwrap();
            cleanup_resume_rx.lock().unwrap().recv().unwrap();
        })
        .unwrap();
        defer! {
            fail::remove("before_schedule_cleanup_flush_safe_point")
        }

        suite.must_register_task(1, task);
        suite.sync();
        run_async_test(suite.write_records(0, 1, 1));

        let old = Arc::downgrade(&task_handler(&suite, task));
        suite.resolve_regions();
        suite.force_flush_files(task);
        update_paused_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("flush should reach the safe point update");

        run_async_test(suite.meta_store.delete(Keys::Key(MetaKey::task_of(task)))).unwrap();
        suite.wait_with_router(|router| !router.has_task(task));

        update_resume_tx.send(()).unwrap();
        cleanup_paused_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("flush should try to schedule safe point cleanup");

        suite.must_register_task(1, task);
        let checkpoint_before_completion = suite.global_checkpoint();
        cleanup_resume_tx.send(()).unwrap();
        wait_for_old_flush(&suite, old);

        // The old flush must not publish its checkpoints for the replacement task.
        assert_eq!(suite.global_checkpoint(), checkpoint_before_completion);
        let safepoints = suite.cluster.pd_client.gc_safepoints.rl();
        assert!(
            safepoints
                .iter()
                .any(|sp| sp.service == service_id && !sp.ttl.is_zero()),
            "{:?}",
            safepoints
        );
    }
}
