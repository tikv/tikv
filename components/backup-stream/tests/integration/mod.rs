// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.

#![feature(custom_test_frameworks)]
#![test_runner(test_util::run_tests)]

#[path = "../suite.rs"]
mod suite;

mod all {
    use std::{
        os::unix::ffi::OsStrExt,
        time::{Duration, Instant},
    };

    use backup_stream::{
        GetCheckpointResult, RegionCheckpointOperation, RegionSet, Task, router::TaskSelector,
        utils,
    };
    use futures::{Stream, StreamExt};
    use kvproto::metapb::RegionEpoch;
    use pd_client::PdClient;
    use test_raftstore::IsolationFilterFactory;
    use tikv::config::BackupStreamConfig;
    use tikv_util::defer;
    use tokio::time::timeout;
    use txn_types::{Key, TimeStamp};
    use walkdir::WalkDir;

    use super::suite::{
        SuiteBuilder, make_record_key, make_split_key_at_record, mutation, run_async_test,
    };

    #[test]
    fn with_split() {
        let mut suite = SuiteBuilder::new_named("with_split").build();
        let (round1, round2) = run_async_test(async {
            let round1 = suite.write_records(0, 128, 1).await;
            suite.must_split(&make_split_key_at_record(1, 42));
            suite.must_register_task(1, "test_with_split");
            let round2 = suite.write_records(256, 128, 1).await;
            (round1, round2)
        });
        suite.resolve_regions();
        suite.force_flush_files("test_with_split");
        suite.wait_for_flush();
        suite.check_for_write_records(
            suite.flushed_files.path(),
            round1.union(&round2).map(Vec::as_slice),
        );
        suite.cluster.shutdown();
    }

    #[test]
    fn region_boundaries() {
        let mut suite = SuiteBuilder::new_named("region_boundaries")
            .nodes(1)
            .build();
        let round = run_async_test(async {
            suite.must_split(&make_split_key_at_record(1, 42));
            suite.must_split(&make_split_key_at_record(1, 86));
            let round1 = suite.write_records(0, 128, 1).await;
            suite.must_register_task(1, "region_boundaries");
            round1
        });
        suite.resolve_regions();
        suite.force_flush_files("region_boundaries");
        suite.wait_for_flush();
        suite.check_for_write_records(suite.flushed_files.path(), round.iter().map(Vec::as_slice));

        let a_meta = WalkDir::new(suite.flushed_files.path().join("v1/backupmeta"))
            .contents_first(true)
            .into_iter()
            .find(|v| {
                v.as_ref()
                    .is_ok_and(|v| v.file_name().as_bytes().ends_with(b".meta"))
            })
            .unwrap()
            .unwrap();
        let mut a_meta_content = protobuf::parse_from_bytes::<kvproto::brpb::Metadata>(
            &std::fs::read(a_meta.path()).unwrap(),
        )
        .unwrap();
        let dfs = a_meta_content.mut_file_groups()[0].mut_data_files_info();
        // Two regions, two CFs.
        assert_eq!(dfs.len(), 6);
        dfs.sort_by(|x1, x2| x1.start_key.cmp(&x2.start_key));
        let hnd_key = |hnd| make_split_key_at_record(1, hnd);
        let epoch = |ver, conf_ver| {
            let mut e = RegionEpoch::new();
            e.set_version(ver);
            e.set_conf_ver(conf_ver);
            e
        };
        assert!(dfs[0].region_start_key.is_empty());
        assert_eq!(dfs[0].region_end_key, hnd_key(42));
        assert_eq!(dfs[0].region_epoch.len(), 1, "{:?}", dfs[0]);
        assert_eq!(dfs[0].region_epoch[0], epoch(2, 1), "{:?}", dfs[0]);

        assert_eq!(dfs[2].region_start_key, hnd_key(42));
        assert_eq!(dfs[2].region_end_key, hnd_key(86));
        assert_eq!(dfs[2].region_epoch.len(), 1, "{:?}", dfs[2]);
        assert_eq!(dfs[2].region_epoch[0], epoch(3, 1), "{:?}", dfs[2]);

        assert_eq!(dfs[4].region_start_key, hnd_key(86));
        assert!(dfs[4].region_end_key.is_empty());
        assert_eq!(dfs[4].region_epoch.len(), 1, "{:?}", dfs[4]);
        assert_eq!(dfs[4].region_epoch[0], epoch(3, 1), "{:?}", dfs[4]);

        suite.cluster.shutdown();
    }

    /// This test tests whether we can handle some weird transactions and their
    /// race with initial scanning.
    /// Generally, those transactions:
    /// - Has N mutations, which's values are all short enough to be inlined in
    ///   the `Write` CF. (N > 1024)
    /// - Commit the mutation set M first. (for all m in M: Nth-Of-Key(m) >
    ///   1024)
    /// ```text
    /// |--...-----^------*---*-*--*-*-*-> (The line is the Key Space - from "" to inf)
    ///            +The 1024th key  (* = committed mutation)
    /// ```
    /// - Before committing remaining mutations, PiTR triggered initial
    ///   scanning.
    /// - The remaining mutations are committed before the instant when initial
    ///   scanning get the snapshot.
    #[test]
    fn with_split_txn() {
        let mut suite = SuiteBuilder::new_named("split_txn").build();
        let (commit_ts, start_ts, keys) = run_async_test(async {
            let start_ts = suite.cluster.pd_client.get_tso().await.unwrap();
            let keys = (1..1960).map(|i| make_record_key(1, i)).collect::<Vec<_>>();
            suite.must_kv_prewrite(
                1,
                keys.clone()
                    .into_iter()
                    .map(|k| mutation(k, b"hello, world".to_vec()))
                    .collect(),
                make_record_key(1, 1913),
                start_ts,
            );
            let commit_ts = suite.cluster.pd_client.get_tso().await.unwrap();
            (commit_ts, start_ts, keys)
        });
        suite.commit_keys(keys[1913..].to_vec(), start_ts, commit_ts);
        suite.must_register_task(1, "test_split_txn");
        suite.commit_keys(keys[..1913].to_vec(), start_ts, commit_ts);
        suite.resolve_regions();
        suite.force_flush_files("test_split_txn");
        suite.wait_for_flush();
        let keys_encoded = keys
            .iter()
            .map(|v| {
                Key::from_raw(v.as_slice())
                    .append_ts(commit_ts)
                    .into_encoded()
            })
            .collect::<Vec<_>>();
        suite.check_for_write_records(
            suite.flushed_files.path(),
            keys_encoded.iter().map(Vec::as_slice),
        );
        suite.cluster.shutdown();
    }

    #[test]
    /// This case tests whether the backup can continue when the leader failes.
    fn leader_down() {
        let mut suite = SuiteBuilder::new_named("leader_down").build();
        suite.must_register_task(1, "test_leader_down");
        suite.sync();
        let round1 = run_async_test(suite.write_records(0, 128, 1));
        let leader = suite.cluster.leader_of_region(1).unwrap().get_store_id();
        suite.cluster.stop_node(leader);
        let round2 = run_async_test(suite.write_records(256, 128, 1));
        suite.resolve_regions();
        suite.force_flush_files("test_leader_down");
        suite.wait_for_flush();
        suite.check_for_write_records(
            suite.flushed_files.path(),
            round1.union(&round2).map(Vec::as_slice),
        );
        suite.cluster.shutdown();
    }

    #[test]
    /// This case tests whether the checkpoint ts (next backup ts) can be
    /// advanced correctly when async commit is enabled.
    fn async_commit() {
        let mut suite = SuiteBuilder::new_named("async_commit").nodes(3).build();
        run_async_test(async {
            suite.must_register_task(1, "test_async_commit");
            suite.sync();
            suite.write_records(0, 128, 1).await;
            let ts = suite.just_async_commit_prewrite(256, 1);
            suite.write_records(258, 128, 1).await;
            suite.resolve_regions();
            suite.force_flush_files_and_wait("test_async_commit").await;
            assert_eq!(suite.global_checkpoint(), 256);
            suite.just_commit_a_key(make_record_key(1, 256), TimeStamp::new(256), ts);
            suite.resolve_regions();
            suite.force_flush_files_and_wait("test_async_commit").await;
            let cp = suite.global_checkpoint();
            assert!(cp > 256, "it is {:?}", cp);
        });
        suite.cluster.shutdown();
    }

    #[test]
    fn reusing_task_name_with_earlier_start_ts() {
        use backup_stream::metadata::{
            keys::MetaKey,
            store::{Keys, MetaStore},
        };

        use super::suite::make_table_key;

        let mut suite = SuiteBuilder::new_named("reused_task").nodes(1).build();
        let records = run_async_test(suite.write_records(0, 8, 1));
        let name = "reused_task";
        // Populate the first registration's checkpoint cache after these commits.
        let mut late = suite.simple_task(name);
        late.info.set_start_ts(suite.tso().into_inner());
        run_async_test(
            suite.get_meta_cli().insert_task_with_range(
                &late,
                &[(&make_table_key(1, b""), &make_table_key(2, b""))],
            ),
        )
        .unwrap();
        suite.wait_with_router(move |r| r.has_task(name));
        suite.resolve_regions();
        run_async_test(suite.force_flush_files_and_wait(name));
        run_async_test(suite.meta_store.delete(Keys::Key(MetaKey::task_of(name)))).unwrap();
        suite.wait_with_router(move |r| !r.has_task(name));

        // The replacement starts at zero, within the old cache lease.
        suite.must_register_task(1, name);
        suite.resolve_regions();
        run_async_test(suite.force_flush_files_and_wait(name));
        suite.check_for_write_records(
            suite.flushed_files.path(),
            records.iter().map(Vec::as_slice),
        );
    }

    #[test]
    fn checkpoint_and_subscription_lifetime() {
        use kvproto::logbackuppb::{
            GetLastFlushTsOfRegionRequest, RegionIdentity, SubscribeFlushEventResponse,
        };

        fn next_event(
            stream: &mut grpcio::ClientSStreamReceiver<SubscribeFlushEventResponse>,
        ) -> Option<grpcio::Result<SubscribeFlushEventResponse>> {
            run_async_test(async {
                timeout(Duration::from_secs(10), stream.next())
                    .await
                    .unwrap()
            })
        }

        let task = "checkpoint_lifetime";
        let mut suite = SuiteBuilder::new_named(task)
            .nodes(1)
            .cfg(|cfg| cfg.min_ts_interval = tikv_util::config::ReadableDuration::days(1))
            .build();
        let mut client = None;
        suite.for_each_log_backup_cli(|_, c| client = Some(c.clone()));
        let client = client.unwrap();
        let subscribe = || client.subscribe_flush_event(&Default::default()).unwrap();
        let check_unavailable = || {
            assert!(matches!(next_event(&mut subscribe()),
                Some(Err(grpcio::Error::RpcFailure(status))) if status.code() == grpcio::RpcStatusCode::UNAVAILABLE
            ));
        };
        check_unavailable();
        suite.must_register_task(1, task);
        let mut stream = subscribe();
        let records = run_async_test(suite.write_records(0, 1, 1));
        suite.sync();
        // A flush before the first resolve persists Data without making up progress.
        run_async_test(suite.force_flush_files_and_wait(task));
        suite.check_for_write_records(
            suite.flushed_files.path(),
            records.iter().map(Vec::as_slice),
        );
        assert_eq!(suite.global_checkpoint(), 0);

        let region = suite.cluster.get_region(&make_record_key(1, 0));
        let mut id = RegionIdentity::new();
        id.set_id(region.id);
        id.set_epoch_version(region.get_region_epoch().version);
        let mut req = GetLastFlushTsOfRegionRequest::new();
        req.set_regions(vec![id].into());
        let query = || {
            let mut checkpoint = None;
            suite.for_each_log_backup_cli(|_, client| {
                let response = client.get_last_flush_ts_of_region(&req).unwrap();
                assert_eq!(response.checkpoints.len(), 1);
                let cp = &response.checkpoints[0];
                if !cp.has_err() {
                    checkpoint = Some(cp.checkpoint);
                }
            });
            checkpoint
        };
        suite.resolve_regions();
        run_async_test(suite.force_flush_files_and_wait(task));
        let first = next_event(&mut stream).unwrap().unwrap().events[0].checkpoint;
        assert!(first > 0);
        assert_eq!(query(), Some(first));
        let cli = suite.get_meta_cli();
        run_async_test(cli.pause(task)).unwrap();
        suite.wait_with_router(move |r| !r.has_task(task));
        assert_eq!(query(), None);
        assert!(matches!(next_event(&mut stream), None | Some(Err(_))));
        check_unavailable();
        run_async_test(cli.resume(task)).unwrap();
        suite.wait_with_router(move |r| r.has_task(task));
        assert_eq!(query(), None);

        suite.resolve_regions();
        // Replacing the collector keeps the store's flush timestamp sequence.
        suite.cluster.pd_client.trigger_tso_failure();
        run_async_test(suite.force_flush_files_and_wait(task));
        // A new subscription receives the new Collector's snapshot, even
        // without a subsequent flush.
        let mut resumed = subscribe();
        let second = next_event(&mut resumed).unwrap().unwrap().events[0].checkpoint;
        assert!(second > first);
        assert_eq!(query(), Some(second));
        let paths = collect_meta_filenames(suite.flushed_files.path());
        let timestamps: Vec<_> = paths
            .iter()
            .map(|s| utils::parse_backupmeta_filename(s).unwrap().flush_ts)
            .collect();
        assert_eq!(timestamps.len(), 3);
        assert_eq!(timestamps[1] + 1, timestamps[2]);
    }

    #[test]
    fn region_checkpoint_info() {
        let mut suite = SuiteBuilder::new_named("checkpoint_info").nodes(1).build();
        suite.must_register_task(1, "checkpoint_info");
        suite.must_split(&make_split_key_at_record(1, 42));
        run_async_test(suite.write_records(0, 128, 1));
        suite.resolve_regions();
        suite.force_flush_files("checkpoint_info");
        suite.wait_for_flush();
        std::thread::sleep(Duration::from_secs(1));
        let (tx, rx) = std::sync::mpsc::channel();
        suite.run(|| {
            let tx = tx.clone();
            Task::RegionCheckpointsOp(RegionCheckpointOperation::Get(
                RegionSet::Universal,
                Box::new(move |rs| {
                    tx.send(rs).unwrap();
                }),
            ))
        });
        let checkpoints = rx.recv().unwrap();
        assert!(!checkpoints.is_empty(), "{:?}", checkpoints);
        assert!(
            checkpoints
                .iter()
                .all(|cp| matches!(cp, GetCheckpointResult::Ok { checkpoint, .. } if checkpoint.into_inner() > 256)),
            "{:?}",
            checkpoints
        );
    }

    #[test]
    fn upload_checkpoint_exits_in_time() {
        defer! {{
            std::env::remove_var("LOG_BACKUP_UGC_SLEEP_AND_RETURN");
        }}
        let suite = SuiteBuilder::new_named("upload_checkpoint_exits_in_time")
            .nodes(1)
            .build();
        suite.must_register_task(1, "greenwoods");
        std::env::set_var("LOG_BACKUP_UGC_SLEEP_AND_RETURN", "meow");
        assert!(suite.wait_with_timeout(
            |ep| ep.task_observer.has_checkpoint_upload(),
            Duration::from_secs(10),
        ));
        // The fixture delays the upload by 100s. Queries must still complete.
        let start = Instant::now();
        let _ = suite.global_checkpoint();
        assert!(start.elapsed() < Duration::from_secs(2));
    }

    /// This test case tests whether we correctly handle the pessimistic locks.
    #[test]
    fn pessimistic_lock() {
        let mut suite = SuiteBuilder::new_named("pessimistic_lock").nodes(3).build();
        suite.must_kv_pessimistic_lock(
            1,
            vec![make_record_key(1, 42)],
            suite.tso(),
            make_record_key(1, 42),
        );
        suite.must_register_task(1, "pessimistic_lock");
        suite.must_kv_pessimistic_lock(
            1,
            vec![make_record_key(1, 43)],
            suite.tso(),
            make_record_key(1, 43),
        );
        let expected_tso = suite.tso().into_inner();
        suite.resolve_regions();
        suite.force_flush_files("pessimistic_lock");
        suite.wait_for_flush();
        std::thread::sleep(Duration::from_secs(1));
        run_async_test(suite.advance_global_checkpoint("pessimistic_lock")).unwrap();
        let checkpoint = run_async_test(
            suite
                .get_meta_cli()
                .global_progress_of_task("pessimistic_lock"),
        )
        .unwrap();
        // The checkpoint should be advanced: because PiTR is "Read" operation,
        // which shouldn't be blocked by pessimistic locks.
        assert!(
            checkpoint > expected_tso,
            "expected = {}; checkpoint = {}",
            expected_tso,
            checkpoint
        );
    }

    async fn collect_all_current<T>(
        mut s: impl Stream<Item = T> + Unpin,
        max_gap: Duration,
    ) -> Vec<T> {
        let mut r = vec![];
        while let Ok(Some(x)) = timeout(max_gap, s.next()).await {
            r.push(x);
        }
        r
    }

    async fn collect_current<T>(mut s: impl Stream<Item = T> + Unpin, goal: usize) -> Vec<T> {
        let mut r = vec![];
        while let Ok(Some(x)) = timeout(Duration::from_secs(10), s.next()).await {
            r.push(x);
            if r.len() >= goal {
                return r;
            }
        }
        r
    }

    #[test]
    fn subscribe_flushing() {
        let mut suite = SuiteBuilder::new_named("sub_flush").build();
        for i in 1..10 {
            let split_key = make_split_key_at_record(1, i * 20);
            suite.must_split(&split_key);
            suite.must_shuffle_leader(suite.cluster.get_region_id(&split_key));
        }

        let round1 = run_async_test(suite.write_records(0, 128, 1));
        suite.must_register_task(1, "sub_flush");
        let stream = suite.flush_stream(true);
        let round2 = run_async_test(suite.write_records(256, 128, 1));
        suite.sync();
        suite.resolve_regions();
        suite.force_flush_files("sub_flush");

        let mut items = run_async_test(async {
            collect_current(
                stream.flat_map(|(_, r)| futures::stream::iter(r.events.into_iter())),
                10,
            )
            .await
        });

        items.sort_by(|x, y| x.start_key.cmp(&y.start_key));

        println!("{:?}", items);
        assert_eq!(items.len(), 10);

        assert_eq!(items.first().unwrap().start_key, Vec::<u8>::default());
        for w in items.windows(2) {
            let a = &w[0];
            let b = &w[1];
            assert!(a.checkpoint > 512);
            assert!(b.checkpoint > 512);
            assert_eq!(a.end_key, b.start_key);
        }
        assert_eq!(items.last().unwrap().end_key, Vec::<u8>::default());

        suite.check_for_write_records(
            suite.flushed_files.path(),
            round1.union(&round2).map(|x| x.as_slice()),
        );
    }

    #[test]
    fn resolved_follower() {
        let mut suite = SuiteBuilder::new_named("r").build();
        let round1 = run_async_test(suite.write_records(0, 128, 1));
        suite.must_register_task(1, "r");
        suite.run(|| Task::RegionCheckpointsOp(RegionCheckpointOperation::PrepareMinTsForResolve));
        suite.sync();
        std::thread::sleep(Duration::from_secs(1));

        let leader = suite.cluster.leader_of_region(1).unwrap();
        suite.must_shuffle_leader(1);
        let round2 = run_async_test(suite.write_records(256, 128, 1));
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);
        suite
            .endpoints
            .get(&leader.store_id)
            .unwrap()
            .scheduler()
            .schedule(Task::ForceFlush(TaskSelector::All, tx))
            .unwrap();
        while rx.blocking_recv().is_some() {}

        suite.check_for_write_records(
            suite.flushed_files.path(),
            round1.iter().map(|x| x.as_slice()),
        );
        assert!(suite.global_checkpoint() > 256);
        suite.resolve_regions();
        run_async_test(suite.force_flush_files_and_wait("r"));
        assert!(suite.global_checkpoint() > 512);
        suite.check_for_write_records(
            suite.flushed_files.path(),
            round1.union(&round2).map(|x| x.as_slice()),
        );
    }

    #[test]
    fn network_partition() {
        let mut suite = SuiteBuilder::new_named("network_partition")
            .nodes(3)
            .build();
        suite.must_register_task(1, "network_partition");
        let stream = suite.flush_stream(true);
        let leader = suite.cluster.leader_of_region(1).unwrap();
        let round1 = run_async_test(suite.write_records(0, 64, 1));

        suite
            .cluster
            .add_send_filter(IsolationFilterFactory::new(leader.store_id));
        suite.cluster.reset_leader_of_region(1);
        suite
            .cluster
            .must_wait_for_leader_expire(leader.store_id, 1);
        let leader2 = suite.cluster.leader_of_region(1).unwrap();
        assert_ne!(leader.store_id, leader2.store_id, "leader not switched.");
        let ts = suite.tso();
        suite.must_kv_prewrite(
            1,
            vec![mutation(make_record_key(1, 778), b"generator".to_vec())],
            make_record_key(1, 778),
            ts,
        );
        suite.sync();
        suite.resolve_regions();
        suite.force_flush_files("network_partition");
        suite.wait_for_flush();

        let cps = run_async_test(collect_all_current(stream, Duration::from_secs(2)));
        assert!(
            cps.iter()
                .flat_map(|(_s, cp)| cp.events.iter().map(|resp| resp.checkpoint))
                .all(|cp| cp <= ts.into_inner()),
            "ts={} cps={:?}",
            ts,
            cps
        );
        suite.check_for_write_records(
            suite.flushed_files.path(),
            round1.iter().map(|k| k.as_slice()),
        )
    }

    #[test]
    fn update_config() {
        let suite = SuiteBuilder::new_named("update_config").nodes(1).build();
        let mut basic_config = BackupStreamConfig::default();
        basic_config.initial_scan_concurrency = 4;
        suite.run(|| Task::ChangeConfig(basic_config.clone()));
        // Shrinking runs on the runtime and can finish after Endpoint has
        // processed its next message.
        assert!(suite.wait_with_timeout(
            |e| e.initial_scan_semaphore.available_permits() == 4,
            Duration::from_secs(10),
        ));

        basic_config.initial_scan_concurrency = 16;
        suite.run(|| Task::ChangeConfig(basic_config.clone()));
        suite.wait_with(|e| {
            assert_eq!(e.initial_scan_semaphore.available_permits(), 16,);
            true
        });
    }

    #[test]
    fn flush_on_size_after_config_change() {
        let task = "flush_on_size";
        let mut suite = SuiteBuilder::new_named(task).nodes(1).build();
        suite.must_register_task(1, task);
        suite.run(|| {
            Task::ChangeConfig(BackupStreamConfig {
                file_size_limit: tikv_util::config::ReadableSize(1),
                max_flush_interval: tikv_util::config::ReadableDuration::days(1),
                ..Default::default()
            })
        });
        // A short value is entirely in the commit, so one Data triggers the flush.
        let records = run_async_test(suite.write_records(0, 1, 1));
        let path = suite.flushed_files.path().to_owned();
        assert!(suite.wait_with_timeout(
            move |_| !collect_meta_filenames(&path).is_empty(),
            Duration::from_secs(10),
        ));
        suite.wait_for_flush();
        suite.check_for_write_records(
            suite.flushed_files.path(),
            records.iter().map(Vec::as_slice),
        );
    }

    #[test]
    fn force_flush() {
        let mut suite = SuiteBuilder::new_named("force_flush")
            .nodes(1)
            .cfg(|c| c.min_ts_interval = tikv_util::config::ReadableDuration::days(1))
            .build();
        suite.must_register_task(1, "force_flush");
        let recs = run_async_test(suite.write_records(0, 128, 1));
        let mut strm = suite.flush_stream(true);
        suite.resolve_regions();
        let tso = suite.tso();

        suite.for_each_log_backup_cli(|_id, c| {
            let res = c.flush_now(Default::default()).unwrap();
            assert_eq!(res.results.len(), 1);
            assert!(res.results[0].error_message.is_empty(), "{:?}", res);
            assert!(res.results[0].success, "{:?}", res);
        });

        let Some((_, resp)) = run_async_test(strm.next()) else {
            panic!("subscribe stream close early")
        };
        assert_eq!(resp.events.len(), 1, "{:?}", resp.events);
        assert!(
            resp.events[0].checkpoint > 0 && resp.events[0].checkpoint < tso.into_inner(),
            "{:?}, {}",
            resp.events[0],
            tso
        );

        suite.check_for_write_records(
            suite.flushed_files.path(),
            recs.iter().map(|v| v.as_slice()),
        )
    }

    /// Verify the expected behavior:
    /// 1) The flush fails when no success TSO allocation.
    /// 2) After that, flush should always succeed, regardless of whether PD TSO
    ///    allocation succeeds.
    #[test]
    fn monotonic_flush_ts_across_pd_failure() {
        let mut suite = SuiteBuilder::new_named("monotonic_flush_ts")
            .cfg(|c| c.min_ts_interval = tikv_util::config::ReadableDuration::days(1))
            .nodes(1)
            .build();
        suite.must_register_task(1, "monotonic_flush_ts");
        suite.sync();

        // Round 1: force the flush w/o any PD TSO allocation to fail.
        let round1 = run_async_test(suite.write_records(0, 8, 1));
        suite.sync();
        for _ in 0..3 {
            suite.cluster.pd_client.trigger_tso_failure();
            suite.for_each_log_backup_cli(|_id, c| {
                let res = c.flush_now(Default::default()).unwrap();
                assert_eq!(res.results.len(), 1, "{:?}", res.results);
                assert!(!res.results[0].success, "{:?}", res);
                assert!(
                    res.results[0]
                        .error_message
                        .contains("failed to get TSO for flushing task"),
                    "{:?}",
                    res,
                );
            });
            suite.wait_for_flush();
            let meta_names_after_r1 = collect_meta_filenames(suite.flushed_files.path());
            assert!(
                meta_names_after_r1.is_empty(),
                "the first failed flush should not generate any meta files"
            );
        }

        // Round 2: flush succeeds when PD TSO allocation succeeds.
        let round2 = run_async_test(suite.write_records(64, 8, 1));
        suite.sync();
        suite.for_each_log_backup_cli(|_id, c| {
            let res = c.flush_now(Default::default()).unwrap();
            assert_eq!(res.results.len(), 1, "{:?}", res.results);
            assert!(res.results[0].success, "{:?}", res);
            assert!(res.results[0].error_message.is_empty(), "{:?}", res);
        });
        suite.wait_for_flush();
        let meta_names_after_r2 = collect_meta_filenames(suite.flushed_files.path());
        assert!(
            !meta_names_after_r2.is_empty(),
            "a successful flush should produce metadata files"
        );

        // Round 3: flush still succeeds even if PD TSO allocation fails again.
        let round3 = run_async_test(suite.write_records(128, 8, 1));
        suite.sync();
        suite.cluster.pd_client.trigger_tso_failure();
        suite.for_each_log_backup_cli(|_id, c| {
            let res = c.flush_now(Default::default()).unwrap();
            assert_eq!(res.results.len(), 1, "{:?}", res.results);
            assert!(res.results[0].success, "{:?}", res);
            assert!(res.results[0].error_message.is_empty(), "{:?}", res);
        });
        suite.wait_for_flush();

        let meta_names_after_r3 = collect_meta_filenames(suite.flushed_files.path());
        assert!(
            meta_names_after_r3.len() > meta_names_after_r2.len(),
            "a successful flush after repeated TSO failures should produce more meta files"
        );

        // Verify flush_ts monotonicity across all meta files.
        let flush_tss: Vec<u64> = meta_names_after_r3
            .iter()
            .map(|name| {
                utils::parse_backupmeta_filename(name)
                    .unwrap_or_else(|err| panic!("invalid backup meta file name {name}: {err}"))
                    .flush_ts
            })
            .collect();
        assert_eq!(flush_tss.len(), 2, "{:?}", flush_tss);
        assert_eq!(flush_tss[0] + 1, flush_tss[1]);

        // Verify all data from both rounds is present.
        suite.check_for_write_records(
            suite.flushed_files.path(),
            round1
                .union(&round2)
                .chain(round3.iter())
                .map(Vec::as_slice),
        );
    }

    #[test]
    fn flush_status_is_cleared_when_tso_allocation_fails() {
        let mut suite = SuiteBuilder::new_named("flush_status_tso_failure")
            // Keep periodic resolves from consuming the one-shot failure.
            .cfg(|cfg| cfg.min_ts_interval = tikv_util::config::ReadableDuration::minutes(5))
            .nodes(1)
            .build();
        suite.must_register_task(1, "flush_status_tso_failure");
        suite.sync();
        let records = run_async_test(suite.write_records(0, 8, 1));
        let meta_names_before = collect_meta_filenames(suite.flushed_files.path());

        suite.cluster.pd_client.trigger_tso_failure();
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);
        suite.run(|| Task::ForceFlush(TaskSelector::All, tx.clone()));
        drop(tx);
        let result = run_async_test(async {
            timeout(Duration::from_secs(10), rx.recv())
                .await
                .unwrap()
                .unwrap()
        });
        assert!(
            result
                .error
                .unwrap()
                .to_string()
                .contains("failed to get TSO")
        );
        suite.wait_for_flush();

        let meta_names_after_failed_flush = collect_meta_filenames(suite.flushed_files.path());
        assert_eq!(
            meta_names_before.len(),
            meta_names_after_failed_flush.len(),
            "flush should be skipped when TSO allocation fails",
        );

        suite.force_flush_files("flush_status_tso_failure");
        suite.wait_for_flush();
        let meta_names_after_recovery = collect_meta_filenames(suite.flushed_files.path());
        assert!(
            meta_names_after_recovery.len() > meta_names_after_failed_flush.len(),
            "flush should recover after PD TSO failure is gone",
        );
        suite.check_for_write_records(
            suite.flushed_files.path(),
            records.iter().map(Vec::as_slice),
        );
    }

    /// Collect `.meta` file *stems* (without directory or extension) under the
    /// `v1/backupmeta/` directory of the given root path, sorted
    /// lexicographically.
    fn collect_meta_filenames(root: &std::path::Path) -> Vec<String> {
        let meta_dir = root.join("v1/backupmeta");
        let mut names: Vec<String> = WalkDir::new(&meta_dir)
            .into_iter()
            .filter_map(|e| e.ok())
            .filter(|e| e.file_name().to_str().is_some_and(|n| n.ends_with(".meta")))
            .map(|e| {
                e.file_name()
                    .to_str()
                    .unwrap()
                    .trim_end_matches(".meta")
                    .to_owned()
            })
            .collect();
        names.sort();
        names
    }
}
