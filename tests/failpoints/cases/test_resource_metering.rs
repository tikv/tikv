// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Failpoint regression test for TopSQL per-poll Coprocessor tag isolation.

use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use concurrency_manager::ConcurrencyManager;
use crossbeam::channel::{Receiver, Sender, unbounded};
use engine_traits::{CF_DEFAULT, CF_LOCK, CF_WRITE, MiscExt};
use futures::executor::block_on;
use kvproto::{kvrpcpb::Context, resource_usage_agent::ResourceUsageRecord};
use protobuf::Message;
use resource_metering::{
    Config, DataSink, IoCollectionConfigSnapshot, RecorderConfigChangeNotifier,
    ReporterConfigChangeNotifier, ResourceTagFactory, init_recorder, init_reporter,
    io_collection_config,
};
use test_coprocessor::{DagSelect, ProductTable, Store, handle_request};
use tidb_query_datatype::codec::Datum;
use tikv::{
    config::{CoprReadPoolConfig, DbConfig},
    coprocessor::{Endpoint, readpool_impl},
    read_pool::ReadPool,
    server::Config as ServerConfig,
    storage::{
        RocksEngine, TestEngineBuilder, TestStorageBuilderApiV1, lock_manager::MockLockManager,
    },
};
use tikv_util::{
    config::ReadableDuration, quota_limiter::QuotaLimiter, thread_group::GroupProperties,
};
use tipb::ResourceGroupTag;

const WAIT_TIMEOUT: Duration = Duration::from_secs(10);
const WARMUP_POLL_INTERVAL: Duration = Duration::from_millis(60);

fn run_isolated<F: FnOnce() + Send + 'static>(f: F) {
    let result = std::thread::spawn(move || {
        tikv_util::thread_group::set_properties(Some(GroupProperties::default()));
        f()
    })
    .join();
    if let Err(payload) = result {
        let msg = payload
            .downcast_ref::<&str>()
            .map(|s| (*s).to_string())
            .or_else(|| payload.downcast_ref::<String>().cloned())
            .unwrap_or_else(|| "isolated test thread panicked".to_string());
        panic!("{msg}");
    }
}

#[derive(Clone, Copy, Debug, Default)]
struct TagMetrics {
    read_keys: u64,
    rocksdb_block_read_count: u64,
}

impl TagMetrics {
    fn add_record(&mut self, record: &kvproto::resource_usage_agent::GroupTagRecord) {
        for item in record.get_items() {
            self.read_keys += u64::from(item.get_read_keys());
            self.rocksdb_block_read_count += item.get_rocksdb_block_read_count();
        }
    }
}

fn merge_batch(records: &[ResourceUsageRecord], acc: &mut HashMap<Vec<u8>, TagMetrics>) {
    for r in records {
        let record = r.get_record();
        acc.entry(record.get_resource_group_tag().to_vec())
            .or_default()
            .add_record(record);
    }
}

fn drain_into(rx: &Receiver<Vec<ResourceUsageRecord>>, acc: &mut HashMap<Vec<u8>, TagMetrics>) {
    while let Ok(records) = rx.try_recv() {
        merge_batch(&records, acc);
    }
}

fn wait_for_tag(
    rx: &Receiver<Vec<ResourceUsageRecord>>,
    acc: &mut HashMap<Vec<u8>, TagMetrics>,
    tag: &[u8],
    pred: impl Fn(&TagMetrics) -> bool,
) {
    drain_into(rx, acc);
    let deadline = Instant::now() + WAIT_TIMEOUT;
    while !acc.get(tag).is_some_and(&pred) {
        match rx.recv_deadline(deadline) {
            Ok(records) => merge_batch(&records, acc),
            Err(_) => panic!(
                "timed out waiting for tag {:?}; current metrics: {:?}",
                String::from_utf8_lossy(tag),
                acc.get(tag)
            ),
        }
    }
}

fn reported<'a>(acc: &'a HashMap<Vec<u8>, TagMetrics>, tag: &[u8]) -> &'a TagMetrics {
    acc.get(tag).unwrap_or_else(|| {
        panic!(
            "no record was reported for tag {:?}",
            String::from_utf8_lossy(tag)
        )
    })
}

struct ChannelSink(Sender<Vec<ResourceUsageRecord>>);

impl DataSink for ChannelSink {
    fn try_send(
        &mut self,
        records: Arc<Vec<ResourceUsageRecord>>,
    ) -> resource_metering::error::Result<()> {
        let _ = self.0.send((*records).clone());
        Ok(())
    }
}

struct MeteringHarness {
    cfg: Config,
    initial_switches: IoCollectionConfigSnapshot,
    recorder_notifier: RecorderConfigChangeNotifier,
    reporter_notifier: ReporterConfigChangeNotifier,
    factory: ResourceTagFactory,
    rx: Receiver<Vec<ResourceUsageRecord>>,
    _sink_guard: Box<dyn std::any::Any>,
    stop_workers: Option<Box<dyn FnOnce()>>,
}

impl MeteringHarness {
    fn new(cfg: Config) -> Self {
        let initial_switches = io_collection_config();
        let (recorder_notifier, collectors, factory, recorder) = init_recorder(
            cfg.precision.as_millis(),
            cfg.enable_network_io_collection,
            cfg.enable_detailed_io_collection,
        );
        let (reporter_notifier, sinks, reporter) = init_reporter(cfg.clone(), collectors);
        let (tx, rx) = unbounded();
        let sink_guard = sinks.register(Box::new(ChannelSink(tx)));
        Self {
            cfg,
            initial_switches,
            recorder_notifier,
            reporter_notifier,
            factory,
            rx,
            _sink_guard: Box::new(sink_guard),
            stop_workers: Some(Box::new(move || {
                reporter.stop_worker();
                recorder.stop_worker();
            })),
        }
    }

    fn tag_factory(&self) -> ResourceTagFactory {
        self.factory.clone()
    }
}

impl Drop for MeteringHarness {
    fn drop(&mut self) {
        let restore = Config {
            enable_network_io_collection: self.initial_switches.network_io_collection_enabled(),
            enable_detailed_io_collection: self.initial_switches.detailed_io_collection_enabled(),
            ..self.cfg.clone()
        };
        self.recorder_notifier.notify(restore.clone());
        self.reporter_notifier.notify(restore);
        let deadline = Instant::now() + Duration::from_secs(1);
        while io_collection_config() != self.initial_switches && Instant::now() < deadline {
            std::thread::yield_now();
        }
        if let Some(stop) = self.stop_workers.take() {
            stop();
        }
    }
}

fn make_sql_tag(id: &[u8]) -> Vec<u8> {
    let mut tag = ResourceGroupTag::default();
    tag.set_sql_digest(id.to_vec());
    tag.write_to_bytes().unwrap()
}

fn ctx_with_tag(tag: &[u8]) -> Context {
    let mut ctx = Context::default();
    ctx.set_resource_group_tag(tag.to_vec());
    ctx
}

fn disabled_cache_db_config() -> DbConfig {
    let mut db = DbConfig::default();
    macro_rules! disable_cf {
        ($cf:expr) => {
            $cf.disable_block_cache = true;
            $cf.cache_index_and_filter_blocks = false;
            $cf.pin_l0_filter_and_index_blocks = false;
        };
    }
    disable_cf!(db.writecf);
    disable_cf!(db.defaultcf);
    disable_cf!(db.lockcf);
    db
}

fn build_single_worker_endpoint(
    engine: RocksEngine,
    factory: ResourceTagFactory,
) -> Endpoint<RocksEngine> {
    let pool_cfg = CoprReadPoolConfig {
        high_concurrency: 1,
        normal_concurrency: 1,
        low_concurrency: 1,
        ..CoprReadPoolConfig::default_for_test()
    };
    let pool = ReadPool::from(readpool_impl::build_read_pool_for_test(&pool_cfg, engine));
    let mut server_cfg = ServerConfig::default();
    server_cfg.end_point_stream_batch_row_limit = 16;
    Endpoint::new(
        &server_cfg,
        pool.handle(),
        ConcurrencyManager::new_for_test(1.into()),
        factory,
        Arc::new(QuotaLimiter::default()),
        None,
    )
}

fn seed_product_rows(
    engine: RocksEngine,
    table: &ProductTable,
    ids: std::ops::RangeInclusive<i64>,
) {
    let seed_storage =
        TestStorageBuilderApiV1::from_engine_and_lock_mgr(engine, MockLockManager::new())
            .build()
            .unwrap();
    let mut store = Store::from_storage(seed_storage);
    store.begin();
    for id in ids {
        let name = format!("name:{:04}-{}", id, "x".repeat(48));
        store
            .insert_into(table)
            .set(&table["id"], Datum::I64(id))
            .set(&table["name"], Datum::Bytes(name.into_bytes()))
            .set(&table["count"], Datum::I64(id * 10))
            .execute();
    }
    store.commit();
}

#[test]
fn test_coprocessor_multi_poll_tag_isolation() {
    run_isolated(|| {
        let harness = MeteringHarness::new(Config {
            enable_network_io_collection: true,
            enable_detailed_io_collection: true,
            precision: ReadableDuration::millis(20),
            report_receiver_interval: ReadableDuration::millis(40),
            ..Default::default()
        });
        let engine = TestEngineBuilder::new()
            .build_with_cfg(&disabled_cache_db_config())
            .unwrap();
        let product = ProductTable::new();
        seed_product_rows(engine.clone(), &product, 1..=80);
        let db = engine.get_rocksdb();
        db.flush_cf(CF_WRITE, true).unwrap();
        db.flush_cf(CF_DEFAULT, true).unwrap();
        db.flush_cf(CF_LOCK, true).unwrap();

        let endpoint = build_single_worker_endpoint(engine, harness.tag_factory());
        let mut acc = HashMap::new();

        // Warm the single-worker Coprocessor pool until its registration lands.
        let deadline = Instant::now() + WAIT_TIMEOUT;
        let mut sent = Vec::new();
        let mut round = 0u32;
        loop {
            let tag = make_sql_tag(format!("fp-cop-warmup-{round}").as_bytes());
            let req = DagSelect::from(&product)
                .key_ranges(vec![product.get_record_range_one(1)])
                .build_with(ctx_with_tag(&tag), &[0]);
            let _ = handle_request(&endpoint, req);
            sent.push(tag);
            round += 1;
            drain_into(&harness.rx, &mut acc);
            if sent
                .iter()
                .any(|t| acc.get(t).is_some_and(|m| m.read_keys > 0))
            {
                break;
            }
            if let Ok(records) = harness
                .rx
                .recv_deadline(deadline.min(Instant::now() + WARMUP_POLL_INTERVAL))
            {
                merge_batch(&records, &mut acc);
                if sent
                    .iter()
                    .any(|t| acc.get(t).is_some_and(|m| m.read_keys > 0))
                {
                    break;
                }
            }
            assert!(
                Instant::now() < deadline,
                "coprocessor pool thread did not register within {WAIT_TIMEOUT:?}"
            );
        }

        // Force the first poll of Tag_A to exceed `MAX_TIME_SLICE` (1ms) so
        // `RescheduleChecker` yields after 32 keys and interleaves Tag_B.
        let (hit_tx, hit_rx) = futures::channel::oneshot::channel::<()>();
        let hit_tx = Mutex::new(Some(hit_tx));
        let paused = Arc::new(AtomicBool::new(false));
        let paused_clone = Arc::clone(&paused);
        fail::cfg_callback("scanner_next", move || {
            if !paused_clone.swap(true, Ordering::SeqCst) {
                if let Some(tx) = hit_tx.lock().unwrap().take() {
                    let _ = tx.send(());
                }
                std::thread::sleep(Duration::from_millis(10));
            }
        })
        .unwrap();
        tikv_util::defer!(fail::remove("scanner_next"));

        let tag_a = make_sql_tag(b"multi-poll-tag-a");
        let tag_b = make_sql_tag(b"multi-poll-tag-b");
        let req_a = DagSelect::from(&product)
            .key_ranges(vec![product.get_record_range(1, 64)])
            .build_with(ctx_with_tag(&tag_a), &[0]);
        let req_b = DagSelect::from(&product)
            .key_ranges(vec![product.get_record_range(70, 72)])
            .build_with(ctx_with_tag(&tag_b), &[0]);

        let fut_a = endpoint.parse_and_handle_unary_request(req_a, None);
        let fut_b = async {
            let _ = hit_rx.await;
            endpoint.parse_and_handle_unary_request(req_b, None).await
        };
        let (mut resp_a, mut resp_b) = block_on(futures::future::join(fut_a, fut_b));
        let resp_a = resp_a.consume();
        let resp_b = resp_b.consume();
        assert!(paused.load(Ordering::SeqCst));
        assert!(
            resp_a
                .get_exec_details_v2()
                .get_time_detail_v2()
                .get_process_suspend_wall_time_ns()
                > 0,
            "Tag_A did not yield across polls"
        );

        let blocks_a = resp_a
            .get_exec_details_v2()
            .get_scan_detail_v2()
            .get_rocksdb_block_read_count();
        let blocks_b = resp_b
            .get_exec_details_v2()
            .get_scan_detail_v2()
            .get_rocksdb_block_read_count();
        assert!(blocks_a > 0 && blocks_b > 0);

        let barrier_tag = make_sql_tag(b"multi-poll-bar");
        let bar_req = DagSelect::from(&product)
            .key_ranges(vec![product.get_record_range_one(1)])
            .build_with(ctx_with_tag(&barrier_tag), &[0]);
        let bar_resp = handle_request(&endpoint, bar_req);
        assert!(!bar_resp.get_data().is_empty(), "{:?}", bar_resp);
        wait_for_tag(&harness.rx, &mut acc, &barrier_tag, |m| m.read_keys > 0);

        assert_eq!(reported(&acc, &tag_a).rocksdb_block_read_count, blocks_a);
        assert_eq!(reported(&acc, &tag_b).rocksdb_block_read_count, blocks_b);

        drop(endpoint);
        drop(harness);
    });
}
