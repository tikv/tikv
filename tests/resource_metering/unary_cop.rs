// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use concurrency_manager::ConcurrencyManager;
use crossbeam::channel::{Receiver, Sender, unbounded};
use engine_traits::{CF_WRITE, MiscExt};
use kvproto::{kvrpcpb::Context, resource_usage_agent::ResourceUsageRecord};
use protobuf::Message;
use resource_metering::{Config, DataSink, init_recorder, init_reporter};
use test_coprocessor::{DagSelect, ProductTable, Store, handle_request};
use tidb_query_datatype::codec::Datum;
use tikv::{
    config::{CoprReadPoolConfig, DbConfig},
    coprocessor::{Endpoint, readpool_impl},
    read_pool::ReadPool,
    storage::{TestEngineBuilder, TestStorageBuilderApiV1, lock_manager::MockLockManager},
};
use tikv_util::{
    config::ReadableDuration, quota_limiter::QuotaLimiter, thread_group::GroupProperties,
};
use tipb::ResourceGroupTag;

struct Sink(Sender<Arc<Vec<ResourceUsageRecord>>>);

impl DataSink for Sink {
    fn try_send(
        &mut self,
        records: Arc<Vec<ResourceUsageRecord>>,
    ) -> resource_metering::error::Result<()> {
        let _ = self.0.send(records);
        Ok(())
    }
}

// Accumulate all reporting buckets for this tag until the response bytes
// arrive. Network output is recorded after the handler and remains enabled in
// both cases.
fn reported_blocks(
    rx: &Receiver<Arc<Vec<ResourceUsageRecord>>>,
    tag: &[u8],
    timeout: Duration,
) -> Option<u64> {
    let deadline = Instant::now() + timeout;
    let mut blocks = 0;
    while let Ok(records) = rx.recv_deadline(deadline) {
        let mut response_bytes = 0;
        for record in records
            .iter()
            .map(|r| r.get_record())
            .filter(|r| r.get_resource_group_tag() == tag)
        {
            for item in record.get_items() {
                blocks += item.get_rocksdb_block_read_count();
                response_bytes += item.get_network_out_bytes();
            }
        }
        if response_bytes > 0 {
            return Some(blocks);
        }
    }
    None
}

#[test]
fn test_unary_scan_reports_blocks_for_its_sql_tag() {
    let mut cfg = Config {
        enable_network_io_collection: true,
        enable_detailed_io_collection: true,
        precision: ReadableDuration::millis(20),
        report_receiver_interval: ReadableDuration::millis(50),
        ..Default::default()
    };
    let (notifier, collectors, factory, recorder) = init_recorder(
        cfg.precision.as_millis(),
        cfg.enable_network_io_collection,
        cfg.enable_detailed_io_collection,
    );
    let (_, sinks, reporter) = init_reporter(cfg.clone(), collectors);
    let (tx, rx) = unbounded();
    let _sink = sinks.register(Box::new(Sink(tx)));

    let mut db = DbConfig::default();
    db.writecf.disable_block_cache = true;
    db.writecf.cache_index_and_filter_blocks = false;
    db.writecf.pin_l0_filter_and_index_blocks = false;
    let engine = TestEngineBuilder::new().build_with_cfg(&db).unwrap();
    let storage =
        TestStorageBuilderApiV1::from_engine_and_lock_mgr(engine.clone(), MockLockManager::new())
            .build()
            .unwrap();
    let mut store = Store::from_storage(storage);
    let table = ProductTable::new();
    store.begin();
    store
        .insert_into(&table)
        .set(&table["id"], Datum::I64(1))
        .set(&table["name"], Datum::Bytes(b"a".to_vec()))
        .set(&table["count"], Datum::I64(1))
        .execute();
    store.commit();
    engine.get_rocksdb().flush_cf(CF_WRITE, true).unwrap();

    tikv_util::thread_group::set_properties(Some(GroupProperties::default()));
    let mut pool_cfg = CoprReadPoolConfig::default_for_test();
    pool_cfg.normal_concurrency = 1;
    let pool = ReadPool::from(readpool_impl::build_read_pool_for_test(&pool_cfg, engine));
    let endpoint = Endpoint::<tikv::storage::RocksEngine>::new(
        &Default::default(),
        pool.handle(),
        ConcurrencyManager::new(1.into()),
        factory,
        Arc::new(QuotaLimiter::default()),
        None,
    );
    let scan = |digest: u8| {
        let mut tag = ResourceGroupTag::default();
        tag.set_sql_digest(vec![digest; 32].into());
        let tag = tag.write_to_bytes().unwrap();
        let mut ctx = Context::default();
        ctx.set_resource_group_tag(tag.clone().into());
        let response = handle_request(&endpoint, DagSelect::from(&table).build_with(ctx, &[0]));
        let detail = response.get_exec_details_v2().get_scan_detail_v2();
        assert_eq!(detail.get_processed_versions(), 1);
        assert!(detail.get_rocksdb_block_read_count() > 0);
        (tag, detail.get_rocksdb_block_read_count())
    };

    // Wait for the real reporter and the single read worker to register.
    let timeout = Duration::from_secs(10);
    let deadline = Instant::now() + timeout;
    loop {
        let (warmup, _) = scan(0);
        if reported_blocks(&rx, &warmup, Duration::from_millis(200)).is_some() {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "recorder did not report the warmup scan"
        );
    }
    let (enabled, blocks) = scan(1);
    assert_eq!(reported_blocks(&rx, &enabled, timeout), Some(blocks));

    cfg.enable_detailed_io_collection = false;
    notifier.notify(cfg);
    let deadline = Instant::now() + timeout;
    while resource_metering::io_collection_config().detailed_io_collection_enabled() {
        assert!(Instant::now() < deadline, "configuration was not applied");
        std::thread::sleep(Duration::from_millis(5));
    }
    let (disabled, _) = scan(2);
    assert_eq!(reported_blocks(&rx, &disabled, timeout), Some(0));
    reporter.stop_worker();
    recorder.stop_worker();
}
