// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::HashMap,
    sync::Arc,
    time::{Duration, Instant},
};

use concurrency_manager::ConcurrencyManager;
use crossbeam::channel::{Receiver, Sender, unbounded};
use engine_traits::{CF_WRITE, MiscExt};
use kvproto::{
    kvrpcpb::Context,
    resource_usage_agent::{GroupTagRecordItem, ResourceUsageRecord},
};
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

#[derive(Default)]
struct TagTotals {
    response_bytes: u64,
    blocks: u64,
}

#[derive(Default)]
struct Reports(HashMap<Vec<u8>, TagTotals>);

impl Reports {
    fn receive_through(
        &mut self,
        rx: &Receiver<Arc<Vec<ResourceUsageRecord>>>,
        marker: &[u8],
        timeout: Duration,
    ) -> bool {
        let deadline = Instant::now() + timeout;
        while let Ok(batch) = rx.recv_deadline(deadline) {
            for record in batch.iter().filter(|record| record.has_record()) {
                let record = record.get_record();
                let totals = self
                    .0
                    .entry(record.get_resource_group_tag().to_vec())
                    .or_default();
                for item in record.get_items() {
                    totals.response_bytes += item.get_network_out_bytes();
                    totals.blocks += item.get_rocksdb_block_read_count();
                }
            }
            if self.0.get(marker).is_some_and(|t| t.response_bytes > 0) {
                return true;
            }
        }
        false
    }

    fn reported_blocks(&self, tag: &[u8]) -> Option<u64> {
        self.0
            .get(tag)
            .filter(|t| t.response_bytes > 0)
            .map(|t| t.blocks)
    }
}

#[test]
fn test_response_bytes_before_block_reads() {
    fn record(tag: &[u8], bytes: u64, blocks: u64) -> ResourceUsageRecord {
        let mut item = GroupTagRecordItem::default();
        item.set_network_out_bytes(bytes);
        item.set_rocksdb_block_read_count(blocks);
        let mut record = ResourceUsageRecord::default();
        record
            .mut_record()
            .set_resource_group_tag(tag.to_vec().into());
        record.mut_record().mut_items().push(item);
        record
    }
    let (tx, rx) = unbounded();
    tx.send(Arc::new(vec![record(b"target", 17, 0)])).unwrap();
    tx.send(Arc::new(vec![
        record(b"marker", 1, 0),
        record(b"target", 0, 1),
    ]))
    .unwrap();
    drop(tx);
    let mut reports = Reports::default();
    assert!(reports.receive_through(&rx, b"marker", Duration::from_secs(1)));
    assert_eq!(reports.reported_blocks(b"target"), Some(1));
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
    let mut reports = Reports::default();
    loop {
        let (warmup, _) = scan(0);
        if reports.receive_through(&rx, &warmup, Duration::from_millis(200)) {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "recorder did not report the warmup scan"
        );
    }
    let (enabled, blocks) = scan(1);

    cfg.enable_detailed_io_collection = false;
    notifier.notify(cfg);
    let deadline = Instant::now() + timeout;
    while resource_metering::io_collection_config().detailed_io_collection_enabled() {
        assert!(Instant::now() < deadline, "configuration was not applied");
        std::thread::sleep(Duration::from_millis(5));
    }
    let (disabled, _) = scan(2);
    // Both target guards have dropped by the time the same read worker runs
    // the first marker. Its report may come from a collection already in
    // progress. Issuing a second marker after receiving the first forces a
    // later collection to drain the worker's completed summaries.
    for digest in [3, 4] {
        let (marker, _) = scan(digest);
        assert!(
            reports.receive_through(&rx, &marker, timeout),
            "missing marker {digest}"
        );
    }
    assert_eq!(reports.reported_blocks(&enabled), Some(blocks));
    assert_eq!(reports.reported_blocks(&disabled), Some(0));
    reporter.stop_worker();
    recorder.stop_worker();
}
