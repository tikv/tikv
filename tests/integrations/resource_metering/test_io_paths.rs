// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Consolidated regression test for TopSQL resource metering on the main
//! request paths that read RocksDB blocks or transfer bytes.
//!
//! One `#[test]` drives real in-process entry points (`Endpoint`, `Storage`,
//! `TxnScheduler`) against a single block-cache-disabled, flushed
//! `RocksEngine`, and reconciles the reported metrics for each request's SQL
//! tag with the response's own execution details. Running inside `integrations`
//! avoids an extra workspace test binary while keeping per-case isolation under
//! nextest.
//!
//! `network_in_bytes` scope note: in-process `Storage`/`TxnScheduler` calls
//! bypass `src/server/service/kv.rs`, which is where
//! `tracker.metrics.grpc_req_size` is populated from the raw protobuf request.
//! So `network_in_bytes` is only asserted on the Coprocessor paths and on
//! `batch_get_command` (encoded key length accounting), not on the other direct
//! `Storage`/`TxnScheduler` calls.

use std::{
    collections::HashMap,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64},
        mpsc,
    },
    time::{Duration, Instant},
};

use concurrency_manager::ConcurrencyManager;
use crossbeam::channel::{Receiver, Sender, unbounded};
use engine_traits::{CF_DEFAULT, CF_LOCK, CF_WRITE, MiscExt};
use futures::{executor::block_on, prelude::*};
use kvproto::{
    coprocessor::{Request, StoreBatchTask},
    kvrpcpb::{ApiVersion, AssertionLevel, Context, GetRequest},
    resource_usage_agent::ResourceUsageRecord,
};
use protobuf::Message;
use raftstore::store::{ReadStats, WriteStats};
use resource_control::ResourceGroupManager;
use resource_metering::{
    Config, DataSink, IoCollectionConfigSnapshot, RecorderConfigChangeNotifier,
    ReporterConfigChangeNotifier, ResourceTagFactory, init_recorder, init_reporter,
    io_collection_config,
};
use test_coprocessor::{DagSelect, ProductTable, Store, handle_request};
use tidb_query_datatype::codec::Datum;
use tikv::{
    config::{CoprReadPoolConfig, DbConfig, StorageReadPoolConfig},
    coprocessor::{Endpoint, REQ_TYPE_ANALYZE, readpool_impl},
    read_pool::ReadPool,
    server::Config as ServerConfig,
    storage::{
        DynamicConfigs, FlowStatsReporter, RocksEngine, StorageApiV1, TestEngineBuilder,
        TestStorageBuilderApiV1, build_read_pool_for_test,
        config::Config as StorageConfig,
        lock_manager::{MockLockManager, WaitTimeout},
        test_util::{GetConsumer, latest_feature_gate},
        txn::{
            commands,
            flow_controller::{EngineFlowController, FlowController},
            txn_status_cache::TxnStatusCache,
        },
    },
};
use tikv_util::{
    config::ReadableDuration, quota_limiter::QuotaLimiter, thread_group::GroupProperties,
};
use tipb::{AnalyzeColumnsReq, AnalyzeReq, AnalyzeType, ResourceGroupTag};
use txn_types::{Key, Mutation as TxnMutation, TimeStamp};

/// Upper bound for any single wait; hitting it means a record was never
/// reported.
const WAIT_TIMEOUT: Duration = Duration::from_secs(10);
/// How long a warmup round waits for a record before sending another probe.
const WARMUP_POLL_INTERVAL: Duration = Duration::from_millis(60);

/// Runs `f` on a fresh thread while holding the shared
/// `resource_metering` test lock.
///
/// A fresh thread ensures `LocalStorage.registered` starts false even when
/// multiple tests execute in the same process.
fn run_isolated<F: FnOnce() + Send + 'static>(f: F) {
    let _guard = super::lock_resource_metering_test();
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
    network_in_bytes: u64,
    network_out_bytes: u64,
    logical_read_bytes: u64,
    logical_write_bytes: u64,
    rocksdb_block_read_count: u64,
}

impl TagMetrics {
    fn add_record(&mut self, record: &kvproto::resource_usage_agent::GroupTagRecord) {
        for item in record.get_items() {
            self.read_keys += u64::from(item.get_read_keys());
            self.network_in_bytes += item.get_network_in_bytes();
            self.network_out_bytes += item.get_network_out_bytes();
            self.logical_read_bytes += item.get_logical_read_bytes();
            self.logical_write_bytes += item.get_logical_write_bytes();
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
) -> TagMetrics {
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
    acc[tag]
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

/// An in-process `Recorder` and `Reporter` whose batches arrive on `rx`.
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

    fn apply_config(&mut self, cfg: Config) {
        self.cfg = cfg;
        self.recorder_notifier.notify(self.cfg.clone());
        self.reporter_notifier.notify(self.cfg.clone());

        let deadline = Instant::now() + WAIT_TIMEOUT;
        while io_collection_config().network_io_collection_enabled()
            != self.cfg.enable_network_io_collection
            || io_collection_config().detailed_io_collection_enabled()
                != self.cfg.detailed_io_collection_enabled()
        {
            assert!(
                Instant::now() < deadline,
                "IO collection config did not apply"
            );
            std::thread::yield_now();
        }
    }

    fn set_io_collection(&mut self, network: bool, detailed: bool) {
        let cfg = Config {
            enable_network_io_collection: network,
            enable_detailed_io_collection: detailed,
            ..self.cfg.clone()
        };
        self.apply_config(cfg);
    }

    fn restore_io_collection(&self) {
        let cfg = Config {
            enable_network_io_collection: self.initial_switches.network_io_collection_enabled(),
            enable_detailed_io_collection: self.initial_switches.detailed_io_collection_enabled(),
            ..self.cfg.clone()
        };
        self.recorder_notifier.notify(cfg.clone());
        self.reporter_notifier.notify(cfg);
        let deadline = Instant::now() + WAIT_TIMEOUT;
        while io_collection_config() != self.initial_switches && Instant::now() < deadline {
            std::thread::yield_now();
        }
    }
}

impl Drop for MeteringHarness {
    fn drop(&mut self) {
        self.restore_io_collection();
        if let Some(stop) = self.stop_workers.take() {
            stop();
        }
        if !std::thread::panicking() {
            assert_eq!(
                io_collection_config(),
                self.initial_switches,
                "failed to restore global IO collection config"
            );
        }
    }
}

fn assert_io_switches(network: bool, detailed: bool) {
    let cfg = io_collection_config();
    assert_eq!(
        (
            cfg.network_io_collection_enabled(),
            cfg.detailed_io_collection_enabled()
        ),
        (network, detailed),
        "unexpected global IO collection switch state"
    );
}

#[derive(Clone)]
struct DummyFlowReporter;

impl FlowStatsReporter for DummyFlowReporter {
    fn report_read_stats(&self, _read_stats: ReadStats) {}
    fn report_write_stats(&self, _write_stats: WriteStats) {}
}

fn default_metering_cfg() -> Config {
    Config {
        enable_network_io_collection: true,
        enable_detailed_io_collection: true,
        precision: ReadableDuration::millis(20),
        report_receiver_interval: ReadableDuration::millis(40),
        ..Default::default()
    }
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

fn single_worker_copr_pool_cfg() -> CoprReadPoolConfig {
    CoprReadPoolConfig {
        high_concurrency: 1,
        normal_concurrency: 1,
        low_concurrency: 1,
        ..CoprReadPoolConfig::default_for_test()
    }
}

fn single_worker_storage_read_pool_cfg() -> StorageReadPoolConfig {
    StorageReadPoolConfig {
        high_concurrency: 1,
        normal_concurrency: 1,
        low_concurrency: 1,
        ..StorageReadPoolConfig::default_for_test()
    }
}

fn flush_all_cfs(engine: &RocksEngine) {
    let db = engine.get_rocksdb();
    db.flush_cf(CF_WRITE, true).unwrap();
    db.flush_cf(CF_DEFAULT, true).unwrap();
    db.flush_cf(CF_LOCK, true).unwrap();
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

fn build_single_worker_storage(
    engine: RocksEngine,
    factory: ResourceTagFactory,
) -> StorageApiV1<RocksEngine, MockLockManager> {
    let mut cfg = StorageConfig {
        scheduler_worker_pool_size: 1,
        ..Default::default()
    };
    cfg.set_api_version(ApiVersion::V1);
    let read_pool =
        build_read_pool_for_test(&single_worker_storage_read_pool_cfg(), engine.clone());
    let manager = Arc::new(ResourceGroupManager::default());
    let resource_ctl = manager.derive_controller("test".into(), false);
    StorageApiV1::from_engine(
        engine,
        &cfg,
        ReadPool::from(read_pool).handle(),
        MockLockManager::new(),
        ConcurrencyManager::new_for_test(1.into()),
        DynamicConfigs {
            pipelined_pessimistic_lock: Arc::new(AtomicBool::new(false)),
            in_memory_pessimistic_lock: Arc::new(AtomicBool::new(false)),
            wake_up_delay_duration_ms: Arc::new(AtomicU64::new(100_000)),
            in_memory_peer_size_limit: Arc::new(AtomicU64::new(512 << 10)),
            in_memory_instance_size_limit: Arc::new(AtomicU64::new(100 << 20)),
        },
        Arc::new(FlowController::Singleton(EngineFlowController::empty())),
        DummyFlowReporter,
        factory,
        Arc::new(QuotaLimiter::default()),
        latest_feature_gate(),
        None,
        Some(resource_ctl),
        Some(manager),
        Arc::new(TxnStatusCache::new_for_test()),
    )
    .unwrap()
}

fn build_single_worker_endpoint(
    engine: RocksEngine,
    factory: ResourceTagFactory,
    stream_batch_row_limit: usize,
) -> Endpoint<RocksEngine> {
    let pool = ReadPool::from(readpool_impl::build_read_pool_for_test(
        &single_worker_copr_pool_cfg(),
        engine,
    ));
    let mut server_cfg = ServerConfig::default();
    server_cfg.end_point_stream_batch_row_limit = stream_batch_row_limit;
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

fn record_on_current_thread(harness: &MeteringHarness, tag: &[u8]) {
    let rm_tag = harness.tag_factory().new_tag(&ctx_with_tag(tag));
    let _guard = rm_tag.attach();
    resource_metering::record_read_keys(1);
}

// Two sequential barriers guarantee at least one `SummaryRecorder::collect`
// tick drains `summary_records` after the measured request completed.
fn run_cop_barrier(
    endpoint: &Endpoint<RocksEngine>,
    table: &ProductTable,
    harness: &MeteringHarness,
    acc: &mut HashMap<Vec<u8>, TagMetrics>,
    id: &str,
) {
    for phase in 0..2 {
        let barrier_tag = make_sql_tag(format!("{id}-p{phase}").as_bytes());
        let req = DagSelect::from(table)
            .key_ranges(vec![table.get_record_range_one(1)])
            .build_with(ctx_with_tag(&barrier_tag), &[0]);
        let resp = handle_request(endpoint, req);
        assert!(!resp.get_data().is_empty(), "{:?}", resp);
        wait_for_tag(&harness.rx, acc, &barrier_tag, |m| m.read_keys > 0);
    }
}

fn run_caller_barrier(harness: &MeteringHarness, acc: &mut HashMap<Vec<u8>, TagMetrics>, id: &str) {
    for phase in 0..2 {
        let barrier_tag = make_sql_tag(format!("{id}-p{phase}").as_bytes());
        record_on_current_thread(harness, &barrier_tag);
        wait_for_tag(&harness.rx, acc, &barrier_tag, |m| m.read_keys > 0);
    }
}

fn run_storage_read_barrier(
    storage: &StorageApiV1<RocksEngine, MockLockManager>,
    key: &[u8],
    ts: u64,
    harness: &MeteringHarness,
    acc: &mut HashMap<Vec<u8>, TagMetrics>,
    id: &str,
) {
    for phase in 0..2 {
        let barrier_tag = make_sql_tag(format!("{id}-p{phase}").as_bytes());
        let (val, _) =
            block_on(storage.get(ctx_with_tag(&barrier_tag), Key::from_raw(key), ts.into()))
                .unwrap();
        assert!(val.is_some());
        wait_for_tag(&harness.rx, acc, &barrier_tag, |m| m.read_keys > 0);
    }
}

fn prewrite_blocking(
    storage: &StorageApiV1<RocksEngine, MockLockManager>,
    mutations: Vec<TxnMutation>,
    primary: Vec<u8>,
    start_ts: u64,
    ctx: Context,
) {
    let (tx, rx) = mpsc::channel();
    let txn_size = mutations.len() as u64;
    storage
        .sched_txn_command(
            commands::Prewrite::new(
                mutations,
                primary,
                start_ts.into(),
                3000,
                false,
                txn_size,
                TimeStamp::default(),
                TimeStamp::default(),
                None,
                false,
                AssertionLevel::Off,
                ctx,
            ),
            Box::new(move |res| {
                tx.send(res).unwrap();
            }),
        )
        .unwrap();
    let res = rx.recv_timeout(WAIT_TIMEOUT).unwrap().unwrap();
    assert!(res.locks.is_empty(), "{:?}", res.locks);
}

fn commit_blocking(
    storage: &StorageApiV1<RocksEngine, MockLockManager>,
    keys: Vec<Key>,
    lock_ts: u64,
    commit_ts: u64,
    ctx: Context,
) {
    let (tx, rx) = mpsc::channel();
    storage
        .sched_txn_command(
            commands::Commit::new(keys, lock_ts.into(), commit_ts.into(), None, ctx),
            Box::new(move |res| {
                tx.send(res).unwrap();
            }),
        )
        .unwrap();
    rx.recv_timeout(WAIT_TIMEOUT).unwrap().unwrap();
}

fn acquire_pessimistic_lock_blocking(
    storage: &StorageApiV1<RocksEngine, MockLockManager>,
    keys: Vec<(Key, bool, bool)>,
    primary: Vec<u8>,
    start_ts: u64,
    for_update_ts: u64,
    return_values: bool,
    ctx: Context,
) {
    let (tx, rx) = mpsc::channel();
    storage
        .sched_txn_command(
            commands::AcquirePessimisticLock::new(
                keys,
                primary,
                start_ts.into(),
                3000,
                true,
                for_update_ts.into(),
                Some(WaitTimeout::Millis(1000)),
                return_values,
                for_update_ts.saturating_add(1).into(),
                false,
                false,
                false,
                ctx,
            ),
            Box::new(move |res| {
                tx.send(res).unwrap();
            }),
        )
        .unwrap();
    rx.recv_timeout(WAIT_TIMEOUT).unwrap().unwrap().unwrap();
}

fn check_secondary_locks_blocking(
    storage: &StorageApiV1<RocksEngine, MockLockManager>,
    keys: Vec<Key>,
    start_ts: u64,
    ctx: Context,
) {
    let (tx, rx) = mpsc::channel();
    storage
        .sched_txn_command(
            commands::CheckSecondaryLocks::new(keys, start_ts.into(), ctx),
            Box::new(move |res| {
                tx.send(res).unwrap();
            }),
        )
        .unwrap();
    rx.recv_timeout(WAIT_TIMEOUT).unwrap().unwrap();
}

fn pessimistic_rollback_read_phase_blocking(
    storage: &StorageApiV1<RocksEngine, MockLockManager>,
    start_ts: u64,
    for_update_ts: u64,
    ctx: Context,
) {
    let (tx, rx) = mpsc::channel();
    storage
        .sched_txn_command(
            commands::PessimisticRollbackReadPhase::new(
                start_ts.into(),
                for_update_ts.into(),
                None,
                ctx,
            ),
            Box::new(move |res| {
                tx.send(res).unwrap();
            }),
        )
        .unwrap();
    rx.recv_timeout(WAIT_TIMEOUT).unwrap().unwrap();
}

fn raw_cas_blocking(
    storage: &StorageApiV1<RocksEngine, MockLockManager>,
    key: &[u8],
    prev: Vec<u8>,
    next: Vec<u8>,
    ctx: Context,
) {
    let (tx, rx) = mpsc::channel();
    storage
        .raw_compare_and_swap_atomic(
            ctx,
            "".to_string(),
            key.to_vec(),
            Some(prev),
            next,
            0,
            Box::new(move |res| {
                tx.send(res).unwrap();
            }),
            false,
        )
        .unwrap();
    assert!(rx.recv_timeout(WAIT_TIMEOUT).unwrap().unwrap().1);
}

fn raw_put_blocking(
    storage: &StorageApiV1<RocksEngine, MockLockManager>,
    key: &[u8],
    value: Vec<u8>,
) {
    let (tx, rx) = mpsc::channel();
    storage
        .raw_put(
            Context::default(),
            "".to_string(),
            key.to_vec(),
            value,
            0,
            Box::new(move |res| {
                tx.send(res).unwrap();
            }),
        )
        .unwrap();
    rx.recv_timeout(WAIT_TIMEOUT).unwrap().unwrap();
}

fn run_scheduler_barrier(
    storage: &StorageApiV1<RocksEngine, MockLockManager>,
    harness: &MeteringHarness,
    acc: &mut HashMap<Vec<u8>, TagMetrics>,
    id: &str,
    ts: u64,
) {
    for phase in 0..2 {
        let phase_id = format!("{id}-p{phase}");
        let barrier_tag = make_sql_tag(phase_id.as_bytes());
        let key = phase_id.into_bytes();
        prewrite_blocking(
            storage,
            vec![TxnMutation::make_put(Key::from_raw(&key), b"b".to_vec())],
            key,
            ts,
            ctx_with_tag(&barrier_tag),
        );
        wait_for_tag(&harness.rx, acc, &barrier_tag, |m| {
            m.logical_write_bytes > 0
        });
    }
}

/// Warms all four worker/caller threads concurrently until each reports once.
fn warmup_all_pools(
    endpoint: &Endpoint<RocksEngine>,
    product: &ProductTable,
    storage: &StorageApiV1<RocksEngine, MockLockManager>,
    harness: &MeteringHarness,
    acc: &mut HashMap<Vec<u8>, TagMetrics>,
) {
    let deadline = Instant::now() + WAIT_TIMEOUT;
    let mut cop_tags = Vec::new();
    let mut caller_tags = Vec::new();
    let mut sr_tags = Vec::new();
    let mut sched_tags = Vec::new();
    let mut round = 0u32;

    loop {
        let cop_warm = cop_tags
            .iter()
            .any(|t| acc.get(t).is_some_and(|m| m.read_keys > 0));
        let caller_warm = caller_tags
            .iter()
            .any(|t| acc.get(t).is_some_and(|m| m.read_keys > 0));
        let sr_warm = sr_tags
            .iter()
            .any(|t| acc.get(t).is_some_and(|m| m.read_keys > 0));
        let sched_warm = sched_tags
            .iter()
            .any(|t| acc.get(t).is_some_and(|m| m.logical_write_bytes > 0));
        if cop_warm && caller_warm && sr_warm && sched_warm {
            return;
        }

        if !cop_warm {
            let tag = make_sql_tag(format!("cop-warmup-{round}").as_bytes());
            let req = DagSelect::from(product)
                .key_ranges(vec![product.get_record_range_one(1)])
                .build_with(ctx_with_tag(&tag), &[0]);
            let _ = handle_request(endpoint, req);
            cop_tags.push(tag);
        }
        if !caller_warm {
            let tag = make_sql_tag(format!("caller-warmup-{round}").as_bytes());
            record_on_current_thread(harness, &tag);
            caller_tags.push(tag);
        }
        if !sr_warm {
            let tag = make_sql_tag(format!("sr-warmup-{round}").as_bytes());
            let _ = block_on(storage.get(ctx_with_tag(&tag), Key::from_raw(b"sr-k1"), 30.into()))
                .unwrap();
            sr_tags.push(tag);
        }
        if !sched_warm {
            let tag = make_sql_tag(format!("sched-warmup-{round}").as_bytes());
            let key = format!("sched-warmup-key-{round}").into_bytes();
            prewrite_blocking(
                storage,
                vec![TxnMutation::make_put(Key::from_raw(&key), b"w".to_vec())],
                key,
                1000 + u64::from(round),
                ctx_with_tag(&tag),
            );
            sched_tags.push(tag);
        }

        round += 1;
        drain_into(&harness.rx, acc);
        if let Ok(records) = harness
            .rx
            .recv_deadline(deadline.min(Instant::now() + WARMUP_POLL_INTERVAL))
        {
            merge_batch(&records, acc);
        }
        assert!(
            Instant::now() < deadline,
            "worker threads did not finish registering within {WAIT_TIMEOUT:?}: \
             cop_warm={cop_warm}, caller_warm={caller_warm}, sr_warm={sr_warm}, sched_warm={sched_warm}"
        );
    }
}

fn verify_coprocessor_paths(
    endpoint: &Endpoint<RocksEngine>,
    product: &ProductTable,
    harness: &MeteringHarness,
    acc: &mut HashMap<Vec<u8>, TagMetrics>,
) {
    assert_io_switches(true, true);

    // 1. Unary DAG table scan (ReqTag::select)
    let table_tag = make_sql_tag(b"cop-unary-select");
    let resp = handle_request(
        endpoint,
        DagSelect::from(product).build_with(ctx_with_tag(&table_tag), &[0]),
    );
    assert!(resp.get_other_error().is_empty(), "{:?}", resp);
    let expected_blocks = resp
        .get_exec_details_v2()
        .get_scan_detail_v2()
        .get_rocksdb_block_read_count();
    assert!(expected_blocks > 0);
    run_cop_barrier(endpoint, product, harness, acc, "cop-barrier-1");
    let m = reported(acc, &table_tag);
    assert_eq!(m.rocksdb_block_read_count, expected_blocks);
    assert!(m.logical_read_bytes > 0);
    assert_eq!(m.network_out_bytes, resp.get_data().len() as u64);
    assert!(m.network_in_bytes > 0);
    assert_eq!(m.read_keys, 5);

    // 2. Unary DAG index scan (ReqTag::index)
    let index_tag = make_sql_tag(b"cop-unary-index");
    let resp = handle_request(
        endpoint,
        DagSelect::from_index(product, &product["name"]).build_with(ctx_with_tag(&index_tag), &[0]),
    );
    let expected_blocks = resp
        .get_exec_details_v2()
        .get_scan_detail_v2()
        .get_rocksdb_block_read_count();
    assert!(expected_blocks > 0);
    run_cop_barrier(endpoint, product, harness, acc, "cop-barrier-2");
    let m = reported(acc, &index_tag);
    assert_eq!(m.rocksdb_block_read_count, expected_blocks);
    assert!(m.logical_read_bytes > 0);
    assert_eq!(m.network_out_bytes, resp.get_data().len() as u64);
    assert!(m.network_in_bytes > 0);
    assert_eq!(m.read_keys, 5);

    // 3. Batched unary (StoreBatchTask, non-merge mode)
    let batch_tag = make_sql_tag(b"cop-batched-unary");
    let mut batch_req = DagSelect::from(product)
        .key_ranges(vec![product.get_record_range(1, 2)])
        .build_with(ctx_with_tag(&batch_tag), &[0]);
    let mut child = StoreBatchTask::default();
    child.set_task_id(11);
    child.mut_ranges().push(product.get_record_range(3, 4));
    batch_req.mut_tasks().push(child);
    let resp = handle_request(endpoint, batch_req);
    assert_eq!(resp.get_batch_responses().len(), 1);
    let top_blocks = resp
        .get_exec_details_v2()
        .get_scan_detail_v2()
        .get_rocksdb_block_read_count();
    let child_blocks = resp.get_batch_responses()[0]
        .get_exec_details_v2()
        .get_scan_detail_v2()
        .get_rocksdb_block_read_count();
    assert!(top_blocks > 0 && child_blocks > 0);
    let expected_out_bytes =
        resp.get_data().len() as u64 + resp.get_batch_responses()[0].get_data().len() as u64;
    run_cop_barrier(endpoint, product, harness, acc, "cop-barrier-3");
    let m = reported(acc, &batch_tag);
    assert_eq!(m.rocksdb_block_read_count, top_blocks + child_blocks);
    assert!(m.logical_read_bytes > 0);
    assert_eq!(m.network_out_bytes, expected_out_bytes);
    assert!(m.network_in_bytes > 0);

    // 4. Batched unary merge mode (BatchMergeFinalizer + account_returned_response)
    let merge_tag = make_sql_tag(b"cop-batched-merge");
    let mut col_req = AnalyzeColumnsReq::default();
    col_req.set_columns_info(product.columns_info().into());
    col_req.set_sample_rate(1.0);
    col_req.set_sketch_size(1000);
    let mut analyze_req = AnalyzeReq::default();
    analyze_req.set_tp(AnalyzeType::TypeFullSampling);
    analyze_req.set_col_req(col_req);

    let mut merge_req = Request::default();
    merge_req.set_tp(REQ_TYPE_ANALYZE);
    merge_req.set_data(analyze_req.write_to_bytes().unwrap());
    merge_req.set_ranges(vec![product.get_record_range(1, 2)].into());
    merge_req.set_start_ts(u64::MAX);
    merge_req.set_context(ctx_with_tag(&merge_tag));
    merge_req.set_allow_batch_task_data_merge(true);
    let mut merge_child = StoreBatchTask::default();
    merge_child.set_task_id(21);
    merge_child.set_ranges(vec![product.get_record_range(3, 4)].into());
    merge_req.mut_tasks().push(merge_child);
    let resp = handle_request(endpoint, merge_req);
    assert_eq!(resp.get_batch_responses().len(), 1);
    assert!(resp.get_batch_responses()[0].get_data_merged_into_response());
    assert!(resp.get_batch_responses()[0].get_data().is_empty());
    assert!(!resp.get_data().is_empty());
    let top_blocks = resp
        .get_exec_details_v2()
        .get_scan_detail_v2()
        .get_rocksdb_block_read_count();
    let child_blocks = resp.get_batch_responses()[0]
        .get_exec_details_v2()
        .get_scan_detail_v2()
        .get_rocksdb_block_read_count();
    assert!(top_blocks > 0 && child_blocks > 0);
    let expected_out_bytes = resp.get_data().len() as u64;

    // `account_returned_response` runs on the caller thread, so fire both
    // cop-pool and caller-thread barriers before reading assertions.
    run_cop_barrier(endpoint, product, harness, acc, "cop-barrier-4");
    run_caller_barrier(harness, acc, "cop-caller-barrier-4");
    let m = reported(acc, &merge_tag);
    assert_eq!(m.rocksdb_block_read_count, top_blocks + child_blocks);
    assert!(m.logical_read_bytes > 0);
    assert_eq!(m.network_out_bytes, expected_out_bytes);
    assert!(m.network_in_bytes > 0);

    // 5. Streaming coprocessor
    let stream_tag = make_sql_tag(b"cop-stream");
    let stream_req = DagSelect::from(product).build_with(ctx_with_tag(&stream_tag), &[0]);
    let resps: Vec<_> = block_on(
        endpoint
            .parse_and_handle_stream_request(stream_req, None)
            .collect::<Vec<_>>(),
    );
    assert!(resps.len() >= 3);
    let mut expected_out_bytes = 0u64;
    for r in &resps {
        assert!(!r.get_data().is_empty());
        assert!(
            r.get_exec_details_v2()
                .get_time_detail_v2()
                .get_process_wall_time_ns()
                > 0
        );
        expected_out_bytes += r.get_data().len() as u64;
    }
    let expected_blocks = resps
        .last()
        .unwrap()
        .get_exec_details_v2()
        .get_scan_detail_v2()
        .get_rocksdb_block_read_count();
    assert!(expected_blocks > 0);
    run_cop_barrier(endpoint, product, harness, acc, "cop-barrier-5");
    let m = reported(acc, &stream_tag);
    assert_eq!(m.rocksdb_block_read_count, expected_blocks);
    assert!(m.logical_read_bytes > 0);
    assert_eq!(m.network_out_bytes, expected_out_bytes);
    assert!(m.network_in_bytes > 0);
    assert_eq!(m.read_keys, 5);
}

fn verify_storage_read_pool_paths(
    storage: &StorageApiV1<RocksEngine, MockLockManager>,
    large_val: &[u8],
    harness: &MeteringHarness,
    acc: &mut HashMap<Vec<u8>, TagMetrics>,
) {
    assert_io_switches(true, true);

    // 1. Storage::get (CF_WRITE + CF_DEFAULT)
    let get_tag = make_sql_tag(b"sr-get");
    let (val, stats) =
        block_on(storage.get(ctx_with_tag(&get_tag), Key::from_raw(b"sr-k1"), 30.into())).unwrap();
    assert_eq!(val.as_deref(), Some(large_val));
    assert!(
        stats.stats.write.block_read_count > 0
            && stats.stats.data.get > 0
            && stats.stats.data.processed_keys == 1,
        "{:?}",
        stats.stats
    );
    run_storage_read_barrier(storage, b"sr-k1", 30, harness, acc, "sr-bar-1");
    let m = reported(acc, &get_tag);
    // `PointGetter::load_data_from_default_cf` reads `CF_DEFAULT` via `get_cf`
    // rather than a `Cursor`, so `stats.stats.data.block_read_count` stays 0
    // while TopSQL `PerfContext` counts both `CF_WRITE` and `CF_DEFAULT` SST
    // block reads.
    assert!(m.rocksdb_block_read_count > stats.stats.write.block_read_count as u64);
    assert!(m.logical_read_bytes > 0);
    assert_eq!(m.network_out_bytes, large_val.len() as u64);
    assert_eq!(m.read_keys, 1);

    // 2. Storage::batch_get
    let batch_get_tag = make_sql_tag(b"sr-batch-get");
    let (res, _) = block_on(storage.batch_get(
        ctx_with_tag(&batch_get_tag),
        vec![Key::from_raw(b"sr-k1"), Key::from_raw(b"sr-k2")],
        30.into(),
        false,
    ))
    .unwrap();
    assert_eq!(res.len(), 2);
    run_storage_read_barrier(storage, b"sr-k1", 30, harness, acc, "sr-bar-2");
    let m = reported(acc, &batch_get_tag);
    assert!(m.rocksdb_block_read_count > 0);
    assert!(m.logical_read_bytes > 0);
    let expected_out_bytes: u64 = res
        .iter()
        .map(|r| {
            let (k, v) = r.as_ref().expect("batch_get pair must be Ok");
            (k.len() + v.value.len()) as u64
        })
        .sum();
    assert!(expected_out_bytes > 0);
    assert_eq!(m.network_out_bytes, expected_out_bytes);
    assert_eq!(m.read_keys, 2);

    // 3. Storage::batch_get_command
    let cmd_tag = make_sql_tag(b"sr-batch-get-cmd");
    let mut req1 = GetRequest::default();
    req1.set_context(ctx_with_tag(&cmd_tag));
    req1.set_key(b"sr-k1".to_vec());
    req1.set_version(30);
    let mut req2 = GetRequest::default();
    req2.set_context(ctx_with_tag(&cmd_tag));
    req2.set_key(b"sr-k2".to_vec());
    req2.set_version(30);
    let consumer = GetConsumer::new();
    block_on(storage.batch_get_command(
        vec![req1, req2],
        vec![1, 2],
        vec![tracker::INVALID_TRACKER_TOKEN; 2],
        consumer.clone(),
        tikv_util::time::Instant::now(),
    ))
    .unwrap();
    assert_eq!(consumer.take_values().len(), 2);
    run_storage_read_barrier(storage, b"sr-k1", 30, harness, acc, "sr-bar-3");
    let m = reported(acc, &cmd_tag);
    assert!(m.rocksdb_block_read_count > 0);
    assert_eq!(m.network_in_bytes, 10);
    assert_eq!(m.network_out_bytes, (large_val.len() * 2) as u64);
    assert!(m.logical_read_bytes > 0);
    assert_eq!(m.read_keys, 2);

    // 4. Storage::buffer_batch_get (CF_LOCK + CF_DEFAULT)
    let buf_tag = make_sql_tag(b"sr-buffer-batch-get");
    let (pairs, _) = block_on(storage.buffer_batch_get(
        ctx_with_tag(&buf_tag),
        vec![Key::from_raw(b"sr-l1"), Key::from_raw(b"sr-l2")],
        20.into(),
    ))
    .unwrap();
    assert_eq!(pairs.len(), 2);
    run_storage_read_barrier(storage, b"sr-k1", 30, harness, acc, "sr-bar-4");
    let m = reported(acc, &buf_tag);
    assert!(m.rocksdb_block_read_count > 0);
    let expected_out_bytes: u64 = pairs
        .iter()
        .map(|r| {
            let (k, v) = r.as_ref().expect("buffer_batch_get pair must be Ok");
            (k.len() + v.len()) as u64
        })
        .sum();
    assert!(expected_out_bytes > 0);
    assert_eq!(m.network_out_bytes, expected_out_bytes);

    // 5. Storage::scan
    let scan_tag = make_sql_tag(b"sr-scan");
    let pairs = block_on(storage.scan(
        ctx_with_tag(&scan_tag),
        Key::from_raw(b"sr-k1"),
        Some(Key::from_raw(b"sr-k4")),
        10,
        0,
        30.into(),
        false,
        false,
    ))
    .unwrap();
    assert_eq!(pairs.len(), 3);
    run_storage_read_barrier(storage, b"sr-k1", 30, harness, acc, "sr-bar-5");
    let m = reported(acc, &scan_tag);
    assert!(m.rocksdb_block_read_count > 0);
    assert!(m.logical_read_bytes > 0);
    let expected_out_bytes: u64 = pairs
        .iter()
        .map(|r| {
            let (k, v) = r.as_ref().expect("scan pair must be Ok");
            (k.len() + v.len()) as u64
        })
        .sum();
    assert!(expected_out_bytes > 0);
    assert_eq!(m.network_out_bytes, expected_out_bytes);
    assert_eq!(m.read_keys, 3);

    // 6. Storage::scan_lock (scoped to sr-l..sr-m so scheduler fixtures stay
    //    isolated)
    let scan_lock_tag = make_sql_tag(b"sr-scan-lock");
    let locks = block_on(storage.scan_lock(
        ctx_with_tag(&scan_lock_tag),
        30.into(),
        Some(Key::from_raw(b"sr-l")),
        Some(Key::from_raw(b"sr-m")),
        10,
    ))
    .unwrap();
    assert_eq!(locks.len(), 2);
    run_storage_read_barrier(storage, b"sr-k1", 30, harness, acc, "sr-bar-6");
    let m = reported(acc, &scan_lock_tag);
    assert!(m.rocksdb_block_read_count > 0);
    let expected_out_bytes: u64 = locks.iter().map(|l| u64::from(l.compute_size())).sum();
    assert_eq!(m.network_out_bytes, expected_out_bytes);
}

fn verify_txn_scheduler_paths(
    storage: &StorageApiV1<RocksEngine, MockLockManager>,
    large_val: &[u8],
    harness: &MeteringHarness,
    acc: &mut HashMap<Vec<u8>, TagMetrics>,
) -> Vec<u8> {
    assert_io_switches(true, true);

    // 1. Prewrite against flushed write SST
    let prewrite_tag = make_sql_tag(b"tx-prewrite");
    prewrite_blocking(
        storage,
        vec![TxnMutation::make_put(
            Key::from_raw(b"tx-k1"),
            b"new-val".to_vec(),
        )],
        b"tx-k1".to_vec(),
        50,
        ctx_with_tag(&prewrite_tag),
    );
    run_scheduler_barrier(storage, harness, acc, "tx-bar-1", 2001);
    let m = reported(acc, &prewrite_tag);
    assert!(m.logical_write_bytes > 0);
    assert!(m.rocksdb_block_read_count > 0);

    // 2. Commit against flushed lock SST
    let commit_tag = make_sql_tag(b"tx-commit");
    commit_blocking(
        storage,
        vec![Key::from_raw(b"tx-commit")],
        20,
        21,
        ctx_with_tag(&commit_tag),
    );
    run_scheduler_barrier(storage, harness, acc, "tx-bar-2", 2002);
    let m = reported(acc, &commit_tag);
    assert!(m.logical_write_bytes > 0);
    assert!(m.rocksdb_block_read_count > 0);

    // 3. AcquirePessimisticLock with return_values=true against flushed CF_WRITE +
    //    CF_DEFAULT
    let pess_tag = make_sql_tag(b"tx-acquire-pess");
    acquire_pessimistic_lock_blocking(
        storage,
        vec![(Key::from_raw(b"tx-k2"), false, false)],
        b"tx-k2".to_vec(),
        60,
        60,
        true,
        ctx_with_tag(&pess_tag),
    );
    run_scheduler_barrier(storage, harness, acc, "tx-bar-3", 2003);
    let m = reported(acc, &pess_tag);
    assert!(m.logical_write_bytes > 0);
    assert!(m.network_out_bytes >= large_val.len() as u64);
    assert!(m.rocksdb_block_read_count > 0);

    // 4. CheckSecondaryLocks against flushed CF_LOCK
    let sec_tag = make_sql_tag(b"tx-check-sec");
    check_secondary_locks_blocking(
        storage,
        vec![Key::from_raw(b"tx-sec")],
        30,
        ctx_with_tag(&sec_tag),
    );
    run_scheduler_barrier(storage, harness, acc, "tx-bar-4", 2004);
    let m = reported(acc, &sec_tag);
    assert!(m.logical_write_bytes > 0);
    assert!(m.network_out_bytes > 0);
    assert!(m.rocksdb_block_read_count > 0);

    // 5. PessimisticRollbackReadPhase (detailed_io = true)
    let rb_on_tag = make_sql_tag(b"tx-pess-rb-on");
    pessimistic_rollback_read_phase_blocking(storage, 999, 999, ctx_with_tag(&rb_on_tag));
    run_scheduler_barrier(storage, harness, acc, "tx-bar-5", 2005);
    assert!(reported(acc, &rb_on_tag).rocksdb_block_read_count > 0);

    // 6. RawCompareAndSwap (detailed_io = true)
    let cas_on_tag = make_sql_tag(b"tx-raw-cas-on");
    let new_raw_val = vec![b'n'; 512];
    raw_cas_blocking(
        storage,
        b"r\0cas-key",
        large_val.to_vec(),
        new_raw_val.clone(),
        ctx_with_tag(&cas_on_tag),
    );
    run_scheduler_barrier(storage, harness, acc, "tx-bar-6", 2006);
    let m = reported(acc, &cas_on_tag);
    assert!(m.logical_write_bytes > 0);
    assert!(m.rocksdb_block_read_count > 0);

    new_raw_val
}

fn verify_io_switch_truth_table(
    engine: &RocksEngine,
    endpoint: &Endpoint<RocksEngine>,
    product: &ProductTable,
    storage: &StorageApiV1<RocksEngine, MockLockManager>,
    new_raw_val: Vec<u8>,
    harness: &mut MeteringHarness,
    acc: &mut HashMap<Vec<u8>, TagMetrics>,
) {
    // 1. (network=true, detailed=false): block_read == 0 while logical/network stay
    //    non-zero.
    harness.set_io_collection(true, false);
    assert_io_switches(true, false);

    let no_detail_tag = make_sql_tag(b"sw-cop-no-detail");
    let cop_resp = handle_request(
        endpoint,
        DagSelect::from(product).build_with(ctx_with_tag(&no_detail_tag), &[0]),
    );
    assert!(
        cop_resp
            .get_exec_details_v2()
            .get_scan_detail_v2()
            .get_rocksdb_block_read_count()
            > 0
    );

    let rb_off_tag = make_sql_tag(b"sw-pess-rb-off");
    pessimistic_rollback_read_phase_blocking(storage, 999, 999, ctx_with_tag(&rb_off_tag));

    run_cop_barrier(endpoint, product, harness, acc, "sw-cop-bar-1");
    run_scheduler_barrier(storage, harness, acc, "sw-sched-bar-1", 2007);

    let m = reported(acc, &no_detail_tag);
    assert_eq!(m.rocksdb_block_read_count, 0);
    assert!(m.logical_read_bytes > 0);
    assert_eq!(m.network_out_bytes, cop_resp.get_data().len() as u64);
    assert!(m.network_in_bytes > 0);
    assert_eq!(
        acc.get(&rb_off_tag)
            .map_or(0, |m| m.rocksdb_block_read_count),
        0
    );

    flush_all_cfs(engine);
    let cas_off_tag = make_sql_tag(b"sw-raw-cas-off");
    raw_cas_blocking(
        storage,
        b"r\0cas-key",
        new_raw_val,
        vec![b'm'; 512],
        ctx_with_tag(&cas_off_tag),
    );
    run_scheduler_barrier(storage, harness, acc, "sw-sched-bar-2", 2008);
    let m = reported(acc, &cas_off_tag);
    assert!(m.logical_write_bytes > 0);
    assert_eq!(m.rocksdb_block_read_count, 0);

    // 2. (network=false, detailed=true): all network/logical/block_read == 0.
    // Effective `detailed_io_collection_enabled()` is gated on
    // `network_io_collection_enabled()`.
    harness.set_io_collection(false, true);
    assert_io_switches(false, false);
    let off_tag = make_sql_tag(b"sw-network-off");
    let resp = handle_request(
        endpoint,
        DagSelect::from(product).build_with(ctx_with_tag(&off_tag), &[0]),
    );
    assert!(
        resp.get_exec_details_v2()
            .get_scan_detail_v2()
            .get_rocksdb_block_read_count()
            > 0
    );
    run_cop_barrier(endpoint, product, harness, acc, "sw-cop-bar-2");
    let m = reported(acc, &off_tag);
    assert_eq!(m.read_keys, 5);
    assert_eq!(m.network_in_bytes, 0);
    assert_eq!(m.network_out_bytes, 0);
    assert_eq!(m.logical_read_bytes, 0);
    assert_eq!(m.rocksdb_block_read_count, 0);
}

#[test]
fn test_topsql_io_paths() {
    run_isolated(|| {
        let mut harness = MeteringHarness::new(default_metering_cfg());
        let engine = TestEngineBuilder::new()
            .build_with_cfg(&disabled_cache_db_config())
            .unwrap();
        let product = ProductTable::new();
        seed_product_rows(engine.clone(), &product, 1..=5);

        let endpoint = build_single_worker_endpoint(engine.clone(), harness.tag_factory(), 2);
        let storage = build_single_worker_storage(engine.clone(), harness.tag_factory());

        // Seed storage read-pool and scheduler fixtures in disjoint keyspaces.
        let large_val = vec![b'v'; 512];
        let lock_val = vec![b'l'; 512];
        let sr_committed = [
            b"sr-k1".as_slice(),
            b"sr-k2".as_slice(),
            b"sr-k3".as_slice(),
        ];
        prewrite_blocking(
            &storage,
            sr_committed
                .iter()
                .map(|k| TxnMutation::make_put(Key::from_raw(k), large_val.clone()))
                .collect(),
            b"sr-k1".to_vec(),
            10,
            Context::default(),
        );
        commit_blocking(
            &storage,
            sr_committed.iter().map(|k| Key::from_raw(k)).collect(),
            10,
            11,
            Context::default(),
        );
        prewrite_blocking(
            &storage,
            [b"sr-l1".as_slice(), b"sr-l2".as_slice()]
                .iter()
                .map(|k| TxnMutation::make_put(Key::from_raw(k), lock_val.clone()))
                .collect(),
            b"sr-l1".to_vec(),
            20,
            Context::default(),
        );

        prewrite_blocking(
            &storage,
            vec![
                TxnMutation::make_put(Key::from_raw(b"tx-k1"), large_val.clone()),
                TxnMutation::make_put(Key::from_raw(b"tx-k2"), large_val.clone()),
            ],
            b"tx-k1".to_vec(),
            10,
            Context::default(),
        );
        commit_blocking(
            &storage,
            vec![Key::from_raw(b"tx-k1"), Key::from_raw(b"tx-k2")],
            10,
            11,
            Context::default(),
        );
        prewrite_blocking(
            &storage,
            vec![TxnMutation::make_put(
                Key::from_raw(b"tx-commit"),
                large_val.clone(),
            )],
            b"tx-commit".to_vec(),
            20,
            Context::default(),
        );
        prewrite_blocking(
            &storage,
            vec![TxnMutation::make_put(
                Key::from_raw(b"tx-sec"),
                large_val.clone(),
            )],
            b"tx-sec-primary".to_vec(),
            30,
            Context::default(),
        );
        acquire_pessimistic_lock_blocking(
            &storage,
            vec![(Key::from_raw(b"tx-pess-rb"), false, false)],
            b"tx-pess-rb".to_vec(),
            40,
            40,
            false,
            Context::default(),
        );
        raw_put_blocking(&storage, b"r\0cas-key", large_val.clone());

        flush_all_cfs(&engine);

        let mut acc = HashMap::new();
        warmup_all_pools(&endpoint, &product, &storage, &harness, &mut acc);

        verify_coprocessor_paths(&endpoint, &product, &harness, &mut acc);
        verify_storage_read_pool_paths(&storage, &large_val, &harness, &mut acc);
        let new_raw_val = verify_txn_scheduler_paths(&storage, &large_val, &harness, &mut acc);
        verify_io_switch_truth_table(
            &engine,
            &endpoint,
            &product,
            &storage,
            new_raw_val,
            &mut harness,
            &mut acc,
        );

        drop(endpoint);
        drop(storage);
        drop(harness);
    });
}
