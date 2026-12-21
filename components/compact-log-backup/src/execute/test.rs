// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::{HashMap, HashSet},
    future::Future,
    ops::RangeInclusive,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

use engine_rocks::RocksEngine;
use external_storage::ExternalStorage;
use futures::{future::FutureExt, io::AsyncReadExt, stream::TryStreamExt};
use kvproto::brpb::StorageBackend;
use protobuf::Message;
use tokio::sync::mpsc::Sender;

use super::{Execution, ExecutionConfig, ShardConfig};
use crate::{
    ErrorKind,
    compaction::{META_OUT_REL, SubcompactionResult},
    errors::OtherErrExt,
    exec_hooks::{
        checkpoint::Checkpoint, consistency::StorageConsistencyGuard, save_meta::SaveMeta,
        skip_small_compaction::SkipSmallCompaction,
    },
    execute::hooking::{
        AbortedCtx, AfterFinishCtx, BeforeScanCtx, BeforeStartCtx, CId, ExecHooks, Nested,
        SubcompactionFinishCtx,
    },
    storage::{Epoch, LOCK_PREFIX, hash_meta_edit},
    test_util::{CompactInMem, KvGen, LogFileBuilder, TmpStorage, gen_step},
};

#[derive(Clone)]
struct CompactionSpy(Sender<SubcompactionResult>);

impl ExecHooks for CompactionSpy {
    async fn after_a_subcompaction_end(
        &mut self,
        _cid: super::hooking::CId,
        res: super::hooking::SubcompactionFinishCtx<'_>,
    ) -> crate::Result<()> {
        self.0
            .send(res.result.clone())
            .map(|res| res.adapt_err())
            .await
    }
}

fn gen_builder(cm: &mut HashMap<usize, CompactInMem>, batch: i64, num: i64) -> Vec<LogFileBuilder> {
    let mut result = vec![];
    for (n, i) in (num * batch..num * (batch + 1)).enumerate() {
        let it = cm
            .entry(n)
            .or_default()
            .tap_on(KvGen::new(gen_step(1, i, num), move |_| {
                vec![42u8; (n + 1) * 12]
            }))
            .take(200);
        let mut b = LogFileBuilder::new(|v| v.region_id = n as u64);
        for kv in it {
            b.add_encoded(&kv.key, &kv.value)
        }
        result.push(b);
    }
    result
}

pub fn create_compaction(st: StorageBackend) -> Execution {
    Execution::<RocksEngine> {
        cfg: ExecutionConfig {
            shard: None,
            shift_ts: 0,
            calculate_shift_ts: false,
            minimal_compaction_size: 0,
            from_ts: 0,
            until_ts: u64::MAX,
            compression: engine_traits::SstCompressionType::Lz4,
            compression_level: None,
            prefetch_buffer_count: 128,
            prefetch_running_count: 128,
            physical_file_cache_capacity: 0,
            collect_epoch_hints: false,
        },
        max_concurrent_subcompaction: 3,
        external_storage: st,
        db: None,
        out_prefix: "test-output".to_owned(),
    }
}

fn gen_store_builders(store_id: u64) -> Vec<LogFileBuilder> {
    (0..4)
        .map(|n| {
            let it = KvGen::new(
                gen_step(store_id as i64, store_id as i64 * 1000 + n as i64, 7),
                move |_| vec![store_id as u8; 16],
            )
            .take(200);
            let mut b = LogFileBuilder::new(|v| v.region_id = store_id * 100 + n as u64);
            for kv in it {
                b.add_encoded(&kv.key, &kv.value)
            }
            b
        })
        .collect()
}

fn store_paths(store_id: u64) -> (String, String) {
    let base_ts = store_id * 1_000;
    let meta_path = format!(
        "v1/backupmeta/{:016X}{:016X}-d{:016X}l{:016X}u{:016X}.meta",
        base_ts + 300,
        store_id,
        base_ts + 100,
        base_ts + 100,
        base_ts + 300,
    );
    let log_path = format!(
        "v1/20260320/12/{store_id}/{}-00000000-0000-0000-0000-000000000042.log",
        base_ts + 100
    );
    (meta_path, log_path)
}

async fn populate_stores(st: &TmpStorage, stores: RangeInclusive<u64>) -> HashMap<String, u64> {
    let mut meta_path_to_store_id = HashMap::<String, u64>::new();
    for store_id in stores {
        let (meta_path, log_path) = store_paths(store_id);
        st.build_flush(&log_path, &meta_path, gen_store_builders(store_id))
            .await;
        meta_path_to_store_id.insert(meta_path, store_id);
    }
    meta_path_to_store_id
}

async fn run_exec(st: StorageBackend, shard: Option<ShardConfig>, name: &str) -> String {
    let mut exec = create_compaction(st);
    exec.cfg.shard = shard;
    exec.out_prefix = exec.cfg.recommended_prefix(name);
    let out_prefix = exec.out_prefix.clone();
    tokio::task::spawn_blocking(move || exec.run(SaveMeta::default()))
        .await
        .unwrap()
        .unwrap();
    out_prefix
}

async fn run_exec_err(st: StorageBackend, shard: ShardConfig, name: &str) -> crate::Error {
    let mut exec = create_compaction(st);
    exec.cfg.shard = Some(shard);
    exec.out_prefix = exec.cfg.recommended_prefix(name);
    tokio::task::spawn_blocking(move || exec.run(SaveMeta::default()))
        .await
        .unwrap()
        .unwrap_err()
}

async fn set_metadata_store_id(st: &TmpStorage, meta_path: &str, store_id: u64) {
    let mut content = vec![];
    st.storage()
        .read(meta_path)
        .read_to_end(&mut content)
        .await
        .unwrap();
    let mut meta = protobuf::parse_from_bytes::<kvproto::brpb::Metadata>(&content).unwrap();
    meta.store_id = store_id as i64;
    let content = meta.write_to_bytes().unwrap();
    let len = content.len() as u64;
    st.storage()
        .write(meta_path, futures::io::Cursor::new(content).into(), len)
        .await
        .unwrap();
}

fn out_prefix_from_artifacts(artifacts: &str) -> &str {
    artifacts.strip_suffix("/metas").unwrap_or(artifacts)
}

async fn load_migrations_by_out_prefix(
    st: &TmpStorage,
) -> HashMap<String, kvproto::brpb::Migration> {
    st.load_migrations()
        .await
        .unwrap()
        .into_iter()
        .filter(|(id, _)| *id > 0)
        .map(|(_id, mig)| {
            let artifacts = mig
                .compactions
                .first()
                .map(|c| c.get_artifacts())
                .unwrap_or_default();
            (out_prefix_from_artifacts(artifacts).to_owned(), mig)
        })
        .collect()
}

fn meta_edits_by_path(mig: &kvproto::brpb::Migration) -> HashMap<String, kvproto::brpb::MetaEdit> {
    let mut by_path = HashMap::new();
    for edit in &mig.edit_meta {
        by_path.insert(edit.get_path().to_owned(), edit.clone());
    }
    by_path
}

#[tokio::test]
async fn test_exec_simple() {
    let st = TmpStorage::create();
    let mut cm = HashMap::new();

    for i in 0..3 {
        st.build_flush(
            &format!("{}.log", i),
            &format!("v1/backupmeta/{}.meta", i),
            gen_builder(&mut cm, i, 10),
        )
        .await;
    }

    let exec = create_compaction(st.backend());

    let (tx, mut rx) = tokio::sync::mpsc::channel(16);
    let bg_exec = tokio::task::spawn_blocking(move || {
        exec.run((SaveMeta::default(), CompactionSpy(tx))).unwrap()
    });
    while let Some(item) = rx.recv().await {
        let rid = item.meta.get_meta().get_region_id() as usize;
        st.verify_result(item, cm.remove(&rid).unwrap());
    }
    bg_exec.await.unwrap();

    let mut migs = st.load_migrations().await.unwrap();
    assert_eq!(migs.len(), 1);
    let (id, mig) = migs.pop().unwrap();
    assert_eq!(id, 1);
    assert_eq!(mig.edit_meta.len(), 3);
    for meta in mig.edit_meta.iter() {
        assert!(meta.all_data_files_compacted);
        assert!(meta.destruct_self);
    }
    assert_eq!(mig.compactions.len(), 1);
    let subc = st
        .load_subcompactions(mig.compactions[0].get_artifacts())
        .await
        .unwrap();
    assert_eq!(subc.len(), 10);

    let mut expected_cmeta_files_total_size = 0;
    let mut stream = st.storage().iter_prefix(mig.compactions[0].get_artifacts());
    while let Some(item) = stream.try_next().await.unwrap() {
        if item.key.ends_with(".cmeta") {
            let mut content = vec![];
            st.storage()
                .read(&item.key)
                .read_to_end(&mut content)
                .await
                .unwrap();
            expected_cmeta_files_total_size += content.len() as u64;
        }
    }
    assert_eq!(
        mig.compactions[0].get_generated_cmeta_files_total_size(),
        expected_cmeta_files_total_size
    );

    let expected_sst_files_total_size: u64 = subc
        .iter()
        .flat_map(|subcompaction| subcompaction.get_sst_outputs())
        .map(|file| file.get_size())
        .sum();
    assert_eq!(
        mig.compactions[0].get_generated_sst_files_total_size(),
        expected_sst_files_total_size
    );
}

#[tokio::test]
async fn test_checkpointing_reuses_only_committed_batches() {
    let st = TmpStorage::create();
    let mut cm = HashMap::new();

    for i in 0..3 {
        st.build_flush(
            &format!("{}.log", i),
            &format!("v1/backupmeta/{}.meta", i),
            gen_builder(&mut cm, i, 15),
        )
        .await;
    }

    #[derive(Clone)]
    struct AbortAfterNFinishes {
        seen: Arc<AtomicU64>,
        abort_at: u64,
    }

    const ERR_MSG: &str = "nameless you. back to where you from";

    impl ExecHooks for AbortAfterNFinishes {
        async fn after_a_subcompaction_end(
            &mut self,
            _cid: CId,
            _res: SubcompactionFinishCtx<'_>,
        ) -> crate::Result<()> {
            let seen = self.seen.fetch_add(1, Ordering::SeqCst) + 1;
            if seen >= self.abort_at {
                Err(crate::ErrorKind::Other(ERR_MSG.to_owned()).into())
            } else {
                Ok(())
            }
        }
    }

    let failure_count = 3;
    let run_failed_attempt = |with_checkpoint| {
        tokio::task::spawn_blocking({
            let be = st.backend();
            move || {
                let mut exec = create_compaction(be);
                exec.max_concurrent_subcompaction = 1;
                let checkpoint = Checkpoint::default();
                let save_meta = SaveMeta::default()
                    .with_batch_limits(2, usize::MAX)
                    .with_checkpointed_file_sizes(checkpoint.file_sizes());
                let abort = AbortAfterNFinishes {
                    seen: Arc::new(AtomicU64::new(0)),
                    abort_at: 5,
                };
                if with_checkpoint {
                    exec.run(((save_meta, checkpoint), abort))
                } else {
                    exec.run((save_meta, abort))
                }
            }
        })
    };

    for failed_attempt in 0..failure_count {
        let err = run_failed_attempt(failed_attempt != 0)
            .await
            .unwrap()
            .unwrap_err();
        assert!(err.kind.to_string().contains(ERR_MSG));
    }
    assert!(st.load_migrations().await.unwrap().is_empty());

    let committed_before = st
        .load_subcompactions(&format!("test-output/{}", META_OUT_REL))
        .await
        .unwrap();
    let committed_regions = committed_before
        .iter()
        .map(|subc| subc.get_meta().get_region_id())
        .collect::<HashSet<_>>();
    assert!(!committed_regions.is_empty());
    assert!(committed_regions.len() < 15);

    let (tx, mut rx) = tokio::sync::mpsc::channel(16);
    let executed_count = tokio::task::spawn_blocking({
        let be = st.backend();
        move || {
            let mut exec = create_compaction(be);
            exec.max_concurrent_subcompaction = 1;
            let checkpoint = Checkpoint::default();
            let save_meta = SaveMeta::default()
                .with_batch_limits(2, usize::MAX)
                .with_checkpointed_file_sizes(checkpoint.file_sizes());
            exec.run(((save_meta, checkpoint), CompactionSpy(tx)))
                .unwrap();
        }
    });

    let mut executed_regions = HashSet::new();
    while let Some(item) = rx.recv().await {
        let rid = item.meta.get_meta().get_region_id();
        assert!(!committed_regions.contains(&rid));
        executed_regions.insert(rid);
        st.verify_result(item, cm.remove(&(rid as usize)).unwrap());
    }
    executed_count.await.unwrap();

    assert_eq!(executed_regions.len() + committed_regions.len(), 15);

    let mut migs = st.load_migrations().await.unwrap();
    assert_eq!(migs.len(), 1);
    let (id, mig) = migs.pop().unwrap();
    assert_eq!(id, 1);
    assert_eq!(mig.edit_meta.len(), 3);
    for meta in mig.edit_meta.iter() {
        assert!(meta.all_data_files_compacted);
        assert!(meta.destruct_self);
    }
    assert_eq!(mig.compactions.len(), 1);
    let subc = st
        .load_subcompactions(mig.compactions[0].get_artifacts())
        .await
        .unwrap();
    assert_eq!(subc.len(), 15);

    let mut expected_cmeta_files_total_size = 0;
    let mut stream = st.storage().iter_prefix(mig.compactions[0].get_artifacts());
    while let Some(item) = stream.try_next().await.unwrap() {
        if item.key.ends_with(".cmeta") {
            let mut content = vec![];
            st.storage()
                .read(&item.key)
                .read_to_end(&mut content)
                .await
                .unwrap();
            expected_cmeta_files_total_size += content.len() as u64;
        }
    }
    assert_eq!(
        mig.compactions[0].get_generated_cmeta_files_total_size(),
        expected_cmeta_files_total_size
    );

    let expected_sst_files_total_size: u64 = subc
        .iter()
        .flat_map(|subcompaction| subcompaction.get_sst_outputs())
        .map(|file| file.get_size())
        .sum();
    assert_eq!(
        mig.compactions[0].get_generated_sst_files_total_size(),
        expected_sst_files_total_size
    );
}

async fn put_checkpoint(storage: &dyn ExternalStorage, store: u64, cp: u64) {
    let pfx = format!("v1/global_checkpoint/{}.ts", store);
    let content = futures::io::Cursor::new(cp.to_le_bytes());
    storage.write(&pfx, content.into(), 8).await.unwrap();
}

async fn put_crr_checkpoint(storage: &dyn ExternalStorage, cp: u64) {
    let content = format!(r#"{{"last_checkpoint":{}}}"#, cp).into_bytes();
    storage
        .write(
            "crr-checkpoint/resume-state.json",
            futures::io::Cursor::new(content.clone()).into(),
            content.len() as u64,
        )
        .await
        .unwrap();
}

async fn load_locks(storage: &dyn ExternalStorage) -> Vec<String> {
    storage
        .iter_prefix(LOCK_PREFIX)
        .map_ok(|v| v.key)
        .try_collect::<Vec<_>>()
        .await
        .unwrap()
}

#[tokio::test]
async fn test_v1_metadata_aborts_mixed_backup() {
    let st = TmpStorage::create();
    st.build_flush(
        "new.log",
        "v1/backupmeta/new.meta",
        gen_builder(&mut HashMap::new(), 0, 1),
    )
    .await;
    let path = "v1/backupmeta/legacy.meta";
    // The version field is absent in legacy backups and defaults to V1.
    let mut legacy = kvproto::brpb::Metadata::new();
    legacy.mut_files().push_default().set_path("old.log".into());
    let bytes = legacy.write_to_bytes().unwrap();
    let storage: Arc<dyn ExternalStorage> = st.storage().clone();
    storage
        .write(
            path,
            futures::io::Cursor::new(&bytes).into(),
            bytes.len() as u64,
        )
        .await
        .unwrap();

    let hooks = Nested(
        StorageConsistencyGuard::without_checkpoint_check(),
        SaveMeta::default(),
    );
    let err = create_compaction(st.backend())
        .run_with_storage_async(storage.clone(), hooks)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("V1"), "{err}");
    assert!(err.to_string().contains(path), "{err}");
    assert!(st.load_migrations().await.unwrap().is_empty());
    assert!(load_locks(storage.as_ref()).await.is_empty());
}

#[tokio::test]
async fn test_invalid_migration_name_releases_both_locks() {
    use crate::storage::MIGRATION_APPEND_LOCK;

    let st = TmpStorage::create();
    // The eight-byte sequence number ends inside a UTF-8 character.
    let path = "v1/migrations/0000000备份.mgrt";
    st.storage()
        .write(path, futures::io::Cursor::new(Vec::<u8>::new()).into(), 0)
        .await
        .unwrap();
    let hooks = Nested(
        StorageConsistencyGuard::without_checkpoint_check(),
        SaveMeta::default(),
    );
    let err = create_compaction(st.backend())
        .run_with_storage_async(st.storage().clone(), hooks)
        .await
        .unwrap_err();
    assert!(err.to_string().contains(path), "{err}");
    assert!(load_locks(st.storage().as_ref()).await.is_empty());
    assert!(
        !st.path()
            .join(format!("{MIGRATION_APPEND_LOCK}.WRIT"))
            .exists()
    );
    assert_eq!(st.load_migrations().await.unwrap().len(), 1);
}

#[tokio::test]
async fn test_mismatched_migration_span_aborts_compaction() {
    let st = TmpStorage::create();
    let path = "v1/backupmeta/partial.meta";
    let meta = st
        .build_flush("partial.log", path, gen_store_builders(1))
        .await;
    let physical = &meta.physical_files[0];
    let mut migration = kvproto::brpb::Migration::new();
    let edit = migration.mut_edit_meta().push_default();
    edit.set_path(path.into());
    let deletion = edit.mut_delete_logical_files().push_default();
    deletion.set_path("partial.log".into());
    deletion.set_whole_file_length(physical.size);
    let mut span = physical.files[0].id.span();
    span.length -= 1;
    deletion.mut_spans().push(span);
    crate::storage::MigrationStorageWrapper::new(st.storage().as_ref())
        .write(migration.into())
        .await
        .unwrap();

    let hooks = Nested(
        StorageConsistencyGuard::without_checkpoint_check(),
        SaveMeta::default(),
    );
    let err = create_compaction(st.backend())
        .run_with_storage_async(st.storage().clone(), hooks)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("partial.log"), "{err}");
    assert!(err.to_string().contains("length"), "{err}");
    assert_eq!(st.load_migrations().await.unwrap().len(), 1);
    assert!(load_locks(st.storage().as_ref()).await.is_empty());
}

#[tokio::test]
async fn test_empty_subcompaction_does_not_publish_checkpoint() {
    let st = TmpStorage::create();
    st.build_flush(
        "empty.log",
        "v1/backupmeta/empty.meta",
        [LogFileBuilder::new(|_| {})],
    )
    .await;
    let hooks = Nested(
        StorageConsistencyGuard::without_checkpoint_check(),
        (Checkpoint::default(), SaveMeta::default()),
    );
    let exec = create_compaction(st.backend());
    let artifacts = format!("{}/{META_OUT_REL}", exec.out_prefix);
    let err = exec
        .run_with_storage_async(st.storage().clone(), hooks)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("empty.log"), "{err}");
    assert!(st.load_subcompactions(&artifacts).await.unwrap().is_empty());
    assert!(st.load_migrations().await.unwrap().is_empty());
    assert!(load_locks(st.storage().as_ref()).await.is_empty());
}

#[tokio::test]
async fn test_invalid_physical_length_releases_lock() {
    let st = TmpStorage::create();
    let path = "v1/backupmeta/short.meta";
    let mut meta = crate::test_util::save_many_log_files(
        "short.log",
        gen_store_builders(1),
        st.storage().as_ref(),
    )
    .await
    .unwrap();
    meta.file_groups[0].length -= 1;
    let bytes = meta.write_to_bytes().unwrap();
    st.storage()
        .write(
            path,
            futures::io::Cursor::new(&bytes).into(),
            bytes.len() as u64,
        )
        .await
        .unwrap();

    let hooks = Nested(
        StorageConsistencyGuard::without_checkpoint_check(),
        SaveMeta::default(),
    );
    let err = create_compaction(st.backend())
        .run_with_storage_async(st.storage().clone(), hooks)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("short.log"), "{err}");
    assert!(st.load_migrations().await.unwrap().is_empty());
    assert!(load_locks(st.storage().as_ref()).await.is_empty());
}

#[tokio::test]
async fn test_invalid_checkpoint_batch_prevents_publication() {
    for bytes in [vec![0xff], vec![], vec![0x0a, 0x00]] {
        let st = TmpStorage::create();
        let storage: Arc<dyn ExternalStorage> = st.storage().clone();
        let mut exec = create_compaction(st.backend());
        // An empty shard would publish a migration if the bad batch were ignored.
        exec.cfg.shard = Some(ShardConfig::new(1, 1).unwrap());
        let path = format!("{}/{META_OUT_REL}/bad.cmeta", exec.out_prefix);
        storage
            .write(
                &path,
                futures::io::Cursor::new(&bytes).into(),
                bytes.len() as u64,
            )
            .await
            .unwrap();
        let hooks = Nested(
            StorageConsistencyGuard::without_checkpoint_check(),
            (Checkpoint::default(), SaveMeta::default()),
        );
        let err = exec
            .run_with_storage_async(storage.clone(), hooks)
            .await
            .unwrap_err();
        assert!(err.to_string().contains(&path), "{err}");
        assert!(st.load_migrations().await.unwrap().is_empty());
        assert!(load_locks(storage.as_ref()).await.is_empty());
    }
}

#[test]
fn test_metadata_scan_options_preserve_prefetch_limits_and_shard() {
    let mut cfg = create_compaction(StorageBackend::default()).cfg;
    cfg.prefetch_running_count = 2;
    cfg.prefetch_buffer_count = 5;
    cfg.shard = Some(ShardConfig::new(2, 3).unwrap());
    cfg.collect_epoch_hints = true;

    let options = cfg.metadata_scan_options();
    assert_eq!(options.prefetch_running_count, 2);
    assert_eq!(options.prefetch_buffer_count, 5);
    assert_eq!(options.shard, cfg.shard);
    // Only input collection needs to opt in to epoch hints.
    assert!(!options.collect_epoch_hints);
}

#[tokio::test]
async fn test_reject_zero_prefetch_before_starting() {
    struct NeverStart;
    impl ExecHooks for NeverStart {
        async fn before_metadata_scan(&mut self, _: BeforeScanCtx<'_>) -> crate::Result<()> {
            panic!("invalid prefetch counts must fail before acquiring locks");
        }
    }
    let st = TmpStorage::create();
    for (running, buffer, flag) in [
        (0, 1, "prefetch-running-count"),
        (1, 0, "prefetch-buffer-count"),
    ] {
        let mut exec = create_compaction(st.backend());
        exec.cfg.prefetch_running_count = running;
        exec.cfg.prefetch_buffer_count = buffer;
        let err = exec
            .run_with_storage_async(st.storage().clone(), NeverStart)
            .await
            .unwrap_err();
        assert!(err.to_string().contains(flag), "{err}");
    }
}

#[tokio::test]
async fn test_reject_inverted_range_before_starting() {
    let st = TmpStorage::create();
    let storage: Arc<dyn ExternalStorage> = st.storage().clone();
    put_crr_checkpoint(storage.as_ref(), 40).await;
    for until in [
        39,
        super::load_until_ts_from_checkpoint(storage.as_ref())
            .await
            .unwrap(),
    ] {
        let mut exec = create_compaction(st.backend());
        exec.cfg.from_ts = 50;
        exec.cfg.until_ts = until;
        exec.cfg.shard = Some(ShardConfig::new(1, 2).unwrap());
        exec.cfg.calculate_shift_ts = true;
        let err = exec
            .run_with_storage_async(storage.clone(), SaveMeta::default())
            .await
            .unwrap_err();
        assert!(err.to_string().contains("--from (50)"), "{err}");
        assert!(
            err.to_string().contains(&format!("--until ({until})")),
            "{err}"
        );
    }
    assert!(st.load_migrations().await.unwrap().is_empty());
}

#[tokio::test]
async fn test_collect_epoch_hints_is_opt_in() {
    for capacity in [0, 1024 * 1024] {
        for enabled in [false, true] {
            let st = TmpStorage::create();
            let files = [41, 42].map(|ts| {
                LogFileBuilder::from_iter(
                    KvGen::new([(1, 1, ts)].into_iter(), |_| vec![42]),
                    |file| {
                        file.region_start_key = Some(b"a".to_vec());
                        file.region_end_key = Some(b"z".to_vec());
                        file.region_epoches.push(Epoch {
                            version: 7,
                            conf_ver: 3,
                        });
                    },
                )
            });
            st.build_flush("data.log", "v1/backupmeta/data.meta", files)
                .await;
            let mut exec = create_compaction(st.backend());
            exec.cfg.physical_file_cache_capacity = capacity;
            let default_prefix = exec.cfg.recommended_prefix("hints");
            exec.cfg.collect_epoch_hints = enabled;
            exec.out_prefix = exec.cfg.recommended_prefix("hints");
            assert_eq!(exec.out_prefix != default_prefix, enabled);
            exec.run_with_storage_async(st.storage().clone(), SaveMeta::default())
                .await
                .unwrap();

            let migrations = st.load_migrations().await.unwrap();
            let compaction = &migrations[0].1.compactions[0];
            let comments: serde_json::Value =
                serde_json::from_str(compaction.get_comments()).unwrap();
            assert_eq!(comments["config"]["collect-epoch-hints"], enabled);
            let outputs = st.load_subcompactions(&compaction.artifacts).await.unwrap();
            assert_eq!(outputs.len(), 1);
            assert_eq!(outputs[0].get_sst_outputs().len(), 1);
            let hints = outputs[0].get_region_meta_hints();
            assert_eq!(hints.len(), usize::from(enabled));
            if enabled {
                assert_eq!(hints[0].get_start_key(), b"a");
                assert_eq!(hints[0].get_end_key(), b"z");
                assert_eq!(hints[0].get_region_epoch().version, 7);
                assert_eq!(hints[0].get_region_epoch().conf_ver, 3);
            }
        }
    }
}

#[tokio::test]
async fn test_inclusive_single_timestamp_range() {
    let st = TmpStorage::create();
    let files = [41, 42, 43].map(|ts| {
        LogFileBuilder::from_iter(KvGen::new([(1, 1, ts)].into_iter(), |_| vec![42]), |_| {})
    });
    st.build_flush("data.log", "v1/backupmeta/data.meta", files)
        .await;
    let mut exec = create_compaction(st.backend());
    exec.cfg.from_ts = 42;
    exec.cfg.until_ts = 42;
    exec.run_with_storage_async(st.storage().clone(), SaveMeta::default())
        .await
        .unwrap();
    let migrations = st.load_migrations().await.unwrap();
    assert_eq!(migrations.len(), 1);
    let c = &migrations[0].1.compactions[0];
    assert_eq!((c.input_min_ts, c.input_max_ts), (42, 42));
}

#[tokio::test]
async fn test_load_until_ts_from_checkpoint_prefers_crr_checkpoint() {
    let st = TmpStorage::create();
    let storage = st.storage().as_ref();
    put_checkpoint(storage, 1, 42).await;

    assert_eq!(
        super::load_until_ts_from_checkpoint(storage).await.unwrap(),
        42
    );

    put_crr_checkpoint(storage, 40).await;
    assert_eq!(
        super::load_until_ts_from_checkpoint(storage).await.unwrap(),
        40
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_consistency_guard() {
    let st = TmpStorage::create();
    let strg = st.storage().as_ref();
    put_checkpoint(strg, 1, 42).await;

    let mut exec = create_compaction(st.backend());
    exec.cfg.until_ts = 43;
    let c = StorageConsistencyGuard::default();
    tokio::task::block_in_place(|| exec.run(c).unwrap_err());

    let mut exec = create_compaction(st.backend());
    exec.cfg.until_ts = 41;
    let c = StorageConsistencyGuard::default();
    tokio::task::block_in_place(|| exec.run(c).unwrap());

    put_checkpoint(strg, 2, 40).await;

    let mut exec = create_compaction(st.backend());
    exec.cfg.until_ts = 41;
    let c = StorageConsistencyGuard::default();
    tokio::task::block_in_place(|| exec.run(c).unwrap());

    let mut exec = create_compaction(st.backend());
    exec.cfg.until_ts = 39;
    let c = StorageConsistencyGuard::default();
    tokio::task::block_in_place(|| exec.run(c).unwrap());

    put_checkpoint(strg, 2, 49).await;
    let mut exec = create_compaction(st.backend());
    exec.cfg.until_ts = 43;
    let c = StorageConsistencyGuard::default();
    tokio::task::block_in_place(|| exec.run(c).unwrap());
}

#[tokio::test]
async fn test_checkpoint_checked_before_shift_ts_scan() {
    let st = TmpStorage::create();
    put_checkpoint(st.storage().as_ref(), 1, 42).await;
    // The shift-ts scan would fail to parse this filename if it ran first.
    st.build_flush("a.log", "v1/backupmeta/bad.meta", gen_store_builders(1))
        .await;
    let mut exec = create_compaction(st.backend());
    exec.cfg.until_ts = 43;
    exec.cfg.calculate_shift_ts = true;
    let err = exec
        .run_with_storage_async(st.storage().clone(), StorageConsistencyGuard::default())
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("greater than the checkpoint"),
        "{err}"
    );
    assert!(load_locks(st.storage().as_ref()).await.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_consistency_guard_prefers_crr_checkpoint() {
    let st = TmpStorage::create();
    let strg = st.storage().as_ref();
    put_checkpoint(strg, 1, 49).await;
    put_crr_checkpoint(strg, 40).await;

    let mut exec = create_compaction(st.backend());
    exec.cfg.until_ts = 41;
    let c = StorageConsistencyGuard::default();
    tokio::task::block_in_place(|| exec.run(c).unwrap_err());

    let mut exec = create_compaction(st.backend());
    exec.cfg.until_ts = 39;
    let c = StorageConsistencyGuard::default();
    tokio::task::block_in_place(|| exec.run(c).unwrap());
}

#[tokio::test]
async fn test_locking() {
    let st = TmpStorage::create();
    let mut cm = HashMap::new();
    st.build_flush("0.log", "v1/backupmeta/0.meta", gen_builder(&mut cm, 0, 15))
        .await;
    put_checkpoint(st.storage().as_ref(), 1, u64::MAX).await;

    struct Blocking<F>(Option<F>);
    impl<F: Future + Unpin + 'static> ExecHooks for Blocking<F> {
        async fn after_a_subcompaction_end(
            &mut self,
            _cid: CId,
            _res: SubcompactionFinishCtx<'_>,
        ) -> crate::Result<()> {
            if let Some(fut) = self.0.take() {
                fut.await;
            }
            Ok(())
        }
    }

    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    let exec = create_compaction(st.backend());

    let (ptx, prx) = tokio::sync::oneshot::channel::<()>();
    let run = Box::pin(async move {
        ptx.send(()).unwrap();
        rx.await.unwrap();
    });

    let hooks = Nested(StorageConsistencyGuard::default(), Blocking(Some(run)));
    let hnd = tokio::task::spawn_blocking(move || exec.run(hooks));

    prx.await.unwrap();
    let l = load_locks(st.storage().as_ref()).await;
    assert_eq!(l.len(), 1, "it is {:?}", l);
    tx.send(()).unwrap();
    hnd.await.unwrap().unwrap();

    let l = load_locks(st.storage().as_ref()).await;
    assert_eq!(l.len(), 0, "it is {:?}", l);
}

#[tokio::test]
async fn test_abort_unlocking() {
    let st = TmpStorage::create();
    let mut cm = HashMap::new();
    st.build_flush("0.log", "v1/backupmeta/0.meta", gen_builder(&mut cm, 0, 15))
        .await;

    struct Abort;
    impl ExecHooks for Abort {
        async fn after_a_subcompaction_end(
            &mut self,
            _cid: CId,
            _res: SubcompactionFinishCtx<'_>,
        ) -> crate::Result<()> {
            Err(ErrorKind::Other("Journey ends here.".to_owned()))?
        }
    }

    let exec = create_compaction(st.backend());
    put_checkpoint(st.storage().as_ref(), 1, u64::MAX).await;
    let hooks = Nested(StorageConsistencyGuard::default(), Abort);

    let err = tokio::task::spawn_blocking(move || exec.run(hooks))
        .await
        .unwrap()
        .unwrap_err();
    assert!(err.to_string().contains("Journey ends here."));
    let l = load_locks(st.storage().as_ref()).await;
    assert_eq!(l.len(), 0, "it is {:?}", l);
}

#[tokio::test]
async fn test_invalid_entry_size_releases_cache_before_load() {
    use tokio::time::{Duration, timeout};

    let st = TmpStorage::create();
    let files = [41, 42].map(|ts| {
        [LogFileBuilder::from_iter(
            KvGen::new([(1, 1, ts)].into_iter(), |_| vec![42]),
            |_| {},
        )]
    });
    let mut meta = crate::test_util::save_many_logs_files("data", files, st.storage().as_ref())
        .await
        .unwrap();
    // A single entry needs at least eight bytes for its two length fields.
    meta.file_groups[0].data_files_info[0].length = 7;
    let bytes = meta.write_to_bytes().unwrap();
    st.storage()
        .write(
            "v1/backupmeta/data.meta",
            futures::io::Cursor::new(&bytes).into(),
            bytes.len() as u64,
        )
        .await
        .unwrap();

    // The collector must wait for the first worker to release its reservation
    // before it can yield the second file and the executor can drain the joins.
    let mut exec = create_compaction(st.backend());
    exec.max_concurrent_subcompaction = 3;
    exec.cfg.physical_file_cache_capacity =
        meta.file_groups[0].length.max(meta.file_groups[1].length);
    let err = timeout(
        Duration::from_secs(5),
        exec.run_with_storage_async(st.storage().clone(), SaveMeta::default()),
    )
    .await
    .expect("collector stalled waiting for cache capacity")
    .unwrap_err();
    assert!(err.to_string().contains("invalid entry size"), "{err}");
}

#[tokio::test]
async fn test_drain_reports_failure_before_slow_compaction() {
    use tokio::time::{Duration, timeout};

    let st = TmpStorage::create();
    let exec = create_compaction(st.backend());
    let failed = tokio::spawn(async { Err(ErrorKind::Other("compaction failed".into()).into()) });
    let slow = tokio::spawn(std::future::pending());
    let slow_id = slow.id();
    let mut pending = vec![failed, slow];
    let err = timeout(
        Duration::from_secs(5),
        exec.drain_compactions(
            &mut pending,
            st.storage().as_ref(),
            &mut SaveMeta::default(),
        ),
    )
    .await
    .expect("drain waited for the slow compaction")
    .unwrap_err();
    assert!(err.to_string().contains("compaction failed"), "{err}");
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].id(), slow_id);
    Execution::abort_and_drain(&mut pending).await;
}

#[tokio::test]
async fn test_read_lock_covers_migration_publication() {
    use external_storage::locking::LockExt;
    use tokio::time::{Duration, sleep, timeout};

    use crate::storage::MIGRATION_APPEND_LOCK;

    let st = TmpStorage::create();
    let storage: Arc<dyn ExternalStorage> = st.storage().clone();
    st.build_flush(
        "0.log",
        "v1/backupmeta/0.meta",
        gen_builder(&mut HashMap::new(), 0, 1),
    )
    .await;

    // Another shard holds the append lock. SaveMeta can flush the final
    // batch but cannot publish the migration until we release that lock.
    let append = storage
        .lock_for_write(MIGRATION_APPEND_LOCK, "other shard".into())
        .await
        .unwrap();
    let exec = create_compaction(st.backend());
    let artifacts = format!("{}/{}", exec.out_prefix, META_OUT_REL);
    let hooks = Nested(
        StorageConsistencyGuard::without_checkpoint_check(),
        SaveMeta::default(),
    );
    let cancel = tokio::sync::Notify::new();
    let run = exec.run_until(storage.clone(), hooks, cancel.notified().map(|_| "SIGTERM"));
    let check = async {
        while !storage
            .iter_prefix(&artifacts)
            .try_any(|item| futures::future::ready(item.key.ends_with(".cmeta")))
            .await
            .unwrap()
        {
            sleep(Duration::from_millis(10)).await;
        }
        assert!(st.load_migrations().await.unwrap().is_empty());
        // A late termination signal must not interrupt publication.
        cancel.notify_one();
        let err = storage
            .lock_for_write(LOCK_PREFIX, "truncate".into())
            .await
            .unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::AlreadyExists);
        append.unlock(storage.as_ref()).await.unwrap();
    };
    timeout(Duration::from_secs(15), async {
        let (result, ()) = tokio::join!(run, check);
        result.unwrap();
    })
    .await
    .unwrap();
    assert_eq!(st.load_migrations().await.unwrap().len(), 1);
    assert!(load_locks(storage.as_ref()).await.is_empty());
    let truncate = storage
        .lock_for_write(LOCK_PREFIX, "truncate".into())
        .await
        .unwrap();
    truncate.unlock(storage.as_ref()).await.unwrap();
}

#[tokio::test]
async fn test_drop_during_publication_finishes_before_unlock() {
    use tokio::time::{Duration, sleep, timeout};

    use crate::storage::{MIGRATION_APPEND_LOCK, MIGRATION_PREFIX, name_of_migration};

    let st = TmpStorage::create();
    let storage: Arc<dyn ExternalStorage> = st.storage().clone();
    // An empty migration has hash zero. Block the final rename until the
    // caller has dropped the execution future with both locks held.
    let target = st
        .path()
        .join(MIGRATION_PREFIX)
        .join(name_of_migration(1, &Default::default()));
    std::fs::create_dir_all(&target).unwrap();
    let append_lock = st.path().join(format!("{MIGRATION_APPEND_LOCK}.WRIT"));
    let hooks = Nested(
        StorageConsistencyGuard::without_checkpoint_check(),
        SaveMeta::default(),
    );
    let mut run =
        Box::pin(create_compaction(st.backend()).run_with_storage_async(storage.clone(), hooks));
    timeout(Duration::from_secs(10), async {
        tokio::select! {
            res = &mut run => panic!("unexpected early completion: {res:?}"),
            _ = async {
                while !append_lock.exists() {
                    tokio::task::yield_now().await;
                }
            } => (),
        }
        drop(run);
        assert_eq!(load_locks(storage.as_ref()).await.len(), 1);
        std::fs::remove_dir(&target).unwrap();
        while !load_locks(storage.as_ref()).await.is_empty() {
            sleep(Duration::from_millis(10)).await;
        }
        assert!(target.is_file());
        assert!(!append_lock.exists());
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn test_drop_before_publication_aborts_and_unlocks() {
    use tokio::{
        sync::oneshot,
        time::{Duration, timeout},
    };

    struct Wait(Option<oneshot::Sender<()>>);
    impl ExecHooks for Wait {
        async fn before_execution_started(&mut self, _: BeforeStartCtx<'_>) -> crate::Result<()> {
            self.0.take().unwrap().send(()).unwrap();
            futures::future::pending().await
        }
    }

    let st = TmpStorage::create();
    let storage: Arc<dyn ExternalStorage> = st.storage().clone();
    let (started, ready) = oneshot::channel();
    let hooks = Nested(
        StorageConsistencyGuard::without_checkpoint_check(),
        (Wait(Some(started)), SaveMeta::default()),
    );
    let mut run =
        Box::pin(create_compaction(st.backend()).run_with_storage_async(storage.clone(), hooks));
    timeout(Duration::from_secs(10), async {
        tokio::select! {
            res = &mut run => panic!("unexpected early completion: {res:?}"),
            res = ready => res.unwrap(),
        }
        drop(run);
        while !load_locks(storage.as_ref()).await.is_empty() {
            tokio::task::yield_now().await;
        }
        assert!(st.load_migrations().await.unwrap().is_empty());
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn test_nested_abort_runs_before_unlock() {
    struct FinishAfterYield(Arc<std::sync::atomic::AtomicBool>);
    impl ExecHooks for FinishAfterYield {
        async fn after_execution_finished(&mut self, cx: AfterFinishCtx<'_>) -> crate::Result<()> {
            tokio::task::yield_now().await;
            assert_eq!(load_locks(cx.storage.as_ref()).await.len(), 1);
            self.0.store(true, Ordering::SeqCst);
            Ok(())
        }
    }
    struct FailFinish;
    impl ExecHooks for FailFinish {
        async fn before_metadata_scan(&mut self, cx: BeforeScanCtx<'_>) -> crate::Result<()> {
            assert_eq!(load_locks(cx.storage).await.len(), 1);
            Ok(())
        }
        async fn after_execution_finished(&mut self, cx: AfterFinishCtx<'_>) -> crate::Result<()> {
            assert_eq!(load_locks(cx.storage.as_ref()).await.len(), 1);
            Err(ErrorKind::Other("publication failed".into()).into())
        }
        async fn on_aborted(&mut self, cx: AbortedCtx<'_>) {
            assert_eq!(load_locks(cx.storage).await.len(), 1);
        }
    }
    let st = TmpStorage::create();
    let storage: Arc<dyn ExternalStorage> = st.storage().clone();
    let finished = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let hooks = Nested(
        Some(StorageConsistencyGuard::without_checkpoint_check()),
        (FailFinish, FinishAfterYield(finished.clone())),
    );
    let err = create_compaction(st.backend())
        .run_with_storage_async(storage.clone(), hooks)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("publication failed"));
    assert!(finished.load(Ordering::SeqCst));
    assert!(load_locks(storage.as_ref()).await.is_empty());
}

#[tokio::test]
async fn test_cancel_before_publication_releases_lock() {
    struct Cancel(Arc<tokio::sync::Notify>);
    impl ExecHooks for Cancel {
        async fn before_execution_started(&mut self, cx: BeforeStartCtx<'_>) -> crate::Result<()> {
            assert_eq!(load_locks(cx.storage).await.len(), 1);
            self.0.notify_one();
            futures::future::pending().await
        }
        async fn after_execution_finished(&mut self, _: AfterFinishCtx<'_>) -> crate::Result<()> {
            panic!("cancelled execution must not publish");
        }
    }
    let st = TmpStorage::create();
    let storage: Arc<dyn ExternalStorage> = st.storage().clone();
    let cancel = Arc::new(tokio::sync::Notify::new());
    let hooks = Nested(
        StorageConsistencyGuard::without_checkpoint_check(),
        Cancel(cancel.clone()),
    );
    let err = create_compaction(st.backend())
        .run_until(storage.clone(), hooks, cancel.notified().map(|_| "Ctrl-C"))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("Ctrl-C"));
    assert!(load_locks(storage.as_ref()).await.is_empty());
}

#[tokio::test]
async fn test_filter_out_small_compactions() {
    let st = TmpStorage::create();
    let mut cm = HashMap::new();
    st.build_flush("0.log", "v1/backupmeta/0.meta", gen_builder(&mut cm, 0, 15))
        .await;

    let exec = create_compaction(st.backend());

    tokio::task::spawn_blocking(move || {
        exec.run((SkipSmallCompaction::new(27800), SaveMeta::default()))
    })
    .await
    .unwrap()
    .unwrap();

    let migs = st.load_migrations().await.unwrap();
    let c_path = &migs[0].1.compactions[0];
    let cs = st.load_subcompactions(&c_path.artifacts).await.unwrap();
    assert_eq!(cs.len(), 8, "{:?}", cs);
    for c in &cs {
        assert!(c.get_meta().get_size() >= 27800, "{:?}", c.get_meta());
    }
}

#[tokio::test]
async fn test_comments_record_execution_config_for_coverage() {
    let shard = ShardConfig::new(1, 2).unwrap();
    let store_id = (1..=16)
        .find(|&store_id| shard.contains_store_id(store_id))
        .unwrap();
    let (meta_path, log_path) = store_paths(store_id);

    let st = TmpStorage::create();
    st.build_flush(&log_path, &meta_path, gen_store_builders(store_id))
        .await;

    let mut exec = create_compaction(st.backend());
    exec.cfg.shard = Some(shard);
    exec.cfg.from_ts = 0x20;
    exec.cfg.calculate_shift_ts = true;
    exec.cfg.minimal_compaction_size = 42;
    exec.out_prefix = exec.cfg.recommended_prefix("comments_config");

    tokio::task::spawn_blocking(move || exec.run(SaveMeta::default()))
        .await
        .unwrap()
        .unwrap();

    let migs = st.load_migrations().await.unwrap();
    assert_eq!(migs.len(), 1);
    let comments = migs[0].1.compactions[0].get_comments();
    let comments: serde_json::Value = serde_json::from_str(comments).unwrap();
    let config = &comments["config"];

    assert_eq!(config["from-ts"].as_u64(), Some(0x20));
    assert_eq!(config["until-ts"].as_u64(), Some(u64::MAX));
    assert_eq!(config["shift-ts"].as_u64(), Some(0x20));
    assert_eq!(config["cal-shift-ts"].as_bool(), Some(true));
    assert_eq!(config["minimal-compaction-size"].as_u64(), Some(42));
    assert_eq!(config["shard"]["index"].as_u64(), Some(1));
    assert_eq!(config["shard"]["total"].as_u64(), Some(2));
}

#[tokio::test]
async fn test_rerun_ignores_sibling_directories() {
    let st = TmpStorage::create();
    populate_stores(&st, 1..=1).await;
    let run = |prefix: &str| {
        let mut exec = create_compaction(st.backend());
        exec.out_prefix = prefix.to_owned();
        exec.run_with_storage_async(
            st.storage().clone(),
            (Checkpoint::default(), SaveMeta::default()),
        )
    };
    run("test-output").await.unwrap();
    for dir in ["v1/migrations", "test-output/metas"] {
        std::fs::rename(st.path().join(dir), st.path().join(format!("{dir}-old"))).unwrap();
    }

    run("test-output/").await.unwrap();
    assert!(st.path().join("v1/migrations").is_dir());
    let migrations = st.load_migrations().await.unwrap();
    assert_eq!(migrations.len(), 1);
    assert_eq!(migrations[0].0, 1);
    let compaction = &migrations[0].1.compactions[0];
    assert_eq!(compaction.get_artifacts(), "test-output/metas");
    assert_eq!(compaction.get_generated_files(), "test-output/outputs");
    assert!(st.path().join(compaction.get_artifacts()).is_dir());
    assert_eq!(
        st.load_subcompactions(compaction.get_artifacts())
            .await
            .unwrap()
            .len(),
        4
    );
}

#[tokio::test]
async fn test_rerun_skips_empty_migration_only_for_committed_output() {
    for shard in [None, Some(ShardConfig::new(1, 2).unwrap())] {
        let st = TmpStorage::create();
        populate_stores(&st, 1..=6).await;
        run_exec(st.backend(), shard, "original").await;
        let committed = st.load_migrations().await.unwrap();
        assert_eq!(committed.len(), 1);
        assert!(!committed[0].1.edit_meta.is_empty());

        run_exec(st.backend(), shard, "original").await;
        assert_eq!(st.load_migrations().await.unwrap(), committed);

        // A different output still needs its own coverage record.
        run_exec(st.backend(), shard, "other").await;
        assert_eq!(st.load_migrations().await.unwrap().len(), 2);
    }
}

#[tokio::test]
async fn test_migration_stats_include_filtered_files_at_end_of_scan() {
    for capacity in [0, 1024 * 1024] {
        for (until_ts, filtered, emitted) in [(40, 3, 0), (42, 1, 1)] {
            let st = TmpStorage::create();
            let file = |ts| {
                LogFileBuilder::from_iter(
                    KvGen::new([(1, 1, ts)].into_iter(), |_| vec![42]),
                    |_| {},
                )
            };
            let mut meta = crate::test_util::save_many_logs_files(
                "data",
                [vec![file(41), file(42)], vec![file(43)]],
                st.storage().as_ref(),
            )
            .await
            .unwrap();
            // The second input pushes the first group over the threshold
            // before the collector reads the filtered tail.
            // Skip execution so the synthetic size is only used for scheduling.
            meta.file_groups[0].data_files_info[0].length = (128 << 20) - 1;
            let bytes = meta.write_to_bytes().unwrap();
            st.storage()
                .write(
                    "v1/backupmeta/data.meta",
                    futures::io::Cursor::new(&bytes).into(),
                    bytes.len() as u64,
                )
                .await
                .unwrap();

            let mut exec = create_compaction(st.backend());
            exec.cfg.until_ts = until_ts;
            exec.cfg.physical_file_cache_capacity = capacity;
            let hooks = (SkipSmallCompaction::new(u64::MAX), SaveMeta::default());
            exec.run_with_storage_async(st.storage().clone(), hooks)
                .await
                .unwrap();

            let migs = st.load_migrations().await.unwrap();
            let stats: serde_json::Value =
                serde_json::from_str(migs[0].1.compactions[0].get_comments()).unwrap();
            assert_eq!(stats["load-meta-stat"]["meta-files-in"], 1);
            assert_eq!(stats["load-meta-stat"]["logical-data-files-in"], 3);
            let collect = &stats["collect-subcompactions-stat"];
            assert_eq!(collect["files-filtered-out"], filtered);
            assert_eq!(collect["compactions-out"], emitted);
            assert_eq!(collect["files-in"], 3 - filtered);
        }
    }
}

#[tokio::test]
async fn test_empty_unsharded_interval_records_coverage() {
    let st = TmpStorage::create();
    let mut exec = create_compaction(st.backend());
    exec.cfg.from_ts = 20;
    exec.cfg.until_ts = 40;
    exec.cfg.calculate_shift_ts = true;
    exec.run_with_storage_async(st.storage().clone(), SaveMeta::default())
        .await
        .unwrap();

    let migs = st.load_migrations().await.unwrap();
    assert_eq!(migs.len(), 1);
    let mig = &migs[0].1;
    assert!(mig.edit_meta.is_empty());
    assert_eq!(mig.compactions.len(), 1);
    let comments: serde_json::Value =
        serde_json::from_str(mig.compactions[0].get_comments()).unwrap();
    let config = &comments["config"];
    assert_eq!(config["from-ts"], 20);
    assert_eq!(config["until-ts"], 40);
    assert_eq!(config["cal-shift-ts"], true);
    assert_eq!(config["minimal-compaction-size"], 0);
    assert!(config["shard"].is_null());
}

#[tokio::test]
async fn test_empty_execution_still_writes_migration_with_comments() {
    let st = TmpStorage::create();
    let mut exec = create_compaction(st.backend());
    exec.cfg.shard = Some(ShardConfig::new(1, 2).unwrap());
    exec.cfg.from_ts = 0x20;
    exec.cfg.until_ts = 0x80;
    exec.cfg.calculate_shift_ts = true;
    exec.cfg.minimal_compaction_size = 42;
    exec.out_prefix = exec.cfg.recommended_prefix("empty_comments_config");

    tokio::task::spawn_blocking(move || exec.run(SaveMeta::default()))
        .await
        .unwrap()
        .unwrap();

    let migs = st.load_migrations().await.unwrap();
    assert_eq!(migs.len(), 1);
    let mig = &migs[0].1;
    assert!(mig.edit_meta.is_empty());
    assert_eq!(mig.compactions.len(), 1);

    let compaction = &mig.compactions[0];
    assert_eq!(compaction.get_generated_cmeta_files_total_size(), 0);
    assert_eq!(compaction.get_generated_sst_files_total_size(), 0);

    let comments: serde_json::Value = serde_json::from_str(compaction.get_comments()).unwrap();
    let config = &comments["config"];
    assert_eq!(config["from-ts"].as_u64(), Some(0x20));
    assert_eq!(config["until-ts"].as_u64(), Some(0x80));
    assert_eq!(config["shift-ts"].as_u64(), Some(0x20));
    assert_eq!(config["cal-shift-ts"].as_bool(), Some(true));
    assert_eq!(config["minimal-compaction-size"].as_u64(), Some(42));
    assert_eq!(config["shard"]["index"].as_u64(), Some(1));
    assert_eq!(config["shard"]["total"].as_u64(), Some(2));
}

#[tokio::test]
async fn test_empty_migration_does_not_scan_backup_metadata() {
    let st = TmpStorage::create();
    let bad_meta = vec![0xFF];
    st.storage()
        .write(
            "v1/backupmeta/bad.meta",
            futures::io::Cursor::new(bad_meta.clone()).into(),
            bad_meta.len() as u64,
        )
        .await
        .unwrap();

    let mut exec = create_compaction(st.backend());
    exec.cfg.shard = Some(ShardConfig::new(1, 2).unwrap());
    let storage: Arc<dyn ExternalStorage> = st.storage().clone();
    let handle = tokio::runtime::Handle::current();
    let mut save_meta = SaveMeta::default();

    save_meta
        .before_execution_started(BeforeStartCtx {
            async_rt: &handle,
            this: &exec,
            meta_count: 1,
            storage: &storage,
        })
        .await
        .unwrap();
    save_meta
        .after_execution_finished(AfterFinishCtx {
            async_rt: &handle,
            this: &exec,
            storage: &storage,
            load_stat_diff: &Default::default(),
            collect_compaction_stat_diff: &Default::default(),
        })
        .await
        .unwrap();

    let migs = st.load_migrations().await.unwrap();
    assert_eq!(migs.len(), 1);
    assert!(migs[0].1.edit_meta.is_empty());
    assert_eq!(migs[0].1.compactions.len(), 1);
}

#[tokio::test]
async fn test_store_id_path_validation_only_runs_in_shard_mode() {
    let log_path = "v1/20260320/12/7/7100-00000000-0000-0000-0000-000000000042.log";
    let meta_path = "v1/backupmeta/not_backupmeta_format.meta";
    let shard = ShardConfig::new(1, 2).unwrap();

    let st_unsharded = TmpStorage::create();
    st_unsharded
        .build_flush(log_path, meta_path, gen_store_builders(7))
        .await;
    run_exec(st_unsharded.backend(), None, "sharding_bad_store_id_path").await;

    let st_sharded = TmpStorage::create();
    st_sharded
        .build_flush(log_path, meta_path, gen_store_builders(7))
        .await;
    let err = run_exec_err(st_sharded.backend(), shard, "sharding_bad_store_id_path").await;
    assert!(
        err.kind
            .to_string()
            .contains("cannot parse backup metadata path")
    );
    assert!(err.kind.to_string().contains(meta_path));
}

#[tokio::test]
async fn test_sharding_rejects_path_and_metadata_store_id_mismatch() {
    let shard = ShardConfig::new(1, 2).unwrap();
    let store_id = (1..=16)
        .find(|&store_id| shard.contains_store_id(store_id))
        .unwrap();
    let (meta_path, log_path) = store_paths(store_id);

    let st = TmpStorage::create();
    st.build_flush(&log_path, &meta_path, gen_store_builders(store_id))
        .await;
    set_metadata_store_id(&st, &meta_path, store_id + 1).await;

    let err = run_exec_err(st.backend(), shard, "sharding_store_id_mismatch").await;
    assert!(
        err.kind
            .to_string()
            .contains("backup metadata store id mismatch")
    );
}

#[tokio::test]
async fn test_both_metadata_scans_use_inclusive_shifted_window() {
    use engine_traits::{CF_DEFAULT, CF_WRITE};

    let st = TmpStorage::create();
    let path = |ts: u64| {
        format!(
            "v1/backupmeta/{ts:016X}0000000000000001-d0000000000000028l{ts:016X}u{ts:016X}.meta"
        )
    };
    // Either scan would fail if it tried to read these out-of-range objects.
    for ts in [39, 61] {
        st.storage()
            .write(&path(ts), futures::io::Cursor::new(vec![0xff]).into(), 1)
            .await
            .unwrap();
    }
    // The write at the upper bound pulls the default CF lower bound back to 40.
    for (ts, cf) in [(40, CF_DEFAULT), (60, CF_WRITE)] {
        let mut file = LogFileBuilder::new(|file| file.cf = cf);
        file.add_encoded(&crate::test_util::sow((1, 1, ts)), b"value");
        st.build_flush(&format!("{ts}.log"), &path(ts), [file])
            .await;
    }
    let mut exec = create_compaction(st.backend());
    exec.cfg.from_ts = 50;
    exec.cfg.until_ts = 60;
    exec.cfg.calculate_shift_ts = true;
    exec.run_with_storage_async(st.storage().clone(), SaveMeta::default())
        .await
        .unwrap();
    let migrations = st.load_migrations().await.unwrap();
    let edits = meta_edits_by_path(&migrations[0].1);
    assert_eq!(edits.len(), 2);
    for ts in [40, 60] {
        assert!(edits[&path(ts)].destruct_self);
    }
}

#[tokio::test]
async fn test_sharding_skips_non_matching_meta_before_reading() {
    let shard = ShardConfig::new(1, 2).unwrap();
    let mut included_store_id = None;
    let mut excluded_store_id = None;
    for store_id in 1..=16 {
        if shard.contains_store_id(store_id) {
            included_store_id.get_or_insert(store_id);
        } else {
            excluded_store_id.get_or_insert(store_id);
        }
        if included_store_id.is_some() && excluded_store_id.is_some() {
            break;
        }
    }

    let included_store_id = included_store_id.unwrap();
    let excluded_store_id = excluded_store_id.unwrap();
    let (good_meta_path, good_log_path) = store_paths(included_store_id);
    let (bad_meta_path, _) = store_paths(excluded_store_id);

    let st = TmpStorage::create();
    st.build_flush(
        &good_log_path,
        &good_meta_path,
        gen_store_builders(included_store_id),
    )
    .await;
    st.storage()
        .write(
            &bad_meta_path,
            futures::io::Cursor::new(vec![0xFF]).into(),
            1,
        )
        .await
        .unwrap();

    run_exec(
        st.backend(),
        Some(shard),
        "sharding_skip_non_matching_meta_before_reading",
    )
    .await;
    assert!(!st.load_migrations().await.unwrap().is_empty());
}

#[tokio::test]
async fn test_sharding_by_store_and_union_matches_unsharded() {
    let st_sharded = TmpStorage::create();
    let st_unsharded = TmpStorage::create();

    let meta_path_to_store_id = populate_stores(&st_sharded, 1..=6u64).await;
    let _ = populate_stores(&st_unsharded, 1..=6u64).await;

    let shard1 = ShardConfig::new(1, 2).unwrap();
    let shard2 = ShardConfig::new(2, 2).unwrap();

    let out_prefix1 = run_exec(st_sharded.backend(), Some(shard1), "sharding_test").await;
    let out_prefix2 = run_exec(st_sharded.backend(), Some(shard2), "sharding_test").await;

    assert_ne!(out_prefix1, out_prefix2);

    let mut mig_by_out_prefix = load_migrations_by_out_prefix(&st_sharded).await;
    assert_eq!(mig_by_out_prefix.len(), 2);

    let mig1 = mig_by_out_prefix
        .remove(&out_prefix1)
        .expect("missing shard1 migration");
    let mig2 = mig_by_out_prefix
        .remove(&out_prefix2)
        .expect("missing shard2 migration");
    assert!(mig_by_out_prefix.is_empty());

    for (mig, include_shard, exclude_shard) in [(&mig1, shard1, shard2), (&mig2, shard2, shard1)] {
        for edit in &mig.edit_meta {
            let store_id = *meta_path_to_store_id
                .get(edit.get_path())
                .expect("unknown meta edit path");
            assert!(include_shard.contains_store_id(store_id));
            assert!(!exclude_shard.contains_store_id(store_id));
        }
    }

    let out_prefix_all = run_exec(st_unsharded.backend(), None, "sharding_test").await;
    let mut mig_by_out_prefix_all = load_migrations_by_out_prefix(&st_unsharded).await;
    assert_eq!(mig_by_out_prefix_all.len(), 1);
    let mig_all = mig_by_out_prefix_all
        .remove(&out_prefix_all)
        .expect("missing unsharded migration");

    let mut union = meta_edits_by_path(&mig1);
    for (path, edit) in meta_edits_by_path(&mig2) {
        let prev = union.insert(path.clone(), edit);
        assert!(prev.is_none(), "duplicate meta edit for {}", path);
    }
    let expected = meta_edits_by_path(&mig_all);

    assert_eq!(union.len(), expected.len());
    for (path, expected_edit) in expected {
        let union_edit = union.get(&path).unwrap();
        assert_eq!(union_edit.destruct_self, expected_edit.destruct_self);
        assert_eq!(
            union_edit.all_data_files_compacted,
            expected_edit.all_data_files_compacted
        );
        assert_eq!(hash_meta_edit(union_edit), hash_meta_edit(&expected_edit));
    }
}
