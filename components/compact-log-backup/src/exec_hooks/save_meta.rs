// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.
use std::{
    sync::{Arc, Mutex},
    time::Instant,
};

use chrono::Local;
pub use engine_traits::SstCompressionType;
use external_storage::{ExternalStorage, UnpinReader};
use futures::{
    future::TryFutureExt,
    io::Cursor,
    stream::{self, StreamExt, TryStreamExt},
};
use kvproto::brpb;
use protobuf::Message;
use tikv_util::{
    info,
    stream::{JustRetry, retry},
};
use tokio::task::JoinSet;
use uuid::Uuid;

use super::CollectStatistic;
use crate::{
    ErrorKind,
    compaction::{Input, META_OUT_REL, SST_OUT_REL, Subcompaction, meta::CompactionRunInfoBuilder},
    errors::Result,
    execute::{
        ExecutionConfig,
        hooking::{
            AbortedCtx, AfterFinishCtx, BeforeStartCtx, CId, ExecHooks, SkipReason,
            SubcompactionFinishCtx, SubcompactionSkippedCtx, SubcompactionStartCtx,
        },
    },
    statistic::{CompactLogBackupConfig, CompactLogBackupShard, CompactLogBackupStatistic},
    storage::{MigrationStorageWrapper, directory_prefix, read_metadata_with_retry},
};

const CHECKPOINT_META_LOAD_CONCURRENCY: usize = 16;

/// Save the metadata to external storage after every subcompaction. After
/// everything done, it saves the whole compaction to a "migration" that can be
/// read by the BR CLI.
///
/// This is an essential plugin for real-world compacting, as single SST cannot
/// be restored.
///
/// "But why not just save the metadata of compaction in
/// [`SubcompactionExec`](crate::compaction::exec::SubcompactionExec)?"
///
/// First, As the hook system isn't exposed to end user, whether inlining this
/// is transparent to them -- they won't mistakely forget to add this hook and
/// ruin everything.
///
/// Also this make `SubcompactionExec` standalone, it will be easier to test.
///
/// The most important is, the hook knows metadata crossing subcompactions,
/// we can then optimize the arrangement of subcompactions (say, batching
/// subcompactoins), and save the final result in a single migration.
/// While [`SubcompactionExec`](crate::compaction::exec::SubcompactionExec)
/// knows only the subcompaction it handles, it is impossible to do such
/// optimizations.
pub struct SaveMeta {
    collector: CompactionRunInfoBuilder,
    stats: CollectStatistic,
    begin: chrono::DateTime<Local>,
    meta_writer: Option<MetaBatchWriter>,
    batch_cfg: BatchConfig,
    checkpointed_file_sizes: Option<CheckpointedFileSizes>,
}

impl Default for SaveMeta {
    fn default() -> Self {
        Self {
            collector: Default::default(),
            stats: Default::default(),
            begin: Local::now(),
            meta_writer: None,
            batch_cfg: BatchConfig::default(),
            checkpointed_file_sizes: None,
        }
    }
}

#[derive(Clone, Copy)]
struct BatchConfig {
    max_subcompactions_per_batch: usize,
    target_bytes_per_batch: usize,
}

impl Default for BatchConfig {
    fn default() -> Self {
        Self {
            max_subcompactions_per_batch: 128,
            target_bytes_per_batch: 4 * 1024 * 1024,
        }
    }
}

struct MetaBatchWriter {
    storage: Arc<dyn ExternalStorage>,
    // At most one upload runs while the next batch accumulates.
    pending: JoinSet<Result<u64>>,
    artifacts_dir: String,
    run_id: String,
    next_batch_seq: u64,
    buffer: brpb::LogFileSubcompactions,
    cfg: BatchConfig,
    generated_cmeta_files_total_size: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct CheckpointInput {
    pub path: String,
    pub offset: u64,
    pub length: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct CheckpointedSubcompaction {
    pub inputs: Vec<CheckpointInput>,
}

#[derive(Default)]
pub(crate) struct LoadedCheckpointedSubcompactions {
    pub subcompactions: Vec<CheckpointedSubcompaction>,
    pub cmeta_files_total_size: u64,
    pub sst_files_total_size: u64,
}

#[derive(Clone, Copy, Default)]
pub struct CheckpointedFileSizesSnapshot {
    pub cmeta_files_total_size: u64,
    pub sst_files_total_size: u64,
}

#[derive(Clone, Default)]
pub struct CheckpointedFileSizes(Arc<Mutex<CheckpointedFileSizesSnapshot>>);

impl CheckpointedFileSizes {
    pub fn snapshot(&self) -> CheckpointedFileSizesSnapshot {
        *self.0.lock().unwrap()
    }

    pub(crate) fn set(&self, loaded: &LoadedCheckpointedSubcompactions) {
        *self.0.lock().unwrap() = CheckpointedFileSizesSnapshot {
            cmeta_files_total_size: loaded.cmeta_files_total_size,
            sst_files_total_size: loaded.sst_files_total_size,
        };
    }
}

impl CheckpointInput {
    fn from_input(input: &Input) -> Self {
        Self {
            path: input.id.physical.name.to_string(),
            offset: input.id.offset,
            length: input.id.length,
        }
    }
}

impl CheckpointedSubcompaction {
    pub(crate) fn new(mut inputs: Vec<CheckpointInput>) -> Self {
        inputs.sort_unstable();
        Self { inputs }
    }

    pub(crate) fn from_subcompaction(subcompaction: &Subcompaction) -> Self {
        Self::new(
            subcompaction
                .inputs
                .iter()
                .map(CheckpointInput::from_input)
                .collect(),
        )
    }

    fn from_meta(subcompaction: &brpb::LogFileSubcompaction) -> Self {
        Self::new(
            subcompaction
                .get_meta()
                .get_sources()
                .iter()
                .flat_map(|source| {
                    source.get_spans().iter().map(move |span| CheckpointInput {
                        path: source.get_path().to_owned(),
                        offset: span.offset,
                        length: span.length,
                    })
                })
                .collect(),
        )
    }
}

pub(super) fn final_artifacts_prefix(out_prefix: &str) -> String {
    format!("{}{META_OUT_REL}", directory_prefix(out_prefix))
}

async fn list_subcompaction_meta_keys(
    storage: &dyn ExternalStorage,
    artifacts_prefix: &str,
) -> Result<Vec<String>> {
    let mut stream = storage.iter_prefix(&directory_prefix(artifacts_prefix));
    let mut keys = Vec::new();
    while let Some(item) = stream.try_next().await? {
        if item.key.ends_with(".cmeta") {
            keys.push(item.key);
        }
    }
    keys.sort();
    Ok(keys)
}

async fn load_checkpointed_subcompaction_meta(
    storage: &dyn ExternalStorage,
    key: String,
) -> Result<LoadedCheckpointedSubcompactions> {
    // BR reads the entire artifacts directory. Ignoring a bad batch here
    // would publish a migration that still points at the unreadable file.
    let content = read_metadata_with_retry(|| storage.read(&key))
        .await
        .map_err(|err| crate::Error::from(err).message(format_args!("reading checkpoint {key}")))?;
    let metas = protobuf::parse_from_bytes::<brpb::LogFileSubcompactions>(&content)
        .map_err(|err| crate::Error::from(err).message(format_args!("parsing checkpoint {key}")))?;
    // Empty bytes decode successfully as a default protobuf message.
    if metas.subcompactions.is_empty() {
        return Err(ErrorKind::Other(format!("empty checkpoint batch {key}")).into());
    }

    let mut loaded = LoadedCheckpointedSubcompactions {
        cmeta_files_total_size: content.len() as u64,
        ..Default::default()
    };
    for subcompaction in &metas.subcompactions {
        if !subcompaction.has_meta() || subcompaction.get_sst_outputs().is_empty() {
            return Err(ErrorKind::Other(format!(
                "missing subcompaction metadata or SST outputs in checkpoint {key}"
            ))
            .into());
        }
        loaded.sst_files_total_size += subcompaction
            .get_sst_outputs()
            .iter()
            .map(|file| file.get_size())
            .sum::<u64>();
        loaded
            .subcompactions
            .push(CheckpointedSubcompaction::from_meta(subcompaction));
    }
    Ok(loaded)
}

pub(crate) async fn load_checkpointed_subcompactions(
    storage: &dyn ExternalStorage,
    artifacts_prefix: &str,
) -> Result<LoadedCheckpointedSubcompactions> {
    let mut loaded = LoadedCheckpointedSubcompactions::default();
    let mut metas = stream::iter(list_subcompaction_meta_keys(storage, artifacts_prefix).await?)
        .map(|key| load_checkpointed_subcompaction_meta(storage, key))
        .buffer_unordered(CHECKPOINT_META_LOAD_CONCURRENCY);
    while let Some(meta) = metas.try_next().await? {
        loaded.cmeta_files_total_size += meta.cmeta_files_total_size;
        loaded.sst_files_total_size += meta.sst_files_total_size;
        loaded.subcompactions.extend(meta.subcompactions);
    }
    Ok(loaded)
}

impl MetaBatchWriter {
    fn new(storage: Arc<dyn ExternalStorage>, out_prefix: &str, cfg: BatchConfig) -> Self {
        Self {
            storage,
            pending: JoinSet::new(),
            artifacts_dir: final_artifacts_prefix(out_prefix),
            run_id: Uuid::new_v4().to_string(),
            next_batch_seq: 0,
            buffer: brpb::LogFileSubcompactions::new(),
            cfg,
            generated_cmeta_files_total_size: 0,
        }
    }

    fn should_flush(&self, current_bytes: usize) -> bool {
        self.buffer.subcompactions.len() >= self.cfg.max_subcompactions_per_batch
            || current_bytes >= self.cfg.target_bytes_per_batch
    }

    async fn write_bytes(storage: &dyn ExternalStorage, key: &str, bytes: &[u8]) -> Result<()> {
        retry(|| async {
            let reader = UnpinReader(Box::new(Cursor::new(bytes)));
            storage
                .write(key, reader, bytes.len() as _)
                .map_err(JustRetry)
                .await
        })
        .await
        .map_err(|err| err.0)?;
        Ok(())
    }

    async fn append_and_flush_if_needed(
        &mut self,
        subcompaction_meta: brpb::LogFileSubcompaction,
    ) -> Result<()> {
        self.buffer.mut_subcompactions().push(subcompaction_meta);
        let current_bytes = self.buffer.compute_size();
        if self.should_flush(current_bytes as usize) {
            self.flush().await?;
        }
        Ok(())
    }

    async fn wait_pending(&mut self) -> Result<()> {
        if let Some(result) = self.pending.join_next().await {
            self.generated_cmeta_files_total_size += result.map_err(|err| {
                ErrorKind::Other(format!("cmeta upload task join error: {err}"))
            })??;
        }
        Ok(())
    }

    async fn flush(&mut self) -> Result<()> {
        if self.buffer.subcompactions.is_empty() {
            return Ok(());
        }
        self.wait_pending().await?;
        let bytes = self.buffer.write_to_bytes()?;
        let batch_id = format!("{}_{}", self.run_id, self.next_batch_seq);
        let batch_file_name = format!("batch_{}.cmeta", batch_id);
        let batch_key = format!("{}/{}", self.artifacts_dir, batch_file_name);
        let storage = Arc::clone(&self.storage);
        self.pending.spawn(async move {
            Self::write_bytes(storage.as_ref(), &batch_key, &bytes)
                .await
                .map_err(|err| err.message(format_args!("writing checkpoint {batch_key}")))?;
            Ok(bytes.len() as u64)
        });

        self.next_batch_seq += 1;
        self.buffer = brpb::LogFileSubcompactions::new();
        Ok(())
    }

    async fn finish(&mut self) -> Result<u64> {
        self.flush().await?;
        // An exact batch boundary leaves an empty buffer but a pending upload.
        self.wait_pending().await?;
        Ok(self.generated_cmeta_files_total_size)
    }
}

impl SaveMeta {
    #[cfg(test)]
    pub(crate) fn with_batch_limits(
        mut self,
        max_subcompactions_per_batch: usize,
        target_bytes_per_batch: usize,
    ) -> Self {
        self.batch_cfg = BatchConfig {
            max_subcompactions_per_batch: max_subcompactions_per_batch.max(1),
            target_bytes_per_batch: target_bytes_per_batch.max(1),
        };
        self
    }

    pub fn with_checkpointed_file_sizes(mut self, file_sizes: CheckpointedFileSizes) -> Self {
        self.checkpointed_file_sizes = Some(file_sizes);
        self
    }

    fn comments(&self, cfg: &ExecutionConfig) -> String {
        let now = Local::now();
        let config = CompactLogBackupConfig {
            from_ts: cfg.from_ts,
            until_ts: cfg.until_ts,
            shift_ts: cfg.shift_ts,
            cal_shift_ts: cfg.calculate_shift_ts,
            collect_epoch_hints: cfg.collect_epoch_hints,
            minimal_compaction_size: cfg.minimal_compaction_size,
            shard: cfg.shard.map(|shard| CompactLogBackupShard {
                index: shard.index,
                total: shard.total,
            }),
        };
        let stat = CompactLogBackupStatistic {
            start_time: self.begin,
            end_time: now,
            time_taken: (now - self.begin).to_std().unwrap_or_default(),
            exec_by: tikv_util::sys::hostname().unwrap_or_default(),
            config,

            load_stat: self.stats.load_stat.clone(),
            subcompact_stat: self.stats.compact_stat.clone(),
            load_meta_stat: self.stats.load_meta_stat.clone(),
            collect_subcompactions_stat: self.stats.collect_stat.clone(),
            prometheus: Default::default(),
        };
        serde_json::to_string(&stat).unwrap_or_else(|err| format!("ERR DURING MARSHALING: {}", err))
    }

    fn generated_file_sizes(
        &self,
        new_cmeta_files_total_size: u64,
    ) -> CheckpointedFileSizesSnapshot {
        let checkpointed = self
            .checkpointed_file_sizes
            .as_ref()
            .map(CheckpointedFileSizes::snapshot)
            .unwrap_or_default();
        CheckpointedFileSizesSnapshot {
            cmeta_files_total_size: checkpointed.cmeta_files_total_size
                + new_cmeta_files_total_size,
            sst_files_total_size: checkpointed.sst_files_total_size
                + self.stats.compact_stat.physical_bytes_out,
        }
    }
}

impl ExecHooks for SaveMeta {
    async fn before_execution_started(&mut self, cx: BeforeStartCtx<'_>) -> Result<()> {
        self.begin = Local::now();
        self.meta_writer = Some(MetaBatchWriter::new(
            Arc::clone(cx.storage),
            &cx.this.out_prefix,
            self.batch_cfg,
        ));

        let meta = self.collector.mut_meta();
        meta.set_name(cx.this.gen_name());
        meta.set_compaction_from_ts(cx.this.cfg.from_ts);
        meta.set_compaction_until_ts(cx.this.cfg.until_ts);
        meta.set_artifacts(final_artifacts_prefix(&cx.this.out_prefix));
        meta.set_generated_files(format!(
            "{}{SST_OUT_REL}",
            directory_prefix(&cx.this.out_prefix)
        ));
        Ok(())
    }

    fn before_a_subcompaction_start(&mut self, _cid: CId, c: SubcompactionStartCtx<'_>) {
        self.stats
            .update_collect_compaction_stat(c.collect_compaction_stat_diff);
        self.stats.update_load_meta_stat(c.load_stat_diff);
    }

    async fn on_subcompaction_skipped(&mut self, cx: SubcompactionSkippedCtx<'_>) {
        if cx.reason == SkipReason::AlreadyDone {
            self.collector.add_origin_subcompaction(cx.subc);
        }
    }

    async fn after_a_subcompaction_end(
        &mut self,
        _cid: CId,
        cx: SubcompactionFinishCtx<'_>,
    ) -> Result<()> {
        self.collector.add_subcompaction(cx.result);
        self.stats.update_subcompaction(cx.result);

        let writer = self.meta_writer.as_mut().ok_or_else(|| {
            crate::Error::from(ErrorKind::Other(
                "SaveMeta: meta writer hasn't been initialized".to_owned(),
            ))
        })?;
        writer
            .append_and_flush_if_needed(cx.result.meta.clone())
            .await
    }

    async fn on_aborted(&mut self, _cx: AbortedCtx<'_>) {
        if let Some(writer) = self.meta_writer.as_mut() {
            writer.pending.shutdown().await;
        }
    }

    async fn after_execution_finished(&mut self, cx: AfterFinishCtx<'_>) -> Result<()> {
        self.stats.update_load_meta_stat(cx.load_stat_diff);
        self.stats
            .update_collect_compaction_stat(cx.collect_compaction_stat_diff);
        let collector_is_empty = self.collector.is_empty();
        if collector_is_empty {
            let artifacts = final_artifacts_prefix(&cx.this.out_prefix);
            let migrations = MigrationStorageWrapper::new(cx.storage.as_ref())
                .load()
                .await?;
            if migrations
                .iter()
                .flat_map(|m| m.get_compactions())
                .any(|c| c.get_artifacts() == artifacts)
            {
                info!("Migration already committed."; "artifacts" => artifacts);
                return Ok(());
            }
            info!("No subcompactions matched. Saving an empty migration.");
        }
        let generated_cmeta_files_total_size = if let Some(writer) = self.meta_writer.as_mut() {
            writer.finish().await?
        } else {
            0
        };

        let comments = self.comments(&cx.this.cfg);
        let generated_file_sizes = self.generated_file_sizes(generated_cmeta_files_total_size);
        let meta = self.collector.mut_meta();
        meta.set_generated_cmeta_files_total_size(generated_file_sizes.cmeta_files_total_size);
        meta.set_generated_sst_files_total_size(generated_file_sizes.sst_files_total_size);
        meta.set_comments(comments);
        let begin = Instant::now();
        if collector_is_empty {
            self.collector
                .write_empty_migration(cx.storage.as_ref())
                .await?;
        } else {
            self.collector
                .write_migration(cx.storage, cx.this.cfg.metadata_scan_options())
                .await?;
        }
        info!("Migration written."; "duration" => ?begin.elapsed());
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use futures::FutureExt;

    use super::{
        AbortedCtx, BatchConfig, ExecHooks, MetaBatchWriter, SaveMeta,
        load_checkpointed_subcompaction_meta,
    };
    use crate::{ErrorKind, test_util::TmpStorage};

    #[tokio::test]
    async fn test_upload_overlaps_only_one_batch() {
        let st = TmpStorage::create();
        let cfg = BatchConfig {
            max_subcompactions_per_batch: 2,
            ..Default::default()
        };
        let mut writer = MetaBatchWriter::new(st.storage().clone(), "test-output", cfg);
        // On this single-thread runtime the upload cannot run until we yield.
        // Filling the first batch and starting the next must not yield.
        for _ in 0..3 {
            writer
                .append_and_flush_if_needed(Default::default())
                .now_or_never()
                .expect("waited for the first upload too early")
                .unwrap();
        }
        assert_eq!(writer.pending.len(), 1);
        assert_eq!(writer.generated_cmeta_files_total_size, 0);
        {
            let fourth = writer.append_and_flush_if_needed(Default::default());
            tokio::pin!(fourth);
            assert!(futures::poll!(&mut fourth).is_pending());
            fourth.await.unwrap();
        }
        let first_size = writer.generated_cmeta_files_total_size;
        assert!(first_size > 0);
        assert_eq!(writer.pending.len(), 1);
        assert_eq!(writer.finish().await.unwrap(), 2 * first_size);
        assert!(writer.pending.is_empty());
        assert_eq!(
            st.load_subcompactions(&writer.artifacts_dir)
                .await
                .unwrap()
                .len(),
            4
        );
    }

    #[tokio::test]
    async fn test_failed_upload_stops_next_batch_and_finish() {
        let st = TmpStorage::create();
        for buffered in [false, true] {
            let mut writer =
                MetaBatchWriter::new(st.storage().clone(), "test-output", Default::default());
            writer
                .pending
                .spawn(async { Err(ErrorKind::Other("upload failed".into()).into()) });
            if buffered {
                writer
                    .append_and_flush_if_needed(Default::default())
                    .await
                    .unwrap();
            }
            let err = writer.finish().await.unwrap_err();
            assert!(err.to_string().contains("upload failed"), "{err}");
            assert_eq!(writer.generated_cmeta_files_total_size, 0);
            assert_eq!(writer.next_batch_seq, 0);
            assert!(writer.pending.is_empty());
        }
    }

    #[tokio::test]
    async fn test_abort_drains_pending_upload() {
        let st = TmpStorage::create();
        let mut writer =
            MetaBatchWriter::new(st.storage().clone(), "test-output", Default::default());
        let upload = writer.pending.spawn(std::future::pending());
        writer
            .append_and_flush_if_needed(Default::default())
            .await
            .unwrap();
        // Simulate cancellation while waiting for the previous batch.
        assert!(writer.flush().now_or_never().is_none());
        let mut hook = SaveMeta {
            meta_writer: Some(writer),
            ..Default::default()
        };
        hook.on_aborted(AbortedCtx {
            storage: st.storage().as_ref(),
            err: &ErrorKind::Other("cancelled".into()).into(),
        })
        .await;
        assert!(upload.is_finished());
        assert!(hook.meta_writer.unwrap().pending.is_empty());
    }

    #[tokio::test]
    async fn test_missing_checkpoint_batch_reports_path() {
        let st = TmpStorage::create();
        let key = "test-output/metas/missing.cmeta";
        let Err(err) =
            load_checkpointed_subcompaction_meta(st.storage().as_ref(), key.into()).await
        else {
            panic!("missing checkpoint batch was accepted");
        };
        assert!(matches!(err.kind, ErrorKind::Io(_)));
        assert!(err.to_string().contains(key), "{err}");
    }
}
