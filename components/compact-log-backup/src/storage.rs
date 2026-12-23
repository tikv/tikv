// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.
use std::{
    borrow::Cow,
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    future::Future,
    io,
    path::Path,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll, ready},
};

use cloud::blob::read_to_end;
use derive_more::Display;
use engine_traits::CfName;
use external_storage::{BlobObject, ExternalStorage, UnpinReader};
use futures::{
    future::{FusedFuture, FutureExt, TryFutureExt},
    io::{AsyncRead, Cursor},
    stream::{Fuse, FusedStream, LocalBoxStream, StreamExt, TryStreamExt},
};
use kvproto::{
    brpb::{self, DataFileInfo, FileType, MetaEdit, Metadata, Migration},
    metapb::RegionEpoch,
};
use prometheus::core::{Atomic, AtomicU64};
use protobuf::{Chars, ProtobufEnum};
use tikv_util::{
    info, retry_expr,
    stream::{JustRetry, RetryError, RetryExt, retry},
};
use tokio::time::Instant;
use tokio_stream::Stream;
use tracing::{Span, span::Entered};
use tracing_active_tree::frame;

use super::{
    errors::{Error, Result},
    statistic::LoadMetaStatistic,
};
use crate::{OtherErrExt, ShardConfig, compaction::EpochHint, errors::ErrorKind, util};

pub const METADATA_PREFIX: &str = "v1/backupmeta";
pub const DEFAULT_COMPACTION_OUT_PREFIX: &str = "v1/compaction_out";
pub const MIGRATION_PREFIX: &str = "v1/migrations";
pub const LOCK_PREFIX: &str = "v1/LOCK";
pub const MIGRATION_APPEND_LOCK: &str = "v1/APPEND_LOCK";

/// Object stores match raw prefixes, so "metas" would also list "metas-old".
pub(crate) fn directory_prefix(prefix: &str) -> Cow<'_, str> {
    if prefix.is_empty() || prefix.ends_with('/') {
        Cow::Borrowed(prefix)
    } else {
        Cow::Owned(format!("{prefix}/"))
    }
}

fn iter_files<'a>(
    storage: &'a dyn ExternalStorage,
    prefix: &str,
) -> LocalBoxStream<'a, std::io::Result<BlobObject>> {
    // S3 listings can include markers for the directory itself and its
    // subdirectories.
    storage
        .iter_prefix(&directory_prefix(prefix))
        .try_filter(|object| futures::future::ready(!object.key.ends_with('/')))
        .boxed_local()
}

/// S3 can fail while streaming a successful GET. Reopen the object and
/// discard the partial body on each retry. Parse only after a complete read.
pub(crate) async fn read_metadata_with_retry<R: AsyncRead + Unpin>(
    mut open: impl FnMut() -> R,
) -> io::Result<Vec<u8>> {
    struct ReadError(io::Error);

    impl RetryError for ReadError {
        fn is_retryable(&self) -> bool {
            !matches!(
                self.0.kind(),
                io::ErrorKind::NotFound
                    | io::ErrorKind::PermissionDenied
                    | io::ErrorKind::InvalidInput
                    | io::ErrorKind::InvalidData
                    | io::ErrorKind::Unsupported
            )
        }
    }

    retry(|| {
        let reader = open();
        async move {
            let mut content = Vec::new();
            read_to_end(reader, &mut content).await.map_err(ReadError)?;
            Ok(content)
        }
    })
    .await
    .map_err(|err: ReadError| err.0)
}

/// The in-memory presentation of the message [`brpb::Metadata`].
#[derive(Debug, PartialEq, Eq)]
pub struct MetaFile {
    pub name: Arc<str>,
    pub physical_files: Vec<PhysicalLogFile>,
    pub min_ts: u64,
    pub max_ts: u64,
}

impl From<Metadata> for MetaFile {
    fn from(value: Metadata) -> Self {
        Self::from_file(Arc::from(":memory:"), value)
    }
}

impl MetaFile {
    pub fn from_file(name: Arc<str>, meta_file: Metadata) -> Self {
        Self::from_file_with_options(name, meta_file, true)
    }

    fn from_file_with_options(
        name: Arc<str>,
        mut meta_file: Metadata,
        collect_epoch_hints: bool,
    ) -> Self {
        let mut log_files = vec![];
        let min_ts = meta_file.min_ts;
        let max_ts = meta_file.max_ts;

        for mut group in meta_file.take_file_groups().into_iter() {
            // The decoded path is a slice of the entire metadata object. Detach
            // it once per physical file and share it across all logical inputs.
            let physical = Arc::new(PhysicalFileInfo {
                name: Chars::from(group.get_path()),
                size: group.length,
            });
            let mut g = PhysicalLogFile {
                size: group.length,
                name: physical.name.clone(),
                files: Vec::with_capacity(group.data_files_info.len()),
            };
            for log_file in group.take_data_files_info().into_iter() {
                g.files.push(LogFile::from_pb(
                    Arc::clone(&physical),
                    log_file,
                    collect_epoch_hints,
                ))
            }
            log_files.push(g);
        }

        Self {
            name,
            physical_files: log_files,
            min_ts,
            max_ts,
        }
    }

    pub fn into_logs(self) -> impl Iterator<Item = LogFile> {
        self.physical_files
            .into_iter()
            .flat_map(|g| g.files.into_iter())
    }

    pub fn into_physical_logs(self) -> impl Iterator<Item = PhysicalLogFile> {
        self.physical_files.into_iter()
    }
}

/// The in-memory presentation of the message [`brpb::DataFileGroup`].
#[derive(Debug, PartialEq, Eq)]
pub struct PhysicalLogFile {
    pub size: u64,
    pub name: Chars,
    pub files: Vec<LogFile>,
}

/// An [`RegionEpoch`] without protocol buffer fields and comparable.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Epoch {
    pub version: u64,
    pub conf_ver: u64,
}

impl From<RegionEpoch> for Epoch {
    fn from(value: RegionEpoch) -> Self {
        Self {
            version: value.version,
            conf_ver: value.conf_ver,
        }
    }
}

impl From<Epoch> for RegionEpoch {
    fn from(value: Epoch) -> Self {
        let mut v = Self::new();
        v.version = value.version;
        v.conf_ver = value.conf_ver;
        v
    }
}

/// The in-memory presentation of the message [`brpb::DataFileInfo`].
/// Key and checksum slices borrow the decoded metadata buffer until collection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogFile {
    pub id: LogFileId,
    pub file_real_size: u64,
    pub number_of_entries: i64,
    pub crc64xor: u64,
    pub region_id: u64,
    pub cf: CfName,
    pub min_ts: u64,
    pub max_ts: u64,
    pub min_start_ts: u64,
    pub min_key: bytes::Bytes,
    pub max_key: bytes::Bytes,
    pub region_start_key: Option<bytes::Bytes>,
    pub region_end_key: Option<bytes::Bytes>,
    pub region_epoches: Option<Arc<[Epoch]>>,
    pub is_meta: bool,
    pub ty: FileType,
    pub compression: brpb::CompressionType,
    pub table_id: i64,
    pub resolved_ts: u64,
    pub sha256: bytes::Bytes,
}

impl LogFile {
    pub fn epoch_hints(&self) -> impl Iterator<Item = EpochHint> + '_ {
        self.region_epoches.iter().flat_map(|epoches| {
            self.region_start_key.iter().flat_map(|sk| {
                self.region_end_key.iter().flat_map(|ek| {
                    epoches.iter().map(|v| EpochHint {
                        region_epoch: *v,
                        start_key: sk.clone(),
                        end_key: ek.clone(),
                    })
                })
            })
        })
    }
}

/// Shared by all logical inputs from the same physical log file.
#[derive(Debug, Eq, PartialEq, Hash)]
pub struct PhysicalFileInfo {
    pub name: Chars,
    pub size: u64,
}

/// The identity of a log file.
/// A log file can be located in the storage with this.
#[derive(Clone, Display, Eq, PartialEq, Hash)]
#[display(fmt = "{}@{}+{}", "physical.name", offset, length)]
pub struct LogFileId {
    pub physical: Arc<PhysicalFileInfo>,
    pub offset: u64,
    pub length: u64,
}

/// Parse the store ID from a backup-stream metadata path.
///
/// Format:
/// `v1/backupmeta/
/// {flush_ts}{store_id}-d{min_begin_ts}l{min_ts}u{max_ts}p{flags}.meta`
#[cfg(test)]
fn parse_store_id_from_backupmeta_path(path: &str) -> Option<u64> {
    parse_backupmeta_path(path).ok().map(|v| v.store_id)
}

#[cfg(test)]
fn parse_approx_ts_range_from_backupmeta_path(path: &str) -> Option<(u64, u64)> {
    let parsed = parse_backupmeta_path(path).ok()?;
    let default_min_ts = parsed.min_begin_ts_in_default_cf.min(parsed.min_ts);
    Some((default_min_ts, parsed.max_ts))
}

fn intersects_ts_window(min_ts: u64, max_ts: u64, from_ts: u64, until_ts: u64) -> bool {
    max_ts >= from_ts && min_ts <= until_ts
}

fn validate_store_id_for_sharding(
    meta_path: &str,
    meta_store_id: Option<u64>,
    path_store_id: u64,
) -> Result<()> {
    if let Some(meta_store_id) = meta_store_id.filter(|id| *id != path_store_id) {
        return Err(ErrorKind::Other(format!(
            "backup metadata store id mismatch: meta_path={}, store_id.from_path={}, store_id.from_metadata={}",
            meta_path, path_store_id, meta_store_id,
        ))
        .into());
    }
    Ok(())
}

struct ParsedBackupMetaName {
    store_id: u64,
    min_begin_ts_in_default_cf: u64,
    min_ts: u64,
    max_ts: u64,
    is_empty: bool,
}

fn parse_backupmeta_path(path: &str) -> std::io::Result<ParsedBackupMetaName> {
    let stem = Path::new(path)
        .file_stem()
        .ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("backup metadata path has no file stem: {path}"),
            )
        })?
        .to_str()
        .ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("backup metadata path is not valid utf8: {path}"),
            )
        })?;
    let parsed = backup_stream::utils::parse_backupmeta_filename(stem).map_err(|err| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("cannot parse backup metadata path {path}: {err}"),
        )
    })?;
    Ok(ParsedBackupMetaName {
        store_id: parsed.store_id,
        min_begin_ts_in_default_cf: parsed.min_begin_ts,
        min_ts: parsed.min_ts,
        max_ts: parsed.max_ts,
        is_empty: parsed
            .flags
            .is_some_and(|flags| flags & backup_stream::utils::BACKUP_META_FLAG_EMPTY != 0),
    })
}

impl std::fmt::Debug for LogFileId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("Id")
            .field(&self.physical.name)
            .field(&format_args!("@{}+{}", self.offset, self.length))
            .finish()
    }
}

/// Extra config for loading metadata.
pub struct LoadFromExt<'a> {
    /// The [`tracing::Span`] of loading remote tasks.
    /// This span will be entered when fetching the remote tasks.
    /// This span will be closed when all metadata loaded.
    pub loading_content_span: Option<Span>,
    /// The prefix of metadata in the external storage.
    /// By default it is `v1/backupmeta`.
    pub meta_prefix: &'a str,
    /// Inclusive scan bounds. Default CF may need records before from_ts.
    pub shift_ts: u64,
    pub until_ts: u64,
    /// Optional shard filter applied from the backupmeta path before reading
    /// the metadata file.
    pub shard: Option<ShardConfig>,
    /// Retain Region history when converting decoded data files to log inputs.
    pub collect_epoch_hints: bool,
    /// Max number of running tasks to fetch metadatas
    pub prefetch_running_count: usize,
    /// Max number of spawning tasks to fetch metadatas
    pub prefetch_buffer_count: usize,
}

pub struct CountObjectsExt {
    pub calculate_shift_ts: bool,
    pub from_ts: u64,
    pub until_ts: u64,
}

#[derive(Debug)]
pub struct CountObjectsResult {
    pub count: u64,
    pub shift_ts: u64,
}

impl<'a> LoadFromExt<'a> {
    fn enter_load_span(&self) -> Option<Entered<'_>> {
        self.loading_content_span.as_ref().map(|span| span.enter())
    }
}

impl<'a> Default for LoadFromExt<'a> {
    fn default() -> Self {
        Self {
            loading_content_span: None,
            meta_prefix: METADATA_PREFIX,
            shift_ts: 0,
            until_ts: u64::MAX,
            shard: None,
            collect_epoch_hints: false,
            prefetch_running_count: 128,
            prefetch_buffer_count: 1024,
        }
    }
}

/// The storage of log backup.
///
/// A [`Stream`] that yields `Result<MetaFile>` in listing order.
pub struct StreamMetaStorage<'a> {
    // NOTE: we want to keep the order of incoming meta files, so calls with the same argument can
    // generate the same compactions.
    prefetch: VecDeque<
        Prefetch<
            Pin<Box<dyn Future<Output = Result<(MetaFile, LoadMetaStatistic)>> + Send + 'static>>,
        >,
    >,
    ext_storage: Arc<dyn ExternalStorage>,
    ext: LoadFromExt<'a>,
    stat: LoadMetaStatistic,

    files: Fuse<LocalBoxStream<'a, std::io::Result<BlobObject>>>,

    skip_map: MetaEditFilters,

    running_fetch_tasks: usize,
}

/// A future that stores its result for future use when completed.
///
/// This wraps a [`Future`](std::future::Future) yields `T` to a future yields
/// nothing. Once the future is terminaled (resolved), the content can then be
/// fetch by `must_fetch`.
#[pin_project::pin_project(project = ProjPrefetch)]
enum Prefetch<F: Future> {
    Polling(#[pin] F),
    Ready(<F as Future>::Output),
}

impl<F: Future> Prefetch<F> {
    fn must_fetch(self) -> <F as Future>::Output {
        match self {
            Prefetch::Ready(v) => v,
            _ => panic!("must_cached call but the future not ready"),
        }
    }

    fn new(f: F) -> Self {
        Self::Polling(f)
    }

    fn ready(v: <F as Future>::Output) -> Self {
        Self::Ready(v)
    }
}

impl<F: Future> Future for Prefetch<F> {
    type Output = ();

    fn poll(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        match self.as_mut().project() {
            ProjPrefetch::Polling(fut) => {
                let resolved = ready!(fut.poll(cx));
                unsafe {
                    // SAFETY: we won't poll it anymore.
                    *self.get_unchecked_mut() = Prefetch::Ready(resolved);
                }
                ().into()
            }
            ProjPrefetch::Ready(_) => std::task::Poll::Pending,
        }
    }
}

impl<F: Future> FusedFuture for Prefetch<F> {
    fn is_terminated(&self) -> bool {
        match self {
            Prefetch::Polling(_) => false,
            Prefetch::Ready(_) => true,
        }
    }
}

impl<'a> Stream for StreamMetaStorage<'a> {
    type Item = Result<MetaFile>;

    fn poll_next(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        if self.prefetch.is_empty() {
            return self.poll_fetch_or_finish(cx);
        }

        let first_result = self.poll_first_prefetch(cx);
        match first_result {
            Poll::Ready(item) => {
                let result = item.and_then(|mut meta| {
                    let skipped = self.skip_map.apply_to(&mut meta)?;
                    self.stat.log_filtered_out_by_migration += skipped as u64;
                    Ok(meta)
                });
                let _ = self.poll_fetch_or_finish(cx);
                Poll::Ready(Some(result))
            }
            Poll::Pending => self.poll_fetch_or_finish(cx),
        }
    }
}

impl<'a> StreamMetaStorage<'a> {
    /// Poll the next event.
    fn poll_fetch_or_finish(&mut self, cx: &mut Context<'_>) -> Poll<Option<Result<MetaFile>>> {
        loop {
            // No more space for prefetching.
            if self.running_fetch_tasks >= self.ext.prefetch_running_count
                || self.prefetch.len() >= self.ext.prefetch_buffer_count
            {
                return Poll::Pending;
            }
            if self.files.is_terminated() {
                self.ext.loading_content_span.take();
                if self.prefetch.is_empty() {
                    return None.into();
                } else {
                    return Poll::Pending;
                }
            }
            let res = {
                let _enter = self.ext.enter_load_span();
                self.files.next().poll_unpin(cx)
            };
            match res {
                Poll::Ready(Some(load)) => {
                    let load = match load {
                        Ok(load) => load,
                        Err(err) => {
                            self.prefetch.push_back(Prefetch::ready(Err(err.into())));
                            cx.waker().wake_by_ref();
                            return Poll::Pending;
                        }
                    };
                    if self.skip_map.should_fully_skip(&load.key) {
                        info!("Skipping a metadata by migration."; "name" => %load.key);
                        self.stat.meta_filtered_out_by_migration += 1;
                        continue;
                    }
                    let parsed_backupmeta = parse_backupmeta_path(&load.key);
                    if let Ok(parsed) = &parsed_backupmeta {
                        if parsed.is_empty {
                            info!("Skipping an empty metadata."; "name" => %load.key);
                            self.stat.empty_meta_files_skipped += 1;
                            continue;
                        }
                        if !intersects_ts_window(
                            parsed.min_ts,
                            parsed.max_ts,
                            self.ext.shift_ts,
                            self.ext.until_ts,
                        ) {
                            continue;
                        }
                    }
                    let path_store_id = match self.ext.shard {
                        Some(shard) => {
                            let store_id = match parsed_backupmeta {
                                Ok(parsed) => parsed.store_id,
                                Err(err) => {
                                    self.prefetch.push_back(Prefetch::ready(Err(err.into())));
                                    cx.waker().wake_by_ref();
                                    return Poll::Pending;
                                }
                            };
                            if !shard.contains_store_id(store_id) {
                                continue;
                            }
                            Some(store_id)
                        }
                        None => None,
                    };
                    let storage = Arc::clone(&self.ext_storage);
                    let handle = tokio::spawn(MetaFile::load_from_owned(
                        storage,
                        load,
                        path_store_id,
                        self.ext.collect_epoch_hints,
                    ));
                    let mut fut = Prefetch::new(async move { handle.await.unwrap() }.boxed());
                    // start the execution of this future.
                    let poll = fut.poll_unpin(cx);
                    if poll.is_ready() {
                        // We need to check this in next run.
                        cx.waker().wake_by_ref();
                    }
                    self.stat.prefetch_task_emitted += 1;
                    self.prefetch.push_back(fut);
                    self.running_fetch_tasks += 1;
                }
                Poll::Ready(None) => continue,
                Poll::Pending => return Poll::Pending,
            }
        }
    }

    fn poll_first_prefetch(&mut self, cx: &mut Context<'_>) -> Poll<Result<MetaFile>> {
        self.running_fetch_tasks = 0;
        for fut in &mut self.prefetch {
            if !fut.is_terminated() && fut.poll_unpin(cx) == Poll::Pending {
                self.running_fetch_tasks += 1;
            }
        }
        if self.prefetch[0].is_terminated() {
            let file = self.prefetch.pop_front().unwrap().must_fetch();
            match file {
                Ok((file, stat)) => {
                    self.stat += stat;
                    self.stat.meta_files_in += 1;
                    self.stat.prefetch_task_finished += 1;
                    Ok(file).into()
                }
                Err(err) => Err(err.attach_current_frame()).into(),
            }
        } else {
            Poll::Pending
        }
    }

    pub fn take_statistic(&mut self) -> LoadMetaStatistic {
        std::mem::take(&mut self.stat)
    }

    /// Streaming metadata from an external storage.
    /// Defaultly this will fetch metadata from `v1/backupmeta`, you may
    /// override this in `ext`.
    pub async fn load_from_ext(
        s: &'a Arc<dyn ExternalStorage>,
        ext: LoadFromExt<'a>,
    ) -> Result<Self> {
        let files = iter_files(s.as_ref(), ext.meta_prefix).fuse();
        let mig_ext = MigrationStorageWrapper::new(s);
        let skip_map = MetaEditFilters::from_migrations(mig_ext.load().await?)?;
        Ok(Self {
            prefetch: VecDeque::new(),
            files,
            ext_storage: Arc::clone(s),
            ext,
            stat: LoadMetaStatistic::default(),
            skip_map,
            running_fetch_tasks: 0,
        })
    }

    /// Count metadata objects under the metadata prefix.
    ///
    /// When enabled, also returns the minimum `min_begin_default_ts` from
    /// metadata overlapping `[from_ts, until_ts]`.
    pub async fn count_objects(
        s: &'a dyn ExternalStorage,
        ext: CountObjectsExt,
    ) -> std::io::Result<CountObjectsResult> {
        let mut count = 0;
        let mut shift_ts = ext.from_ts;
        // NOTE: should we allow user to specify the prefix?
        let mut items = iter_files(s, METADATA_PREFIX);
        while let Some(item) = items.try_next().await? {
            count += 1;
            if !ext.calculate_shift_ts {
                continue;
            }

            let parsed = parse_backupmeta_path(&item.key)?;
            if parsed.is_empty {
                continue;
            }
            if intersects_ts_window(parsed.min_ts, parsed.max_ts, ext.from_ts, ext.until_ts)
                && parsed.min_begin_ts_in_default_cf > 0
            {
                shift_ts = shift_ts.min(parsed.min_begin_ts_in_default_cf);
            }
        }
        Ok(CountObjectsResult { count, shift_ts })
    }
}

impl MetaFile {
    async fn load_from_owned(
        s: Arc<dyn ExternalStorage>,
        blob: BlobObject,
        path_store_id: Option<u64>,
        collect_epoch_hints: bool,
    ) -> Result<(Self, LoadMetaStatistic)> {
        Self::load_from(s.as_ref(), blob, path_store_id, collect_epoch_hints).await
    }

    #[tracing::instrument(skip_all, fields(blob=%blob))]
    async fn load_from(
        s: &dyn ExternalStorage,
        blob: BlobObject,
        path_store_id: Option<u64>,
        collect_epoch_hints: bool,
    ) -> Result<(Self, LoadMetaStatistic)> {
        use protobuf::{CodedInputStream, Message};

        let _t = crate::statistic::prom::COMPACT_LOG_BACKUP_READ_META_DURATION.start_coarse_timer();

        let mut stat = LoadMetaStatistic::default();
        let begin = Instant::now();

        let error_cnt = Arc::new(AtomicU64::new(0));
        let error_cnt2 = Arc::clone(&error_cnt);
        let ext = RetryExt::default().with_fail_hook(move |_err| {
            error_cnt.inc_by(1);
        });

        let loading_file = tikv_util::stream::retry_all_ext(
            || async {
                let mut content = vec![];
                let n = read_to_end(s.read(&blob.key), &mut content).await?;
                std::io::Result::Ok((n, bytes::Bytes::from(content)))
            },
            ext,
        );
        let (n, content) = frame!(loading_file)
            .await
            .map_err(|err| Error::from(err).message(format_args!("reading {}", blob.key)))?;
        stat.physical_bytes_loaded += n;
        stat.error_during_downloading += error_cnt2.get();

        let mut meta_file = Metadata::new();
        meta_file.merge_from(&mut CodedInputStream::from_carllerche_bytes(&content))?;
        // V1 stores logs in Metadata.files. Treating it as an empty list of
        // groups would let the migration mark uncompacted metadata for deletion.
        if meta_file.get_meta_version() != brpb::MetaVersion::V2 {
            return Err(ErrorKind::Other(format!(
                "unsupported backup metadata version {:?} in {}: compact-log-backup requires V2",
                meta_file.get_meta_version(),
                blob.key
            ))
            .into());
        }
        if let Some(path_store_id) = path_store_id {
            validate_store_id_for_sharding(
                &blob.key,
                (meta_file.store_id > 0).then_some(meta_file.store_id as u64),
                path_store_id,
            )?;
        }
        let name = Arc::from(blob.key.into_boxed_str());
        let result = Self::from_file_with_options(name, meta_file, collect_epoch_hints);

        stat.physical_data_files_in += result.physical_files.len() as u64;
        stat.logical_data_files_in += result
            .physical_files
            .iter()
            .map(|v| v.files.len() as u64)
            .sum::<u64>();
        stat.load_file_duration += begin.elapsed();

        Ok((result, stat))
    }
}

impl LogFile {
    fn from_pb(
        physical: Arc<PhysicalFileInfo>,
        mut pb_info: DataFileInfo,
        collect_epoch_hints: bool,
    ) -> Self {
        // Skip the per-file Arc allocation and release both Region key slices
        // before the log file enters the prefetch queue when hints are off.
        let keep_hints = collect_epoch_hints && !pb_info.region_epoch.is_empty();
        let region_epoches = keep_hints.then(|| {
            pb_info
                .region_epoch
                .iter()
                .cloned()
                .map(From::from)
                .collect()
        });
        Self {
            id: LogFileId {
                physical,
                offset: pb_info.range_offset,
                length: pb_info.range_length,
            },
            file_real_size: pb_info.length,
            region_id: pb_info.region_id as _,
            cf: util::cf_name(&pb_info.cf),
            max_ts: pb_info.max_ts,
            min_ts: pb_info.min_ts,
            max_key: pb_info.take_end_key(),
            min_key: pb_info.take_start_key(),
            region_start_key: keep_hints.then(|| pb_info.take_region_start_key()),
            region_end_key: keep_hints.then(|| pb_info.take_region_end_key()),
            is_meta: pb_info.is_meta,
            min_start_ts: pb_info.min_begin_ts_in_default_cf,
            ty: pb_info.r_type,
            crc64xor: pb_info.crc64xor,
            number_of_entries: pb_info.number_of_entries,
            sha256: pb_info.take_sha256(),
            resolved_ts: pb_info.resolved_ts,
            table_id: pb_info.table_id,
            compression: pb_info.compression_type,
            region_epoches,
        }
    }

    pub fn into_pb(self) -> brpb::DataFileInfo {
        let mut pb = brpb::DataFileInfo::new();
        pb.range_offset = self.id.offset;
        pb.range_length = self.id.length;
        pb.length = self.file_real_size;
        pb.region_id = self.region_id as _;
        pb.cf = self.cf.into();
        pb.max_ts = self.max_ts;
        pb.min_ts = self.min_ts;
        pb.set_end_key(self.max_key);
        pb.set_start_key(self.min_key);
        pb.is_meta = self.is_meta;
        pb.min_begin_ts_in_default_cf = self.min_start_ts;
        pb.r_type = self.ty;
        pb.crc64xor = self.crc64xor;
        pb.number_of_entries = self.number_of_entries;
        pb.set_sha256(self.sha256);
        pb.resolved_ts = self.resolved_ts;
        pb.table_id = self.table_id;
        pb.compression_type = self.compression;
        pb.set_region_start_key(self.region_start_key.unwrap_or_default());
        pb.set_region_end_key(self.region_end_key.unwrap_or_default());
        pb.set_region_epoch(
            self.region_epoches
                .map(|v| v.iter().cloned().map(From::from).collect())
                .unwrap_or_default(),
        );
        pb
    }
}

#[derive(derive_more::Deref, derive_more::DerefMut, Debug)]
/// A migration with version and creator info.
/// Preferring use this instead of directly create `Migration`.
pub struct VersionedMigration(Migration);

impl From<Migration> for VersionedMigration {
    fn from(mut mig: Migration) -> Self {
        // The last version we know.
        mig.set_version(*brpb::MigrationVersion::values().last().unwrap());
        mig.set_creator(format!(
            "tikv;commit={};branch={}",
            option_env!("TIKV_BUILD_GIT_HASH").unwrap_or("UNKNOWN"),
            option_env!("TIKV_BUILD_GIT_BRANCH").unwrap_or("UNKNOWN"),
        ));
        Self(mig)
    }
}

impl Default for VersionedMigration {
    fn default() -> Self {
        Self::from(Migration::default())
    }
}

#[derive(Debug)]
struct MetaEditFilters(HashMap<String, MetaEditFilter>);

impl MetaEditFilters {
    fn from_migrations(migs: impl IntoIterator<Item = Migration>) -> Result<Self> {
        let iter = migs
            .into_iter()
            .flat_map(|mut m| m.take_edit_meta().into_iter());
        let mut m: HashMap<String, MetaEditFilter> = HashMap::with_capacity(iter.size_hint().0);
        for mut em in iter {
            m.entry(em.take_path())
                .or_default()
                .merge_from_meta_edit(em)?;
        }
        Ok(Self(m))
    }

    fn should_fully_skip(&self, meta: &str) -> bool {
        self.0
            .get(meta)
            .map(|v| v.all_data_files_compacted || v.destructed_self)
            .unwrap_or(false)
    }

    /// Apply the meta edition to a meta file and returns how many log files are
    /// deleted.
    fn apply_to(&self, meta: &mut MetaFile) -> Result<usize> {
        let mut deleted = 0;
        if let Some(meta_edit) = self.0.get(meta.name.as_ref()) {
            info!("Applying meta edition to a meta file."; "edition" => ?meta_edit, "meta" => %meta.name);
            for physical in &mut meta.physical_files {
                let before = physical.files.len();
                let mut error = None;
                physical
                    .files
                    .retain(|f| match meta_edit.should_retain(&f.id) {
                        Ok(keep) => keep,
                        Err(err) => {
                            error = Some(err);
                            true
                        }
                    });
                if let Some(err) = error {
                    return Err(err);
                }
                deleted += before - physical.files.len();
            }
            meta.physical_files.retain(|p| !p.files.is_empty());
        }
        Ok(deleted)
    }
}

/// The same content as [`kvproto::brpb::MetaEdit`], but provides some utility
/// to apply directly in the memory content.
#[derive(Debug, Default)]
struct MetaEditFilter {
    // Full deleted files
    full_files: HashSet<String>,
    // File name -> offset -> length.
    segments: HashMap<String, BTreeMap<u64, u64>>,
    destructed_self: bool,
    all_data_files_compacted: bool,
}

impl MetaEditFilter {
    fn merge_from_meta_edit(&mut self, mut em: MetaEdit) -> Result<()> {
        self.destructed_self = self.destructed_self || em.destruct_self;
        self.all_data_files_compacted =
            self.all_data_files_compacted || em.all_data_files_compacted;
        if self.destructed_self || self.all_data_files_compacted {
            // NOTE: the metakv files will be filtered out in
            // `SubcompactionCollector::add_new_file`. Therefore, the
            // self.segments and self.full_files can be clear here.
            self.full_files = Default::default();
            self.segments = Default::default();
            return Ok(());
        }
        self.full_files
            .extend(em.take_delete_physical_files().into_iter());
        for deletion in em.get_delete_logical_files() {
            let path = deletion.get_path();
            let spans = self.segments.entry(path.to_owned()).or_default();
            for span in deletion.get_spans() {
                if let Some(previous) = spans.insert(span.offset, span.length) {
                    if previous != span.length {
                        return Err(ErrorKind::Other(format!(
                            "conflicting migration span lengths for {path} at offset {}: {previous} and {}",
                            span.offset, span.length
                        )).into());
                    }
                }
            }
        }
        for path in &self.full_files {
            self.segments.remove(path);
        }
        self.segments.shrink_to_fit();
        Ok(())
    }

    fn should_retain(&self, file: &LogFileId) -> Result<bool> {
        let name: &str = &file.physical.name;
        if self.full_files.contains(name) {
            return Ok(false);
        }
        let Some(&length) = self
            .segments
            .get(name)
            .and_then(|spans| spans.get(&file.offset))
        else {
            return Ok(true);
        };
        if length != file.length {
            return Err(ErrorKind::Other(format!(
                "migration span length mismatch for {file}: migration length {length}, metadata length {}",
                file.length
            )).into());
        }
        Ok(false)
    }
}

pub struct MigrationStorageWrapper<'a> {
    storage: &'a dyn ExternalStorage,
    migrations_prefix: &'a str,
}

impl<'a> MigrationStorageWrapper<'a> {
    pub fn new(storage: &'a dyn ExternalStorage) -> Self {
        Self {
            storage,
            migrations_prefix: MIGRATION_PREFIX,
        }
    }

    async fn write_next_migration(&self, migration: &Migration) -> Result<()> {
        use protobuf::Message;

        let id = self.largest_id().await?;
        let name = name_of_migration(id + 1, migration);
        let key = format!("{}{name}", directory_prefix(self.migrations_prefix));
        let bytes = migration.write_to_bytes()?;
        retry_expr!(
            self.storage
                .write(
                    &key,
                    UnpinReader(Box::new(Cursor::new(&bytes))),
                    bytes.len() as u64
                )
                .map_err(|err| JustRetry(err))
        )
        .await
        .map_err(|err| err.0)?;
        Ok(())
    }

    pub async fn load(&self) -> Result<Vec<Migration>> {
        iter_files(self.storage, self.migrations_prefix)
            .err_into()
            .and_then(|item| async move {
                let content = read_metadata_with_retry(|| self.storage.read(&item.key))
                    .await
                    .map_err(|err| {
                        Error::from(err).message(format_args!("reading migration {}", item.key))
                    })?;
                protobuf::parse_from_bytes(&content).adapt_err()
            })
            .try_collect()
            .await
    }

    pub async fn write(&self, migration: VersionedMigration) -> Result<()> {
        use external_storage::locking::LockExt;

        let migration = migration.0;

        let hint = format!(
            "compact-log-backup writing a migration {}",
            migration.get_creator()
        );
        let lock = retry_expr!(
            self.storage
                .lock_for_write(MIGRATION_APPEND_LOCK, hint.clone())
                .map_err(|err| JustRetry(err))
        )
        .await
        .map_err(|err| err.0)?;
        let write_res = self.write_next_migration(&migration).await;
        let unlock_res: Result<()> = lock.unlock(self.storage).await.adapt_err();

        match write_res {
            Ok(()) => unlock_res,
            Err(write_err) => match unlock_res {
                Ok(()) => Err(write_err),
                Err(unlock_err) => Err(write_err.message(format_args!(
                    "also failed to unlock migration write lock: {unlock_err}"
                ))),
            },
        }
    }

    pub async fn largest_id(&self) -> Result<u64> {
        iter_files(self.storage, self.migrations_prefix)
            .err_into::<Error>()
            .map(|v| {
                v.and_then(|v| match id_of_migration(&v.key) {
                    Some(v) => Ok(v),
                    None => Err(Error::from(ErrorKind::Other(format!(
                        "the file {} cannot be parsed as a migration",
                        v
                    )))),
                })
            })
            .try_fold(u64::MIN, |val, new| futures::future::ok(val.max(new)))
            .await
    }
}

pub fn name_of_migration(id: u64, m: &Migration) -> String {
    format!("{:08}_{:016X}.mgrt", id, hash_migration(m))
}

pub fn id_of_migration(name: &str) -> Option<u64> {
    let file_name = Path::new(name).file_name()?.to_string_lossy();
    if file_name == "BASE" {
        return Some(0);
    }
    file_name.get(..8)?.parse::<u64>().ok()
}

pub fn hash_migration(m: &Migration) -> u64 {
    let mut crc64 = 0;
    for compaction in m.compactions.iter() {
        crc64 ^= compaction.artifacts_hash;
    }
    for meta_edit in m.edit_meta.iter() {
        crc64 ^= hash_meta_edit(meta_edit);
    }
    crc64 ^ m.truncated_to
}

pub fn hash_meta_edit(meta_edit: &brpb::MetaEdit) -> u64 {
    let mut crc64 = 0;
    for df in meta_edit.delete_physical_files.iter() {
        let mut digest = crc64fast::Digest::new();
        digest.write(df.as_bytes());
        crc64 ^= digest.sum64();
    }
    for spans in meta_edit.delete_logical_files.iter() {
        let mut crc = crc64fast::Digest::new();
        crc.write(spans.get_path().as_bytes());
        for span in spans.get_spans() {
            let mut crc = crc.clone();
            crc.write(&span.offset.to_le_bytes());
            crc.write(&span.length.to_le_bytes());
            crc64 ^= crc.sum64();
        }
    }
    let mut crc = crc64fast::Digest::new();
    crc.write(&[meta_edit.destruct_self as u8]);
    crc64 ^ crc.sum64()
}

#[cfg(test)]
mod test {
    use std::sync::Arc;

    use bytes::Bytes;
    use external_storage::ExternalStorage;
    use futures::stream::TryStreamExt;
    use kvproto::brpb::{DeleteSpansOfFile, MetaEdit, Metadata, Migration};
    use protobuf::{Chars, CodedInputStream, Message};

    use super::{
        CountObjectsExt, LoadFromExt, MetaFile, StreamMetaStorage,
        parse_approx_ts_range_from_backupmeta_path, parse_store_id_from_backupmeta_path,
        read_metadata_with_retry,
    };
    use crate::{
        compaction::{Input, Subcompaction},
        storage::{LogFileId, MetaEditFilters, MigrationStorageWrapper},
        test_util::{KvGen, LogFileBuilder, TmpStorage, gen_step},
    };

    #[tokio::test]
    async fn test_metadata_retry_discards_partial_body() {
        let mut attempts = 0;
        let content = read_metadata_with_retry(|| {
            attempts += 1;
            let tail = if attempts == 1 {
                Err(std::io::Error::other("interrupted response body"))
            } else {
                Ok(&b"data"[..])
            };
            futures::stream::iter([Ok(&b"meta"[..]), tail]).into_async_read()
        })
        .await
        .unwrap();
        assert_eq!(attempts, 2);
        assert_eq!(content, b"metadata");
    }

    #[test]
    fn test_disabled_epoch_hints_drop_region_fields_before_collection() {
        let mut meta = Metadata::new();
        let group = meta.mut_file_groups().push_default();
        let file = group.mut_data_files_info().push_default();
        file.set_start_key(Bytes::from_static(b"b"));
        file.set_end_key(Bytes::from_static(b"y"));
        file.set_region_start_key(Bytes::from_static(b"a"));
        file.set_region_end_key(Bytes::from_static(b"z"));
        file.mut_region_epoch().push_default().set_version(1);

        let opts = LoadFromExt::default();
        let file =
            MetaFile::from_file_with_options("test.meta".into(), meta, opts.collect_epoch_hints)
                .into_logs()
                .next()
                .unwrap();
        assert!(file.region_epoches.is_none());
        assert!(file.region_start_key.is_none());
        assert!(file.region_end_key.is_none());
        assert_eq!(file.min_key, "b");
        assert_eq!(file.max_key, "y");
    }

    #[test]
    fn test_compaction_releases_decoded_metadata() {
        let mut meta = Metadata::new();
        let group = meta.mut_file_groups().push_default();
        group.set_path("physical.log".into());
        for (start, end) in [("b", "m"), ("a", "z")] {
            let file = group.mut_data_files_info().push_default();
            file.set_start_key(Bytes::from_static(start.as_bytes()));
            file.set_end_key(Bytes::from_static(end.as_bytes()));
            file.set_region_start_key(Bytes::from_static(b"region-start"));
            file.set_region_end_key(Bytes::from_static(b"region-end"));
            file.mut_region_epoch().push_default().set_version(1);
        }

        let content = Bytes::from(meta.write_to_bytes().unwrap());
        let mut decoded = Metadata::new();
        decoded
            .merge_from(&mut CodedInputStream::from_carllerche_bytes(&content))
            .unwrap();
        assert!(!content.is_unique());
        let physical = MetaFile::from(decoded).physical_files.pop().unwrap();
        let subc = Subcompaction::of_many(physical.files);

        // Neither the cache key nor the collected inputs and bounds may pin
        // the original metadata, even while the subcompaction is pending.
        assert!(content.is_unique());
        assert_eq!(&*physical.name, "physical.log");
        assert!(Arc::ptr_eq(
            &subc.inputs[0].id.physical,
            &subc.inputs[1].id.physical
        ));
        assert_eq!(subc.inputs[0].id.physical.name, physical.name);
        assert_eq!(subc.min_key, "a");
        assert_eq!(subc.max_key, "z");
        assert_eq!(subc.epoch_hints.len(), 1);
        assert_eq!(subc.epoch_hints[0].start_key, "region-start");
        assert_eq!(subc.epoch_hints[0].end_key, "region-end");
    }

    #[test]
    #[cfg(target_pointer_width = "64")]
    fn test_compaction_input_size() {
        assert_eq!(std::mem::size_of::<Input>(), 56);
    }

    async fn construct_storage(
        st: &TmpStorage,
        meta_path: impl Fn(i64) -> String,
        log_path: impl Fn(i64) -> String,
    ) -> Vec<MetaFile> {
        let gen_builder = |batch, num| {
            (num * batch..num * (batch + 1))
                .map(move |v| {
                    KvGen::new(gen_step(1, v + batch * num, num), |_| b"val".to_vec()).take(2)
                })
                .enumerate()
                .map(|(n, it)| {
                    let mut b = LogFileBuilder::new(|v| v.region_id = n as u64);
                    for kv in it {
                        b.add_encoded(&kv.key, &kv.value)
                    }
                    b
                })
        };
        let mut mfs = vec![];
        for i in 0..5 {
            let mf = st
                .build_flush(&log_path(i), &meta_path(i), gen_builder(i, 10))
                .await;
            mfs.push(mf);
        }
        mfs
    }

    #[test]
    fn test_parse_store_id_from_backupmeta_path() {
        assert_eq!(
            parse_store_id_from_backupmeta_path(
                "v1/backupmeta/000000000000012C000000000000002A-d0000000000000032l0000000000000064u00000000000000C8x0000000000000001.meta"
            ),
            Some(42)
        );
        assert_eq!(
            parse_store_id_from_backupmeta_path(
                "v1/backupmeta/000000000000012C-0000000000000032-0000000000000064-00000000000000C8.meta"
            ),
            None
        );
    }

    #[test]
    fn test_parse_approx_ts_range_from_backupmeta_path() {
        let p = "v1/backupmeta/000000000000012C000000000000002A-d0000000000000032l0000000000000064u00000000000000C8.meta";
        // min(default begin, min_ts) is used as approximate min_ts.
        assert_eq!(
            parse_approx_ts_range_from_backupmeta_path(p),
            Some((0x32, 0xC8))
        );

        let p = "v1/backupmeta/000000000000012C000000000000002A-d0000000000000096l0000000000000064u00000000000000C8.meta";
        assert_eq!(
            parse_approx_ts_range_from_backupmeta_path(p),
            Some((0x64, 0xC8))
        );
    }

    #[tokio::test]
    async fn test_load_from_storage() {
        let st = TmpStorage::create();
        let mfs = construct_storage(
            &st,
            |i| format!("v1/backupmeta/the-meta-{}.bin", i),
            |i| format!("out/the-log-{}.bin", i),
        )
        .await;

        tracing_active_tree::init();

        let mfs = &mfs;
        let st = &st;
        let test_for_concurrency = |n| async move {
            let mut ext = LoadFromExt::default();
            ext.prefetch_running_count = n;
            let storage = st.storage().clone() as Arc<dyn ExternalStorage>;
            let sst = StreamMetaStorage::load_from_ext(&storage, ext)
                .await
                .unwrap();
            let mut result = sst.try_collect::<Vec<_>>().await.unwrap();
            result.sort_by(|a, b| a.name.cmp(&b.name));
            assert_eq!(&result, mfs);
        };

        test_for_concurrency(1).await;
        test_for_concurrency(2).await;
        test_for_concurrency(16).await;
    }

    #[tokio::test]
    async fn test_load_from_ext_skips_empty_metadata_by_name() {
        use external_storage::UnpinReader;
        use futures::io::Cursor;

        let st = TmpStorage::create();
        let mfs = construct_storage(
            &st,
            |i| format!("v1/backupmeta/the-meta-{}.bin", i),
            |i| format!("out/the-log-{}.bin", i),
        )
        .await;

        let empty_meta = "v1/backupmeta/000000000000012C000000000000002A-d0000000000000000l0000000000000000u0000000000000000p0000000000000002.meta";
        let invalid_content = b"not a protobuf metadata".to_vec();
        st.storage()
            .write(
                empty_meta,
                UnpinReader(Box::new(Cursor::new(invalid_content.clone()))),
                invalid_content.len() as u64,
            )
            .await
            .unwrap();

        let storage = st.storage().clone() as Arc<dyn ExternalStorage>;
        let mut sst = StreamMetaStorage::load_from_ext(&storage, Default::default())
            .await
            .unwrap();
        let mut result = (&mut sst).try_collect::<Vec<_>>().await.unwrap();
        result.sort_by(|a, b| a.name.cmp(&b.name));
        assert_eq!(result, mfs);

        let stat = sst.take_statistic();
        assert_eq!(stat.meta_files_in, mfs.len() as u64);
        assert_eq!(stat.empty_meta_files_skipped, 1);
    }

    #[tokio::test]
    async fn test_merge_meta_edits() {
        let meta_path = |i| format!("v1/backupmeta/00000000-{i}.meta");
        let file_path = |i| format!("v1/00000000/00000000-{i}.log");
        let log_file_id = |name: String, offset: u64| LogFileId {
            physical: Arc::new(super::PhysicalFileInfo {
                name: Chars::from(name),
                size: 1024,
            }),
            offset,
            length: offset + 1,
        };
        let span = |i, i1, i2, i3| {
            let mut s = DeleteSpansOfFile::new();
            s.set_path(file_path(i));
            for offset in [i1, i2, i3] {
                s.mut_spans().push(log_file_id(file_path(i), offset).span());
            }
            s
        };
        let mut meta_edit1 = MetaEdit::new();
        meta_edit1.set_path(meta_path(1));
        meta_edit1.mut_delete_physical_files().push(file_path(1));
        meta_edit1.mut_delete_logical_files().push(span(2, 1, 2, 3));
        meta_edit1.mut_delete_logical_files().push(span(3, 1, 2, 3));
        let mut meta_edit2 = MetaEdit::new();
        meta_edit2.set_path(meta_path(1));
        meta_edit2.mut_delete_physical_files().push(file_path(2));
        meta_edit2.mut_delete_logical_files().push(span(3, 4, 5, 6));
        let mut meta_edit3 = MetaEdit::new();
        meta_edit3.set_path(meta_path(2));
        meta_edit3.mut_delete_physical_files().push(file_path(4));
        meta_edit3.mut_delete_logical_files().push(span(5, 1, 2, 3));
        let mut meta_edit4 = MetaEdit::new();
        meta_edit4.set_path(meta_path(2));
        meta_edit4.set_destruct_self(true);
        let mut mig1 = Migration::new();
        mig1.mut_edit_meta().push(meta_edit1);
        mig1.mut_edit_meta().push(meta_edit3);
        let mut mig2 = Migration::new();
        mig2.mut_edit_meta().push(meta_edit2);
        mig2.mut_edit_meta().push(meta_edit4);
        let migs = vec![mig1, mig2];
        let mefs = MetaEditFilters::from_migrations(migs).unwrap();
        assert!(mefs.should_fully_skip(&meta_path(2)));
        assert!(!mefs.should_fully_skip(&meta_path(1)));
        let f1 = mefs.0.get(&meta_path(1)).unwrap();
        assert!(!f1.should_retain(&log_file_id(file_path(1), 234)).unwrap());
        assert!(!f1.should_retain(&log_file_id(file_path(2), 435)).unwrap());
        for offset in 1..=6 {
            assert!(
                !f1.should_retain(&log_file_id(file_path(3), offset))
                    .unwrap()
            );
        }
        assert!(f1.should_retain(&log_file_id(file_path(3), 7)).unwrap());
    }

    #[test]
    fn test_duplicate_migration_spans_require_matching_lengths() {
        let migration = |length| {
            let mut mig = Migration::new();
            let edit = mig.mut_edit_meta().push_default();
            edit.set_path("dup.meta".into());
            let deletion = edit.mut_delete_logical_files().push_default();
            deletion.set_path("dup.log".into());
            deletion.mut_spans().push_default().set_length(length);
            mig
        };
        MetaEditFilters::from_migrations([migration(3), migration(3)]).unwrap();
        let err = MetaEditFilters::from_migrations([migration(3), migration(4)]).unwrap_err();
        assert!(err.to_string().contains("dup.log"), "{err}");
    }

    #[test]
    fn test_directory_prefix() {
        assert_eq!(super::directory_prefix("prefix"), "prefix/");
        assert_eq!(super::directory_prefix("prefix/"), "prefix/");
        assert_eq!(super::directory_prefix(""), "");
    }

    #[tokio::test]
    async fn test_metadata_scan_ignores_sibling_directory() {
        let st = TmpStorage::create();
        let path = "v1/backupmeta-old/000000000000012C0000000000000001-d0000000000000020l0000000000000040u00000000000000D0.meta";
        st.build_flush(
            "old.log",
            path,
            [LogFileBuilder::from_iter(
                KvGen::new([(1, 1, 42)].into_iter(), |_| vec![1]),
                |_| {},
            )],
        )
        .await;
        let storage: Arc<dyn ExternalStorage> = st.storage().clone();
        let scan = StreamMetaStorage::count_objects(
            storage.as_ref(),
            CountObjectsExt {
                calculate_shift_ts: true,
                from_ts: 0x40,
                until_ts: 0xD0,
            },
        )
        .await
        .unwrap();
        assert_eq!((scan.count, scan.shift_ts), (0, 0x40));
        let mut files = StreamMetaStorage::load_from_ext(&storage, LoadFromExt::default())
            .await
            .unwrap();
        assert!(files.try_next().await.unwrap().is_none());
    }

    #[tokio::test]
    async fn test_different_prefix() {
        let st = TmpStorage::create();
        let mfs = construct_storage(
            &st,
            |i| format!("my-fantastic-meta-dir/{}.meta", i),
            |i| format!("{}.log", i),
        )
        .await;

        let mut ext = LoadFromExt::default();
        ext.meta_prefix = "my-fantastic-meta-dir";
        let storage = st.storage().clone() as Arc<dyn ExternalStorage>;
        let sst = StreamMetaStorage::load_from_ext(&storage, ext)
            .await
            .unwrap();
        let mut result = sst.try_collect::<Vec<_>>().await.unwrap();
        result.sort_by(|a, b| a.name.cmp(&b.name));
        assert_eq!(result, mfs);
    }

    #[tokio::test]
    async fn test_filter_out_by_migs() {
        let st = TmpStorage::create();
        let meta = |i| format!("v1/backupmeta/{}.meta", i);
        let log = |i| format!("{}.log", i);
        let mut mfs = construct_storage(&st, meta, log).await;
        let mig = {
            let mut mig = Migration::new();

            mig.mut_edit_meta().push({
                let mut me = MetaEdit::new();
                me.path = meta(1);
                me.destruct_self = true;
                me
            });
            mig.mut_edit_meta().push({
                let mut me = MetaEdit::new();
                me.path = meta(0);
                me.mut_delete_logical_files().push({
                    let mut ds = DeleteSpansOfFile::new();
                    ds.set_path(log(0));
                    for index in [1, 3] {
                        ds.mut_spans()
                            .push(mfs[0].physical_files[0].files[index].id.span());
                    }
                    ds
                });
                me
            });

            mig
        };
        let mig2 = {
            let mut mig = Migration::new();

            mig.mut_edit_meta().push({
                let mut me = MetaEdit::new();
                me.path = meta(2);
                me.mut_delete_physical_files().push(log(2));
                me
            });
            mig
        };

        let s = MigrationStorageWrapper::new(st.storage().as_ref());
        s.write(mig.into()).await.unwrap();
        s.write(mig2.into()).await.unwrap();
        let storage = st.storage().clone() as Arc<dyn ExternalStorage>;
        let mut sst = StreamMetaStorage::load_from_ext(&storage, Default::default())
            .await
            .unwrap();

        // Manually apply the meta edits...
        mfs[0].physical_files[0].files.remove(3);
        mfs[0].physical_files[0].files.remove(1);
        mfs[2].physical_files.clear();
        mfs.remove(1);

        let mut result = (&mut sst).try_collect::<Vec<_>>().await.unwrap();
        result.sort_by(|a, b| a.name.cmp(&b.name));
        assert_eq!(result, mfs);

        let stat = sst.take_statistic();
        assert_eq!(stat.log_filtered_out_by_migration, 12);
        assert_eq!(stat.meta_filtered_out_by_migration, 1);
    }

    #[tokio::test]
    async fn test_count_objects_can_skip_shift_ts_calculation() {
        use external_storage::{ExternalStorage, UnpinReader};
        use futures::io::Cursor;

        let st = TmpStorage::create();
        let names = [
            // in range, min_begin_default=0x20
            "v1/backupmeta/000000000000012C0000000000000001-d0000000000000020l0000000000000064u00000000000000C8.meta",
            // out of range (min_ts > until), should not affect shift_ts
            "v1/backupmeta/000000000000012C0000000000000002-d0000000000000010l0000000000000100u0000000000000120.meta",
            // unparsable path should be counted but ignored when shard=None
            "v1/backupmeta/not-a-parsable-meta-name.meta",
        ];
        for name in names {
            st.storage()
                .write(name, UnpinReader(Box::new(Cursor::new(vec![]))), 0)
                .await
                .unwrap();
        }

        let result = StreamMetaStorage::count_objects(
            st.storage().as_ref(),
            CountObjectsExt {
                calculate_shift_ts: false,
                from_ts: 0x40,
                until_ts: 0xD0,
            },
        )
        .await
        .unwrap();
        assert_eq!(result.count, 3);
        assert_eq!(result.shift_ts, 0x40);
    }

    #[tokio::test]
    async fn test_count_objects_updates_shift_ts_when_enabled() {
        use external_storage::{ExternalStorage, UnpinReader};
        use futures::io::Cursor;

        let st = TmpStorage::create();
        let names = [
            // min_ts == until_ts still contributes to the shift.
            "v1/backupmeta/000000000000012C0000000000000001-d0000000000000020l00000000000000D0u00000000000000D0.meta",
            // in range, but min_begin_default is larger.
            "v1/backupmeta/000000000000012C0000000000000002-d0000000000000030l0000000000000040u00000000000000D0.meta",
            // empty, should be counted but should not affect shift_ts.
            "v1/backupmeta/000000000000012C0000000000000004-d0000000000000005l0000000000000040u00000000000000D0p0000000000000002.meta",
            // out of range (min_ts > until), should not affect shift_ts
            "v1/backupmeta/000000000000012C0000000000000003-d0000000000000010l0000000000000100u0000000000000120.meta",
        ];
        for name in names {
            st.storage()
                .write(name, UnpinReader(Box::new(Cursor::new(vec![]))), 0)
                .await
                .unwrap();
        }

        let result = StreamMetaStorage::count_objects(
            st.storage().as_ref(),
            CountObjectsExt {
                calculate_shift_ts: true,
                from_ts: 0x40,
                until_ts: 0xD0,
            },
        )
        .await
        .unwrap();
        assert_eq!(result.count, 4);
        assert_eq!(result.shift_ts, 0x20);
    }

    #[tokio::test]
    async fn test_count_objects_requires_parseable_path_when_shift_ts_enabled() {
        use external_storage::{ExternalStorage, UnpinReader};
        use futures::io::Cursor;

        let st = TmpStorage::create();
        st.storage()
            .write(
                "v1/backupmeta/not-a-parsable-meta-name.meta",
                UnpinReader(Box::new(Cursor::new(vec![]))),
                0,
            )
            .await
            .unwrap();

        let err = StreamMetaStorage::count_objects(
            st.storage().as_ref(),
            CountObjectsExt {
                calculate_shift_ts: true,
                from_ts: 0x40,
                until_ts: 0xD0,
            },
        )
        .await
        .unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
    }
}
