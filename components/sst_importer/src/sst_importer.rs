// Copyright 2018 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    borrow::Cow,
    cmp,
    collections::HashMap,
    fs::File,
    io::{self, BufReader, ErrorKind, Read},
    ops::Bound,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{Duration, SystemTime},
};

use collections::HashSet;
use dashmap::{DashMap, mapref::entry::Entry};
use encryption::{DataKeyManager, FileEncryptionInfo, MultiMasterKeyBackend};
use encryption_export::create_async_backend;
use engine_rocks::{RocksInMemoryFile, RocksInMemorySst, RocksSstReader, get_env};
use engine_traits::{
    CF_DEFAULT, CF_WRITE, CfName, ExternalSstFileInfo, IterOptions, Iterator, KvEngine,
    RefIterable, SstCompressionType, SstExt, SstMetaInfo, SstReader, SstWriter, SstWriterBuilder,
    util::check_key_in_range,
};
use external_storage::{
    ExternalStorage, RestoreConfig, compression_reader_dispatcher, encrypt_wrap_reader,
    wrap_with_checksum_reader_if_needed,
};
use file_system::{IoType, OpenOptions, get_io_rate_limiter};
use kvproto::{
    brpb::{CipherInfo, StorageBackend},
    encryptionpb::{EncryptionMethod, FileEncryptionInfo_oneof_mode, MasterKey},
    import_sstpb::{Range, *},
    kvrpcpb::ApiVersion,
    metapb::Region,
};
use tikv_util::{
    Either, HandyRwLock,
    codec::{
        bytes::{BytesEncoder, decode_bytes_in_place, encode_bytes},
        number::{NumberEncoder, U64_SIZE},
        stream_event::{EventEncoder, EventIterator, Iterator as EIterator},
    },
    debug, defer, error,
    future::RescheduleChecker,
    info,
    memory::{MemoryQuota, OwnedAllocated},
    resizable_threadpool::DeamonRuntimeHandle,
    sys::{SysQuota, thread::ThreadBuildWrapper},
    time::{Instant, Limiter},
    warn,
};
use tokio::{runtime::Runtime, sync::OnceCell};
use txn_types::{Key, TimeStamp, WriteRef, WriteType};

use crate::{
    Config, ConfigManager as ImportConfigManager, Error, Result,
    caching::cache_map::{CacheMap, ShareOwned},
    import_file::{ImportDir, ImportFile},
    import_mode::{ImportModeSwitcher, RocksDbMetricsFn},
    import_mode2::{HashRange, ImportModeSwitcherV2},
    metrics::*,
    sst_merge_iter::{BinaryIterator, DefaultSeekIterator},
    sst_writer::{RawSstWriter, TxnSstWriter},
    util,
};

pub struct LoadedFile {
    _permit: OwnedAllocated,
    content: Arc<[u8]>,
}

impl std::fmt::Debug for LoadedFile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LoadedFileInner")
            .field("content.len()", &self.content.len())
            .finish()
    }
}

impl ShareOwned for LoadedFile {
    type Shared = Arc<[u8]>;

    fn share_owned(&self) -> Self::Shared {
        Arc::clone(&self.content)
    }
}

#[derive(Default, Debug, Clone)]
pub struct DownloadExt<'a> {
    cache_key: Option<&'a str>,
    req_type: DownloadRequestType,
}

#[derive(Clone, Debug)]
pub struct DownloadFilesExtResult {
    pub range: Range,
    pub ssts: Vec<SstMeta>,
}

#[derive(Clone, Debug)]
pub enum DownloadedSstFile {
    Disk(String),
    Mem(Arc<DownloadedInMemorySst>),
}

#[derive(Debug)]
pub struct DownloadedInMemorySst {
    sst: RocksInMemorySst,
    _permit: OwnedAllocated,
}

struct DownloadedSstReader {
    reader: RocksSstReader,
    _file: DownloadedSstFile,
}

impl DownloadedSstFile {
    fn open_reader(&self, key_manager: Option<Arc<DataKeyManager>>) -> Result<DownloadedSstReader> {
        let reader = match self {
            DownloadedSstFile::Disk(path) => {
                let env = get_env(key_manager, get_io_rate_limiter())?;
                RocksSstReader::open_with_env(path, Some(env))?
            }
            DownloadedSstFile::Mem(sst) => sst.sst.open_reader()?,
        };
        reader.verify_checksum()?;
        Ok(DownloadedSstReader {
            reader,
            _file: self.clone(),
        })
    }
}

impl DownloadedSstReader {
    fn reader(&self) -> &RocksSstReader {
        &self.reader
    }
}

impl<'a> DownloadExt<'a> {
    pub fn cache_key(mut self, key: &'a str) -> Self {
        self.cache_key = Some(key);
        self
    }

    pub fn req_type(mut self, req_type: DownloadRequestType) -> Self {
        self.req_type = req_type;
        self
    }
}

#[derive(Clone, Debug)]
pub enum CacheKvFile {
    Mem(Arc<OnceCell<LoadedFile>>),
    Fs(Arc<PathBuf>),
    /// Tracks the state of a file download operation.
    /// This struct is used to prevent duplicate downloads of the same file.
    /// The `meta` field stores the SST file metadata, while `range` indicates
    /// the key range affected by the download operation.
    State(Arc<(SstMeta, OnceCell<Option<Range>>)>),
    /// Tracks latest MVCC batch downloads, which can produce both write and
    /// default CF output SSTs.
    LatestMvcc(Arc<(SstMeta, OnceCell<Option<DownloadFilesExtResult>>)>),
}

/// returns an error on an invalid internal state.
/// pass the error back to the client side for further debugging.
fn error(message: impl std::fmt::Display) -> Error {
    Error::Io(io::Error::other(format!(
        "internal error in TiKV: {}",
        message
    )))
}

/// Raftstore ingests SSTs only into explicitly named default and write CFs.
/// In particular, an empty name cannot be treated as an alias for default.
pub fn sst_cf_for_ingestion(name: &str) -> Option<CfName> {
    match name {
        CF_DEFAULT => Some(CF_DEFAULT),
        CF_WRITE => Some(CF_WRITE),
        _ => None,
    }
}

fn sst_path_str(path: &Path) -> Result<&str> {
    path.to_str()
        .ok_or_else(|| Error::InvalidSstPath(path.to_path_buf()))
}

fn download_cf(name: &str, engine_cfs: &[&str]) -> Result<CfName> {
    sst_cf_for_ingestion(name)
        .filter(|cf| engine_cfs.contains(cf))
        .ok_or_else(|| {
            Error::Io(io::Error::new(
                ErrorKind::InvalidInput,
                format!("unsupported column family {name:?} for SST download"),
            ))
        })
}

fn restore_config_from_crypter(crypter: Option<CipherInfo>, cipher_iv: &[u8]) -> RestoreConfig {
    let file_crypter = crypter.map(|c| FileEncryptionInfo {
        method: c.cipher_type,
        key: c.cipher_key,
        iv: cipher_iv.to_owned(),
    });
    RestoreConfig {
        file_crypter,
        ..Default::default()
    }
}

impl CacheKvFile {
    // get the ref count of item.
    pub fn ref_count(&self) -> usize {
        match self {
            CacheKvFile::Mem(buff) => {
                if let Some(a) = buff.get() {
                    return Arc::strong_count(&a.content);
                }
                Arc::strong_count(buff)
            }
            CacheKvFile::Fs(path) => Arc::strong_count(path),
            CacheKvFile::State(state) => Arc::strong_count(state),
            CacheKvFile::LatestMvcc(state) => Arc::strong_count(state),
        }
    }

    // check the item is expired.
    pub fn is_expired(&self, start: &Instant) -> bool {
        match self {
            // The expired duration for memory is 60s.
            CacheKvFile::Mem(_) => start.saturating_elapsed() >= Duration::from_secs(60),
            // The expired duration for local file is 10min.
            CacheKvFile::Fs(_) => start.saturating_elapsed() >= Duration::from_secs(600),
            // The expired duration for memory is 60s.
            CacheKvFile::State(_) => start.saturating_elapsed() >= Duration::from_secs(60),
            // The expired duration for download is 60s.
            CacheKvFile::LatestMvcc(_) => start.saturating_elapsed() >= Duration::from_secs(60),
        }
    }
}

/// SstImporter manages SST files that are waiting for ingesting.
pub struct SstImporter<E: KvEngine> {
    dir: ImportDir<E>,
    key_manager: Option<Arc<DataKeyManager>>,
    switcher: Either<ImportModeSwitcher, ImportModeSwitcherV2>,
    // TODO: lift api_version as a type parameter.
    api_version: ApiVersion,
    compression_types: HashMap<CfName, SstCompressionType>,

    cached_storage: CacheMap<StorageBackend>,
    // We need to keep reference to the runtime so background tasks won't be dropped.
    _download_rt: Runtime,
    file_locks: Arc<DashMap<String, (CacheKvFile, Instant)>>,
    memory_quota: Arc<MemoryQuota>,
    multi_master_keys_backend: MultiMasterKeyBackend,
}

impl<E: KvEngine> SstImporter<E> {
    pub fn new<P: AsRef<Path>>(
        cfg: &Config,
        import_dir: P,
        key_manager: Option<Arc<DataKeyManager>>,
        api_version: ApiVersion,
        raft_kv_v2: bool,
    ) -> Result<Self> {
        let switcher = if raft_kv_v2 {
            Either::Right(ImportModeSwitcherV2::new(cfg))
        } else {
            Either::Left(ImportModeSwitcher::new(cfg))
        };
        let cached_storage = CacheMap::default();
        // We are going to run some background tasks here, (hyper needs to maintain the
        // connection, the cache map needs gc intervally.) so we must create a
        // multi-thread runtime, given there isn't blocking, a single thread runtime is
        // enough.
        let download_rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .thread_name("sst_import_misc")
            .with_sys_and_custom_hooks(
                || {
                    file_system::set_io_type(IoType::Import);
                },
                || {},
            )
            .enable_all()
            .build()?;
        download_rt.spawn(cached_storage.gc_loop());

        let memory_limit = Self::calcualte_usage_mem(cfg.memory_use_ratio);
        info!(
            "sst importer memory limit when apply";
            "ratio" => cfg.memory_use_ratio,
            "size" => ?memory_limit,
        );
        let dir = ImportDir::new(import_dir)?;

        Ok(SstImporter {
            dir,
            key_manager,
            switcher,
            api_version,
            compression_types: HashMap::with_capacity(2),
            file_locks: Arc::new(DashMap::default()),
            cached_storage,
            _download_rt: download_rt,
            memory_quota: Arc::new(MemoryQuota::new(memory_limit as _)),
            multi_master_keys_backend: MultiMasterKeyBackend::new(),
        })
    }

    pub fn ranges_enter_import_mode(&self, ranges: Vec<Range>) {
        if let Either::Right(ref switcher) = self.switcher {
            switcher.ranges_enter_import_mode(ranges)
        } else {
            unreachable!();
        }
    }

    pub fn clear_import_mode_regions(&self, ranges: Vec<Range>) {
        if let Either::Right(ref switcher) = self.switcher {
            switcher.clear_import_mode_range(ranges);
        } else {
            unreachable!();
        }
    }

    // it always returns false for v1
    pub fn region_in_import_mode(&self, region: &Region) -> bool {
        if let Either::Right(ref switcher) = self.switcher {
            switcher.region_in_import_mode(region)
        } else {
            false
        }
    }

    // it always returns false for v1
    pub fn range_in_import_mode(&self, range: &Range) -> bool {
        if let Either::Right(ref switcher) = self.switcher {
            switcher.range_in_import_mode(range)
        } else {
            false
        }
    }

    pub fn ranges_in_import(&self) -> HashSet<HashRange> {
        if let Either::Right(ref switcher) = self.switcher {
            switcher.ranges_in_import()
        } else {
            unreachable!()
        }
    }

    fn calcualte_usage_mem(mem_ratio: f64) -> u64 {
        ((SysQuota::memory_limit_in_bytes() as f64) * mem_ratio) as u64
    }

    pub fn set_compression_type(
        &mut self,
        cf_name: CfName,
        compression_type: Option<SstCompressionType>,
    ) {
        if let Some(ct) = compression_type {
            self.compression_types.insert(cf_name, ct);
        } else {
            self.compression_types.remove(cf_name);
        }
    }

    pub fn start_switch_mode_check(&self, executor: &DeamonRuntimeHandle, db: Option<E>) {
        match &self.switcher {
            Either::Left(switcher) => switcher.start_resizable_threads(executor, db.unwrap()),
            Either::Right(switcher) => switcher.start_resizable_threads(executor),
        }
    }

    pub fn get_path(&self, meta: &SstMeta) -> PathBuf {
        let path = self.dir.join_for_read(meta).unwrap();
        path.save
    }

    pub fn get_total_size(&self) -> Result<u64> {
        let mut total_size = 0;
        for entry in file_system::read_dir(self.dir.get_root_dir())? {
            match entry.and_then(|e| e.metadata().map(|m| (e, m))) {
                Ok((_, m)) => {
                    if !m.is_file() {
                        continue;
                    }
                    total_size += m.len();
                }
                Err(e) if e.kind() == ErrorKind::NotFound => continue,
                Err(e) => return Err(Error::from(e)),
            };
        }
        Ok(total_size)
    }

    pub fn create(&self, meta: &SstMeta) -> Result<ImportFile> {
        match self.dir.create(meta, self.key_manager.clone()) {
            Ok(f) => {
                info!("create"; "file" => ?f);
                Ok(f)
            }
            Err(e) => {
                error!(%e; "create failed"; "meta" => ?meta,);
                Err(e)
            }
        }
    }

    pub fn delete(&self, meta: &SstMeta) -> Result<()> {
        match self.dir.delete(meta, self.key_manager.as_deref()) {
            Ok(path) => {
                info!("delete"; "path" => ?path);
                Ok(())
            }
            Err(e) => {
                error!(%e; "delete failed"; "meta" => ?meta,);
                Err(e)
            }
        }
    }

    pub fn remove_dir(&self, prefix: &str) -> Result<()> {
        let path = self.dir.get_root_dir().join(prefix);
        if path.exists() {
            file_system::remove_dir_all(&path)?;
            info!("directory {:?} has been removed", path);
        }
        Ok(())
    }

    pub fn validate(&self, meta: &SstMeta) -> Result<SstMetaInfo> {
        self.dir.validate(meta, self.key_manager.clone())
    }

    /// check if api version of sst files are compatible
    pub fn check_api_version(&self, metas: &[SstMeta]) -> Result<bool> {
        self.dir
            .check_api_version(metas, self.key_manager.clone(), self.api_version)
    }

    pub fn ingest(&self, metas: &[SstMetaInfo], engine: &E) -> Result<()> {
        match self
            .dir
            .ingest(metas, engine, self.key_manager.clone(), self.api_version)
        {
            Ok(..) => {
                info!("ingest"; "metas" => ?metas);
                Ok(())
            }
            Err(e) => {
                error!(%e; "ingest failed"; "metas" => ?metas, );
                Err(e)
            }
        }
    }

    pub fn verify_checksum(&self, metas: &[SstMeta]) -> Result<()> {
        self.dir.verify_checksum(metas, self.key_manager.clone())
    }

    pub fn exist(&self, meta: &SstMeta) -> bool {
        self.dir.exist(meta).unwrap_or(false)
    }

    fn acquire_range_download_lock(
        &self,
        lock_key: String,
        meta: &SstMeta,
        name: &str,
    ) -> Result<Arc<(SstMeta, OnceCell<Option<Range>>)>> {
        match self.file_locks.entry(lock_key) {
            Entry::Occupied(mut entry) => match entry.get_mut() {
                (CacheKvFile::State(state), last_used) => {
                    if state.0 != *meta {
                        error!("same uuid, but different download meta"; "meta" => ?meta, "name" => name);
                        return Err(Error::MisMatchRequest);
                    }
                    info!("duplicate download request ignored"; "meta" => ?meta, "name" => name);
                    *last_used = Instant::now();
                    Ok(Arc::clone(state))
                }
                _ => {
                    error!("mismatched request type for download"; "meta" => ?meta, "name" => name);
                    Err(Error::MisMatchRequest)
                }
            },
            Entry::Vacant(entry) => {
                let cache = Arc::new((meta.clone(), OnceCell::new()));
                entry.insert((CacheKvFile::State(Arc::clone(&cache)), Instant::now()));
                Ok(cache)
            }
        }
    }

    fn acquire_latest_mvcc_download_lock(
        &self,
        lock_key: String,
        meta: &SstMeta,
    ) -> Result<Arc<(SstMeta, OnceCell<Option<DownloadFilesExtResult>>)>> {
        match self.file_locks.entry(lock_key) {
            Entry::Occupied(mut entry) => match entry.get_mut() {
                (CacheKvFile::LatestMvcc(state), last_used) => {
                    if state.0 != *meta {
                        error!("same uuid, but different latest MVCC download meta"; "meta" => ?meta);
                        return Err(Error::MisMatchRequest);
                    }
                    info!("duplicate latest MVCC download request ignored"; "meta" => ?meta);
                    *last_used = Instant::now();
                    Ok(Arc::clone(state))
                }
                _ => {
                    error!("mismatched request type for latest MVCC download"; "meta" => ?meta);
                    Err(Error::MisMatchRequest)
                }
            },
            Entry::Vacant(entry) => {
                let cache = Arc::new((meta.clone(), OnceCell::new()));
                entry.insert((CacheKvFile::LatestMvcc(Arc::clone(&cache)), Instant::now()));
                Ok(cache)
            }
        }
    }

    fn remove_range_download_lock(
        &self,
        lock_key: &str,
        state: Arc<(SstMeta, OnceCell<Option<Range>>)>,
    ) {
        let state_weak = Arc::downgrade(&state);
        drop(state);
        self.file_locks.remove_if(lock_key, |_, (cached, _)| {
            // Keep the entry while other requests still hold the same lock
            // state. The last strong ref should be the map entry itself.
            matches!(
                cached,
                CacheKvFile::State(existing)
                    if state_weak.ptr_eq(&Arc::downgrade(existing)) && Arc::strong_count(existing) == 1
            )
        });
    }

    fn remove_latest_mvcc_download_lock(
        &self,
        lock_key: &str,
        state: Arc<(SstMeta, OnceCell<Option<DownloadFilesExtResult>>)>,
    ) {
        let state_weak = Arc::downgrade(&state);
        drop(state);
        self.file_locks.remove_if(lock_key, |_, (cached, _)| {
            // Keep the entry while other requests still hold the same lock
            // state. The last strong ref should be the map entry itself.
            matches!(
                cached,
                CacheKvFile::LatestMvcc(existing)
                    if state_weak.ptr_eq(&Arc::downgrade(existing)) && Arc::strong_count(existing) == 1
            )
        });
    }

    // Reuse must not delete or rebuild published files: raftstore may already
    // be ingesting or cleaning them up. BR retries with a new UUID on error.
    fn open_existing_sst(&self, path: &Path) -> Result<(E::SstReader, Option<Range>)> {
        let reader = E::SstReader::open(sst_path_str(path)?, self.key_manager.clone())?;
        reader.verify_checksum()?;
        let range = Self::read_existing_sst_range(&reader)?;
        Ok((reader, range))
    }

    fn reuse_error(path: &Path, err: Error) -> Error {
        // BR interprets some RocksDB messages as backup decryption failures.
        // Keep the underlying local error in the TiKV log.
        warn!("failed to reuse local SST"; "path" => ?path, "err" => %err);
        Error::Io(io::Error::other("failed to reuse local SST"))
    }

    fn read_existing_sst_range(sst_reader: &E::SstReader) -> Result<Option<Range>> {
        let mut iter = sst_reader.iter(IterOptions::default())?;
        if !iter.seek_to_first()? {
            return Ok(None);
        }
        let start_key = keys::origin_key(iter.key()).to_vec();
        iter.seek_to_last()?;
        let end_key = keys::origin_key(iter.key()).to_vec();

        let mut range = Range::default();
        range.set_start(start_key);
        range.set_end(end_key);
        Ok(Some(range))
    }

    fn open_latest_mvcc_output(&self, path: &Path) -> Result<(Range, u64, E::SstReader)> {
        let (reader, range) = self
            .open_existing_sst(path)
            .map_err(|err| Self::reuse_error(path, err))?;
        let range = range.ok_or_else(|| Error::BadFormat("empty local latest MVCC SST".into()))?;
        Ok((range, file_system::get_file_size(path)?, reader))
    }

    fn write_sst_needs_default_output(sst_reader: &E::SstReader) -> Result<bool> {
        let mut iter = sst_reader.iter(IterOptions::default())?;
        iter.seek_to_first()?;
        while iter.valid()? {
            let write = WriteRef::parse(iter.value()).map_err(|e| {
                Error::BadFormat(format!(
                    "write {}: {}",
                    log_wrappers::Value::key(keys::origin_key(iter.key())),
                    e
                ))
            })?;
            if write.write_type == WriteType::Put && write.short_value.is_none() {
                return Ok(true);
            }
            iter.next()?;
        }
        Ok(false)
    }

    fn try_reuse_existing_sst(&self, path: &Path, meta: &SstMeta) -> Result<Option<Option<Range>>> {
        if !path.try_exists()? {
            return Ok(None);
        }
        let (_, range) = self
            .open_existing_sst(path)
            .map_err(|err| Self::reuse_error(path, err))?;
        info!("reuse existing downloaded SST"; "meta" => ?meta, "path" => ?path, "range" => ?range);
        Ok(Some(range))
    }

    fn source_download_path_for_output(
        &self,
        meta: &SstMeta,
        output_save_path: &Path,
    ) -> Result<crate::import_file::ImportPath> {
        let mut path = self.dir.join_for_write(meta)?;
        let source_name = path
            .temp
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or_else(|| Error::InvalidSstPath(path.temp.clone()))?;
        let output_name = output_save_path
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or_else(|| Error::InvalidSstPath(output_save_path.to_path_buf()))?;
        path.temp
            .set_file_name(format!("{source_name}.for-{output_name}.tmp"));
        Ok(path)
    }

    fn try_reuse_existing_latest_mvcc_ssts(
        &self,
        basic_meta: &SstMeta,
        has_default_input: bool,
    ) -> Result<Option<DownloadFilesExtResult>> {
        let mut write_meta = basic_meta.clone();
        write_meta.set_cf_name(CF_WRITE.to_owned());
        let write_path = self.dir.join_for_write(&write_meta)?;
        let mut default_meta = basic_meta.clone();
        default_meta.set_cf_name(CF_DEFAULT.to_owned());
        let default_path = self.dir.join_for_write(&default_meta)?;
        let write_exists = write_path.save.try_exists()?;
        let default_exists = default_path.save.try_exists()?;
        if !write_exists && !default_exists {
            self.remove_file_if_exists_no_throw(&write_path.temp);
            self.remove_file_if_exists_no_throw(&default_path.temp);
            return Ok(None);
        }
        if !write_exists {
            return Err(Error::BadFormat(
                "missing local latest MVCC write SST".into(),
            ));
        }
        if default_exists && !has_default_input {
            warn!("unexpected latest MVCC default SST for a write-only request";
                "meta" => ?basic_meta, "default_path" => ?default_path.save);
            return Err(Error::MisMatchRequest);
        }

        let (mut range, write_length, write_reader) =
            self.open_latest_mvcc_output(&write_path.save)?;
        let mut ssts = Vec::with_capacity(2);
        write_meta.set_length(write_length);
        ssts.push(write_meta);

        if default_exists {
            let (default_range, default_length, _) =
                self.open_latest_mvcc_output(&default_path.save)?;
            range.set_end(cmp::max(range.get_end(), default_range.get_end()).to_vec());
            default_meta.set_length(default_length);
            ssts.push(default_meta);
        } else if has_default_input {
            // A write-only merge cannot finish if a selected Put needs a
            // default value. Mixed inputs can legitimately produce just writes.
            if Self::write_sst_needs_default_output(&write_reader)
                .map_err(|err| Self::reuse_error(&write_path.save, err))?
            {
                return Err(Error::BadFormat(
                    "missing required local latest MVCC default SST".into(),
                ));
            }
        }

        info!("reuse existing latest MVCC SSTs"; "meta" => ?basic_meta, "range" => ?range, "ssts" => ?ssts);
        Ok(Some(DownloadFilesExtResult { range, ssts }))
    }

    // Downloads an SST file from an external storage.
    //
    // This method is blocking. It performs the following transformations before
    // writing to disk:
    //
    //  1. only KV pairs in the *inclusive* range (`[start, end]`) are used. (set
    //     the range to `["", ""]` to import everything).
    //  2. keys are rewritten according to the given rewrite rule.
    //
    // Both the range and rewrite keys are specified using origin keys. However,
    // the SST itself should be data keys (contain the `z` prefix). The range
    // should be specified using keys after rewriting, to be consistent with the
    // region info in PD.
    //
    // This method returns the *inclusive* key range (`[start, end]`) of SST
    // file created, or returns None if the SST is empty.
    pub async fn download_ext(
        &self,
        meta: &SstMeta,
        backend: &StorageBackend,
        name: &str,
        rewrite_rule: &RewriteRule,
        crypter: Option<CipherInfo>,
        speed_limiter: Limiter,
        engine: E,
        ext: DownloadExt<'_>,
    ) -> Result<Option<Range>> {
        debug!("download start";
            "meta" => ?meta,
            "url" => ?backend,
            "name" => name,
            "rewrite_rule" => ?rewrite_rule,
            "speed_limit" => speed_limiter.speed_limit(),
        );
        let cf = download_cf(meta.get_cf_name(), &engine.cf_names())?;
        let path = self.dir.join_for_write(meta)?;
        let lock_key = path.save.to_string_lossy().to_string();
        let lock_state = self.acquire_range_download_lock(lock_key.clone(), meta, name)?;

        let res = lock_state
            .1
            .get_or_try_init(|| async {
                let reused = self.try_reuse_existing_sst(&path.save, meta)?;
                self.remove_file_if_exists_no_throw(&path.temp);
                if let Some(range) = reused {
                    return Ok(range);
                }
                let result = self
                    .do_download_ext_after_lock_check(
                        &path,
                        meta,
                        cf,
                        backend,
                        name,
                        rewrite_rule,
                        crypter,
                        &speed_limiter,
                        engine,
                        ext,
                    )
                    .await;
                if result.is_err() {
                    self.remove_file_if_exists_no_throw(&path.temp);
                    self.remove_file_if_exists_no_throw(&path.save);
                }
                result
            })
            .await
            .map(|r| r.to_owned());
        self.remove_range_download_lock(&lock_key, lock_state);

        match res {
            Ok(r) => {
                info!("download"; "meta" => ?meta, "name" => name, "range" => ?r);
                Ok(r)
            }
            Err(e) => {
                warn!("download failed"; "meta" => ?meta, "name" => name, "err" => %e);
                Err(e)
            }
        }
    }

    pub async fn download_files_ext_with_ssts(
        &self,
        basic_meta: &SstMeta,
        metas: &HashMap<String, SstMeta>,
        backend: &StorageBackend,
        rewrite_rule: &RewriteRule,
        crypter: Option<CipherInfo>,
        speed_limiter: Limiter,
        engine: E,
        ext: DownloadExt<'_>,
    ) -> Result<Option<Range>> {
        debug!("download start";
            "metas" => ?basic_meta,
            "url" => ?backend,
            "rewrite_rule" => ?rewrite_rule,
            "speed_limit" => speed_limiter.speed_limit(),
        );
        let cf = download_cf(basic_meta.get_cf_name(), &engine.cf_names())?;
        if metas.values().any(|meta| meta.get_cf_name() != cf) {
            return Err(Error::Io(io::Error::new(
                ErrorKind::InvalidInput,
                "batch_download requires all SSTs to have the same column family",
            )));
        }
        let output_path = self.dir.join_for_write(basic_meta)?;
        let lock_key = output_path.save.to_string_lossy().to_string();
        let lock_state = self.acquire_range_download_lock(
            lock_key.clone(),
            basic_meta,
            "batch_download_files_ext",
        )?;

        let res = lock_state
            .1
            .get_or_try_init(|| async {
                let reused = self.try_reuse_existing_sst(&output_path.save, basic_meta)?;
                self.remove_file_if_exists_no_throw(&output_path.temp);
                if let Some(range) = reused {
                    return Ok(range);
                }
                self.download_files_ext_with_ssts_after_lock_check(
                    output_path,
                    basic_meta,
                    cf,
                    metas,
                    backend,
                    rewrite_rule,
                    crypter,
                    speed_limiter,
                    engine,
                    ext,
                )
                .await
            })
            .await
            .map(|r| r.to_owned());
        self.remove_range_download_lock(&lock_key, lock_state);

        match res {
            Ok(r) => {
                info!("download"; "meta" => ?basic_meta, "range" => ?r);
                Ok(r)
            }
            Err(e) => {
                error!(%e; "download failed"; "meta" => ?basic_meta,);
                Err(e)
            }
        }
    }

    async fn download_files_ext_with_ssts_after_lock_check(
        &self,
        output_path: crate::import_file::ImportPath,
        basic_meta: &SstMeta,
        cf: CfName,
        metas: &HashMap<String, SstMeta>,
        backend: &StorageBackend,
        rewrite_rule: &RewriteRule,
        crypter: Option<CipherInfo>,
        speed_limiter: Limiter,
        engine: E,
        ext: DownloadExt<'_>,
    ) -> Result<Option<Range>> {
        let mut sst_readers = Vec::new();
        let clean_paths = Mutex::new(Vec::<PathBuf>::new());
        defer! {
            for path in clean_paths.lock().unwrap().iter() {
                self.remove_file_if_exists_no_throw(path)
            }
        };
        // All peers must merge equally ranked writes in the same order.
        let mut sorted_metas: Vec<_> = metas.iter().collect();
        sorted_metas.sort_unstable_by_key(|&(name, _)| name);
        for (name, meta) in sorted_metas {
            let path = self.source_download_path_for_output(meta, &output_path.save)?;
            clean_paths.lock().unwrap().push(path.temp.clone());
            let downloaded = self
                .do_download_sst_file(
                    &path,
                    meta,
                    backend,
                    name,
                    crypter.clone(),
                    &speed_limiter,
                    ext.cache_key.unwrap_or(""),
                    true,
                )
                .await?;
            let sst_reader = downloaded.open_reader(self.key_manager.clone())?;
            sst_readers.push(sst_reader);
        }

        fail::fail_point!("download_files_ext_after_download", |msg| {
            let msg = msg.unwrap_or_else(|| "download files ext injected error".to_string());
            Err(Error::ErrorWrapper(msg))
        });

        let (range_start, range_end) =
            self.do_pre_rewrite(basic_meta, rewrite_rule, ext.req_type)?;
        let iter_option = batch_download_iter_options(&range_end);
        let mut sst_iters = Vec::with_capacity(sst_readers.len());
        for sst_reader in &sst_readers {
            let sst_iter = sst_reader.reader().iter(iter_option.clone())?;
            sst_iters.push(sst_iter);
        }
        let mut sst_iter = if cf == CF_WRITE {
            BinaryIterator::for_write_cf(sst_iters)
        } else {
            BinaryIterator::new(sst_iters)
        };

        let result = self
            .do_rewrite_keys(
                &output_path.save,
                rewrite_rule,
                range_start,
                range_end,
                &mut sst_iter,
                cf,
                engine,
                ext.req_type,
                Instant::now(),
            )
            .await;
        if result.is_err() {
            self.remove_file_if_exists_no_throw(&output_path.save);
        }
        result
    }

    pub async fn download_files_ext_with_latest_mvcc(
        &self,
        basic_meta: &SstMeta,
        metas: &HashMap<String, SstMeta>,
        backend: &StorageBackend,
        rewrite_rule: &RewriteRule,
        crypter: Option<CipherInfo>,
        speed_limiter: Limiter,
        engine: E,
        ext: DownloadExt<'_>,
    ) -> Result<Option<DownloadFilesExtResult>> {
        debug!("download start";
            "metas" => ?basic_meta,
            "rewrite_rule" => ?rewrite_rule,
            "speed_limit" => speed_limiter.speed_limit(),
        );
        let cfs = engine.cf_names();
        download_cf(basic_meta.get_cf_name(), &cfs)?;
        let mut has_write = false;
        let mut has_default_input = false;
        for meta in metas.values() {
            let cf = download_cf(meta.get_cf_name(), &cfs)?;
            has_write |= cf == CF_WRITE;
            has_default_input |= cf == CF_DEFAULT;
        }
        if !has_write {
            return Err(Error::Io(io::Error::new(
                ErrorKind::InvalidInput,
                "batch_download_latest_mvcc requires at least one write CF SST",
            )));
        }
        let mut write_meta = basic_meta.clone();
        write_meta.set_cf_name(CF_WRITE.to_owned());
        let write_path = self.dir.join_for_write(&write_meta)?;
        let lock_key = write_path.save.to_string_lossy().to_string();
        let lock_state = self.acquire_latest_mvcc_download_lock(lock_key.clone(), basic_meta)?;

        let res = lock_state
            .1
            .get_or_try_init(|| async {
                if let Some(result) =
                    self.try_reuse_existing_latest_mvcc_ssts(basic_meta, has_default_input)?
                {
                    return Ok(Some(result));
                }
                self.download_files_ext_with_latest_mvcc_after_lock_check(
                    write_path.clone(),
                    basic_meta,
                    metas,
                    backend,
                    rewrite_rule,
                    crypter,
                    speed_limiter,
                    engine,
                    ext,
                )
                .await
            })
            .await
            .map(|r| r.to_owned());
        self.remove_latest_mvcc_download_lock(&lock_key, lock_state);

        match res {
            Ok(r) => {
                info!("download"; "meta" => ?basic_meta, "range" => ?r);
                Ok(r)
            }
            Err(e) => {
                error!(%e; "download failed"; "meta" => ?basic_meta,);
                Err(e)
            }
        }
    }

    async fn download_files_ext_with_latest_mvcc_after_lock_check(
        &self,
        write_output_path: crate::import_file::ImportPath,
        basic_meta: &SstMeta,
        metas: &HashMap<String, SstMeta>,
        backend: &StorageBackend,
        rewrite_rule: &RewriteRule,
        crypter: Option<CipherInfo>,
        speed_limiter: Limiter,
        engine: E,
        ext: DownloadExt<'_>,
    ) -> Result<Option<DownloadFilesExtResult>> {
        let clean_paths = Mutex::new(Vec::<PathBuf>::new());
        defer! {
            for path in clean_paths.lock().unwrap().iter() {
                self.remove_file_if_exists_no_throw(path)
            }
        };
        let mut readers_with_cf_name = Vec::with_capacity(metas.len());
        // All peers must use the same first match for a duplicate default CF key.
        let mut sorted_metas: Vec<_> = metas.iter().collect();
        sorted_metas.sort_unstable_by_key(|&(name, _)| name);
        for (name, meta) in sorted_metas {
            let path = self.source_download_path_for_output(meta, &write_output_path.save)?;
            clean_paths.lock().unwrap().push(path.temp.clone());
            let downloaded = self
                .do_download_sst_file(
                    &path,
                    meta,
                    backend,
                    name,
                    crypter.clone(),
                    &speed_limiter,
                    ext.cache_key.unwrap_or(""),
                    true,
                )
                .await?;
            let reader = downloaded.open_reader(self.key_manager.clone())?;
            readers_with_cf_name.push((reader, meta.get_cf_name()));
        }

        fail::fail_point!("download_files_ext_after_download", |msg| {
            let msg = msg.unwrap_or_else(|| "download files ext injected error".to_string());
            Err(Error::ErrorWrapper(msg))
        });

        let (range_start, range_end) =
            self.do_pre_rewrite(basic_meta, rewrite_rule, ext.req_type)?;
        let mut write_sst_iters = Vec::new();
        let mut default_sst_iters = Vec::new();
        for (reader, cf_name) in &readers_with_cf_name {
            let reader = reader.reader();
            if *cf_name == CF_WRITE {
                write_sst_iters.push(reader.iter(batch_download_iter_options(&range_end))?);
            } else {
                // A selected write's start_ts can sort after its commit_ts.
                // Only the write scan is bounded here. Default uses exact seeks.
                default_sst_iters
                    .push(reader.iter(batch_download_iter_options(&Bound::Unbounded))?);
            }
        }

        let mut write_iter = BinaryIterator::for_write_cf(write_sst_iters);
        let mut default_iter = DefaultSeekIterator::new(default_sst_iters);
        let mut wm = basic_meta.clone();
        wm.set_cf_name(CF_WRITE.to_owned());
        let write_path = self.dir.join_for_write(&wm)?;
        let mut dm = basic_meta.clone();
        dm.set_cf_name(CF_DEFAULT.to_owned());
        let default_path = self.dir.join_for_write(&dm)?;
        self.do_rewrite_keys_txn_write_default_merged(
            write_path.save,
            default_path.save,
            rewrite_rule,
            range_start,
            range_end,
            &mut write_iter,
            &mut default_iter,
            engine,
            ext.req_type,
            Instant::now(),
        )
        .await
        .map(move |res| {
            res.map(|(range, write_info, default_info)| {
                let mut ssts = Vec::with_capacity(2);
                let mut write_meta = wm;
                write_meta.set_length(write_info.file_size());
                ssts.push(write_meta);

                if let Some(default_info) = default_info {
                    let mut default_meta = dm;
                    default_meta.set_length(default_info.file_size());
                    ssts.push(default_meta);
                }

                DownloadFilesExtResult { range, ssts }
            })
        })
    }

    pub fn enter_normal_mode(&self, db: E, mf: RocksDbMetricsFn) -> Result<bool> {
        if let Either::Left(ref switcher) = self.switcher {
            switcher.enter_normal_mode(&db, mf)
        } else {
            unreachable!();
        }
    }

    pub fn enter_import_mode(&self, db: E, mf: RocksDbMetricsFn) -> Result<bool> {
        if let Either::Left(ref switcher) = self.switcher {
            switcher.enter_import_mode(&db, mf)
        } else {
            unreachable!();
        }
    }

    pub fn get_mode(&self) -> SwitchMode {
        if let Either::Left(ref switcher) = self.switcher {
            switcher.get_mode()
        } else {
            // v2 should use region_in_import_mode/range_in_import_mode to check regional
            // mode
            SwitchMode::Normal
        }
    }

    #[cfg(test)]
    fn download_file_from_external_storage(
        &self,
        file_length: u64,
        src_file_name: &str,
        dst_file: PathBuf,
        backend: &StorageBackend,
        speed_limiter: &Limiter,
        restore_config: RestoreConfig,
    ) -> Result<()> {
        self._download_rt
            .block_on(self.async_download_file_from_external_storage(
                file_length,
                src_file_name,
                dst_file,
                backend,
                speed_limiter,
                "",
                restore_config,
            ))
    }

    /// Create an external storage by the backend, and cache it with the key.
    /// If the cache exists, return it directly.
    pub fn external_storage_or_cache(
        &self,
        backend: &StorageBackend,
        cache_id: &str,
    ) -> Result<Arc<dyn ExternalStorage>> {
        // The `DashMap` locks the entry to ensure that only one thread loads the
        // credentials at a time. However, if the thread gets blocked during the
        // loading process, it can lead to a deadlock. To avoid this, blocking
        // operations must be performed outside of the `DashMap`.
        tokio::task::block_in_place(|| self.external_storage_or_cache_internal(backend, cache_id))
    }

    fn external_storage_or_cache_internal(
        &self,
        backend: &StorageBackend,
        cache_id: &str,
    ) -> Result<Arc<dyn ExternalStorage>> {
        // prepare to download the file from the external_storage
        // TODO: pass a config to support hdfs
        let ext_storage = if cache_id.is_empty() {
            EXT_STORAGE_CACHE_COUNT.with_label_values(&["skip"]).inc();
            let s = external_storage::create_storage(backend, Default::default())?;
            Arc::from(s)
        } else {
            self.cached_storage.cached_or_create(cache_id, backend)?
        };
        Ok(ext_storage)
    }

    async fn async_download_file_from_external_storage(
        &self,
        file_length: u64,
        src_file_name: &str,
        dst_file: PathBuf,
        backend: &StorageBackend,
        speed_limiter: &Limiter,
        cache_key: &str,
        restore_config: RestoreConfig,
    ) -> Result<()> {
        let start_read = Instant::now();
        if let Some(p) = dst_file.parent() {
            file_system::create_dir_all(p).or_else(|e| {
                if e.kind() == ErrorKind::AlreadyExists {
                    Ok(())
                } else {
                    Err(e)
                }
            })?;
        }

        let ext_storage = self.external_storage_or_cache(backend, cache_key)?;
        let ext_storage = self.auto_encrypt_local_file_if_needed(ext_storage);

        let result = ext_storage
            .restore(
                src_file_name,
                dst_file.clone(),
                file_length,
                speed_limiter,
                restore_config,
            )
            .await;

        if let Err(err) = result {
            warn!("download failed, cleaning up temporary file";
                "src_file" => src_file_name,
                "dst_file" => %dst_file.display(),
                "error" => %err
            );
            self.remove_file_if_exists_no_throw(&dst_file);
            return Err(Error::CannotReadExternalStorage {
                url: util::url_for(&ext_storage),
                name: src_file_name.to_owned(),
                local_path: dst_file,
                err,
            });
        }

        // Only record successful download bytes
        IMPORTER_DOWNLOAD_BYTES.observe(file_length as _);

        OpenOptions::new()
            .append(true)
            .open(dst_file)?
            .sync_data()?;

        IMPORTER_DOWNLOAD_DURATION
            .with_label_values(&["read"])
            .observe(start_read.saturating_elapsed().as_secs_f64());

        debug!("successfully download the file";
            "name" => src_file_name,
            "url"  => %util::url_for(&ext_storage),
        );
        Ok(())
    }

    pub fn update_config_memory_use_ratio(&self, cfg_mgr: &ImportConfigManager) {
        let mem_ratio = cfg_mgr.rl().memory_use_ratio;
        let memory_limit = Self::calcualte_usage_mem(mem_ratio) as usize;

        if self.memory_quota.capacity() != memory_limit {
            self.memory_quota.set_capacity(memory_limit);
            info!("update importer config";
                "memory_use_ratio" => mem_ratio,
                "size" => memory_limit,
            )
        }
    }

    pub fn shrink_by_tick(&self) -> usize {
        let mut shrink_buff_size: usize = 0;
        let mut retain_buff_size: usize = 0;
        let mut shrink_files: Vec<PathBuf> = Vec::default();
        let mut retain_file_count = 0_usize;

        self.file_locks.retain(|_, (c, start)| {
            let mut need_retain = true;
            match c {
                CacheKvFile::Mem(buff) => {
                    let buflen = buff.get().map(|v| v.content.len()).unwrap_or_default();
                    // The term of recycle memeory is 60s.
                    if c.ref_count() == 1 && c.is_expired(start) {
                        CACHE_EVENT.with_label_values(&["remove"]).inc();
                        need_retain = false;
                        shrink_buff_size += buflen;
                    } else {
                        retain_buff_size += buflen;
                    }
                }
                CacheKvFile::Fs(path) => {
                    let p = path.to_path_buf();
                    // The term of recycle file is 10min.
                    if c.ref_count() == 1 && c.is_expired(start) {
                        need_retain = false;
                        shrink_files.push(p);
                    } else {
                        retain_file_count += 1;
                    }
                }
                // regular check, normally the lock will resolved immediately
                CacheKvFile::State(_) | CacheKvFile::LatestMvcc(_) => {
                    if c.ref_count() == 1 && c.is_expired(start) {
                        CACHE_EVENT.with_label_values(&["remain-locks"]).inc();
                        need_retain = false;
                    }
                }
            }

            need_retain
        });

        CACHED_FILE_IN_MEM.set(self.memory_quota.capacity() as _);

        if self.download_to_disk_only() {
            let shrink_file_count = shrink_files.len();
            if shrink_file_count > 0 || retain_file_count > 0 {
                info!("shrink space by tick"; "shrink_files_count" => shrink_file_count, "retain_files_count" => retain_file_count);
            }

            for f in shrink_files {
                self.remove_file_if_exists_no_throw(&f);
            }
            shrink_file_count
        } else {
            if shrink_buff_size > 0 || retain_buff_size > 0 {
                info!("shrink cache by tick"; "shrink_size" => shrink_buff_size, "retain_size" => retain_buff_size);
            }
            shrink_buff_size
        }
    }

    pub fn download_to_disk_only(&self) -> bool {
        self.memory_quota.capacity() == 0
    }

    fn request_memory(&self, meta: &KvMeta) -> Option<OwnedAllocated> {
        let size = meta.get_length();
        let mut permit = OwnedAllocated::new(self.memory_quota.clone());
        // If the memory is limited, roll backup the memory_quota and return false.
        if permit.alloc(size as _).is_err() {
            CACHE_EVENT.with_label_values(&["out-of-quota"]).inc();
            None
        } else {
            CACHE_EVENT.with_label_values(&["add"]).inc();
            Some(permit)
        }
    }

    fn request_download_sst_cache(&self, size: u64) -> Option<OwnedAllocated> {
        // A zero length means the SST size is unknown. Keep it on disk.
        if size == 0 || self.download_to_disk_only() {
            return None;
        }
        let size = usize::try_from(size).ok()?;
        let mut permit = OwnedAllocated::new(self.memory_quota.clone());
        if permit.alloc(size).is_err() {
            CACHE_EVENT.with_label_values(&["out-of-quota"]).inc();
            None
        } else {
            CACHE_EVENT.with_label_values(&["add"]).inc();
            Some(permit)
        }
    }

    async fn download_kv_file_to_mem_buf(
        &self,
        meta: &KvMeta,
        ext_storage: Arc<dyn ExternalStorage>,
        speed_limiter: &Limiter,
        opt_file_encryption_info: Option<FileEncryptionInfo>,
        opt_encrypted_file_checksum: Option<Vec<u8>>,
    ) -> Result<LoadedFile> {
        let start = Instant::now();
        let permit = self
            .request_memory(meta)
            .ok_or_else(|| Error::ResourceNotEnough(String::from("memory is limited")))?;

        let expected_sha256 = {
            let sha256 = meta.get_sha256().to_vec();
            if !sha256.is_empty() {
                Some(sha256)
            } else {
                None
            }
        };
        let file_length = meta.get_length();
        let range = {
            let range_length = meta.get_range_length();
            if range_length == 0 {
                None
            } else {
                Some((meta.get_range_offset(), range_length))
            }
        };
        let restore_config = RestoreConfig {
            range,
            compression_type: Some(meta.get_compression_type()),
            expected_plaintext_file_checksum: expected_sha256,
            file_crypter: opt_file_encryption_info,
            opt_encrypted_file_checksum,
        };

        let buff = self
            .download_kv_files_from_external_storage_to_mem(
                file_length,
                meta.get_name(),
                ext_storage,
                speed_limiter,
                restore_config,
            )
            .await?;

        IMPORTER_DOWNLOAD_BYTES.observe(file_length as _);
        IMPORTER_APPLY_DURATION
            .with_label_values(&["exec_download"])
            .observe(start.saturating_elapsed().as_secs_f64());

        Ok(LoadedFile {
            content: Arc::from(buff.into_boxed_slice()),
            _permit: permit,
        })
    }

    pub async fn download_kv_file_to_mem_cache(
        &self,
        meta: &KvMeta,
        ext_storage: Arc<dyn ExternalStorage>,
        speed_limiter: &Limiter,
        opt_file_encryption_info: Option<FileEncryptionInfo>,
        opt_encrypted_file_checksum: Option<Vec<u8>>,
    ) -> Result<CacheKvFile> {
        let start = Instant::now();
        let dst_name = format!("{}_{}", meta.get_name(), meta.get_range_offset());

        let cache = {
            let lock = self.file_locks.entry(dst_name);
            IMPORTER_APPLY_DURATION
                .with_label_values(&["download-get-lock"])
                .observe(start.saturating_elapsed().as_secs_f64());

            match lock {
                Entry::Occupied(mut ent) => match ent.get_mut() {
                    (CacheKvFile::Mem(buff), last_used) => {
                        *last_used = Instant::now();
                        Arc::clone(buff)
                    }
                    _ => {
                        return Err(error(concat!(
                            "using both read-to-memory and download-to-file is unacceptable for now.",
                            "(If you think it is possible in the future you are reading this, ",
                            "please change this line to `return item.get.0.clone()`)",
                            "(Please also check the state transform is OK too.)",
                        )));
                    }
                },
                Entry::Vacant(ent) => {
                    let cache = Arc::new(OnceCell::new());
                    ent.insert((CacheKvFile::Mem(Arc::clone(&cache)), Instant::now()));
                    cache
                }
            }
        };

        if cache.initialized() {
            CACHE_EVENT.with_label_values(&["hit"]).inc();
        }

        cache
            .get_or_try_init(|| {
                self.download_kv_file_to_mem_buf(
                    meta,
                    ext_storage,
                    speed_limiter,
                    opt_file_encryption_info,
                    opt_encrypted_file_checksum,
                )
            })
            .await?;
        Ok(CacheKvFile::Mem(cache))
    }

    pub fn auto_encrypt_local_file_if_needed(
        &self,
        ext_storage: Arc<dyn ExternalStorage>,
    ) -> Arc<dyn ExternalStorage> {
        if let Some(key_manager) = self.key_manager.clone() {
            Arc::new(
                external_storage::AutoEncryptLocalRestoredFileExternalStorage {
                    key_manager,
                    storage: ext_storage,
                },
            )
        } else {
            ext_storage
        }
    }

    async fn download_file_from_external_storage_to_writer<W: std::io::Write + Send>(
        &self,
        file_length: u64,
        file_name: &str,
        ext_storage: Arc<dyn ExternalStorage>,
        speed_limiter: &Limiter,
        output: W,
        restore_config: RestoreConfig,
    ) -> Result<()> {
        let RestoreConfig {
            range,
            compression_type,
            expected_plaintext_file_checksum: expected_sha256,
            file_crypter,
            opt_encrypted_file_checksum,
        } = restore_config;

        let (reader, opt_hasher) = {
            let inner = if let Some((off, len)) = range {
                ext_storage.read_part(file_name, off, len)
            } else {
                ext_storage.read(file_name)
            };

            // wrap with checksum reader if needed
            //
            let (checksum_reader, opt_hasher) =
                wrap_with_checksum_reader_if_needed(opt_encrypted_file_checksum.is_some(), inner)?;

            // wrap with decrypter if needed
            //
            let encrypted_reader = encrypt_wrap_reader(file_crypter, checksum_reader)?;

            (
                compression_reader_dispatcher(compression_type, encrypted_reader)?,
                opt_hasher,
            )
        };

        let r = external_storage::read_external_storage_into_file(
            reader,
            output,
            speed_limiter,
            file_length,
            expected_sha256,
            external_storage::MIN_READ_SPEED,
            opt_encrypted_file_checksum,
            opt_hasher,
        )
        .await;
        let url = ext_storage.url()?.to_string();
        r.map_err(|e| Error::CannotReadExternalStorage {
            url: url.to_string(),
            name: file_name.to_string(),
            err: e,
            local_path: PathBuf::default(),
        })?;

        Ok(())
    }

    async fn download_kv_files_from_external_storage_to_mem(
        &self,
        file_length: u64,
        file_name: &str,
        ext_storage: Arc<dyn ExternalStorage>,
        speed_limiter: &Limiter,
        restore_config: RestoreConfig,
    ) -> Result<Vec<u8>> {
        let mut buff = Vec::with_capacity(usize::try_from(file_length).unwrap_or_default());
        self.download_file_from_external_storage_to_writer(
            file_length,
            file_name,
            ext_storage,
            speed_limiter,
            &mut buff,
            restore_config,
        )
        .await?;
        Ok(buff)
    }

    pub async fn download_kv_file(
        &self,
        meta: &KvMeta,
        ext_storage: Arc<dyn ExternalStorage>,
        backend: &StorageBackend,
        speed_limiter: &Limiter,
        opt_cipher_info: Option<CipherInfo>,
        master_keys_proto: Vec<MasterKey>,
    ) -> Result<Arc<[u8]>> {
        // update the master key backends if needed.
        //
        self.multi_master_keys_backend
            .update_from_proto_if_needed(master_keys_proto, create_async_backend)
            .await?;

        // extract backup file encryption info if configured
        //
        let opt_file_encryption_info = self
            .extract_file_encryption_info(meta, opt_cipher_info)
            .await?;
        let opt_checksum = extract_checksum_info(meta);

        let c = if self.download_to_disk_only() {
            self.download_kv_file_to_disk(
                meta,
                backend,
                speed_limiter,
                opt_file_encryption_info,
                opt_checksum,
            )
            .await?
        } else {
            self.download_kv_file_to_mem_cache(
                meta,
                ext_storage,
                speed_limiter,
                opt_file_encryption_info,
                opt_checksum,
            )
            .await?
        };
        match c {
            // If cache in memory, it has been rewrite, and content is plaintext,
            // return buffer directly.
            CacheKvFile::Mem(buff) => Ok(Arc::clone(
                &buff
                    .get()
                    .ok_or_else(|| error("invalid cache state"))?
                    .content,
            )),
            // If cache in a file, it needs to read and rewrite, and it is locally encrypted if
            // data key manager is configured
            CacheKvFile::Fs(path) => {
                let mut buffer = Vec::new();
                if let Some(key_manager) = self.key_manager.clone() {
                    let mut decrypter_reader = key_manager.open_file_for_read(path.as_ref())?;
                    decrypter_reader.read_to_end(&mut buffer)?;
                } else {
                    let file = File::open(path.as_ref())?;
                    let mut reader = BufReader::new(file);
                    reader.read_to_end(&mut buffer)?;
                }
                Ok(Arc::from(buffer.into_boxed_slice()))
            }
            _ => unreachable!(),
        }
    }

    pub async fn download_kv_file_to_disk(
        &self,
        meta: &KvMeta,
        backend: &StorageBackend,
        speed_limiter: &Limiter,
        opt_file_encryption_info: Option<FileEncryptionInfo>,
        opt_encrypted_file_checksum: Option<Vec<u8>>,
    ) -> Result<CacheKvFile> {
        let offset = meta.get_range_offset();
        let src_name = meta.get_name();
        let dst_name = format!("{}_{}", src_name, offset);
        let path = self.dir.get_import_path(&dst_name)?;
        let start = Instant::now();
        let plaintext_file_checksum = meta.get_sha256().to_vec();
        let expected_plaintext_checksum = if !plaintext_file_checksum.is_empty() {
            Some(plaintext_file_checksum)
        } else {
            None
        };

        let mut lock = self
            .file_locks
            .entry(dst_name)
            .or_insert((CacheKvFile::Fs(Arc::new(path.save.clone())), Instant::now()));

        if path.save.exists() {
            lock.1 = Instant::now();
            return Ok(lock.0.clone());
        }

        let range_length = meta.get_range_length();
        let range = if range_length == 0 {
            None
        } else {
            Some((offset, range_length))
        };

        let restore_config = RestoreConfig {
            range,
            compression_type: Some(meta.compression_type),
            expected_plaintext_file_checksum: expected_plaintext_checksum,
            file_crypter: opt_file_encryption_info,
            opt_encrypted_file_checksum,
        };

        self.async_download_file_from_external_storage(
            meta.get_length(),
            src_name,
            path.temp.clone(),
            backend,
            speed_limiter,
            "",
            restore_config,
        )
        .await?;
        info!(
            "download file finished {}, offset {}, length {}",
            src_name,
            offset,
            meta.get_length()
        );

        if let Some(p) = path.save.parent() {
            // we have v1 prefix in file name.
            file_system::create_dir_all(p).or_else(|e| {
                if e.kind() == ErrorKind::AlreadyExists {
                    Ok(())
                } else {
                    Err(e)
                }
            })?;
        }

        if let Some(manager) = self.key_manager.clone() {
            manager.rename_file(&path.temp, &path.save)?;
        } else {
            file_system::rename(path.temp.clone(), path.save.clone())?;
        }

        IMPORTER_APPLY_DURATION
            .with_label_values(&["download"])
            .observe(start.saturating_elapsed().as_secs_f64());

        lock.1 = Instant::now();
        Ok(lock.0.clone())
    }

    pub fn rewrite_kv_file(
        &self,
        file_buff: Vec<u8>,
        rewrite_rule: &RewriteRule,
    ) -> Result<Vec<u8>> {
        let old_prefix = rewrite_rule.get_old_key_prefix();
        let new_prefix = rewrite_rule.get_new_key_prefix();
        // if old_prefix equals new_prefix, do not need rewrite.
        if old_prefix == new_prefix {
            return Ok(file_buff);
        }

        // perform iteration and key rewrite.
        let mut new_buff = Vec::with_capacity(file_buff.len());
        let mut event_iter = EventIterator::with_rewriting(
            file_buff.as_slice(),
            rewrite_rule.get_old_key_prefix(),
            rewrite_rule.get_new_key_prefix(),
        );
        let mut key = new_prefix.to_vec();
        let new_prefix_data_key_len = key.len();

        let start = Instant::now();
        loop {
            if !event_iter.valid() {
                break;
            }
            event_iter.next()?;

            // perform rewrite
            let old_key = event_iter.key();
            if !old_key.starts_with(old_prefix) {
                return Err(Error::WrongKeyPrefix {
                    what: "Key in file",
                    key: old_key.to_vec(),
                    prefix: old_prefix.to_vec(),
                });
            }
            key.truncate(new_prefix_data_key_len);
            key.extend_from_slice(&old_key[old_prefix.len()..]);
            let value = event_iter.value();

            let encoded = EventEncoder::encode_event(&key, value);
            for slice in encoded {
                new_buff.append(&mut slice.as_ref().to_owned());
            }
        }

        IMPORTER_APPLY_DURATION
            .with_label_values(&["rewrite"])
            .observe(start.saturating_elapsed().as_secs_f64());
        Ok(new_buff)
    }

    pub fn do_apply_kv_file(
        &self,
        start_key: &[u8],
        end_key: &[u8],
        start_ts: u64,
        restore_ts: u64,
        file_buff: Arc<[u8]>,
        rewrite_rule: &RewriteRule,
        mut build_fn: impl FnMut(Vec<u8>, Vec<u8>),
    ) -> Result<Option<Range>> {
        let mut event_iter = EventIterator::with_rewriting(
            file_buff.as_ref(),
            rewrite_rule.get_old_key_prefix(),
            rewrite_rule.get_new_key_prefix(),
        );
        let mut smallest_key = None;
        let mut largest_key = None;
        let mut total_key = 0;
        let mut ts_not_expected = 0;
        let mut not_in_range = 0;
        let start = Instant::now();

        loop {
            if !event_iter.valid() {
                break;
            }
            total_key += 1;
            event_iter.next()?;
            INPORTER_APPLY_COUNT.with_label_values(&["key_meet"]).inc();

            if !event_iter
                .key()
                .starts_with(rewrite_rule.get_new_key_prefix())
            {
                return Err(Error::WrongKeyPrefix {
                    what: "do_apply_kv_file",
                    key: event_iter.key().to_vec(),
                    prefix: rewrite_rule.get_old_key_prefix().to_vec(),
                });
            }
            let key = event_iter.key().to_vec();
            let value = event_iter.value().to_vec();
            let ts = Key::decode_ts_from(&key)?;
            if ts < TimeStamp::new(start_ts) || ts > TimeStamp::new(restore_ts) {
                // we assume the keys in file are sorted by ts.
                // so if we met the key not satisfy the ts.
                // we can easily filter the remain keys.
                ts_not_expected += 1;
                continue;
            }
            if check_key_in_range(&key, 0, start_key, end_key).is_err() {
                // key not in range, we can simply skip this key here.
                // the client make sure the correct region will download and apply the same
                // file.
                INPORTER_APPLY_COUNT
                    .with_label_values(&["key_not_in_region"])
                    .inc();
                not_in_range += 1;
                continue;
            }

            build_fn(key.clone(), value);
            smallest_key = smallest_key
                .map_or_else(|| Some(key.clone()), |v: Vec<u8>| Some(v.min(key.clone())));
            largest_key = largest_key
                .map_or_else(|| Some(key.clone()), |v: Vec<u8>| Some(v.max(key.clone())));
        }
        if not_in_range != 0 || ts_not_expected != 0 {
            info!("build download request file done";
                "total_keys" => %total_key,
                "ts_filtered_keys" => %ts_not_expected,
                "range_filtered_keys" => %not_in_range);
        }

        IMPORTER_APPLY_DURATION
            .with_label_values(&["normal"])
            .observe(start.saturating_elapsed().as_secs_f64());

        match (smallest_key, largest_key) {
            (Some(sk), Some(lk)) => {
                let mut final_range = Range::default();
                final_range.set_start(sk);
                final_range.set_end(lk);
                Ok(Some(final_range))
            }
            _ => Ok(None),
        }
    }

    // raw download, without ext, compatibility to old tests.
    #[cfg(test)]
    fn download(
        &self,
        meta: &SstMeta,
        backend: &StorageBackend,
        name: &str,
        rewrite_rule: &RewriteRule,
        crypter: Option<CipherInfo>,
        speed_limiter: Limiter,
        engine: E,
    ) -> Result<Option<Range>> {
        self._download_rt.block_on(self.download_ext(
            meta,
            backend,
            name,
            rewrite_rule,
            crypter,
            speed_limiter,
            engine,
            DownloadExt::default(),
        ))
    }

    async fn do_download_ext_after_lock_check(
        &self,
        path: &crate::import_file::ImportPath,
        meta: &SstMeta,
        cf_name: CfName,
        backend: &StorageBackend,
        name: &str,
        rewrite_rule: &RewriteRule,
        crypter: Option<CipherInfo>,
        speed_limiter: &Limiter,
        engine: E,
        ext: DownloadExt<'_>,
    ) -> Result<Option<Range>> {
        self.async_download_file_from_external_storage(
            meta.length,
            name,
            path.temp.clone(),
            backend,
            speed_limiter,
            ext.cache_key.unwrap_or(""),
            restore_config_from_crypter(crypter, meta.cipher_iv.as_ref()),
        )
        .await?;

        // now validate the SST file.
        let dst_file_name = sst_path_str(&path.temp)?;
        let sst_reader = E::SstReader::open(dst_file_name, self.key_manager.clone())?;
        sst_reader.verify_checksum()?;

        // undo key rewrite so we could compare with the keys inside SST
        let old_prefix = rewrite_rule.get_old_key_prefix();
        let new_prefix = rewrite_rule.get_new_key_prefix();
        let req_type = ext.req_type;

        debug!("downloaded file and verified";
            "meta" => ?meta,
            "name" => name,
            "path" => dst_file_name,
            "old_prefix" => log_wrappers::Value::key(old_prefix),
            "new_prefix" => log_wrappers::Value::key(new_prefix),
            "req_type" => ?req_type,
        );

        let range_start = meta.get_range().get_start();
        let range_end = meta.get_range().get_end();
        let range_start_bound = key_to_bound(range_start);
        let range_end_bound = if meta.get_end_key_exclusive() {
            key_to_exclusive_bound(range_end)
        } else {
            key_to_bound(range_end)
        };

        let mut range_start =
            keys::rewrite::rewrite_prefix_of_start_bound(new_prefix, old_prefix, range_start_bound)
                .map_err(|_| Error::WrongKeyPrefix {
                    what: "SST start range",
                    key: range_start.to_vec(),
                    prefix: new_prefix.to_vec(),
                })?;
        let mut range_end =
            keys::rewrite::rewrite_prefix_of_end_bound(new_prefix, old_prefix, range_end_bound)
                .map_err(|_| Error::WrongKeyPrefix {
                    what: "SST end range",
                    key: range_end.to_vec(),
                    prefix: new_prefix.to_vec(),
                })?;

        if req_type == DownloadRequestType::Keyspace {
            range_start = keys::rewrite::encode_bound(range_start);
            range_end = keys::rewrite::encode_bound(range_end);
        }

        let start_rename_rewrite = Instant::now();
        // read the first and last keys from the SST, determine if we could
        // simply move the entire SST instead of iterating and generate a new one.
        let mut iter = sst_reader.iter(IterOptions::default())?;
        let direct_retval = (|| -> Result<Option<_>> {
            if rewrite_rule.old_key_prefix != rewrite_rule.new_key_prefix
                || rewrite_rule.new_timestamp != 0
                || rewrite_rule.ignore_after_timestamp != 0
                || rewrite_rule.ignore_before_timestamp != 0
            {
                // must iterate if we perform key rewrite
                return Ok(None);
            }
            if !iter.seek_to_first()? {
                let mut range = meta.get_range().clone();
                if req_type == DownloadRequestType::Keyspace {
                    *range.mut_start() = encode_bytes(&range.take_start());
                    *range.mut_end() = encode_bytes(&range.take_end());
                }
                // the SST is empty, so no need to iterate at all (should be impossible?)
                return Ok(Some(range));
            }

            let start_key = keys::origin_key(iter.key());
            if is_before_start_bound(start_key, &range_start) {
                // SST's start is before the range to consume, so needs to iterate to skip over
                return Ok(None);
            }
            let start_key = start_key.to_vec();

            // seek to end and fetch the last (inclusive) key of the SST.
            iter.seek_to_last()?;
            let last_key = keys::origin_key(iter.key());
            if is_after_end_bound(last_key, &range_end) {
                // SST's end is after the range to consume
                return Ok(None);
            }

            // range contained the entire SST, no need to iterate, just moving the file is
            // ok
            let mut range = Range::default();
            range.set_start(start_key);
            range.set_end(last_key.to_vec());
            Ok(Some(range))
        })()?;

        if let Some(range) = direct_retval {
            if let Some(key_manager) = &self.key_manager {
                let temp_str = sst_path_str(&path.temp)?;
                let save_str = sst_path_str(&path.save)?;
                key_manager.link_file(temp_str, save_str)?;
                let r = file_system::rename(&path.temp, &path.save);
                let del_file = if r.is_ok() { temp_str } else { save_str };
                if let Err(e) = key_manager.delete_file(del_file, None) {
                    warn!("fail to remove encryption metadata during 'do_download'"; "err" => ?e);
                }
                r?;
            } else {
                file_system::rename(&path.temp, &path.save)?;
            }
            IMPORTER_DOWNLOAD_DURATION
                .with_label_values(&["rename"])
                .observe(start_rename_rewrite.saturating_elapsed().as_secs_f64());
            return Ok(Some(range));
        }

        // perform iteration and key rewrite.
        let mut rewriter = DownloadKeyRewriter::new(rewrite_rule, req_type);
        let mut data_key = Vec::new();
        let mut first_key = None;

        match range_start {
            Bound::Unbounded => iter.seek_to_first()?,
            Bound::Included(s) => iter.seek(&keys::data_key(&s))?,
            Bound::Excluded(_) => unreachable!(),
        };
        // SST writer must not be opened in gRPC threads, because it may be
        // blocked for a long time due to IO, especially, when encryption at rest
        // is enabled, and it leads to gRPC keepalive timeout.
        let mut sst_writer = <E as SstExt>::SstWriterBuilder::new()
            .set_db(&engine)
            .set_cf(cf_name)
            .set_compression_type(self.compression_types.get(cf_name).copied())
            .build(sst_path_str(&path.save)?)?;

        let mut yield_check =
            RescheduleChecker::new(tokio::task::yield_now, Duration::from_millis(10));
        let mut count = 0;
        while iter.valid()? {
            // Count scanned entries, including those discarded by the timestamp filter.
            count += 1;
            if count >= 1024 {
                count = 0;
                yield_check.check().await;
            }
            let origin = keys::origin_key(iter.key());
            if is_after_end_bound(origin, &range_end) {
                break;
            }

            if !rewriter.rewrite(origin, &mut data_key)? {
                iter.next()?;
                continue;
            }

            let mut value = Cow::Borrowed(iter.value());

            if rewrite_rule.new_timestamp != 0 {
                data_key = Key::from_encoded(data_key)
                    .truncate_ts()
                    .map_err(|e| {
                        Error::BadFormat(format!(
                            "key {}: {}",
                            log_wrappers::Value::key(keys::origin_key(iter.key())),
                            e
                        ))
                    })?
                    .append_ts(TimeStamp::new(rewrite_rule.new_timestamp))
                    .into_encoded();
                if cf_name == CF_WRITE {
                    let mut write = WriteRef::parse(iter.value()).map_err(|e| {
                        Error::BadFormat(format!(
                            "write {}: {}",
                            log_wrappers::Value::key(keys::origin_key(iter.key())),
                            e
                        ))
                    })?;
                    write.start_ts = TimeStamp::new(rewrite_rule.new_timestamp);
                    value = Cow::Owned(write.to_bytes());
                }
            }

            sst_writer.put(&data_key, &value)?;
            iter.next()?;
            if first_key.is_none() {
                first_key = Some(keys::origin_key(&data_key).to_vec());
            }
        }

        self.remove_file_if_exists_no_throw(&path.temp);

        IMPORTER_DOWNLOAD_DURATION
            .with_label_values(&["rewrite"])
            .observe(start_rename_rewrite.saturating_elapsed().as_secs_f64());

        if let Some(start_key) = first_key {
            let start_finish = Instant::now();
            let info = sst_writer.finish()?;
            IMPORTER_DOWNLOAD_DURATION
                .with_label_values(&["finish"])
                .observe(start_finish.saturating_elapsed().as_secs_f64());

            let mut final_range = Range::default();
            final_range.set_start(start_key);
            final_range.set_end(keys::origin_key(info.largest_key()).to_vec());
            Ok(Some(final_range))
        } else {
            // nothing is written: prevents finishing the SST at all.
            // also delete the empty sst file that is created when creating sst_writer
            drop(sst_writer);
            self.remove_file_if_exists_no_throw(&path.save);
            Ok(None)
        }
    }

    /// List the basic information of the current SST files.
    /// The information contains UUID, region ID, region Epoch, api version,
    /// last modified time. Other fields may be left blank.
    pub fn list_ssts(&self) -> Result<Vec<(SstMeta, i32, SystemTime)>> {
        self.dir.list_ssts()
    }

    pub fn new_txn_writer(&self, db: &E, meta: SstMeta) -> Result<TxnSstWriter<E>> {
        let mut default_meta = meta.clone();
        default_meta.set_cf_name(CF_DEFAULT.to_owned());
        let default_path = self.dir.join_for_write(&default_meta)?;
        let default = E::SstWriterBuilder::new()
            .set_db(db)
            .set_cf(CF_DEFAULT)
            .set_compression_type(self.compression_types.get(CF_DEFAULT).copied())
            .build(default_path.temp.to_str().unwrap())
            .unwrap();

        let mut write_meta = meta;
        write_meta.set_cf_name(CF_WRITE.to_owned());
        let write_path = self.dir.join_for_write(&write_meta)?;
        let write = E::SstWriterBuilder::new()
            .set_db(db)
            .set_cf(CF_WRITE)
            .set_compression_type(self.compression_types.get(CF_WRITE).copied())
            .build(write_path.temp.to_str().unwrap())
            .unwrap();

        Ok(TxnSstWriter::new(
            default,
            write,
            default_path,
            write_path,
            default_meta,
            write_meta,
            self.key_manager.clone(),
            self.api_version,
        ))
    }

    pub fn new_raw_writer(&self, db: &E, mut meta: SstMeta) -> Result<RawSstWriter<E>> {
        meta.set_cf_name(CF_DEFAULT.to_owned());
        let default_path = self.dir.join_for_write(&meta)?;
        let default = E::SstWriterBuilder::new()
            .set_db(db)
            .set_cf(CF_DEFAULT)
            .build(default_path.temp.to_str().unwrap())
            .unwrap();
        Ok(RawSstWriter::new(
            default,
            default_path,
            meta,
            self.key_manager.clone(),
            self.api_version,
        ))
    }

    async fn extract_file_encryption_info(
        &self,
        kv_meta: &KvMeta,
        opt_cipher_info: Option<CipherInfo>,
    ) -> Result<Option<FileEncryptionInfo>> {
        if let Some(encryption_info) = kv_meta.file_encryption_info.as_ref() {
            if let Some(encryption_info_mode) = &encryption_info.mode {
                match encryption_info_mode {
                    FileEncryptionInfo_oneof_mode::PlainTextDataKey(_) => {
                        if let Some(cipher_info) = opt_cipher_info {
                            if cipher_info.cipher_type == EncryptionMethod::Unknown
                                || cipher_info.cipher_type == EncryptionMethod::Plaintext
                            {
                                return Err(error(
                                    "plaintext data key needed from client but plaintext or unknown provided",
                                ));
                            }
                            Ok(Some(FileEncryptionInfo {
                                method: cipher_info.cipher_type,
                                key: cipher_info.cipher_key,
                                iv: encryption_info.file_iv.clone(),
                            }))
                        } else {
                            Err(error(
                                "plaintext data key needed from client but not provided",
                            ))
                        }
                    }
                    FileEncryptionInfo_oneof_mode::MasterKeyBased(parsed_master_key_info) => {
                        // sanity check
                        if self.multi_master_keys_backend.is_initialized().await {
                            // decrypt encrypted data key
                            if parsed_master_key_info.data_key_encrypted_content.is_empty() {
                                return Err(error(
                                    "internal error: couldn't find any encrypted data key information for log backup file",
                                ));
                            }
                            // get the first key for the current impl
                            // the field is a list for future extension
                            // when multiple master key backends are provided for high availability.
                            let plaintext_data_key = self
                                .multi_master_keys_backend
                                .decrypt(
                                    parsed_master_key_info
                                        .data_key_encrypted_content
                                        .first()
                                        .unwrap(),
                                )
                                .await
                                .map_err(|e| {
                                    error(format!("failed to decrypt encrypted data key: {:?}", e))
                                })?;
                            Ok(Some(FileEncryptionInfo {
                                method: encryption_info.encryption_method,
                                key: plaintext_data_key,
                                iv: encryption_info.file_iv.clone(),
                            }))
                        } else {
                            Err(error(
                                "internal error: need to decrypt data key but multi master key backends is not initialized",
                            ))
                        }
                    }
                }
            } else {
                // encryption info set but empty, should never happen
                Err(error(
                    "internal error: encryption information is set in the kv file but empty, should never happen",
                ))
            }
        } else {
            // doesn't have encryption info, plaintext log backup files.
            Ok(None)
        }
    }

    fn remove_file_if_exists_no_throw(&self, path: &Path) {
        // Keep the encryption metadata until the file is gone.
        if let Err(e) = file_system::delete_file_if_exist(path) {
            warn!("failed to remove file"; "filename" => ?path, "error" => ?e);
            return;
        }
        if let Some(key_manager) = self.key_manager.as_ref() {
            if let Err(e) = key_manager.delete_file(&path.to_string_lossy(), None) {
                warn!("failed to remove file from key manager"; "filename" => ?path, "error" => ?e);
            }
        }
    }
}

fn extract_checksum_info(kv_meta: &KvMeta) -> Option<Vec<u8>> {
    if let Some(encryption_info) = kv_meta.file_encryption_info.as_ref() {
        if encryption_info.checksum.is_empty() {
            None
        } else {
            Some(encryption_info.checksum.clone())
        }
    } else {
        None
    }
}

fn key_to_bound(key: &[u8]) -> Bound<&[u8]> {
    if key.is_empty() {
        Bound::Unbounded
    } else {
        Bound::Included(key)
    }
}

fn key_to_exclusive_bound(key: &[u8]) -> Bound<&[u8]> {
    if key.is_empty() {
        Bound::Unbounded
    } else {
        Bound::Excluded(key)
    }
}

fn is_before_start_bound<K: AsRef<[u8]>>(value: &[u8], bound: &Bound<K>) -> bool {
    match bound {
        Bound::Unbounded => false,
        Bound::Included(b) => *value < *b.as_ref(),
        Bound::Excluded(b) => *value <= *b.as_ref(),
    }
}

// Stop the merge from scanning out-of-range empty values and locks.
fn batch_download_iter_options(range_end: &Bound<Vec<u8>>) -> IterOptions {
    let mut opts = IterOptions::default();
    opts.set_fill_cache(false);
    let upper = match range_end {
        Bound::Unbounded => return opts,
        Bound::Excluded(end) => keys::data_key(end),
        Bound::Included(end) => {
            // RocksDB's upper bound is exclusive. Appending zero includes the exact key.
            let mut upper = keys::data_key(end);
            upper.push(0);
            upper
        }
    };
    opts.set_vec_upper_bound(upper, 0);
    opts
}

fn is_after_end_bound<K: AsRef<[u8]>>(value: &[u8], bound: &Bound<K>) -> bool {
    match bound {
        Bound::Unbounded => false,
        Bound::Included(b) => *value > *b.as_ref(),
        Bound::Excluded(b) => *value >= *b.as_ref(),
    }
}

/// Shared by single-file and batch downloads that rewrite one CF at a time.
struct DownloadKeyRewriter<'a> {
    old_prefix: &'a [u8],
    new_prefix: &'a [u8],
    req_type: DownloadRequestType,
    decoded_key: Vec<u8>,
    user_key: Vec<u8>,
    before: Option<(u64, prometheus::IntCounter)>,
    after: Option<(u64, prometheus::IntCounter)>,
}

impl<'a> DownloadKeyRewriter<'a> {
    fn new(rule: &'a RewriteRule, req_type: DownloadRequestType) -> Self {
        let bound = |ts, label| {
            (ts != 0).then(|| {
                (
                    ts,
                    INPORTER_DOWNLOAD_COMPACT_KEYS_COUNT.with_label_values(&[label]),
                )
            })
        };
        Self {
            old_prefix: rule.get_old_key_prefix(),
            new_prefix: rule.get_new_key_prefix(),
            req_type,
            decoded_key: Vec::new(),
            user_key: rule.get_new_key_prefix().to_vec(),
            before: bound(rule.ignore_before_timestamp, "before"),
            after: bound(rule.ignore_after_timestamp, "after"),
        }
    }

    /// Return false for filtered entries, leaving the output buffer untouched.
    fn rewrite(&mut self, origin: &[u8], data_key: &mut Vec<u8>) -> Result<bool> {
        let (old_key, ts) = if self.req_type == DownloadRequestType::Keyspace {
            let ts = Key::decode_ts_bytes_from(origin)?;
            self.decoded_key.clear();
            self.decoded_key.extend_from_slice(origin);
            decode_bytes_in_place(&mut self.decoded_key, false)?;
            (self.decoded_key.as_slice(), Some(ts))
        } else {
            (origin, None)
        };

        let suffix =
            old_key
                .strip_prefix(self.old_prefix)
                .ok_or_else(|| Error::WrongKeyPrefix {
                    what: "Key in SST",
                    key: origin.to_vec(),
                    prefix: self.old_prefix.to_vec(),
                })?;

        // Validate the prefix even for discarded entries. BR supplies inclusive
        // bounds per CF. With both bounds disabled, raw keys need no timestamp.
        if self.after.is_some() || self.before.is_some() {
            let timestamp = Key::decode_ts_from(origin)?.into_inner();
            if let Some((after, count)) = &self.after {
                if timestamp > *after {
                    count.inc();
                    return Ok(false);
                }
            }
            if let Some((before, count)) = &self.before {
                if timestamp < *before {
                    count.inc();
                    return Ok(false);
                }
            }
        }

        data_key.clear();
        data_key.extend_from_slice(keys::DATA_PREFIX_KEY);
        if let Some(ts) = ts {
            self.user_key.truncate(self.new_prefix.len());
            self.user_key.extend_from_slice(suffix);
            data_key.encode_bytes(&self.user_key, false)?;
            data_key.extend_from_slice(ts);
        } else {
            data_key.extend_from_slice(self.new_prefix);
            data_key.extend_from_slice(suffix);
        }
        Ok(true)
    }
}

struct KeyspaceKeyRewriteScratch<'a> {
    old_prefix: &'a [u8],
    new_prefix: &'a [u8],
    keyspace_user_key_buf: Vec<u8>,
    decoded_key_buf: Vec<u8>,
}

impl<'a> KeyspaceKeyRewriteScratch<'a> {
    fn new(old_prefix: &'a [u8], new_prefix: &'a [u8]) -> Self {
        Self {
            old_prefix,
            new_prefix,
            keyspace_user_key_buf: Vec::new(),
            decoded_key_buf: Vec::new(),
        }
    }

    fn build_download_data_key(&mut self, origin: &[u8], data_key: &mut Vec<u8>) -> Result<()> {
        let ts = Key::decode_ts_bytes_from(origin)?;
        self.decoded_key_buf.clear();
        self.decoded_key_buf.extend_from_slice(origin);
        decode_bytes_in_place(&mut self.decoded_key_buf, false)?;
        if !self.decoded_key_buf.starts_with(self.old_prefix) {
            return Err(Error::WrongKeyPrefix {
                what: "Key in SST",
                key: origin.to_vec(),
                prefix: self.old_prefix.to_vec(),
            });
        }
        data_key.clear();
        data_key.extend_from_slice(keys::DATA_PREFIX_KEY);
        self.keyspace_user_key_buf.clear();
        self.keyspace_user_key_buf
            .extend_from_slice(self.new_prefix);
        self.keyspace_user_key_buf
            .extend_from_slice(&self.decoded_key_buf[self.old_prefix.len()..]);
        data_key.encode_bytes(&self.keyspace_user_key_buf, false)?;
        data_key.extend_from_slice(ts);
        Ok(())
    }
}

impl<E: KvEngine> SstImporter<E> {
    async fn download_sst_file_to_mem_after_lock_check(
        &self,
        meta: &SstMeta,
        backend: &StorageBackend,
        name: &str,
        crypter: Option<CipherInfo>,
        speed_limiter: &Limiter,
        cache_key: &str,
    ) -> Result<Option<DownloadedSstFile>> {
        let Some(permit) = self.request_download_sst_cache(meta.length) else {
            return Ok(None);
        };
        let ext_storage = self.external_storage_or_cache(backend, cache_key)?;
        let in_memory_path = Path::new(name)
            .file_name()
            .and_then(|file_name| file_name.to_str())
            .unwrap_or("downloaded.sst");
        let mut file = RocksInMemoryFile::new(in_memory_path)?;
        self.download_file_from_external_storage_to_writer(
            meta.length,
            name,
            ext_storage,
            speed_limiter,
            &mut file,
            restore_config_from_crypter(crypter, meta.cipher_iv.as_ref()),
        )
        .await?;
        IMPORTER_DOWNLOAD_BYTES.observe(meta.length as _);

        let sst = file.finish()?;
        debug!("downloaded sst into memory"; "name" => name);
        Ok(Some(DownloadedSstFile::Mem(Arc::new(
            DownloadedInMemorySst {
                sst,
                _permit: permit,
            },
        ))))
    }

    async fn do_download_sst_file(
        &self,
        path: &crate::import_file::ImportPath,
        meta: &SstMeta,
        backend: &StorageBackend,
        name: &str,
        crypter: Option<CipherInfo>,
        speed_limiter: &Limiter,
        cache_key: &str,
        try_memory: bool,
    ) -> Result<DownloadedSstFile> {
        self.remove_file_if_exists_no_throw(&path.temp);

        if try_memory {
            if let Some(downloaded) = self
                .download_sst_file_to_mem_after_lock_check(
                    meta,
                    backend,
                    name,
                    crypter.clone(),
                    speed_limiter,
                    cache_key,
                )
                .await?
            {
                return Ok(downloaded);
            }
        }

        self.async_download_file_from_external_storage(
            meta.length,
            name,
            path.temp.clone(),
            backend,
            speed_limiter,
            cache_key,
            restore_config_from_crypter(crypter, meta.cipher_iv.as_ref()),
        )
        .await?;

        let dst_file_name = sst_path_str(&path.temp)?;

        debug!("downloaded file"; "meta" => ?meta, "name" => name, "path" => dst_file_name);

        Ok(DownloadedSstFile::Disk(dst_file_name.to_string()))
    }

    fn do_pre_rewrite(
        &self,
        meta: &SstMeta,
        rewrite_rule: &RewriteRule,
        req_type: DownloadRequestType,
    ) -> Result<(Bound<Vec<u8>>, Bound<Vec<u8>>)> {
        // undo key rewrite so we could compare with the keys inside SST
        let old_prefix = rewrite_rule.get_old_key_prefix();
        let new_prefix = rewrite_rule.get_new_key_prefix();

        debug!("rewrite preparation";
            "meta" => ?meta,
            "old_prefix" => log_wrappers::Value::key(old_prefix),
            "new_prefix" => log_wrappers::Value::key(new_prefix),
            "req_type" => ?req_type,
        );

        let range_start = meta.get_range().get_start();
        let range_end = meta.get_range().get_end();
        let range_start_bound = key_to_bound(range_start);
        let range_end_bound = if meta.get_end_key_exclusive() {
            key_to_exclusive_bound(range_end)
        } else {
            key_to_bound(range_end)
        };

        let mut range_start =
            keys::rewrite::rewrite_prefix_of_start_bound(new_prefix, old_prefix, range_start_bound)
                .map_err(|_| Error::WrongKeyPrefix {
                    what: "SST start range",
                    key: range_start.to_vec(),
                    prefix: new_prefix.to_vec(),
                })?;
        let mut range_end =
            keys::rewrite::rewrite_prefix_of_end_bound(new_prefix, old_prefix, range_end_bound)
                .map_err(|_| Error::WrongKeyPrefix {
                    what: "SST end range",
                    key: range_end.to_vec(),
                    prefix: new_prefix.to_vec(),
                })?;

        if req_type == DownloadRequestType::Keyspace {
            range_start = keys::rewrite::encode_bound(range_start);
            range_end = keys::rewrite::encode_bound(range_end);
        }

        Ok((range_start, range_end))
    }

    async fn do_rewrite_keys(
        &self,
        dst_file_name: &Path,
        rewrite_rule: &RewriteRule,
        range_start: Bound<Vec<u8>>,
        range_end: Bound<Vec<u8>>,
        iter: &mut BinaryIterator<'_>,
        cf_name: CfName,
        engine: E,
        req_type: DownloadRequestType,
        start_rewrite: Instant,
    ) -> Result<Option<Range>> {
        // perform iteration and key rewrite.
        let mut rewriter = DownloadKeyRewriter::new(rewrite_rule, req_type);
        let mut data_key = Vec::new();
        let mut first_key = None;

        let mut iter = iter.cooperative(RescheduleChecker::new(
            tokio::task::yield_now,
            Duration::from_millis(10),
        ));
        match range_start {
            Bound::Unbounded => iter.seek(None).await?,
            Bound::Included(s) => iter.seek(Some(&keys::data_key(&s))).await?,
            Bound::Excluded(_) => unreachable!(),
        };
        // SST writer must not be opened in gRPC threads, because it may be
        // blocked for a long time due to IO, especially, when encryption at rest
        // is enabled, and it leads to gRPC keepalive timeout.
        let mut sst_writer = <E as SstExt>::SstWriterBuilder::new()
            .set_db(&engine)
            .set_cf(cf_name)
            .set_compression_type(self.compression_types.get(cf_name).copied())
            .build(sst_path_str(dst_file_name)?)?;

        while iter.valid() {
            let origin = keys::origin_key(iter.key());
            if is_after_end_bound(origin, &range_end) {
                break;
            }

            if !rewriter.rewrite(origin, &mut data_key)? {
                iter.next().await?;
                continue;
            }

            let mut value = Cow::Borrowed(iter.value());

            if rewrite_rule.new_timestamp != 0 {
                data_key = Key::from_encoded(data_key)
                    .truncate_ts()
                    .map_err(|e| {
                        Error::BadFormat(format!(
                            "key {}: {}",
                            log_wrappers::Value::key(keys::origin_key(iter.key())),
                            e
                        ))
                    })?
                    .append_ts(TimeStamp::new(rewrite_rule.new_timestamp))
                    .into_encoded();
                if cf_name == CF_WRITE {
                    let mut write = WriteRef::parse(iter.value()).map_err(|e| {
                        Error::BadFormat(format!(
                            "write {}: {}",
                            log_wrappers::Value::key(keys::origin_key(iter.key())),
                            e
                        ))
                    })?;
                    write.start_ts = TimeStamp::new(rewrite_rule.new_timestamp);
                    value = Cow::Owned(write.to_bytes());
                }
            }

            sst_writer.put(&data_key, &value)?;
            iter.next().await?;
            if first_key.is_none() {
                first_key = Some(keys::origin_key(&data_key).to_vec());
            }
        }

        IMPORTER_DOWNLOAD_DURATION
            .with_label_values(&["rewrite"])
            .observe(start_rewrite.saturating_elapsed().as_secs_f64());

        if let Some(start_key) = first_key {
            let start_finish = Instant::now();
            let info = sst_writer.finish()?;
            IMPORTER_DOWNLOAD_DURATION
                .with_label_values(&["finish"])
                .observe(start_finish.saturating_elapsed().as_secs_f64());

            let mut final_range = Range::default();
            final_range.set_start(start_key);
            final_range.set_end(keys::origin_key(info.largest_key()).to_vec());
            Ok(Some(final_range))
        } else {
            // nothing is written: prevents finishing the SST at all.
            // also delete the empty sst file that is created when creating sst_writer
            drop(sst_writer);
            self.remove_file_if_exists_no_throw(dst_file_name);
            Ok(None)
        }
    }

    /// Merges multiple write CF SSTs and optional default CF SSTs: for each
    /// user key, walks write CF in MVCC order (newest commit_ts first)
    /// until the latest applicable `Put` or `Delete`, then loads the
    /// default CF value at that `Put`'s `start_ts` when the value is not
    /// inlined as a short value.
    ///
    /// This path is only for PiTR into a new cluster or a new table ID. Old
    /// transaction requests from the source cannot reach the restored keys.
    /// A selected write must remain readable as of the restore point, so a GC
    /// fence pointing past that point must not hide it from later reads.
    ///
    /// `default_iter` may wrap zero SST iterators (e.g. write-only inputs where
    /// every latest `Put` has a short value); long values still require
    /// matching default keys in some default SST.
    ///
    /// This path only supports keyspace-encoded SST keys
    /// ([`DownloadRequestType::Keyspace`]). Legacy clients must not send
    /// mixed write+default batches; use single-CF download instead.
    async fn do_rewrite_keys_txn_write_default_merged<'a>(
        &self,
        write_dst: PathBuf,
        default_dst: PathBuf,
        rewrite_rule: &RewriteRule,
        range_start: Bound<Vec<u8>>,
        range_end: Bound<Vec<u8>>,
        write_iter: &mut BinaryIterator<'a>,
        default_iter: &mut DefaultSeekIterator<'a>,
        engine: E,
        req_type: DownloadRequestType,
        start_rewrite: Instant,
    ) -> Result<
        Option<(
            Range,
            <<E as SstExt>::SstWriter as SstWriter>::ExternalSstFileInfo,
            Option<<<E as SstExt>::SstWriter as SstWriter>::ExternalSstFileInfo>,
        )>,
    > {
        if req_type != DownloadRequestType::Keyspace {
            return Err(Error::BadFormat(
                "merged write+default batch download requires DownloadRequestType::Keyspace"
                    .to_owned(),
            ));
        }
        if rewrite_rule.new_timestamp != 0 {
            return Err(Error::BadFormat(
                "new timestamp is not supported for merged write+default batch download".to_owned(),
            ));
        }
        let old_prefix = rewrite_rule.get_old_key_prefix();
        let new_prefix = rewrite_rule.get_new_key_prefix();

        let mut write_iter = write_iter.cooperative(RescheduleChecker::new(
            tokio::task::yield_now,
            Duration::from_millis(10),
        ));
        match range_start {
            Bound::Unbounded => write_iter.seek(None).await?,
            Bound::Included(s) => write_iter.seek(Some(&keys::data_key(&s))).await?,
            Bound::Excluded(_) => unreachable!(),
        };

        let rewrite_res = async {
            let mut write_writer = <E as SstExt>::SstWriterBuilder::new()
                .set_db(&engine)
                .set_cf(CF_WRITE)
                .set_compression_type(self.compression_types.get(CF_WRITE).copied())
                .build(sst_path_str(&write_dst)?)?;

            let mut default_writer = <E as SstExt>::SstWriterBuilder::new()
                .set_db(&engine)
                .set_cf(CF_DEFAULT)
                .set_compression_type(self.compression_types.get(CF_DEFAULT).copied())
                .build(sst_path_str(&default_dst)?)?;

            let mut first_origin: Option<Vec<u8>> = None;
            let mut wrote_default = false;
            let mut user_key_buf = Vec::new();
            let mut write_data_key = Vec::new();
            let mut default_data_key = Vec::new();
            let mut key_scratch = KeyspaceKeyRewriteScratch::new(old_prefix, new_prefix);
            let compact_after_count =
                INPORTER_DOWNLOAD_COMPACT_KEYS_COUNT.with_label_values(&["after"]);
            let compact_before_count =
                INPORTER_DOWNLOAD_COMPACT_KEYS_COUNT.with_label_values(&["before"]);
            let ignore_after_ts = (rewrite_rule.ignore_after_timestamp != 0)
                .then(|| TimeStamp::new(rewrite_rule.ignore_after_timestamp));
            let ignore_before_ts = (rewrite_rule.ignore_before_timestamp != 0)
                .then(|| TimeStamp::new(rewrite_rule.ignore_before_timestamp));

            'outer: while write_iter.valid() {
                let origin = keys::origin_key(write_iter.key());
                if is_after_end_bound(origin, &range_end) {
                    break;
                }

                // Reuse one buffer per outer-iteration to avoid repeated allocations.
                let user_key = Key::truncate_ts_for(origin)?;
                user_key_buf.clear();
                user_key_buf.extend_from_slice(user_key);

                let mut is_first_version_for_key = true;
                while write_iter.valid() {
                    let write_origin = keys::origin_key(write_iter.key());
                    if is_first_version_for_key {
                        is_first_version_for_key = false;
                    } else {
                        let cur_user_key = Key::truncate_ts_for(write_origin)?;
                        if cur_user_key != user_key_buf.as_slice() {
                            break;
                        }
                        if is_after_end_bound(write_origin, &range_end) {
                            break;
                        }
                    }

                    let commit_ts = Key::decode_ts_from(write_origin)?;
                    if ignore_after_ts.is_some_and(|ts| commit_ts > ts) {
                        compact_after_count.inc();
                        write_iter.next().await?;
                        continue;
                    }
                    if ignore_before_ts.is_some_and(|ts| commit_ts < ts) {
                        compact_before_count.inc();
                        write_iter.next().await?;
                        continue;
                    }

                    let mut write_ref = WriteRef::parse(write_iter.value()).map_err(|e| {
                        Error::BadFormat(format!(
                            "write {}: {}",
                            log_wrappers::Value::key(write_origin),
                            e
                        ))
                    })?;
                    match write_ref.write_type {
                        WriteType::Put | WriteType::Delete => {
                            key_scratch
                                .build_download_data_key(write_origin, &mut write_data_key)?;

                            if write_ref.write_type == WriteType::Put
                                && write_ref.short_value.is_none()
                            {
                                default_data_key.clear();
                                default_data_key.extend_from_slice(keys::DATA_PREFIX_KEY);
                                default_data_key.extend_from_slice(user_key_buf.as_slice());
                                default_data_key
                                    .encode_u64_desc(write_ref.start_ts.into_inner())
                                    .unwrap();
                                if !default_iter.seek_exact(&default_data_key)? {
                                    return Err(Error::BadFormat(format!(
                                        "default value missing for key {} start_ts {}, may be not log backup compacted",
                                        log_wrappers::Value::key(user_key_buf.as_slice()),
                                        write_ref.start_ts
                                    )));
                                }
                                // The exact default key has the same user key as the write key,
                                // so reuse the already-rewritten write key prefix and only swap
                                // the MVCC timestamp to the write's start_ts.
                                default_data_key.clear();
                                default_data_key.extend_from_slice(
                                    &write_data_key[..write_data_key.len() - U64_SIZE],
                                );
                                default_data_key
                                    .encode_u64_desc(write_ref.start_ts.into_inner())
                                    .unwrap();
                                default_writer.put(&default_data_key, default_iter.value())?;
                                wrote_default = true;
                            }

                            // PiTR restores committed versions into a new history. A source GC
                            // fence must not hide the restored write.
                            if write_ref.gc_fence.take().is_some() {
                                write_writer.put(&write_data_key, &write_ref.to_bytes())?;
                            } else {
                                write_writer.put(&write_data_key, write_iter.value())?;
                            }
                            if first_origin.is_none() {
                                first_origin = Some(keys::origin_key(&write_data_key).to_vec());
                            }

                            write_iter.next().await?;
                            while write_iter.valid() {
                                let write_origin = keys::origin_key(write_iter.key());
                                let cur_user_key = Key::truncate_ts_for(write_origin)?;
                                if cur_user_key != user_key_buf.as_slice() {
                                    break;
                                }
                                if is_after_end_bound(write_origin, &range_end) {
                                    break;
                                }
                                write_iter.next().await?;
                            }

                            continue 'outer;
                        }
                        WriteType::Lock | WriteType::Rollback => {
                            write_iter.next().await?;
                        }
                    }
                }
            }

            IMPORTER_DOWNLOAD_DURATION
                .with_label_values(&["rewrite"])
                .observe(start_rewrite.saturating_elapsed().as_secs_f64());

            if first_origin.is_none() {
                drop(write_writer);
                drop(default_writer);
                self.remove_file_if_exists_no_throw(&write_dst);
                self.remove_file_if_exists_no_throw(&default_dst);
                return Ok(None);
            }

            let default_info = if wrote_default {
                let start_default_finish = Instant::now();
                let info = default_writer.finish()?;
                IMPORTER_DOWNLOAD_DURATION
                    .with_label_values(&["finish"])
                    .observe(start_default_finish.saturating_elapsed().as_secs_f64());
                Some(info)
            } else {
                drop(default_writer);
                self.remove_file_if_exists_no_throw(&default_dst);
                None
            };

            let start_finish = Instant::now();
            let write_info = write_writer.finish()?;
            IMPORTER_DOWNLOAD_DURATION
                .with_label_values(&["finish"])
                .observe(start_finish.saturating_elapsed().as_secs_f64());

            let write_end = keys::origin_key(&write_data_key);
            let end_key = (if wrote_default {
                cmp::max(write_end, keys::origin_key(&default_data_key))
            } else {
                write_end
            })
            .to_vec();

            let mut final_range = Range::default();
            final_range.set_start(first_origin.unwrap());
            final_range.set_end(end_key);
            Ok(Some((final_range, write_info, default_info)))
        }
        .await;

        if let Err(err) = rewrite_res {
            self.remove_file_if_exists_no_throw(&write_dst);
            self.remove_file_if_exists_no_throw(&default_dst);
            return Err(err);
        }

        rewrite_res
    }
}

#[cfg(test)]
mod tests {
    use std::{
        io::{self, Cursor},
        ops::Sub,
        sync::{
            Mutex,
            atomic::{AtomicUsize, Ordering},
        },
    };

    use async_compression::tokio::write::ZstdEncoder;
    use encryption::{EncrypterWriter, Iv};
    use engine_rocks::get_env;
    use engine_traits::{
        CF_DEFAULT, DATA_CFS, Error as TraitError, ExternalSstFileInfo, Iterable, Iterator,
        RefIterable, SstCompressionType::Zstd, SstReader, SstWriter, collect,
    };
    use external_storage::read_external_storage_info_buff;
    use file_system::Sha256Reader;
    use kvproto::{
        brpb::CompressionType,
        encryptionpb,
        encryptionpb::{EncryptionMethod, MasterKeyBased, MasterKeyFile, PlainTextDataKey},
    };
    use online_config::{ConfigManager, OnlineConfig};
    use openssl::hash::{Hasher, MessageDigest};
    use rand::Rng;
    use tempfile::{Builder, TempDir};
    use test_sst_importer::*;
    use test_util::new_test_key_manager;
    use tikv_util::{
        box_err, codec::stream_event::EventEncoder, resizable_threadpool::ResizableRuntime,
        stream::block_on_external_io,
    };
    use tokio::{
        io::{AsyncWrite, AsyncWriteExt, Result as TokioResult},
        runtime::Runtime,
    };
    use tokio_util::compat::{FuturesAsyncWriteCompatExt, TokioAsyncWriteCompatExt};
    use txn_types::{Value, WriteType};
    use uuid::Uuid;

    use super::*;
    use crate::{import_file::ImportPath, *};

    static COUNTER: AtomicUsize = AtomicUsize::new(0);

    fn create_tokio_runtime(_: usize, _: &str) -> TokioResult<Runtime> {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
    }

    fn do_test_import_dir(key_manager: Option<Arc<DataKeyManager>>) {
        let temp_dir = Builder::new().prefix("test_import_dir").tempdir().unwrap();
        let dir = ImportDir::new(temp_dir.path()).unwrap();

        let mut meta = SstMeta::default();
        meta.set_uuid(Uuid::new_v4().as_bytes().to_vec());

        let path = dir.join_for_write(&meta).unwrap();

        // Test ImportDir::create()
        {
            let _file = dir.create(&meta, key_manager.clone()).unwrap();
            check_file_exists(&path.temp, key_manager.as_deref());
            check_file_not_exists(&path.save, key_manager.as_deref());
            check_file_not_exists(&path.clone, key_manager.as_deref());

            // Cannot create the same file again.
            dir.create(&meta, key_manager.clone()).unwrap_err();
        }

        // Test ImportDir::delete()
        {
            if let Some(ref manager) = key_manager {
                manager.create_file_for_write(&path.temp).unwrap();
                manager.create_file_for_write(&path.save).unwrap();
                manager.create_file_for_write(&path.clone).unwrap();
            } else {
                File::create(&path.temp).unwrap();
                File::create(&path.save).unwrap();
                File::create(&path.clone).unwrap();
            }

            dir.delete(&meta, key_manager.as_deref()).unwrap();
            check_file_not_exists(&path.temp, key_manager.as_deref());
            check_file_not_exists(&path.save, key_manager.as_deref());
            check_file_not_exists(&path.clone, key_manager.as_deref());
        }

        // Test ImportDir::ingest()

        let db_path = temp_dir.path().join("db");
        let env = get_env(key_manager.clone(), None /* io_rate_limiter */).unwrap();
        let db = new_test_engine_with_env(db_path.to_str().unwrap(), &[CF_DEFAULT], env);

        let cases = [(0, 10), (5, 15), (10, 20), (0, 100)];

        let mut ingested = Vec::new();

        for (i, &range) in cases.iter().enumerate() {
            let path = temp_dir.path().join(format!("{}.sst", i));
            let (meta, data) = gen_sst_file(path, range);

            let mut f = dir.create(&meta, key_manager.clone()).unwrap();
            f.append(&data).unwrap();
            f.finish().unwrap();
            let info = SstMetaInfo {
                total_bytes: 0,
                total_kvs: 0,
                meta: meta.to_owned(),
            };
            let api_version = info.meta.api_version;
            dir.ingest(&[info], &db, key_manager.clone(), api_version)
                .unwrap();
            check_db_range(&db, range);

            ingested.push(meta);
        }

        let ssts = dir.list_ssts().unwrap();
        assert_eq!(ssts.len(), ingested.len());
        for sst in &ssts {
            ingested
                .iter()
                .find(|s| s.get_uuid() == sst.0.get_uuid())
                .unwrap();
            dir.delete(&sst.0, key_manager.as_deref()).unwrap();
        }
        assert!(dir.list_ssts().unwrap().is_empty());
    }

    #[test]
    fn test_import_dir() {
        do_test_import_dir(None);

        let (_tmp_dir, key_manager) = new_key_manager_for_test();
        do_test_import_dir(Some(key_manager));
    }

    fn do_test_import_file(data_key_manager: Option<Arc<DataKeyManager>>) {
        let temp_dir = Builder::new().prefix("test_import_file").tempdir().unwrap();

        let path = ImportPath {
            save: temp_dir.path().join("save"),
            temp: temp_dir.path().join("temp"),
            clone: temp_dir.path().join("clone"),
        };

        let data = b"test_data";
        let crc32 = calc_data_crc32(data);

        let mut meta = SstMeta::default();

        {
            let mut f =
                ImportFile::create(meta.clone(), path.clone(), data_key_manager.clone()).unwrap();
            // Cannot create the same file again.
            ImportFile::create(meta.clone(), path.clone(), data_key_manager.clone()).unwrap_err();
            f.append(data).unwrap();
            // Invalid crc32 and length.
            f.finish().unwrap_err();
            check_file_exists(&path.temp, data_key_manager.as_deref());
            check_file_not_exists(&path.save, data_key_manager.as_deref());
        }

        meta.set_crc32(crc32);
        meta.set_length(data.len() as u64);

        {
            let mut f = ImportFile::create(meta, path.clone(), data_key_manager.clone()).unwrap();
            f.append(data).unwrap();
            f.finish().unwrap();
            check_file_not_exists(&path.temp, data_key_manager.as_deref());
            check_file_exists(&path.save, data_key_manager.as_deref());
        }
    }

    fn check_file_not_exists(path: &Path, key_manager: Option<&DataKeyManager>) {
        assert!(!path.exists());
        if let Some(manager) = key_manager {
            let info = manager.get_file(path.to_str().unwrap()).unwrap();
            assert!(info.is_empty());
            assert_eq!(info.method, EncryptionMethod::Plaintext);
        }
    }

    fn check_file_exists(path: &Path, key_manager: Option<&DataKeyManager>) {
        assert!(path.exists());
        if let Some(manager) = key_manager {
            let info = manager.get_file(path.to_str().unwrap()).unwrap();
            // the returned encryption info must not be default value
            assert_ne!(info.method, EncryptionMethod::Plaintext);
            assert!(!info.key.is_empty() && !info.iv.is_empty());
        }
    }

    fn check_file_is_same(path_a: &Path, path_b: &Path) -> bool {
        assert!(path_a.exists());
        assert!(path_b.exists());

        let content_a = file_system::read(path_a).unwrap();
        let content_b = file_system::read(path_b).unwrap();
        content_a == content_b
    }

    fn new_key_manager_for_test() -> (TempDir, Arc<DataKeyManager>) {
        // test with tde
        let tmp_dir = TempDir::new().unwrap();
        let key_manager = new_test_key_manager(&tmp_dir, None, None, None);
        (tmp_dir, Arc::new(key_manager.unwrap().unwrap()))
    }

    #[test]
    fn test_import_file() {
        // test without tde
        do_test_import_file(None);

        // test with tde
        let (_tmp_dir, key_manager) = new_key_manager_for_test();
        do_test_import_file(Some(key_manager));
    }

    fn create_external_sst_file_with_write_fn<F>(
        write_fn: F,
    ) -> Result<(TempDir, StorageBackend, SstMeta)>
    where
        F: FnOnce(&mut RocksSstWriter) -> Result<()>,
    {
        let ext_sst_dir = tempfile::tempdir()?;
        let mut sst_writer =
            new_sst_writer(ext_sst_dir.path().join("sample.sst").to_str().unwrap());
        write_fn(&mut sst_writer)?;
        let sst_info = sst_writer.finish()?;

        // make up the SST meta for downloading.
        let mut meta = SstMeta::default();
        let uuid = Uuid::new_v4();
        meta.set_uuid(uuid.as_bytes().to_vec());
        meta.set_cf_name(CF_DEFAULT.to_owned());
        meta.set_length(sst_info.file_size());
        meta.set_region_id(4);
        meta.mut_region_epoch().set_conf_ver(5);
        meta.mut_region_epoch().set_version(6);

        let backend = external_storage::make_local_backend(ext_sst_dir.path());
        Ok((ext_sst_dir, backend, meta))
    }

    fn create_sample_external_sst_file() -> Result<(TempDir, StorageBackend, SstMeta)> {
        create_external_sst_file_with_write_fn(|writer| {
            writer.put(b"zt123_r01", b"abc")?;
            writer.put(b"zt123_r04", b"xyz")?;
            writer.put(b"zt123_r07", b"pqrst")?;
            // writer.delete(b"t123_r10")?; // FIXME: can't handle DELETE ops yet.
            writer.put(b"zt123_r13", b"www")?;
            Ok(())
        })
    }

    fn create_empty_local_backend() -> (TempDir, StorageBackend) {
        let ext_sst_dir = tempfile::tempdir().unwrap();
        let backend = external_storage::make_local_backend(ext_sst_dir.path());
        (ext_sst_dir, backend)
    }

    #[test]
    fn test_remove_download_lock_only_removes_matching_state() {
        let importer_dir = tempfile::tempdir().unwrap();
        let cfg = Config::default();
        let importer =
            SstImporter::<TestEngine>::new(&cfg, &importer_dir, None, ApiVersion::V1, false)
                .unwrap();

        let mut meta = SstMeta::default();
        meta.set_uuid(Uuid::new_v4().as_bytes().to_vec());
        meta.set_cf_name(CF_DEFAULT.to_owned());
        meta.set_region_id(4);
        meta.mut_region_epoch().set_conf_ver(5);
        meta.mut_region_epoch().set_version(6);

        let path = importer.dir.join_for_write(&meta).unwrap();
        let lock_key = path.save.to_string_lossy().to_string();
        let old_state = importer
            .acquire_range_download_lock(lock_key.clone(), &meta, "test")
            .unwrap();
        importer.file_locks.remove(&lock_key);
        let new_state = importer
            .acquire_range_download_lock(lock_key.clone(), &meta, "test")
            .unwrap();

        importer.remove_range_download_lock(&lock_key, old_state);
        assert!(importer.file_locks.contains_key(lock_key.as_str()));
        let waiting_state = Arc::clone(&new_state);
        importer.remove_range_download_lock(&lock_key, Arc::clone(&new_state));
        assert!(importer.file_locks.contains_key(lock_key.as_str()));
        drop(waiting_state);
        importer.remove_range_download_lock(&lock_key, new_state);
        assert!(!importer.file_locks.contains_key(lock_key.as_str()));

        let mut write_meta = meta.clone();
        write_meta.set_cf_name(CF_WRITE.to_owned());
        let write_path = importer.dir.join_for_write(&write_meta).unwrap();
        let latest_lock_key = write_path.save.to_string_lossy().to_string();
        let old_state = importer
            .acquire_latest_mvcc_download_lock(latest_lock_key.clone(), &meta)
            .unwrap();
        importer.file_locks.remove(&latest_lock_key);
        let new_state = importer
            .acquire_latest_mvcc_download_lock(latest_lock_key.clone(), &meta)
            .unwrap();

        importer.remove_latest_mvcc_download_lock(&latest_lock_key, old_state);
        assert!(importer.file_locks.contains_key(latest_lock_key.as_str()));
        let waiting_state = Arc::clone(&new_state);
        importer.remove_latest_mvcc_download_lock(&latest_lock_key, Arc::clone(&new_state));
        assert!(importer.file_locks.contains_key(latest_lock_key.as_str()));
        drop(waiting_state);
        importer.remove_latest_mvcc_download_lock(&latest_lock_key, new_state);
        assert!(!importer.file_locks.contains_key(latest_lock_key.as_str()));
    }

    #[test]
    fn test_source_download_path_is_scoped_by_output() {
        let importer_dir = tempfile::tempdir().unwrap();
        let cfg = Config::default();
        let importer =
            SstImporter::<TestEngine>::new(&cfg, &importer_dir, None, ApiVersion::V1, false)
                .unwrap();

        let mut source_meta = SstMeta::default();
        source_meta.set_uuid(Uuid::new_v4().as_bytes().to_vec());
        source_meta.set_cf_name(CF_DEFAULT.to_owned());
        source_meta.set_region_id(4);
        source_meta.mut_region_epoch().set_conf_ver(5);
        source_meta.mut_region_epoch().set_version(6);

        let mut output_meta_a = source_meta.clone();
        output_meta_a.set_uuid(Uuid::new_v4().as_bytes().to_vec());
        let output_path_a = importer.dir.join_for_write(&output_meta_a).unwrap();

        let mut output_meta_b = output_meta_a.clone();
        output_meta_b.set_uuid(Uuid::new_v4().as_bytes().to_vec());
        let output_path_b = importer.dir.join_for_write(&output_meta_b).unwrap();

        let base_path = importer.dir.join_for_write(&source_meta).unwrap();
        let source_for_a = importer
            .source_download_path_for_output(&source_meta, &output_path_a.save)
            .unwrap();
        let source_for_a_again = importer
            .source_download_path_for_output(&source_meta, &output_path_a.save)
            .unwrap();
        let source_for_b = importer
            .source_download_path_for_output(&source_meta, &output_path_b.save)
            .unwrap();

        assert_eq!(source_for_a.temp, source_for_a_again.temp);
        assert_ne!(source_for_a.temp, source_for_b.temp);
        assert_ne!(source_for_a.temp, base_path.temp);
        assert_eq!(source_for_a.save, base_path.save);
    }

    fn check_downloaded_sample_sst_file(downloaded: &DownloadedSstFile) {
        let reader = downloaded.open_reader(None).unwrap();
        let mut iter = reader.reader().iter(IterOptions::default()).unwrap();
        iter.seek_to_first().unwrap();
        assert_eq!(
            collect(iter),
            vec![
                (b"zt123_r01".to_vec(), b"abc".to_vec()),
                (b"zt123_r04".to_vec(), b"xyz".to_vec()),
                (b"zt123_r07".to_vec(), b"pqrst".to_vec()),
                (b"zt123_r13".to_vec(), b"www".to_vec()),
            ]
        );
    }

    fn create_sample_external_kv_file() -> Result<(TempDir, StorageBackend, KvMeta, Vec<u8>)> {
        create_sample_external_kv_file_with_optional_encryption(
            None,
            Vec::new(),
            EncryptionMethod::Plaintext,
            false,
        )
    }
    fn create_sample_external_kv_file_with_optional_encryption(
        opt_cipher_info: Option<CipherInfo>,
        master_key_configs: Vec<MasterKey>,
        master_key_based_data_encryption_method: EncryptionMethod,
        compression: bool,
    ) -> Result<(TempDir, StorageBackend, KvMeta, Vec<u8>)> {
        let ext_dir = tempfile::tempdir()?;
        let file_name = "v1/t000001/abc.log";
        let file_path = ext_dir.path().join(file_name);
        std::fs::create_dir_all(file_path.parent().unwrap())?;
        let file = block_on_external_io(tokio::fs::File::create(file_path.clone())).unwrap();

        // write to a buffer first, later flush to disk
        //
        let mut file_buffer = Vec::new();
        let cursor = Cursor::new(&mut file_buffer);
        let buf_writer = tokio::io::BufWriter::new(cursor);
        let mut kv_meta = KvMeta::default();

        // writer should compress the data first then encrypt,
        // wrapping zstdEncoder around Encrypter
        //
        let writer = if let Some(cipher_info) = opt_cipher_info {
            let iv = Iv::new_ctr().unwrap();
            // update meta
            //
            let mut encryption_info = encryptionpb::FileEncryptionInfo::new();
            encryption_info.set_file_iv(iv.as_slice().to_vec());
            encryption_info.set_encryption_method(cipher_info.cipher_type);
            encryption_info.set_plain_text_data_key(PlainTextDataKey::new());
            kv_meta.set_file_encryption_info(encryption_info);

            Box::new(
                EncrypterWriter::new(
                    buf_writer.compat_write(),
                    cipher_info.cipher_type,
                    &cipher_info.cipher_key,
                    iv,
                )
                .unwrap()
                .compat_write(),
            ) as Box<dyn AsyncWrite + Unpin>
        } else if !master_key_configs.is_empty() {
            let multi_master_key_backend = MultiMasterKeyBackend::new();
            block_on_external_io(
                multi_master_key_backend
                    .update_from_proto_if_needed(master_key_configs, create_async_backend),
            )
            .unwrap();

            let iv = Iv::new_ctr().unwrap();
            let plaintext_data_key = multi_master_key_backend
                .generate_data_key(master_key_based_data_encryption_method)
                .unwrap();

            let encryption_info =
                block_on_external_io(multi_master_key_backend.encrypt(&plaintext_data_key))
                    .unwrap();

            let mut encryption_info_proto = encryptionpb::FileEncryptionInfo::new();
            let mut master_key_proto = MasterKeyBased::new();
            encryption_info_proto.set_file_iv(iv.as_slice().to_vec());
            encryption_info_proto.set_encryption_method(master_key_based_data_encryption_method);
            master_key_proto.set_data_key_encrypted_content(protobuf::RepeatedField::from_vec(
                vec![encryption_info],
            ));
            encryption_info_proto.set_master_key_based(master_key_proto);
            kv_meta.set_file_encryption_info(encryption_info_proto);

            Box::new(
                EncrypterWriter::new(
                    buf_writer.compat_write(),
                    master_key_based_data_encryption_method,
                    &plaintext_data_key,
                    iv,
                )
                .unwrap()
                .compat_write(),
            ) as Box<dyn AsyncWrite + Unpin>
        } else {
            Box::new(buf_writer) as Box<dyn AsyncWrite + Unpin>
        };

        let mut writer = if compression {
            Box::new(ZstdEncoder::new(writer)) as Box<dyn AsyncWrite + Unpin>
        } else {
            writer
        };

        let kvs = vec![
            (b"t1_r01".to_vec(), b"tidb".to_vec()),
            (b"t1_r02".to_vec(), b"tikv".to_vec()),
            (b"t1_r03".to_vec(), b"pingcap".to_vec()),
            (b"t1_r04".to_vec(), b"test for PITR".to_vec()),
        ];

        let mut sha256 = Hasher::new(MessageDigest::sha256()).unwrap();
        let mut len = 0;
        let mut buf = vec![];
        for kv in kvs {
            let encoded = EventEncoder::encode_event(&kv.0, &kv.1);
            for slice in encoded {
                len += block_on_external_io(writer.write(slice.as_ref())).unwrap();
                sha256.update(slice.as_ref()).unwrap();
                buf.extend_from_slice(slice.as_ref());
            }
        }
        block_on_external_io(writer.flush()).unwrap();
        drop(writer);

        // calc checksum of the file buffer
        //
        if kv_meta.has_file_encryption_info() {
            let mut tmp_buf = Vec::new();
            let (mut checksum_reader, hasher) =
                Sha256Reader::new(Cursor::new(&mut file_buffer)).unwrap();
            checksum_reader.read_to_end(&mut tmp_buf).unwrap();
            let checksum = hasher.lock().unwrap().finish().unwrap().to_vec();
            kv_meta.mut_file_encryption_info().set_checksum(checksum);
        }

        // actually write to disk
        //
        let mut buf_writer = tokio::io::BufWriter::new(file);
        block_on_external_io(buf_writer.write_all(&file_buffer)).unwrap();
        block_on_external_io(buf_writer.flush()).unwrap();

        kv_meta.set_name(file_name.to_string());
        kv_meta.set_cf(String::from("default"));
        kv_meta.set_is_delete(false);
        kv_meta.set_length(len as _);
        kv_meta.set_sha256(sha256.finish().unwrap().to_vec());
        if compression {
            kv_meta.set_compression_type(CompressionType::Zstd);
        }
        let backend = external_storage::make_local_backend(ext_dir.path());
        Ok((ext_dir, backend, kv_meta, buf))
    }

    fn create_sample_external_rawkv_sst_file(
        start_key: &[u8],
        end_key: &[u8],
        end_key_exclusive: bool,
    ) -> Result<(tempfile::TempDir, StorageBackend, SstMeta)> {
        let (dir, backend, mut meta) = create_external_sst_file_with_write_fn(|writer| {
            writer.put(b"za", b"v1")?;
            writer.put(b"zb", b"v2")?;
            writer.put(b"zb\x00", b"v3")?;
            writer.put(b"zc", b"v4")?;
            writer.put(b"zc\x00", b"v5")?;
            writer.put(b"zc\x00\x00", b"v6")?;
            writer.put(b"zd", b"v7")?;
            Ok(())
        })?;
        meta.mut_range().set_start(start_key.to_vec());
        meta.mut_range().set_end(end_key.to_vec());
        meta.set_end_key_exclusive(end_key_exclusive);
        Ok((dir, backend, meta))
    }

    fn get_encoded_key(key: &[u8], ts: u64) -> Vec<u8> {
        keys::data_key(
            Key::from_raw(key)
                .append_ts(TimeStamp::new(ts))
                .as_encoded(),
        )
    }

    fn get_write_value(
        write_type: WriteType,
        start_ts: u64,
        short_value: Option<Value>,
    ) -> Vec<u8> {
        txn_types::Write::new(write_type, TimeStamp::new(start_ts), short_value)
            .as_ref()
            .to_bytes()
    }

    fn create_sample_external_sst_file_txn_default()
    -> Result<(tempfile::TempDir, StorageBackend, SstMeta)> {
        let ext_sst_dir = tempfile::tempdir()?;
        let mut sst_writer = new_sst_writer(
            ext_sst_dir
                .path()
                .join("sample_default.sst")
                .to_str()
                .unwrap(),
        );
        sst_writer.put(&get_encoded_key(b"t123_r01", 1), b"abc")?;
        sst_writer.put(&get_encoded_key(b"t123_r04", 3), b"xyz")?;
        sst_writer.put(&get_encoded_key(b"t123_r07", 7), b"pqrst")?;
        // sst_writer.delete(b"t123_r10")?; // FIXME: can't handle DELETE ops yet.
        let sst_info = sst_writer.finish()?;

        // make up the SST meta for downloading.
        let mut meta = SstMeta::default();
        let uuid = Uuid::new_v4();
        meta.set_uuid(uuid.as_bytes().to_vec());
        meta.set_cf_name(CF_DEFAULT.to_owned());
        meta.set_length(sst_info.file_size());
        meta.set_region_id(4);
        meta.mut_region_epoch().set_conf_ver(5);
        meta.mut_region_epoch().set_version(6);

        let backend = external_storage::make_local_backend(ext_sst_dir.path());
        Ok((ext_sst_dir, backend, meta))
    }

    fn create_sample_external_sst_file_txn_write()
    -> Result<(tempfile::TempDir, StorageBackend, SstMeta)> {
        let ext_sst_dir = tempfile::tempdir()?;
        let mut sst_writer = new_sst_writer(
            ext_sst_dir
                .path()
                .join("sample_write.sst")
                .to_str()
                .unwrap(),
        );
        sst_writer.put(
            &get_encoded_key(b"t123_r01", 5),
            &get_write_value(WriteType::Put, 1, None),
        )?;
        sst_writer.put(
            &get_encoded_key(b"t123_r02", 5),
            &get_write_value(WriteType::Delete, 1, None),
        )?;
        sst_writer.put(
            &get_encoded_key(b"t123_r04", 4),
            &get_write_value(WriteType::Put, 3, None),
        )?;
        sst_writer.put(
            &get_encoded_key(b"t123_r07", 8),
            &get_write_value(WriteType::Put, 7, None),
        )?;
        sst_writer.put(
            &get_encoded_key(b"t123_r13", 8),
            &get_write_value(WriteType::Put, 7, Some(b"www".to_vec())),
        )?;
        let sst_info = sst_writer.finish()?;

        // make up the SST meta for downloading.
        let mut meta = SstMeta::default();
        let uuid = Uuid::new_v4();
        meta.set_uuid(uuid.as_bytes().to_vec());
        meta.set_cf_name(CF_WRITE.to_owned());
        meta.set_length(sst_info.file_size());
        meta.set_region_id(4);
        meta.mut_region_epoch().set_conf_ver(5);
        meta.mut_region_epoch().set_version(6);

        let backend = external_storage::make_local_backend(ext_sst_dir.path());
        Ok((ext_sst_dir, backend, meta))
    }

    fn new_compacted_file_rewrite_rule(
        old_key_prefix: &[u8],
        new_key_prefix: &[u8],
        new_timestamp: u64,
        ignore_before_timestamp: u64,
        ignore_after_timestamp: u64,
    ) -> RewriteRule {
        let mut rule = new_rewrite_rule(old_key_prefix, new_key_prefix, new_timestamp);
        rule.ignore_before_timestamp = ignore_before_timestamp;
        rule.ignore_after_timestamp = ignore_after_timestamp;
        rule
    }

    fn new_rewrite_rule(
        old_key_prefix: &[u8],
        new_key_prefix: &[u8],
        new_timestamp: u64,
    ) -> RewriteRule {
        let mut rule = RewriteRule::default();
        rule.set_old_key_prefix(old_key_prefix.to_vec());
        rule.set_new_key_prefix(new_key_prefix.to_vec());
        rule.set_new_timestamp(new_timestamp);
        rule
    }

    fn create_sst_test_engine() -> Result<TestEngine> {
        let temp_dir = Builder::new().prefix("test_import_dir").tempdir().unwrap();
        let db_path = temp_dir.path().join("db");
        let db = new_test_engine(db_path.to_str().unwrap(), DATA_CFS);
        Ok(db)
    }

    #[test]
    fn test_read_external_storage_into_file() {
        let data = &b"some input data"[..];
        let mut input = data;
        let mut output = Vec::new();
        let input_len = input.len() as u64;

        let mut hasher = Hasher::new(MessageDigest::sha256()).unwrap();
        hasher.update(data).unwrap();
        let hash256 = hasher.finish().unwrap().to_vec();

        block_on_external_io(external_storage::read_external_storage_into_file(
            &mut input,
            &mut output,
            &Limiter::new(f64::INFINITY),
            input_len,
            Some(hash256),
            8192,
            None,
            None,
        ))
        .unwrap();
        assert_eq!(&*output, data);
    }

    #[test]
    fn test_read_external_storage_into_file_length_limit() {
        use futures_util::stream::{TryStreamExt, iter};

        let copy = |expected_length| {
            let input = iter([Ok(&b"abc"[..]), Ok(&b"def"[..])]).into_async_read();
            let mut output = Vec::new();
            let result = block_on_external_io(external_storage::read_external_storage_into_file(
                input,
                &mut output,
                &Limiter::new(f64::INFINITY),
                expected_length,
                None,
                external_storage::MIN_READ_SPEED,
                None,
                None,
            ));
            (result, output)
        };

        // Reject the first chunk that would exceed the limit, even across reads.
        for (limit, prefix) in [(2, &b""[..]), (3, &b"abc"[..]), (5, &b"abc"[..])] {
            let (result, output) = copy(limit);
            assert_eq!(result.unwrap_err().kind(), ErrorKind::InvalidData);
            assert_eq!(output, prefix);
        }
        for limit in [0, 6] {
            let (result, output) = copy(limit);
            result.unwrap();
            assert_eq!(output, b"abcdef");
        }
        let (result, _) = copy(7);
        assert_eq!(result.unwrap_err().kind(), ErrorKind::InvalidData);
    }

    #[test]
    fn test_read_external_storage_into_file_timed_out() {
        use futures_util::stream::{TryStreamExt, pending};

        let mut input = pending::<io::Result<&[u8]>>().into_async_read();
        let mut output = Vec::new();
        let err = block_on_external_io(external_storage::read_external_storage_into_file(
            &mut input,
            &mut output,
            &Limiter::new(f64::INFINITY),
            0,
            None,
            usize::MAX,
            None,
            None,
        ))
        .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::TimedOut);
    }

    #[test]
    fn test_read_external_storage_info_buff() {
        let data = &b"input some data, used to test read buff"[..];
        let mut reader = data;
        let len = reader.len() as _;
        let sha_256 = {
            let mut hasher = Hasher::new(MessageDigest::sha256()).unwrap();
            hasher.update(data).unwrap();
            hasher.finish().unwrap().to_vec()
        };

        // test successfully.
        let output = block_on_external_io(read_external_storage_info_buff(
            &mut reader,
            &Limiter::new(f64::INFINITY),
            len,
            Some(sha_256.clone()),
            0,
            None,
            None,
        ))
        .unwrap();
        assert_eq!(&output, data);

        // test without expected_sha256.
        reader = data;
        let output = block_on_external_io(read_external_storage_info_buff(
            &mut reader,
            &Limiter::new(f64::INFINITY),
            len,
            None,
            0,
            None,
            None,
        ))
        .unwrap();
        assert_eq!(&output, data);

        // test with wrong expected len.
        reader = data;
        let err = block_on_external_io(read_external_storage_info_buff(
            &mut reader,
            &Limiter::new(f64::INFINITY),
            len + 1,
            Some(sha_256.clone()),
            0,
            None,
            None,
        ))
        .unwrap_err();
        assert!(err.to_string().contains("length not match"));

        // test with wrong expected_sha256.
        reader = data;
        let err = block_on_external_io(read_external_storage_info_buff(
            &mut reader,
            &Limiter::new(f64::INFINITY),
            len,
            Some(sha_256[..sha_256.len() - 1].to_vec()),
            0,
            None,
            None,
        ))
        .unwrap_err();
        assert!(err.to_string().contains("sha256 not match"));
    }

    #[test]
    fn test_read_external_storage_info_buff_timed_out() {
        use futures_util::stream::{TryStreamExt, pending};

        let mut input = pending::<io::Result<&[u8]>>().into_async_read();
        let err = block_on_external_io(read_external_storage_info_buff(
            &mut input,
            &Limiter::new(f64::INFINITY),
            0,
            None,
            usize::MAX,
            None,
            None,
        ))
        .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::TimedOut);
    }

    #[test]
    fn test_update_config_memory_use_ratio() {
        // create SstImporter with default.
        let cfg = Config {
            memory_use_ratio: 0.3,
            ..Default::default()
        };
        let import_dir = tempfile::tempdir().unwrap();
        let importer =
            SstImporter::<TestEngine>::new(&cfg, import_dir, None, ApiVersion::V1, false).unwrap();
        let mem_quota_old = importer.memory_quota.capacity();

        // create new config and get the diff config.
        let cfg_new = Config {
            memory_use_ratio: 0.1,
            ..Default::default()
        };
        let change = cfg.diff(&cfg_new);

        let threads = ResizableRuntime::new(
            cfg.num_threads,
            "test",
            Box::new(create_tokio_runtime),
            Box::new(|_| {}),
        );

        let threads_clone = Arc::new(Mutex::new(threads));

        // create config manager and update config.
        let mut cfg_mgr = ImportConfigManager::new(cfg, Arc::downgrade(&threads_clone));
        cfg_mgr.dispatch(change).unwrap();
        importer.update_config_memory_use_ratio(&cfg_mgr);

        let mem_quota_new = importer.memory_quota.capacity();
        assert!(mem_quota_old > mem_quota_new);
        assert_eq!(
            mem_quota_old / 3,
            mem_quota_new,
            "mem_quota_old / 3 = {} mem_quota_new = {}",
            mem_quota_old / 3,
            mem_quota_new
        );
    }

    #[test]
    fn test_update_config_with_invalid_conifg() {
        let cfg = Config::default();
        let cfg_new = Config {
            memory_use_ratio: -0.1,
            ..Default::default()
        };
        let change = cfg.diff(&cfg_new);

        let threads = ResizableRuntime::new(
            cfg.num_threads,
            "test",
            Box::new(create_tokio_runtime),
            Box::new(|_| {}),
        );

        let threads_clone = Arc::new(Mutex::new(threads));

        let mut cfg_mgr = ImportConfigManager::new(cfg, Arc::downgrade(&threads_clone));
        let r = cfg_mgr.dispatch(change);
        assert!(r.is_err());
    }

    #[test]
    fn test_sst_reader_from_mem() {
        let temp_dir = tempfile::tempdir().unwrap();
        let sst_path = temp_dir.path().join("sample.sst");
        let mut writer = new_sst_writer(sst_path.to_str().unwrap());
        writer.put(b"k1", b"v1").unwrap();
        writer.finish().unwrap();

        let content = std::fs::read(&sst_path).unwrap();
        let reader = RocksSstReader::open_in_memory("sample.sst", &content).unwrap();
        reader.verify_checksum().unwrap();

        let mut iter = reader.iter(IterOptions::default()).unwrap();
        assert!(iter.seek_to_first().unwrap());
        assert_eq!(iter.key(), b"k1");
        assert_eq!(iter.value(), b"v1");
        assert!(!iter.next().unwrap());
    }

    #[test]
    fn test_do_download_sst_file_try_memory_requires_known_length() {
        let (_ext_sst_dir, backend, mut meta) = create_sample_external_sst_file().unwrap();
        let importer_dir = tempfile::tempdir().unwrap();
        let importer = SstImporter::<TestEngine>::new(
            &Config::default(),
            &importer_dir,
            None,
            ApiVersion::V1,
            false,
        )
        .unwrap();
        assert!(!importer.download_to_disk_only());

        let path = importer.dir.join_for_write(&meta).unwrap();
        file_system::write(&path.temp, b"stale temp file").unwrap();
        let download = |meta: &SstMeta| {
            importer
                ._download_rt
                .block_on(importer.do_download_sst_file(
                    &path,
                    meta,
                    &backend,
                    "sample.sst",
                    None,
                    &Limiter::new(f64::INFINITY),
                    "",
                    true,
                ))
        };

        let downloaded = download(&meta).unwrap();
        assert!(
            matches!(&downloaded, DownloadedSstFile::Mem(_)),
            "{:?}",
            downloaded
        );
        assert_eq!(importer.memory_quota.in_use() as u64, meta.length);
        assert!(!path.temp.exists());
        check_downloaded_sample_sst_file(&downloaded);
        drop(downloaded);
        assert_eq!(importer.memory_quota.in_use(), 0);

        meta.set_length(meta.length - 1);
        assert!(matches!(
            download(&meta),
            Err(Error::CannotReadExternalStorage { err, .. }) if err.kind() == ErrorKind::InvalidData
        ));
        assert_eq!(importer.memory_quota.in_use(), 0);
        assert!(!path.temp.exists());

        meta.set_length(0);
        let downloaded = download(&meta).unwrap();
        assert!(matches!(&downloaded, DownloadedSstFile::Disk(_)));
        assert!(path.temp.exists());
        check_downloaded_sample_sst_file(&downloaded);
    }

    #[test]
    fn test_do_download_sst_file_try_memory_falls_back_to_disk() {
        let (_ext_sst_dir, backend, meta) = create_sample_external_sst_file().unwrap();
        let importer_dir = tempfile::tempdir().unwrap();
        let cfg = Config {
            memory_use_ratio: 0.0,
            ..Default::default()
        };
        let importer =
            SstImporter::<TestEngine>::new(&cfg, &importer_dir, None, ApiVersion::V1, false)
                .unwrap();
        assert!(importer.download_to_disk_only());

        let path = importer.dir.join_for_write(&meta).unwrap();
        let downloaded = importer
            ._download_rt
            .block_on(importer.do_download_sst_file(
                &path,
                &meta,
                &backend,
                "sample.sst",
                None,
                &Limiter::new(f64::INFINITY),
                "",
                true,
            ))
            .unwrap();

        match &downloaded {
            DownloadedSstFile::Disk(file) => assert_eq!(file, path.temp.to_str().unwrap()),
            DownloadedSstFile::Mem(_) => panic!("expected disk fallback, got {:?}", downloaded),
        }
        assert!(path.temp.exists());
        check_downloaded_sample_sst_file(&downloaded);
    }

    #[test]
    fn test_update_import_num_threads() {
        let cfg = Config::default();
        let threads = ResizableRuntime::new(
            Config::default().num_threads,
            "test",
            Box::new(create_tokio_runtime),
            Box::new(|new_size: usize| {
                COUNTER.store(new_size, Ordering::SeqCst);
            }),
        );

        let threads_clone = Arc::new(Mutex::new(threads));
        let mut cfg_mgr = ImportConfigManager::new(cfg, Arc::downgrade(&threads_clone));

        assert_eq!(cfg_mgr.rl().num_threads, Config::default().num_threads);

        let cfg_new = Config {
            num_threads: 10,
            ..Default::default()
        };
        let change = Config::default().diff(&cfg_new);
        let r = cfg_mgr.dispatch(change);

        r.unwrap();
        assert_eq!(cfg_mgr.rl().num_threads, cfg_new.num_threads);
        assert_eq!(COUNTER.load(Ordering::SeqCst), cfg_mgr.rl().num_threads);
    }

    #[test]
    fn test_download_kv_file_to_mem_cache() {
        // create a sample kv file.
        let (_temp_dir, backend, kv_meta, buff) = create_sample_external_kv_file().unwrap();

        // create importer object.
        let import_dir = tempfile::tempdir().unwrap();
        let (_, key_manager) = new_key_manager_for_test();
        let importer = SstImporter::<TestEngine>::new(
            &Config::default(),
            import_dir,
            Some(key_manager),
            ApiVersion::V1,
            false,
        )
        .unwrap();
        let ext_storage = {
            importer.auto_encrypt_local_file_if_needed(
                importer.external_storage_or_cache(&backend, "").unwrap(),
            )
        };

        let output = block_on_external_io(importer.download_kv_file_to_mem_cache(
            &kv_meta,
            ext_storage,
            &Limiter::new(f64::INFINITY),
            None,
            None,
        ))
        .unwrap();

        assert!(
            matches!(output.clone(), CacheKvFile::Mem(rc) if &*rc.get().unwrap().content == buff.as_slice()),
            "{:?}",
            output
        );

        // Do not shrink nothing.
        let shrink_size = importer.shrink_by_tick();
        assert_eq!(shrink_size, 0);
        assert_eq!(importer.file_locks.len(), 1);

        // drop the refcnt
        drop(output);
        let shrink_size = importer.shrink_by_tick();
        assert_eq!(shrink_size, 0);
        assert_eq!(importer.file_locks.len(), 1);

        // set expired instance in Dashmap
        for mut kv in importer.file_locks.iter_mut() {
            kv.1 = Instant::now().sub(Duration::from_secs(61));
        }
        let shrink_size = importer.shrink_by_tick();
        assert_eq!(shrink_size, buff.len());
        assert!(importer.file_locks.is_empty());
    }

    #[test]
    fn test_download_kv_files_from_external_storage_to_mem() {
        // create a sample kv file.
        let (_temp_dir, backend, kv_meta, buff) = create_sample_external_kv_file().unwrap();

        // create importer object.
        let import_dir = tempfile::tempdir().unwrap();
        let (_, key_manager) = new_key_manager_for_test();
        let importer = SstImporter::<TestEngine>::new(
            &Config::default(),
            import_dir,
            Some(key_manager),
            ApiVersion::V1,
            false,
        )
        .unwrap();
        let ext_storage = {
            let inner = importer.auto_encrypt_local_file_if_needed(
                importer.external_storage_or_cache(&backend, "").unwrap(),
            );
            Arc::new(inner)
        };

        // test read all of the file.
        let restore_config = RestoreConfig {
            expected_plaintext_file_checksum: Some(kv_meta.get_sha256().to_vec()),
            ..Default::default()
        };

        let output = block_on_external_io(importer.download_kv_files_from_external_storage_to_mem(
            kv_meta.get_length(),
            kv_meta.get_name(),
            ext_storage.clone(),
            &Limiter::new(f64::INFINITY),
            restore_config,
        ))
        .unwrap();
        assert_eq!(
            buff,
            output,
            "we are testing addition with {} and {}",
            buff.len(),
            output.len()
        );

        // test read range of the file.
        let (offset, len) = (5, 16);
        let restore_config = RestoreConfig {
            range: Some((offset, len)),
            ..Default::default()
        };

        let output = block_on_external_io(importer.download_kv_files_from_external_storage_to_mem(
            len,
            kv_meta.get_name(),
            ext_storage,
            &Limiter::new(f64::INFINITY),
            restore_config,
        ))
        .unwrap();
        assert_eq!(&buff[offset as _..(offset + len) as _], &output[..]);
    }

    #[test]
    fn test_do_download_kv_file() {
        // create a sample kv file.
        let (_temp_dir, backend, kv_meta, buff) = create_sample_external_kv_file().unwrap();

        // create importer object.
        let import_dir = tempfile::tempdir().unwrap();
        let (_, key_manager) = new_key_manager_for_test();
        let cfg = Config {
            memory_use_ratio: 0.0,
            ..Default::default()
        };
        let importer = SstImporter::<TestEngine>::new(
            &cfg,
            import_dir,
            Some(key_manager.clone()),
            ApiVersion::V1,
            false,
        )
        .unwrap();
        let ext_storage = {
            importer.auto_encrypt_local_file_if_needed(
                importer.external_storage_or_cache(&backend, "").unwrap(),
            )
        };
        let path = importer
            .dir
            .get_import_path(
                format!("{}_{}", kv_meta.get_name(), kv_meta.get_range_offset()).as_str(),
            )
            .unwrap();

        // test do_download_kv_file().
        assert!(importer.download_to_disk_only());
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let output = runtime
            .block_on(importer.download_kv_file(
                &kv_meta,
                ext_storage,
                &backend,
                &Limiter::new(f64::INFINITY),
                None,
                Vec::new(),
            ))
            .unwrap();
        assert_eq!(*output, buff);
        check_file_exists(&path.save, Some(&*key_manager));

        // test shrink nothing.
        let shrint_files_cnt = importer.shrink_by_tick();
        assert_eq!(shrint_files_cnt, 0);

        // set expired instance in Dashmap.
        for mut kv in importer.file_locks.iter_mut() {
            kv.1 = Instant::now().sub(Duration::from_secs(601));
        }
        let shrint_files_cnt = importer.shrink_by_tick();
        assert_eq!(shrint_files_cnt, 1);
        check_file_not_exists(&path.save, Some(&*key_manager));
    }

    #[test]
    fn test_download_file_from_external_storage_for_sst() {
        // creates a sample SST file.
        let (_ext_sst_dir, backend, meta) = create_sample_external_sst_file().unwrap();

        // create importer object.
        let import_dir = tempfile::tempdir().unwrap();
        let (_, key_manager) = new_key_manager_for_test();
        let importer = SstImporter::<TestEngine>::new(
            &Config::default(),
            import_dir,
            Some(key_manager.clone()),
            ApiVersion::V1,
            false,
        )
        .unwrap();

        // perform download file into .temp dir.
        let file_name = "sample.sst";
        let path = importer.dir.get_import_path(file_name).unwrap();
        let restore_config = RestoreConfig::default();
        importer
            .download_file_from_external_storage(
                meta.get_length(),
                file_name,
                path.temp.clone(),
                &backend,
                &Limiter::new(f64::INFINITY),
                restore_config,
            )
            .unwrap();
        check_file_exists(&path.temp, Some(&key_manager));
        assert!(!check_file_is_same(
            &_ext_sst_dir.path().join(file_name),
            &path.temp,
        ));
    }

    #[test]
    fn test_download_file_from_external_storage_for_kv() {
        let (_temp_dir, backend, kv_meta, _) = create_sample_external_kv_file().unwrap();
        let (_, key_manager) = new_key_manager_for_test();

        let import_dir = tempfile::tempdir().unwrap();
        let importer = SstImporter::<TestEngine>::new(
            &Config::default(),
            import_dir,
            Some(key_manager.clone()),
            ApiVersion::V1,
            false,
        )
        .unwrap();

        let path = importer.dir.get_import_path(kv_meta.get_name()).unwrap();
        let restore_config = RestoreConfig {
            expected_plaintext_file_checksum: Some(kv_meta.get_sha256().to_vec()),
            ..Default::default()
        };
        importer
            .download_file_from_external_storage(
                kv_meta.get_length(),
                kv_meta.get_name(),
                path.temp.clone(),
                &backend,
                &Limiter::new(f64::INFINITY),
                restore_config,
            )
            .unwrap();

        check_file_exists(&path.temp, Some(&key_manager));
        assert!(!check_file_is_same(
            &_temp_dir.path().join(kv_meta.get_name()),
            &path.temp,
        ));
    }

    #[test]
    fn test_download_sst_no_key_rewrite() {
        // creates a sample SST file.
        let (_ext_sst_dir, backend, meta) = create_sample_external_sst_file().unwrap();

        // performs the download.
        let importer_dir = tempfile::tempdir().unwrap();
        let cfg = Config::default();
        let importer =
            SstImporter::<TestEngine>::new(&cfg, &importer_dir, None, ApiVersion::V1, false)
                .unwrap();
        let db = create_sst_test_engine().unwrap();

        let range = importer
            .download(
                &meta,
                &backend,
                "sample.sst",
                &RewriteRule::default(),
                None,
                Limiter::new(f64::INFINITY),
                db,
            )
            .unwrap()
            .unwrap();

        assert_eq!(range.get_start(), b"t123_r01");
        assert_eq!(range.get_end(), b"t123_r13");

        // verifies that the file is saved to the correct place.
        let sst_file_path = importer.dir.join_for_read(&meta).unwrap().save;
        let sst_file_metadata = sst_file_path.metadata().unwrap();
        assert!(sst_file_metadata.is_file());
        assert_eq!(sst_file_metadata.len(), meta.get_length());

        // verifies the SST content is correct.
        let sst_reader = new_sst_reader(sst_file_path.to_str().unwrap(), None);
        sst_reader.verify_checksum().unwrap();
        let mut iter = sst_reader.iter(IterOptions::default()).unwrap();
        iter.seek_to_first().unwrap();
        assert_eq!(
            collect(iter),
            vec![
                (b"zt123_r01".to_vec(), b"abc".to_vec()),
                (b"zt123_r04".to_vec(), b"xyz".to_vec()),
                (b"zt123_r07".to_vec(), b"pqrst".to_vec()),
                (b"zt123_r13".to_vec(), b"www".to_vec()),
            ]
        );
    }

    #[test]
    fn test_download_sst_reuses_existing_save_file() {
        let (_ext_sst_dir, backend, meta) = create_sample_external_sst_file().unwrap();

        let importer_dir = tempfile::tempdir().unwrap();
        let cfg = Config::default();
        let importer =
            SstImporter::<TestEngine>::new(&cfg, &importer_dir, None, ApiVersion::V1, false)
                .unwrap();

        let db = create_sst_test_engine().unwrap();
        importer
            .download(
                &meta,
                &backend,
                "sample.sst",
                &RewriteRule::default(),
                None,
                Limiter::new(f64::INFINITY),
                db,
            )
            .unwrap();

        let path = importer.dir.join_for_write(&meta).unwrap();
        file_system::write(&path.temp, b"stale temp file").unwrap();
        let (_empty_dir, empty_backend) = create_empty_local_backend();
        let db = create_sst_test_engine().unwrap();
        let range = importer
            .download(
                &meta,
                &empty_backend,
                "missing.sst",
                &RewriteRule::default(),
                None,
                Limiter::new(f64::INFINITY),
                db,
            )
            .unwrap()
            .unwrap();

        assert_eq!(range.get_start(), b"t123_r01");
        assert_eq!(range.get_end(), b"t123_r13");
        assert!(!file_system::file_exists(path.temp));
    }

    #[test]
    fn test_download_reuse_error_preserves_local_sst() {
        let (source, backend, meta) = create_sample_external_sst_file().unwrap();
        let dir = tempfile::tempdir().unwrap();
        let importer =
            SstImporter::<TestEngine>::new(&Config::default(), &dir, None, ApiVersion::V1, false)
                .unwrap();
        let db = create_sst_test_engine().unwrap();
        let runtime = Runtime::new().unwrap();
        let rule = RewriteRule::default();
        let mut corrupt = std::fs::read(source.path().join("sample.sst")).unwrap();
        // A broken footer could be mistaken for an encrypted backup by BR.
        corrupt.pop();

        for batch in [false, true] {
            let download = |output: &SstMeta| {
                let limiter = Limiter::new(f64::INFINITY);
                if batch {
                    let metas = HashMap::from([("sample.sst".to_owned(), output.clone())]);
                    runtime.block_on(importer.download_files_ext_with_ssts(
                        output,
                        &metas,
                        &backend,
                        &rule,
                        None,
                        limiter,
                        db.clone(),
                        DownloadExt::default(),
                    ))
                } else {
                    importer.download(
                        output,
                        &backend,
                        "sample.sst",
                        &rule,
                        None,
                        limiter,
                        db.clone(),
                    )
                }
            };
            let mut output = meta.clone();
            output.set_uuid(Uuid::new_v4().as_bytes().to_vec());
            let path = importer.dir.join_for_write(&output).unwrap();
            std::fs::write(&path.save, &corrupt).unwrap();
            let err: kvproto::import_sstpb::Error = download(&output).unwrap_err().into();
            assert_eq!(err.get_message(), "failed to reuse local SST");
            assert_eq!(std::fs::read(&path.save).unwrap(), corrupt);

            // The outer BR retry uses a fresh UUID and the same source file.
            output.set_uuid(Uuid::new_v4().as_bytes().to_vec());
            let range = download(&output).unwrap().unwrap();
            assert_eq!(range.get_start(), b"t123_r01");
            assert_eq!(range.get_end(), b"t123_r13");
            importer.verify_checksum(&[output]).unwrap();
            assert_eq!(std::fs::read(&path.save).unwrap(), corrupt);
        }
    }

    #[test]
    fn test_download_sst_no_key_rewrite_with_encrypted() {
        // creates a sample SST file.
        let (_ext_sst_dir, backend, meta) = create_sample_external_sst_file().unwrap();

        // performs the download.
        let importer_dir = tempfile::tempdir().unwrap();
        let cfg = Config::default();
        let (temp_dir, key_manager) = new_key_manager_for_test();
        let importer = SstImporter::<TestEngine>::new(
            &cfg,
            &importer_dir,
            Some(key_manager.clone()),
            ApiVersion::V1,
            false,
        )
        .unwrap();

        let db_path = temp_dir.path().join("db");
        let env = get_env(Some(key_manager.clone()), None /* io_rate_limiter */).unwrap();
        let db = new_test_engine_with_env(db_path.to_str().unwrap(), DATA_CFS, env.clone());

        let range = importer
            .download(
                &meta,
                &backend,
                "sample.sst",
                &RewriteRule::default(),
                None,
                Limiter::new(f64::INFINITY),
                db,
            )
            .unwrap()
            .unwrap();

        assert_eq!(range.get_start(), b"t123_r01");
        assert_eq!(range.get_end(), b"t123_r13");

        // verifies that the file is saved to the correct place.
        let sst_file_path = importer.dir.join_for_read(&meta).unwrap().save;
        let sst_file_metadata = sst_file_path.metadata().unwrap();
        assert!(sst_file_metadata.is_file());
        assert_eq!(sst_file_metadata.len(), meta.get_length());

        // verified the tmp files are correctly cleaned up
        check_file_not_exists(
            importer.dir.join_for_read(&meta).unwrap().temp.as_path(),
            Some(&*key_manager),
        );

        // verifies the SST content is correct.
        let sst_reader = new_sst_reader(sst_file_path.to_str().unwrap(), Some(env));
        sst_reader.verify_checksum().unwrap();
        let mut iter = sst_reader.iter(IterOptions::default()).unwrap();
        iter.seek_to_first().unwrap();
        assert_eq!(
            collect(iter),
            vec![
                (b"zt123_r01".to_vec(), b"abc".to_vec()),
                (b"zt123_r04".to_vec(), b"xyz".to_vec()),
                (b"zt123_r07".to_vec(), b"pqrst".to_vec()),
                (b"zt123_r13".to_vec(), b"www".to_vec()),
            ]
        );
    }

    #[test]
    fn test_download_sst_with_key_rewrite() {
        // creates a sample SST file.
        let (_ext_sst_dir, backend, meta) = create_sample_external_sst_file().unwrap();

        // performs the download.
        let importer_dir = tempfile::tempdir().unwrap();
        let cfg = Config::default();
        let importer =
            SstImporter::<TestEngine>::new(&cfg, &importer_dir, None, ApiVersion::V1, false)
                .unwrap();
        let db = create_sst_test_engine().unwrap();

        let range = importer
            .download(
                &meta,
                &backend,
                "sample.sst",
                &new_rewrite_rule(b"t123", b"t567", 0),
                None,
                Limiter::new(f64::INFINITY),
                db,
            )
            .unwrap()
            .unwrap();

        assert_eq!(range.get_start(), b"t567_r01");
        assert_eq!(range.get_end(), b"t567_r13");

        // verifies that the file is saved to the correct place.
        // (the file size may be changed, so not going to check the file size)
        let sst_file_path = importer.dir.join_for_read(&meta).unwrap().save;
        assert!(sst_file_path.is_file());

        // verifies the SST content is correct.
        let sst_reader = new_sst_reader(sst_file_path.to_str().unwrap(), None);
        sst_reader.verify_checksum().unwrap();
        let mut iter = sst_reader.iter(IterOptions::default()).unwrap();
        iter.seek_to_first().unwrap();
        assert_eq!(
            collect(iter),
            vec![
                (b"zt567_r01".to_vec(), b"abc".to_vec()),
                (b"zt567_r04".to_vec(), b"xyz".to_vec()),
                (b"zt567_r07".to_vec(), b"pqrst".to_vec()),
                (b"zt567_r13".to_vec(), b"www".to_vec()),
            ]
        );
    }

    #[test]
    fn test_download_sst_with_key_rewrite_ts_default() {
        // performs the download.
        let importer_dir = tempfile::tempdir().unwrap();
        let cfg = Config::default();
        let importer =
            SstImporter::<TestEngine>::new(&cfg, &importer_dir, None, ApiVersion::V1, false)
                .unwrap();

        // creates a sample SST file.
        let (_ext_sst_dir, backend, meta) = create_sample_external_sst_file_txn_default().unwrap();
        let db = create_sst_test_engine().unwrap();

        let _ = importer
            .download(
                &meta,
                &backend,
                "sample_default.sst",
                &new_rewrite_rule(b"", b"", 16),
                None,
                Limiter::new(f64::INFINITY),
                db,
            )
            .unwrap()
            .unwrap();

        // verifies that the file is saved to the correct place.
        // (the file size may be changed, so not going to check the file size)
        let sst_file_path = importer.dir.join_for_read(&meta).unwrap().save;
        assert!(sst_file_path.is_file());

        // verifies the SST content is correct.
        let sst_reader = new_sst_reader(sst_file_path.to_str().unwrap(), None);
        sst_reader.verify_checksum().unwrap();
        let mut iter = sst_reader.iter(IterOptions::default()).unwrap();
        iter.seek_to_first().unwrap();
        assert_eq!(
            collect(iter),
            vec![
                (get_encoded_key(b"t123_r01", 16), b"abc".to_vec()),
                (get_encoded_key(b"t123_r04", 16), b"xyz".to_vec()),
                (get_encoded_key(b"t123_r07", 16), b"pqrst".to_vec()),
            ]
        );
    }

    #[test]
    fn test_download_skips_key_encoding_outside_timestamp_range() {
        let rule = new_compacted_file_rewrite_rule(b"t123", b"t567", 0, 3, 5);
        let mut rewriter = DownloadKeyRewriter::new(&rule, DownloadRequestType::Keyspace);
        let mut output = Vec::new();
        for ts in [3, 2, 6, 5] {
            let key = get_encoded_key(b"t123_r01", ts);
            let kept = rewriter
                .rewrite(keys::origin_key(&key), &mut output)
                .unwrap();
            assert_eq!(kept, matches!(ts, 3 | 5));
            // Filtered keys must leave the last encoded key intact.
            let expected_ts = if ts == 5 { 5 } else { 3 };
            assert_eq!(output, get_encoded_key(b"t567_r01", expected_ts));
        }
    }

    #[test]
    fn test_download_filtered_range_matches_reused_sst() {
        let (_source, backend, mut meta) = create_sample_external_sst_file_txn_default().unwrap();
        let (_empty, empty_backend) = create_empty_local_backend();
        let dir = tempfile::tempdir().unwrap();
        let importer =
            SstImporter::<TestEngine>::new(&Config::default(), &dir, None, ApiVersion::V1, false)
                .unwrap();
        let db = create_sst_test_engine().unwrap();
        let runtime = Runtime::new().unwrap();
        let name = "sample_default.sst";
        let metas = HashMap::from([(name.to_owned(), meta.clone())]);

        for (batch, req_type) in [
            (false, DownloadRequestType::default()),
            (true, DownloadRequestType::default()),
            (false, DownloadRequestType::Keyspace),
            (true, DownloadRequestType::Keyspace),
        ] {
            let download = |output: &SstMeta, storage: &StorageBackend, rule: &RewriteRule| {
                let limiter = Limiter::new(f64::INFINITY);
                let ext = DownloadExt::default().req_type(req_type);
                if batch {
                    runtime.block_on(importer.download_files_ext_with_ssts(
                        output,
                        &metas,
                        storage,
                        rule,
                        None,
                        limiter,
                        db.clone(),
                        ext,
                    ))
                } else {
                    runtime.block_on(importer.download_ext(
                        output,
                        storage,
                        name,
                        rule,
                        None,
                        limiter,
                        db.clone(),
                        ext,
                    ))
                }
            };

            // Filter out the last input (r07@7) and rewrite both surviving keys.
            meta.set_uuid(Uuid::new_v4().as_bytes().to_vec());
            let rule = new_compacted_file_rewrite_rule(b"t123", b"t567", 42, 0, 6);
            let range = download(&meta, &backend, &rule).unwrap().unwrap();
            assert_eq!(
                range.get_start(),
                keys::origin_key(&get_encoded_key(b"t567_r01", 42))
            );
            assert_eq!(
                range.get_end(),
                keys::origin_key(&get_encoded_key(b"t567_r04", 42))
            );
            assert_eq!(download(&meta, &empty_backend, &rule).unwrap(), Some(range));

            meta.set_uuid(Uuid::new_v4().as_bytes().to_vec());
            let rule = new_compacted_file_rewrite_rule(b"t123", b"t567", 0, 8, 0);
            assert_eq!(download(&meta, &backend, &rule).unwrap(), None);
            assert!(!importer.dir.join_for_write(&meta).unwrap().save.exists());

            // Both bounds are inclusive and apply to the original timestamp.
            meta.set_uuid(Uuid::new_v4().as_bytes().to_vec());
            let rule = new_compacted_file_rewrite_rule(b"t123", b"t567", 42, 3, 3);
            let range = download(&meta, &backend, &rule).unwrap().unwrap();
            let expected = get_encoded_key(b"t567_r04", 42);
            assert_eq!(range.get_start(), keys::origin_key(&expected));
            assert_eq!(range.get_end(), keys::origin_key(&expected));

            // A filter that drops every entry must not hide a prefix mismatch.
            meta.set_uuid(Uuid::new_v4().as_bytes().to_vec());
            let rule = new_compacted_file_rewrite_rule(b"invalid", b"t567", 0, 8, 0);
            assert!(matches!(
                download(&meta, &backend, &rule),
                Err(Error::WrongKeyPrefix {
                    what: "Key in SST",
                    ..
                })
            ));
        }
    }

    #[test]
    fn test_download_compacted_sst_with_key_rewrite_ts_default() {
        // performs the download.
        let importer_dir = tempfile::tempdir().unwrap();
        let cfg = Config::default();
        let importer =
            SstImporter::<TestEngine>::new(&cfg, &importer_dir, None, ApiVersion::V1, false)
                .unwrap();

        // creates a sample SST file.
        let (_ext_sst_dir, backend, meta) = create_sample_external_sst_file_txn_default().unwrap();
        let db = create_sst_test_engine().unwrap();
        let downloads = vec![
            (
                // no filter
                new_compacted_file_rewrite_rule(b"t123", b"t567", 0, 0, 0),
                vec![
                    (get_encoded_key(b"t567_r01", 1), b"abc".to_vec()),
                    (get_encoded_key(b"t567_r04", 3), b"xyz".to_vec()),
                    (get_encoded_key(b"t567_r07", 7), b"pqrst".to_vec()),
                ],
            ),
            (
                // filter key between ts range [2, 6],
                new_compacted_file_rewrite_rule(b"t123", b"t123", 0, 2, 6),
                vec![(get_encoded_key(b"t123_r04", 3), b"xyz".to_vec())],
            ),
            (
                // filter key between ts range [7, 18]
                new_compacted_file_rewrite_rule(b"t123", b"t567", 0, 7, 18),
                vec![(get_encoded_key(b"t567_r07", 7), b"pqrst".to_vec())],
            ),
        ];
        for case in downloads {
            let mut case_meta = meta.clone();
            case_meta.set_uuid(Uuid::new_v4().as_bytes().to_vec());
            let _ = importer
                .download(
                    &case_meta,
                    &backend,
                    "sample_default.sst",
                    &case.0,
                    None,
                    Limiter::new(f64::INFINITY),
                    db.clone(),
                )
                .unwrap()
                .unwrap();

            // verifies that the file is saved to the correct place.
            // (the file size may be changed, so not going to check the file size)
            let sst_file_path = importer.dir.join_for_read(&case_meta).unwrap().save;
            assert!(sst_file_path.is_file());

            // verifies the SST content is correct.
            let sst_reader = new_sst_reader(sst_file_path.to_str().unwrap(), None);
            sst_reader.verify_checksum().unwrap();
            let mut iter = sst_reader.iter(IterOptions::default()).unwrap();
            iter.seek_to_first().unwrap();
            assert_eq!(collect(iter), case.1);
        }
    }

    #[test]
    fn test_download_compacted_sst_with_key_rewrite_ts_write() {
        // performs the download.
        let importer_dir = tempfile::tempdir().unwrap();
        let cfg = Config::default();
        let importer =
            SstImporter::<TestEngine>::new(&cfg, &importer_dir, None, ApiVersion::V1, false)
                .unwrap();

        // creates a sample SST file.
        let (_ext_sst_dir, backend, meta) = create_sample_external_sst_file_txn_write().unwrap();
        let db = create_sst_test_engine().unwrap();
        let downloads = vec![
            (
                // filter key between ts range [4, 8]
                new_compacted_file_rewrite_rule(b"t123", b"t567", 0, 4, 8),
                vec![
                    (
                        get_encoded_key(b"t567_r01", 5),
                        get_write_value(WriteType::Put, 1, None),
                    ),
                    (
                        get_encoded_key(b"t567_r02", 5),
                        get_write_value(WriteType::Delete, 1, None),
                    ),
                    (
                        get_encoded_key(b"t567_r04", 4),
                        get_write_value(WriteType::Put, 3, None),
                    ),
                    (
                        get_encoded_key(b"t567_r07", 8),
                        get_write_value(WriteType::Put, 7, None),
                    ),
                    (
                        get_encoded_key(b"t567_r13", 8),
                        get_write_value(WriteType::Put, 7, Some(b"www".to_vec())),
                    ),
                ],
            ),
            (
                // filter key between ts range [5, 6]
                new_compacted_file_rewrite_rule(b"t123", b"t567", 0, 5, 6),
                vec![
                    (
                        get_encoded_key(b"t567_r01", 5),
                        get_write_value(WriteType::Put, 1, None),
                    ),
                    (
                        get_encoded_key(b"t567_r02", 5),
                        get_write_value(WriteType::Delete, 1, None),
                    ),
                ],
            ),
            (
                // filter key between ts range [4, 5]
                new_compacted_file_rewrite_rule(b"t123", b"t567", 0, 4, 5),
                vec![
                    (
                        get_encoded_key(b"t567_r01", 5),
                        get_write_value(WriteType::Put, 1, None),
                    ),
                    (
                        get_encoded_key(b"t567_r02", 5),
                        get_write_value(WriteType::Delete, 1, None),
                    ),
                    (
                        get_encoded_key(b"t567_r04", 4),
                        get_write_value(WriteType::Put, 3, None),
                    ),
                ],
            ),
            (
                // no filter
                new_compacted_file_rewrite_rule(b"t123", b"t567", 0, 0, 0),
                vec![
                    (
                        get_encoded_key(b"t567_r01", 5),
                        get_write_value(WriteType::Put, 1, None),
                    ),
                    (
                        get_encoded_key(b"t567_r02", 5),
                        get_write_value(WriteType::Delete, 1, None),
                    ),
                    (
                        get_encoded_key(b"t567_r04", 4),
                        get_write_value(WriteType::Put, 3, None),
                    ),
                    (
                        get_encoded_key(b"t567_r07", 8),
                        get_write_value(WriteType::Put, 7, None),
                    ),
                    (
                        get_encoded_key(b"t567_r13", 8),
                        get_write_value(WriteType::Put, 7, Some(b"www".to_vec())),
                    ),
                ],
            ),
            (
                // no rewrite rule, but has filter ts range [5, 5]
                new_compacted_file_rewrite_rule(b"t123", b"t123", 0, 5, 5),
                vec![
                    (
                        get_encoded_key(b"t123_r01", 5),
                        get_write_value(WriteType::Put, 1, None),
                    ),
                    (
                        get_encoded_key(b"t123_r02", 5),
                        get_write_value(WriteType::Delete, 1, None),
                    ),
                ],
            ),
        ];
        for case in downloads {
            let mut case_meta = meta.clone();
            case_meta.set_uuid(Uuid::new_v4().as_bytes().to_vec());
            let _ = importer
                .download(
                    &case_meta,
                    &backend,
                    "sample_write.sst",
                    &case.0,
                    None,
                    Limiter::new(f64::INFINITY),
                    db.clone(),
                )
                .unwrap()
                .unwrap();

            // verifies that the file is saved to the correct place.
            // (the file size may be changed, so not going to check the file size)
            let sst_file_path = importer.dir.join_for_read(&case_meta).unwrap().save;
            assert!(sst_file_path.is_file());

            // verifies the SST content is correct.
            let sst_reader = new_sst_reader(sst_file_path.to_str().unwrap(), None);
            sst_reader.verify_checksum().unwrap();
            let mut iter = sst_reader.iter(IterOptions::default()).unwrap();
            iter.seek_to_first().unwrap();
            assert_eq!(collect(iter), case.1);
        }
    }

    #[test]
    fn test_download_sst_with_key_rewrite_ts_write() {
        // performs the download.
        let importer_dir = tempfile::tempdir().unwrap();
        let cfg = Config::default();
        let importer =
            SstImporter::<TestEngine>::new(&cfg, &importer_dir, None, ApiVersion::V1, false)
                .unwrap();

        // creates a sample SST file.
        let (_ext_sst_dir, backend, meta) = create_sample_external_sst_file_txn_write().unwrap();
        let db = create_sst_test_engine().unwrap();

        let _ = importer
            .download(
                &meta,
                &backend,
                "sample_write.sst",
                &new_rewrite_rule(b"", b"", 16),
                None,
                Limiter::new(f64::INFINITY),
                db,
            )
            .unwrap()
            .unwrap();

        // verifies that the file is saved to the correct place.
        // (the file size may be changed, so not going to check the file size)
        let sst_file_path = importer.dir.join_for_read(&meta).unwrap().save;
        assert!(sst_file_path.is_file());

        // verifies the SST content is correct.
        let sst_reader = new_sst_reader(sst_file_path.to_str().unwrap(), None);
        sst_reader.verify_checksum().unwrap();
        let mut iter = sst_reader.iter(IterOptions::default()).unwrap();
        iter.seek_to_first().unwrap();
        assert_eq!(
            collect(iter),
            vec![
                (
                    get_encoded_key(b"t123_r01", 16),
                    get_write_value(WriteType::Put, 16, None)
                ),
                (
                    get_encoded_key(b"t123_r02", 16),
                    get_write_value(WriteType::Delete, 16, None)
                ),
                (
                    get_encoded_key(b"t123_r04", 16),
                    get_write_value(WriteType::Put, 16, None)
                ),
                (
                    get_encoded_key(b"t123_r07", 16),
                    get_write_value(WriteType::Put, 16, None)
                ),
                (
                    get_encoded_key(b"t123_r13", 16),
                    get_write_value(WriteType::Put, 16, Some(b"www".to_vec()))
                ),
            ]
        );
    }

    #[test]
    fn test_download_sst_then_ingest() {
        for cf in &[CF_DEFAULT, CF_WRITE] {
            // creates a sample SST file.
            let (_ext_sst_dir, backend, mut meta) = create_sample_external_sst_file().unwrap();
            meta.set_cf_name((*cf).to_string());

            // performs the download.
            let importer_dir = tempfile::tempdir().unwrap();
            let cfg = Config::default();
            let importer =
                SstImporter::<TestEngine>::new(&cfg, &importer_dir, None, ApiVersion::V1, false)
                    .unwrap();
            let db = create_sst_test_engine().unwrap();

            let range = importer
                .download(
                    &meta,
                    &backend,
                    "sample.sst",
                    &new_rewrite_rule(b"t123", b"t9102", 0),
                    None,
                    Limiter::new(f64::INFINITY),
                    db,
                )
                .unwrap()
                .unwrap();

            assert_eq!(range.get_start(), b"t9102_r01");
            assert_eq!(range.get_end(), b"t9102_r13");

            // performs the ingest
            let ingest_dir = tempfile::tempdir().unwrap();
            let db = new_test_engine(ingest_dir.path().to_str().unwrap(), DATA_CFS);

            meta.set_length(0); // disable validation.
            meta.set_crc32(0);
            let meta_info = importer.validate(&meta).unwrap();
            importer.ingest(&[meta_info.clone()], &db).unwrap();
            // key1 = "zt9102_r01", value1 = "abc", len = 13
            // key2 = "zt9102_r04", value2 = "xyz", len = 13
            // key3 = "zt9102_r07", value3 = "pqrst", len = 15
            // key4 = "zt9102_r13", value4 = "www", len = 13
            // total_bytes = (13 + 13 + 15 + 13) + 4 * 8 = 86
            // don't no why each key has extra 8 byte length in raw_key_size(), but it seems
            // tolerable. https://docs.rs/rocks/0.1.0/rocks/table_properties/struct.TableProperties.html#method.raw_key_size
            assert_eq!(meta_info.total_bytes, 86);
            assert_eq!(meta_info.total_kvs, 4);

            // verifies the DB content is correct.
            let mut iter = db.iterator(cf).unwrap();
            iter.seek_to_first().unwrap();
            assert_eq!(
                collect(iter),
                vec![
                    (b"zt9102_r01".to_vec(), b"abc".to_vec()),
                    (b"zt9102_r04".to_vec(), b"xyz".to_vec()),
                    (b"zt9102_r07".to_vec(), b"pqrst".to_vec()),
                    (b"zt9102_r13".to_vec(), b"www".to_vec()),
                ]
            );

            // check properties
            let start = keys::data_key(b"");
            let end = keys::data_end_key(b"");
            let collection = db.get_range_properties_cf(cf, &start, &end).unwrap();
            assert!(!collection.is_empty());
            for (_, v) in collection.iter() {
                assert!(!v.user_collected_properties().is_empty());
                assert_eq!(
                    v.user_collected_properties()
                        .get(PROP_TEST_MARKER_CF_NAME)
                        .unwrap(),
                    cf.as_bytes()
                );
            }
        }
    }

    #[test]
    fn test_download_sst_partial_range() {
        let (_ext_sst_dir, backend, mut meta) = create_sample_external_sst_file().unwrap();
        let importer_dir = tempfile::tempdir().unwrap();
        let cfg = Config::default();
        let importer =
            SstImporter::<TestEngine>::new(&cfg, &importer_dir, None, ApiVersion::V1, false)
                .unwrap();
        let db = create_sst_test_engine().unwrap();
        // note: the range doesn't contain the DATA_PREFIX 'z'.
        meta.mut_range().set_start(b"t123_r02".to_vec());
        meta.mut_range().set_end(b"t123_r12".to_vec());

        let range = importer
            .download(
                &meta,
                &backend,
                "sample.sst",
                &RewriteRule::default(),
                None,
                Limiter::new(f64::INFINITY),
                db,
            )
            .unwrap()
            .unwrap();

        assert_eq!(range.get_start(), b"t123_r04");
        assert_eq!(range.get_end(), b"t123_r07");

        // verifies that the file is saved to the correct place.
        // (the file size is changed, so not going to check the file size)
        let sst_file_path = importer.dir.join_for_read(&meta).unwrap().save;
        assert!(sst_file_path.is_file());

        // verifies the SST content is correct.
        let sst_reader = new_sst_reader(sst_file_path.to_str().unwrap(), None);
        sst_reader.verify_checksum().unwrap();
        let mut iter = sst_reader.iter(IterOptions::default()).unwrap();
        iter.seek_to_first().unwrap();
        assert_eq!(
            collect(iter),
            vec![
                (b"zt123_r04".to_vec(), b"xyz".to_vec()),
                (b"zt123_r07".to_vec(), b"pqrst".to_vec()),
            ]
        );
    }

    #[test]
    fn test_download_sst_partial_range_with_key_rewrite() {
        let (_ext_sst_dir, backend, mut meta) = create_sample_external_sst_file().unwrap();
        let importer_dir = tempfile::tempdir().unwrap();
        let cfg = Config::default();
        let importer =
            SstImporter::<TestEngine>::new(&cfg, &importer_dir, None, ApiVersion::V1, false)
                .unwrap();
        let db = create_sst_test_engine().unwrap();
        meta.mut_range().set_start(b"t5_r02".to_vec());
        meta.mut_range().set_end(b"t5_r12".to_vec());

        let range = importer
            .download(
                &meta,
                &backend,
                "sample.sst",
                &new_rewrite_rule(b"t123", b"t5", 0),
                None,
                Limiter::new(f64::INFINITY),
                db,
            )
            .unwrap()
            .unwrap();

        assert_eq!(range.get_start(), b"t5_r04");
        assert_eq!(range.get_end(), b"t5_r07");

        // verifies that the file is saved to the correct place.
        let sst_file_path = importer.dir.join_for_read(&meta).unwrap().save;
        assert!(sst_file_path.is_file());

        // verifies the SST content is correct.
        let sst_reader = new_sst_reader(sst_file_path.to_str().unwrap(), None);
        sst_reader.verify_checksum().unwrap();
        let mut iter = sst_reader.iter(IterOptions::default()).unwrap();
        iter.seek_to_first().unwrap();
        assert_eq!(
            collect(iter),
            vec![
                (b"zt5_r04".to_vec(), b"xyz".to_vec()),
                (b"zt5_r07".to_vec(), b"pqrst".to_vec()),
            ]
        );
    }

    #[test]
    fn test_download_sst_invalid() {
        let ext_sst_dir = tempfile::tempdir().unwrap();
        file_system::write(ext_sst_dir.path().join("sample.sst"), b"not an SST file").unwrap();
        let mut meta = SstMeta::default();
        meta.set_cf_name(CF_DEFAULT.to_owned());
        meta.set_uuid(vec![0u8; 16]);
        let importer_dir = tempfile::tempdir().unwrap();
        let cfg = Config::default();
        let importer =
            SstImporter::<TestEngine>::new(&cfg, &importer_dir, None, ApiVersion::V1, false)
                .unwrap();
        let db = create_sst_test_engine().unwrap();
        let backend = external_storage::make_local_backend(ext_sst_dir.path());

        let result = importer.download(
            &meta,
            &backend,
            "sample.sst",
            &RewriteRule::default(),
            None,
            Limiter::new(f64::INFINITY),
            db,
        );
        match &result {
            Err(Error::EngineTraits(TraitError::Engine(s)))
                if s.state().starts_with("Corruption:") => {}
            _ => panic!("unexpected download result: {:?}", result),
        }
    }

    #[test]
    fn test_cleanup_encrypted_file_and_stale_metadata() {
        let (_key_dir, key_manager) = new_key_manager_for_test();
        let dir = tempfile::tempdir().unwrap();
        let importer = SstImporter::<TestEngine>::new(
            &Config::default(),
            &dir,
            Some(key_manager.clone()),
            ApiVersion::V1,
            false,
        )
        .unwrap();
        let path = dir.path().join("download.sst");
        for already_removed in [false, true] {
            key_manager.create_file_for_write(&path).unwrap();
            check_file_exists(&path, Some(&key_manager));
            if already_removed {
                file_system::remove_file(&path).unwrap();
            }
            importer.remove_file_if_exists_no_throw(&path);
            check_file_not_exists(&path, Some(&key_manager));
        }
    }

    #[test]
    fn test_failed_restore_keeps_metadata_when_unlink_fails() {
        let (_key_dir, key_manager) = new_key_manager_for_test();
        let dir = tempfile::tempdir().unwrap();
        let importer = SstImporter::<TestEngine>::new(
            &Config::default(),
            &dir,
            Some(key_manager.clone()),
            ApiVersion::V1,
            false,
        )
        .unwrap();
        // A directory cannot be unlinked as a file. Calling delete_file on it
        // would recursively discard the encryption metadata of its children.
        let dst = dir.path().join("download.sst");
        file_system::create_dir(&dst).unwrap();
        let child = dst.join("encrypted.sst");
        key_manager.create_file_for_write(&child).unwrap();
        let (_src_dir, backend, meta) = create_sample_external_sst_file().unwrap();
        let result = importer.download_file_from_external_storage(
            meta.length,
            "sample.sst",
            dst.clone(),
            &backend,
            &Limiter::new(f64::INFINITY),
            RestoreConfig::default(),
        );
        match result.unwrap_err() {
            Error::CannotReadExternalStorage {
                local_path, err, ..
            } => {
                assert_eq!(local_path, dst);
                assert_eq!(err.kind(), ErrorKind::IsADirectory);
            }
            err => panic!("unexpected restore error: {err:?}"),
        }
        check_file_exists(&child, Some(&key_manager));
    }

    #[test]
    fn test_download_cleanup_on_failure() {
        let ext_sst_dir = tempfile::tempdir().unwrap();
        // Create an invalid/corrupted SST file that will cause download to fail
        file_system::write(
            ext_sst_dir.path().join("invalid.sst"),
            b"invalid sst content",
        )
        .unwrap();

        let mut meta = SstMeta::default();
        meta.set_cf_name(CF_DEFAULT.to_owned());
        meta.set_uuid(vec![0u8; 16]);
        meta.set_length(100); // Set expected length different from actual file size

        let importer_dir = tempfile::tempdir().unwrap();
        let cfg = Config::default();
        let importer =
            SstImporter::<TestEngine>::new(&cfg, &importer_dir, None, ApiVersion::V1, false)
                .unwrap();

        let db = create_sst_test_engine().unwrap();
        let backend = external_storage::make_local_backend(ext_sst_dir.path());

        // Get the expected temporary file path
        let temp_path = importer.dir.join_for_write(&meta).unwrap().temp;

        // Attempt download - this should fail due to length mismatch
        let result = importer.download(
            &meta,
            &backend,
            "invalid.sst",
            &RewriteRule::default(),
            None,
            Limiter::new(f64::INFINITY),
            db,
        );

        // Verify download failed
        result.unwrap_err();

        // Verify temporary file was cleaned up
        assert!(
            !temp_path.exists(),
            "temporary file should be cleaned up after download failure"
        );
    }

    #[test]
    fn test_download_sst_empty() {
        let (_ext_sst_dir, backend, mut meta) = create_sample_external_sst_file().unwrap();
        let importer_dir = tempfile::tempdir().unwrap();
        let cfg = Config::default();
        let importer =
            SstImporter::<TestEngine>::new(&cfg, &importer_dir, None, ApiVersion::V1, false)
                .unwrap();
        let db = create_sst_test_engine().unwrap();
        meta.mut_range().set_start(vec![b'x']);
        meta.mut_range().set_end(vec![b'y']);

        let result = importer.download(
            &meta,
            &backend,
            "sample.sst",
            &RewriteRule::default(),
            None,
            Limiter::new(f64::INFINITY),
            db,
        );

        let path = importer.dir.join_for_write(&meta).unwrap();
        assert!(!file_system::file_exists(path.save));

        match result {
            Ok(None) => {}
            _ => panic!("unexpected download result: {:?}", result),
        }
    }

    #[test]
    fn test_download_sst_wrong_key_prefix() {
        let (_ext_sst_dir, backend, meta) = create_sample_external_sst_file().unwrap();
        let importer_dir = tempfile::tempdir().unwrap();
        let cfg = Config::default();
        let importer =
            SstImporter::<TestEngine>::new(&cfg, &importer_dir, None, ApiVersion::V1, false)
                .unwrap();
        let db = create_sst_test_engine().unwrap();

        let result = importer.download(
            &meta,
            &backend,
            "sample.sst",
            &new_rewrite_rule(b"xxx", b"yyy", 0),
            None,
            Limiter::new(f64::INFINITY),
            db.clone(),
        );

        match &result {
            Err(Error::WrongKeyPrefix { key, prefix, .. }) => {
                assert_eq!(key, b"t123_r01");
                assert_eq!(prefix, b"xxx");
            }
            _ => panic!("unexpected download result: {:?}", result),
        }
        // A failed new download must still clean up and allow a retry.
        let path = importer.dir.join_for_write(&meta).unwrap();
        assert!(!path.temp.exists() && !path.save.exists());
        importer
            .download(
                &meta,
                &backend,
                "sample.sst",
                &RewriteRule::default(),
                None,
                Limiter::new(f64::INFINITY),
                db,
            )
            .unwrap()
            .unwrap();
    }

    #[test]
    fn test_download_rawkv_sst() {
        test_download_rawkv_sst_impl(ApiVersion::V1);
        test_download_rawkv_sst_impl(ApiVersion::V1ttl);
        test_download_rawkv_sst_impl(ApiVersion::V2);
    }

    fn test_download_rawkv_sst_impl(api_version: ApiVersion) {
        // creates a sample SST file.
        let (_ext_sst_dir, backend, meta) =
            create_sample_external_rawkv_sst_file(b"0", b"z", false).unwrap();

        // performs the download.
        let importer_dir = tempfile::tempdir().unwrap();
        let cfg = Config::default();
        let importer =
            SstImporter::<TestEngine>::new(&cfg, &importer_dir, None, api_version, false).unwrap();
        let db = create_sst_test_engine().unwrap();

        let range = importer
            .download(
                &meta,
                &backend,
                "sample.sst",
                &RewriteRule::default(),
                None,
                Limiter::new(f64::INFINITY),
                db,
            )
            .unwrap()
            .unwrap();

        assert_eq!(range.get_start(), b"a");
        assert_eq!(range.get_end(), b"d");

        // verifies that the file is saved to the correct place.
        let sst_file_path = importer.dir.join_for_read(&meta).unwrap().save;
        let sst_file_metadata = sst_file_path.metadata().unwrap();
        assert!(sst_file_metadata.is_file());
        assert_eq!(sst_file_metadata.len(), meta.get_length());

        // verifies the SST content is correct.
        let sst_reader = new_sst_reader(sst_file_path.to_str().unwrap(), None);
        sst_reader.verify_checksum().unwrap();
        let mut iter = sst_reader.iter(IterOptions::default()).unwrap();
        iter.seek_to_first().unwrap();
        assert_eq!(
            collect(iter),
            vec![
                (b"za".to_vec(), b"v1".to_vec()),
                (b"zb".to_vec(), b"v2".to_vec()),
                (b"zb\x00".to_vec(), b"v3".to_vec()),
                (b"zc".to_vec(), b"v4".to_vec()),
                (b"zc\x00".to_vec(), b"v5".to_vec()),
                (b"zc\x00\x00".to_vec(), b"v6".to_vec()),
                (b"zd".to_vec(), b"v7".to_vec()),
            ]
        );
    }

    #[test]
    fn test_download_rawkv_sst_partial() {
        test_download_rawkv_sst_partial_impl(ApiVersion::V1);
        test_download_rawkv_sst_partial_impl(ApiVersion::V1ttl);
        test_download_rawkv_sst_partial_impl(ApiVersion::V2);
    }

    fn test_download_rawkv_sst_partial_impl(api_version: ApiVersion) {
        // creates a sample SST file.
        let (_ext_sst_dir, backend, meta) =
            create_sample_external_rawkv_sst_file(b"b", b"c\x00", false).unwrap();

        // performs the download.
        let importer_dir = tempfile::tempdir().unwrap();
        let cfg = Config::default();
        let importer =
            SstImporter::<TestEngine>::new(&cfg, &importer_dir, None, api_version, false).unwrap();
        let db = create_sst_test_engine().unwrap();

        let range = importer
            .download(
                &meta,
                &backend,
                "sample.sst",
                &RewriteRule::default(),
                None,
                Limiter::new(f64::INFINITY),
                db,
            )
            .unwrap()
            .unwrap();

        assert_eq!(range.get_start(), b"b");
        assert_eq!(range.get_end(), b"c\x00");

        // verifies that the file is saved to the correct place.
        let sst_file_path = importer.dir.join_for_read(&meta).unwrap().save;
        let sst_file_metadata = sst_file_path.metadata().unwrap();
        assert!(sst_file_metadata.is_file());

        // verifies the SST content is correct.
        let sst_reader = new_sst_reader(sst_file_path.to_str().unwrap(), None);
        sst_reader.verify_checksum().unwrap();
        let mut iter = sst_reader.iter(IterOptions::default()).unwrap();
        iter.seek_to_first().unwrap();
        assert_eq!(
            collect(iter),
            vec![
                (b"zb".to_vec(), b"v2".to_vec()),
                (b"zb\x00".to_vec(), b"v3".to_vec()),
                (b"zc".to_vec(), b"v4".to_vec()),
                (b"zc\x00".to_vec(), b"v5".to_vec()),
            ]
        );
    }

    #[test]
    fn test_download_rawkv_sst_partial_exclusive_end_key() {
        test_download_rawkv_sst_partial_exclusive_end_key_impl(ApiVersion::V1);
        test_download_rawkv_sst_partial_exclusive_end_key_impl(ApiVersion::V1ttl);
        test_download_rawkv_sst_partial_exclusive_end_key_impl(ApiVersion::V2);
    }

    fn test_download_rawkv_sst_partial_exclusive_end_key_impl(api_version: ApiVersion) {
        // creates a sample SST file.
        let (_ext_sst_dir, backend, meta) =
            create_sample_external_rawkv_sst_file(b"b", b"c\x00", true).unwrap();

        // performs the download.
        let importer_dir = tempfile::tempdir().unwrap();
        let cfg = Config::default();
        let importer =
            SstImporter::<TestEngine>::new(&cfg, &importer_dir, None, api_version, false).unwrap();
        let db = create_sst_test_engine().unwrap();

        let range = importer
            .download(
                &meta,
                &backend,
                "sample.sst",
                &RewriteRule::default(),
                None,
                Limiter::new(f64::INFINITY),
                db,
            )
            .unwrap()
            .unwrap();

        assert_eq!(range.get_start(), b"b");
        assert_eq!(range.get_end(), b"c");

        // verifies that the file is saved to the correct place.
        let sst_file_path = importer.dir.join_for_read(&meta).unwrap().save;
        let sst_file_metadata = sst_file_path.metadata().unwrap();
        assert!(sst_file_metadata.is_file());

        // verifies the SST content is correct.
        let sst_reader = new_sst_reader(sst_file_path.to_str().unwrap(), None);
        sst_reader.verify_checksum().unwrap();
        let mut iter = sst_reader.iter(IterOptions::default()).unwrap();
        iter.seek_to_first().unwrap();
        assert_eq!(
            collect(iter),
            vec![
                (b"zb".to_vec(), b"v2".to_vec()),
                (b"zb\x00".to_vec(), b"v3".to_vec()),
                (b"zc".to_vec(), b"v4".to_vec()),
            ]
        );
    }

    #[test]
    fn test_download_compression() {
        // creates a sample SST file.
        let (_ext_sst_dir, backend, meta) = create_sample_external_sst_file().unwrap();

        // performs the download.
        let importer_dir = tempfile::tempdir().unwrap();
        let cfg = Config::default();
        let mut importer =
            SstImporter::<TestEngine>::new(&cfg, &importer_dir, None, ApiVersion::V1, false)
                .unwrap();
        importer.set_compression_type(CF_DEFAULT, Some(SstCompressionType::Snappy));
        let db = create_sst_test_engine().unwrap();

        importer
            .download(
                &meta,
                &backend,
                "sample.sst",
                &new_rewrite_rule(b"t123", b"t789", 0),
                None,
                Limiter::new(f64::INFINITY),
                db,
            )
            .unwrap()
            .unwrap();

        // verifies the SST is compressed using Snappy.
        let sst_file_path = importer.dir.join_for_read(&meta).unwrap().save;
        assert!(sst_file_path.is_file());

        let sst_reader = new_sst_reader(sst_file_path.to_str().unwrap(), None);
        assert_eq!(sst_reader.compression_name(), "Snappy");
    }

    #[test]
    fn test_write_compression() {
        let mut meta = SstMeta::default();
        meta.set_uuid(Uuid::new_v4().as_bytes().to_vec());

        let importer_dir = tempfile::tempdir().unwrap();
        let cfg = Config::default();
        let mut importer =
            SstImporter::<TestEngine>::new(&cfg, &importer_dir, None, ApiVersion::V1, false)
                .unwrap();
        importer.set_compression_type(CF_DEFAULT, Some(Zstd));
        let db_path = importer_dir.path().join("db");
        let db = new_test_engine(db_path.to_str().unwrap(), DATA_CFS);

        let mut w = importer.new_txn_writer(&db, meta).unwrap();
        let mut batch = WriteBatch::default();
        let mut pairs = vec![];

        // put short value kv in write cf
        let mut pair = Pair::default();
        pair.set_key(b"k1".to_vec());
        pair.set_value(b"short_value".to_vec());
        pairs.push(pair);

        // put big value kv in default cf
        let big_value = vec![42; 256];
        let mut pair = Pair::default();
        pair.set_key(b"k2".to_vec());
        pair.set_value(big_value);
        pairs.push(pair);

        // generate two cf metas
        batch.set_commit_ts(10);
        batch.set_pairs(pairs.into());
        w.write(batch).unwrap();

        let metas = w.finish().unwrap();
        assert_eq!(metas.len(), 2);

        // verifies SST compression algorithm...
        for meta in metas {
            let sst_file_path = importer.dir.join_for_read(&meta).unwrap().save;
            assert!(sst_file_path.is_file());

            let sst_reader = new_sst_reader(sst_file_path.to_str().unwrap(), None);
            let expected_compression_name = match &*meta.cf_name {
                CF_DEFAULT => "ZSTD",
                CF_WRITE => "LZ4", // Lz4 is the default if unspecified.
                _ => unreachable!(),
            };
            assert_eq!(sst_reader.compression_name(), expected_compression_name);
        }
    }

    #[test]
    fn test_import_support_download() {
        let import_dir = tempfile::tempdir().unwrap();
        let importer = SstImporter::<TestEngine>::new(
            &Config::default(),
            import_dir,
            None,
            ApiVersion::V1,
            false,
        )
        .unwrap();
        assert_eq!(importer.download_to_disk_only(), false);

        let import_dir = tempfile::tempdir().unwrap();
        let importer = SstImporter::<TestEngine>::new(
            &Config {
                memory_use_ratio: 0.0,
                ..Default::default()
            },
            import_dir,
            None,
            ApiVersion::V1,
            false,
        )
        .unwrap();
        assert_eq!(importer.download_to_disk_only(), true);
    }

    #[test]
    fn test_inc_mem_and_check() {
        // create importer object.
        let import_dir = tempfile::tempdir().unwrap();
        let importer = SstImporter::<TestEngine>::new(
            &Config::default(),
            import_dir,
            None,
            ApiVersion::V1,
            false,
        )
        .unwrap();
        assert_eq!(importer.memory_quota.in_use(), 0);

        // test inc_mem_and_check() and dec_mem() successfully.
        let meta = KvMeta {
            length: 100,
            ..Default::default()
        };
        let check = importer.request_memory(&meta);
        assert!(check.is_some());
        assert_eq!(importer.memory_quota.in_use() as u64, meta.get_length());

        drop(check);
        assert_eq!(importer.memory_quota.in_use(), 0);

        // test inc_mem_and_check() failed.
        let meta = KvMeta {
            length: u64::MAX,
            ..Default::default()
        };
        let check = importer.request_memory(&meta);
        assert!(check.is_none());
    }

    #[test]
    fn test_dashmap_lock() {
        let import_dir = tempfile::tempdir().unwrap();
        let importer = SstImporter::<TestEngine>::new(
            &Config::default(),
            import_dir,
            None,
            ApiVersion::V1,
            false,
        )
        .unwrap();

        let key = "file1";
        let r = Arc::new(OnceCell::new());
        let value = (CacheKvFile::Mem(r), Instant::now());
        let lock = importer.file_locks.entry(key.to_string()).or_insert(value);

        // test locked by try_entry()
        let lock2 = importer.file_locks.try_entry(key.to_string());
        assert!(lock2.is_none());
        let lock2 = importer.file_locks.try_get(key);
        assert!(lock2.is_locked());

        // test unlocked by entry()
        drop(lock);
        let v = importer.file_locks.get(key).unwrap();
        assert_eq!(v.0.ref_count(), 1);

        let _buff = v.0.clone();
        assert_eq!(v.0.ref_count(), 2);
    }

    #[test]
    fn test_download_kv_with_no_encryption() {
        // test both on disk and in mem case
        //
        test_download_kv_with_optional_encryption(None, Vec::new(), true, true);
        test_download_kv_with_optional_encryption(None, Vec::new(), false, true);
        test_download_kv_with_optional_encryption(None, Vec::new(), true, false);
        test_download_kv_with_optional_encryption(None, Vec::new(), false, false);
    }

    #[test]
    fn test_download_kv_with_plaintext_data_key() {
        let data_key: [u8; 32] = rand::thread_rng().gen();
        let mut cipher = CipherInfo::new();
        cipher.set_cipher_key(data_key.to_vec());
        cipher.set_cipher_type(EncryptionMethod::Aes256Ctr);

        // test both on disk and in mem case
        //
        test_download_kv_with_optional_encryption(Some(cipher.clone()), Vec::new(), true, true);
        test_download_kv_with_optional_encryption(Some(cipher.clone()), Vec::new(), false, true);
        test_download_kv_with_optional_encryption(Some(cipher.clone()), Vec::new(), true, false);
        test_download_kv_with_optional_encryption(Some(cipher), Vec::new(), false, false);
    }

    #[test]
    fn test_download_kv_with_master_key_based() {
        // set up file backed master key
        //
        let hex_bytes = encryption::test_utils::generate_random_master_key();
        let (path, _dir) = encryption::test_utils::create_master_key_file_test_only(&hex_bytes);

        let mut master_key_file_proto = MasterKeyFile::new();
        master_key_file_proto.set_path(path.to_string_lossy().into_owned());

        let mut master_key_proto = MasterKey::new();
        master_key_proto.set_file(master_key_file_proto);

        let master_key_proto_vec = vec![master_key_proto];

        // test both on disk and in mem case
        //
        test_download_kv_with_optional_encryption(None, master_key_proto_vec.clone(), true, true);
        test_download_kv_with_optional_encryption(None, master_key_proto_vec.clone(), false, true);
        test_download_kv_with_optional_encryption(None, master_key_proto_vec.clone(), true, false);
        test_download_kv_with_optional_encryption(None, master_key_proto_vec.clone(), false, false);
    }

    fn test_download_kv_with_optional_encryption(
        opt_cipher_info: Option<CipherInfo>,
        master_key_configs: Vec<MasterKey>,
        in_mem: bool,
        with_local_file_encryption: bool,
    ) {
        // set up external kv file
        //
        let (_dir, storage_backend, kv_meta, file_content) =
            create_sample_external_kv_file_with_optional_encryption(
                opt_cipher_info.clone(),
                master_key_configs.clone(),
                EncryptionMethod::Aes256Ctr,
                true,
            )
            .unwrap();

        // set up importer
        //
        let import_dir = tempfile::tempdir().unwrap();
        let opt_key_manager = if with_local_file_encryption {
            let (_, key_manager) = new_key_manager_for_test();
            Some(key_manager)
        } else {
            None
        };
        let cfg = Config {
            memory_use_ratio: if in_mem { 0.5 } else { 0.0 },
            ..Default::default()
        };
        let importer = SstImporter::<TestEngine>::new(
            &cfg,
            import_dir,
            opt_key_manager.clone(),
            ApiVersion::V1,
            false,
        )
        .unwrap();
        let ext_storage = {
            importer.auto_encrypt_local_file_if_needed(
                importer
                    .external_storage_or_cache(&storage_backend, "")
                    .unwrap(),
            )
        };
        let path = importer
            .dir
            .get_import_path(
                format!("{}_{}", kv_meta.get_name(), kv_meta.get_range_offset()).as_str(),
            )
            .unwrap();

        let runtime = tokio::runtime::Runtime::new().unwrap();
        let output = runtime
            .block_on(importer.download_kv_file(
                &kv_meta,
                ext_storage,
                &storage_backend,
                &Limiter::new(f64::INFINITY),
                opt_cipher_info,
                master_key_configs,
            ))
            .unwrap();
        assert_eq!(*output, file_content);
        if !in_mem {
            check_file_exists(&path.save, opt_key_manager.as_deref());
        }
    }

    #[test]
    fn test_download_stuck() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .unwrap();
        let importer = SstImporter::<TestEngine>::new(
            &Config::default(),
            tempfile::tempdir().unwrap(),
            None,
            ApiVersion::V1,
            false,
        )
        .unwrap();
        let importer = Arc::from(importer);
        fail::cfg("create_storage_slowly", "return").unwrap();
        let mut joins = Vec::new();
        for _ in 0..10 {
            let importer_cloned = importer.clone();
            let j = rt.spawn(async move {
                let mut backend = StorageBackend::new();
                backend.set_noop(Default::default());
                importer_cloned.external_storage_or_cache(&backend, "test")
            });
            joins.push(j);
        }
        rt.block_on(async {
            for j in joins {
                let _ = j.await.unwrap();
            }
        });
        fail::remove("create_storage_slowly");
    }

    fn create_multiple_external_sst_files(
        count: usize,
    ) -> Result<(TempDir, StorageBackend, Vec<(String, SstMeta)>)> {
        let ext_sst_dir = tempfile::tempdir()?;
        let mut metas = Vec::new();

        for i in 0..count {
            let file_name = format!("sample_{}.sst", i);
            let mut sst_writer =
                new_sst_writer(ext_sst_dir.path().join(&file_name).to_str().unwrap());

            // Write different keys with timestamps for each SST file
            let base = i * 10;
            sst_writer.put(
                &get_encoded_key(format!("t123_r{:02}", base + 1).as_bytes(), 1),
                b"abc",
            )?;
            sst_writer.put(
                &get_encoded_key(format!("t123_r{:02}", base + 4).as_bytes(), 3),
                b"xyz",
            )?;
            sst_writer.put(
                &get_encoded_key(format!("t123_r{:02}", base + 7).as_bytes(), 7),
                b"pqrst",
            )?;

            let sst_info = sst_writer.finish()?;

            // Make up the SST meta for downloading.
            let mut meta = SstMeta::default();
            let uuid = Uuid::new_v4();
            meta.set_uuid(uuid.as_bytes().to_vec());
            meta.set_cf_name(CF_DEFAULT.to_owned());
            meta.set_length(sst_info.file_size());
            meta.set_region_id(4);
            meta.mut_region_epoch().set_conf_ver(5);
            meta.mut_region_epoch().set_version(6);

            metas.push((file_name, meta));
        }

        let backend = external_storage::make_local_backend(ext_sst_dir.path());
        Ok((ext_sst_dir, backend, metas))
    }

    fn create_multiple_external_rawkv_sst_files(
        count: usize,
        start_key: &[u8],
        end_key: &[u8],
        end_key_exclusive: bool,
    ) -> Result<(TempDir, StorageBackend, Vec<(String, SstMeta)>)> {
        let ext_sst_dir = tempfile::tempdir()?;
        let mut metas = Vec::new();

        for i in 0..count {
            let file_name = format!("sample_rawkv_{}.sst", i);
            let mut sst_writer =
                new_sst_writer(ext_sst_dir.path().join(&file_name).to_str().unwrap());

            // Write different RawKV keys for each SST file
            // Using keys like: zza, zzb, zzc, zzd... for file 0
            //                  zze, zzf, zzg... for file 1, etc.
            // Format: first 'z' is data_key prefix, second 'z' is user prefix
            let base_char = b'a' + (i * 4) as u8;
            sst_writer.put(&[b'z', b'z', base_char], b"v1")?;
            sst_writer.put(&[b'z', b'z', base_char + 1], b"v2")?;
            sst_writer.put(&[b'z', b'z', base_char + 1, 0], b"v3")?;
            sst_writer.put(&[b'z', b'z', base_char + 2], b"v4")?;

            let sst_info = sst_writer.finish()?;

            // Make up the SST meta for downloading.
            let mut meta = SstMeta::default();
            let uuid = Uuid::new_v4();
            meta.set_uuid(uuid.as_bytes().to_vec());
            meta.set_cf_name(CF_DEFAULT.to_owned());
            meta.set_length(sst_info.file_size());
            meta.set_region_id(4);
            meta.mut_region_epoch().set_conf_ver(5);
            meta.mut_region_epoch().set_version(6);
            meta.mut_range().set_start(start_key.to_vec());
            meta.mut_range().set_end(end_key.to_vec());
            meta.set_end_key_exclusive(end_key_exclusive);

            metas.push((file_name, meta));
        }

        let backend = external_storage::make_local_backend(ext_sst_dir.path());
        Ok((ext_sst_dir, backend, metas))
    }

    fn run_download_files_ext_test(
        file_metas: Vec<(String, SstMeta)>,
        backend: &StorageBackend,
        rewrite_rule: &RewriteRule,
        range: Option<(Vec<u8>, Vec<u8>)>,
    ) -> Result<(Vec<(Vec<u8>, Vec<u8>)>, Range)> {
        let importer_dir = tempfile::tempdir().unwrap();
        let cfg = Config::default();
        let importer =
            SstImporter::<TestEngine>::new(&cfg, &importer_dir, None, ApiVersion::V1, false)
                .unwrap();
        let db = create_sst_test_engine().unwrap();

        let mut basic_meta = file_metas[0].1.clone();

        // Apply range filter if provided
        if let Some((start, end)) = range {
            basic_meta.mut_range().set_start(start);
            basic_meta.mut_range().set_end(end);
        }

        let metas: HashMap<String, SstMeta> = file_metas
            .iter()
            .map(|(name, meta)| (name.clone(), meta.clone()))
            .collect();

        let runtime = tokio::runtime::Runtime::new().unwrap();
        let result = runtime.block_on(importer.download_files_ext_with_ssts(
            &basic_meta,
            &metas,
            backend,
            rewrite_rule,
            None,
            Limiter::new(f64::INFINITY),
            db,
            DownloadExt::default(),
        ));

        // Return error if download failed (for error test cases)
        let returned_range = result?.ok_or(Error::Engine(box_err!("No range returned")))?;

        // Verify file exists
        let sst_file_path = importer.dir.join_for_read(&basic_meta).unwrap().save;
        assert!(sst_file_path.is_file());

        // Read and return content
        let sst_reader = new_sst_reader(sst_file_path.to_str().unwrap(), None);
        sst_reader.verify_checksum().unwrap();
        let mut iter = sst_reader.iter(IterOptions::default()).unwrap();
        iter.seek_to_first().unwrap();
        Ok((collect(iter), returned_range))
    }
    #[test]
    fn test_download_files_ext_no_key_rewrite() {
        let (_ext_sst_dir, backend, file_metas) = create_multiple_external_sst_files(3).unwrap();

        let (collected, range) =
            run_download_files_ext_test(file_metas, &backend, &RewriteRule::default(), None)
                .unwrap();

        // Verify the range covers all keys (with timestamp encoding)
        // File 0: t123_r01 (ts=1), t123_r04 (ts=3), t123_r07 (ts=7)
        // File 2: t123_r21 (ts=1), t123_r24 (ts=3), t123_r27 (ts=7)
        let expected_start = Key::from_raw(b"t123_r01")
            .append_ts(TimeStamp::new(1))
            .into_encoded();
        let expected_end = Key::from_raw(b"t123_r27")
            .append_ts(TimeStamp::new(7))
            .into_encoded();
        assert_eq!(range.get_start(), &expected_start);
        assert_eq!(range.get_end(), &expected_end);

        // Verify SST content
        assert_eq!(collected.len(), 9); // 3 files * 3 keys each
        assert_eq!(collected[0].0, get_encoded_key(b"t123_r01", 1));
        assert_eq!(collected[1].0, get_encoded_key(b"t123_r04", 3));
        assert_eq!(collected[2].0, get_encoded_key(b"t123_r07", 7));
        assert_eq!(collected[3].0, get_encoded_key(b"t123_r11", 1));
        assert_eq!(collected[4].0, get_encoded_key(b"t123_r14", 3));
        assert_eq!(collected[5].0, get_encoded_key(b"t123_r17", 7));
        assert_eq!(collected[6].0, get_encoded_key(b"t123_r21", 1));
        assert_eq!(collected[7].0, get_encoded_key(b"t123_r24", 3));
        assert_eq!(collected[8].0, get_encoded_key(b"t123_r27", 7));
    }

    #[test]
    fn test_download_files_ext_reuses_existing_save_file() {
        let (_ext_sst_dir, backend, file_metas) = create_multiple_external_sst_files(3).unwrap();
        let basic_meta = file_metas[0].1.clone();
        let metas: HashMap<String, SstMeta> = file_metas
            .iter()
            .map(|(name, meta)| (name.clone(), meta.clone()))
            .collect();

        let importer_dir = tempfile::tempdir().unwrap();
        let cfg = Config::default();
        let importer =
            SstImporter::<TestEngine>::new(&cfg, &importer_dir, None, ApiVersion::V1, false)
                .unwrap();
        let runtime = tokio::runtime::Runtime::new().unwrap();

        let db = create_sst_test_engine().unwrap();
        let range = runtime
            .block_on(importer.download_files_ext_with_ssts(
                &basic_meta,
                &metas,
                &backend,
                &RewriteRule::default(),
                None,
                Limiter::new(f64::INFINITY),
                db,
                DownloadExt::default(),
            ))
            .unwrap()
            .unwrap();

        let (_empty_dir, empty_backend) = create_empty_local_backend();
        let db = create_sst_test_engine().unwrap();
        let reused_range = runtime
            .block_on(importer.download_files_ext_with_ssts(
                &basic_meta,
                &metas,
                &empty_backend,
                &RewriteRule::default(),
                None,
                Limiter::new(f64::INFINITY),
                db,
                DownloadExt::default(),
            ))
            .unwrap()
            .unwrap();

        assert_eq!(reused_range, range);
    }

    #[test]
    fn test_download_files_ext_no_key_rewrite_with_encrypted() {
        // Creates multiple sample SST files.
        let (_ext_sst_dir, backend, file_metas) = create_multiple_external_sst_files(2).unwrap();

        // Performs the batch download with encryption.
        let importer_dir = tempfile::tempdir().unwrap();
        let cfg = Config::default();
        let (temp_dir, key_manager) = new_key_manager_for_test();
        let importer = SstImporter::<TestEngine>::new(
            &cfg,
            &importer_dir,
            Some(key_manager.clone()),
            ApiVersion::V1,
            false,
        )
        .unwrap();

        // Create db with encryption env
        let db_path = temp_dir.path().join("db");
        let env = get_env(Some(key_manager.clone()), None /* io_rate_limiter */).unwrap();
        let db = new_test_engine_with_env(db_path.to_str().unwrap(), DATA_CFS, env.clone());

        // Prepare basic_meta and metas HashMap
        let basic_meta = file_metas[0].1.clone();
        let metas: HashMap<String, SstMeta> = file_metas
            .iter()
            .map(|(name, meta)| (name.clone(), meta.clone()))
            .collect();

        let runtime = tokio::runtime::Runtime::new().unwrap();
        let range = runtime
            .block_on(importer.download_files_ext_with_ssts(
                &basic_meta,
                &metas,
                &backend,
                &RewriteRule::default(),
                None,
                Limiter::new(f64::INFINITY),
                db,
                DownloadExt::default(),
            ))
            .unwrap()
            .unwrap();

        // Verify the range covers all keys (with timestamp encoding)
        // File 0: t123_r01 (ts=1), t123_r04 (ts=3), t123_r07 (ts=7)
        // File 1: t123_r11 (ts=1), t123_r14 (ts=3), t123_r17 (ts=7)
        let expected_start = Key::from_raw(b"t123_r01")
            .append_ts(TimeStamp::new(1))
            .into_encoded();
        let expected_end = Key::from_raw(b"t123_r17")
            .append_ts(TimeStamp::new(7))
            .into_encoded();
        assert_eq!(range.get_start(), &expected_start);
        assert_eq!(range.get_end(), &expected_end);

        // Verifies that the file is saved to the correct place and encrypted
        let sst_file_path = importer.dir.join_for_read(&basic_meta).unwrap().save;
        let sst_file_metadata = sst_file_path.metadata().unwrap();
        assert!(sst_file_metadata.is_file());

        // Verifies the file has proper encryption metadata
        check_file_exists(&sst_file_path, Some(key_manager.as_ref()));

        // Verifies the merged SST content is correct with key_manager
        let env = get_env(Some(key_manager.clone()), None).unwrap();
        let sst_reader = new_sst_reader(sst_file_path.to_str().unwrap(), Some(env));
        sst_reader.verify_checksum().unwrap();
        let mut iter = sst_reader.iter(IterOptions::default()).unwrap();
        iter.seek_to_first().unwrap();

        let collected = collect(iter);
        assert_eq!(collected.len(), 6); // 2 files * 3 keys each

        drop(temp_dir);
    }

    #[test]
    fn test_download_files_ext_with_key_rewrite() {
        let (_ext_sst_dir, backend, file_metas) = create_multiple_external_sst_files(2).unwrap();

        let (collected, range) = run_download_files_ext_test(
            file_metas,
            &backend,
            &new_rewrite_rule(b"t123", b"t567", 0),
            None,
        )
        .unwrap();

        // Verify the rewritten key range (with timestamp encoding)
        // Original: t123_r01 (ts=1), t123_r17 (ts=7)
        // Rewritten: t567_r01 (ts=1), t567_r17 (ts=7)
        let expected_start = Key::from_raw(b"t567_r01")
            .append_ts(TimeStamp::new(1))
            .into_encoded();
        let expected_end = Key::from_raw(b"t567_r17")
            .append_ts(TimeStamp::new(7))
            .into_encoded();
        assert_eq!(range.get_start(), &expected_start);
        assert_eq!(range.get_end(), &expected_end);

        // Verify SST content - all keys rewritten from t123 to t567
        assert_eq!(collected.len(), 6); // 2 files * 3 keys each
        assert_eq!(collected[0].0, get_encoded_key(b"t567_r01", 1));
        assert_eq!(collected[1].0, get_encoded_key(b"t567_r04", 3));
        assert_eq!(collected[2].0, get_encoded_key(b"t567_r07", 7));
        assert_eq!(collected[3].0, get_encoded_key(b"t567_r11", 1));
        assert_eq!(collected[4].0, get_encoded_key(b"t567_r14", 3));
        assert_eq!(collected[5].0, get_encoded_key(b"t567_r17", 7));
    }

    #[test]
    fn test_download_rejects_unsupported_cf_before_download() {
        let (_dir, backend) = create_empty_local_backend();
        let dir = tempfile::tempdir().unwrap();
        let importer =
            SstImporter::<TestEngine>::new(&Config::default(), &dir, None, ApiVersion::V1, false)
                .unwrap();
        let db = create_sst_test_engine().unwrap();
        let runtime = Runtime::new().unwrap();
        let rule = RewriteRule::default();
        let limiter = || Limiter::new(f64::INFINITY);
        let meta = |cf: &str| {
            let mut meta = SstMeta::default();
            meta.set_uuid(Uuid::new_v4().as_bytes().to_vec());
            meta.set_cf_name(cf.to_owned());
            meta
        };
        let write = meta(CF_WRITE);
        let invalid = |err| {
            assert!(
                matches!(&err, Error::Io(e) if e.kind() == ErrorKind::InvalidInput),
                "{err:?}"
            )
        };
        for cf in [
            "",
            engine_traits::CF_LOCK,
            engine_traits::CF_RAFT,
            "unknown",
        ] {
            let bad = meta(cf);
            invalid(
                importer
                    .download(
                        &bad,
                        &backend,
                        "missing",
                        &rule,
                        None,
                        limiter(),
                        db.clone(),
                    )
                    .unwrap_err(),
            );
            for (base, source) in [(&bad, &bad), (&write, &bad), (&bad, &write)] {
                let metas = HashMap::from([("missing".to_owned(), source.clone())]);
                invalid(
                    runtime
                        .block_on(importer.download_files_ext_with_ssts(
                            base,
                            &metas,
                            &backend,
                            &rule,
                            None,
                            limiter(),
                            db.clone(),
                            DownloadExt::default(),
                        ))
                        .unwrap_err(),
                );
                invalid(
                    runtime
                        .block_on(importer.download_files_ext_with_latest_mvcc(
                            base,
                            &metas,
                            &backend,
                            &rule,
                            None,
                            limiter(),
                            db.clone(),
                            DownloadExt::default().req_type(DownloadRequestType::Keyspace),
                        ))
                        .unwrap_err(),
                );
            }
        }
    }

    #[test]
    fn test_download_output_writer_open_error() {
        let (_source, backend, meta) = create_sample_external_sst_file().unwrap();
        let dir = tempfile::tempdir().unwrap();
        let importer =
            SstImporter::<TestEngine>::new(&Config::default(), &dir, None, ApiVersion::V1, false)
                .unwrap();
        let mut path = importer.dir.join_for_write(&meta).unwrap();
        // Exercise the writer directly. An existing destination would fail
        // during reuse, before the writer is opened.
        path.save = dir.path().join("missing").join("output.sst");
        let db = create_sst_test_engine().unwrap();
        let runtime = Runtime::new().unwrap();
        let result = runtime.block_on(importer.do_download_ext_after_lock_check(
            &path,
            &meta,
            CF_DEFAULT,
            &backend,
            "sample.sst",
            &new_rewrite_rule(b"t123", b"t456", 0),
            None,
            &Limiter::new(f64::INFINITY),
            db,
            DownloadExt::default(),
        ));
        assert!(matches!(result, Err(Error::EngineTraits(_))));
    }

    #[test]
    fn test_batch_download_output_writer_open_error() {
        let dir = tempfile::tempdir().unwrap();
        let importer =
            SstImporter::<TestEngine>::new(&Config::default(), &dir, None, ApiVersion::V1, false)
                .unwrap();
        let db = create_sst_test_engine().unwrap();
        let runtime = Runtime::new().unwrap();
        let rule = RewriteRule::default();
        // A missing parent makes RocksDB fail to open the default SST.
        let default_dst = dir.path().join("missing").join("default.sst");
        let result = runtime.block_on(importer.do_rewrite_keys(
            &default_dst,
            &rule,
            Bound::Unbounded,
            Bound::Unbounded,
            &mut BinaryIterator::new(vec![]),
            CF_DEFAULT,
            db.clone(),
            DownloadRequestType::Keyspace,
            Instant::now(),
        ));
        assert!(matches!(result, Err(Error::EngineTraits(_))));

        let write_dst = dir.path().join("write.sst");
        let result = runtime.block_on(importer.do_rewrite_keys_txn_write_default_merged(
            write_dst.clone(),
            default_dst,
            &rule,
            Bound::Unbounded,
            Bound::Unbounded,
            &mut BinaryIterator::for_write_cf(vec![]),
            &mut DefaultSeekIterator::new(vec![]),
            db,
            DownloadRequestType::Keyspace,
            Instant::now(),
        ));
        assert!(
            matches!(result, Err(Error::EngineTraits(e)) if e.to_string().contains("default.sst"))
        );
        assert!(!write_dst.exists());
    }

    #[test]
    fn test_download_files_ext_with_invalid_file() {
        // Create one valid and one invalid SST file
        let ext_sst_dir = tempfile::tempdir().unwrap();

        // Create a valid SST file
        let mut sst_writer =
            new_sst_writer(ext_sst_dir.path().join("sample_0.sst").to_str().unwrap());
        sst_writer.put(b"zt123_r01", b"abc").unwrap();
        let sst_info = sst_writer.finish().unwrap();

        let mut meta0 = SstMeta::default();
        meta0.set_uuid(Uuid::new_v4().as_bytes().to_vec());
        meta0.set_cf_name(CF_DEFAULT.to_owned());
        meta0.set_length(sst_info.file_size());
        meta0.set_region_id(4);
        meta0.mut_region_epoch().set_conf_ver(5);
        meta0.mut_region_epoch().set_version(6);

        // Create an invalid SST file (just write garbage)
        file_system::write(ext_sst_dir.path().join("sample_1.sst"), b"not an SST file").unwrap();

        let mut meta1 = SstMeta::default();
        meta1.set_uuid(Uuid::new_v4().as_bytes().to_vec());
        meta1.set_cf_name(CF_DEFAULT.to_owned());
        meta1.set_length(15); // length of "not an SST file"
        meta1.set_region_id(4);

        let backend = external_storage::make_local_backend(ext_sst_dir.path());

        let importer_dir = tempfile::tempdir().unwrap();
        let cfg = Config {
            memory_use_ratio: 0.0,
            ..Default::default()
        };
        let importer =
            SstImporter::<TestEngine>::new(&cfg, &importer_dir, None, ApiVersion::V1, false)
                .unwrap();
        let db = create_sst_test_engine().unwrap();

        let mut metas = HashMap::new();
        metas.insert("sample_0.sst".to_string(), meta0.clone());
        metas.insert("sample_1.sst".to_string(), meta1.clone());
        let output_path = importer.dir.join_for_write(&meta0).unwrap();
        let temp_paths = vec![
            importer
                .source_download_path_for_output(&meta0, &output_path.save)
                .unwrap()
                .temp,
            importer
                .source_download_path_for_output(&meta1, &output_path.save)
                .unwrap()
                .temp,
        ];

        let runtime = tokio::runtime::Runtime::new().unwrap();
        let result = runtime.block_on(importer.download_files_ext_with_ssts(
            &meta0,
            &metas,
            &backend,
            &RewriteRule::default(),
            None,
            Limiter::new(f64::INFINITY),
            db,
            DownloadExt::default(),
        ));

        let err = result.unwrap_err();
        assert!(
            matches!(err, Error::EngineTraits(TraitError::Engine(_))),
            "expected an invalid SST error, got {err:?}"
        );
        for path in temp_paths {
            assert!(
                !path.exists(),
                "temporary download file {:?} should be cleaned up",
                path
            );
        }
    }

    #[test]
    fn test_download_files_ext_cleanup_temp_files_on_error() {
        let (_ext_sst_dir, backend, file_metas) = create_multiple_external_sst_files(2).unwrap();

        let importer_dir = tempfile::tempdir().unwrap();
        let cfg = Config {
            memory_use_ratio: 0.0,
            ..Default::default()
        };
        let importer =
            SstImporter::<TestEngine>::new(&cfg, &importer_dir, None, ApiVersion::V1, false)
                .unwrap();
        let db = create_sst_test_engine().unwrap();

        let metas: HashMap<String, SstMeta> = file_metas
            .iter()
            .map(|(name, meta)| (name.clone(), meta.clone()))
            .collect();
        let output_path = importer.dir.join_for_write(&file_metas[0].1).unwrap();
        let temp_paths: Vec<_> = metas
            .values()
            .map(|meta| {
                importer
                    .source_download_path_for_output(meta, &output_path.save)
                    .unwrap()
                    .temp
            })
            .collect();

        // Only the first SST matches. Fail on the first key of the second SST
        // after both downloads, without injecting errors into concurrent tests.
        let rule = new_rewrite_rule(b"t123_r0", b"t567_r0", 0);
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let result = runtime.block_on(importer.download_files_ext_with_ssts(
            &file_metas[0].1,
            &metas,
            &backend,
            &rule,
            None,
            Limiter::new(f64::INFINITY),
            db,
            DownloadExt::default(),
        ));

        let err = result.unwrap_err();
        assert!(
            matches!(&err, Error::WrongKeyPrefix { key, .. }
                if key.as_slice() == keys::origin_key(&get_encoded_key(b"t123_r11", 1))),
            "expected a prefix mismatch in the second SST, got {err:?}"
        );

        for path in temp_paths {
            assert!(
                !path.exists(),
                "temporary download file {:?} should be cleaned up",
                path
            );
        }
    }

    #[test]
    fn test_download_files_ext_empty_metas() {
        let importer_dir = tempfile::tempdir().unwrap();
        let cfg = Config::default();
        let importer =
            SstImporter::<TestEngine>::new(&cfg, &importer_dir, None, ApiVersion::V1, false)
                .unwrap();
        let db = create_sst_test_engine().unwrap();

        // Create a valid basic_meta with proper uuid
        let mut basic_meta = SstMeta::default();
        basic_meta.set_uuid(Uuid::new_v4().as_bytes().to_vec());
        basic_meta.set_cf_name(CF_DEFAULT.to_owned());
        basic_meta.set_region_id(1);

        let metas = HashMap::new(); // Empty HashMap
        let backend = StorageBackend::default();

        let runtime = tokio::runtime::Runtime::new().unwrap();
        let range = runtime
            .block_on(importer.download_files_ext_with_ssts(
                &basic_meta,
                &metas,
                &backend,
                &RewriteRule::default(),
                None,
                Limiter::new(f64::INFINITY),
                db,
                DownloadExt::default(),
            ))
            .unwrap();

        // With empty metas, should return None or handle gracefully
        assert!(range.is_none());
    }

    #[test]
    fn test_download_files_ext_partial_range_with_key_rewrite() {
        let (_ext_sst_dir, backend, file_metas) = create_multiple_external_sst_files(2).unwrap();

        // Rewrite key prefix from t123 to t567
        let rewrite_rule = new_rewrite_rule(b"t123", b"t567", 0);

        // Set a partial range using the NEW prefix (after rewrite): t567_r04 to
        // t567_r14 The range should use the rewritten key prefix, not the
        // original prefix Using long keys (8 bytes) to ensure proper encoding
        // behavior in batch8.5
        let range_start = Key::from_raw(b"t567_r04").into_encoded();
        let range_end = Key::from_raw(b"t567_r14")
            .append_ts(TimeStamp::zero())
            .into_encoded();

        let (collected, range) = run_download_files_ext_test(
            file_metas,
            &backend,
            &rewrite_rule,
            Some((range_start.clone(), range_end.clone())),
        )
        .unwrap();

        // Verify returned range (after rewrite)
        // Original range: t123_r04 to t123_r14 (includes r04, r07, r11, r14)
        // After rewrite: t567_r04 to t567_r14
        let expected_start = Key::from_raw(b"t567_r04")
            .append_ts(TimeStamp::new(3))
            .into_encoded();
        let expected_end = Key::from_raw(b"t567_r14")
            .append_ts(TimeStamp::new(3))
            .into_encoded();

        assert_eq!(range.get_start(), &expected_start);
        assert_eq!(range.get_end(), &expected_end);

        // Verify SST content - should only include keys within range, all rewritten
        assert_eq!(collected.len(), 4);
        assert_eq!(collected[0].0, get_encoded_key(b"t567_r04", 3)); // t123_r04 -> t567_r04
        assert_eq!(collected[0].1, b"xyz");
        assert_eq!(collected[1].0, get_encoded_key(b"t567_r07", 7)); // t123_r07 -> t567_r07
        assert_eq!(collected[1].1, b"pqrst");
        assert_eq!(collected[2].0, get_encoded_key(b"t567_r11", 1)); // t123_r11 -> t567_r11
        assert_eq!(collected[2].1, b"abc");
        assert_eq!(collected[3].0, get_encoded_key(b"t567_r14", 3)); // t123_r14 -> t567_r14
        assert_eq!(collected[3].1, b"xyz");
    }

    #[test]
    fn test_download_files_ext_wrong_key_prefix() {
        // Test error handling when using an incorrect key prefix for rewriting
        // The SST files contain keys with prefix "t123", but we try to rewrite with
        // prefix "xxx"
        let (_ext_sst_dir, backend, file_metas) = create_multiple_external_sst_files(2).unwrap();

        // Try to rewrite keys with wrong prefix "xxx" -> "yyy"
        // This should fail because the actual keys have prefix "t123"
        let result = run_download_files_ext_test(
            file_metas,
            &backend,
            &new_rewrite_rule(b"xxx", b"yyy", 0),
            None,
        );

        // Verify we get the expected WrongKeyPrefix error
        match result {
            Err(Error::WrongKeyPrefix { key, prefix, .. }) => {
                // The first key in the SST is t123_r01 with timestamp 1
                // The key returned is the MVCC encoded key (without 'z' prefix)
                let expected_key = Key::from_raw(b"t123_r01")
                    .append_ts(TimeStamp::new(1))
                    .into_encoded();
                assert_eq!(key.as_slice(), &expected_key);
                assert_eq!(prefix, b"xxx");
            }
            _ => panic!("Expected WrongKeyPrefix error, got: {:?}", result),
        }
    }

    #[test]
    fn test_download_files_ext_rawkv_sst() {
        test_download_files_ext_rawkv_sst_impl(ApiVersion::V1);
        test_download_files_ext_rawkv_sst_impl(ApiVersion::V1ttl);
        test_download_files_ext_rawkv_sst_impl(ApiVersion::V2);
    }

    fn test_download_files_ext_rawkv_sst_impl(api_version: ApiVersion) {
        // Create RawKV SST files with range [z, {]
        // Keys are: za, zb, zb\x00, zc, ze, zf, zf\x00, zg
        // Range needs to cover 'z' prefix
        let (_ext_sst_dir, backend, file_metas) =
            create_multiple_external_rawkv_sst_files(2, b"z", b"{", false).unwrap();

        let importer_dir = tempfile::tempdir().unwrap();
        let cfg = Config::default();
        let importer =
            SstImporter::<TestEngine>::new(&cfg, &importer_dir, None, api_version, false).unwrap();
        let db = create_sst_test_engine().unwrap();

        // Prepare basic_meta and metas HashMap
        let basic_meta = file_metas[0].1.clone();
        let metas: HashMap<String, SstMeta> = file_metas
            .iter()
            .map(|(name, meta)| (name.clone(), meta.clone()))
            .collect();

        let runtime = tokio::runtime::Runtime::new().unwrap();
        let range = runtime
            .block_on(importer.download_files_ext_with_ssts(
                &basic_meta,
                &metas,
                &backend,
                &RewriteRule::default(),
                None,
                Limiter::new(f64::INFINITY),
                db,
                DownloadExt::default(),
            ))
            .unwrap()
            .unwrap();

        // Verify range covers all keys
        // File 0: za, zb, zb\x00, zc (base_char='a')
        // File 1: ze, zf, zf\x00, zg (base_char='e')
        // Range should be [za, zg]
        assert_eq!(range.get_start(), b"za");
        assert_eq!(range.get_end(), b"zg");

        // Verify file exists
        let sst_file_path = importer.dir.join_for_read(&basic_meta).unwrap().save;
        assert!(sst_file_path.is_file());

        // Verify SST content
        let sst_reader = new_sst_reader(sst_file_path.to_str().unwrap(), None);
        sst_reader.verify_checksum().unwrap();
        let mut iter = sst_reader.iter(IterOptions::default()).unwrap();
        iter.seek_to_first().unwrap();

        let collected = collect(iter);
        // Expect 8 keys from 2 files (4 keys each)
        // Keys include data_key prefix 'z' + user key 'z' + suffix
        assert_eq!(collected.len(), 8);
        // File 0 keys: zza, zzb, zzb\x00, zzc
        assert_eq!(collected[0].0, b"zza");
        assert_eq!(collected[0].1, b"v1");
        assert_eq!(collected[1].0, b"zzb");
        assert_eq!(collected[1].1, b"v2");
        assert_eq!(collected[2].0, b"zzb\x00");
        assert_eq!(collected[2].1, b"v3");
        assert_eq!(collected[3].0, b"zzc");
        assert_eq!(collected[3].1, b"v4");
        // File 1 keys: zze, zzf, zzf\x00, zzg
        assert_eq!(collected[4].0, b"zze");
        assert_eq!(collected[4].1, b"v1");
        assert_eq!(collected[5].0, b"zzf");
        assert_eq!(collected[5].1, b"v2");
        assert_eq!(collected[6].0, b"zzf\x00");
        assert_eq!(collected[6].1, b"v3");
        assert_eq!(collected[7].0, b"zzg");
        assert_eq!(collected[7].1, b"v4");
    }

    #[test]
    fn test_download_files_ext_rawkv_sst_partial() {
        test_download_files_ext_rawkv_sst_partial_impl(ApiVersion::V1);
        test_download_files_ext_rawkv_sst_partial_impl(ApiVersion::V1ttl);
        test_download_files_ext_rawkv_sst_partial_impl(ApiVersion::V2);
    }

    fn test_download_files_ext_rawkv_sst_partial_impl(api_version: ApiVersion) {
        // Create RawKV SST files with range [z, {]
        // File 0: za, zb, zb\x00, zc
        // File 1: ze, zf, zf\x00, zg
        let (_ext_sst_dir, backend, file_metas) =
            create_multiple_external_rawkv_sst_files(2, b"z", b"{", false).unwrap();

        let importer_dir = tempfile::tempdir().unwrap();
        let cfg = Config::default();
        let importer =
            SstImporter::<TestEngine>::new(&cfg, &importer_dir, None, api_version, false).unwrap();
        let db = create_sst_test_engine().unwrap();

        // Modify basic_meta to specify partial range [yb, yf)
        // Range keys must use the NEW prefix (after rewrite)
        let mut basic_meta = file_metas[0].1.clone();
        basic_meta.mut_range().set_start(b"yb".to_vec());
        basic_meta.mut_range().set_end(b"yf".to_vec());
        basic_meta.set_end_key_exclusive(true); // [yb, yf) - exclusive end

        let metas: HashMap<String, SstMeta> = file_metas
            .iter()
            .map(|(name, meta)| (name.clone(), meta.clone()))
            .collect();

        // Test partial range [b, f) with rewrite - should include: zb, zb\x00, zc, ze
        let mut rewrite_rule = RewriteRule::default();
        rewrite_rule.set_old_key_prefix(b"z".to_vec());
        rewrite_rule.set_new_key_prefix(b"y".to_vec());

        let runtime = tokio::runtime::Runtime::new().unwrap();
        let range = runtime
            .block_on(importer.download_files_ext_with_ssts(
                &basic_meta,
                &metas,
                &backend,
                &rewrite_rule,
                None,
                Limiter::new(f64::INFINITY),
                db,
                DownloadExt::default(),
            ))
            .unwrap()
            .unwrap();

        // Verify range covers the actual data range after rewrite
        // Data: yb, yb\x00, yc, ye (last key is ye, not yf)
        assert_eq!(range.get_start(), b"yb");
        assert_eq!(range.get_end(), b"ye");

        // Verify file exists
        let sst_file_path = importer.dir.join_for_read(&basic_meta).unwrap().save;
        assert!(sst_file_path.is_file());

        // Verify SST content - should only contain keys in range [b, f): zb, zb\x00,
        // zc, ze
        let sst_reader = new_sst_reader(sst_file_path.to_str().unwrap(), None);
        sst_reader.verify_checksum().unwrap();
        let mut iter = sst_reader.iter(IterOptions::default()).unwrap();
        iter.seek_to_first().unwrap();

        let collected = collect(iter);
        // Expected: 4 keys (zzb, zzb\x00, zzc, zze) after rewrite to 'y' prefix
        // The keys include data_key prefix 'z' + user key with new prefix 'y'
        assert_eq!(collected.len(), 4);
        assert_eq!(collected[0].0, b"zyb");
        assert_eq!(collected[0].1, b"v2");
        assert_eq!(collected[1].0, b"zyb\x00");
        assert_eq!(collected[1].1, b"v3");
        assert_eq!(collected[2].0, b"zyc");
        assert_eq!(collected[2].1, b"v4");
        assert_eq!(collected[3].0, b"zye");
        assert_eq!(collected[3].1, b"v1");
    }

    // Helper function to create multiple external SST files with overlapping keys
    // for testing BinaryIterator's deduplication functionality.
    // Each file can have custom keys specified by the keys_per_file parameter.
    fn create_external_sst_files_with_overlap(
        keys_per_file: Vec<Vec<(&[u8], u64)>>, // Vec of (key, timestamp) for each file
    ) -> Result<(TempDir, StorageBackend, Vec<(String, SstMeta)>)> {
        let ext_sst_dir = tempfile::tempdir()?;
        let mut metas = Vec::new();

        for (i, keys) in keys_per_file.iter().enumerate() {
            let file_name = format!("sample_{}.sst", i);
            let mut sst_writer =
                new_sst_writer(ext_sst_dir.path().join(&file_name).to_str().unwrap());

            for (key, ts) in keys {
                sst_writer.put(&get_encoded_key(key, *ts), b"value")?;
            }

            let sst_info = sst_writer.finish()?;

            let mut meta = SstMeta::default();
            let uuid = Uuid::new_v4();
            meta.set_uuid(uuid.as_bytes().to_vec());
            meta.set_cf_name(CF_DEFAULT.to_owned());
            meta.set_length(sst_info.file_size());
            meta.set_region_id(4);
            meta.mut_region_epoch().set_conf_ver(5);
            meta.mut_region_epoch().set_version(6);

            metas.push((file_name, meta));
        }

        let backend = external_storage::make_local_backend(ext_sst_dir.path());
        Ok((ext_sst_dir, backend, metas))
    }

    // Helper function to create multiple RawKV SST files with overlapping keys
    // for testing BinaryIterator's deduplication in RawKV mode.
    fn create_rawkv_sst_files_with_overlap(
        keys_per_file: Vec<Vec<&[u8]>>, // Vec of raw keys for each file
    ) -> Result<(TempDir, StorageBackend, Vec<(String, SstMeta)>)> {
        let ext_sst_dir = tempfile::tempdir()?;
        let mut metas = Vec::new();

        for (i, keys) in keys_per_file.iter().enumerate() {
            let file_name = format!("sample_rawkv_{}.sst", i);
            let mut sst_writer =
                new_sst_writer(ext_sst_dir.path().join(&file_name).to_str().unwrap());

            for key in keys {
                // RawKV format: data_key prefix 'z' + user key
                let mut full_key = vec![b'z'];
                full_key.extend_from_slice(key);
                sst_writer.put(&full_key, b"value")?;
            }

            let sst_info = sst_writer.finish()?;

            let mut meta = SstMeta::default();
            let uuid = Uuid::new_v4();
            meta.set_uuid(uuid.as_bytes().to_vec());
            meta.set_cf_name(CF_DEFAULT.to_owned());
            meta.set_length(sst_info.file_size());
            meta.set_region_id(4);
            meta.mut_region_epoch().set_conf_ver(5);
            meta.mut_region_epoch().set_version(6);

            metas.push((file_name, meta));
        }

        let backend = external_storage::make_local_backend(ext_sst_dir.path());
        Ok((ext_sst_dir, backend, metas))
    }

    #[test]
    fn test_download_files_ext_deduplication() {
        // Test BinaryIterator's automatic deduplication when multiple SST files
        // contain the same keys (MVCC format with timestamps).
        //
        // This tests the core deduplication logic in BinaryIterator::next()
        // (sst_merge_iter.rs:155-162) which skips duplicate keys from different files.

        // Create 3 SST files with overlapping keys
        let (_ext_sst_dir, backend, file_metas) = create_external_sst_files_with_overlap(vec![
            // File 0: t123_r01@ts1, t123_r04@ts3, t123_r07@ts7
            vec![(b"t123_r01", 1), (b"t123_r04", 3), (b"t123_r07", 7)],
            // File 1: t123_r04@ts3 (duplicate), t123_r10@ts1, t123_r13@ts3
            vec![(b"t123_r04", 3), (b"t123_r10", 1), (b"t123_r13", 3)],
            // File 2: t123_r01@ts1 (duplicate), t123_r07@ts7 (duplicate), t123_r16@ts1
            vec![(b"t123_r01", 1), (b"t123_r07", 7), (b"t123_r16", 1)],
        ])
        .unwrap();

        let (collected, range) =
            run_download_files_ext_test(file_metas, &backend, &RewriteRule::default(), None)
                .unwrap();

        // Verify range covers all unique keys
        let expected_start = Key::from_raw(b"t123_r01")
            .append_ts(TimeStamp::new(1))
            .into_encoded();
        let expected_end = Key::from_raw(b"t123_r16")
            .append_ts(TimeStamp::new(1))
            .into_encoded();
        assert_eq!(range.get_start(), &expected_start);
        assert_eq!(range.get_end(), &expected_end);

        // Verify deduplication: should have exactly 6 unique keys
        // (r01, r04, r07, r10, r13, r16)
        assert_eq!(collected.len(), 6);
        assert_eq!(collected[0].0, get_encoded_key(b"t123_r01", 1));
        assert_eq!(collected[1].0, get_encoded_key(b"t123_r04", 3));
        assert_eq!(collected[2].0, get_encoded_key(b"t123_r07", 7));
        assert_eq!(collected[3].0, get_encoded_key(b"t123_r10", 1));
        assert_eq!(collected[4].0, get_encoded_key(b"t123_r13", 3));
        assert_eq!(collected[5].0, get_encoded_key(b"t123_r16", 1));
    }

    #[test]
    fn test_batch_download_iterator_bounds_before_skipping_locks_and_empty_values() {
        let first = get_encoded_key(b"a", 10);
        let lock = get_encoded_key(b"b", 10);
        let last = get_encoded_key(b"c", 10);
        let lock_value = get_write_value(WriteType::Lock, 5, None);
        let (dir, ..) = create_external_sst_file_with_write_fn(|writer| {
            writer.put(&first, &get_write_value(WriteType::Put, 5, Some(vec![1])))?;
            writer.put(&lock, &lock_value)?;
            writer.put(&last, b"")?;
            Ok(())
        })
        .unwrap();
        let reader = new_sst_reader(dir.path().join("sample.sst").to_str().unwrap(), None);
        let region_end = Key::from_raw(b"b").into_encoded();
        let exact_end = keys::origin_key(&lock).to_vec();
        for (end, expected) in [
            (Bound::Excluded(region_end), 1),
            (Bound::Excluded(exact_end.clone()), 1),
            (Bound::Included(exact_end), 2),
            (Bound::Unbounded, 3),
        ] {
            // Count raw entries before BinaryIterator skips locks and empty values.
            let mut iter = reader.iter(batch_download_iter_options(&end)).unwrap();
            assert!(iter.seek_to_first().unwrap());
            assert_eq!(collect(iter).len(), expected, "{end:?}");
        }
    }

    #[test]
    fn test_batch_download_write_cf_conflicts() {
        use txn_types::{LastChange, Write};

        let plain = Write::new_rollback(100.into(), false).as_ref().to_bytes();
        let protected = Write::new_rollback(100.into(), true).as_ref().to_bytes();
        let lock = Write::new(WriteType::Lock, 42.into(), None);
        let [existing, missing] = [LastChange::make_exist(10.into(), 1), LastChange::NotExist]
            .map(|hint| lock.clone().set_last_change(hint).as_ref().to_bytes());
        let original_lock = lock.as_ref().to_bytes();
        let marked_lock = lock.set_overlapped_rollback(true, None).as_ref().to_bytes();
        let delete = Write::new(WriteType::Delete, 42.into(), None);
        let original_delete = delete.as_ref().to_bytes();
        let fenced_delete = delete
            .set_overlapped_rollback(true, Some(120.into()))
            .as_ref()
            .to_bytes();
        let put = Write::new(WriteType::Put, 42.into(), Some(b"value".to_vec()))
            .set_overlapped_rollback(true, None)
            .as_ref()
            .to_bytes();
        // None means both copies are skipped.
        let pairs: &[(&[u8], &[u8], Option<&[u8]>)] = &[
            (&protected, &marked_lock, Some(&protected)),
            (&existing, &missing, None),
            (&protected, &put, Some(&put)),
            (&marked_lock, &put, Some(&put)),
            (&marked_lock, &original_delete, Some(&original_delete)),
            (&original_lock, &marked_lock, None),
            (&original_delete, &fenced_delete, Some(&original_delete)),
            (&plain, &protected, Some(&plain)),
        ];
        let old_key = get_encoded_key(b"z", 10);
        let old_put = get_write_value(WriteType::Put, 5, Some(b"old".to_vec()));
        let src = tempfile::tempdir().unwrap();
        let mut metas = Vec::new();
        for file in 0..2 {
            let name = format!("{file}.sst");
            let mut writer = new_sst_writer(src.path().join(&name).to_str().unwrap());
            for (i, &(left, right, _)) in pairs.iter().enumerate() {
                for side in 0..2 {
                    let key = get_encoded_key(&[(2 * i + side) as u8], 100);
                    writer
                        .put(&key, if side == file { left } else { right })
                        .unwrap();
                }
            }
            if file == 0 {
                // A standalone Lock with a stale hint must not hide the previous Put.
                writer.put(&get_encoded_key(b"z", 100), &missing).unwrap();
                writer.put(&old_key, &old_put).unwrap();
            }
            let mut meta = SstMeta::default();
            meta.set_uuid(Uuid::new_v4().as_bytes().to_vec());
            meta.set_cf_name(CF_WRITE.to_owned());
            meta.set_length(writer.finish().unwrap().file_size());
            metas.push((name, meta));
        }
        let backend = external_storage::make_local_backend(src.path());
        let download = |metas| {
            run_download_files_ext_test(metas, &backend, &RewriteRule::default(), None).unwrap()
        };
        let first = download(metas.clone());
        metas.reverse();
        assert_eq!(first, download(metas));
        let (rows, _) = first;
        let mut rows = rows.into_iter();
        for (i, &(_, _, expected)) in pairs.iter().enumerate() {
            if let Some(expected) = expected {
                for side in 0..2 {
                    let key = get_encoded_key(&[(2 * i + side) as u8], 100);
                    assert_eq!(rows.next(), Some((key, expected.to_vec())));
                }
            }
        }
        assert_eq!(rows.next(), Some((old_key, old_put)));
        assert_eq!(rows.next(), None);
    }

    #[test]
    fn test_download_files_ext_keeps_put_with_empty_write_duplicate() {
        use engine_traits::CF_WRITE;

        let ext_sst_dir = tempfile::tempdir().unwrap();
        let files = vec![
            (
                "sample_0.sst",
                vec![
                    (
                        get_encoded_key(b"t123_r01", 1),
                        get_write_value(WriteType::Put, 1, Some(b"v1".to_vec())),
                    ),
                    (
                        get_encoded_key(b"t123_r02", 1),
                        get_write_value(WriteType::Put, 1, Some(b"v2".to_vec())),
                    ),
                    (
                        get_encoded_key(b"t123_r04", 1),
                        get_write_value(WriteType::Put, 1, Some(b"v4".to_vec())),
                    ),
                ],
            ),
            (
                "sample_1.sst",
                vec![
                    (get_encoded_key(b"t123_r02", 1), Vec::new()),
                    (
                        get_encoded_key(b"t123_r03", 1),
                        get_write_value(WriteType::Put, 1, Some(b"v3".to_vec())),
                    ),
                ],
            ),
        ];

        let mut file_metas = Vec::new();
        for (file_name, entries) in files {
            let mut sst_writer =
                new_sst_writer(ext_sst_dir.path().join(file_name).to_str().unwrap());
            for (key, value) in entries {
                sst_writer.put(&key, &value).unwrap();
            }
            let sst_info = sst_writer.finish().unwrap();

            let mut meta = SstMeta::default();
            meta.set_uuid(Uuid::new_v4().as_bytes().to_vec());
            meta.set_cf_name(CF_WRITE.to_owned());
            meta.set_length(sst_info.file_size());
            meta.set_region_id(4);
            meta.mut_region_epoch().set_conf_ver(5);
            meta.mut_region_epoch().set_version(6);

            file_metas.push((file_name.to_owned(), meta));
        }

        let backend = external_storage::make_local_backend(ext_sst_dir.path());
        let (collected, range) =
            run_download_files_ext_test(file_metas, &backend, &RewriteRule::default(), None)
                .unwrap();

        let expected_start = Key::from_raw(b"t123_r01")
            .append_ts(TimeStamp::new(1))
            .into_encoded();
        let expected_end = Key::from_raw(b"t123_r04")
            .append_ts(TimeStamp::new(1))
            .into_encoded();
        assert_eq!(range.get_start(), &expected_start);
        assert_eq!(range.get_end(), &expected_end);
        assert_eq!(collected.len(), 4);
        assert_eq!(collected[0].0, get_encoded_key(b"t123_r01", 1));
        assert_eq!(
            collected[1],
            (
                get_encoded_key(b"t123_r02", 1),
                get_write_value(WriteType::Put, 1, Some(b"v2".to_vec())),
            )
        );
        assert_eq!(collected[2].0, get_encoded_key(b"t123_r03", 1));
        assert_eq!(collected[3].0, get_encoded_key(b"t123_r04", 1));
    }

    #[test]
    fn test_download_files_ext_deduplication_rawkv() {
        // Test BinaryIterator's deduplication in RawKV mode.
        // RawKV keys don't have timestamps, so deduplication is purely based on key
        // bytes.

        // Create 3 RawKV SST files with overlapping keys
        let (_ext_sst_dir, backend, file_metas) = create_rawkv_sst_files_with_overlap(vec![
            // File 0: zza, zzb, zzc, zzd
            vec![b"zza", b"zzb", b"zzc", b"zzd"],
            // File 1: zzb (duplicate), zzc (duplicate), zze, zzf
            vec![b"zzb", b"zzc", b"zze", b"zzf"],
            // File 2: zza (duplicate), zzd (duplicate), zzg
            vec![b"zza", b"zzd", b"zzg"],
        ])
        .unwrap();

        let (collected, range) =
            run_download_files_ext_test(file_metas, &backend, &RewriteRule::default(), None)
                .unwrap();

        // Verify range covers all unique keys
        assert_eq!(range.get_start(), b"zza");
        assert_eq!(range.get_end(), b"zzg");

        // Verify deduplication: should have exactly 7 unique keys
        // (zza, zzb, zzc, zzd, zze, zzf, zzg)
        assert_eq!(collected.len(), 7);
        assert_eq!(collected[0].0, b"zzza"); // data_key('z') + user_key("zza")
        assert_eq!(collected[1].0, b"zzzb");
        assert_eq!(collected[2].0, b"zzzc");
        assert_eq!(collected[3].0, b"zzzd");
        assert_eq!(collected[4].0, b"zzze");
        assert_eq!(collected[5].0, b"zzzf");
        assert_eq!(collected[6].0, b"zzzg");
    }

    #[test]
    fn test_download_files_ext_merge_order() {
        // Test that BinaryIterator correctly merges multiple SST files in sorted order.
        // This validates the heap-based merge algorithm (sift_up/sift_down operations).
        //
        // Keys are interleaved across files to thoroughly test the heap operations:
        // - File 0 has keys at positions 2, 8, 14 (r02, r08, r14)
        // - File 1 has keys at positions 1, 7, 13 (r01, r07, r13)
        // - File 2 has keys at positions 4, 10, 16 (r04, r10, r16)

        let (_ext_sst_dir, backend, file_metas) = create_external_sst_files_with_overlap(vec![
            // File 0: interleaved keys
            vec![(b"t123_r02", 1), (b"t123_r08", 1), (b"t123_r14", 1)],
            // File 1: interleaved keys
            vec![(b"t123_r01", 1), (b"t123_r07", 1), (b"t123_r13", 1)],
            // File 2: interleaved keys
            vec![(b"t123_r04", 1), (b"t123_r10", 1), (b"t123_r16", 1)],
        ])
        .unwrap();

        let (collected, range) =
            run_download_files_ext_test(file_metas, &backend, &RewriteRule::default(), None)
                .unwrap();

        // Verify range covers all keys
        let expected_start = Key::from_raw(b"t123_r01")
            .append_ts(TimeStamp::new(1))
            .into_encoded();
        let expected_end = Key::from_raw(b"t123_r16")
            .append_ts(TimeStamp::new(1))
            .into_encoded();
        assert_eq!(range.get_start(), &expected_start);
        assert_eq!(range.get_end(), &expected_end);

        // Verify strict ordering: all 9 keys should be in sorted order
        assert_eq!(collected.len(), 9);
        assert_eq!(collected[0].0, get_encoded_key(b"t123_r01", 1));
        assert_eq!(collected[1].0, get_encoded_key(b"t123_r02", 1));
        assert_eq!(collected[2].0, get_encoded_key(b"t123_r04", 1));
        assert_eq!(collected[3].0, get_encoded_key(b"t123_r07", 1));
        assert_eq!(collected[4].0, get_encoded_key(b"t123_r08", 1));
        assert_eq!(collected[5].0, get_encoded_key(b"t123_r10", 1));
        assert_eq!(collected[6].0, get_encoded_key(b"t123_r13", 1));
        assert_eq!(collected[7].0, get_encoded_key(b"t123_r14", 1));
        assert_eq!(collected[8].0, get_encoded_key(b"t123_r16", 1));

        // Additional check: ensure each key is strictly less than the next
        for i in 0..collected.len() - 1 {
            assert!(collected[i].0 < collected[i + 1].0);
        }
    }

    #[test]
    fn test_batch_download_duplicate_default_values() {
        const VALUE_LEN: usize = txn_types::SHORT_VALUE_MAX_LEN + 1;
        let src = tempfile::tempdir().unwrap();
        let write_sst = |name: &str, cf: &str, ts, value: &[u8]| {
            let mut writer = new_sst_writer(src.path().join(name).to_str().unwrap());
            writer.put(&get_encoded_key(b"k", ts), value).unwrap();
            let mut meta = SstMeta::default();
            meta.set_uuid(Uuid::new_v4().as_bytes().to_vec());
            meta.set_cf_name(cf.to_owned());
            meta.set_length(writer.finish().unwrap().file_size());
            (name.to_owned(), meta)
        };
        let write = write_sst(
            "write.sst",
            CF_WRITE,
            40,
            &get_write_value(WriteType::Put, 30, None),
        );
        let first = write_sst("a.sst", CF_DEFAULT, 30, &[1; VALUE_LEN]);
        let empty = write_sst("b.sst", CF_DEFAULT, 30, &[]);
        let second = write_sst("c.sst", CF_DEFAULT, 30, &[2; VALUE_LEN]);
        let backend = external_storage::make_local_backend(src.path());
        let runtime = tokio::runtime::Runtime::new().unwrap();

        let mixed = [([&first, &empty], 1), ([&empty, &second], 2)];
        for (defaults, expected) in mixed {
            let metas = defaults.into_iter().cloned().collect();
            let (rows, _) =
                run_download_files_ext_test(metas, &backend, &RewriteRule::default(), None)
                    .unwrap();
            assert_eq!(
                rows,
                vec![(get_encoded_key(b"k", 30), vec![expected; VALUE_LEN])]
            );
        }

        for (defaults, expected) in mixed
            .into_iter()
            .chain([([&first, &second], 1), ([&second, &first], 1)])
        {
            let metas = defaults.into_iter().chain([&write]).cloned().collect();
            let dir = tempfile::tempdir().unwrap();
            let importer = SstImporter::<TestEngine>::new(
                &Config::default(),
                &dir,
                None,
                ApiVersion::V1,
                false,
            )
            .unwrap();
            let result = runtime
                .block_on(importer.download_files_ext_with_latest_mvcc(
                    &write.1,
                    &metas,
                    &backend,
                    &RewriteRule::default(),
                    None,
                    Limiter::new(f64::INFINITY),
                    create_sst_test_engine().unwrap(),
                    DownloadExt::default().req_type(DownloadRequestType::Keyspace),
                ))
                .unwrap()
                .unwrap();
            let default = result
                .ssts
                .iter()
                .find(|meta| meta.get_cf_name() == CF_DEFAULT)
                .unwrap();
            let path = importer.dir.join_for_read(default).unwrap().save;
            let reader = new_sst_reader(path.to_str().unwrap(), None);
            let mut iter = reader.iter(IterOptions::default()).unwrap();
            assert!(iter.seek_to_first().unwrap());
            assert_eq!(
                collect(iter),
                vec![(get_encoded_key(b"k", 30), vec![expected; VALUE_LEN])]
            );
        }
    }

    #[test]
    fn test_download_files_ext_write_default_merged() {
        use engine_traits::CF_WRITE;

        let ext_sst_dir = tempfile::tempdir().unwrap();
        let uuid = Uuid::new_v4();

        let mut base_meta = SstMeta::default();
        base_meta.set_uuid(uuid.as_bytes().to_vec());
        base_meta.set_region_id(4);
        base_meta.mut_region_epoch().set_conf_ver(5);
        base_meta.mut_region_epoch().set_version(6);

        let write_path = ext_sst_dir.path().join("w.sst");
        let mut ww = new_sst_writer(write_path.to_str().unwrap());
        ww.put(
            &get_encoded_key(b"tmerge_a", 110),
            &get_write_value(WriteType::Lock, 108, None),
        )
        .unwrap();
        ww.put(
            &get_encoded_key(b"tmerge_a", 105),
            &get_write_value(WriteType::Rollback, 50, None),
        )
        .unwrap();
        let committed = txn_types::Write::new(WriteType::Put, 50.into(), None)
            .set_overlapped_rollback(true, Some(120.into()))
            .as_ref()
            .to_bytes();
        ww.put(&get_encoded_key(b"tmerge_a", 100), &committed)
            .unwrap();
        ww.put(
            &get_encoded_key(b"tmerge_b", 10),
            &get_write_value(WriteType::Put, 3, None),
        )
        .unwrap();
        let w_info = ww.finish().unwrap();

        let mut write_meta = base_meta.clone();
        write_meta.set_cf_name(CF_WRITE.to_owned());
        write_meta.set_length(w_info.file_size());

        let def_path = ext_sst_dir.path().join("d.sst");
        let mut dw = new_sst_writer(def_path.to_str().unwrap());
        dw.put(&get_encoded_key(b"tmerge_a", 50), b"va").unwrap();
        dw.put(&get_encoded_key(b"tmerge_b", 3), b"vb").unwrap();
        let d_info = dw.finish().unwrap();

        let mut def_meta = base_meta.clone();
        def_meta.set_cf_name(CF_DEFAULT.to_owned());
        def_meta.set_length(d_info.file_size());

        let mut metas = HashMap::new();
        metas.insert("w.sst".to_owned(), write_meta.clone());
        metas.insert("d.sst".to_owned(), def_meta);

        let backend = external_storage::make_local_backend(ext_sst_dir.path());
        let importer_dir = tempfile::tempdir().unwrap();
        let cfg = Config::default();
        let importer =
            SstImporter::<TestEngine>::new(&cfg, &importer_dir, None, ApiVersion::V1, false)
                .unwrap();
        let db = create_sst_test_engine().unwrap();
        let basic_meta = write_meta.clone();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let mut rule = RewriteRule::default();
        rule.set_ignore_after_timestamp(110);
        let result = runtime
            .block_on(importer.download_files_ext_with_latest_mvcc(
                &write_meta,
                &metas,
                &backend,
                &rule,
                None,
                Limiter::new(f64::INFINITY),
                db,
                DownloadExt::default().req_type(DownloadRequestType::Keyspace),
            ))
            .unwrap()
            .unwrap();

        let expected_start = Key::from_raw(b"tmerge_a")
            .append_ts(TimeStamp::new(100))
            .into_encoded();
        // final range end is max(write_end, default_end) by internal-key ordering.
        let expected_end = Key::from_raw(b"tmerge_b")
            .append_ts(TimeStamp::new(3))
            .into_encoded();
        assert_eq!(result.range.get_start(), &expected_start);
        assert_eq!(result.range.get_end(), &expected_end);
        assert_eq!(result.ssts.len(), 2);

        let mut wm = basic_meta.clone();
        wm.set_cf_name(CF_WRITE.to_owned());
        let write_out = importer.dir.join_for_read(&wm).unwrap().save;
        let write_reader = new_sst_reader(write_out.to_str().unwrap(), None);
        let mut w_iter = write_reader.iter(IterOptions::default()).unwrap();
        w_iter.seek_to_first().unwrap();
        let write_kvs = collect(w_iter);
        assert_eq!(write_kvs.len(), 2);
        assert_eq!(write_kvs[0].0, get_encoded_key(b"tmerge_a", 100));
        let restored = WriteRef::parse(&write_kvs[0].1).unwrap();
        assert_eq!(restored.gc_fence, None);
        assert!(restored.has_overlapped_rollback);
        assert!(restored.check_gc_fence_as_latest_version(200.into()));
        assert_eq!(write_kvs[1].0, get_encoded_key(b"tmerge_b", 10));

        let mut dm = basic_meta.clone();
        dm.set_cf_name(CF_DEFAULT.to_owned());
        let def_out = importer.dir.join_for_read(&dm).unwrap().save;
        let def_reader = new_sst_reader(def_out.to_str().unwrap(), None);
        let mut d_iter = def_reader.iter(IterOptions::default()).unwrap();
        d_iter.seek_to_first().unwrap();
        let def_kvs = collect(d_iter);
        assert_eq!(def_kvs.len(), 2);
        assert_eq!(def_kvs[0].1, b"va");
        assert_eq!(def_kvs[1].1, b"vb");

        let (_empty_dir, empty_backend) = create_empty_local_backend();
        let db = create_sst_test_engine().unwrap();
        let retry = |inputs: &HashMap<String, SstMeta>, storage: &StorageBackend| {
            runtime.block_on(importer.download_files_ext_with_latest_mvcc(
                &basic_meta,
                inputs,
                storage,
                &rule,
                None,
                Limiter::new(f64::INFINITY),
                db.clone(),
                DownloadExt::default().req_type(DownloadRequestType::Keyspace),
            ))
        };

        // A write-only request cannot have produced this pair. Keep the files
        // intact so the original request can still reuse them.
        let write_only = HashMap::from([("w.sst".to_owned(), write_meta)]);
        assert!(matches!(
            retry(&write_only, &empty_backend),
            Err(Error::MisMatchRequest)
        ));
        let reused = retry(&metas, &empty_backend).unwrap().unwrap();
        assert_eq!(reused.range, result.range);
        assert_eq!(reused.ssts, result.ssts);

        drop(def_reader);
        drop(write_reader);
        let write_bytes = std::fs::read(&write_out).unwrap();
        let default_bytes = std::fs::read(&def_out).unwrap();

        // A late retry can observe raftstore cleaning up one CF at a time.
        // Neither missing file should cause the surviving file to be removed.
        for (missing, bytes, remaining, expected) in [
            (&write_out, &write_bytes, &def_out, &default_bytes),
            (&def_out, &default_bytes, &write_out, &write_bytes),
        ] {
            std::fs::remove_file(missing).unwrap();
            assert!(matches!(retry(&metas, &backend), Err(Error::BadFormat(_))));
            assert!(!missing.exists());
            assert_eq!(&std::fs::read(remaining).unwrap(), expected);

            // A corrupt file must not cause either output to be replaced.
            let corrupt = &bytes[..bytes.len() - 1];
            std::fs::write(missing, corrupt).unwrap();
            let err = retry(&metas, &backend).unwrap_err();
            assert_eq!(err.to_string(), "failed to reuse local SST");
            assert_eq!(std::fs::read(missing).unwrap(), corrupt);
            assert_eq!(&std::fs::read(remaining).unwrap(), expected);
            std::fs::write(missing, bytes).unwrap();
        }
    }

    #[test]
    fn test_download_files_ext_write_default_merged_skips_empty_write_value() {
        use engine_traits::CF_WRITE;

        let ext_sst_dir = tempfile::tempdir().unwrap();
        let uuid = Uuid::new_v4();

        let mut base_meta = SstMeta::default();
        base_meta.set_uuid(uuid.as_bytes().to_vec());
        base_meta.set_region_id(4);
        base_meta.mut_region_epoch().set_conf_ver(5);
        base_meta.mut_region_epoch().set_version(6);

        let write_path = ext_sst_dir.path().join("w.sst");
        let mut ww = new_sst_writer(write_path.to_str().unwrap());
        ww.put(&get_encoded_key(b"tmerge_a", 300), b"").unwrap();
        ww.put(
            &get_encoded_key(b"tmerge_a", 200),
            &get_write_value(WriteType::Rollback, 50, None),
        )
        .unwrap();
        ww.put(
            &get_encoded_key(b"tmerge_a", 100),
            &get_write_value(WriteType::Put, 50, Some(b"short-a".to_vec())),
        )
        .unwrap();
        ww.put(&get_encoded_key(b"tmerge_b", 30), b"").unwrap();
        ww.put(
            &get_encoded_key(b"tmerge_b", 10),
            &get_write_value(WriteType::Put, 3, Some(b"short-b".to_vec())),
        )
        .unwrap();
        let w_info = ww.finish().unwrap();

        let mut write_meta = base_meta.clone();
        write_meta.set_cf_name(CF_WRITE.to_owned());
        write_meta.set_length(w_info.file_size());

        let write_dup_path = ext_sst_dir.path().join("w_dup.sst");
        let mut dup_ww = new_sst_writer(write_dup_path.to_str().unwrap());
        dup_ww.put(&get_encoded_key(b"tmerge_a", 300), b"").unwrap();
        dup_ww.put(&get_encoded_key(b"tmerge_a", 100), b"").unwrap();
        dup_ww.put(&get_encoded_key(b"tmerge_b", 30), b"").unwrap();
        let dup_w_info = dup_ww.finish().unwrap();

        let mut write_dup_meta = base_meta.clone();
        write_dup_meta.set_uuid(Uuid::new_v4().as_bytes().to_vec());
        write_dup_meta.set_cf_name(CF_WRITE.to_owned());
        write_dup_meta.set_length(dup_w_info.file_size());

        let mut metas = HashMap::new();
        metas.insert("w.sst".to_owned(), write_meta.clone());
        metas.insert("w_dup.sst".to_owned(), write_dup_meta);

        let backend = external_storage::make_local_backend(ext_sst_dir.path());
        let importer_dir = tempfile::tempdir().unwrap();
        let cfg = Config::default();
        let importer =
            SstImporter::<TestEngine>::new(&cfg, &importer_dir, None, ApiVersion::V1, false)
                .unwrap();
        let db = create_sst_test_engine().unwrap();
        let basic_meta = write_meta;
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let result = runtime
            .block_on(importer.download_files_ext_with_latest_mvcc(
                &basic_meta,
                &metas,
                &backend,
                &RewriteRule::default(),
                None,
                Limiter::new(f64::INFINITY),
                db,
                DownloadExt::default().req_type(DownloadRequestType::Keyspace),
            ))
            .unwrap()
            .unwrap();

        let expected_start = Key::from_raw(b"tmerge_a")
            .append_ts(TimeStamp::new(100))
            .into_encoded();
        let expected_end = Key::from_raw(b"tmerge_b")
            .append_ts(TimeStamp::new(10))
            .into_encoded();
        assert_eq!(result.range.get_start(), &expected_start);
        assert_eq!(result.range.get_end(), &expected_end);
        assert_eq!(result.ssts.len(), 1);

        let mut wm = basic_meta.clone();
        wm.set_cf_name(CF_WRITE.to_owned());
        let write_out = importer.dir.join_for_read(&wm).unwrap().save;
        let write_reader = new_sst_reader(write_out.to_str().unwrap(), None);
        let mut w_iter = write_reader.iter(IterOptions::default()).unwrap();
        w_iter.seek_to_first().unwrap();
        let write_kvs = collect(w_iter);
        assert_eq!(write_kvs.len(), 2);
        assert_eq!(write_kvs[0].0, get_encoded_key(b"tmerge_a", 100));
        assert_eq!(write_kvs[1].0, get_encoded_key(b"tmerge_b", 10));
        let w0 = WriteRef::parse(&write_kvs[0].1).unwrap();
        assert_eq!(w0.short_value, Some(b"short-a".as_ref()));
        let w1 = WriteRef::parse(&write_kvs[1].1).unwrap();
        assert_eq!(w1.short_value, Some(b"short-b".as_ref()));
    }

    #[test]
    fn test_download_files_ext_write_only_short_value_latest_mvcc() {
        use engine_traits::CF_WRITE;

        let ext_sst_dir = tempfile::tempdir().unwrap();
        let uuid = Uuid::new_v4();

        let mut base_meta = SstMeta::default();
        base_meta.set_uuid(uuid.as_bytes().to_vec());
        base_meta.set_region_id(4);
        base_meta.mut_region_epoch().set_conf_ver(5);
        base_meta.mut_region_epoch().set_version(6);

        let write_path = ext_sst_dir.path().join("w.sst");
        let mut ww = new_sst_writer(write_path.to_str().unwrap());
        ww.put(
            &get_encoded_key(b"tmerge_a", 200),
            &get_write_value(WriteType::Rollback, 50, None),
        )
        .unwrap();
        ww.put(
            &get_encoded_key(b"tmerge_a", 100),
            &get_write_value(WriteType::Put, 50, Some(b"short-a".to_vec())),
        )
        .unwrap();
        ww.put(
            &get_encoded_key(b"tmerge_b", 10),
            &get_write_value(WriteType::Put, 3, Some(b"short-b".to_vec())),
        )
        .unwrap();
        let w_info = ww.finish().unwrap();

        let mut write_meta = base_meta.clone();
        write_meta.set_cf_name(CF_WRITE.to_owned());
        write_meta.set_length(w_info.file_size());

        let mut metas = HashMap::new();
        metas.insert("w.sst".to_owned(), write_meta.clone());

        let backend = external_storage::make_local_backend(ext_sst_dir.path());
        let importer_dir = tempfile::tempdir().unwrap();
        let cfg = Config::default();
        let importer =
            SstImporter::<TestEngine>::new(&cfg, &importer_dir, None, ApiVersion::V1, false)
                .unwrap();
        let db = create_sst_test_engine().unwrap();
        let basic_meta = write_meta;
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let result = runtime
            .block_on(importer.download_files_ext_with_latest_mvcc(
                &basic_meta,
                &metas,
                &backend,
                &RewriteRule::default(),
                None,
                Limiter::new(f64::INFINITY),
                db,
                DownloadExt::default().req_type(DownloadRequestType::Keyspace),
            ))
            .unwrap()
            .unwrap();

        let expected_start = Key::from_raw(b"tmerge_a")
            .append_ts(TimeStamp::new(100))
            .into_encoded();
        let expected_end = Key::from_raw(b"tmerge_b")
            .append_ts(TimeStamp::new(10))
            .into_encoded();
        assert_eq!(result.range.get_start(), &expected_start);
        assert_eq!(result.range.get_end(), &expected_end);
        assert_eq!(result.ssts.len(), 1);

        let mut wm = basic_meta.clone();
        wm.set_cf_name(CF_WRITE.to_owned());
        let write_out = importer.dir.join_for_read(&wm).unwrap().save;
        let write_reader = new_sst_reader(write_out.to_str().unwrap(), None);
        let mut w_iter = write_reader.iter(IterOptions::default()).unwrap();
        w_iter.seek_to_first().unwrap();
        let write_kvs = collect(w_iter);
        assert_eq!(write_kvs.len(), 2);
        assert_eq!(write_kvs[0].0, get_encoded_key(b"tmerge_a", 100));
        assert_eq!(write_kvs[1].0, get_encoded_key(b"tmerge_b", 10));
        let w0 = WriteRef::parse(&write_kvs[0].1).unwrap();
        assert_eq!(w0.short_value, Some(b"short-a".as_ref()));
        let w1 = WriteRef::parse(&write_kvs[1].1).unwrap();
        assert_eq!(w1.short_value, Some(b"short-b".as_ref()));

        let (_empty_dir, empty_backend) = create_empty_local_backend();
        let db = create_sst_test_engine().unwrap();
        let reused = runtime
            .block_on(importer.download_files_ext_with_latest_mvcc(
                &basic_meta,
                &metas,
                &empty_backend,
                &RewriteRule::default(),
                None,
                Limiter::new(f64::INFINITY),
                db,
                DownloadExt::default().req_type(DownloadRequestType::Keyspace),
            ))
            .unwrap()
            .unwrap();
        assert_eq!(reused.range, result.range);
        assert_eq!(reused.ssts, result.ssts);

        // Mixed inputs can also produce just these short values.
        let mixed = importer
            .try_reuse_existing_latest_mvcc_ssts(&basic_meta, true)
            .unwrap()
            .unwrap();
        assert_eq!(mixed.range, result.range);
        assert_eq!(mixed.ssts, result.ssts);
    }

    #[test]
    fn test_download_files_ext_write_only_latest_mvcc_requires_default_for_long_value() {
        use engine_traits::CF_WRITE;

        let ext_sst_dir = tempfile::tempdir().unwrap();
        let uuid = Uuid::new_v4();

        let mut base_meta = SstMeta::default();
        base_meta.set_uuid(uuid.as_bytes().to_vec());
        base_meta.set_region_id(4);
        base_meta.mut_region_epoch().set_conf_ver(5);
        base_meta.mut_region_epoch().set_version(6);

        let write_path = ext_sst_dir.path().join("w.sst");
        let mut ww = new_sst_writer(write_path.to_str().unwrap());
        ww.put(
            &get_encoded_key(b"tmerge_a", 100),
            &get_write_value(WriteType::Put, 50, None),
        )
        .unwrap();
        let w_info = ww.finish().unwrap();

        let mut write_meta = base_meta.clone();
        write_meta.set_cf_name(CF_WRITE.to_owned());
        write_meta.set_length(w_info.file_size());

        let mut metas = HashMap::new();
        metas.insert("w.sst".to_owned(), write_meta.clone());

        let backend = external_storage::make_local_backend(ext_sst_dir.path());
        let importer_dir = tempfile::tempdir().unwrap();
        let cfg = Config::default();
        let importer =
            SstImporter::<TestEngine>::new(&cfg, &importer_dir, None, ApiVersion::V1, false)
                .unwrap();
        let db = create_sst_test_engine().unwrap();
        let basic_meta = write_meta;
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let err = runtime
            .block_on(importer.download_files_ext_with_latest_mvcc(
                &basic_meta,
                &metas,
                &backend,
                &RewriteRule::default(),
                None,
                Limiter::new(f64::INFINITY),
                db,
                DownloadExt::default().req_type(DownloadRequestType::Keyspace),
            ))
            .unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("default value missing"), "{}", msg);
    }

    #[test]
    fn test_download_files_ext_with_empty_files() {
        // Test BinaryIterator's handling when some files have no keys after range
        // filtering. This simulates the behavior of empty iterators and
        // validates the logic in seek_to_first() that skips empty/exhausted
        // iterators (sst_merge_iter.rs:132-134).
        //
        // Note: We can't create truly empty SST files because RocksDB rejects them,
        // but we can create files where all keys are outside the range filter,
        // effectively making them empty from the iterator's perspective.

        // Create 3 SST files with different key ranges
        let (_ext_sst_dir, backend, file_metas) = create_external_sst_files_with_overlap(vec![
            // File 0: t123_r01@ts1 - will be included
            vec![(b"t123_r01", 1)],
            // File 1: t123_r20@ts1 - will be excluded by range filter
            vec![(b"t123_r20", 1)],
            // File 2: t123_r04@ts1, t123_r07@ts1 - will be included
            vec![(b"t123_r04", 1), (b"t123_r07", 1)],
        ])
        .unwrap();

        // Apply range filter [t123_r00, t123_r10) to exclude File 1's keys
        let range_start = Key::from_raw(b"t123_r00")
            .append_ts(TimeStamp::new(1))
            .into_encoded();
        let range_end = Key::from_raw(b"t123_r10")
            .append_ts(TimeStamp::new(1))
            .into_encoded();

        let (collected, range) = run_download_files_ext_test(
            file_metas,
            &backend,
            &RewriteRule::default(),
            Some((range_start.clone(), range_end.clone())),
        )
        .unwrap();

        // Verify range covers only filtered keys (File 1's key r20 should be excluded)
        let expected_start = Key::from_raw(b"t123_r01")
            .append_ts(TimeStamp::new(1))
            .into_encoded();
        let expected_end = Key::from_raw(b"t123_r07")
            .append_ts(TimeStamp::new(1))
            .into_encoded();
        assert_eq!(range.get_start(), &expected_start);
        assert_eq!(range.get_end(), &expected_end);

        // Verify only keys within range are included (File 1's r20 is excluded)
        assert_eq!(collected.len(), 3);
        assert_eq!(collected[0].0, get_encoded_key(b"t123_r01", 1));
        assert_eq!(collected[1].0, get_encoded_key(b"t123_r04", 1));
        assert_eq!(collected[2].0, get_encoded_key(b"t123_r07", 1));
    }
}
