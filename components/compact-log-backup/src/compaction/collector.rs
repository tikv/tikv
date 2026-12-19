// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.
use std::{
    collections::{HashMap, VecDeque},
    future::Future,
    pin::Pin,
    sync::Arc,
    task::{Poll, ready},
};

use engine_traits::{CF_DEFAULT, CfName};
use tokio_stream::Stream;

use super::{SubcompactionCollectKey, UnformedSubcompaction};
use crate::{
    cache::{PhysicalFileCache, RegisterPhysicalFileResult},
    compaction::Subcompaction,
    errors::{Result, TraceResultExt},
    statistic::CollectSubcompactionStatistic,
    storage::{LogFile, PhysicalLogFile},
};

/// A collecting subcompaction.

/// Collecting a stream of [`LogFile`], and generate a stream of compactions.
#[pin_project::pin_project]
pub struct CollectSubcompaction<S: Stream<Item = Result<LogFile>>> {
    #[pin]
    inner: S,
    last_compactions: Option<Vec<Subcompaction>>,

    collector: SubcompactionCollector,
}

impl<S: Stream<Item = Result<LogFile>>> CollectSubcompaction<S> {
    /// Get delta of statistic between last call to this.
    pub fn take_statistic(&mut self) -> CollectSubcompactionStatistic {
        std::mem::take(&mut self.collector.stat)
    }

    /// Get the mutable internal stream.
    pub fn get_mut(&mut self) -> &mut S {
        &mut self.inner
    }
}

/// Collects subcompactions in physical-file cache windows.
///
/// Unlike [`CollectSubcompaction`], this stream emits all pending
/// subcompactions in a window when adding the next physical file would exceed
/// the cache capacity. This lets the cache mode compact whatever is already
/// cacheable, even when some groups are smaller than the normal size threshold.
#[pin_project::pin_project]
pub struct CollectCachedSubcompaction<S: Stream<Item = Result<PhysicalLogFile>>> {
    #[pin]
    inner: S,
    #[pin]
    cache_wait: Option<tokio::sync::futures::OwnedNotified>,
    deferred_file: Option<PhysicalLogFile>,
    collector: SubcompactionCollector,
    ready_compactions: VecDeque<ReadySubcompaction>,
    physical_file_cache: Arc<PhysicalFileCache>,
}

struct ReadySubcompaction {
    compaction: Subcompaction,
    update_stat_on_yield: bool,
}

fn sort_ready_compactions(mut compactions: Vec<Subcompaction>) -> Vec<Subcompaction> {
    compactions.sort_by(|lhs, rhs| {
        rhs.inputs
            .len()
            .cmp(&lhs.inputs.len())
            .then_with(|| rhs.size.cmp(&lhs.size))
            .then_with(|| lhs.region_id.cmp(&rhs.region_id))
            .then_with(|| lhs.cf.cmp(rhs.cf))
            .then_with(|| (lhs.ty as i32).cmp(&(rhs.ty as i32)))
            .then_with(|| lhs.is_meta.cmp(&rhs.is_meta))
            .then_with(|| lhs.table_id.cmp(&rhs.table_id))
    });
    compactions
}

fn enqueue_ready_compactions(
    ready_compactions: &mut VecDeque<ReadySubcompaction>,
    compactions: Vec<Subcompaction>,
) {
    ready_compactions.extend(
        sort_ready_compactions(compactions)
            .into_iter()
            .map(|compaction| ReadySubcompaction {
                compaction,
                update_stat_on_yield: true,
            }),
    );
}

fn pop_ready_compaction(
    ready_compactions: &mut VecDeque<ReadySubcompaction>,
    collector: &mut SubcompactionCollector,
) -> Option<Subcompaction> {
    let mut ready = ready_compactions.pop_front()?;
    if let Some(pending) = collector
        .take_pending_subcompaction_by_key(ready.compaction.subc_key, ready.compaction.size)
    {
        let pending_size = pending.size;
        ready.compaction.merge(pending);
        if !ready.update_stat_on_yield {
            collector.stat.bytes_out += pending_size;
        }
    }
    if ready.update_stat_on_yield {
        collector.stat.bytes_out += ready.compaction.size;
        collector.stat.compactions_out += 1;
    }
    Some(ready.compaction)
}

impl<S: Stream<Item = Result<PhysicalLogFile>>> CollectCachedSubcompaction<S> {
    /// Get delta of statistic between last call to this.
    pub fn take_statistic(self: Pin<&mut Self>) -> CollectSubcompactionStatistic {
        let this = self.project();
        std::mem::take(&mut this.collector.stat)
    }

    /// Get the mutable internal stream.
    pub fn get_inner_mut(self: Pin<&mut Self>) -> &mut S
    where
        S: Unpin,
    {
        self.project().inner.get_mut()
    }
}

pub struct CollectSubcompactionConfig {
    /// Lower bound of timestamps for default CF.
    /// Files doesn't contain any record with a timestamp greater than or equal
    /// to this will be filtered out.
    pub compact_shift_from_ts: u64,
    /// Lower bound of timestamps.
    /// Files donesn't contain any record with a timestamp greater than or equal
    /// to this will be filtered out.
    pub compact_from_ts: u64,
    /// Upper bound of timestamps.
    pub compact_to_ts: u64,
    /// The expected size of a subcompaction.
    pub subcompaction_size_threshold: u64,
}

impl<S: Stream<Item = Result<LogFile>>> CollectSubcompaction<S> {
    pub fn new(s: S, cfg: CollectSubcompactionConfig) -> Self {
        CollectSubcompaction {
            inner: s,
            last_compactions: None,
            collector: SubcompactionCollector {
                cfg,
                items: HashMap::new(),
                stat: CollectSubcompactionStatistic::default(),
            },
        }
    }
}

impl<S: Stream<Item = Result<PhysicalLogFile>>> CollectCachedSubcompaction<S> {
    pub fn new(
        s: S,
        cfg: CollectSubcompactionConfig,
        physical_file_cache: Arc<PhysicalFileCache>,
    ) -> Self {
        CollectCachedSubcompaction {
            inner: s,
            cache_wait: None,
            deferred_file: None,
            collector: SubcompactionCollector {
                cfg,
                items: HashMap::new(),
                stat: CollectSubcompactionStatistic::default(),
            },
            ready_compactions: VecDeque::new(),
            physical_file_cache,
        }
    }
}

/// Collects subcompactions by upstream log files.
/// For now, we collect subcompactions by grouping the input files with
/// [`SubcompactionCollectKey`]. When each group grows to the specified size, a
/// subcompaction will be generated.
struct SubcompactionCollector {
    items: HashMap<SubcompactionCollectKey, UnformedSubcompaction>,
    stat: CollectSubcompactionStatistic,
    cfg: CollectSubcompactionConfig,
}

impl SubcompactionCollector {
    fn lower_bound_of(&self, cf: CfName) -> u64 {
        if cf == CF_DEFAULT {
            self.cfg.compact_shift_from_ts
        } else {
            self.cfg.compact_from_ts
        }
    }

    fn should_filter_out(&self, file: &LogFile) -> bool {
        let compact_from_ts = self.lower_bound_of(file.cf);
        file.is_meta || file.max_ts < compact_from_ts || file.min_ts > self.cfg.compact_to_ts
    }

    fn try_filter_out(&mut self, file: &LogFile) -> bool {
        if self.should_filter_out(file) {
            self.stat.files_filtered_out += 1;
            return true;
        }
        false
    }

    /// Adding a new log file input to the collector.
    fn add_new_file(&mut self, file: LogFile) -> Option<Subcompaction> {
        // Skip out-of-range files and schema meta files.
        // Meta files need to have a simpler format so other BR client can easily open
        // and rewrite it. (Perhaps we can also compact them.)
        if self.should_filter_out(&file) {
            self.stat.files_filtered_out += 1;
            return None;
        }
        self.add_filtered_in_file(file)
    }

    fn add_filtered_in_file(&mut self, file: LogFile) -> Option<Subcompaction> {
        use std::collections::hash_map::Entry;
        let key = SubcompactionCollectKey::by_file(&file);
        self.stat.bytes_in += file.file_real_size;
        self.stat.files_in += 1;

        let entry = match self.items.entry(key) {
            Entry::Occupied(mut entry) => {
                entry.get_mut().add_file(file);
                entry
            }
            Entry::Vacant(entry) => entry.insert_entry(UnformedSubcompaction::by_file(file)),
        };
        if entry.get().size < self.cfg.subcompaction_size_threshold {
            return None;
        }
        let c = entry.remove().form(&key, &self.cfg);
        self.stat.compactions_out += 1;
        self.stat.bytes_out += c.size;
        Some(c)
    }

    /// Force create subcompaction by the current pending unformed
    /// subcompactions. These subcompaction will be undersized.
    fn take_pending_subcompactions(&mut self) -> impl Iterator<Item = Subcompaction> + '_ {
        self.items.drain().map(|(key, c)| {
            // Hacking: update the statistic when we really yield the compaction.
            // (At `poll_next`.)
            c.form(&key, &self.cfg)
        })
    }

    fn take_pending_subcompaction_by_key(
        &mut self,
        key: SubcompactionCollectKey,
        base_size: u64,
    ) -> Option<Subcompaction> {
        if self
            .items
            .get(&key)
            .is_none_or(|c| base_size + c.size > self.cfg.subcompaction_size_threshold)
        {
            return None;
        }
        self.items.remove(&key).map(|c| c.form(&key, &self.cfg))
    }
}

impl<S: Stream<Item = Result<LogFile>>> Stream for CollectSubcompaction<S> {
    type Item = Result<Subcompaction>;

    fn poll_next(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        let mut this = self.project();
        loop {
            if let Some(finalize) = this.last_compactions {
                return finalize
                    .pop()
                    .map(|c| {
                        // Now user can see the compaction, we can update the statistic here.
                        this.collector.stat.bytes_out += c.size;
                        this.collector.stat.compactions_out += 1;
                        Ok(c)
                    })
                    .into();
            }

            let item = ready!(this.inner.as_mut().poll_next(cx));
            match item {
                None => {
                    *this.last_compactions =
                        Some(this.collector.take_pending_subcompactions().collect())
                }
                Some(Err(err)) => return Some(Err(err).trace_err()).into(),
                Some(Ok(item)) => {
                    if let Some(comp) = this.collector.add_new_file(item) {
                        return Some(Ok(comp)).into();
                    }
                }
            }
        }
    }
}

impl<S: Stream<Item = Result<PhysicalLogFile>>> Stream for CollectCachedSubcompaction<S> {
    type Item = Result<Subcompaction>;

    fn poll_next(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        let mut this = self.project();
        loop {
            if !this.ready_compactions.is_empty() {
                if let Some(wait) = this.cache_wait.as_mut().as_pin_mut() {
                    match wait.poll(cx) {
                        Poll::Ready(()) => this.cache_wait.set(None),
                        Poll::Pending => {
                            return pop_ready_compaction(this.ready_compactions, this.collector)
                                .map(Ok)
                                .into();
                        }
                    }
                }
                if this.deferred_file.is_none() {
                    return pop_ready_compaction(this.ready_compactions, this.collector)
                        .map(Ok)
                        .into();
                }
            }
            if let Some(wait) = this.cache_wait.as_mut().as_pin_mut() {
                ready!(wait.poll(cx));
                this.cache_wait.set(None);
            }

            let (item, already_filtered) = match this.deferred_file.take() {
                Some(file) => (Some(Ok(file)), true),
                None => (ready!(this.inner.as_mut().poll_next(cx)), false),
            };
            match item {
                None => {
                    let pending = this.collector.take_pending_subcompactions().collect();
                    enqueue_ready_compactions(this.ready_compactions, pending);
                    if this.ready_compactions.is_empty() {
                        return Poll::Ready(None);
                    }
                }
                Some(Err(err)) => return Some(Err(err).trace_err()).into(),
                Some(Ok(mut physical_file)) => {
                    let physical_file_name = physical_file.name.clone();
                    let physical_file_size = physical_file.size;
                    if !already_filtered {
                        physical_file
                            .files
                            .retain(|file| !this.collector.try_filter_out(file));
                    }
                    let ref_count = physical_file.files.len();
                    if ref_count == 0 {
                        continue;
                    }

                    match this.physical_file_cache.register_physical_file(
                        &physical_file_name,
                        physical_file_size,
                        ref_count,
                    ) {
                        RegisterPhysicalFileResult::Registered => {}
                        RegisterPhysicalFileResult::Bypass => {}
                        RegisterPhysicalFileResult::Full(wait) => {
                            *this.deferred_file = Some(physical_file);
                            let pending = this.collector.take_pending_subcompactions().collect();
                            enqueue_ready_compactions(this.ready_compactions, pending);
                            this.cache_wait.set(Some(wait));
                            continue;
                        }
                    }

                    for file in physical_file.files {
                        if let Some(compaction) = this.collector.add_filtered_in_file(file) {
                            this.ready_compactions.push_back(ReadySubcompaction {
                                compaction,
                                update_stat_on_yield: false,
                            });
                        }
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod test {
    use std::sync::Arc;

    use bytes::Bytes;
    use engine_traits::{CF_DEFAULT, CF_WRITE};
    use futures::{
        FutureExt,
        stream::{self, StreamExt, TryStreamExt},
    };
    use kvproto::brpb;
    use protobuf::Chars;

    use super::{
        CollectCachedSubcompaction, CollectSubcompaction, CollectSubcompactionConfig,
        SubcompactionCollectKey,
    };
    use crate::{
        cache::{PhysicalFileCache, PhysicalFileCacheRefGuard},
        compaction::EpochHint,
        errors::{Error, ErrorKind, Result},
        storage::{Epoch, LogFile, LogFileId, PhysicalLogFile},
    };

    fn log_file(name: &str, len: u64, key: SubcompactionCollectKey) -> LogFile {
        LogFile {
            id: LogFileId {
                physical: Arc::new(crate::storage::PhysicalFileInfo {
                    name: Chars::from(name),
                    size: len,
                }),
                offset: 0,
                length: len,
            },
            compression: kvproto::brpb::CompressionType::Zstd,
            crc64xor: 0,
            number_of_entries: 0,
            file_real_size: len,
            min_ts: 0,
            max_ts: 0,
            min_key: Bytes::new(),
            max_key: Bytes::new(),
            is_meta: key.is_meta,
            region_id: key.region_id,
            cf: key.cf,
            ty: key.ty,
            min_start_ts: 0,
            table_id: 0,
            resolved_ts: 0,
            sha256: Bytes::new(),
            region_start_key: None,
            region_end_key: None,
            region_epoches: None,
        }
    }

    fn with_ts(mut lf: LogFile, min_ts: u64, max_ts: u64) -> LogFile {
        lf.min_ts = min_ts;
        lf.max_ts = max_ts;
        lf
    }

    impl SubcompactionCollectKey {
        fn of_region(r: u64) -> Self {
            SubcompactionCollectKey {
                cf: "default",
                region_id: r,
                ty: kvproto::brpb::FileType::Put,
                is_meta: false,
                table_id: 0,
            }
        }
    }

    #[tokio::test]
    async fn test_collect_subcompaction() {
        let r = SubcompactionCollectKey::of_region;
        let items = vec![
            log_file("001", 64, r(1)),
            log_file("002", 65, r(2)),
            log_file("003", 8, r(2)),
            log_file("004", 64, r(2)),
            log_file("005", 42, r(3)),
            log_file("006", 98, r(3)),
            log_file("008", 1, r(4)),
        ];
        let mut collector = CollectSubcompaction::new(
            stream::iter(items).map(Result::Ok),
            CollectSubcompactionConfig {
                compact_shift_from_ts: 0,
                compact_from_ts: 0,
                compact_to_ts: u64::MAX,
                subcompaction_size_threshold: 128,
            },
        );

        let mut res = (&mut collector)
            .map_ok(|v| (v.size, v.region_id))
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        res[2..].sort();
        assert_eq!(res.len(), 4);
        assert_eq!(res, &[(137, 2), (140, 3), (1, 4), (64, 1)]);
        let stat = collector.take_statistic();
        assert_eq!(stat.files_in, 7);
        assert_eq!(stat.bytes_in, 342);
        assert_eq!(stat.bytes_out, 342);
        assert_eq!(stat.compactions_out, 4);
        assert_eq!(stat.files_filtered_out, 0);
    }

    #[tokio::test]
    async fn test_first_file_reaching_threshold_is_emitted_immediately() {
        let key = SubcompactionCollectKey::of_region(1);
        let files = vec![
            log_file("a", 160, key),
            log_file("b", 128, key),
            log_file("c", 1, key),
        ];
        let cfg = CollectSubcompactionConfig {
            compact_shift_from_ts: 0,
            compact_from_ts: 0,
            compact_to_ts: u64::MAX,
            subcompaction_size_threshold: 128,
        };
        let mut collector = CollectSubcompaction::new(stream::iter(files.into_iter().map(Ok)), cfg);
        for size in [160, 128, 1] {
            let c = collector.try_next().await.unwrap().unwrap();
            assert_eq!(c.inputs.len(), 1);
            assert_eq!(c.size, size);
        }
        assert!(collector.try_next().await.unwrap().is_none());
        let stat = collector.take_statistic();
        assert_eq!(stat.compactions_out, 3);
        assert_eq!(stat.bytes_out, 289);
    }

    #[tokio::test]
    async fn test_collect_cached_subcompaction_drains_pending_when_cache_is_full() {
        let r = SubcompactionCollectKey::of_region;
        let items = vec![
            PhysicalLogFile {
                name: Chars::from("001"),
                size: 40,
                files: vec![log_file("001", 10, r(1))],
            },
            PhysicalLogFile {
                name: Chars::from("002"),
                size: 40,
                files: vec![log_file("002", 30, r(2))],
            },
            PhysicalLogFile {
                name: Chars::from("003"),
                size: 40,
                files: vec![log_file("003", 20, r(3))],
            },
        ];
        let physical_file_cache = Arc::new(PhysicalFileCache::new(100));
        let collector = CollectCachedSubcompaction::new(
            stream::iter(items).map(Result::Ok),
            CollectSubcompactionConfig {
                compact_shift_from_ts: 0,
                compact_from_ts: 0,
                compact_to_ts: u64::MAX,
                subcompaction_size_threshold: u64::MAX,
            },
            Arc::clone(&physical_file_cache),
        );
        tokio::pin!(collector);

        let first = collector.as_mut().next().await.unwrap().unwrap();
        let second = collector.as_mut().next().await.unwrap().unwrap();
        let mut forced = vec![
            (first.size, first.region_id),
            (second.size, second.region_id),
        ];
        forced.sort();
        assert_eq!(forced, vec![(10, 1), (30, 2)]);
        assert!(collector.as_mut().next().now_or_never().is_none());

        drop(PhysicalFileCacheRefGuard::new(
            Arc::clone(&physical_file_cache),
            &first.inputs,
        ));

        let third = collector.as_mut().next().await.unwrap().unwrap();
        assert_eq!((third.size, third.region_id), (20, 3));
        assert!(collector.as_mut().next().await.is_none());
        let stat = collector.as_mut().take_statistic();
        assert_eq!(stat.files_in, 3);
        assert_eq!(stat.bytes_in, 60);
        assert_eq!(stat.bytes_out, 60);
        assert_eq!(stat.compactions_out, 3);
        assert_eq!(stat.files_filtered_out, 0);
    }

    #[tokio::test]
    async fn test_collect_cached_subcompaction_waits_for_cache_capacity() {
        let r = SubcompactionCollectKey::of_region;
        let items = vec![
            PhysicalLogFile {
                name: Chars::from("001"),
                size: 60,
                files: vec![log_file("001", 20, r(1))],
            },
            PhysicalLogFile {
                name: Chars::from("002"),
                size: 60,
                files: vec![log_file("002", 30, r(2))],
            },
        ];
        let physical_file_cache = Arc::new(PhysicalFileCache::new(100));
        let collector = CollectCachedSubcompaction::new(
            stream::iter(items).map(Result::Ok),
            CollectSubcompactionConfig {
                compact_shift_from_ts: 0,
                compact_from_ts: 0,
                compact_to_ts: u64::MAX,
                subcompaction_size_threshold: 0,
            },
            Arc::clone(&physical_file_cache),
        );
        tokio::pin!(collector);

        let first = collector.as_mut().next().await.unwrap().unwrap();
        assert_eq!((first.size, first.region_id), (20, 1));
        assert!(collector.as_mut().next().now_or_never().is_none());

        drop(PhysicalFileCacheRefGuard::new(
            Arc::clone(&physical_file_cache),
            &first.inputs,
        ));

        let second = collector.as_mut().next().await.unwrap().unwrap();
        assert_eq!((second.size, second.region_id), (30, 2));
    }

    #[tokio::test]
    async fn test_collect_cached_subcompaction_forces_pending_until_empty() {
        let r = SubcompactionCollectKey::of_region;
        let items = vec![
            PhysicalLogFile {
                name: Chars::from("000"),
                size: 40,
                files: vec![log_file("000", 40, r(1))],
            },
            PhysicalLogFile {
                name: Chars::from("001"),
                size: 40,
                files: vec![log_file("001", 40, r(2))],
            },
            PhysicalLogFile {
                name: Chars::from("002"),
                size: 40,
                files: vec![log_file("002", 40, r(3))],
            },
            PhysicalLogFile {
                name: Chars::from("003"),
                size: 40,
                files: vec![log_file("003", 40, r(4))],
            },
            PhysicalLogFile {
                name: Chars::from("004"),
                size: 40,
                files: vec![log_file("004", 40, r(5))],
            },
        ];
        let physical_file_cache = Arc::new(PhysicalFileCache::new(100));
        let collector = CollectCachedSubcompaction::new(
            stream::iter(items).map(Result::Ok),
            CollectSubcompactionConfig {
                compact_shift_from_ts: 0,
                compact_from_ts: 0,
                compact_to_ts: u64::MAX,
                subcompaction_size_threshold: u64::MAX,
            },
            Arc::clone(&physical_file_cache),
        );
        tokio::pin!(collector);

        let first = collector.as_mut().next().await.unwrap().unwrap();
        assert!(matches!(first.region_id, 1 | 2));
        assert_eq!(first.size, 40);
        let second = collector.as_mut().next().await.unwrap().unwrap();
        assert_eq!(second.size, 40);
        let mut first_forced_ids = vec![first.region_id, second.region_id];
        first_forced_ids.sort();
        assert_eq!(first_forced_ids, vec![1, 2]);

        assert!(collector.as_mut().next().now_or_never().is_none());

        drop(PhysicalFileCacheRefGuard::new(
            Arc::clone(&physical_file_cache),
            &first.inputs,
        ));

        let third = collector.as_mut().next().await.unwrap().unwrap();
        assert_eq!((third.size, third.region_id), (40, 3));
    }

    #[tokio::test]
    async fn test_collect_cached_subcompaction_merges_matching_pending_before_yielding_ready() {
        let r = SubcompactionCollectKey::of_region;
        let items = vec![
            PhysicalLogFile {
                name: Chars::from("001"),
                size: 40,
                files: vec![log_file("001", 50, r(1))],
            },
            PhysicalLogFile {
                name: Chars::from("002"),
                size: 40,
                files: vec![log_file("002", 40, r(2))],
            },
            PhysicalLogFile {
                name: Chars::from("003"),
                size: 40,
                files: vec![log_file("003", 30, r(2))],
            },
        ];
        let physical_file_cache = Arc::new(PhysicalFileCache::new(100));
        let collector = CollectCachedSubcompaction::new(
            stream::iter(items).map(Result::Ok),
            CollectSubcompactionConfig {
                compact_shift_from_ts: 0,
                compact_from_ts: 0,
                compact_to_ts: u64::MAX,
                subcompaction_size_threshold: u64::MAX,
            },
            Arc::clone(&physical_file_cache),
        );
        tokio::pin!(collector);

        let first = collector.as_mut().next().await.unwrap().unwrap();
        assert_eq!((first.size, first.region_id), (50, 1));

        drop(PhysicalFileCacheRefGuard::new(
            Arc::clone(&physical_file_cache),
            &first.inputs,
        ));

        let second = collector.as_mut().next().await.unwrap().unwrap();
        assert_eq!((second.size, second.region_id), (70, 2));
        assert_eq!(second.inputs.len(), 2);
        assert!(collector.as_mut().next().await.is_none());

        let stat = collector.as_mut().take_statistic();
        assert_eq!(stat.files_in, 3);
        assert_eq!(stat.bytes_in, 120);
        assert_eq!(stat.bytes_out, 120);
        assert_eq!(stat.compactions_out, 2);
        assert_eq!(stat.files_filtered_out, 0);
    }

    #[tokio::test]
    async fn test_collect_cached_subcompaction_does_not_merge_over_threshold_pending() {
        let r = SubcompactionCollectKey::of_region;
        let items = vec![
            PhysicalLogFile {
                name: Chars::from("001"),
                size: 40,
                files: vec![log_file("001", 60, r(1))],
            },
            PhysicalLogFile {
                name: Chars::from("002"),
                size: 40,
                files: vec![log_file("002", 40, r(2))],
            },
            PhysicalLogFile {
                name: Chars::from("003"),
                size: 40,
                files: vec![log_file("003", 70, r(2))],
            },
        ];
        let physical_file_cache = Arc::new(PhysicalFileCache::new(100));
        let collector = CollectCachedSubcompaction::new(
            stream::iter(items).map(Result::Ok),
            CollectSubcompactionConfig {
                compact_shift_from_ts: 0,
                compact_from_ts: 0,
                compact_to_ts: u64::MAX,
                subcompaction_size_threshold: 100,
            },
            Arc::clone(&physical_file_cache),
        );
        tokio::pin!(collector);

        let first = collector.as_mut().next().await.unwrap().unwrap();
        assert_eq!((first.size, first.region_id), (60, 1));

        drop(PhysicalFileCacheRefGuard::new(
            Arc::clone(&physical_file_cache),
            &first.inputs,
        ));

        let second = collector.as_mut().next().await.unwrap().unwrap();
        assert_eq!((second.size, second.region_id), (40, 2));
        assert_eq!(second.inputs.len(), 1);

        let third = collector.as_mut().next().await.unwrap().unwrap();
        assert_eq!((third.size, third.region_id), (70, 2));
        assert_eq!(third.inputs.len(), 1);
        assert!(collector.as_mut().next().await.is_none());

        let stat = collector.as_mut().take_statistic();
        assert_eq!(stat.files_in, 3);
        assert_eq!(stat.bytes_in, 170);
        assert_eq!(stat.bytes_out, 170);
        assert_eq!(stat.compactions_out, 3);
        assert_eq!(stat.files_filtered_out, 0);
    }

    #[tokio::test]
    async fn test_error() {
        let r = SubcompactionCollectKey::of_region;
        let items = vec![
            Ok(log_file("001", 64, r(1))),
            Ok(log_file("006", 65, r(1))),
            Err(Error::from(ErrorKind::Other("error".to_owned()))),
            Ok(log_file("008", 20, r(1))),
        ];

        let collector = CollectSubcompaction::new(
            stream::iter(items),
            CollectSubcompactionConfig {
                compact_shift_from_ts: 0,
                compact_from_ts: 0,
                compact_to_ts: u64::MAX,
                subcompaction_size_threshold: 128,
            },
        );
        let mut st = collector.map_ok(|v| v.size);
        assert_eq!(st.next().await.unwrap().unwrap(), 129);
        st.next().await.unwrap().unwrap_err();
    }

    #[tokio::test]
    async fn test_filter_out() {
        let r = SubcompactionCollectKey::of_region;
        let m = |mut k: SubcompactionCollectKey| {
            k.is_meta = true;
            k
        };
        let t = with_ts;

        let items = vec![
            // should be filtered out.
            t(log_file("1", 999, r(1)), 40, 49),
            t(log_file("11", 456, r(1)), 201, 288),
            t(log_file("11", 789, m(r(1))), 201, 288),
            // total in range.
            t(log_file("2", 20, r(1)), 50, 199),
            // having overlap.
            t(log_file("3", 100, r(1)), 199, 201),
            t(log_file("4", 9, r(1)), 48, 51),
            // other regions
            t(log_file("5", 999, r(2)), 52, 55),
        ];

        let mut collector = CollectSubcompaction::new(
            stream::iter(items.iter().cloned().map(Ok)),
            CollectSubcompactionConfig {
                compact_shift_from_ts: 50,
                compact_from_ts: 50,
                compact_to_ts: 200,
                subcompaction_size_threshold: 128,
            },
        );

        let res = (&mut collector)
            .map_ok(|v| (v.size, v.region_id))
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        println!("{res:?}");
        assert_eq!(res, [(129, 1), (999, 2)]);
        let stat = collector.take_statistic();
        println!("{:?}", stat);
        assert_eq!(stat.files_filtered_out, 3);
        assert_eq!(stat.compactions_out, 2);
        assert_eq!(stat.files_in + stat.files_filtered_out, items.len() as u64);
    }

    #[tokio::test]
    async fn test_group() {
        let r = SubcompactionCollectKey::of_region;
        let m = |mut k: SubcompactionCollectKey| {
            k.is_meta = true;
            k
        };
        let d = |mut k: SubcompactionCollectKey| {
            k.ty = brpb::FileType::Delete;
            k
        };
        let w = |mut k: SubcompactionCollectKey| {
            k.cf = CF_WRITE;
            k
        };

        let files = vec![
            log_file("x", 100, r(1)),
            log_file("m", 101, m(r(1))),
            log_file("d", 102, d(r(1))),
            log_file("w", 103, w(r(1))),
            log_file("md", 104, d(m(r(1)))),
            log_file("wd", 105, w(d(r(1)))),
            log_file("all", 106, m(w(d(r(1))))),
            log_file("other_region", 107, r(2)),
            log_file("other_region_w", 108, w(r(2))),
        ];

        let mut collector = CollectSubcompaction::new(
            stream::iter(files.iter().cloned().map(Ok)),
            CollectSubcompactionConfig {
                compact_shift_from_ts: 0,
                compact_from_ts: 0,
                compact_to_ts: u64::MAX,
                subcompaction_size_threshold: 128,
            },
        );

        let mut res = (&mut collector)
            .map_ok(|v| (v.size, v.region_id, v.cf, v.ty))
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        res.sort_by_key(|v| v.0);

        use brpb::FileType::*;
        assert_eq!(
            res,
            [
                (100, 1, "default", Put),
                (102, 1, "default", Delete),
                (103, 1, "write", Put),
                (105, 1, "write", Delete),
                (107, 2, "default", Put),
                (108, 2, "write", Put)
            ]
        );

        let stat = collector.take_statistic();
        assert_eq!(stat.files_in + stat.files_filtered_out, files.len() as u64);
        assert_eq!(stat.compactions_out, 6);
        assert_eq!(stat.files_filtered_out, 3);
    }

    #[tokio::test]
    async fn test_default_cf_uses_shift_lower_bound() {
        let base = SubcompactionCollectKey::of_region(1);
        let mut write_key = base;
        write_key.cf = CF_WRITE;

        let files = vec![
            // This default file is below `compact_from_ts` but above
            // `compact_shift_from_ts`, so it should be retained.
            with_ts(log_file("default", 10, base), 50, 60),
            // This write file is below `compact_from_ts`, so it should be filtered.
            with_ts(log_file("write", 10, write_key), 50, 60),
        ];
        let mut collector = CollectSubcompaction::new(
            stream::iter(files.into_iter().map(Ok)),
            CollectSubcompactionConfig {
                compact_shift_from_ts: 50,
                compact_from_ts: 100,
                compact_to_ts: 200,
                subcompaction_size_threshold: 0,
            },
        );

        let res = (&mut collector)
            .map_ok(|v| (v.size, v.cf))
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(res, vec![(10, CF_DEFAULT)]);
        let stat = collector.take_statistic();
        assert_eq!(stat.files_in, 1);
        assert_eq!(stat.files_filtered_out, 1);
    }

    #[tokio::test]
    async fn test_region_boundary() {
        let r = SubcompactionCollectKey::of_region;
        let e = |v, cv| Epoch {
            conf_ver: cv,
            version: v,
        };
        let es = |es: Vec<Epoch>| Arc::from(es.into_boxed_slice());
        let eh = |start: &[u8], end: &[u8], ver: u64| EpochHint {
            start_key: start.to_vec().into_boxed_slice().into(),
            end_key: end.to_vec().into_boxed_slice().into(),
            region_epoch: e(ver, 42),
        };
        let rr = |mut l: LogFile, start: &[u8], end: &[u8], ver: u64| {
            l.region_start_key = Some(start.to_vec().into_boxed_slice().into());
            l.region_end_key = Some(end.to_vec().into_boxed_slice().into());
            l.region_epoches = Some(es(vec![e(ver, 42)]));
            l
        };

        struct Input<'a> {
            files: &'a [LogFile],
            total_size: u64,
            require_epoches: &'a [EpochHint],
        }

        async fn run(input: Input<'_>) {
            let collector = CollectSubcompaction::new(
                stream::iter(input.files.iter().cloned().map(Ok)),
                CollectSubcompactionConfig {
                    compact_shift_from_ts: 0,
                    compact_from_ts: 0,
                    compact_to_ts: u64::MAX,
                    subcompaction_size_threshold: 128,
                },
            );

            let mut res = collector
                .map_ok(|v| (v.size, v.region_id, v.epoch_hints))
                .try_collect::<Vec<_>>()
                .await
                .unwrap();

            assert_eq!(res.len(), 1);
            assert_eq!(res[0].0, input.total_size);
            assert_eq!(res[0].1, 1);
            res[0].2.sort_by_key(|v| v.region_epoch.version);
            assert_eq!(res[0].2, input.require_epoches);
        }

        let cases = [
            Input {
                files: &[
                    log_file("z", 0, r(1)),
                    rr(log_file("a", 1, r(1)), b"001", b"010", 42),
                    rr(log_file("b", 2, r(1)), b"001", b"005", 43),
                ],
                total_size: 3,
                require_epoches: &[eh(b"001", b"010", 42), eh(b"001", b"005", 43)],
            },
            Input {
                files: &[
                    log_file("z", 0, r(1)),
                    rr(log_file("a", 1, r(1)), b"001", b"010", 42),
                ],
                total_size: 1,
                require_epoches: &[eh(b"001", b"010", 42)],
            },
            Input {
                files: &[
                    log_file("z", 0, r(1)),
                    rr(log_file("a", 1, r(1)), b"001", b"010", 42),
                    rr(log_file("b", 2, r(1)), b"001", b"005", 43),
                    rr(log_file("c", 3, r(1)), b"001", b"015", 192),
                ],
                total_size: 6,
                require_epoches: &[
                    eh(b"001", b"010", 42),
                    eh(b"001", b"005", 43),
                    eh(b"001", b"015", 192),
                ],
            },
            Input {
                files: &[log_file("z", 9, r(1))],
                total_size: 9,
                require_epoches: &[],
            },
        ];

        for c in cases {
            run(c).await;
        }
    }
}
