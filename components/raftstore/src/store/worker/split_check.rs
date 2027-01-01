// Copyright 2016 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    cmp::{Ordering, max, min},
    collections::{BTreeMap, BinaryHeap},
    fmt::{self, Display, Formatter},
    mem,
    sync::Arc,
};

use engine_traits::{
    CF_WRITE, CfName, CompactedEvent, IterOptions, Iterable, Iterator, KvEngine, LARGE_CFS,
    TabletRegistry,
};
use file_system::{IoType, WithIoType};
use itertools::Itertools;
use kvproto::{
    metapb::{Region, RegionEpoch},
    pdpb::{CheckPolicy, SplitReason},
};
use online_config::{ConfigChange, OnlineConfig};
use pd_client::{BucketMeta, BucketStat};
use tikv_util::{
    Either, box_err, debug, error, info, keybuilder::KeyBuilder, warn, worker::Runnable,
};
use txn_types::Key;

use super::metrics::*;
use crate::{
    Result,
    coprocessor::{
        Config, CoprocessorHost, SplitCheckerHost,
        dispatcher::StoreHandle,
        get_region_approximate_keys, get_region_approximate_middle_in_range,
        get_region_approximate_size,
        metrics::{REGION_KEYS_HISTOGRAM, REGION_SIZE_HISTOGRAM},
        region_info_accessor::RegionInfoProvider,
        split_observer::{is_valid_split_key, strip_timestamp_if_exists},
    },
    store::metrics::{COMPACTION_DECLINED_BYTES, COMPACTION_RELATED_REGION_COUNT},
};

#[derive(PartialEq, Eq)]
pub struct KeyEntry {
    key: Vec<u8>,
    pos: usize,
    value_size: usize,
    cf: CfName,
}

impl KeyEntry {
    pub fn new(key: Vec<u8>, pos: usize, value_size: usize, cf: CfName) -> KeyEntry {
        KeyEntry {
            key,
            pos,
            value_size,
            cf,
        }
    }

    pub fn key(&self) -> &[u8] {
        self.key.as_ref()
    }

    pub fn is_commit_version(&self) -> bool {
        self.cf == CF_WRITE
    }

    pub fn entry_size(&self) -> usize {
        self.value_size + self.key.len()
    }
}

impl PartialOrd for KeyEntry {
    fn partial_cmp(&self, rhs: &KeyEntry) -> Option<Ordering> {
        // BinaryHeap is max heap, so we have to reverse order to get a min heap.
        Some(self.key.cmp(&rhs.key).reverse())
    }
}

impl Ord for KeyEntry {
    fn cmp(&self, rhs: &KeyEntry) -> Ordering {
        self.partial_cmp(rhs).unwrap()
    }
}

struct MergedIterator<I> {
    iters: Vec<(CfName, I)>,
    heap: BinaryHeap<KeyEntry>,
}

impl<I> MergedIterator<I>
where
    I: Iterator,
{
    fn new<E: KvEngine>(
        db: &E,
        cfs: &[CfName],
        start_key: &[u8],
        end_key: &[u8],
        fill_cache: bool,
    ) -> Result<MergedIterator<E::Iterator>> {
        let mut iters = Vec::with_capacity(cfs.len());
        let mut heap = BinaryHeap::with_capacity(cfs.len());
        for (pos, cf) in cfs.iter().enumerate() {
            let iter_opt = IterOptions::new(
                Some(KeyBuilder::from_slice(start_key, 0, 0)),
                Some(KeyBuilder::from_slice(end_key, 0, 0)),
                fill_cache,
            );
            let mut iter = db.iterator_opt(cf, iter_opt)?;
            let found: Result<bool> = iter.seek(start_key).map_err(|e| box_err!(e));
            if found? {
                heap.push(KeyEntry::new(
                    iter.key().to_vec(),
                    pos,
                    iter.value().len(),
                    cf,
                ));
            }
            iters.push((*cf, iter));
        }
        Ok(MergedIterator { iters, heap })
    }

    fn next(&mut self) -> Option<KeyEntry> {
        let pos = match self.heap.peek() {
            None => return None,
            Some(e) => e.pos,
        };
        let (cf, iter) = &mut self.iters[pos];
        if iter.next().unwrap() {
            // TODO: avoid copy key.
            let mut e = KeyEntry::new(iter.key().to_vec(), pos, iter.value().len(), cf);
            let mut front = self.heap.peek_mut().unwrap();
            mem::swap(&mut e, &mut front);
            Some(e)
        } else {
            self.heap.pop()
        }
    }
}

#[derive(Default, Clone, Debug, PartialEq)]
pub struct BucketRange(pub Vec<u8>, pub Vec<u8>);

#[derive(Default, Clone, Debug, PartialEq)]
pub struct Bucket {
    // new proposed split keys under the bucket for split
    // if it does not need split, it's empty
    pub keys: Vec<Vec<u8>>,
    // total size of the bucket
    pub size: u64,
}

#[derive(Debug, Clone, Default)]
pub struct BucketStatsInfo {
    // the stats is increment flow.
    bucket_stat: Option<BucketStat>,
    // the report bucket stat records the increment stats after last report pd.
    // it will be reset after report pd.
    report_bucket_stat: Option<BucketStat>,
    // avoid the version roll back, it record the last bucket version if bucket stat isn't none.
    last_bucket_version: u64,
}

impl BucketStatsInfo {
    /// returns all bucket ranges those's write_bytes exceed the given
    /// diff_size_threshold.
    pub fn gen_bucket_range_for_update(
        &self,
        region_bucket_max_size: u64,
    ) -> Option<Vec<BucketRange>> {
        let region_buckets = self.bucket_stat.as_ref()?;
        let stats = &region_buckets.stats;
        let keys = &region_buckets.meta.keys;
        let sizes = &region_buckets.meta.sizes;

        let mut suspect_bucket_ranges = vec![];
        assert_eq!(keys.len(), stats.write_bytes.len() + 1);
        for i in 0..stats.write_bytes.len() {
            let estimated_bucket_size = stats.write_bytes[i] + sizes[i];
            if estimated_bucket_size >= region_bucket_max_size {
                suspect_bucket_ranges.push(BucketRange(keys[i].clone(), keys[i + 1].clone()));
            }
        }
        Some(suspect_bucket_ranges)
    }

    #[inline]
    pub fn version(&self) -> u64 {
        self.bucket_stat
            .as_ref()
            .map_or(self.last_bucket_version, |b| b.meta.version)
    }

    #[inline]
    pub fn add_bucket_flow(&mut self, delta: &Option<BucketStat>) {
        if let (Some(buckets), Some(report_buckets), Some(delta)) = (
            self.bucket_stat.as_mut(),
            self.report_bucket_stat.as_mut(),
            delta,
        ) {
            buckets.merge(delta);
            report_buckets.merge(delta);
        }
    }

    #[inline]
    pub fn set_bucket_stat(&mut self, buckets: Option<BucketStat>) {
        self.bucket_stat = buckets.clone();
        if let Some(new_buckets) = buckets {
            self.last_bucket_version = new_buckets.meta.version;
            let mut new_report_buckets = BucketStat::from_meta(new_buckets.meta);
            if let Some(old) = &mut self.report_bucket_stat {
                new_report_buckets.merge(old);
                *old = new_report_buckets;
            } else {
                self.report_bucket_stat = Some(new_report_buckets);
            }
        } else {
            self.report_bucket_stat = None;
        }
    }

    #[inline]
    pub fn report_bucket_stat(&mut self) -> BucketStat {
        let current = self.report_bucket_stat.as_mut().unwrap();
        let delta = current.clone();
        current.clear_stats();
        delta
    }

    #[inline]
    pub fn bucket_stat(&self) -> Option<&BucketStat> {
        self.bucket_stat.as_ref()
    }

    #[inline]
    pub fn bucket_stat_mut(&mut self) -> Option<&mut BucketStat> {
        self.bucket_stat.as_mut()
    }

    pub fn on_refresh_region_buckets(
        &mut self,
        cfg: &Config,
        next_bucket_version: u64,
        buckets: Vec<Bucket>,
        region_epoch: RegionEpoch,
        region: &Region,
        bucket_ranges: Option<Vec<BucketRange>>,
    ) -> bool {
        let change_bucket_version: bool;
        // The region buckets reset after this region happened split or merge.
        // The message should be dropped if it's epoch is lower than the regions.
        // The bucket ranges is none when the region buckets is also none.
        // So this condition indicates that the region buckets needs to refresh not
        // renew.
        if let Some(bucket_ranges) = bucket_ranges {
            if self.bucket_stat.is_some() {
                assert_eq!(buckets.len(), bucket_ranges.len());
                change_bucket_version = self.update_buckets(
                    cfg,
                    next_bucket_version,
                    buckets,
                    region_epoch,
                    &bucket_ranges,
                );
            } else {
                change_bucket_version = true;
                // when the region buckets is none, the exclusive buckets includes all the
                // bucket keys.
                self.init_buckets(cfg, next_bucket_version, buckets, region_epoch, region);
            }
        } else {
            change_bucket_version = true;
            // when the region buckets is none, the exclusive buckets includes all the
            // bucket keys.
            self.init_buckets(cfg, next_bucket_version, buckets, region_epoch, region);
        }
        change_bucket_version
    }

    fn update_buckets(
        &mut self,
        cfg: &Config,
        next_bucket_version: u64,
        buckets: Vec<Bucket>,
        region_epoch: RegionEpoch,
        bucket_ranges: &Vec<BucketRange>,
    ) -> bool {
        let origin_region_buckets = self.bucket_stat.as_ref().unwrap();
        let mut change_bucket_version = false;
        let mut meta_idx = 0;
        let mut region_buckets = origin_region_buckets.clone();
        let mut meta = (*region_buckets.meta).clone();
        meta.region_epoch = region_epoch;

        // bucket stats will clean if the bucket size is updated.
        for (bucket, bucket_range) in buckets.into_iter().zip(bucket_ranges) {
            // the bucket ranges maybe need to split or merge not all the meta keys, so it
            // needs to find the first keys.
            while meta_idx < meta.keys.len() && meta.keys[meta_idx] != bucket_range.0 {
                meta_idx += 1;
            }
            // meta_idx can't be not the last entry (which is end key)
            if meta_idx >= meta.keys.len() - 1 {
                break;
            }
            // the bucket size is small and does not have split keys,
            // then it should be merged with its left neighbor
            let region_bucket_merge_size =
                cfg.region_bucket_merge_size_ratio * (cfg.region_bucket_size.0 as f64);
            if bucket.keys.is_empty() && bucket.size <= (region_bucket_merge_size as u64) {
                meta.sizes[meta_idx] = bucket.size;
                region_buckets.clean_stats(meta_idx);
                // the region has more than one bucket
                // and the left neighbor + current bucket size is not very big
                if meta.keys.len() > 2
                    && meta_idx != 0
                    && meta.sizes[meta_idx - 1] + bucket.size < cfg.region_bucket_size.0 * 2
                {
                    // bucket is too small
                    region_buckets.left_merge(meta_idx);
                    meta.left_merge(meta_idx);
                    change_bucket_version = true;
                    continue;
                }
            } else {
                // update size
                meta.sizes[meta_idx] = bucket.size / (bucket.keys.len() + 1) as u64;
                region_buckets.clean_stats(meta_idx);
                // insert new bucket keys (split the original bucket)
                for bucket_key in bucket.keys {
                    meta_idx += 1;
                    region_buckets.split(meta_idx);
                    meta.split(meta_idx, bucket_key);
                    change_bucket_version = true;
                }
            }
            meta_idx += 1;
        }
        if change_bucket_version {
            meta.version = next_bucket_version;
        }
        region_buckets.meta = Arc::new(meta);
        self.set_bucket_stat(Some(region_buckets));
        change_bucket_version
    }

    fn init_buckets(
        &mut self,
        cfg: &Config,
        next_bucket_version: u64,
        mut buckets: Vec<Bucket>,
        region_epoch: RegionEpoch,
        region: &Region,
    ) {
        // when the region buckets is none, the exclusive buckets includes all the
        // bucket keys.
        assert_eq!(buckets.len(), 1);
        let bucket_keys = buckets.pop().unwrap().keys;
        let bucket_count = bucket_keys.len() + 1;
        let mut meta = BucketMeta {
            region_id: region.get_id(),
            region_epoch,
            version: next_bucket_version,
            keys: bucket_keys,
            sizes: vec![cfg.region_bucket_size.0; bucket_count],
        };
        // padding the boundary keys and initialize the flow.
        meta.keys.insert(0, region.get_start_key().to_vec());
        meta.keys.push(region.get_end_key().to_vec());
        let bucket_stats = BucketStat::from_meta(Arc::new(meta));
        self.set_bucket_stat(Some(bucket_stats));
    }
}

pub enum Task<EK>
where
    EK: KvEngine,
{
    SplitCheckTask {
        region: Region,
        start_key: Option<Vec<u8>>,
        end_key: Option<Vec<u8>>,
        split_reason: SplitReason,
        policy: CheckPolicy,
        bucket_ranges: Option<Vec<BucketRange>>,
    },
    ApproximateBuckets(Region),
    ChangeConfig(ConfigChange),
    // Compaction finished event
    CompactedEvent {
        event: EK::CompactedEvent,
        region_split_check_diff: u64,
    },
    #[cfg(any(test, feature = "testexport"))]
    Validate(Box<dyn FnOnce(&Config) + Send>),
}

impl<EK> Task<EK>
where
    EK: KvEngine,
{
    pub fn split_check(
        region: Region,
        auto_split: bool,
        policy: CheckPolicy,
        bucket_ranges: Option<Vec<BucketRange>>,
    ) -> Self {
        Task::SplitCheckTask {
            region,
            start_key: None,
            end_key: None,
            split_reason: if auto_split {
                SplitReason::Size
            } else {
                SplitReason::Admin
            },
            policy,
            bucket_ranges,
        }
    }

    pub fn split_check_key_range(
        region: Region,
        start_key: Option<Vec<u8>>,
        end_key: Option<Vec<u8>>,
        split_reason: SplitReason,
        policy: CheckPolicy,
        bucket_ranges: Option<Vec<BucketRange>>,
    ) -> Self {
        Task::SplitCheckTask {
            region,
            start_key,
            end_key,
            split_reason,
            policy,
            bucket_ranges,
        }
    }
}

impl<EK> Display for Task<EK>
where
    EK: KvEngine,
{
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Task::SplitCheckTask {
                region,
                start_key,
                end_key,
                split_reason,
                ..
            } => write!(
                f,
                "[split check worker] Split Check Task for {}, start_key: {:?}, end_key: {:?}, split_reason: {:?}",
                region.get_id(),
                start_key,
                end_key,
                split_reason
            ),
            Task::ChangeConfig(_) => write!(f, "[split check worker] Change Config Task"),
            Task::CompactedEvent { .. } => {
                write!(f, "[split check worker] Compaction finished Event")
            }
            #[cfg(any(test, feature = "testexport"))]
            Task::Validate(_) => write!(f, "[split check worker] Validate config"),
            Task::ApproximateBuckets(_) => write!(f, "[split check worker] Approximate buckets"),
        }
    }
}

/// Converts the inclusive range of encoded keys `[start_key, end_key]` into
/// Region boundaries, or returns `None` if it contains no data key.
///
/// A file may also hold local keys, such as the store ident in the default CF,
/// so either end can be outside the data range. Such an end becomes an empty
/// key, which means unbounded.
fn origin_key_range<'a>(start_key: &'a [u8], end_key: &'a [u8]) -> Option<(&'a [u8], &'a [u8])> {
    if end_key < keys::DATA_MIN_KEY || start_key >= keys::DATA_MAX_KEY {
        return None;
    }
    let strip = |key: &'a [u8]| key.strip_prefix(keys::DATA_PREFIX_KEY).unwrap_or_default();
    Some((strip(start_key), strip(end_key)))
}

pub struct Runner<EK: KvEngine, S> {
    // We can't just use `TabletRegistry` here, otherwise v1 may create many
    // invalid records and cause other problems.
    engine: Either<EK, TabletRegistry<EK>>,
    router: S,
    coprocessor: CoprocessorHost<EK>,
    region_info_provider: Option<Arc<dyn RegionInfoProvider>>,
}

/// Normalizes an origin-encoded candidate the same way `SplitObserver` does
/// (stripping any trailing MVCC timestamp) and returns it as a split key only
/// if it lies strictly inside `(range_start, range_end)` and is a valid Region
/// split point.
///
/// `origin_key` must already be in origin-key encoding (no data-key prefix); it
/// may still carry an MVCC timestamp. `range_start` is `keys::origin_key` of
/// the range start and `range_end` is `keys::origin_end_key` of the range end
/// (empty means unbounded). Applying this before the load-split emptiness check
/// ensures a candidate that would collapse onto a boundary after timestamp
/// stripping does not mask the need for the fallback.
fn normalized_split_key_in_range(
    origin_key: &[u8],
    range_start: &[u8],
    range_end: &[u8],
    region: &Region,
) -> Option<Vec<u8>> {
    let split_key = strip_timestamp_if_exists(origin_key.to_vec());
    let boundary_ok = split_key.as_slice() > range_start
        && (range_end.is_empty() || split_key.as_slice() < range_end);
    if boundary_ok && is_valid_split_key(&split_key, 0, region) {
        Some(split_key)
    } else {
        None
    }
}

impl<EK: KvEngine, S: StoreHandle> Runner<EK, S> {
    pub fn new(
        engine: EK,
        router: S,
        coprocessor: CoprocessorHost<EK>,
        region_info_provider: Option<Arc<dyn RegionInfoProvider>>,
    ) -> Runner<EK, S> {
        Runner {
            engine: Either::Left(engine),
            router,
            coprocessor,
            region_info_provider,
        }
    }

    pub fn with_registry(
        registry: TabletRegistry<EK>,
        router: S,
        coprocessor: CoprocessorHost<EK>,
        region_info_provider: Option<Arc<dyn RegionInfoProvider>>,
    ) -> Runner<EK, S> {
        Runner {
            engine: Either::Right(registry),
            router,
            coprocessor,
            region_info_provider,
        }
    }

    fn approximate_check_bucket(
        &self,
        tablet: &EK,
        region: &Region,
        host: &mut SplitCheckerHost<'_, EK>,
        bucket_ranges: Option<Vec<BucketRange>>,
    ) -> Result<()> {
        let ranges = bucket_ranges.clone().unwrap_or_else(|| {
            vec![BucketRange(
                region.get_start_key().to_vec(),
                region.get_end_key().to_vec(),
            )]
        });
        let mut buckets = vec![];
        for range in &ranges {
            let mut bucket = region.clone();
            bucket.set_start_key(range.0.clone());
            bucket.set_end_key(range.1.clone());
            let bucket_entry = host.approximate_bucket_keys(&bucket, tablet)?;
            debug!(
                "bucket_entry size {} keys count {}, region_id {}",
                bucket_entry.size,
                bucket_entry.keys.len(),
                region.get_id(),
            );
            buckets.push(bucket_entry);
        }
        self.on_buckets_created(&mut buckets, region, &ranges);
        self.refresh_region_buckets(buckets, region, bucket_ranges);
        Ok(())
    }

    fn on_buckets_created(
        &self,
        buckets: &mut [Bucket],
        region: &Region,
        bucket_ranges: &Vec<BucketRange>,
    ) {
        for (bucket, bucket_range) in &mut buckets.iter_mut().zip(bucket_ranges) {
            let mut bucket_region = region.clone();
            bucket_region.set_start_key(bucket_range.0.clone());
            bucket_region.set_end_key(bucket_range.1.clone());
            let adjusted_keys = std::mem::take(&mut bucket.keys)
                .into_iter()
                .enumerate()
                .filter_map(|(i, key)| {
                    let key = strip_timestamp_if_exists(key);
                    if is_valid_split_key(&key, i, &bucket_region) {
                        assert!(
                            is_valid_split_key(&key, i, region),
                            "region_id={}, key={}, region start_key={}, end_key={}, bucket_range start_key={}, end_key={}",
                            region.get_id(),
                            log_wrappers::Value::key(&key),
                            log_wrappers::Value::key(region.get_start_key()),
                            log_wrappers::Value::key(region.get_end_key()),
                            log_wrappers::Value::key(&bucket_range.0),
                            log_wrappers::Value::key(&bucket_range.1),
                        );
                        Some(key)
                    } else {
                        None
                    }
                })
                .coalesce(|prev, curr| {
                    // Make sure that the split keys are sorted and unique.
                    if prev < curr {
                        Err((prev, curr))
                    } else {
                        warn!(
                            "skip invalid split key: key should not be larger than the previous.";
                            "region_id" => region.id,
                            "key" => log_wrappers::Value::key(&curr),
                            "previous" => log_wrappers::Value::key(&prev),
                        );
                        Ok(prev)
                    }
                })
                .collect::<Vec<_>>();
            bucket.keys = adjusted_keys;
        }
    }

    fn refresh_region_buckets(
        &self,
        buckets: Vec<Bucket>,
        region: &Region,
        bucket_ranges: Option<Vec<BucketRange>>,
    ) {
        self.router.refresh_region_buckets(
            region.get_id(),
            region.get_region_epoch().clone(),
            buckets,
            bucket_ranges,
        );
    }

    /// Refresh statistics without scanning for split keys. Keep retrying checks
    /// for potentially large Regions or table-boundary splits so expiry or
    /// re-enabling automatic splits can take effect even without further
    /// writes. Low estimates must not clear split hints established by a full
    /// scan. Returns the refreshed approximate size, if available.
    fn refresh_disabled_region_stats(&self, region: &Region, engine: &EK) -> Option<u64> {
        let cfg = &self.coprocessor.cfg;
        let region_id = region.get_id();
        let size = match get_region_approximate_size(
            engine,
            region,
            cfg.region_max_size().0 * cfg.batch_split_limit,
        ) {
            Ok(size) => {
                REGION_SIZE_HISTOGRAM.observe(size as f64);
                self.router.update_approximate_size(
                    region_id,
                    Some(size),
                    // Size/key estimates cannot rule out a table-boundary
                    // split. Keep idle ticks eligible until the table checker
                    // can run after automatic splitting is re-enabled.
                    (cfg.split_region_on_table || size >= cfg.region_max_size().0).then_some(true),
                );
                Some(size)
            }
            Err(e) => {
                warn!("failed to refresh disabled region size"; "region_id" => region_id, "err" => %e);
                self.router
                    .update_approximate_size(region_id, None, Some(true));
                None
            }
        };
        match get_region_approximate_keys(
            engine,
            region,
            cfg.region_max_keys() * cfg.batch_split_limit,
        ) {
            Ok(keys) => {
                REGION_KEYS_HISTOGRAM.observe(keys as f64);
                self.router.update_approximate_keys(
                    region_id,
                    Some(keys),
                    (keys >= cfg.region_max_keys()).then_some(true),
                );
            }
            Err(e) => {
                warn!("failed to refresh disabled region keys"; "region_id" => region_id, "err" => %e);
                self.router
                    .update_approximate_keys(region_id, None, Some(true));
            }
        }
        size
    }

    /// Checks a Region with split and bucket checkers to produce split keys and
    /// buckets keys and generates split admin command.
    fn check_split_and_bucket(
        &mut self,
        region: &Region,
        start_key: Option<Vec<u8>>,
        end_key: Option<Vec<u8>>,
        reason: SplitReason,
        policy: CheckPolicy,
        bucket_ranges: Option<Vec<BucketRange>>,
    ) {
        let mut cached;
        let tablet = match &self.engine {
            Either::Left(e) => e,
            Either::Right(r) => match r.get(region.get_id()) {
                Some(c) => {
                    cached = Some(c);
                    match cached.as_mut().unwrap().latest() {
                        Some(t) => t,
                        None => return,
                    }
                }
                None => return,
            },
        };
        let region_id = region.get_id();
        let requested_range = start_key.as_deref().zip(end_key.as_deref());
        let is_key_range = requested_range.is_some();

        let region_start_key = keys::enc_start_key(region);
        let region_end_key = keys::enc_end_key(region);

        let (start_key, end_key) = match requested_range {
            Some((start_key, end_key)) => {
                let start_key = if start_key.is_empty() {
                    region_start_key.clone()
                } else {
                    keys::data_key(Key::from_raw(start_key).as_encoded())
                };

                let end_key = if end_key.is_empty() {
                    region_end_key.clone()
                } else {
                    keys::data_end_key(Key::from_raw(end_key).as_encoded())
                };

                // Clamp the requested range to the current Region bounds. A
                // CPU-top range is sampled asynchronously and can outlive a
                // Region split, so it may describe sibling-Region keyspace.
                // Classic raftstore shares one engine, so those sibling keys
                // remain visible; scanning them would let out-of-Region keys
                // produce invalid split points or exhaust the fallback scan
                // budget before an in-Region key is reached.
                let start_key = max(start_key, region_start_key);
                let end_key = min(end_key, region_end_key);

                (start_key, end_key)
            }
            None => (region_start_key, region_end_key),
        };

        // The clamped range can be empty or inverted when a stale range no
        // longer overlaps the current Region. Nothing to split in that case.
        if is_key_range && start_key >= end_key {
            debug!(
                "skip split check for range outside region";
                "region_id" => region_id,
                "start_key" => log_wrappers::Value::key(&start_key),
                "end_key" => log_wrappers::Value::key(&end_key),
            );
            return;
        }
        debug!(
            "executing task";
            "region_id" => region_id,
            "is_key_range" => is_key_range,
            "start_key" => log_wrappers::Value::key(&start_key),
            "end_key" => log_wrappers::Value::key(&end_key),
            "policy" => ?policy,
        );
        CHECK_SPILT_COUNTER.all.inc();
        if reason != SplitReason::Admin && self.coprocessor.split_validator.is_disabled(region_id) {
            // PD may prohibit automatic splits of affinity Regions. Their size
            // and keys must still be refreshed for PD's merge and split decisions.
            let size = self.refresh_disabled_region_stats(region, tablet);
            let mut host = SplitCheckerHost::new(reason, &self.coprocessor.cfg);
            // Match the size checker: Regions too small for two buckets get none.
            if host.enable_region_bucket()
                && size.is_some_and(|size| size >= 2 * self.coprocessor.cfg.region_bucket_size.0)
                && bucket_ranges
                    .as_ref()
                    .is_none_or(|ranges| !ranges.is_empty())
            {
                // Prefer approximate buckets here even if normal bucket checks
                // use scans, so bucket refreshes cannot reintroduce the scan cost.
                if let Err(e) =
                    self.approximate_check_bucket(tablet, region, &mut host, bucket_ranges)
                {
                    // Do not fall back to a full scan while automatic splits are disabled.
                    warn!("failed to refresh disabled region buckets"; "region_id" => region_id, "err" => %e);
                }
            }
            CHECK_SPILT_COUNTER.ignore.inc();
            fail::fail_point!("split_check_disabled");
            return;
        }
        let mut host = self
            .coprocessor
            .new_split_checker_host(region, tablet, reason, policy);

        if host.skip() {
            if reason != SplitReason::Admin && !is_key_range {
                // No checker needs this Region. Clear retry hints retained
                // while automatic splits were disabled, including table splits.
                self.router
                    .update_approximate_size(region_id, None, Some(false));
                self.router
                    .update_approximate_keys(region_id, None, Some(false));
            }
            debug!("skip split check";
                "region_id" => region.get_id(),
                "is_key_range" => is_key_range,
                "start_key" => log_wrappers::Value::key(&start_key),
                "end_key" => log_wrappers::Value::key(&end_key),
            );
            return;
        }

        let mut split_keys = match host.policy() {
            CheckPolicy::Scan => {
                match self.scan_split_keys(
                    &mut host,
                    tablet,
                    region,
                    is_key_range,
                    &start_key,
                    &end_key,
                    bucket_ranges,
                ) {
                    Ok(keys) => keys,
                    Err(e) => {
                        error!(%e; "failed to scan split key";
                            "region_id" => region_id,
                            "is_key_range" => is_key_range,
                            "start_key" => log_wrappers::Value::key(&start_key),
                            "end_key" => log_wrappers::Value::key(&end_key),
                        );
                        return;
                    }
                }
            }
            CheckPolicy::Approximate => match host.approximate_split_keys(region, tablet) {
                Ok(keys) => {
                    if keys.is_empty()
                        && reason != SplitReason::Admin
                        && !is_key_range
                        && host.is_below_split_thresholds()
                    {
                        // Bucket-only checks can finish without scanning. An
                        // oversized Region may lack SST samples until a flush,
                        // so only clear hints when both estimates are small.
                        self.router
                            .update_approximate_size(region_id, None, Some(false));
                        self.router
                            .update_approximate_keys(region_id, None, Some(false));
                    }
                    if host.enable_region_bucket() {
                        if let Err(e) =
                            self.approximate_check_bucket(tablet, region, &mut host, bucket_ranges)
                        {
                            error!(%e;
                                "approximate_check_bucket failed";
                                "region_id" => region_id,
                                "is_key_range" => is_key_range,
                                "start_key" => log_wrappers::Value::key(&start_key),
                                "end_key" => log_wrappers::Value::key(&end_key),
                            );
                        }
                    }
                    keys.into_iter()
                        .map(|k| keys::origin_key(&k).to_vec())
                        .collect()
                }
                Err(e) => {
                    warn!(
                        "failed to get approximate split key, try scan way";
                        "err" => %e,
                        "region_id" => region_id,
                        "is_key_range" => is_key_range,
                        "start_key" => log_wrappers::Value::key(&start_key),
                        "end_key" => log_wrappers::Value::key(&end_key),
                    );
                    match self.scan_split_keys(
                        &mut host,
                        tablet,
                        region,
                        is_key_range,
                        &start_key,
                        &end_key,
                        bucket_ranges,
                    ) {
                        Ok(keys) => keys,
                        Err(e) => {
                            error!(%e; "failed to scan split key";
                                "region_id" => region_id,
                                "is_key_range" => is_key_range,
                                "start_key" => log_wrappers::Value::key(&start_key),
                                "end_key" => log_wrappers::Value::key(&end_key),
                            );
                            return;
                        }
                    }
                }
            },
            CheckPolicy::Usekey => vec![], // Handled by pd worker directly.
        };

        if reason == SplitReason::Load && is_key_range {
            // Normalize and validate scan candidates the same way SplitObserver
            // will downstream, emitting the stripped form. Otherwise a physical
            // MVCC key that collapses onto the range boundary after timestamp
            // stripping (e.g. `a@42` -> `a`) would count as a non-empty result,
            // skip the fallback below, and then be rejected by SplitObserver,
            // leaving the range unsplit even though an interior key exists.
            let range_start = keys::origin_key(&start_key);
            let range_end = keys::origin_end_key(&end_key);
            split_keys = mem::take(&mut split_keys)
                .into_iter()
                .filter_map(|k| normalized_split_key_in_range(&k, range_start, range_end, region))
                .collect();
        }

        if split_keys.is_empty() && reason == SplitReason::Load && is_key_range {
            if let Some(split_key) =
                self.approximate_middle_for_load_key_range(tablet, region, &start_key, &end_key)
            {
                info!(
                    "load split fallback to approximate middle in key range";
                    "region_id" => region_id,
                    "start_key" => log_wrappers::Value::key(&start_key),
                    "end_key" => log_wrappers::Value::key(&end_key),
                    "split_key" => log_wrappers::Value::key(&split_key),
                );
                split_keys.push(split_key);
            }
        }

        if !split_keys.is_empty() {
            // Notify peer that if the region is truly splitable.
            // If it's truly splitable, then skip_split_check should be false;
            self.router
                .update_approximate_size(region.get_id(), None, Some(true));
            self.router
                .update_approximate_keys(region.get_id(), None, Some(true));

            let region_epoch = region.get_region_epoch().clone();
            let source = match reason {
                SplitReason::Size => "split_checker_by_size",
                SplitReason::Load => "split_checker_by_load",
                _ => "split_checker_by_admin",
            };
            self.router
                .ask_split(region_id, region_epoch, split_keys, source.into());
            CHECK_SPILT_COUNTER.success.inc();
        } else {
            debug!(
                "no need to send, split key not found";
                "region_id" => region_id,
            );

            CHECK_SPILT_COUNTER.ignore.inc();
        }
    }

    /// Picks a load-split fallback key from approximate middle within a key
    /// range.
    ///
    /// The candidate is normalized with the same timestamp-stripping behavior
    /// as SplitObserver before boundary and region-validity checks.
    fn approximate_middle_for_load_key_range(
        &self,
        tablet: &EK,
        region: &Region,
        start_key: &[u8],
        end_key: &[u8],
    ) -> Option<Vec<u8>> {
        let approximate_middle = match get_region_approximate_middle_in_range(
            tablet,
            region,
            Some(start_key),
            Some(end_key),
        ) {
            Ok(Some(key)) => Some(key),
            Ok(None) => {
                // The range sits entirely within a single compacted SST with no
                // range-property index key inside it.  Fall through to iterator
                // fallback below.
                None
            }
            Err(e) => {
                // Range sizes are derived from discrete property offsets, so
                // both bounds can map to the same offset (yielding "all CFs are
                // empty") even when physical keys exist between them.  Log the
                // error and let the bounded iterator handle this outcome.
                error!(%e;
                    "failed to get approximate middle in key range, trying iterator fallback";
                    "region_id" => region.get_id(),
                    "start_key" => log_wrappers::Value::key(start_key),
                    "end_key" => log_wrappers::Value::key(end_key),
                );
                None
            }
        };

        // Try to validate the property-based candidate if we got one.
        if let Some(ref candidate) = approximate_middle {
            let range_start = keys::origin_key(start_key);
            let range_end = keys::origin_end_key(end_key);

            // Normalize (strip timestamp), boundary-check, and region-validate
            // with the same rule SplitObserver applies, so the candidate won't
            // become invalid after timestamp stripping.
            if let Some(split_key) = normalized_split_key_in_range(
                keys::origin_key(candidate),
                range_start,
                range_end,
                region,
            ) {
                return Some(split_key);
            }

            // The property candidate is unusable (collapsed to a boundary or
            // failed region-validity checks).  A later interior key may still
            // exist and be visible to the bounded iterator, so fall through.
            debug!(
                "property candidate unusable, trying iterator fallback";
                "region_id" => region.get_id(),
                "start_key" => log_wrappers::Value::key(range_start),
                "end_key" => log_wrappers::Value::key(range_end),
                "candidate" => log_wrappers::Value::key(candidate),
            );
        }

        // Fallback: bounded iterator scan to find an actual midpoint key.
        // scan_middle_in_range normalizes, boundary-checks, region-validates,
        // and deduplicates every candidate itself, returning a ready-to-use
        // split key in origin-key encoding.
        self.scan_middle_in_range(tablet, region, start_key, end_key)
    }

    /// Scans up to `MAX_SCAN_KEYS` keys across all large CFs in
    /// `[start_key, end_key)` and returns a middle logical user key as a
    /// candidate split point, normalized to origin-key encoding.
    ///
    /// Used as a fallback when the range-property index has no usable entry
    /// strictly inside the range (e.g. narrow hot range fully contained in a
    /// single compacted SST).  Scanning LARGE_CFS mirrors
    /// `get_range_approximate_split_keys` so the result is consistent even when
    /// data lives only in CF_WRITE (short-value inline writes).
    ///
    /// The merged iterator yields physical MVCC versions, so several entries
    /// can share one logical user key and multiple leading versions can
    /// collapse onto the range start after timestamp stripping.  Every
    /// candidate is therefore normalized, boundary-checked, region-validated,
    /// and deduplicated *before* the midpoint is chosen, so the fallback never
    /// selects an invalid boundary version and gives up while a valid interior
    /// user key still exists.
    ///
    /// The scan is bounded by the number of *distinct logical user keys*
    /// examined (`MAX_SCAN_KEYS`), not by the number of physical entries.
    /// Counting physical entries would let a boundary key with many MVCC
    /// versions exhaust the budget before a valid interior key is reached,
    /// leaving the range unsplit.  A separate, much larger physical ceiling
    /// (`MAX_SCAN_PHYSICAL_KEYS`) guards against pathological single keys with
    /// an enormous version count so total work stays bounded either way.
    fn scan_middle_in_range(
        &self,
        tablet: &EK,
        region: &Region,
        start_key: &[u8],
        end_key: &[u8],
    ) -> Option<Vec<u8>> {
        // Budget of distinct logical user keys to consider as split candidates.
        const MAX_SCAN_KEYS: usize = 1024;
        // Hard ceiling on physical entries so a single key with an extreme
        // number of MVCC versions cannot cause an unbounded scan.
        const MAX_SCAN_PHYSICAL_KEYS: usize = 1024 * 1024;
        let mut iter = match MergedIterator::<<EK as Iterable>::Iterator>::new(
            tablet, LARGE_CFS, start_key, end_key, false,
        ) {
            Ok(it) => it,
            Err(e) => {
                error!(%e;
                    "failed to create iterator for load split fallback scan";
                    "region_id" => region.get_id(),
                    "start_key" => log_wrappers::Value::key(start_key),
                    "end_key" => log_wrappers::Value::key(end_key),
                );
                return None;
            }
        };

        let range_start = keys::origin_key(start_key);
        let range_end = keys::origin_end_key(end_key);

        let mut candidates: Vec<Vec<u8>> = Vec::new();
        // Tracks the most recent distinct logical user key seen, so different
        // MVCC versions of one key are collapsed and counted once.
        let mut last_seen_key: Option<Vec<u8>> = None;
        let mut logical_keys = 0;
        let mut physical_keys = 0;
        while let Some(e) = iter.next() {
            physical_keys += 1;
            // Normalize each entry the same way SplitObserver does, so a
            // candidate cannot become an invalid boundary after timestamp
            // stripping.
            let normalized = strip_timestamp_if_exists(keys::origin_key(e.key()).to_vec());

            // Only advance the logical-key budget when the normalized key
            // changes; the merged iterator returns versions of one key
            // consecutively, so this collapses all its MVCC versions into a
            // single logical key.  Applying the bound here (rather than per
            // physical entry) ensures a boundary key with many versions cannot
            // exhaust the budget before a valid interior key is reached.
            let is_new_logical_key = last_seen_key.as_deref() != Some(normalized.as_slice());
            if is_new_logical_key {
                if logical_keys >= MAX_SCAN_KEYS {
                    break;
                }
                logical_keys += 1;
                last_seen_key = Some(normalized.clone());

                // Keep only candidates that stay strictly inside the range and
                // are valid region split points.  Skipping invalid boundary
                // versions here (rather than only inspecting the middle
                // physical entry) ensures a valid interior key is still
                // selectable.
                if let Some(split_key) =
                    normalized_split_key_in_range(&normalized, range_start, range_end, region)
                {
                    candidates.push(split_key);
                }
            }

            if physical_keys >= MAX_SCAN_PHYSICAL_KEYS {
                break;
            }
        }

        if candidates.is_empty() {
            return None;
        }
        Some(candidates.swap_remove(candidates.len() / 2))
    }

    /// Gets the split keys by scanning the range.
    /// bucket_ranges: specify the ranges to generate buckets.
    ///                If none, generate buckets for the whole region.
    ///                If it's Some(vec![]), skip generating buckets.
    fn scan_split_keys(
        &self,
        host: &mut SplitCheckerHost<'_, EK>,
        tablet: &EK,
        region: &Region,
        is_key_range: bool,
        start_key: &[u8],
        end_key: &[u8],
        bucket_ranges: Option<Vec<BucketRange>>,
    ) -> Result<Vec<Vec<u8>>> {
        fail::fail_point!("scan_split_keys");
        let timer = CHECK_SPILT_HISTOGRAM.start_coarse_timer();
        let mut buckets = Vec::new();
        let mut bucket = Bucket::default();
        let empty_bucket = vec![];
        let (mut skip_check_bucket, bucket_range_list) =
            if let Some(ref bucket_range_list) = bucket_ranges {
                (
                    bucket_range_list.is_empty() || !host.enable_region_bucket(),
                    bucket_range_list,
                )
            } else {
                (!host.enable_region_bucket(), &empty_bucket)
            };
        let mut split_keys = vec![];

        MergedIterator::<<EK as Iterable>::Iterator>::new(
            tablet, LARGE_CFS, start_key, end_key, false,
        )
        .map(|mut iter| {
            let mut size = 0;
            let mut keys = 0;
            let mut bucket_size: u64 = 0;
            let mut bucket_range_idx = 0;
            let mut skip_on_kv = false;
            while let Some(e) = iter.next() {
                if skip_on_kv && skip_check_bucket {
                    split_keys = host.split_keys();
                    return;
                }
                if !skip_on_kv && host.on_kv(region, &e) {
                    skip_on_kv = true;
                }
                size += e.entry_size() as u64;
                keys += 1;
                if !skip_check_bucket {
                    let origin_key = keys::origin_key(e.key());
                    // generate buckets for the whole region,
                    // skip checking bucket range
                    if bucket_range_list.is_empty() {
                        bucket_size += e.entry_size() as u64;
                        if bucket_size >= host.region_bucket_size() {
                            bucket.keys.push(origin_key.to_vec());
                            bucket.size += bucket_size;
                            bucket_size = 0;
                        }
                    } else {
                        // find proper bucket range that covers e.key
                        while bucket_range_idx < bucket_range_list.len()
                            && origin_key >= bucket_range_list[bucket_range_idx].1.as_slice()
                            && !bucket_range_list[bucket_range_idx].1.is_empty()
                        {
                            bucket_range_idx += 1;
                            bucket_size = 0;
                            if buckets.len() < bucket_range_idx {
                                buckets.push(bucket);
                                bucket = Bucket::default();
                            }
                        }
                        if bucket_range_idx == bucket_range_list.len() {
                            skip_check_bucket = true;
                        } else if origin_key >= bucket_range_list[bucket_range_idx].0.as_slice() {
                            // e.key() is between bucket_range_list[bucket_range_idx].0,
                            // bucket_range_list[bucket_range_idx].1
                            bucket_size += e.entry_size() as u64;
                            if bucket_size >= host.region_bucket_size() {
                                bucket.keys.push(origin_key.to_vec());
                                bucket.size += bucket_size;
                                bucket_size = 0;
                            }
                        }
                    }
                }
            }

            if buckets.len() < bucket_range_list.len()
                || bucket_range_list.is_empty() && !skip_check_bucket
            {
                buckets.push(bucket);
                // in case some range's data in bucket_range_list is deleted
                if buckets.len() < bucket_range_list.len() {
                    let mut deleted_buckets =
                        vec![Bucket::default(); bucket_range_list.len() - buckets.len()];
                    buckets.append(&mut deleted_buckets);
                }
                if !bucket_range_list.is_empty() {
                    assert_eq!(buckets.len(), bucket_range_list.len());
                }
            }

            split_keys = host.split_keys();

            // if we scan the whole range, we can update approximate size and keys with
            // accurate value.
            if is_key_range {
                return;
            }
            info!(
                "update approximate size and keys with accurate value";
                "region_id" => region.get_id(),
                "size" => size,
                "keys" => keys,
                "bucket_count" => buckets.len(),
                "bucket_size" => bucket_size,
            );

            self.router.update_approximate_size(
                region.get_id(),
                Some(size),
                Some(!split_keys.is_empty()),
            );
            self.router.update_approximate_keys(
                region.get_id(),
                Some(keys),
                Some(!split_keys.is_empty()),
            );
        })?;

        if host.enable_region_bucket() {
            let ranges = bucket_ranges.clone().unwrap_or_else(|| {
                vec![BucketRange(
                    region.get_start_key().to_vec(),
                    region.get_end_key().to_vec(),
                )]
            });
            self.on_buckets_created(&mut buckets, region, &ranges);
            self.refresh_region_buckets(buckets, region, bucket_ranges);
        }
        timer.observe_duration();

        Ok(split_keys)
    }

    fn on_compaction_finished(&self, event: EK::CompactedEvent, region_split_check_diff: u64) {
        if self.region_info_provider.is_none()
            || event.is_size_declining_trivial(region_split_check_diff)
        {
            return;
        }

        let output_level_str = event.output_level_label();
        COMPACTION_DECLINED_BYTES
            .with_label_values(&[&output_level_str])
            .observe(event.total_bytes_declined() as f64);

        let mut region_declined_bytes = {
            // Get the target regions and convert the corresponding ranges into
            // the target format. Then, calculate the influenced ranges.
            //
            // The event carries encoded keys while the provider is indexed by
            // Region boundaries, so the prefix must be stripped for the lookup.
            // `calc_ranges_declined_bytes` still works on encoded keys.
            let (start_key, end_key) = event.get_key_range();
            let regions = origin_key_range(&start_key, &end_key).and_then(|(start, end)| {
                let provider = self.region_info_provider.as_ref().unwrap();
                provider.get_regions_in_range(start, end).ok()
            });
            if let Some(regions) = regions {
                let mut ranges = BTreeMap::<Vec<u8>, u64>::new();
                regions.iter().for_each(|r| {
                    ranges.insert(keys::enc_end_key(r), r.id);
                });
                // region_split_check_diff / 16 is an experienced value.
                event.calc_ranges_declined_bytes(&ranges, region_split_check_diff / 16)
            } else {
                vec![]
            }
        };

        COMPACTION_RELATED_REGION_COUNT
            .with_label_values(&[&output_level_str])
            .observe(region_declined_bytes.len() as f64);

        for (region_id, declined_bytes) in region_declined_bytes.drain(..) {
            self.router
                .update_compaction_declined_bytes(region_id, declined_bytes);
        }
    }

    fn change_cfg(&mut self, change: ConfigChange) {
        if let Err(e) = self.coprocessor.cfg.update(change.clone()) {
            error!("update split check config failed"; "err" => ?e);
            return;
        };
        info!(
            "split check config updated";
            "change" => ?change
        );
    }
}

impl<EK, S> Runnable for Runner<EK, S>
where
    EK: KvEngine,
    S: StoreHandle,
{
    type Task = Task<EK>;
    fn run(&mut self, task: Task<EK>) {
        let _io_type_guard = WithIoType::new(IoType::LoadBalance);
        match task {
            Task::SplitCheckTask {
                region,
                start_key,
                end_key,
                split_reason,
                policy,
                bucket_ranges,
            } => self.check_split_and_bucket(
                &region,
                start_key,
                end_key,
                split_reason,
                policy,
                bucket_ranges,
            ),
            Task::ChangeConfig(c) => self.change_cfg(c),
            Task::ApproximateBuckets(region) => {
                if self.coprocessor.cfg.enable_region_bucket() {
                    let mut cached;
                    let tablet = match &self.engine {
                        Either::Left(e) => e,
                        Either::Right(r) => match r.get(region.get_id()) {
                            Some(c) => {
                                cached = Some(c);
                                match cached.as_mut().unwrap().latest() {
                                    Some(t) => t,
                                    None => return,
                                }
                            }
                            None => return,
                        },
                    };
                    let mut host = self.coprocessor.new_split_checker_host(
                        &region,
                        tablet,
                        // Only estimates and refreshes region bucket information.
                        // No split keys are generated and no split is triggered.
                        // Treated as an Admin operation.
                        SplitReason::Admin,
                        CheckPolicy::Approximate,
                    );
                    if let Err(e) = self.approximate_check_bucket(tablet, &region, &mut host, None)
                    {
                        error!(%e;
                            "approximate_check_bucket failed";
                            "region_id" => region.get_id(),
                        );
                    }
                }
            }
            Task::CompactedEvent {
                event,
                region_split_check_diff,
            } => self.on_compaction_finished(event, region_split_check_diff),
            #[cfg(any(test, feature = "testexport"))]
            Task::Validate(f) => f(&self.coprocessor.cfg),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Mutex, mpsc};

    use engine_test::{
        ctor::{CfOptions, DbOptions},
        kv::KvTestEngine,
    };
    use engine_traits::{
        ALL_CFS, CF_DEFAULT, CompactExt, ManualCompactionOptions, MiscExt, Range,
        RangePropertiesExt, SyncMutable,
    };
    use tempfile::TempDir;
    use tikv_util::config::ReadableSize;

    use super::*;
    use crate::{
        coprocessor::{
            BoxSplitCheckObserver, Coprocessor, ObserverContext, SplitCheckObserver,
            dispatcher::SchedTask, region_info_accessor::MockRegionInfoProvider,
        },
        store::{SplitValidator, peer::SplitCheckTrigger},
    };

    #[derive(Clone)]
    struct AssertSplitCheckEnabled(SplitValidator);

    impl Coprocessor for AssertSplitCheckEnabled {}

    impl SplitCheckObserver<KvTestEngine> for AssertSplitCheckEnabled {
        fn add_checker(
            &self,
            ctx: &mut ObserverContext<'_>,
            host: &mut SplitCheckerHost<'_, KvTestEngine>,
            _: &KvTestEngine,
            _: CheckPolicy,
        ) {
            assert!(
                host.split_reason() == SplitReason::Admin
                    || !self.0.is_disabled(ctx.region().get_id())
            );
        }
    }

    fn put_split_check_data(engine: &KvTestEngine, start: usize, end: usize) {
        for i in start..end {
            let key = keys::data_key(format!("{i:04}").as_bytes());
            engine.put_cf(CF_WRITE, &key, &key).unwrap();
            if i % 10 == 9 {
                engine.flush_cf(CF_WRITE, true).unwrap();
            }
        }
    }

    fn check_disabled_result(
        rx: &mpsc::Receiver<SchedTask>,
        trigger: &mut SplitCheckTrigger,
        splitable: [bool; 2],
        buckets_enabled: bool,
    ) -> (u64, u64) {
        let (mut size, mut keys, mut buckets) = (None, None, false);
        // Model a scheduled tick and its responses. Oversized Regions must keep
        // checking even without writes, so enabling or expiry can resume splits.
        trigger.post_triggered();
        let was_skippable = trigger.should_skip(u64::MAX);
        for task in rx.try_iter() {
            match task {
                SchedTask::UpdateApproximateSize {
                    size: value,
                    splitable: flag,
                    ..
                } => {
                    assert_eq!(flag, splitable[0].then_some(true));
                    trigger.on_approximate_region_size(value, flag);
                    size = value;
                }
                SchedTask::UpdateApproximateKeys {
                    keys: value,
                    splitable: flag,
                    ..
                } => {
                    assert_eq!(flag, splitable[1].then_some(true));
                    trigger.on_approximate_region_keys(value, flag);
                    keys = value;
                }
                SchedTask::RefreshRegionBuckets { buckets: value, .. } => {
                    assert!(!value.is_empty());
                    for bucket in value {
                        assert!(bucket.keys.windows(2).all(|w| w[0] < w[1]));
                    }
                    buckets = true;
                }
                task => panic!("unexpected disabled split check result: {task:?}"),
            }
        }
        assert_eq!(buckets, buckets_enabled);
        trigger.post_triggered();
        assert_eq!(
            trigger.should_skip(u64::MAX),
            was_skippable && !splitable.contains(&true)
        );
        (size.unwrap(), keys.unwrap())
    }

    #[test]
    fn test_compaction_finished_notifies_compacted_regions() {
        use engine_rocks::{
            CompactedEventSender, CompactionListener, RangePropertiesCollectorFactory,
            RocksCfOptions, RocksCompactedEvent, RocksDbOptions, util::new_engine_opt,
        };

        struct Sender(Mutex<mpsc::Sender<RocksCompactedEvent>>);

        impl CompactedEventSender for Sender {
            fn send(&self, event: RocksCompactedEvent) {
                self.0.lock().unwrap().send(event).unwrap();
            }
        }

        let (event_tx, event_rx) = mpsc::channel();
        let mut db_opt = RocksDbOptions::default();
        db_opt.add_event_listener(CompactionListener::new(
            Arc::new(Sender(Mutex::new(event_tx))),
            None,
        ));
        let mut cf_opt = RocksCfOptions::default();
        cf_opt.set_disable_auto_compactions(true);
        cf_opt.add_table_properties_collector_factory(
            "tikv.range-properties-collector",
            RangePropertiesCollectorFactory {
                prop_size_index_distance: 1024,
                prop_keys_index_distance: 1,
            },
        );
        let path = TempDir::new().unwrap();
        let engine = new_engine_opt(
            path.path().to_str().unwrap(),
            db_opt,
            vec![(CF_DEFAULT, cf_opt)],
        )
        .unwrap();

        // Like table and index keys, these boundaries sort before the data
        // prefix 'z'.
        let boundaries: [&[u8]; 5] = [b"", b"t1", b"t2", b"t3", b""];
        let regions = boundaries
            .windows(2)
            .zip(1..)
            .map(|(range, id)| {
                let mut region = Region::default();
                region.set_id(id);
                region.set_start_key(range[0].to_vec());
                region.set_end_key(range[1].to_vec());
                region.mut_peers().push(Default::default());
                region
            })
            .collect();
        let (tx, rx) = mpsc::sync_channel(100);
        let runner = Runner::new(
            engine.clone(),
            tx.clone(),
            CoprocessorHost::new(tx, Config::default()),
            Some(Arc::new(MockRegionInfoProvider::new(regions))),
        );

        // Compacts all files and returns the Regions notified about it.
        let compact = || {
            engine.flush_cf(CF_DEFAULT, true).unwrap();
            engine
                .compact_range_cf(
                    CF_DEFAULT,
                    None,
                    None,
                    ManualCompactionOptions::new(true, 1, true),
                )
                .unwrap();
            for event in event_rx.try_iter() {
                runner.on_compaction_finished(event, 16 * 1024);
            }
            rx.try_iter()
                .map(|task| match task {
                    SchedTask::UpdateCompactionDeclinedBytes { region_id, bytes } => {
                        // Each Region only accounts for its own data.
                        assert!(
                            (64 * 1024..96 * 1024).contains(&bytes),
                            "region {region_id} declined {bytes}, expected about 64 KiB"
                        );
                        region_id
                    }
                    task => panic!("unexpected compaction result: {task:?}"),
                })
                .collect::<Vec<_>>()
        };
        // Random, so that compression does not shrink it.
        let value = |len: usize| (0..len).map(|_| rand::random()).collect::<Vec<u8>>();
        // Writes and then deletes 64 KiB per prefix.
        let reclaim = |prefixes: &[&str]| {
            for delete in [false, true] {
                for prefix in prefixes {
                    for i in 0..64 {
                        let key = keys::data_key(format!("{prefix}{i:04}").as_bytes());
                        if delete {
                            engine.delete(&key).unwrap();
                        } else {
                            engine.put(&key, &value(1024)).unwrap();
                        }
                    }
                }
                engine.flush_cf(CF_DEFAULT, true).unwrap();
            }
            compact()
        };

        assert_eq!(reclaim(&["t1", "t2"]), [2, 3]);
        assert_eq!(reclaim(&["a", "t3"]), [1, 4]);

        // A local key in the same file must not hide the data keys after it.
        engine.put(keys::STORE_IDENT_KEY, b"ident").unwrap();
        assert_eq!(reclaim(&["t2"]), [3]);

        // The last compacted key is the start key of a Region.
        let start_key = keys::data_key(b"t2");
        engine.put(&keys::data_key(b"a"), b"v").unwrap();
        engine.put(&start_key, &value(64 * 1024)).unwrap();
        engine.flush_cf(CF_DEFAULT, true).unwrap();
        engine.delete(&start_key).unwrap();
        assert_eq!(compact(), [3]);
    }

    #[test]
    fn test_origin_key_range() {
        let range = |start: &'static [u8], end: &'static [u8]| origin_key_range(start, end);
        let empty: &[u8] = b"";

        assert_eq!(range(b"zt1", b"zt2"), Some((&b"t1"[..], &b"t2"[..])));
        assert_eq!(range(b"zt1", b"zt1"), Some((&b"t1"[..], &b"t1"[..])));
        // Ends outside the data range are unbounded.
        assert_eq!(range(b"\x01\x01", b"zt2"), Some((empty, &b"t2"[..])));
        assert_eq!(range(b"zt1", b"{"), Some((&b"t1"[..], empty)));
        assert_eq!(range(b"\x01\x01", b"{"), Some((empty, empty)));
        // No data key at all.
        assert_eq!(range(b"\x01\x01", b"\x01\x02"), None);
        assert_eq!(range(b"{", b"{a"), None);
    }

    #[test]
    fn test_disabled_split_check_preserves_split_hints() {
        for expire in [false, true] {
            let path = TempDir::new().unwrap();
            let engine =
                engine_test::kv::new_engine(path.path().to_str().unwrap(), ALL_CFS).unwrap();
            let cfg = Config {
                region_max_size: Some(ReadableSize(64 * 1024)),
                region_split_size: Some(ReadableSize(32 * 1024)),
                region_max_keys: Some(1_000_000),
                region_split_keys: Some(500_000),
                batch_split_limit: 64,
                enable_region_bucket: Some(false),
                ..Default::default()
            };
            let max_size = cfg.region_max_size().0;
            let (tx, rx) = mpsc::sync_channel(100);
            let host = CoprocessorHost::new(tx.clone(), cfg);
            let validator = host.split_validator.clone();
            let mut runner = Runner::new(engine.clone(), tx, host, None);
            let mut region = Region::default();
            region.set_id(1);
            region.set_start_key(b"a".to_vec());
            region.set_end_key(b"b".to_vec());
            region.mut_peers().push(Default::default());
            for i in 0..64 {
                engine
                    .put_cf(
                        CF_WRITE,
                        &keys::data_key(format!("a{i:04}").as_bytes()),
                        &[1; 4096],
                    )
                    .unwrap();
            }
            let mut trigger = SplitCheckTrigger::default();
            let mut check_tick = |trigger: &mut SplitCheckTrigger| {
                assert!(!trigger.should_skip(u64::MAX));
                let task = Task::split_check(region.clone(), true, CheckPolicy::Scan, None);
                trigger.post_triggered();
                runner.run(task);
                let results: Vec<_> = rx.try_iter().collect();
                for task in &results {
                    match task {
                        SchedTask::UpdateApproximateSize {
                            size, splitable, ..
                        } => trigger.on_approximate_region_size(*size, *splitable),
                        SchedTask::UpdateApproximateKeys {
                            keys, splitable, ..
                        } => trigger.on_approximate_region_keys(*keys, *splitable),
                        SchedTask::AskSplit { .. } => {}
                        task => panic!("unexpected split check result: {task:?}"),
                    }
                }
                results
            };

            // A full scan establishes both retry hints before disabling splits.
            let results = check_tick(&mut trigger);
            assert!(
                results
                    .iter()
                    .any(|task| matches!(task, SchedTask::AskSplit { .. }))
            );
            assert!(trigger.approximate_size.unwrap() > max_size);
            assert!(!trigger.should_skip(u64::MAX));

            // The final SST sample is outside the Region, underestimating its
            // unchanged data. Disabled refreshes must not erase the scan hints.
            validator.disable(region.get_id());
            let outside_key = keys::data_key(b"z");
            engine.put_cf(CF_WRITE, &outside_key, b"v").unwrap();
            engine.flush_cf(CF_WRITE, true).unwrap();
            let estimate = get_region_approximate_size(&engine, &region, 0).unwrap();
            assert!(estimate < max_size);
            for _ in 0..2 {
                let results = check_tick(&mut trigger);
                assert!(results.iter().any(|task| matches!(
                    task,
                    SchedTask::UpdateApproximateSize {
                        size: Some(size), splitable: None, ..
                    } if *size == estimate
                )));
                assert!(results.iter().any(|task| matches!(
                    task,
                    SchedTask::UpdateApproximateKeys {
                        keys: Some(_),
                        splitable: None,
                        ..
                    }
                )));
                assert!(
                    !results
                        .iter()
                        .any(|task| matches!(task, SchedTask::AskSplit { .. }))
                );
                assert!(!trigger.should_skip(u64::MAX));
            }

            // Rebuild SST properties without changing the Region's data or
            // delivering a compaction notification to the trigger.
            engine.delete_cf(CF_WRITE, &outside_key).unwrap();
            engine.flush_cf(CF_WRITE, true).unwrap();
            engine
                .compact_range_cf(
                    CF_WRITE,
                    None,
                    None,
                    ManualCompactionOptions::new(true, 1, true),
                )
                .unwrap();
            assert!(get_region_approximate_size(&engine, &region, 0).unwrap() >= max_size);
            if expire {
                validator.expire_for_test(region.get_id());
            } else {
                validator.enable(region.get_id());
            }
            // Accurate estimates install the ordinary checker on the next idle tick.
            let results = check_tick(&mut trigger);
            assert!(
                results
                    .iter()
                    .any(|task| matches!(task, SchedTask::AskSplit { .. }))
            );
        }
    }

    #[test]
    fn test_disabled_split_check() {
        for ((split_by_keys, buckets_enabled), policy) in [false, true]
            .into_iter()
            .cartesian_product([false, true])
            .cartesian_product([CheckPolicy::Scan, CheckPolicy::Approximate])
        {
            let path = TempDir::new().unwrap();
            let engine =
                engine_test::kv::new_engine(path.path().to_str().unwrap(), ALL_CFS).unwrap();
            let (max_size, max_keys) = if split_by_keys {
                (1_000_000, 15)
            } else {
                (100, 1_000_000)
            };
            let cfg = Config {
                region_max_size: Some(ReadableSize(max_size)),
                region_split_size: Some(ReadableSize(max_size * 3 / 5)),
                region_max_keys: Some(max_keys),
                region_split_keys: Some(max_keys * 2 / 3),
                batch_split_limit: 5,
                enable_region_bucket: Some(buckets_enabled),
                region_bucket_size: ReadableSize(40),
                ..Default::default()
            };
            let (tx, rx) = mpsc::sync_channel(100);
            let mut host = CoprocessorHost::new(tx.clone(), cfg);
            let validator = host.clone().split_validator;
            host.registry.register_split_check_observer(
                50,
                BoxSplitCheckObserver::new(AssertSplitCheckEnabled(validator.clone())),
            );
            let mut runner = Runner::new(engine.clone(), tx, host, None);
            let mut region = Region::default();
            region.set_id(1);
            region.mut_peers().push(Default::default());
            region.set_end_key(b"0040".to_vec());
            put_split_check_data(&engine, 0, 40);
            validator.disable(region.get_id());
            let mut trigger = SplitCheckTrigger::default();
            let splitable = [!split_by_keys, split_by_keys];
            for reason in [SplitReason::Size, SplitReason::Load] {
                runner.run(Task::split_check_key_range(
                    region.clone(),
                    (reason == SplitReason::Load).then(Vec::new),
                    (reason == SplitReason::Load).then(Vec::new),
                    reason,
                    policy,
                    None,
                ));
                check_disabled_result(&rx, &mut trigger, splitable, buckets_enabled);
            }
            runner.run(Task::split_check(region.clone(), true, policy, None));
            let (old_size, old_keys) =
                check_disabled_result(&rx, &mut trigger, splitable, buckets_enabled);
            put_split_check_data(&engine, 40, 60);
            // Model a merge extending the Region's range. Statistics
            // must include the source even without writes to the target.
            region.clear_end_key();
            runner.run(Task::split_check(region.clone(), true, policy, None));
            let (size, keys) = check_disabled_result(&rx, &mut trigger, splitable, buckets_enabled);
            assert!(size > old_size);
            assert!(keys > old_keys);
            let mut expect_split = |region: &Region, auto_split| {
                let policy = if auto_split {
                    policy
                } else {
                    CheckPolicy::Scan
                };
                runner.run(Task::split_check(region.clone(), auto_split, policy, None));
                assert!(rx.try_iter().any(|task| matches!(
                    task, SchedTask::AskSplit { region_id, .. } if region_id == region.get_id()
                )));
            };
            // Unrelated Regions and Admin splits remain allowed; enabling
            // and expiry must resume splitting without additional writes.
            let mut other_region = region.clone();
            other_region.set_id(2);
            expect_split(&other_region, true);
            expect_split(&region, false);
            validator.enable(region.get_id());
            expect_split(&region, true);
            validator.expire_for_test(region.get_id());
            expect_split(&region, true);

            // Low estimates preserve earlier hints, and an empty bucket
            // range list must not publish an empty bucket refresh.
            validator.disable(region.get_id());
            runner.coprocessor.cfg.region_max_size = Some(ReadableSize(u64::MAX / 10));
            runner.coprocessor.cfg.region_max_keys = Some(u64::MAX / 10);
            runner.run(Task::split_check(
                region.clone(),
                true,
                policy,
                Some(vec![]),
            ));
            check_disabled_result(&rx, &mut trigger, [false; 2], false);
            assert!(!trigger.should_skip(u64::MAX));
        }
    }

    #[test]
    fn test_disabled_table_split_check() {
        use tikv_util::codec::number::NumberEncoder;

        let path = TempDir::new().unwrap();
        let engine = engine_test::kv::new_engine(path.path().to_str().unwrap(), ALL_CFS).unwrap();
        let table_keys: Vec<_> = [1, 2]
            .into_iter()
            .map(|id| {
                let mut prefix = b"t".to_vec();
                prefix.encode_i64(id).unwrap();
                Key::from_raw(&prefix).into_encoded()
            })
            .collect();
        for table_id in [1, 2] {
            for handle in 0..20 {
                let key = tidb_query_datatype::codec::table::encode_row_key(table_id, handle);
                let key = keys::data_key(Key::from_raw(&key).as_encoded());
                engine.put_cf(CF_WRITE, &key, b"v").unwrap();
                if handle % 10 == 9 {
                    engine.flush_cf(CF_WRITE, true).unwrap();
                }
            }
        }
        engine.flush_cf(CF_WRITE, true).unwrap();
        let cfg = Config {
            split_region_on_table: true,
            enable_region_bucket: Some(false),
            ..Default::default()
        };
        let max_size = cfg.region_max_size().0;
        let max_keys = cfg.region_max_keys();
        let (tx, rx) = mpsc::sync_channel(100);
        let mut host = CoprocessorHost::new(tx.clone(), cfg);
        let validator = host.split_validator.clone();
        host.registry.register_split_check_observer(
            50,
            BoxSplitCheckObserver::new(AssertSplitCheckEnabled(validator.clone())),
        );
        let mut runner = Runner::new(engine, tx, host, None);
        let mut region = Region::default();
        region.set_id(1);
        region.mut_peers().push(Default::default());
        for (((start_in_table, buckets_enabled), prefer_approximate_bucket), expire) in
            [false, true]
                .into_iter()
                .cartesian_product([false, true])
                .cartesian_product([false, true])
                .cartesian_product([false, true])
        {
            region.set_start_key(if start_in_table {
                table_keys[0].clone()
            } else {
                Vec::new()
            });
            runner.coprocessor.cfg.enable_region_bucket = Some(buckets_enabled);
            runner.coprocessor.cfg.prefer_approximate_bucket = prefer_approximate_bucket;
            runner.coprocessor.cfg.region_bucket_size = ReadableSize(1);
            validator.disable(region.get_id());
            let mut trigger = SplitCheckTrigger::default();
            for _ in 0..3 {
                assert!(!trigger.should_skip(u64::MAX));
                runner.run(Task::split_check(
                    region.clone(),
                    true,
                    CheckPolicy::Scan,
                    None,
                ));
                let (size, keys) =
                    check_disabled_result(&rx, &mut trigger, [true, false], buckets_enabled);
                assert!(size < max_size);
                assert!(keys < max_keys);
            }
            if expire {
                validator.expire_for_test(region.get_id());
            } else {
                validator.enable(region.get_id());
            }
            // No writes or other events reset the trigger before recovery.
            assert!(!trigger.should_skip(u64::MAX));
            runner.run(Task::split_check(
                region.clone(),
                true,
                CheckPolicy::Scan,
                None,
            ));
            assert!(rx.try_iter().any(|task| matches!(
                task,
                SchedTask::AskSplit { split_keys, .. }
                    if split_keys == vec![table_keys[usize::from(start_in_table)].clone()]
            )));
        }

        // An in-table Region cannot split at a table boundary. Once the
        // disable state is gone, normal checks must clear the retry hint.
        region.set_start_key(table_keys[0].clone());
        let end_key = tidb_query_datatype::codec::table::encode_row_key(1, i64::MAX);
        region.set_end_key(Key::from_raw(&end_key).into_encoded());
        for ((buckets_enabled, prefer_approximate_bucket), expire) in [false, true]
            .into_iter()
            .cartesian_product([false, true])
            .cartesian_product([false, true])
        {
            runner.coprocessor.cfg.enable_region_bucket = Some(buckets_enabled);
            runner.coprocessor.cfg.prefer_approximate_bucket = prefer_approximate_bucket;
            runner.coprocessor.cfg.region_bucket_size = ReadableSize(1);
            validator.disable(region.get_id());
            let mut trigger = SplitCheckTrigger::default();
            runner.run(Task::split_check(
                region.clone(),
                true,
                CheckPolicy::Scan,
                None,
            ));
            let (size, keys) =
                check_disabled_result(&rx, &mut trigger, [true, false], buckets_enabled);
            assert!(size >= 2 * runner.coprocessor.cfg.region_bucket_size.0);
            assert!(size < max_size);
            assert!(keys < max_keys);
            if expire {
                validator.expire_for_test(region.get_id());
            } else {
                validator.enable(region.get_id());
            }
            assert!(!trigger.should_skip(u64::MAX));
            runner.run(Task::split_check(
                region.clone(),
                true,
                CheckPolicy::Scan,
                None,
            ));
            trigger.post_triggered();
            let mut refreshed_buckets = false;
            for task in rx.try_iter() {
                match task {
                    SchedTask::UpdateApproximateSize {
                        size, splitable, ..
                    } => {
                        trigger.on_approximate_region_size(size, splitable);
                    }
                    SchedTask::UpdateApproximateKeys {
                        keys, splitable, ..
                    } => {
                        trigger.on_approximate_region_keys(keys, splitable);
                    }
                    SchedTask::RefreshRegionBuckets { .. } => {
                        refreshed_buckets = true;
                    }
                    task => panic!("unexpected in-table split check result: {task:?}"),
                }
            }
            assert_eq!(refreshed_buckets, buckets_enabled);
            trigger.post_triggered();
            assert!(trigger.should_skip(u64::MAX));
        }
    }

    #[test]
    fn test_disabled_split_check_skips_buckets_for_small_region() {
        let path = TempDir::new().unwrap();
        let engine = engine_test::kv::new_engine(path.path().to_str().unwrap(), ALL_CFS).unwrap();
        let cfg = Config {
            enable_region_bucket: Some(true),
            region_bucket_size: ReadableSize::mb(96),
            ..Default::default()
        };
        let (tx, rx) = mpsc::sync_channel(100);
        let host = CoprocessorHost::new(tx.clone(), cfg);
        let validator = host.split_validator.clone();
        let mut runner = Runner::new(engine.clone(), tx, host, None);
        let mut region = Region::default();
        region.set_id(1);
        region.mut_peers().push(Default::default());
        put_split_check_data(&engine, 0, 5);
        validator.disable(region.get_id());
        runner.run(Task::split_check(
            region,
            true,
            CheckPolicy::Approximate,
            None,
        ));
        let mut trigger = SplitCheckTrigger::default();
        check_disabled_result(&rx, &mut trigger, [false; 2], false);
    }

    #[test]
    fn test_disabled_split_check_with_unflushed_data() {
        for ((split_by_keys, buckets_enabled), expire) in [false, true]
            .into_iter()
            .cartesian_product([false, true])
            .cartesian_product([false, true])
        {
            let path = TempDir::new().unwrap();
            let engine =
                engine_test::kv::new_engine(path.path().to_str().unwrap(), ALL_CFS).unwrap();
            let (max_size, max_keys) = if split_by_keys {
                (1_000_000, 10)
            } else {
                (4096, 1_000_000)
            };
            let policy = if split_by_keys {
                CheckPolicy::Approximate
            } else {
                // Let the size observer select Approximate from the threshold.
                CheckPolicy::Scan
            };
            let mut cfg = Config {
                region_max_size: Some(ReadableSize(max_size)),
                region_split_size: Some(ReadableSize(max_size / 2)),
                region_max_keys: Some(max_keys),
                region_split_keys: Some(max_keys / 2),
                region_size_threshold_for_approximate: ReadableSize(8192),
                enable_region_bucket: Some(buckets_enabled),
                region_bucket_size: ReadableSize(1024),
                ..Default::default()
            };
            cfg.validate(false).unwrap();
            for i in 0..20 {
                let key = Key::from_raw(format!("{i:04}").as_bytes()).append_ts(1.into());
                engine
                    .put_cf(CF_WRITE, &keys::data_key(key.as_encoded()), &[0; 1024])
                    .unwrap();
            }
            let mut region = Region::default();
            region.set_id(1);
            region.mut_peers().push(Default::default());
            // Memtable bytes count towards the split threshold, but there are
            // no SST properties from which to choose an approximate split key.
            let start = keys::enc_start_key(&region);
            let end = keys::enc_end_key(&region);
            assert!(
                engine
                    .get_range_approximate_split_keys(Range::new(&start, &end), 1)
                    .unwrap()
                    .is_empty()
            );
            let (tx, rx) = mpsc::sync_channel(100);
            let host = CoprocessorHost::new(tx.clone(), cfg);
            let validator = host.split_validator.clone();
            let mut runner = Runner::new(engine.clone(), tx, host, None);
            let mut trigger = SplitCheckTrigger::default();
            validator.disable(region.get_id());
            runner.run(Task::split_check(region.clone(), true, policy, None));
            check_disabled_result(
                &rx,
                &mut trigger,
                [!split_by_keys, split_by_keys],
                buckets_enabled,
            );
            if expire {
                validator.expire_for_test(region.get_id());
            } else {
                validator.enable(region.get_id());
            }
            // Two idle checks must retain retry eligibility. A subsequent flush
            // makes split keys available without any additional logical writes.
            for flushed in [false, false, true] {
                assert!(!trigger.should_skip(u64::MAX));
                if flushed {
                    engine.flush_cf(CF_WRITE, true).unwrap();
                }
                trigger.post_triggered();
                runner.run(Task::split_check(region.clone(), true, policy, None));
                let mut asked_split = false;
                for task in rx.try_iter() {
                    match task {
                        SchedTask::UpdateApproximateSize {
                            size, splitable, ..
                        } => {
                            trigger.on_approximate_region_size(size, splitable);
                        }
                        SchedTask::UpdateApproximateKeys {
                            keys, splitable, ..
                        } => {
                            trigger.on_approximate_region_keys(keys, splitable);
                        }
                        SchedTask::AskSplit { .. } => asked_split = true,
                        SchedTask::RefreshRegionBuckets { .. } => {}
                        task => panic!("unexpected split check result: {task:?}"),
                    }
                }
                assert_eq!(asked_split, flushed);
                assert!(
                    !trigger.should_skip(u64::MAX),
                    "lost retry eligibility: split_by_keys={split_by_keys}, buckets={buckets_enabled}, expire={expire}"
                );
            }
        }
    }

    #[test]
    fn test_disabled_split_check_without_range_properties() {
        let path = TempDir::new().unwrap();
        let mut cf_opts = CfOptions::new();
        cf_opts.set_no_range_properties(true);
        let engine = engine_test::kv::new_engine_opt(
            path.path().to_str().unwrap(),
            DbOptions::default(),
            ALL_CFS.iter().map(|cf| (*cf, cf_opts.clone())).collect(),
        )
        .unwrap();
        put_split_check_data(&engine, 0, 40);
        let (tx, rx) = mpsc::sync_channel(100);
        let cfg = Config {
            region_max_size: Some(ReadableSize(100)),
            region_split_size: Some(ReadableSize(60)),
            enable_region_bucket: Some(true),
            region_bucket_size: ReadableSize(40),
            ..Default::default()
        };
        let mut host = CoprocessorHost::new(tx.clone(), cfg);
        host.registry.register_split_check_observer(
            50,
            BoxSplitCheckObserver::new(AssertSplitCheckEnabled(host.split_validator.clone())),
        );
        let mut region = Region::default();
        region.set_id(1);
        region.mut_peers().push(Default::default());
        host.split_validator.disable(region.get_id());
        let mut runner = Runner::new(engine.clone(), tx, host, None);
        get_region_approximate_size(&engine, &region, 0).unwrap_err();
        for _ in 0..3 {
            runner.run(Task::split_check(
                region.clone(),
                true,
                CheckPolicy::Scan,
                None,
            ));
            let tasks: Vec<_> = rx.try_iter().collect();
            assert!(tasks.iter().any(|task| matches!(
                task,
                SchedTask::UpdateApproximateSize {
                    size: None,
                    splitable: Some(true),
                    ..
                }
            )));
            assert!(
                !tasks
                    .iter()
                    .any(|task| matches!(task, SchedTask::AskSplit { .. }))
            );
            assert!(
                !tasks
                    .iter()
                    .any(|task| matches!(task, SchedTask::RefreshRegionBuckets { .. }))
            );
        }
    }

    // create BucketStatsInfo include three keys: ["","100","200",""].
    fn mock_bucket_stats_info() -> BucketStatsInfo {
        let mut bucket_stats_info = BucketStatsInfo::default();
        let cfg = Config::default();
        let next_bucket_version = 1;
        let bucket_ranges = None;
        let mut region_epoch = RegionEpoch::default();
        region_epoch.set_conf_ver(1);
        region_epoch.set_version(1);
        let mut region = Region::default();
        region.set_id(1);

        let mut buckets = vec![];
        let mut bucket = Bucket::default();
        bucket.keys.push(vec![100]);
        bucket.keys.push(vec![200]);
        buckets.insert(0, bucket);

        let _ = bucket_stats_info.on_refresh_region_buckets(
            &cfg,
            next_bucket_version,
            buckets,
            region_epoch,
            &region,
            bucket_ranges,
        );
        bucket_stats_info
    }

    #[test]
    pub fn test_version() {
        let mut bucket_stats_info = mock_bucket_stats_info();
        assert_eq!(1, bucket_stats_info.version());
        bucket_stats_info.set_bucket_stat(None);
        assert_eq!(1, bucket_stats_info.version());

        let mut meta = BucketMeta::default();
        meta.version = 2;
        meta.keys.push(vec![]);
        meta.keys.push(vec![]);
        let bucket_stat = BucketStat::from_meta(Arc::new(meta));
        bucket_stats_info.set_bucket_stat(Some(bucket_stat));
        assert_eq!(2, bucket_stats_info.version());
    }

    #[test]
    pub fn test_insert_new_buckets() {
        let bucket_stats_info = mock_bucket_stats_info();

        let cfg = Config::default();
        let bucket_stat = bucket_stats_info.bucket_stat.unwrap();
        assert_eq!(
            vec![vec![], vec![100], vec![200], vec![]],
            bucket_stat.meta.keys
        );
        for i in 0..bucket_stat.stats.write_bytes.len() {
            assert_eq!(cfg.region_bucket_size.0, bucket_stat.meta.sizes[i]);
            assert_eq!(0, bucket_stat.stats.write_bytes[i]);
        }
    }

    #[test]
    pub fn test_report_buckets() {
        let mut bucket_stats_info = mock_bucket_stats_info();
        let bucket_stats = bucket_stats_info.bucket_stat().unwrap();
        let mut delta_bucket_stats = bucket_stats.clone();
        delta_bucket_stats.write_key(&[1], 1);
        delta_bucket_stats.write_key(&[201], 1);
        bucket_stats_info.add_bucket_flow(&Some(delta_bucket_stats.clone()));
        let bucket_stats = bucket_stats_info.report_bucket_stat();
        assert_eq!(vec![2, 0, 2], bucket_stats.stats.write_bytes);

        let report_bucket_stats = bucket_stats_info.report_bucket_stat();
        assert_eq!(vec![0, 0, 0], report_bucket_stats.stats.write_bytes);
        bucket_stats_info.add_bucket_flow(&Some(delta_bucket_stats));
        assert_eq!(vec![2, 0, 2], bucket_stats.stats.write_bytes);
    }

    #[test]
    pub fn test_spilt_and_merge_buckets() {
        let mut bucket_stats_info = mock_bucket_stats_info();
        let next_bucket_version = 2;
        let mut region = Region::default();
        region.set_id(1);
        let cfg = Config::default();
        let bucket_size = cfg.region_bucket_size.0;
        let bucket_stats = bucket_stats_info.bucket_stat().unwrap();
        let region_epoch = bucket_stats.meta.region_epoch.clone();

        // step1: update buckets flow
        let mut delta_bucket_stats = bucket_stats.clone();
        delta_bucket_stats.write_key(&[1], 1);
        delta_bucket_stats.write_key(&[201], 1);
        bucket_stats_info.add_bucket_flow(&Some(delta_bucket_stats));
        let bucket_stats = bucket_stats_info.bucket_stat().unwrap();
        assert_eq!(vec![2, 0, 2], bucket_stats.stats.write_bytes);

        // step2: tick not affect anything
        let bucket_ranges = Some(vec![]);
        let buckets = vec![];
        let mut change_bucket_version = bucket_stats_info.on_refresh_region_buckets(
            &cfg,
            next_bucket_version,
            buckets,
            region_epoch.clone(),
            &region,
            bucket_ranges,
        );
        let bucket_stats = bucket_stats_info.bucket_stat().unwrap();
        assert!(!change_bucket_version);
        assert_eq!(vec![2, 0, 2], bucket_stats.stats.write_bytes);

        // step3: split key 50
        let mut bucket_ranges = Some(vec![BucketRange(vec![], vec![100])]);
        let mut bucket = Bucket::default();
        bucket.keys = vec![vec![50]];
        bucket.size = bucket_size;
        let mut buckets = vec![bucket];
        change_bucket_version = bucket_stats_info.on_refresh_region_buckets(
            &cfg,
            next_bucket_version,
            buckets.clone(),
            region_epoch.clone(),
            &region,
            bucket_ranges.clone(),
        );
        assert!(change_bucket_version);
        let bucket_stats = bucket_stats_info.bucket_stat().unwrap();
        assert_eq!(
            vec![vec![], vec![50], vec![100], vec![200], vec![]],
            bucket_stats.meta.keys
        );
        assert_eq!(
            vec![bucket_size / 2, bucket_size / 2, bucket_size, bucket_size],
            bucket_stats.meta.sizes
        );
        assert_eq!(vec![0, 0, 0, 2], bucket_stats.stats.write_bytes);

        // step4: merge [50-100] to [0-50],
        bucket_ranges = Some(vec![BucketRange(vec![50], vec![100])]);
        let mut bucket = Bucket::default();
        bucket.keys = vec![];
        bucket.size = 0;
        buckets = vec![bucket];
        change_bucket_version = bucket_stats_info.on_refresh_region_buckets(
            &cfg,
            next_bucket_version,
            buckets,
            region_epoch,
            &region,
            bucket_ranges,
        );
        assert!(change_bucket_version);

        let bucket_stats = bucket_stats_info.bucket_stat().unwrap();
        assert_eq!(
            vec![vec![], vec![100], vec![200], vec![]],
            bucket_stats.meta.keys
        );
        assert_eq!(
            vec![bucket_size / 2, bucket_size, bucket_size],
            bucket_stats.meta.sizes
        );
        assert_eq!(vec![0, 0, 2], bucket_stats.stats.write_bytes);

        // report buckets doesn't be affected by the split and merge.
        let report_bucket_stats = bucket_stats_info.report_bucket_stat();
        assert_eq!(vec![4, 0, 2], report_bucket_stats.stats.write_bytes);
    }
}
