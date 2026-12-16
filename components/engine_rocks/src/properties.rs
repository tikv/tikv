// Copyright 2017 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    cmp,
    collections::HashMap,
    io::Read,
    ops::{Deref, DerefMut},
    sync::{
        Mutex,
        atomic::{AtomicU64, Ordering},
    },
};

use api_version::{ApiV2, KeyMode, KvFormat};
use engine_traits::{MvccProperties, Range, RangeStats, raw_ttl::ttl_current_ts};
use lazy_static::lazy_static;
use rocksdb::{
    DBEntryType, TablePropertiesCollector, TablePropertiesCollectorFactory, TitanBlobIndex,
    UserCollectedProperties,
};
use tikv_util::{
    codec::{
        Error, Result,
        number::{self, NumberEncoder},
    },
    info,
    smoother::Smoother,
};
use txn_types::{Key, Write, WriteType};

use crate::{
    decode_properties::{DecodeProperties, IndexHandle, IndexHandles},
    mvcc_properties::*,
    rocks_metrics::TITAN_BLOB_RAW_SIZE_ENTRIES,
};

const PROP_TOTAL_SIZE: &str = "tikv.total_size";
const PROP_SIZE_INDEX: &str = "tikv.size_index";
const PROP_RANGE_INDEX: &str = "tikv.range_index";
pub const DEFAULT_PROP_SIZE_INDEX_DISTANCE: u64 = 4 * 1024 * 1024;
pub const DEFAULT_PROP_KEYS_INDEX_DISTANCE: u64 = 40 * 1024;

/// Caps the compaction factor to avoid unrealistic estimates.
pub const TITAN_MAX_COMPACTION_FACTOR: f64 = 5000.0;
const FIVE_MINS_IN_SECONDS: u64 = 5 * 60;

lazy_static! {
    // A global smoother used to estimate the Titan blob compression factor over
    // the last 5 minutes. The window size is 30, roughly matching the number of
    // data points collected in 5 minutes assuming one data point every 10 secs.
    pub static ref TITAN_COMPRESSION_FACTOR_SMOOTHER: Mutex<Smoother<f64, 30, FIVE_MINS_IN_SECONDS, 0>> =
        Mutex::new(Smoother::<f64, 30, FIVE_MINS_IN_SECONDS, 0>::default());
    pub static ref TITAN_COMPRESSION_FACTOR: AtomicU64 = AtomicU64::new(f64::to_bits(1.0));
    pub static ref TITAN_MAX_BLOB_SIZE_SEEN: AtomicU64 = AtomicU64::new(u64::MAX);
}

fn get_entry_size(
    value: &[u8],
    entry_type: DBEntryType,
    raw_size: Option<u64>,
    titan_compression_factor: f64,
    titan_max_blob_size: u64,
) -> std::result::Result<u64, ()> {
    match entry_type {
        DBEntryType::Put => Ok(value.len() as u64),
        DBEntryType::BlobIndex => match TitanBlobIndex::decode(value) {
            Ok(index) => {
                // Titan supplies the raw length for this BlobIndex. Include it
                // when building this SST's range properties.
                if let Some(raw_size) = raw_size {
                    // Unknown lengths use the encoded blob length. Titan retries
                    // backfill on subsequent rewrites.
                    let blob_size = if raw_size == u64::MAX {
                        index.blob_size
                    } else {
                        raw_size
                    };
                    return Ok(blob_size.saturating_add(value.len() as u64));
                }
                // Estimate the raw blob size using the Titan compression factor.
                let estimation = (index.blob_size as f64 * titan_compression_factor) as u64;
                let blob_raw_size = estimation.min(titan_max_blob_size).max(index.blob_size);
                Ok(blob_raw_size + value.len() as u64)
            }
            Err(_) => Err(()),
        },
        _ => Err(()),
    }
}

// Deprecated. Only for compatible issue from v2.0 or older version.
#[derive(Debug, Default)]
pub struct SizeProperties {
    pub total_size: u64,
    pub index_handles: IndexHandles,
}

impl SizeProperties {
    pub fn encode(&self) -> UserProperties {
        let mut props = UserProperties::new();
        props.encode_u64(PROP_TOTAL_SIZE, self.total_size);
        props.encode_handles(PROP_SIZE_INDEX, &self.index_handles);
        props
    }

    pub fn decode<T: DecodeProperties>(props: &T) -> Result<SizeProperties> {
        Ok(SizeProperties {
            total_size: props.decode_u64(PROP_TOTAL_SIZE)?,
            index_handles: props.decode_handles(PROP_SIZE_INDEX)?,
        })
    }
}

pub struct UserProperties(pub HashMap<Vec<u8>, Vec<u8>>);

impl Deref for UserProperties {
    type Target = HashMap<Vec<u8>, Vec<u8>>;
    fn deref(&self) -> &HashMap<Vec<u8>, Vec<u8>> {
        &self.0
    }
}

impl DerefMut for UserProperties {
    fn deref_mut(&mut self) -> &mut HashMap<Vec<u8>, Vec<u8>> {
        &mut self.0
    }
}

impl UserProperties {
    pub fn new() -> UserProperties {
        UserProperties(HashMap::new())
    }

    fn encode(&mut self, name: &str, value: Vec<u8>) {
        self.insert(name.as_bytes().to_owned(), value);
    }

    pub fn encode_u64(&mut self, name: &str, value: u64) {
        let mut buf = Vec::with_capacity(8);
        buf.encode_u64(value).unwrap();
        self.encode(name, buf);
    }

    pub fn encode_handles(&mut self, name: &str, handles: &IndexHandles) {
        self.encode(name, handles.encode())
    }
}

impl Default for UserProperties {
    fn default() -> Self {
        Self::new()
    }
}

impl DecodeProperties for UserProperties {
    fn decode(&self, k: &str) -> Result<&[u8]> {
        match self.0.get(k.as_bytes()) {
            Some(v) => Ok(v.as_slice()),
            None => Err(Error::KeyNotFound),
        }
    }
}

// FIXME: This is a temporary hack to implement a foreign trait on a foreign
// type until the engine abstraction situation is straightened out.
pub struct UserCollectedPropertiesDecoder<'a>(pub &'a UserCollectedProperties);

impl DecodeProperties for UserCollectedPropertiesDecoder<'_> {
    fn decode(&self, k: &str) -> Result<&[u8]> {
        match self.0.get(k.as_bytes()) {
            Some(v) => Ok(v),
            None => Err(Error::KeyNotFound),
        }
    }
}

#[derive(Debug, Default, Clone, Copy)]
pub struct RangeOffsets {
    pub size: u64,
    pub keys: u64,
}

#[derive(Debug, Default)]
pub struct RangeProperties {
    pub offsets: Vec<(Vec<u8>, RangeOffsets)>,
}

impl RangeProperties {
    pub fn get(&self, key: &[u8]) -> &RangeOffsets {
        let idx = self.offsets.binary_search_by_key(&key, |(k, _)| k).unwrap();
        &self.offsets[idx].1
    }

    pub fn encode(&self) -> UserProperties {
        let mut buf = Vec::with_capacity(1024);
        for (k, offsets) in &self.offsets {
            buf.encode_u64(k.len() as u64).unwrap();
            buf.extend(k);
            buf.encode_u64(offsets.size).unwrap();
            buf.encode_u64(offsets.keys).unwrap();
        }
        let mut props = UserProperties::new();
        props.encode(PROP_RANGE_INDEX, buf);
        props
    }

    pub fn decode<T: DecodeProperties>(props: &T) -> Result<RangeProperties> {
        match RangeProperties::decode_from_range_properties(props) {
            Ok(res) => return Ok(res),
            Err(e) => info!(
                "decode to RangeProperties failed with err: {:?}, try to decode to SizeProperties, maybe upgrade from v2.0 or older version?",
                e
            ),
        }
        SizeProperties::decode(props).map(|res| res.into())
    }

    fn decode_from_range_properties<T: DecodeProperties>(props: &T) -> Result<RangeProperties> {
        let mut res = RangeProperties::default();
        let mut buf = props.decode(PROP_RANGE_INDEX)?;
        while !buf.is_empty() {
            let klen = number::decode_u64(&mut buf)?;
            let mut k = vec![0; klen as usize];
            buf.read_exact(&mut k)?;
            let offsets = RangeOffsets {
                size: number::decode_u64(&mut buf)?,
                keys: number::decode_u64(&mut buf)?,
            };
            res.offsets.push((k, offsets));
        }
        Ok(res)
    }

    pub fn get_approximate_size_in_range(&self, start: &[u8], end: &[u8]) -> u64 {
        self.get_approximate_distance_in_range(start, end).0
    }

    pub fn get_approximate_keys_in_range(&self, start: &[u8], end: &[u8]) -> u64 {
        self.get_approximate_distance_in_range(start, end).1
    }

    /// Returns `size` and `keys`.
    pub fn get_approximate_distance_in_range(&self, start: &[u8], end: &[u8]) -> (u64, u64) {
        assert!(start <= end);
        if start == end {
            return (0, 0);
        }
        let start_offset = match self.offsets.binary_search_by_key(&start, |(k, _)| k) {
            Ok(idx) => Some(idx),
            Err(next_idx) => next_idx.checked_sub(1),
        };
        let end_offset = match self.offsets.binary_search_by_key(&end, |(k, _)| k) {
            Ok(idx) => Some(idx),
            Err(next_idx) => next_idx.checked_sub(1),
        };
        let start = start_offset.map_or_else(|| Default::default(), |x| self.offsets[x].1);
        let end = end_offset.map_or_else(|| Default::default(), |x| self.offsets[x].1);
        assert!(end.size >= start.size && end.keys >= start.keys);
        (end.size - start.size, end.keys - start.keys)
    }

    // equivalent to range(Excluded(start_key), Excluded(end_key))
    pub fn take_excluded_range(
        mut self,
        start_key: &[u8],
        end_key: &[u8],
    ) -> Vec<(Vec<u8>, RangeOffsets)> {
        let start_offset = match self.offsets.binary_search_by_key(&start_key, |(k, _)| k) {
            Ok(idx) => {
                if idx == self.offsets.len() - 1 {
                    return vec![];
                } else {
                    idx + 1
                }
            }
            Err(next_idx) => next_idx,
        };

        let end_offset = match self.offsets.binary_search_by_key(&end_key, |(k, _)| k) {
            Ok(idx) => {
                if idx == 0 {
                    return vec![];
                } else {
                    idx - 1
                }
            }
            Err(next_idx) => {
                if next_idx == 0 {
                    return vec![];
                } else {
                    next_idx - 1
                }
            }
        };

        if start_offset > end_offset {
            return vec![];
        }

        self.offsets.drain(start_offset..=end_offset).collect()
    }

    pub fn smallest_key(&self) -> Option<Vec<u8>> {
        self.offsets.first().map(|(k, _)| k.to_owned())
    }

    pub fn largest_key(&self) -> Option<Vec<u8>> {
        self.offsets.last().map(|(k, _)| k.to_owned())
    }
}

impl From<SizeProperties> for RangeProperties {
    fn from(p: SizeProperties) -> RangeProperties {
        let mut res = RangeProperties::default();
        for (key, size_handle) in p.index_handles.into_map() {
            let range = RangeOffsets {
                size: size_handle.offset,
                ..Default::default()
            };
            res.offsets.push((key, range));
        }
        res
    }
}

pub struct RangePropertiesCollector {
    props: RangeProperties,
    last_offsets: RangeOffsets,
    last_key: Vec<u8>,
    cur_offsets: RangeOffsets,
    prop_size_index_distance: u64,
    prop_keys_index_distance: u64,
    titan_compression_factor: f64,
    titan_max_blob_size: u64,
    should_reload_titan_stats: bool,
    known_blob_sizes: u64,
    unknown_blob_sizes: u64,
}

impl Default for RangePropertiesCollector {
    fn default() -> Self {
        RangePropertiesCollector {
            props: RangeProperties::default(),
            last_offsets: RangeOffsets::default(),
            last_key: vec![],
            cur_offsets: RangeOffsets::default(),
            prop_size_index_distance: DEFAULT_PROP_SIZE_INDEX_DISTANCE,
            prop_keys_index_distance: DEFAULT_PROP_KEYS_INDEX_DISTANCE,
            titan_compression_factor: 1.0,
            titan_max_blob_size: u64::MAX,
            should_reload_titan_stats: true,
            known_blob_sizes: 0,
            unknown_blob_sizes: 0,
        }
    }
}

impl RangePropertiesCollector {
    pub fn new(prop_size_index_distance: u64, prop_keys_index_distance: u64) -> Self {
        RangePropertiesCollector {
            prop_size_index_distance,
            prop_keys_index_distance,
            ..Default::default()
        }
    }

    fn size_in_last_range(&self) -> u64 {
        self.cur_offsets.size - self.last_offsets.size
    }

    fn keys_in_last_range(&self) -> u64 {
        self.cur_offsets.keys - self.last_offsets.keys
    }

    fn insert_new_point(&mut self, key: Vec<u8>) {
        self.last_offsets = self.cur_offsets;
        self.props.offsets.push((key, self.cur_offsets));
    }
}

impl TablePropertiesCollector for RangePropertiesCollector {
    fn add(&mut self, key: &[u8], value: &[u8], entry_type: DBEntryType, seq: u64, file_size: u64) {
        self.add_with_titan_blob_raw_size(key, value, entry_type, seq, file_size, None);
    }

    fn add_with_titan_blob_raw_size(
        &mut self,
        key: &[u8],
        value: &[u8],
        entry_type: DBEntryType,
        _: u64,
        _: u64,
        raw_size: Option<u64>,
    ) {
        if self.should_reload_titan_stats {
            self.titan_compression_factor =
                f64::from_bits(TITAN_COMPRESSION_FACTOR.load(Ordering::Relaxed))
                    .clamp(1.0, TITAN_MAX_COMPACTION_FACTOR);
            self.titan_max_blob_size = TITAN_MAX_BLOB_SIZE_SEEN.load(Ordering::Relaxed);
            self.should_reload_titan_stats = false;
        }
        // size
        let size = match get_entry_size(
            value,
            entry_type,
            raw_size,
            self.titan_compression_factor,
            self.titan_max_blob_size,
        ) {
            Ok(entry_size) => key.len() as u64 + entry_size,
            Err(_) => return,
        };
        if entry_type == DBEntryType::BlobIndex {
            if raw_size.is_some_and(|size| size != u64::MAX) {
                self.known_blob_sizes += 1;
            } else {
                self.unknown_blob_sizes += 1;
            }
        }
        self.cur_offsets.size += size;
        // keys
        self.cur_offsets.keys += 1;
        // Add the start key for convenience.
        if self.last_key.is_empty()
            || self.size_in_last_range() >= self.prop_size_index_distance
            || self.keys_in_last_range() >= self.prop_keys_index_distance
        {
            self.insert_new_point(key.to_owned());
        }
        self.last_key.clear();
        self.last_key.extend_from_slice(key);
    }

    fn finish(&mut self) -> HashMap<Vec<u8>, Vec<u8>> {
        self.should_reload_titan_stats = true;
        // Count construction activity once per collector, without a global
        // metric update per entry. Later compactions count the records again;
        // a failure after collector finish does not roll these counters back.
        for (state, count) in [
            ("known", &mut self.known_blob_sizes),
            ("unknown", &mut self.unknown_blob_sizes),
        ] {
            if *count > 0 {
                TITAN_BLOB_RAW_SIZE_ENTRIES
                    .with_label_values(&[state])
                    .inc_by(std::mem::take(count));
            }
        }
        if self.size_in_last_range() > 0 || self.keys_in_last_range() > 0 {
            let key = self.last_key.clone();
            self.insert_new_point(key);
        }
        self.props.encode().0
    }
}

pub struct RangePropertiesCollectorFactory {
    pub prop_size_index_distance: u64,
    pub prop_keys_index_distance: u64,
}

impl Default for RangePropertiesCollectorFactory {
    fn default() -> Self {
        RangePropertiesCollectorFactory {
            prop_size_index_distance: DEFAULT_PROP_SIZE_INDEX_DISTANCE,
            prop_keys_index_distance: DEFAULT_PROP_KEYS_INDEX_DISTANCE,
        }
    }
}

impl TablePropertiesCollectorFactory<RangePropertiesCollector> for RangePropertiesCollectorFactory {
    fn create_table_properties_collector(&mut self, _: u32) -> RangePropertiesCollector {
        RangePropertiesCollector::new(self.prop_size_index_distance, self.prop_keys_index_distance)
    }
}

/// Can be used for write CF in TiDB & TxnKV scenario, or be used for default CF
/// in RawKV scenario.
pub struct MvccPropertiesCollector {
    props: MvccProperties,
    last_row: Vec<u8>,
    num_errors: u64,
    row_versions: u64,
    cur_index_handle: IndexHandle,
    row_index_handles: IndexHandles,
    key_mode: KeyMode, // Use KeyMode::Txn for both TiDB & TxnKV, KeyMode::Raw for RawKV.
    current_ts: u64,
}

impl MvccPropertiesCollector {
    fn new(key_mode: KeyMode) -> MvccPropertiesCollector {
        MvccPropertiesCollector {
            props: MvccProperties::new(),
            last_row: Vec::new(),
            num_errors: 0,
            row_versions: 0,
            cur_index_handle: IndexHandle::default(),
            row_index_handles: IndexHandles::new(),
            key_mode,
            current_ts: ttl_current_ts(),
        }
    }
}

impl TablePropertiesCollector for MvccPropertiesCollector {
    fn add(&mut self, key: &[u8], value: &[u8], entry_type: DBEntryType, _: u64, _: u64) {
        // TsFilter filters sst based on max_ts and min_ts during iterating.
        // To prevent seeing outdated (GC) records, we should consider
        // RocksDB delete entry type.
        if entry_type != DBEntryType::Put
            && entry_type != DBEntryType::Delete
            && entry_type != DBEntryType::BlobIndex
        {
            return;
        }

        if !keys::validate_data_key(key) {
            self.num_errors += 1;
            return;
        }

        let (k, ts) = match Key::split_on_ts_for(key) {
            Ok((k, ts)) => (k, ts),
            Err(_) => {
                self.num_errors += 1;
                return;
            }
        };

        self.props.min_ts = cmp::min(self.props.min_ts, ts);
        self.props.max_ts = cmp::max(self.props.max_ts, ts);
        if entry_type == DBEntryType::Delete {
            // Empty value for delete entry type, skip following properties.
            return;
        }

        self.props.num_versions += 1;

        if k != self.last_row.as_slice() {
            self.props.num_rows += 1;
            self.row_versions = 1;
            self.last_row.clear();
            self.last_row.extend(k);
        } else {
            self.row_versions += 1;
            self.props.oldest_stale_version_ts = cmp::min(self.props.oldest_stale_version_ts, ts);
            self.props.newest_stale_version_ts = cmp::max(self.props.newest_stale_version_ts, ts);
        }
        if self.row_versions > self.props.max_row_versions {
            self.props.max_row_versions = self.row_versions;
        }

        if entry_type != DBEntryType::BlobIndex {
            if self.key_mode == KeyMode::Raw {
                let decode_raw_value = ApiV2::decode_raw_value(value);
                match decode_raw_value {
                    Ok(raw_value) => {
                        if raw_value.is_valid(self.current_ts) {
                            self.props.num_puts += 1;
                        } else {
                            self.props.num_deletes += 1;
                        }
                        if let Some(expire_ts) = raw_value.expire_ts {
                            self.props.ttl.add(expire_ts);
                        }
                    }
                    Err(_) => {
                        self.num_errors += 1;
                    }
                }
            } else {
                let write_type = match Write::parse_type(value) {
                    Ok(v) => v,
                    Err(_) => {
                        self.num_errors += 1;
                        return;
                    }
                };

                match write_type {
                    WriteType::Put => {
                        self.props.num_puts += 1;
                        if Write::has_short_value(value)
                            .is_ok_and(|has_short_value| !has_short_value)
                        {
                            self.props.num_default_puts += 1;
                            if self.row_versions > 1 {
                                self.props.num_stale_default_puts += 1;
                            }
                        }
                    }
                    WriteType::Delete => {
                        self.props.num_deletes += 1;
                        if self.row_versions > 1 {
                            self.props.num_stale_deletes += 1;
                        }
                        self.props.oldest_delete_ts = cmp::min(self.props.oldest_delete_ts, ts);
                        self.props.newest_delete_ts = cmp::max(self.props.newest_delete_ts, ts);
                    }
                    _ => {}
                }
            }
        } else {
            // NOTE: if titan is enabled, the entry will always be treated as PUT.
            // Be careful if you try to enable Titan on CF_WRITE.
            self.props.num_puts += 1;
        }

        // Add new row.
        if self.row_versions == 1 {
            self.cur_index_handle.size += 1;
            self.cur_index_handle.offset += 1;
            if self.cur_index_handle.offset == 1
                || self.cur_index_handle.size >= PROP_ROWS_INDEX_DISTANCE
            {
                self.row_index_handles
                    .insert(self.last_row.clone(), self.cur_index_handle.clone());
                self.cur_index_handle.size = 0;
            }
        }
    }

    fn finish(&mut self) -> HashMap<Vec<u8>, Vec<u8>> {
        // Insert last handle.
        if self.cur_index_handle.size > 0 {
            self.row_index_handles
                .insert(self.last_row.clone(), self.cur_index_handle.clone());
        }
        let mut res = RocksMvccProperties::encode(&self.props);
        res.encode_u64(PROP_NUM_ERRORS, self.num_errors);
        res.encode_handles(PROP_ROWS_INDEX, &self.row_index_handles);
        res.0
    }
}

/// Can be used for write CF of TiDB/TxnKV, default CF of RawKV.
#[derive(Default)]
pub struct MvccPropertiesCollectorFactory {}

impl TablePropertiesCollectorFactory<MvccPropertiesCollector> for MvccPropertiesCollectorFactory {
    fn create_table_properties_collector(&mut self, _: u32) -> MvccPropertiesCollector {
        MvccPropertiesCollector::new(KeyMode::Txn)
    }
}

#[derive(Default)]
pub struct RawMvccPropertiesCollectorFactory {}

impl TablePropertiesCollectorFactory<MvccPropertiesCollector>
    for RawMvccPropertiesCollectorFactory
{
    fn create_table_properties_collector(&mut self, _: u32) -> MvccPropertiesCollector {
        MvccPropertiesCollector::new(KeyMode::Raw)
    }
}

pub fn get_range_stats(
    engine: &crate::RocksEngine,
    cf: &str,
    start: &[u8],
    end: &[u8],
) -> Option<RangeStats> {
    let range = Range::new(start, end);
    let collection = match engine.get_properties_of_tables_in_range(cf, &[range]) {
        Ok(v) => v,
        Err(_) => return None,
    };

    if collection.is_empty() {
        return None;
    }

    // Aggregate total MVCC properties and total number entries.
    let mut props = MvccProperties::new();
    let mut num_entries = 0;
    for (_, v) in collection.iter() {
        let mvcc = match RocksMvccProperties::decode(v.user_collected_properties()) {
            Ok(v) => v,
            Err(_) => return None,
        };
        num_entries += v.num_entries();
        props.add(&mvcc);
    }
    Some(RangeStats {
        num_entries,
        num_versions: props.num_versions,
        num_rows: props.num_rows,
        num_deletes: props.num_deletes,
    })
}

#[cfg(test)]
mod tests {
    use api_version::RawValue;
    use engine_traits::{CF_WRITE, LARGE_CFS, MiscExt, SyncMutable};
    use rand::Rng;
    use tempfile::Builder;
    use test::Bencher;
    use txn_types::{Key, Write, WriteType};

    use super::*;
    use crate::{
        RocksCfOptions, RocksDbOptions,
        raw::{DBEntryType, TablePropertiesCollector},
    };

    fn check_titan_raw_size_properties(missing_blob: bool) {
        use rocksdb::{
            ColumnFamilyOptions, CompactOptions, DB, DBBottommostLevelCompaction,
            DBCompressionType, DBOptions, DBStatisticsTickerType as TickerType, FlushOptions,
            Statistics, TitanDBOptions, Writable,
        };

        // Force the old estimator to be wrong without changing process globals.
        struct BadEstimateFactory;
        impl TablePropertiesCollectorFactory<RangePropertiesCollector> for BadEstimateFactory {
            fn create_table_properties_collector(&mut self, _: u32) -> RangePropertiesCollector {
                RangePropertiesCollector {
                    prop_keys_index_distance: 1,
                    titan_compression_factor: 5000.0,
                    should_reload_titan_stats: false,
                    ..Default::default()
                }
            }
        }
        let path = Builder::new()
            .prefix("raw-size-properties")
            .tempdir()
            .unwrap();
        let total_raw_size: u64 = (0..32).map(|i| 4096 + i * 257).sum();
        for enabled in [false, true] {
            if enabled && missing_blob {
                let mut removed = 0;
                for entry in std::fs::read_dir(path.path().join("titandb")).unwrap() {
                    let file = entry.unwrap().path();
                    if file.extension().is_some_and(|ext| ext == "blob") {
                        std::fs::remove_file(file).unwrap();
                        removed += 1;
                    }
                }
                assert!(removed > 0);
            }
            let mut titan = TitanDBOptions::new();
            titan.set_min_blob_size(32);
            titan.set_blob_raw_size_properties(enabled);
            titan.set_disable_background_gc(true);
            titan.set_blob_file_compression(DBCompressionType::Zstd);
            titan.set_level_merge(false);
            titan.set_range_merge(false);
            let statistics = Statistics::new_titan();
            let mut options = DBOptions::new();
            options.set_statistics(&statistics);
            options.create_if_missing(true);
            options.set_titandb_options(&titan);
            let mut cf_options = ColumnFamilyOptions::new();
            cf_options.set_disable_auto_compactions(true);
            cf_options.set_titandb_options(&titan);
            cf_options.add_table_properties_collector_factory("range", BadEstimateFactory);
            let db = DB::open_cf(
                options,
                path.path().to_str().unwrap(),
                vec![("default", cf_options)],
            )
            .unwrap();
            let cf = db.cf_handle("default").unwrap();
            if !enabled {
                for i in 0..32 {
                    db.put(format!("key{i:04}").as_bytes(), &vec![b'x'; 4096 + i * 257])
                        .unwrap();
                }
                let mut flush = FlushOptions::default();
                flush.set_wait(true);
                db.flush(&flush).unwrap();
            }
            let mut compact = CompactOptions::new();
            compact.set_change_level(true);
            compact.set_target_level(6);
            compact.set_bottommost_level_compaction(DBBottommostLevelCompaction::Force);
            // Repeat after backfill to verify the sizes survive further compaction.
            for round in 0..2 {
                db.compact_range_cf_opt(cf, &compact, None, None);
                let expected_reads = if enabled && (missing_blob || round == 0) {
                    32
                } else {
                    0
                };
                for (ticker, metric, expected) in [
                    (
                        TickerType::TitanBlobRawSizeBackfillReads,
                        &*crate::rocks_metrics::TITAN_BLOB_RAW_SIZE_BACKFILL_READS,
                        expected_reads,
                    ),
                    (
                        TickerType::TitanBlobRawSizeBackfillReadFailures,
                        &*crate::rocks_metrics::TITAN_BLOB_RAW_SIZE_BACKFILL_READ_FAILURES,
                        if missing_blob { expected_reads } else { 0 },
                    ),
                ] {
                    let count = statistics.get_and_reset_ticker_count(ticker);
                    assert_eq!(count, expected);
                    let counter = metric.with_label_values(&["kv"]);
                    let before = counter.get();
                    crate::rocks_metrics::flush_engine_ticker_metrics(ticker, count, "kv");
                    assert!(counter.get() >= before + count);
                    assert_eq!(statistics.get_ticker_count(ticker), 0);
                }
                let tables = db.get_properties_of_all_tables().unwrap();
                let mut size = 0;
                let mut compressed_size = 0;
                for (_, table) in tables.iter() {
                    let properties = table.user_collected_properties();
                    let range = RangeProperties::decode(properties).unwrap();
                    size += range.offsets.last().unwrap().1.size;
                    if enabled && !missing_blob {
                        let mut previous_size = 0;
                        for (key, offsets) in &range.offsets {
                            let i: u64 = std::str::from_utf8(&key[3..]).unwrap().parse().unwrap();
                            let expected = 4096 + i * 257 + key.len() as u64;
                            let entry_size = offsets.size - previous_size;
                            assert!(
                                (expected..expected + 32).contains(&entry_size),
                                "key={key:?}, expected={expected}, got={entry_size}"
                            );
                            previous_size = offsets.size;
                        }
                    }
                    if enabled && missing_blob {
                        // Independently sum encoded blob lengths from Titan's file-size property.
                        let mut blob_sizes =
                            properties.get(b"TitanDB.blob_discardable_size").unwrap();
                        let files = number::decode_var_u64(&mut blob_sizes).unwrap();
                        for _ in 0..files {
                            let _file_number = number::decode_var_u64(&mut blob_sizes).unwrap();
                            compressed_size += number::decode_var_u64(&mut blob_sizes).unwrap();
                        }
                        assert!(blob_sizes.is_empty());
                    }
                    let plain = properties.get(b"TitanDB.blob_raw_sizes");
                    let compressed = properties.get(b"TitanDB.blob_raw_sizes.zstd");
                    if !enabled || missing_blob {
                        assert!(plain.is_none() && compressed.is_none());
                    } else {
                        // Each entry stores a file number, offset and raw size (8 + 8 + 4).
                        const ENTRY_BYTES: usize = 20;
                        let entries = match (plain, compressed) {
                            (Some(bytes), None) => bytes.to_vec(),
                            (None, Some(bytes)) => {
                                zstd::bulk::decompress(bytes, 32 * ENTRY_BYTES).unwrap()
                            }
                            _ => panic!("expected exactly one Titan raw size property"),
                        };
                        assert_eq!(entries.len(), 32 * ENTRY_BYTES);
                        let mut raw_sizes: Vec<_> = entries
                            .chunks_exact(ENTRY_BYTES)
                            .map(|entry| u32::from_le_bytes(entry[16..].try_into().unwrap()))
                            .collect();
                        raw_sizes.sort_unstable();
                        for (i, raw_size) in raw_sizes.into_iter().enumerate() {
                            assert_eq!(raw_size, 4096 + i as u32 * 257);
                        }
                    }
                }
                if enabled && missing_blob {
                    // Include key/index overhead, without multiplying the blob lengths.
                    assert!(
                        size >= compressed_size && size < compressed_size + 2048,
                        "{size}"
                    );
                } else if enabled {
                    assert!(
                        size >= total_raw_size && size < total_raw_size + 2048,
                        "{size}"
                    );
                } else {
                    assert!(size > total_raw_size * 2, "{size}");
                }
            }
        }
    }

    #[test]
    fn test_titan_raw_size_properties_repair_estimates() {
        check_titan_raw_size_properties(false);
    }

    #[test]
    fn test_titan_raw_size_properties_missing_blob_uses_compressed_size() {
        check_titan_raw_size_properties(true);
    }

    #[allow(clippy::many_single_char_names)]
    #[test]
    fn test_range_properties() {
        let cases = [
            ("a", 0, 1),
            // handle "a": size(size = 1, offset = 1),keys(1,1)
            ("b", DEFAULT_PROP_SIZE_INDEX_DISTANCE / 8, 1),
            ("c", DEFAULT_PROP_SIZE_INDEX_DISTANCE / 4, 1),
            ("d", DEFAULT_PROP_SIZE_INDEX_DISTANCE / 2, 1),
            ("e", DEFAULT_PROP_SIZE_INDEX_DISTANCE / 8, 1),
            // handle "e": size(size = DISTANCE + 4, offset = DISTANCE + 5),keys(4,5)
            ("f", DEFAULT_PROP_SIZE_INDEX_DISTANCE / 4, 1),
            ("g", DEFAULT_PROP_SIZE_INDEX_DISTANCE / 2, 1),
            ("h", DEFAULT_PROP_SIZE_INDEX_DISTANCE / 8, 1),
            ("i", DEFAULT_PROP_SIZE_INDEX_DISTANCE / 4, 1),
            // handle "i": size(size = DISTANCE / 8 * 9 + 4, offset = DISTANCE / 8 * 17 +
            // 9),keys(4,5)
            ("j", DEFAULT_PROP_SIZE_INDEX_DISTANCE / 2, 1),
            ("k", DEFAULT_PROP_SIZE_INDEX_DISTANCE / 2, 1),
            // handle "k": size(size = DISTANCE + 2, offset = DISTANCE / 8 * 25 + 11),keys(2,11)
            ("l", 0, DEFAULT_PROP_KEYS_INDEX_DISTANCE / 2),
            ("m", 0, DEFAULT_PROP_KEYS_INDEX_DISTANCE / 2),
            // handle "m": keys = DEFAULT_PROP_KEYS_INDEX_DISTANCE,offset =
            // 11+DEFAULT_PROP_KEYS_INDEX_DISTANCE
            ("n", 1, DEFAULT_PROP_KEYS_INDEX_DISTANCE),
            // handle "n": keys = DEFAULT_PROP_KEYS_INDEX_DISTANCE, offset =
            // 11+2*DEFAULT_PROP_KEYS_INDEX_DISTANCE
            ("o", 1, 1),
            // handle　"o": keys = 1, offset = 12 + 2*DEFAULT_PROP_KEYS_INDEX_DISTANCE
        ];

        let mut collector = RangePropertiesCollector::default();
        for &(k, vlen, count) in &cases {
            let v = vec![0; vlen as usize];
            for _ in 0..count {
                collector.add(k.as_bytes(), &v, DBEntryType::Put, 0, 0);
            }
        }
        for &(k, vlen, _) in &cases {
            let v = vec![0; vlen as usize];
            collector.add(k.as_bytes(), &v, DBEntryType::Other, 0, 0);
        }
        let result = UserProperties(collector.finish());

        let props = RangeProperties::decode(&result).unwrap();
        assert_eq!(props.smallest_key().unwrap(), cases[0].0.as_bytes());
        assert_eq!(
            props.largest_key().unwrap(),
            cases[cases.len() - 1].0.as_bytes()
        );
        assert_eq!(
            props.get_approximate_size_in_range(b"", b"k"),
            DEFAULT_PROP_SIZE_INDEX_DISTANCE / 8 * 25 + 11
        );
        assert_eq!(props.get_approximate_keys_in_range(b"", b"k"), 11_u64);

        assert_eq!(props.offsets.len(), 7);
        let a = props.get(b"a");
        assert_eq!(a.size, 1);
        let e = props.get(b"e");
        assert_eq!(e.size, DEFAULT_PROP_SIZE_INDEX_DISTANCE + 5);
        let i = props.get(b"i");
        assert_eq!(i.size, DEFAULT_PROP_SIZE_INDEX_DISTANCE / 8 * 17 + 9);
        let k = props.get(b"k");
        assert_eq!(k.size, DEFAULT_PROP_SIZE_INDEX_DISTANCE / 8 * 25 + 11);
        let m = props.get(b"m");
        assert_eq!(m.keys, 11 + DEFAULT_PROP_KEYS_INDEX_DISTANCE);
        let n = props.get(b"n");
        assert_eq!(n.keys, 11 + 2 * DEFAULT_PROP_KEYS_INDEX_DISTANCE);
        let o = props.get(b"o");
        assert_eq!(o.keys, 12 + 2 * DEFAULT_PROP_KEYS_INDEX_DISTANCE);
        let empty = RangeOffsets::default();
        let cases = [
            (" ", "k", k, &empty, 3),
            (" ", " ", &empty, &empty, 0),
            ("k", "k", k, k, 0),
            ("a", "k", k, a, 2),
            ("a", "i", i, a, 1),
            ("e", "h", e, e, 0),
            ("b", "h", e, a, 1),
            ("g", "g", i, i, 0),
        ];
        for &(start, end, end_idx, start_idx, count) in &cases {
            let props = RangeProperties::decode(&result).unwrap();
            let size = end_idx.size - start_idx.size;
            assert_eq!(
                props.get_approximate_size_in_range(start.as_bytes(), end.as_bytes()),
                size
            );
            let keys = end_idx.keys - start_idx.keys;
            assert_eq!(
                props.get_approximate_keys_in_range(start.as_bytes(), end.as_bytes()),
                keys
            );
            assert_eq!(
                props
                    .take_excluded_range(start.as_bytes(), end.as_bytes())
                    .len(),
                count
            );
        }
    }

    #[test]
    fn test_range_properties_with_blob_index() {
        let cases = [
            ("a", 0),
            // handle "a": size(size = 1, offset = 1),keys(1,1)
            ("b", DEFAULT_PROP_SIZE_INDEX_DISTANCE / 8),
            ("c", DEFAULT_PROP_SIZE_INDEX_DISTANCE / 4),
            ("d", DEFAULT_PROP_SIZE_INDEX_DISTANCE / 2),
            ("e", DEFAULT_PROP_SIZE_INDEX_DISTANCE / 8),
            // handle "e": size(size = DISTANCE + 4, offset = DISTANCE + 5),keys(4,5)
            ("f", DEFAULT_PROP_SIZE_INDEX_DISTANCE / 4),
            ("g", DEFAULT_PROP_SIZE_INDEX_DISTANCE / 2),
            ("h", DEFAULT_PROP_SIZE_INDEX_DISTANCE / 8),
            ("i", DEFAULT_PROP_SIZE_INDEX_DISTANCE / 4),
            // handle "i": size(size = DISTANCE / 8 * 9 + 4, offset = DISTANCE / 8 * 17 +
            // 9),keys(4,5)
            ("j", DEFAULT_PROP_SIZE_INDEX_DISTANCE / 2),
            ("k", DEFAULT_PROP_SIZE_INDEX_DISTANCE / 2),
            // handle "k": size(size = DISTANCE + 2, offset = DISTANCE / 8 * 25 + 11),keys(2,11)
        ];

        let handles = ["a", "e", "i", "k"];

        let mut rng = rand::thread_rng();
        let mut collector = RangePropertiesCollector::default();
        let mut extra_value_size: u64 = 0;
        for &(k, vlen) in &cases {
            if handles.contains(&k) || rng.gen_range(0..2) == 0 {
                let v = vec![0; vlen as usize - extra_value_size as usize];
                extra_value_size = 0;
                collector.add(k.as_bytes(), &v, DBEntryType::Put, 0, 0);
            } else {
                let mut blob_index = TitanBlobIndex::default();
                blob_index.blob_size = vlen - extra_value_size;
                let v = blob_index.encode();
                extra_value_size = v.len() as u64;
                collector.add(k.as_bytes(), &v, DBEntryType::BlobIndex, 0, 0);
            }
        }
        let result = UserProperties(collector.finish());

        let props = RangeProperties::decode(&result).unwrap();
        assert_eq!(props.smallest_key().unwrap(), cases[0].0.as_bytes());
        assert_eq!(
            props.largest_key().unwrap(),
            cases[cases.len() - 1].0.as_bytes()
        );
        assert_eq!(
            props.get_approximate_size_in_range(b"e", b"i"),
            DEFAULT_PROP_SIZE_INDEX_DISTANCE / 8 * 9 + 4
        );
        assert_eq!(
            props.get_approximate_size_in_range(b"", b"k"),
            DEFAULT_PROP_SIZE_INDEX_DISTANCE / 8 * 25 + 11
        );
    }

    #[test]
    fn test_get_range_entries_and_versions() {
        let path = Builder::new()
            .prefix("_test_get_range_entries_and_versions")
            .tempdir()
            .unwrap();
        let path_str = path.path().to_str().unwrap();
        let db_opts = RocksDbOptions::default();
        let mut cf_opts = RocksCfOptions::default();
        cf_opts.set_level_zero_file_num_compaction_trigger(10);
        cf_opts.add_table_properties_collector_factory(
            "tikv.mvcc-properties-collector",
            MvccPropertiesCollectorFactory::default(),
        );
        let cfs_opts = LARGE_CFS.iter().map(|cf| (*cf, cf_opts.clone())).collect();
        let db = crate::util::new_engine_opt(path_str, db_opts, cfs_opts).unwrap();

        let cases = ["a", "b", "c"];
        for &key in &cases {
            let k1 = keys::data_key(
                Key::from_raw(key.as_bytes())
                    .append_ts(2.into())
                    .as_encoded(),
            );
            db.put_cf(CF_WRITE, &k1, b"v1").unwrap();
            db.delete_cf(CF_WRITE, &k1).unwrap();
            let key = keys::data_key(
                Key::from_raw(key.as_bytes())
                    .append_ts(3.into())
                    .as_encoded(),
            );
            db.put_cf(CF_WRITE, &key, b"v2").unwrap();
            db.flush_cf(CF_WRITE, true).unwrap();
        }

        let start_keys = keys::data_key(&[]);
        let end_keys = keys::data_end_key(&[]);
        let range_stats = get_range_stats(&db, CF_WRITE, &start_keys, &end_keys).unwrap();
        assert_eq!(range_stats.num_entries, (cases.len() * 2) as u64);
        assert_eq!(range_stats.num_versions, cases.len() as u64);
    }

    #[test]
    fn test_mvcc_properties() {
        let cases = [
            ("ab", 2, WriteType::Put, DBEntryType::Put),
            ("ab", 1, WriteType::Delete, DBEntryType::Put),
            ("ab", 1, WriteType::Delete, DBEntryType::Delete),
            ("cd", 5, WriteType::Delete, DBEntryType::Put),
            ("cd", 4, WriteType::Put, DBEntryType::Put),
            ("cd", 3, WriteType::Put, DBEntryType::Put),
            ("ef", 6, WriteType::Put, DBEntryType::Put),
            ("ef", 6, WriteType::Put, DBEntryType::Delete),
            ("gh", 7, WriteType::Delete, DBEntryType::Put),
        ];
        let mut collector = MvccPropertiesCollector::new(KeyMode::Txn);
        for &(key, ts, write_type, entry_type) in &cases {
            let ts = ts.into();
            let k = Key::from_raw(key.as_bytes()).append_ts(ts);
            let k = keys::data_key(k.as_encoded());
            let v = Write::new(write_type, ts, None).as_ref().to_bytes();
            collector.add(&k, &v, entry_type, 0, 0);
        }
        let result = UserProperties(collector.finish());

        let props = RocksMvccProperties::decode(&result).unwrap();
        assert_eq!(props.min_ts, 1.into());
        assert_eq!(props.max_ts, 7.into());
        assert_eq!(props.num_rows, 4);
        assert_eq!(props.num_puts, 4);
        assert_eq!(props.num_default_puts, 4);
        assert_eq!(props.num_stale_default_puts, 2);
        assert_eq!(props.num_stale_deletes, 1);
        assert_eq!(props.num_versions, 7);
        assert_eq!(props.max_row_versions, 3);
    }

    fn collect_txn_mvcc_properties(
        cases: &[(&str, u64, WriteType, Option<&[u8]>)],
    ) -> MvccProperties {
        let mut collector = MvccPropertiesCollector::new(KeyMode::Txn);
        for &(key, ts, write_type, short_value) in cases {
            let ts = ts.into();
            let key = keys::data_key(Key::from_raw(key.as_bytes()).append_ts(ts).as_encoded());
            let value = Write::new(write_type, ts, short_value.map(ToOwned::to_owned))
                .as_ref()
                .to_bytes();
            collector.add(&key, &value, DBEntryType::Put, 0, 0);
        }
        RocksMvccProperties::decode(&UserProperties(collector.finish())).unwrap()
    }

    #[test]
    fn test_mvcc_properties_count_stale_delete_once() {
        let properties = collect_txn_mvcc_properties(&[
            ("key", 20, WriteType::Delete, None),
            ("key", 10, WriteType::Delete, None),
        ]);

        assert_eq!(properties.num_rows, 1);
        assert_eq!(properties.num_versions, 2);
        assert_eq!(properties.num_deletes, 2);
        assert_eq!(properties.num_stale_deletes, 1);
        assert_eq!(properties.num_default_puts, 0);
        assert_eq!(properties.num_stale_default_puts, 0);
    }

    #[test]
    fn test_mvcc_properties_exclude_short_values_from_default_puts() {
        let properties = collect_txn_mvcc_properties(&[
            ("key", 30, WriteType::Put, Some(b"short-new")),
            ("key", 20, WriteType::Put, None),
            ("key", 10, WriteType::Put, Some(b"short-old")),
        ]);

        assert_eq!(properties.num_puts, 3);
        assert_eq!(properties.num_default_puts, 1);
        assert_eq!(properties.num_stale_default_puts, 1);
    }

    #[test]
    fn test_mvcc_properties_count_large_put_before_delete() {
        let properties = collect_txn_mvcc_properties(&[
            ("key", 20, WriteType::Delete, None),
            ("key", 10, WriteType::Put, None),
        ]);

        assert_eq!(properties.num_rows, 1);
        assert_eq!(properties.num_puts, 1);
        assert_eq!(properties.num_deletes, 1);
        assert_eq!(properties.num_default_puts, 1);
        assert_eq!(properties.num_stale_default_puts, 1);
        assert_eq!(properties.num_stale_deletes, 0);
    }

    #[test]
    fn test_mvcc_properties_rawkv_mode() {
        let test_raws = vec![
            (b"r\0a", 1, false, u64::MAX),
            (b"r\0a", 5, false, u64::MAX),
            (b"r\0a", 7, false, u64::MAX),
            (b"r\0b", 1, false, u64::MAX),
            (b"r\0b", 1, true, u64::MAX),
            (b"r\0c", 1, true, 10),
            (b"r\0d", 1, true, 10),
        ];

        let mut collector = MvccPropertiesCollector::new(KeyMode::Raw);
        for &(key, ts, is_delete, expire_ts) in &test_raws {
            let encode_key = ApiV2::encode_raw_key(key, Some(ts.into()));
            let k = keys::data_key(encode_key.as_encoded());
            let v = ApiV2::encode_raw_value(RawValue {
                user_value: &[0; 10][..],
                expire_ts: Some(expire_ts),
                is_delete,
            });
            collector.add(&k, &v, DBEntryType::Put, 0, 0);
        }

        let result = UserProperties(collector.finish());

        let props = RocksMvccProperties::decode(&result).unwrap();
        assert_eq!(props.min_ts, 1.into());
        assert_eq!(props.max_ts, 7.into());
        assert_eq!(props.num_rows, 4);
        assert_eq!(props.num_deletes, 3);
        assert_eq!(props.num_puts, 4);
        assert_eq!(props.num_versions, 7);
        assert_eq!(props.max_row_versions, 3);
        assert_eq!(props.ttl.max_expire_ts, Some(u64::MAX));
        assert_eq!(props.ttl.min_expire_ts, Some(10));
    }

    #[bench]
    fn bench_mvcc_properties(b: &mut Bencher) {
        let ts = 1.into();
        let num_entries = 100;
        let mut entries = Vec::new();
        for i in 0..num_entries {
            let s = format!("{:032}", i);
            let k = Key::from_raw(s.as_bytes()).append_ts(ts);
            let k = keys::data_key(k.as_encoded());
            let w = Write::new(WriteType::Put, ts, Some(s.as_bytes().to_owned()));
            entries.push((k, w.as_ref().to_bytes()));
        }

        let mut collector = MvccPropertiesCollector::new(KeyMode::Txn);
        b.iter(|| {
            for (k, v) in &entries {
                collector.add(k, v, DBEntryType::Put, 0, 0);
            }
        });
    }

    fn encode_blob_index(blob_size: u64) -> Vec<u8> {
        let mut index = TitanBlobIndex::default();
        index.blob_size = blob_size;
        index.encode()
    }

    #[test]
    fn test_range_properties_raw_size_observations() {
        let mut collector = RangePropertiesCollector::default();
        let index = encode_blob_index(10);
        for (i, raw_size) in [Some(0), Some(100), Some(u64::MAX), None]
            .into_iter()
            .enumerate()
        {
            collector.add_with_titan_blob_raw_size(
                &[b'a' + i as u8],
                &index,
                DBEntryType::BlobIndex,
                0,
                0,
                raw_size,
            );
        }
        collector.add(b"e", b"inline", DBEntryType::Put, 0, 0);
        collector.add(b"f", b"invalid", DBEntryType::BlobIndex, 0, 0);
        assert_eq!(collector.cur_offsets.keys, 5);
        assert_eq!(collector.known_blob_sizes, 2);
        assert_eq!(collector.unknown_blob_sizes, 2);
        let first = collector.finish();
        assert_eq!(collector.known_blob_sizes, 0);
        assert_eq!(collector.unknown_blob_sizes, 0);
        assert_eq!(collector.finish(), first);
    }

    #[test]
    fn test_get_entry_size() {
        let blob_size = 10;
        let val = encode_blob_index(blob_size);
        let test_cases = [
            (1.0, 1000, blob_size),
            (100.0, 1000, blob_size * 100),
            (200.0, u64::MAX, blob_size * 200),
            // Estimation clamped by max blob size seen.
            (100.0, 500, 500),
            // No regress if stats are 0 or default values.
            (0.0, 0, blob_size),
            (0.0, 100, blob_size),
            (100.0, 0, blob_size),
            (1.0, u64::MAX, blob_size),
            (0.0, u64::MAX, blob_size),
        ];

        for (factor, max_blob_size_seen, expect_size) in test_cases {
            let entry_size = get_entry_size(
                &val,
                DBEntryType::BlobIndex,
                None,
                factor,
                max_blob_size_seen,
            )
            .unwrap();
            assert_eq!(entry_size, expect_size + val.len() as u64);
        }
    }
}
