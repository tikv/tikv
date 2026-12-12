// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Samples the MVCC rows that are visible at a read ts from a fraction of the
//! data blocks of the write CF.
//!
//! RocksDB selects each data block of an SST file with probability
//! `1 / spacing`, and the memtables keep each row with the same probability
//! by the hash of its key. In each sorted run, the block that holds the first
//! entry of a row owns the row. It reads the records of the row from the
//! first one at or below the read ts, as a forward scan does, until a Put, a
//! Delete or a failing GC fence decides the row. If the block ends first, the
//! run is read forward from the row, into the next file of a level if
//! necessary. The Put that a run decides is passed on unless a newer sorted
//! run holds a record that a scan reads first and that decides the row.
//!
//! One sorted run decides the visible version of a row, and one block of that
//! run owns the row, so a visible row is passed with probability
//! `1 / spacing`. This needs a newer run to hold the newer records of a row.
//! Percolator keeps this order for Puts and Deletes, because a key cannot
//! commit below an existing commit of the key, but compaction can break it.
//! Let file X of a level end with a record of row R at commit ts c', and the
//! next file Y start with a record of R at c < c'. A clean-cut compaction can
//! move X down a level and keep Y. Y is then in a newer run than X, but holds
//! the older record. The probe from X stops at c, and no probe from Y reads
//! X, so R can be counted twice, or R can be counted after a Delete at c'.
//! This affects at most one row per split file boundary, until a compaction
//! puts the two parts of the row in order again.
//!
//! The lock CF is not read: statistics read committed data only.

use std::{
    collections::hash_map::DefaultHasher,
    hash::{Hash, Hasher},
};

use engine_traits::{CF_WRITE, MvccSampleStats, Result};
use rocksdb::{BlockSampleSink, BlockSampler, DB, PerfContext, ProbeScope, Range};
use txn_types::{Key, TimeStamp, WriteRef, WriteType};

use crate::{RocksMvccProperties, RocksSnapshot, r2e, util::get_cf_handle};

/// A Put that is visible at the read ts if no newer run decides its row.
struct Version {
    commit_ts: TimeStamp,
    short_value: Option<Vec<u8>>,
    start_ts: TimeStamp,
}

/// What a write record means to a forward scan at the read ts.
enum Record {
    /// The scan continues with the next older record of the row.
    Skip,
    /// The row is not visible.
    Absent,
    Put(Version),
}

impl Record {
    /// `is_put` is false if RocksDB deleted the record.
    fn parse(commit_ts: TimeStamp, value: &[u8], is_put: bool, read_ts: TimeStamp) -> Self {
        if !is_put || commit_ts > read_ts {
            return Record::Skip;
        }
        let Ok(write) = WriteRef::parse(value) else {
            return Record::Skip;
        };
        if !write.check_gc_fence_as_latest_version(read_ts) {
            return Record::Absent;
        }
        match write.write_type {
            WriteType::Put => Record::Put(Version {
                commit_ts,
                short_value: write.short_value.map(<[u8]>::to_vec),
                start_ts: write.start_ts,
            }),
            WriteType::Delete => Record::Absent,
            WriteType::Lock | WriteType::Rollback => Record::Skip,
        }
    }
}

/// A row that a sampled block owns.
struct Candidate {
    /// The key of the row, without a timestamp.
    row: Vec<u8>,
    /// `None` if the block ends before the row is decided.
    version: Option<Version>,
    level: i32,
    file_number: u64,
    /// The index of the block in `Collector::blocks`, or `None` for a row of
    /// the memtables.
    block: Option<usize>,
}

#[derive(Default)]
struct Collector {
    read_ts: TimeStamp,
    spacing: u64,
    seed: u64,
    level: i32,
    file_number: u64,
    prev_index_key: Vec<u8>,
    /// The id of each SST block read: its file number and the index key of
    /// the previous block.
    blocks: Vec<Vec<u8>>,
    /// The current block in `blocks`, or `None` for the memtables.
    block: Option<usize>,
    first_entry: bool,
    row: Vec<u8>,
    owned: bool,
    decided: bool,
    keys: usize,
    out: Vec<Candidate>,
}

impl Collector {
    fn push(&mut self, version: Option<Version>) {
        self.out.push(Candidate {
            row: self.row.clone(),
            version,
            level: self.level,
            file_number: self.file_number,
            block: self.block,
        });
    }
}

impl BlockSampleSink for Collector {
    fn begin_block(&mut self, level: i32, file_number: u64, prev_index_key: &[u8]) {
        self.level = level;
        self.file_number = file_number;
        self.prev_index_key.clear();
        self.prev_index_key.extend_from_slice(prev_index_key);
        self.block = if level < 0 {
            None
        } else {
            // The index keys of a file tell its blocks apart, so a block gets
            // this id for any range that it is read for. Two blocks get one
            // id only if a user key spans three blocks.
            let mut id = file_number.to_be_bytes().to_vec();
            id.extend_from_slice(prev_index_key);
            self.blocks.push(id);
            Some(self.blocks.len() - 1)
        };
        self.first_entry = true;
        self.row.clear();
        self.owned = false;
        self.decided = false;
    }

    fn entry(&mut self, key: &[u8], value: &[u8], is_put: bool) {
        self.keys += 1;
        let first_entry = std::mem::take(&mut self.first_entry);
        let Ok((row, commit_ts)) = Key::split_on_ts_for(key) else {
            return;
        };
        if row != self.row.as_slice() {
            self.row.clear();
            self.row.extend_from_slice(row);
            self.decided = false;
            self.owned = if self.level < 0 {
                let mut hasher = DefaultHasher::new();
                self.seed.hash(&mut hasher);
                row.hash(&mut hasher);
                hasher.finish().is_multiple_of(self.spacing)
            } else {
                // The index key of the previous block is not less than the
                // last key of that block. If it starts with this row, the
                // previous block holds the first entries of the row.
                !(first_entry && self.prev_index_key.starts_with(row))
            };
        }
        if !self.owned || self.decided {
            return;
        }
        match Record::parse(commit_ts, value, is_put, self.read_ts) {
            Record::Skip => {}
            Record::Absent => self.decided = true,
            Record::Put(version) => {
                self.decided = true;
                self.push(Some(version));
            }
        }
    }

    fn end_block(&mut self) {
        // The entries of a row in a run are contiguous, so only the last row
        // of a block can continue in the next block. The memtables come as
        // one block, so their rows cannot continue.
        if self.level >= 0 && self.owned && !self.decided {
            self.push(None);
        }
    }
}

/// Whether a newer run holds a record that a scan at `read_ts` reads before
/// the version of `c` at `commit_ts` and that decides the row: the same
/// record, rewritten or deleted, or a Put, a Delete or a failing GC fence in
/// `(commit_ts, read_ts]`.
fn shadowed_by_newer(
    sampler: &mut BlockSampler,
    c: &Candidate,
    commit_ts: TimeStamp,
    read_ts: TimeStamp,
    keys: &mut usize,
) -> Result<bool> {
    let seek = Key::from_encoded_slice(&c.row)
        .append_ts(read_ts)
        .into_encoded();
    let mut shadowed = false;
    let mut visit = |key: &[u8], value: &[u8], is_put: bool| -> bool {
        *keys += 1;
        if shadowed {
            return false;
        }
        let Ok((row, ts)) = Key::split_on_ts_for(key) else {
            return true;
        };
        if row != c.row.as_slice() || ts > read_ts {
            return true;
        }
        if ts < commit_ts {
            return false;
        }
        if ts == commit_ts {
            shadowed = true;
            return false;
        }
        match Record::parse(ts, value, is_put, read_ts) {
            Record::Skip => true,
            Record::Absent | Record::Put(_) => {
                shadowed = true;
                false
            }
        }
    };
    sampler
        .probe(
            ProbeScope::NewerRuns,
            c.level,
            c.file_number,
            &seek,
            &c.row,
            &mut visit,
        )
        .map_err(r2e)?;
    Ok(shadowed)
}

/// Reads the run of `c` forward from its row, for a row that its block does
/// not decide.
fn resolve_forward(
    sampler: &mut BlockSampler,
    c: &Candidate,
    read_ts: TimeStamp,
    keys: &mut usize,
) -> Result<Option<Version>> {
    let seek = Key::from_encoded_slice(&c.row)
        .append_ts(read_ts)
        .into_encoded();
    let mut found = None;
    let mut visit = |key: &[u8], value: &[u8], is_put: bool| -> bool {
        *keys += 1;
        let Ok((row, ts)) = Key::split_on_ts_for(key) else {
            return true;
        };
        if row != c.row.as_slice() {
            return true;
        }
        match Record::parse(ts, value, is_put, read_ts) {
            Record::Skip => true,
            Record::Absent => false,
            Record::Put(version) => {
                found = Some(version);
                false
            }
        }
    };
    sampler
        .probe(
            ProbeScope::SameRun,
            c.level,
            c.file_number,
            &seek,
            &c.row,
            &mut visit,
        )
        .map_err(r2e)?;
    Ok(found)
}

/// See [`engine_traits::Snapshot::sample_mvcc_rows`].
pub(crate) fn sample_mvcc_rows(
    snap: &RocksSnapshot,
    start: &[u8],
    end: &[u8],
    read_ts: u64,
    spacing: u64,
    seed: u64,
    f: &mut dyn FnMut(&[u8], Option<&[u8]>, u64, Option<&[u8]>),
) -> Result<Option<MvccSampleStats>> {
    let read_ts = TimeStamp::new(read_ts);
    let block_reads = PerfContext::get().block_read_count();
    // SAFETY: the sampler is a local of this function, so it is dropped
    // before `snap`.
    let mut sampler = unsafe { snap.block_sampler(CF_WRITE) }?;
    let mut collector = Collector {
        read_ts,
        spacing,
        seed,
        ..Default::default()
    };
    if !sampler
        .sample(start, end, spacing, seed, &mut collector)
        .map_err(r2e)?
    {
        return Ok(None);
    }
    let mut keys = collector.keys;
    let mut rows = Vec::with_capacity(collector.out.len());
    for mut c in collector.out {
        let version = match c.version.take() {
            Some(v) => v,
            None => match resolve_forward(&mut sampler, &c, read_ts, &mut keys)? {
                Some(v) => v,
                None => continue,
            },
        };
        if !shadowed_by_newer(&mut sampler, &c, version.commit_ts, read_ts, &mut keys)? {
            rows.push((c.row, version, c.block));
        }
    }
    // Before `f`, which can read other column families.
    let block_reads = PerfContext::get()
        .block_read_count()
        .saturating_sub(block_reads);
    for (row, version, block) in &rows {
        f(
            row,
            version.short_value.as_deref(),
            version.start_ts.into_inner(),
            block.map(|i| collector.blocks[i].as_slice()),
        );
    }
    Ok(Some(MvccSampleStats {
        keys,
        block_reads: block_reads as usize,
    }))
}

/// See [`engine_traits::Snapshot::write_cf_rows_per_block`]. A file without
/// MVCC properties, as an ingested file can be, gives its entries, which are
/// never fewer than its rows.
pub(crate) fn write_cf_rows_per_block(db: &DB, start: &[u8], end: &[u8]) -> Result<f64> {
    let cf = get_cf_handle(db, CF_WRITE)?;
    let files = db
        .get_properties_of_tables_in_range(cf, &[Range::new(start, end)])
        .map_err(r2e)?;
    let mut max = 0.0_f64;
    for (_, props) in files.iter() {
        let blocks = props.num_data_blocks();
        if blocks > 0 {
            let rows = RocksMvccProperties::decode(props.user_collected_properties())
                .map_or(props.num_entries(), |mvcc| mvcc.num_rows);
            max = max.max(rows as f64 / blocks as f64);
        }
    }
    Ok(max)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use engine_traits::{
        CF_DEFAULT, CF_LOCK, CF_WRITE, CompactExt, KvEngine, ManualCompactionOptions, MiscExt,
        Mutable, Peekable, Snapshot, SyncMutable, WriteBatch, WriteBatchExt,
    };
    use rocksdb::BlockBasedOptions;
    use txn_types::{Key, TimeStamp, Write, WriteType};

    use crate::{
        RocksCfOptions, RocksDbOptions, RocksEngine,
        properties::MvccPropertiesCollectorFactory,
        util::{FixedSuffixSliceTransform, get_cf_handle, new_engine_opt},
    };

    const ROWS: u64 = 3000;
    const READ_TS: u64 = 45;

    /// The write records of each row by commit ts: the type, the GC fence and
    /// the value of a Put.
    type History = BTreeMap<Vec<u8>, BTreeMap<u64, (WriteType, Option<u64>, Vec<u8>)>>;

    fn cf_opts() -> RocksCfOptions {
        let mut opts = RocksCfOptions::default();
        let mut block = BlockBasedOptions::new();
        // Small blocks put the versions of many rows across block bounds.
        block.set_block_size(1024);
        block.set_bloom_filter(10.0, false);
        block.set_whole_key_filtering(false);
        opts.set_block_based_table_factory(&block);
        opts.set_prefix_extractor(
            "FixedSuffixSliceTransform",
            FixedSuffixSliceTransform::new(8),
        )
        .unwrap();
        opts.set_disable_auto_compactions(true);
        opts
    }

    fn new_engine(dir: &tempfile::TempDir, write_opts: RocksCfOptions) -> RocksEngine {
        new_engine_opt(
            dir.path().to_str().unwrap(),
            RocksDbOptions::default(),
            vec![
                (CF_DEFAULT, cf_opts()),
                (CF_LOCK, cf_opts()),
                (CF_WRITE, write_opts),
            ],
        )
        .unwrap()
    }

    fn temp_dir() -> tempfile::TempDir {
        tempfile::Builder::new()
            .prefix("block_sample")
            .tempdir()
            .unwrap()
    }

    fn user_key(h: u64) -> Key {
        Key::from_raw(format!("row{:06}", h).as_bytes())
    }

    fn value(h: u64, ts: u64) -> Vec<u8> {
        // Every 7th row has a long value, which lives in CF_DEFAULT.
        let len = if h.is_multiple_of(7) { 300 } else { 20 };
        let mut v = format!("v{}@{}", h, ts).into_bytes();
        v.resize(len, b'.');
        v
    }

    fn write(engine: &RocksEngine, history: &mut History, h: u64, commit_ts: u64, ty: WriteType) {
        write_fenced(engine, history, h, commit_ts, ty, None);
    }

    fn write_fenced(
        engine: &RocksEngine,
        history: &mut History,
        h: u64,
        commit_ts: u64,
        write_type: WriteType,
        gc_fence: Option<u64>,
    ) {
        let key = user_key(h);
        let start_ts = commit_ts - 1;
        let v = value(h, commit_ts);
        let mut wb = engine.write_batch();
        let short = if write_type != WriteType::Put {
            None
        } else if v.len() > 255 {
            let dk = keys::data_key(key.clone().append_ts(start_ts.into()).as_encoded());
            wb.put_cf(CF_DEFAULT, &dk, &v).unwrap();
            None
        } else {
            Some(v.clone())
        };
        let w = Write::new(write_type, start_ts.into(), short)
            .set_overlapped_rollback(false, gc_fence.map(TimeStamp::new));
        let wk = keys::data_key(key.clone().append_ts(commit_ts.into()).as_encoded());
        wb.put_cf(CF_WRITE, &wk, &w.as_ref().to_bytes()).unwrap();
        wb.write().unwrap();
        history
            .entry(keys::data_key(key.as_encoded()))
            .or_default()
            .insert(commit_ts, (write_type, gc_fence, v));
    }

    /// The value of each row that a forward scan at READ_TS returns.
    fn visible_rows(history: &History) -> Vec<(Vec<u8>, Vec<u8>)> {
        let mut rows = vec![];
        for (row, records) in history {
            for (_, (write_type, gc_fence, value)) in records.range(..=READ_TS).rev() {
                if gc_fence.is_some_and(|ts| ts <= READ_TS) {
                    break;
                }
                match write_type {
                    WriteType::Put => {
                        rows.push((row.clone(), value.clone()));
                        break;
                    }
                    WriteType::Delete => break,
                    WriteType::Lock | WriteType::Rollback => {}
                }
            }
        }
        rows
    }

    /// Bottom level, two L0 files and a memtable, with updates, deletes,
    /// locks, rollbacks, GC fences and versions newer than READ_TS.
    fn build() -> (tempfile::TempDir, RocksEngine, Vec<(Vec<u8>, Vec<u8>)>) {
        let dir = temp_dir();
        let engine = new_engine(&dir, cf_opts());
        let mut history = History::new();
        for h in 0..ROWS {
            write(&engine, &mut history, h, 10, WriteType::Put);
        }
        engine.flush_cfs(&[], true).unwrap();
        for cf in [CF_DEFAULT, CF_WRITE] {
            engine
                .compact_range_cf(cf, None, None, ManualCompactionOptions::new(false, 1, true))
                .unwrap();
        }
        for h in 0..ROWS {
            if h % 3 == 0 {
                write(&engine, &mut history, h, 20, WriteType::Put);
            }
            if h % 11 == 0 {
                write(&engine, &mut history, h, 22, WriteType::Lock);
            }
            if h % 5 == 0 {
                write(&engine, &mut history, h, 25, WriteType::Rollback);
            }
            if h % 9 == 4 {
                // The fence hides the row from a scan that reaches this Lock,
                // so the Put at 10 in an older run must not count.
                write_fenced(&engine, &mut history, h, 28, WriteType::Lock, Some(29));
            }
        }
        engine.flush_cfs(&[], true).unwrap();
        for h in 0..ROWS {
            if h % 4 == 0 {
                write(&engine, &mut history, h, 30, WriteType::Delete);
            }
            if h % 10 == 7 {
                // A fence above READ_TS keeps the Put visible.
                write_fenced(&engine, &mut history, h, 32, WriteType::Put, Some(47));
            }
        }
        engine.flush_cfs(&[], true).unwrap();
        for h in 0..ROWS {
            if h % 6 == 0 {
                write(&engine, &mut history, h, 40, WriteType::Put);
            }
            if h % 13 == 0 {
                write(&engine, &mut history, h, 50, WriteType::Put);
            }
        }
        let live = visible_rows(&history);
        (dir, engine, live)
    }

    /// The rows that a sample passes, with their values.
    fn sample(engine: &RocksEngine, spacing: u64, seed: u64) -> Vec<(Vec<u8>, Vec<u8>)> {
        let snap = engine.snapshot();
        let mut rows = vec![];
        let stats = snap
            .sample_mvcc_rows(
                keys::DATA_MIN_KEY,
                keys::DATA_MAX_KEY,
                READ_TS,
                spacing,
                seed,
                &mut |row, short_value, start_ts, _| {
                    let value = match short_value {
                        Some(v) => v.to_vec(),
                        None => {
                            let key = Key::from_encoded_slice(row).append_ts(start_ts.into());
                            let v = snap.get_value_cf(CF_DEFAULT, key.as_encoded()).unwrap();
                            v.unwrap().to_vec()
                        }
                    };
                    rows.push((row.to_vec(), value));
                },
            )
            .unwrap()
            .unwrap();
        assert!(stats.keys >= rows.len());
        rows
    }

    #[test]
    fn test_sample_all_blocks_returns_the_visible_rows() {
        let (_dir, engine, live) = build();
        let mut rows = sample(&engine, 1, 7);
        rows.sort();
        assert_eq!(rows, live);
    }

    #[test]
    fn test_block_id_does_not_depend_on_range_split() {
        let (_dir, engine, _) = build();
        let snap = engine.snapshot();
        // The block id of each row of a sample of all blocks.
        let block_ids = |ranges: &[(&[u8], &[u8])]| {
            let mut ids = BTreeMap::new();
            for &(start, end) in ranges {
                snap.sample_mvcc_rows(start, end, READ_TS, 1, 7, &mut |row, _, _, id| {
                    ids.insert(row.to_vec(), id.map(<[u8]>::to_vec));
                })
                .unwrap()
                .unwrap();
            }
            ids
        };
        let whole = block_ids(&[(keys::DATA_MIN_KEY, keys::DATA_MAX_KEY)]);
        // Each memtable row is sampled on its own.
        assert!(whole.values().any(Option::is_none));
        // Split the range between two rows of one block, so that the block is
        // read once for each half.
        let rows: Vec<_> = whole.iter().collect();
        let mid = rows
            .windows(2)
            .find(|w| w[0].1.is_some() && w[0].1 == w[1].1)
            .map(|w| w[1].0.clone())
            .unwrap();
        let split = block_ids(&[
            (keys::DATA_MIN_KEY, mid.as_slice()),
            (mid.as_slice(), keys::DATA_MAX_KEY),
        ]);
        assert_eq!(whole, split);
    }

    #[test]
    fn test_sampled_rows_are_visible_and_unbiased() {
        let (_dir, engine, live) = build();
        let live: BTreeMap<_, _> = live.into_iter().collect();
        let mut total = 0;
        let seeds = 40;
        for seed in 0..seeds {
            let rows = sample(&engine, 4, seed);
            assert!(
                rows.len() < live.len() / 2,
                "seed {} read too many rows",
                seed
            );
            for (k, v) in &rows {
                assert_eq!(
                    live.get(k),
                    Some(v),
                    "seed {} returned a row that is not visible",
                    seed
                );
            }
            total += rows.len();
        }
        let estimate = total as f64 * 4.0 / seeds as f64;
        let error = (estimate - live.len() as f64).abs() / live.len() as f64;
        assert!(error < 0.05, "estimate={} live={}", estimate, live.len());
    }

    #[test]
    fn test_probes_follow_a_row_into_the_next_file_of_a_level() {
        let dir = temp_dir();
        let mut write_opts = cf_opts();
        // Small files make the records of some rows span two files.
        write_opts.set_target_file_size_base(4096);
        let engine = new_engine(&dir, write_opts);
        let mut history = History::new();
        for h in 0..200 {
            write(&engine, &mut history, h, 10, WriteType::Put);
        }
        engine.flush_cf(CF_WRITE, true).unwrap();
        engine
            .compact_files_in_range_cf(CF_WRITE, None, None, None)
            .unwrap();
        // One level up, the Locks of a row come before its Put at 20. If a
        // file boundary splits them, the block that owns the row and the
        // probe from the Put at 10 must read on into the next file.
        for h in 0..200 {
            write(&engine, &mut history, h, 20, WriteType::Put);
            for ts in 21..=40 {
                write(&engine, &mut history, h, ts, WriteType::Lock);
            }
        }
        engine.flush_cf(CF_WRITE, true).unwrap();
        let db = engine.as_inner();
        let handle = get_cf_handle(db, CF_WRITE).unwrap();
        let level = db.get_column_family_meta_data(handle).get_levels().len() - 2;
        engine
            .compact_files_in_range_cf(CF_WRITE, None, None, Some(level as i32))
            .unwrap();
        let meta = db.get_column_family_meta_data(handle);
        let levels = meta.get_levels();
        let files = levels[level].get_files();
        let row = |key: &[u8]| Key::truncate_ts_for(key).unwrap().to_vec();
        assert!(
            files
                .windows(2)
                .any(|w| row(w[0].get_largestkey()) == row(w[1].get_smallestkey())),
            "no row spans two files of level {}",
            level
        );

        let mut rows = sample(&engine, 1, 7);
        rows.sort();
        assert_eq!(rows, visible_rows(&history));
    }

    #[test]
    fn test_range_deletions_disable_sampling() {
        let dir = temp_dir();
        let engine = new_engine(&dir, cf_opts());
        let mut history = History::new();
        for h in 0..3 {
            write(&engine, &mut history, h, 10, WriteType::Put);
        }
        let start = keys::data_key(user_key(1).as_encoded());
        let end = keys::data_key(user_key(2).as_encoded());
        engine.delete_range_cf(CF_WRITE, &start, &end).unwrap();
        let mut called = false;
        let stats = engine
            .snapshot()
            .sample_mvcc_rows(
                keys::DATA_MIN_KEY,
                keys::DATA_MAX_KEY,
                READ_TS,
                1,
                7,
                &mut |_, _, _, _| called = true,
            )
            .unwrap();
        assert_eq!(stats, None);
        assert!(!called);
    }

    /// Returns the rows per block that a snapshot gives for one file of two
    /// versions of each row, and that file's data blocks.
    fn rows_per_block(write_opts: RocksCfOptions) -> (f64, u64) {
        let dir = temp_dir();
        let engine = new_engine(&dir, write_opts);
        let mut history = History::new();
        for h in 0..ROWS {
            write(&engine, &mut history, h, 10, WriteType::Put);
            write(&engine, &mut history, h, 20, WriteType::Put);
        }
        engine.flush_cfs(&[], true).unwrap();
        let (start, end) = (keys::DATA_MIN_KEY, keys::DATA_MAX_KEY);
        let files = engine
            .get_range_properties_cf(CF_WRITE, start, end)
            .unwrap();
        let blocks: Vec<_> = files.iter().map(|(_, p)| p.num_data_blocks()).collect();
        assert_eq!(blocks.len(), 1);
        let got = engine
            .snapshot()
            .write_cf_rows_per_block(start, end)
            .unwrap();
        (got, blocks[0])
    }

    #[test]
    fn test_write_cf_rows_per_block() {
        // The MVCC properties count a row once for all its versions.
        let mut opts = cf_opts();
        opts.add_table_properties_collector_factory(
            "tikv.mvcc-properties-collector",
            MvccPropertiesCollectorFactory::default(),
        );
        let (got, blocks) = rows_per_block(opts);
        assert_eq!(got, ROWS as f64 / blocks as f64);
        // Without them, each version counts.
        let (got, blocks) = rows_per_block(cf_opts());
        assert_eq!(got, (2 * ROWS) as f64 / blocks as f64);
    }
}
