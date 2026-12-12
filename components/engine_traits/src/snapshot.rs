// Copyright 2019 TiKV Project Authors. Licensed under Apache-2.0.

use std::fmt::Debug;

use crate::{CfNamesExt, Result, SnapshotMiscExt, iterable::Iterable, peekable::Peekable};

/// What [`Snapshot::sample_mvcc_rows`] read from the write CF.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct MvccSampleStats {
    /// The entries that the sample and its probes read.
    pub keys: usize,
    /// The blocks that the sample and its probes read from files, as the
    /// RocksDB perf context of the thread counts them.
    pub block_reads: usize,
}

/// A consistent read-only view of the database.
///
/// Snapshots can be sent and shared, but not cloned. To make a snapshot
/// clonable, call `into_sync` to create a `SyncSnapshot`.
pub trait Snapshot
where
    Self:
        'static + Peekable + Iterable + CfNamesExt + SnapshotMiscExt + Send + Sync + Sized + Debug,
{
    /// Whether the snapshot acquired hit the in memory engine. It always
    /// returns false if the in memory engine is disabled.
    fn in_memory_engine_hit(&self) -> bool {
        false
    }

    /// Samples the MVCC rows in `[start, end)` that are visible at `read_ts`
    /// from a fraction of the data blocks of the write CF. Each SST file
    /// gives one random block in each run of `spacing` consecutive blocks,
    /// and the memtables give each row with probability `1 / spacing`, so a
    /// visible row is passed with probability `1 / spacing`, within the
    /// limits that the implementation documents. Locks are not checked.
    ///
    /// `start` and `end` are write CF keys without a timestamp. `f` gets the
    /// key of a row without its timestamp, the short value of the row or
    /// `None` if the value is in the default CF, the start ts of the row, and
    /// the id of the data block that the row comes from. A block has one id
    /// in all calls on this snapshot, so the rows of a block that two ranges
    /// share get one id. A memtable row is sampled on its own, so it has no
    /// id.
    ///
    /// Returns `None`, and does not call `f`, if the engine or the data in
    /// the range does not support this sampling.
    fn sample_mvcc_rows(
        &self,
        _start: &[u8],
        _end: &[u8],
        _read_ts: u64,
        _spacing: u64,
        _seed: u64,
        _f: &mut dyn FnMut(&[u8], Option<&[u8]>, u64, Option<&[u8]>),
    ) -> Result<Option<MvccSampleStats>> {
        Ok(None)
    }

    /// Returns the largest average count of rows per data block of the write
    /// CF SST files that overlap `[start, end)`, or 0 if the engine does not
    /// know it. A row is a key without a timestamp. The files are the ones of
    /// the engine when it is called, not of the snapshot.
    fn write_cf_rows_per_block(&self, _start: &[u8], _end: &[u8]) -> Result<f64> {
        Ok(0.0)
    }
}
