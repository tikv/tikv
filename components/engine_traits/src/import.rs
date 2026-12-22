// Copyright 2019 TiKV Project Authors. Licensed under Apache-2.0.

use tikv_util::range_latch::RangeLatchGuard;

use crate::{Range, errors::Result};

pub trait ImportExt {
    type IngestExternalFileOptions: IngestExternalFileOptions;

    /// Ingests external files into the specified column family.
    ///
    /// If the range is specified, it enables `RocksDB
    /// IngestExternalFileOptions.allow_write` and locks the
    /// specified range.
    fn ingest_external_file_cf(
        &self,
        cf: &str,
        files: &[&str],
        range: Option<Range<'_>>,
        force_allow_write: bool,
    ) -> Result<()>;

    fn acquire_ingest_latch(&self, range: Range<'_>) -> RangeLatchGuard<'_>;

    /// Latches `range` against snapshot apply. Snapshot apply holds it while it
    /// replaces the data. Anyone who deletes data outside of raft, based on
    /// what it has read, must hold it from the read until the write.
    ///
    /// It is a different latch from the ingest latch, which snapshot apply
    /// acquires again internally. Always acquire this one first.
    fn acquire_apply_snapshot_latch(&self, range: Range<'_>) -> RangeLatchGuard<'_>;
}

pub trait IngestExternalFileOptions {
    fn new() -> Self;

    fn move_files(&mut self, f: bool);

    fn allow_write(&mut self, f: bool);
}
