// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.
use std::{collections::HashMap, sync::Arc};

use external_storage::ExternalStorage;
use futures::stream::TryStreamExt;
use kvproto::brpb::{self, DeleteSpansOfFile};
use protobuf::Chars;

use super::{
    EpochHint, Subcompaction, SubcompactionCollectKey, SubcompactionResult, UnformedSubcompaction,
    collector::CollectSubcompactionConfig,
};
use crate::{
    errors::{ErrorKind, Result},
    storage::{
        LoadFromExt, LogFile, LogFileId, MetaFile, MigrationStorageWrapper, StreamMetaStorage,
    },
};

impl SubcompactionResult {
    pub fn verify_checksum(&self) -> Result<()> {
        let mut output_crc64 = 0;
        let mut output_length = 0;
        let mut output_count = 0;

        for out in self.meta.get_sst_outputs() {
            output_crc64 ^= out.get_crc64xor();
            output_length += out.get_total_bytes();
            output_count += out.get_total_kvs();
        }

        let check_eq = |output, input, hint| {
            if output != input {
                Err(crate::errors::ErrorKind::Other(format!(
                    "{} not match: output is {}, but input is {}",
                    hint, output, input
                )))
            } else {
                Ok(())
            }
        };

        if let Some(input_crc64) = self.expected_crc64 {
            check_eq(output_crc64, input_crc64, "crc64xor")?;
        }
        check_eq(output_length, self.expected_size, "size")?;
        check_eq(output_count, self.expected_keys, "num_of_entries")?;

        Ok(())
    }
}

impl Subcompaction {
    pub fn crc64(&self) -> u64 {
        let mut crc64_xor = 0;
        for input in &self.inputs {
            let mut crc = crc64fast::Digest::new();
            crc.write(input.id.physical.name.as_bytes());
            crc.write(&input.id.offset.to_le_bytes());
            crc.write(&input.id.length.to_le_bytes());
            crc64_xor ^= crc.sum64();
        }
        let mut crc = crc64fast::Digest::new();
        crc.write(&self.region_id.to_le_bytes());
        crc.write(self.cf.as_bytes());
        crc.write(&self.size.to_le_bytes());
        crc.write(&self.input_min_ts.to_le_bytes());
        crc.write(&self.input_max_ts.to_le_bytes());
        crc.write(&self.compact_from_ts.to_le_bytes());
        crc.write(&self.compact_to_ts.to_le_bytes());
        crc.write(&protobuf::ProtobufEnum::value(&self.ty).to_le_bytes());
        crc.write(&self.min_key);
        crc.write(&self.max_key);
        crc64_xor ^= crc.sum64();

        crc64_xor
    }

    pub fn to_pb_meta(&self) -> brpb::LogFileSubcompactionMeta {
        let mut out = brpb::LogFileSubcompactionMeta::default();
        out.set_table_id(self.table_id);
        out.set_region_id(self.region_id);
        out.set_cf(self.cf.to_owned());
        out.set_ty(self.ty);
        out.set_size(self.size);
        out.set_input_min_ts(self.input_min_ts);
        out.set_input_max_ts(self.input_max_ts);
        out.set_compact_from_ts(self.compact_from_ts);
        out.set_compact_until_ts(self.compact_to_ts);
        out.set_min_key(self.min_key.to_vec());
        out.set_max_key(self.max_key.to_vec());
        out.set_sources(self.inputs_to_pb().into());
        out
    }

    fn inputs_to_pb(&self) -> Vec<brpb::SpansOfFile> {
        let mut res = HashMap::<&str, brpb::SpansOfFile>::new();

        for input in &self.inputs {
            let spans = res.entry(&input.id.physical.name).or_insert_with(|| {
                let mut s = brpb::SpansOfFile::new();
                s.set_path(input.id.physical.name.to_string());
                s
            });
            spans.mut_spans().push(input.id.span());
        }

        res.into_values().collect()
    }

    #[cfg(test)]
    pub fn singleton(c: LogFile) -> Self {
        Self::of_many([c])
    }

    #[cfg(test)]
    pub fn of_many(items: impl IntoIterator<Item = LogFile>) -> Self {
        let mut it = items.into_iter();
        let initial_file = it.next().expect("of_many: empty iterator");
        let key = SubcompactionCollectKey::by_file(&initial_file);
        let mut c = UnformedSubcompaction::by_file(initial_file);
        for item in it {
            assert_eq!(key, SubcompactionCollectKey::by_file(&item));
            c.add_file(item);
        }

        c.form(
            &key,
            &CollectSubcompactionConfig {
                compact_shift_from_ts: 0,
                compact_from_ts: 0,
                compact_to_ts: u64::MAX,
                subcompaction_size_threshold: 0,
            },
        )
    }
}

impl LogFileId {
    pub fn span(&self) -> brpb::Span {
        let mut span = brpb::Span::new();
        span.set_offset(self.offset);
        span.set_length(self.length);
        span
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct SortByOffset {
    offset: u64,
    length: u64,
}

impl SortByOffset {
    fn new(id: &LogFileId) -> Self {
        Self {
            offset: id.offset,
            length: id.length,
        }
    }

    fn span(&self) -> brpb::Span {
        let mut span = brpb::Span::default();
        span.set_offset(self.offset);
        span.set_length(self.length);
        span
    }
}

#[derive(Debug)]
enum FileCoverage {
    Partial {
        size: u64,
        spans: Vec<SortByOffset>,
        bytes: u64,
    },
    Full {
        size: u64,
    },
    // Checkpoint hits use an infallible hook. Report errors before publishing.
    Invalid(String),
}

impl FileCoverage {
    fn check_size(&self, name: &str, actual: u64) -> std::result::Result<(), String> {
        match self {
            Self::Invalid(err) => Err(err.clone()),
            Self::Partial { size, .. } | Self::Full { size } if *size != actual => Err(format!(
                "physical file {name} changed length from {size} to {actual}"
            )),
            _ => Ok(()),
        }
    }

    fn add(&mut self, id: &LogFileId) {
        let size = id.physical.size;
        if let Err(err) = self.check_size(&id.physical.name, size) {
            *self = Self::Invalid(err);
            return;
        }
        if id
            .offset
            .checked_add(id.length)
            .is_none_or(|end| end > size)
        {
            *self = Self::Invalid(format!(
                "span {}+{} exceeds physical file {} of length {}",
                id.offset, id.length, id.physical.name, size
            ));
            return;
        }
        if let Self::Partial { spans, bytes, .. } = self {
            spans.push(SortByOffset::new(id));
            let previous = *bytes;
            *bytes = bytes.saturating_add(id.length);
            if previous < size && *bytes >= size {
                self.normalize();
            }
        }
    }

    fn normalize(&mut self) {
        let Self::Partial { spans, bytes, size } = self else {
            return;
        };
        // A byte count only triggers verification. Replayed spans and overlaps
        // must never turn a gap into a whole-file deletion.
        spans.sort_unstable();
        spans.dedup();
        *bytes = 0;
        let mut contiguous = true;
        for span in spans.iter() {
            contiguous &= span.offset == *bytes;
            *bytes = bytes.saturating_add(span.length);
        }
        if contiguous && *bytes == *size {
            *self = Self::Full { size: *size };
        }
    }
}

/// Collects completed inputs to determine which log files can be deleted.
#[derive(Debug)]
pub struct CompactionRunInfoBuilder {
    files: HashMap<Chars, FileCoverage>,
    compaction: brpb::LogFileCompaction,
}

impl Default for CompactionRunInfoBuilder {
    fn default() -> Self {
        let mut this = Self {
            files: Default::default(),
            compaction: Default::default(),
        };
        this.compaction.input_min_ts = u64::MAX;
        this
    }
}

/// A set of deletable log files from the same metadata.
pub struct ExpiringFilesOfMeta {
    meta_path: Arc<str>,
    logs: Vec<Chars>,
    /// Whether the log file is still needed.
    ///
    /// When we are going to delete every log files recoreded in a log file, the
    /// logfile itself can also be removed.
    destruct_self: bool,

    // Whether the data kv files has been compcated before. so we can skip it quickly.
    // Since we are not handle meta kv files. the destruct_self may not work here.
    all_data_files_compacted: bool,
    /// The logical log files that can be removed.
    spans_of_file: HashMap<Chars, (Vec<brpb::Span>, /* physical file size */ u64)>,
}

impl ExpiringFilesOfMeta {
    /// Create a list of expliring log files from a meta file.
    pub fn of(path: &Arc<str>) -> Self {
        Self {
            meta_path: Arc::clone(path),
            logs: vec![],
            destruct_self: false,
            all_data_files_compacted: false,
            spans_of_file: Default::default(),
        }
    }

    /// Whether we are going to delete nothing.
    pub fn is_empty(&self) -> bool {
        self.logs.is_empty()
            && self.spans_of_file.is_empty()
            && !self.destruct_self
            && !self.all_data_files_compacted
    }

    /// Get the list of physical files that can be deleted.
    pub fn to_delete(&self) -> impl Iterator<Item = &str> + '_ {
        self.logs.iter().map(|s| s.as_ref())
    }

    pub fn spans(&self) -> impl Iterator<Item = DeleteSpansOfFile> + '_ {
        self.spans_of_file.iter().map(|(file, (spans, size))| {
            let mut so = DeleteSpansOfFile::new();
            so.set_path(file.to_string());
            so.set_spans(spans.clone().into());
            so.set_whole_file_length(*size);
            so
        })
    }
}

impl CompactionRunInfoBuilder {
    pub fn is_empty(&self) -> bool {
        self.files.is_empty()
    }

    pub fn add_origin_subcompaction(&mut self, c: &Subcompaction) {
        for file in &c.inputs {
            self.files
                .entry(file.id.physical.name.clone())
                .or_insert_with(|| FileCoverage::Partial {
                    size: file.id.physical.size,
                    spans: Vec::with_capacity(16),
                    bytes: 0,
                })
                .add(&file.id);
        }
        self.compaction.artifacts_hash ^= c.crc64();
        self.compaction.input_min_ts = self.compaction.input_min_ts.min(c.input_min_ts);
        self.compaction.input_max_ts = self.compaction.input_max_ts.max(c.input_max_ts);
    }

    pub fn add_subcompaction(&mut self, c: &SubcompactionResult) {
        self.add_origin_subcompaction(&c.origin);
    }

    pub fn mut_meta(&mut self) -> &mut brpb::LogFileCompaction {
        &mut self.compaction
    }

    pub async fn write_migration(
        &mut self,
        s: &Arc<dyn ExternalStorage>,
        ext: LoadFromExt<'_>,
    ) -> Result<()> {
        self.normalize_spans();
        let migration = self.migration_of(self.find_expiring_files(s, ext).await?);
        let wrapped_storage = MigrationStorageWrapper::new(s.as_ref());
        wrapped_storage.write(migration.into()).await?;
        Ok(())
    }

    pub(crate) async fn write_empty_migration(&self, s: &dyn ExternalStorage) -> Result<()> {
        let migration = self.migration_of(Vec::new());
        let wrapped_storage = MigrationStorageWrapper::new(s);
        wrapped_storage.write(migration.into()).await?;
        Ok(())
    }

    pub fn migration_of(&self, metas: Vec<ExpiringFilesOfMeta>) -> brpb::Migration {
        let mut migration = brpb::Migration::default();
        for files in metas {
            let mut medit = brpb::MetaEdit::new();
            medit.set_path(files.meta_path.to_string());
            for file in files.to_delete() {
                medit.delete_physical_files.push(file.to_owned());
            }
            for span in files.spans() {
                medit.delete_logical_files.push(span)
            }
            medit.destruct_self = files.destruct_self;
            medit.all_data_files_compacted = files.all_data_files_compacted;
            migration.edit_meta.push(medit);
        }
        migration.mut_compactions().push(self.compaction.clone());
        migration
    }

    async fn find_expiring_files(
        &self,
        s: &Arc<dyn ExternalStorage>,
        ext: LoadFromExt<'_>,
    ) -> Result<Vec<ExpiringFilesOfMeta>> {
        let mut storage = StreamMetaStorage::load_from_ext(s, ext).await?;

        let mut result = vec![];
        while let Some(item) = storage.try_next().await? {
            let exp = self.expiring(&item)?;
            if !exp.is_empty() {
                result.push(exp);
            }
        }
        Ok(result)
    }

    fn normalize_spans(&mut self) {
        for coverage in self.files.values_mut() {
            coverage.normalize();
        }
    }

    fn expiring(&self, file: &MetaFile) -> Result<ExpiringFilesOfMeta> {
        let mut result = ExpiringFilesOfMeta::of(&file.name);
        let mut all_full_covers = true;
        let mut all_data_files_compacted = true;
        for p in &file.physical_files {
            if let Some(coverage) = self.files.get(&p.name) {
                coverage
                    .check_size(&p.name, p.size)
                    .map_err(ErrorKind::Other)?;
                if matches!(coverage, FileCoverage::Full { .. }) {
                    result.logs.push(p.name.clone());
                    continue;
                }
                if let FileCoverage::Partial { spans, .. } = coverage {
                    let segs = result
                        .spans_of_file
                        .entry(p.name.clone())
                        .or_insert_with(|| (vec![], p.size));
                    segs.0.extend(spans.iter().map(SortByOffset::span));
                }
            }
            all_full_covers = false;
            // Meta KV files and data KV files belong to different physical files.
            if p.files.iter().any(|f| !f.is_meta) {
                all_data_files_compacted = false;
            }
        }
        result.destruct_self = all_full_covers;
        result.all_data_files_compacted = all_data_files_compacted;

        Ok(result)
    }
}

impl EpochHint {
    pub fn to_pb(&self) -> brpb::RegionMetaHint {
        let mut out = brpb::RegionMetaHint::default();
        out.set_start_key(self.start_key.to_vec());
        out.set_end_key(self.end_key.to_vec());
        out.set_region_epoch(self.region_epoch.into());
        out
    }
}

#[cfg(test)]
mod test {
    use std::sync::Arc;

    use external_storage::ExternalStorage;
    use kvproto::brpb;

    use super::CompactionRunInfoBuilder;
    use crate::{
        compaction::{Subcompaction, SubcompactionResult, exec::SubcompactionExec},
        test_util::{KvGen, LogFileBuilder, TmpStorage, gen_min_max},
    };

    impl CompactionRunInfoBuilder {
        async fn mig(&mut self, s: Arc<dyn ExternalStorage>) -> crate::Result<brpb::Migration> {
            self.normalize_spans();
            Ok(self.migration_of(self.find_expiring_files(&s, Default::default()).await?))
        }
    }

    fn test_meta(size: u64, spans: &[(u64, u64)]) -> super::MetaFile {
        let mut meta = brpb::Metadata::default();
        let group = meta.mut_file_groups().push_default();
        group.set_path("data.log".into());
        group.set_length(size);
        for &(offset, length) in spans {
            let info = group.mut_data_files_info().push_default();
            info.set_cf("write".into());
            info.set_range_offset(offset);
            info.set_range_length(length);
        }
        meta.into()
    }

    #[test]
    fn test_overflowing_span_after_gap_is_rejected() {
        let meta = test_meta(u64::MAX, &[(u64::MAX, 1)]);
        let mut builder = CompactionRunInfoBuilder::default();
        builder.add_origin_subcompaction(&Subcompaction::singleton(
            meta.physical_files[0].files[0].clone(),
        ));
        let err = builder.expiring(&meta).err().unwrap();
        assert!(err.to_string().contains("data.log"), "{err}");
    }

    #[test]
    fn test_release_completed_spans_before_migration() {
        let mut meta = test_meta(12, &[(0, 4), (4, 4), (8, 4)]);
        let file = &meta.physical_files[0];
        let mut builder = CompactionRunInfoBuilder::default();
        let input = |i: usize| Subcompaction::singleton(file.files[i].clone());

        // Out-of-order completions and a replay reach 12 bytes with a gap.
        for i in [2, 0, 2] {
            builder.add_origin_subcompaction(&input(i));
        }
        let partial = builder.expiring(&meta).unwrap();
        assert!(!partial.destruct_self && !partial.all_data_files_compacted);
        assert_eq!(partial.to_delete().count(), 0);
        let spans = partial.spans().next().unwrap();
        assert_eq!(spans.spans.len(), 2);
        assert_eq!(spans.spans[0].offset, 0);
        assert_eq!(spans.spans[1].offset, 8);

        builder.add_origin_subcompaction(&input(1));
        assert!(matches!(
            builder.files[&file.name],
            super::FileCoverage::Full { size: 12 }
        ));
        builder.add_origin_subcompaction(&input(0));
        let full = builder.expiring(&meta).unwrap();
        assert!(full.destruct_self && full.all_data_files_compacted);
        assert_eq!(full.to_delete().collect::<Vec<_>>(), ["data.log"]);
        assert_eq!(full.spans().count(), 0);

        meta.physical_files[0].size += 1;
        assert!(builder.expiring(&meta).is_err());
    }

    #[test]
    fn test_overlap_cannot_cover_a_gap() {
        let meta = test_meta(12, &[(0, 6), (4, 6)]);
        let mut builder = CompactionRunInfoBuilder::default();
        builder.add_origin_subcompaction(&Subcompaction::of_many(
            meta.physical_files[0].files.iter().cloned(),
        ));
        builder.normalize_spans();
        let partial = builder.expiring(&meta).unwrap();
        assert_eq!(partial.to_delete().count(), 0);
        assert_eq!(partial.spans().next().unwrap().spans.len(), 2);
    }

    #[tokio::test]
    async fn test_ignore_small_files() {
        let const_val = |_| b"fiolvit".to_vec();
        let g11 =
            LogFileBuilder::from_iter(KvGen::new(gen_min_max(1, 1, 2, 10, 20), const_val), |_| {});
        let g12 =
            LogFileBuilder::from_iter(KvGen::new(gen_min_max(1, 3, 4, 15, 25), const_val), |_| {});
        let g21 =
            LogFileBuilder::from_iter(KvGen::new(gen_min_max(3, 5, 6, 30, 40), const_val), |_| {});
        let g22 =
            LogFileBuilder::from_iter(KvGen::new(gen_min_max(4, 7, 8, 45, 55), const_val), |_| {});
        let st = TmpStorage::create();
        let m = st
            .build_flush_logs("v1/1", "v1/backupmeta/1.meta", [[g11, g12], [g21, g22]])
            .await;

        let mut coll1 = CompactionRunInfoBuilder::default();
        let cr = SubcompactionExec::default_config(st.storage().clone());
        let subc = Subcompaction::singleton(m.physical_files[0].files[0].clone());
        let res = cr.run(subc, Default::default()).await.unwrap();
        coll1.add_subcompaction(&res);
        let mig = coll1.mig(st.storage().clone()).await.unwrap();
        assert_eq!(mig.edit_meta.len(), 1);
        assert!(!mig.edit_meta[0].destruct_self);
        assert!(!mig.edit_meta[0].all_data_files_compacted);
        assert_eq!(mig.edit_meta[0].delete_physical_files.len(), 0);
        assert_eq!(mig.edit_meta[0].delete_logical_files.len(), 1);

        let subc = Subcompaction::singleton(m.physical_files[0].files[1].clone());
        let cr = SubcompactionExec::default_config(st.storage().clone());
        let res2 = cr.run(subc, Default::default()).await.unwrap();
        coll1.add_subcompaction(&res2);
        let mig = coll1.mig(st.storage().clone()).await.unwrap();
        assert_eq!(mig.edit_meta.len(), 1);
        assert!(!mig.edit_meta[0].destruct_self);
        assert!(!mig.edit_meta[0].all_data_files_compacted);
        assert_eq!(mig.edit_meta[0].delete_physical_files.len(), 1);
        assert_eq!(mig.edit_meta[0].delete_logical_files.len(), 0);

        let subc = Subcompaction::singleton(m.physical_files[1].files[0].clone());
        let cr = SubcompactionExec::default_config(st.storage().clone());
        let res3 = cr.run(subc, Default::default()).await.unwrap();
        coll1.add_subcompaction(&res3);
        let mig = coll1.mig(st.storage().clone()).await.unwrap();
        assert_eq!(mig.edit_meta.len(), 1);
        assert!(!mig.edit_meta[0].destruct_self);
        assert!(!mig.edit_meta[0].all_data_files_compacted);
        assert_eq!(mig.edit_meta[0].delete_physical_files.len(), 1);
        assert_eq!(mig.edit_meta[0].delete_logical_files.len(), 1);

        let subc = Subcompaction::singleton(m.physical_files[1].files[1].clone());
        let cr = SubcompactionExec::default_config(st.storage().clone());
        let res4 = cr.run(subc, Default::default()).await.unwrap();
        coll1.add_subcompaction(&res4);
        let mig = coll1.mig(st.storage().clone()).await.unwrap();
        assert_eq!(mig.edit_meta.len(), 1);
        assert!(mig.edit_meta[0].destruct_self);
        assert!(mig.edit_meta[0].all_data_files_compacted);
        assert_eq!(mig.edit_meta[0].delete_physical_files.len(), 2);
        assert_eq!(mig.edit_meta[0].delete_logical_files.len(), 0);
    }

    #[tokio::test]
    async fn test_collect_single() {
        let const_val = |_| b"fiolvit".to_vec();
        let g1 =
            LogFileBuilder::from_iter(KvGen::new(gen_min_max(1, 1, 2, 10, 20), const_val), |_| {});
        let g2 =
            LogFileBuilder::from_iter(KvGen::new(gen_min_max(1, 3, 4, 15, 25), const_val), |_| {});
        let st = TmpStorage::create();
        let m = st
            .build_flush("1.log", "v1/backupmeta/1.meta", [g1, g2])
            .await;

        let mut coll = CompactionRunInfoBuilder::default();
        let cr = SubcompactionExec::default_config(st.storage().clone());
        let subc = Subcompaction::singleton(m.physical_files[0].files[0].clone());
        let res = cr.run(subc, Default::default()).await.unwrap();
        coll.add_subcompaction(&res);
        let mig = coll.mig(st.storage().clone()).await.unwrap();
        assert_eq!(mig.edit_meta.len(), 1);
        assert!(!mig.edit_meta[0].destruct_self);

        let mut coll = CompactionRunInfoBuilder::default();
        let subc = Subcompaction::of_many(m.physical_files[0].files.iter().cloned());
        coll.add_subcompaction(&SubcompactionResult::of(subc));
        let mig = coll.mig(st.storage().clone()).await.unwrap();
        assert_eq!(mig.edit_meta.len(), 1);
        assert!(mig.edit_meta[0].destruct_self);

        assert_eq!(mig.compactions.len(), 1);
        let c = &mig.compactions[0];
        assert_eq!(c.input_min_ts, 10);
        assert_eq!(c.input_max_ts, 25);
    }

    #[tokio::test]
    async fn test_collect_many() {
        let const_val = |_| b"fiolvit".to_vec();
        let st = TmpStorage::create();
        let of_region = |region| {
            LogFileBuilder::from_iter(
                KvGen::new(gen_min_max(region, 1, 2, 10, 20), const_val),
                |v| v.region_id = region as u64,
            )
        };
        let of_region_meta = |region, is_meta| {
            LogFileBuilder::from_iter(
                KvGen::new(gen_min_max(region, 1, 2, 10, 20), const_val),
                |v| {
                    v.region_id = region as u64;
                    v.is_meta = is_meta;
                },
            )
        };
        let f1 = st
            .build_flush(
                "1.log",
                "v1/backupmeta/1.meta",
                [of_region(1), of_region(2), of_region(3)],
            )
            .await;
        let f2 = st
            .build_flush_with_meta(
                "2.log",
                "v1/backupmeta/2.meta",
                [of_region(1), of_region(2), of_region(3)],
                Some([of_region_meta(4, true)]),
            )
            .await;

        let subc1 = Subcompaction::of_many([
            f1.physical_files[0].files[0].clone(),
            f2.physical_files[0].files[0].clone(),
        ]);
        let subc2 = Subcompaction::of_many([
            f1.physical_files[0].files[1].clone(),
            f2.physical_files[0].files[1].clone(),
        ]);
        let subc3 = Subcompaction::singleton(f2.physical_files[0].files[2].clone());

        let mut coll = CompactionRunInfoBuilder::default();
        coll.add_subcompaction(&SubcompactionResult::of(subc1));
        coll.add_subcompaction(&SubcompactionResult::of(subc2));
        coll.add_subcompaction(&SubcompactionResult::of(subc3));
        let mig = coll.mig(st.storage().clone()).await.unwrap();
        assert_eq!(mig.edit_meta.len(), 2);
        let check = |me: &brpb::MetaEdit| match me.get_path() {
            "v1/backupmeta/1.meta" => {
                assert!(!me.destruct_self);
                // file 3 not compacted
                assert!(!me.all_data_files_compacted);
                assert_eq!(me.delete_logical_files.len(), 1);
                assert_eq!(me.delete_logical_files[0].spans.len(), 2);
            }
            "v1/backupmeta/2.meta" => {
                // file 4 not compacted
                assert!(!me.destruct_self);
                // but file 4 is meta kv file
                assert!(me.all_data_files_compacted);
                assert_eq!(me.delete_physical_files.len(), 1, "{:?}", me);
                assert_eq!(me.delete_logical_files.len(), 0, "{:?}", me);
            }
            _ => unreachable!(),
        };
        mig.edit_meta.iter().for_each(check);

        assert_eq!(mig.compactions.len(), 1);
        let c = &mig.compactions[0];
        assert_eq!(c.input_min_ts, 10);
        assert_eq!(c.input_max_ts, 20);
    }
}
