// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.
use std::{collections::HashSet, ops::Deref};

use bytes::Bytes;
use derive_more::Display;
use kvproto::brpb::{self, FileType};

use self::collector::CollectSubcompactionConfig;
use crate::{
    statistic::{LoadStatistic, SubcompactStatistic},
    storage::{Epoch, LogFile, LogFileId},
    util,
};

pub const SST_OUT_REL: &str = "outputs";
pub const META_OUT_REL: &str = "metas";

#[derive(Debug, Clone)]
pub struct Input {
    pub id: LogFileId,
    pub file_real_size: u64,
    pub compression: brpb::CompressionType,
    pub crc64xor: u64,
    pub num_of_entries: u64,
}

impl Input {
    fn key_value_size(&self) -> crate::Result<u64> {
        // Each encoded entry includes two u32 lengths for its key and value.
        const HEADER_SIZE_PER_ENTRY: u64 = std::mem::size_of::<u32>() as u64 * 2;
        HEADER_SIZE_PER_ENTRY
            .checked_mul(self.num_of_entries)
            .and_then(|headers| self.file_real_size.checked_sub(headers))
            .ok_or_else(|| {
                crate::ErrorKind::Other(format!(
                    "invalid entry size for {:?}: {} bytes cannot hold {} entry headers",
                    self.id, self.file_real_size, self.num_of_entries
                ))
                .into()
            })
    }
}

/// The group key of collecting subcompactions.
#[derive(Hash, Debug, PartialEq, Eq, Clone, Copy, Display)]
#[display(
    fmt = "key(r={},{},{:?},m?={},t={})",
    region_id,
    cf,
    ty,
    is_meta,
    table_id
)]
pub struct SubcompactionCollectKey {
    pub cf: &'static str,
    pub region_id: u64,
    pub ty: FileType,
    pub is_meta: bool,
    pub table_id: i64,
}

/// A subcompaction.
#[derive(Debug, Display, Clone)]
#[display(fmt = "compaction({},sz={})", subc_key, size)]
pub struct Subcompaction {
    pub inputs: Vec<Input>,
    pub size: u64,
    pub subc_key: SubcompactionCollectKey,

    pub input_max_ts: u64,
    pub input_min_ts: u64,
    pub compact_from_ts: u64,
    pub compact_to_ts: u64,
    pub min_key: Bytes,
    pub max_key: Bytes,
    pub epoch_hints: Vec<EpochHint>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct EpochHint {
    pub start_key: Bytes,
    pub end_key: Bytes,
    pub region_epoch: Epoch,
}

// "Embed" the subcompaction collect key field here.
impl Deref for Subcompaction {
    type Target = SubcompactionCollectKey;

    fn deref(&self) -> &Self::Target {
        &self.subc_key
    }
}

impl Subcompaction {
    fn merge(&mut self, other: Subcompaction) {
        let Subcompaction {
            inputs,
            size,
            subc_key,
            input_max_ts,
            input_min_ts,
            compact_from_ts,
            compact_to_ts,
            min_key,
            max_key,
            epoch_hints,
        } = other;

        debug_assert_eq!(self.subc_key, subc_key);
        debug_assert_eq!(self.compact_from_ts, compact_from_ts);
        debug_assert_eq!(self.compact_to_ts, compact_to_ts);

        self.inputs.extend(inputs);
        self.size += size;
        self.input_min_ts = self.input_min_ts.min(input_min_ts);
        self.input_max_ts = self.input_max_ts.max(input_max_ts);
        if self.min_key > min_key {
            self.min_key = min_key;
        }
        if self.max_key < max_key {
            self.max_key = max_key;
        }

        if !epoch_hints.is_empty() {
            let mut merged_hints: HashSet<_> = self.epoch_hints.drain(..).collect();
            merged_hints.extend(epoch_hints);
            self.epoch_hints = merged_hints.into_iter().collect();
        }
    }
}

#[derive(Debug, Clone)]
pub struct SubcompactionResult {
    /// The origin subcompaction.
    pub origin: Subcompaction,
    /// The serializable metadata of this subcompaction.
    pub meta: brpb::LogFileSubcompaction,

    /// The expected crc64 for the generated SSTs.
    pub expected_crc64: Option<u64>,
    /// The expected key count for the generated SSTs.
    pub expected_keys: u64,
    /// The expected logical data size for the generated SSTs.
    pub expected_size: u64,

    pub load_stat: LoadStatistic,
    pub compact_stat: SubcompactStatistic,
}

impl SubcompactionResult {
    pub fn of(origin: Subcompaction) -> Self {
        Self {
            meta: Default::default(),
            expected_crc64: Some(0),
            expected_keys: Default::default(),
            expected_size: Default::default(),
            load_stat: Default::default(),
            compact_stat: Default::default(),
            origin,
        }
    }
}

#[derive(Debug)]
struct UnformedSubcompaction {
    size: u64,
    inputs: Vec<Input>,
    min_ts: u64,
    max_ts: u64,
    // Own only the selected bounds and reuse their buffers as the range grows.
    min_key: Vec<u8>,
    max_key: Vec<u8>,
    epoch_hints: HashSet<EpochHint>,
}

impl UnformedSubcompaction {
    /// create the initial state by a singleton file.
    fn by_file(file: LogFile) -> Self {
        let mut epoch_hints = HashSet::new();
        Self::collect_epoch_hints(&mut epoch_hints, &file);
        UnformedSubcompaction {
            size: file.file_real_size,
            min_ts: file.min_ts,
            max_ts: file.max_ts,
            min_key: file.min_key.to_vec(),
            max_key: file.max_key.to_vec(),
            epoch_hints,
            inputs: vec![to_input(file)],
        }
    }

    fn collect_epoch_hints(hints: &mut HashSet<EpochHint>, file: &LogFile) {
        for hint in file.epoch_hints() {
            // Only detach new hints from the metadata buffer. Most inputs
            // in the same region repeat the same epoch and key range.
            if !hints.contains(&hint) {
                hints.insert(EpochHint {
                    start_key: Bytes::copy_from_slice(&hint.start_key),
                    end_key: Bytes::copy_from_slice(&hint.end_key),
                    region_epoch: hint.region_epoch,
                });
            }
        }
    }

    /// Form a [`Subcompaction`] by the current state.
    fn form(
        self,
        key: &SubcompactionCollectKey,
        cfg: &CollectSubcompactionConfig,
    ) -> Subcompaction {
        Subcompaction {
            inputs: self.inputs,
            size: self.size,
            input_min_ts: self.min_ts,
            input_max_ts: self.max_ts,
            min_key: self.min_key.into(),
            max_key: self.max_key.into(),
            compact_from_ts: cfg.compact_from_ts,
            compact_to_ts: cfg.compact_to_ts,
            subc_key: *key,
            epoch_hints: self.epoch_hints.into_iter().collect(),
        }
    }

    /// add a new file to the state.
    fn add_file(&mut self, file: LogFile) {
        Self::collect_epoch_hints(&mut self.epoch_hints, &file);

        self.size += file.file_real_size;
        self.min_ts = self.min_ts.min(file.min_ts);
        self.max_ts = self.max_ts.max(file.max_ts);
        if self.max_key.as_slice() < file.max_key.as_ref() {
            file.max_key.as_ref().clone_into(&mut self.max_key);
        }
        if self.min_key.as_slice() > file.min_key.as_ref() {
            file.min_key.as_ref().clone_into(&mut self.min_key);
        }
        self.inputs.push(to_input(file));
    }
}

impl SubcompactionCollectKey {
    /// extract the keys from the meta file.
    fn by_file(file: &LogFile) -> Self {
        SubcompactionCollectKey {
            is_meta: file.is_meta,
            region_id: file.region_id,
            cf: file.cf,
            ty: file.ty,
            table_id: file.table_id,
        }
    }
}

/// Convert a log file to an input of compaction.
fn to_input(file: LogFile) -> Input {
    Input {
        id: file.id,
        file_real_size: file.file_real_size,
        compression: file.compression,
        crc64xor: file.crc64xor,
        num_of_entries: file.number_of_entries as u64,
    }
}

pub mod collector;
pub mod exec;
pub mod meta;
