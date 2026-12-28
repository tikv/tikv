// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Read classic BR record ranges without a SQL executor or output writer.
//! Load the snapshot once, schedule its shards independently, and consume
//! each downloaded shard with backpressure from the caller.

use std::collections::{BTreeMap, HashMap, HashSet};

use anyhow::{Context, Result, bail, ensure};
use engine_traits::{CF_DEFAULT, CF_WRITE};
use external_storage::ExternalStorage;
use kvproto::{
    brpb::{BackupMeta, BackupMode, File, MetaFile, Schema},
    coprocessor::KeyRange,
};
use openssl::sha::sha256;
use protobuf::Message;
use serde_json::Value;
use tidb_query_common::util::convert_to_prefix_next;
use tidb_query_datatype::codec::table::{
    PREFIX_LEN, TABLE_PREFIX, decode_table_id, encode_row_key,
};

// kvproto/pkg/brpb/backup_schema_version.go at the pinned kvproto revision.
const MAX_BACKUP_SCHEMA_VERSION: u32 = 2;

/// The metadata and record SST ranges of a BR full SQL backup.
pub struct Snapshot {
    /// Tables in deterministic database and table name order.
    pub tables: Vec<Table>,
    /// Snapshot TSO shared by all shards.
    pub end_version: u64,
    /// SHA-256 of the source backupmeta.
    pub metadata_digest: [u8; 32],
    /// True for snapshots with the old collation rules.
    pub legacy_collations: bool,
}

/// A logical SQL table with record shards from all its partitions.
pub struct Table {
    /// Original database name at the snapshot.
    pub database_name: String,
    /// Original table name at the snapshot.
    pub table_name: String,
    /// TiDB TableInfo at the snapshot timestamp.
    pub table_info: Value,
    /// Whether the table reports nonzero BR row statistics.
    pub has_table_stats: bool,
    /// Disjoint record ranges ordered by raw key.
    pub shards: Vec<Shard>,
}

/// BR creates one write SST and at most one default SST for a scan range.
#[derive(Clone, Debug)]
pub struct Shard {
    range: KeyRange,
    pub keyspace_prefix: Vec<u8>,
    pub end_version: u64,
    /// Number of rows in the complete range according to BR.
    pub expected_rows: u64,
    write: File,
    default: Option<File>,
}

#[derive(Default)]
struct RangeFiles {
    write: Option<File>,
    default: Option<File>,
}

// BR combines logical KV counts and bytes by addition and the checksum by
// XOR across both column families, secondary indexes and all partitions.
#[derive(Debug, Default, PartialEq)]
struct Checksum {
    kvs: u64,
    bytes: u64,
    crc64xor: u64,
}

impl Checksum {
    fn add(&mut self, file: &File) -> Result<()> {
        self.kvs = self
            .kvs
            .checked_add(file.get_total_kvs())
            .context("BR table KV count overflow")?;
        self.bytes = self
            .bytes
            .checked_add(file.get_total_bytes())
            .context("BR table byte count overflow")?;
        self.crc64xor ^= file.get_crc64xor();
        Ok(())
    }
}

impl Snapshot {
    /// Load and validate a full snapshot without downloading data SSTs.
    pub async fn load(storage: &dyn ExternalStorage) -> Result<Self> {
        let bytes = crate::read_metadata(storage.read("backupmeta"))
            .await
            .context("read BR backupmeta")?;
        let mut metadata = BackupMeta::new();
        metadata
            .merge_from_bytes(&bytes)
            .context("decode BR backupmeta (an unencrypted backup is required)")?;
        ensure!(
            matches!(metadata.get_version(), 0 | 1)
                && metadata.get_backup_schema_version() <= MAX_BACKUP_SCHEMA_VERSION
                && metadata.get_unknown_fields().iter().next().is_none(),
            "unsupported BR metadata (version {}, schema version {})",
            metadata.get_version(),
            metadata.get_backup_schema_version()
        );
        ensure!(
            !metadata.get_is_raw_kv() && !metadata.get_is_txn_kv(),
            "BR backup must contain TiDB SQL table schemas"
        );
        ensure!(
            metadata.get_mode() == BackupMode::Scan && metadata.get_ranges().is_empty(),
            "BR backup must use scan mode"
        );
        let end_version = metadata.get_end_version();
        ensure!(
            end_version != 0
                && (metadata.get_start_version() == 0
                    || metadata.get_start_version() == end_version),
            "BR backup must be a full snapshot"
        );

        let mut schemas = metadata.take_schemas().into_vec();
        read_index(storage, metadata.take_schema_index(), |mut leaf| {
            schemas.extend(leaf.take_schemas().into_vec());
        })
        .await?;
        let mut files = metadata.take_files().into_vec();
        read_index(storage, metadata.take_file_index(), |mut leaf| {
            files.extend(leaf.take_data_files().into_vec());
        })
        .await?;

        let mut tables = Vec::new();
        let mut physical_tables = HashMap::new();
        let mut checksums = Vec::new();
        let mut names = HashSet::new();
        for schema in schemas {
            let Some((table, physical_ids)) = parse_table(&schema)? else {
                continue;
            };
            ensure!(
                names.insert((
                    table.database_name.to_ascii_lowercase(),
                    table.table_name.to_ascii_lowercase()
                )),
                "duplicate BR table {}.{}",
                table.database_name,
                table.table_name
            );
            checksums.push((
                Checksum {
                    kvs: schema.get_total_kvs(),
                    bytes: schema.get_total_bytes(),
                    crc64xor: schema.get_crc64xor(),
                },
                Checksum::default(),
            ));
            for id in physical_ids {
                ensure!(
                    physical_tables.insert(id, tables.len()).is_none(),
                    "duplicate physical table ID {id} in BR backup"
                );
            }
            tables.push(table);
        }

        let mut ranges = BTreeMap::new();
        let mut object_names = HashSet::new();
        for mut file in files {
            let name = file.get_name().to_owned();
            validate_object_name(&name)?;
            ensure!(file.get_size() > 0, "BR SST {name} has no size");
            ensure!(
                file.get_table_metas().is_empty(),
                "multi-table BR SST {name} is unsupported"
            );
            ensure!(
                object_names.insert(name.clone()),
                "duplicate BR SST object {name}"
            );
            ensure!(
                (file.get_start_version() == 0 || file.get_start_version() == end_version)
                    && (file.get_end_version() == 0 || file.get_end_version() == end_version),
                "BR SST {name} has a different backup timestamp"
            );
            let start = file.take_start_key();
            let end = file.take_end_key();
            ensure!(start < end, "invalid range in BR SST {name}");
            let slot = ranges
                .entry((start, end))
                .or_insert_with(RangeFiles::default);
            let cf = file.get_cf();
            let target = match cf {
                CF_WRITE => &mut slot.write,
                CF_DEFAULT => &mut slot.default,
                // Older BR metadata can omit cf, but the filename still carries it.
                "" if name.ends_with("_write.sst") => &mut slot.write,
                "" if name.ends_with("_default.sst") => &mut slot.default,
                _ => bail!("unexpected column family {cf:?} in BR SST {name}"),
            };
            ensure!(
                target.replace(file).is_none(),
                "multiple BR SSTs for one column family in the range of {name}"
            );
        }

        let mut keyspace = None;
        for ((start, end), files) in ranges {
            let (keyspace_prefix, start) = strip_keyspace_prefix(&start);
            ensure!(
                keyspace.get_or_insert_with(|| keyspace_prefix.to_vec()) == keyspace_prefix,
                "BR metadata mixes keyspaces"
            );
            let end = end
                .strip_prefix(keyspace_prefix)
                .context("BR range crosses a keyspace boundary")?;
            let id = decode_table_id(start).context("decode BR SST physical table ID")?;
            let table_index = physical_tables
                .get(&id)
                .with_context(|| format!("BR SST has no schema for physical table ID {id}"))?;

            // BR counts each logical KV once, in default for long values
            // and write for short ones. Schema totals also include indexes.
            let write = files.write.context("BR range has no write SST")?;
            let entries = write
                .get_total_kvs()
                .checked_add(files.default.as_ref().map_or(0, File::get_total_kvs))
                .context("BR range KV count overflow")?;
            let (_, total) = &mut checksums[*table_index];
            total.add(&write)?;
            if let Some(default) = &files.default {
                total.add(default)?;
            }

            // Skip index ranges and require each record SST to fit entirely
            // within its table so its BR count is an exact row count.
            let mut record_start = encode_row_key(id, i64::MIN);
            record_start.truncate(PREFIX_LEN);
            let mut record_end = record_start.clone();
            convert_to_prefix_next(&mut record_end);
            if end <= record_start.as_slice() || start >= record_end.as_slice() {
                continue;
            }
            // PrefixNext on the maximal integer handle may carry into the
            // record separator and leave a suffix of zero bytes.
            let end = if end
                .strip_prefix(record_end.as_slice())
                .is_some_and(|suffix| suffix.iter().all(|&b| b == 0))
            {
                record_end.as_slice()
            } else {
                end
            };
            ensure!(
                start >= record_start.as_slice() && end <= record_end.as_slice(),
                "BR range mixes record and non-record keys for table {id}"
            );
            ensure!(
                entries > 0,
                "BR record range lacks KV counts for table {id}"
            );

            let mut range = KeyRange::default();
            range.set_start(start.to_vec());
            range.set_end(end.to_vec());
            let shards = &mut tables[*table_index].shards;
            if let Some(previous) = shards.last() {
                ensure!(
                    previous.range.get_end() <= range.get_start(),
                    "overlapping BR record ranges for physical table ID {id}"
                );
            }
            shards.push(Shard {
                range,
                keyspace_prefix: keyspace_prefix.to_vec(),
                end_version,
                expected_rows: entries,
                write,
                default: files.default,
            });
        }
        for (table, (expected, actual)) in tables.iter().zip(checksums) {
            // BR omits the table checksum stats when checksum is disabled.
            ensure!(
                expected == Checksum::default() || expected == actual,
                "BR file inventory mismatch for {}.{}: expected {expected:?}, got {actual:?}",
                table.database_name,
                table.table_name
            );
        }
        tables.sort_by(|left, right| {
            (&left.database_name, &left.table_name).cmp(&(&right.database_name, &right.table_name))
        });

        Ok(Self {
            tables,
            end_version,
            metadata_digest: sha256(&bytes),
            legacy_collations: metadata
                .get_new_collations_enabled()
                .eq_ignore_ascii_case("false"),
        })
    }
}

fn parse_table(schema: &Schema) -> Result<Option<(Table, Vec<i64>)>> {
    if schema.get_table().is_empty() {
        return Ok(None);
    }
    let table_info: Value =
        serde_json::from_slice(schema.get_table()).context("decode BR table schema")?;
    if table_info.is_null() || !table_info["view"].is_null() || !table_info["sequence"].is_null() {
        return Ok(None);
    }
    let database_info: Value =
        serde_json::from_slice(schema.get_db()).context("decode BR database schema")?;
    let database_name =
        schema_name(&database_info["db_name"]).context("missing BR database name")?;
    let table_name = schema_name(&table_info["name"]).context("missing BR table name")?;
    let id = table_info["id"].as_i64().context("missing BR table ID")?;
    let mut ids = vec![id];
    if let Some(definitions) = table_info["partition"]["definitions"].as_array() {
        for definition in definitions {
            ids.push(
                definition["id"]
                    .as_i64()
                    .context("missing BR partition ID")?,
            );
        }
    }
    Ok(Some((
        Table {
            database_name,
            table_name,
            table_info,
            has_table_stats: schema.get_total_kvs() > 0,
            shards: Vec::new(),
        },
        ids,
    )))
}

fn schema_name(value: &Value) -> Option<String> {
    value
        .as_str()
        .or_else(|| value["O"].as_str())
        .filter(|name| !name.is_empty())
        .map(ToOwned::to_owned)
}

async fn read_index(
    storage: &dyn ExternalStorage,
    root: MetaFile,
    mut visit: impl FnMut(MetaFile),
) -> Result<()> {
    let mut seen_names = HashSet::new();
    let mut pending = Vec::new();
    let mut node = root;
    loop {
        pending.extend(node.take_meta_files().into_vec().into_iter().rev());
        visit(node);
        let Some(reference) = pending.pop() else {
            return Ok(());
        };
        let name = reference.get_name();
        validate_object_name(name)?;
        ensure!(
            seen_names.insert(name.to_owned()),
            "repeated BR metafile reference {name}"
        );
        let bytes = crate::read_metadata(storage.read(name))
            .await
            .with_context(|| format!("read BR metafile {name}"))?;
        ensure!(
            sha256(&bytes).as_slice() == reference.get_sha256(),
            "SHA-256 mismatch for BR metafile {name}"
        );
        node = MetaFile::new();
        node.merge_from_bytes(&bytes)
            .with_context(|| format!("decode BR metafile {name}"))?;
    }
}

fn validate_object_name(name: &str) -> Result<()> {
    ensure!(
        !name.contains(['\\', '\0'])
            && name
                .split('/')
                .all(|part| !part.is_empty() && part != "." && part != ".."),
        "invalid object path in BR metadata"
    );
    Ok(())
}

fn strip_keyspace_prefix(key: &[u8]) -> (&[u8], &[u8]) {
    // The API V2 transaction keyspace prefix consists of 'x' and a 3-byte ID.
    if key.starts_with(b"x")
        && key
            .get(4..)
            .is_some_and(|key| key.starts_with(TABLE_PREFIX))
    {
        key.split_at(4)
    } else {
        (&[], key)
    }
}

impl Shard {
    /// Half-open record key range, with the API keyspace prefix removed.
    pub fn range(&self) -> &KeyRange {
        &self.range
    }

    /// Compressed bytes to reserve before downloading both SSTs.
    pub fn input_bytes(&self) -> Result<u64> {
        self.write
            .get_size()
            .checked_add(self.default.as_ref().map_or(0, File::get_size))
            .context("SST range byte count overflow")
    }
}
#[cfg(test)]
mod tests;
