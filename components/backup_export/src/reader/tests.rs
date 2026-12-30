// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{fs, path::Path};

use engine_rocks::RocksSstWriterBuilder;
use engine_traits::{SstWriter, SstWriterBuilder};
use external_storage::LocalStorage;
use serde_json::json;
use tempfile::TempDir;
use tidb_query_datatype::{
    codec::{
        Datum, datum,
        table::{encode_common_handle, encode_index_seek_key, encode_row},
    },
    expr::EvalContext,
};
use txn_types::Write;

use super::*;

#[test]
fn exports_full_snapshot_with_inline_and_indexed_metadata() -> Result<()> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async {
        for (prefix, indexed, short_bounds) in [
            (&b""[..], false, false),
            (&b""[..], false, true),
            (&b"x\0\0\x03"[..], true, false),
        ] {
            let backup = TempDir::new()?;
            let row_key = |id| -> Result<Vec<u8>> {
                if indexed {
                    let handle = datum::encode_key(
                        &mut EvalContext::default(),
                        &[Datum::I64(id), Datum::I64(id + 10)],
                    )?;
                    Ok(encode_common_handle(102, &handle))
                } else {
                    Ok(encode_row_key(102, id))
                }
            };
            let short_key = row_key(1)?;
            let long_key = row_key(2)?;
            let long_text = "a".repeat(1024);
            // The old row predates ADD COLUMN. The new row has explicit
            // NULLs, which must not be replaced by origin defaults.
            let short_value = encode_row(&mut EvalContext::default(),
                vec![Datum::Bytes("你好".as_bytes().to_vec())], &[3])?;
            let long_value = encode_row(&mut EvalContext::default(),
                vec![Datum::Bytes(long_text.as_bytes().to_vec()), Datum::Null, Datum::Null], &[3, 4, 5])?;
            let scoped_key = |key: &[u8]| [prefix, key].concat();
            let sst_key = |key: &[u8], ts: u64| {
                let encoded = Key::from_raw(&scoped_key(key)).append_ts(ts.into());
                keys::data_key(encoded.as_encoded())
            };

            let mut start = encode_row_key(102, i64::MIN);
            let mut end = encode_row_key(102, i64::MAX);
            if indexed {
                start.truncate(PREFIX_LEN);
                end.truncate(PREFIX_LEN);
            } else if short_bounds {
                // Adjacent one-byte prefixes contain both handles 1 and 2.
                start = short_key[..PREFIX_LEN + 1].to_vec();
                end = start.clone();
            }
            convert_to_prefix_next(&mut end);
            let start = scoped_key(&start);
            let end = scoped_key(&end);

            let short_write = Write::new(WriteType::Put, 11.into(), Some(short_value.clone()));
            let long_write = Write::new(WriteType::Put, 12.into(), None);
            let mut write = write_sst(
                backup.path(),
                CF_WRITE,
                &start,
                &end,
                &[
                    (sst_key(&short_key, 21), short_write.as_ref().to_bytes()),
                    (sst_key(&long_key, 22), long_write.as_ref().to_bytes()),
                ],
            )?;
            write.set_total_kvs(1);
            let mut default = write_sst(
                backup.path(),
                CF_DEFAULT,
                &start,
                &end,
                &[(sst_key(&long_key, 12), long_value.clone())],
            )?;

            default.set_total_kvs(1);
            let mut schema = Schema::default();
            schema.set_total_kvs(2);
            schema.set_db(br#"{"db_name":{"O":"database","L":"database"}}"#.to_vec());
            let mut info: Value = serde_json::from_slice(&test_table_schema(indexed)?)?;
            let cols = info["cols"].as_array_mut().unwrap();
            cols.push(json!({
                "id": 4, "state": 5, "name": {"O":"year"}, "offset": cols.len(),
                "origin_default":"69", "default":"70",
                "type":{"Tp":13, "Flag":0, "Flen":4, "Decimal":0, "Charset":"binary", "Collate":"binary"}
            }));
            cols.push(json!({
                "id": 5, "state": 5, "name": {"O":"code"}, "offset": cols.len(),
                "origin_default":"abc  ", "default":"lower('NEW')", "default_is_expr":true,
                "type":{"Tp":254, "Flag":0, "Flen":5, "Decimal":0, "Charset":"utf8mb4", "Collate":"utf8mb4_bin"}
            }));
            schema.set_table(serde_json::to_vec(&info)?);

            let mut meta = BackupMeta::default();
            meta.set_end_version(30);
            if indexed {
                meta.set_version(1);
                meta.set_backup_schema_version(MAX_BACKUP_SCHEMA_VERSION);
                let mut leaf = MetaFile::default();
                leaf.mut_schemas().push(schema);
                let schema_index = write_index(backup.path(), "schema", leaf)?;
                meta.set_schema_index(schema_index);

                let mut leaf = MetaFile::default();
                leaf.mut_data_files().push(write);
                leaf.mut_data_files().push(default);
                let file_index = write_index(backup.path(), "files", leaf)?;
                meta.set_file_index(file_index);
            } else {
                meta.mut_schemas().push(schema);
                meta.mut_files().push(write);
                meta.mut_files().push(default);
            }
            fs::write(backup.path().join("backupmeta"), meta.write_to_bytes()?)?;

            let storage = LocalStorage::new(backup.path())?;
            let snapshot = Snapshot::load(&storage).await?;
            assert_eq!(snapshot.end_version, 30);
            let table = &snapshot.tables[0];
            assert_eq!(table.database_name, "database");
            assert_eq!(table.table_name, "rows");
            assert_eq!(table.shards.len(), 1);
            let shard = &table.shards[0];
            assert_eq!(shard.expected_rows, 2);
            let range = &shard.range;
            let downloaded = shard.download(&storage).await?;
            // The raw interface sees the same short and long values without
            // constructing a coprocessor executor. Split at the second key.
            let raw = downloaded.scan_range(range.get_start(), range.get_end())?
                .collect::<Result<Vec<_>>>()?;
            assert_eq!(raw.len(), 2);
            assert_eq!((&raw[0].key, &raw[0].value, raw[0].commit_ts), (&short_key, &short_value, Some(21)));
            assert_eq!((&raw[1].key, &raw[1].value, raw[1].commit_ts), (&long_key, &long_value, Some(22)));
            let left = downloaded.scan_range(range.get_start(), &long_key)?.collect::<Result<Vec<_>>>()?;
            assert_eq!(left.len(), 1);
            assert_eq!(left[0].key, short_key);
            assert!(downloaded.scan_range(&long_key, &long_key)?.next().is_none());
            assert!(downloaded.scan_range(&[], range.get_end()).is_err());
            let right = downloaded
                .scan_range(&long_key, range.get_end())?
                .collect::<Result<Vec<_>>>()?;
            assert_eq!(right.len(), 1);
            assert_eq!(right[0].value, long_value);
            // The write contains a start TS, so a missing default CF must fail.
            let mut incomplete = shard.clone();
            incomplete.default = None;
            let incomplete = incomplete.download(&storage).await?;
            let mut missing = incomplete.scan_range(&long_key, range.get_end())?;
            let err = missing.next().unwrap().err().unwrap();
            assert!(err.to_string().contains("missing default SST"));
            let mut bad_digest = shard.clone();
            bad_digest.write.set_sha256(vec![0; 32]);
            assert!(bad_digest.download(&storage).await.is_err());
        }
        Ok(())
    })
}

fn snapshot_with_rows(dir: &Path, rows: &[(i64, u64)]) -> Result<BackupMeta> {
    let mut meta = BackupMeta::default();
    meta.set_end_version(30);
    let mut schema = Schema::default();
    schema.set_db(br#"{"db_name":{"O":"db"}}"#.to_vec());
    schema.set_table(test_table_schema(false)?);
    schema.set_total_kvs(rows.len() as u64);
    meta.mut_schemas().push(schema);
    if !rows.is_empty() {
        let value = encode_row(
            &mut EvalContext::default(),
            vec![Datum::Bytes(b"hello".to_vec())],
            &[3],
        )?;
        let write = Write::new(WriteType::Put, 10.into(), Some(value));
        let entries: Vec<_> = rows
            .iter()
            .map(|&(id, ts)| {
                let key = Key::from_raw(&encode_row_key(102, id)).append_ts(ts.into());
                (keys::data_key(key.as_encoded()), write.as_ref().to_bytes())
            })
            .collect();
        let mut file = write_sst(
            dir,
            CF_WRITE,
            &encode_row_key(102, i64::MIN),
            &encode_row_key(102, i64::MAX),
            &entries,
        )?;
        file.set_total_kvs(rows.len() as u64);
        meta.mut_files().push(file);
    }
    Ok(meta)
}

#[test]
fn rejects_missing_files_unknown_metadata_and_duplicate_versions() -> Result<()> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(async {
            let backup = TempDir::new()?;
            let dir = backup.path();
            let storage = LocalStorage::new(dir)?;
            let mut meta = snapshot_with_rows(dir, &[(1, 22), (1, 21)])?;
            let save = |meta: &BackupMeta| {
                fs::write(dir.join("backupmeta"), meta.write_to_bytes().unwrap())
            };
            save(&meta)?;
            let snapshot = Snapshot::load(&storage).await?;
            let shard = &snapshot.tables[0].shards[0];
            let downloaded = shard.download(&storage).await?;
            let bounds = shard.range();
            assert!(
                downloaded
                    .scan_range(bounds.get_start(), bounds.get_end())?
                    .collect::<Result<Vec<_>>>()
                    .is_err()
            );

            let mut undersized = shard.write.clone();
            undersized.set_size(1);
            let error = download_sst(&storage, &undersized).await.err().unwrap();
            assert!(format!("{error:#}").contains("downloaded size 2, expected 1"));

            meta.mut_schemas()[0].set_crc64xor(42);
            save(&meta)?;
            let err = Snapshot::load(&storage).await.err().unwrap();
            assert!(err.to_string().contains("inventory mismatch"));
            meta.mut_files()[0].set_crc64xor(42);
            save(&meta)?;
            Snapshot::load(&storage).await?;

            meta.set_backup_schema_version(MAX_BACKUP_SCHEMA_VERSION + 1);
            save(&meta)?;
            assert!(Snapshot::load(&storage).await.is_err());
            meta.set_backup_schema_version(0);
            meta.clear_files();
            save(&meta)?;
            let err = Snapshot::load(&storage).await.err().unwrap();
            assert!(err.to_string().contains("inventory mismatch"));
            Ok(())
        })
}

#[tokio::test]
async fn validates_ranges_before_skipping_secondary_indexes() -> Result<()> {
    let backup = TempDir::new()?;
    let dir = backup.path();
    let storage = LocalStorage::new(dir)?;
    let mut meta = snapshot_with_rows(dir, &[(1, 22)])?;
    let save =
        |meta: &BackupMeta| fs::write(dir.join("backupmeta"), meta.write_to_bytes().unwrap());

    // Index files contribute to the table checksum but produce no rows.
    let mut index = meta.get_files()[0].clone();
    index.set_name("index_write.sst".into());
    index.set_start_key(encode_index_seek_key(102, 1, &[]));
    index.set_end_key(encode_index_seek_key(102, 2, &[]));
    meta.mut_files().push(index);
    meta.mut_schemas()[0].set_total_kvs(2);
    save(&meta)?;
    let snapshot = Snapshot::load(&storage).await?;
    assert_eq!(snapshot.tables[0].shards.len(), 1);

    let index_end = meta.get_files()[1].get_end_key().to_vec();
    meta.mut_files()[1].set_end_key(encode_row_key(102, 1));
    save(&meta)?;
    assert!(Snapshot::load(&storage).await.is_err());
    meta.mut_files()[1].set_end_key(index_end);

    // These file totals still match even if the record range points elsewhere.
    let record = &mut meta.mut_files()[0];
    let mut start = encode_row_key(102, 1);
    start[PREFIX_LEN - 1] = b's';
    let mut end = start.clone();
    convert_to_prefix_next(&mut end);
    record.set_start_key(start);
    record.set_end_key(end);
    save(&meta)?;
    assert!(Snapshot::load(&storage).await.is_err());
    Ok(())
}

#[tokio::test]
async fn rejects_data_files_in_the_schema_index_without_table_stats() -> Result<()> {
    let backup = TempDir::new()?;
    let dir = backup.path();
    let mut meta = snapshot_with_rows(dir, &[(1, 22)])?;
    meta.mut_schemas()[0].set_total_kvs(0);
    let mut leaf = MetaFile::default();
    leaf.set_data_files(meta.take_files());
    meta.set_schema_index(write_index(dir, "schema", leaf)?);
    fs::write(dir.join("backupmeta"), meta.write_to_bytes()?)?;
    let storage = LocalStorage::new(dir)?;
    assert!(Snapshot::load(&storage).await.is_err());
    Ok(())
}

fn test_table_schema(common_handle: bool) -> Result<Vec<u8>> {
    let integer_pk = json!({
        "Tp": 8, "Flag": 3, "Flen": 20, "Decimal": 0, "Charset": "binary", "Collate": "binary",
    });
    let mut columns = vec![json!({
        "id": 1, "state": 5, "name": {"O": "id", "L": "id"}, "offset": 0, "type": integer_pk,
    })];
    if common_handle {
        columns.push(json!({
            "id": 2, "state": 5, "name": {"O": "tag", "L": "tag"}, "offset": 1, "type": integer_pk,
        }));
    }
    columns.push(json!({
        "id": 3, "state": 5, "name": {"O": "message", "L": "message"}, "offset": columns.len(),
        "type": {
            "Tp": 15, "Flag": 1, "Flen": 4096, "Decimal": 0,
            "Charset": "gbk", "Collate": "gbk_bin",
        },
    }));
    let indexes = if common_handle {
        json!([{
            "is_primary": true,
            "idx_cols": [{"offset": 0, "length": -1}, {"offset": 1, "length": -1}],
        }])
    } else {
        Value::Null
    };
    Ok(serde_json::to_vec(&json!({
        "id": 101, "state": 5, "name": {"O": "rows", "L": "rows"},
        "partition": {"enable": true, "definitions": [{"id": 102}]},
        "pk_is_handle": !common_handle,
        "is_common_handle": common_handle,
        "cols": columns,
        "index_info": indexes,
    }))?)
}

fn write_sst(
    directory: &Path,
    cf: &str,
    start: &[u8],
    end: &[u8],
    entries: &[(Vec<u8>, Vec<u8>)],
) -> Result<File> {
    let name = format!("record_{cf}.sst");
    let path = directory.join(&name);
    let mut writer = RocksSstWriterBuilder::new()
        .set_cf(cf)
        .build(path.to_str().unwrap())?;
    for (key, value) in entries {
        writer.put(key, value)?;
    }
    writer.finish()?;
    let bytes = fs::read(path)?;
    let mut file = File::default();
    file.set_name(name);
    file.set_start_key(start.to_vec());
    file.set_end_key(end.to_vec());
    // The BR writer emits an IV even for plaintext SSTs.
    file.set_cipher_iv(vec![0; 16]);
    file.set_size(bytes.len() as u64);
    file.set_sha256(sha256(&bytes).to_vec());
    Ok(file)
}

fn write_index(directory: &Path, name: &str, leaf: MetaFile) -> Result<MetaFile> {
    let bytes = leaf.write_to_bytes()?;
    fs::write(directory.join(name), &bytes)?;
    let mut reference = File::default();
    reference.set_name(name.to_owned());
    reference.set_sha256(sha256(&bytes).to_vec());
    let mut root = MetaFile::default();
    root.mut_meta_files().push(reference);
    Ok(root)
}
