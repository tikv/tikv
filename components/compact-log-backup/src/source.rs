// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.
use std::{
    pin::{Pin, pin},
    sync::Arc,
};

use async_compression::futures::write::ZstdDecoder;
use external_storage::ExternalStorage;
use futures::io::{AsyncWriteExt, Cursor};
use futures_io::{AsyncRead, AsyncWrite};
use kvproto::brpb;
use prometheus::core::{Atomic, AtomicU64};
use tikv_util::{
    codec::stream_event::{self, Iterator},
    stream::{JustRetry, RetryExt, retry_all_ext},
};
use tracing::Instrument;
use txn_types::Key;

use super::{statistic::LoadStatistic, util::Cooperate};
use crate::{
    cache::{PhysicalFileCache, PhysicalFileCacheRefGuard},
    compaction::Input,
    errors::Result,
};

/// The manager of fetching log files from remote for compacting.
#[derive(Clone)]
pub struct Source {
    inner: Arc<dyn ExternalStorage>,
    physical_file_cache: Option<Arc<PhysicalFileCache>>,
}

impl Source {
    pub fn new(
        inner: Arc<dyn ExternalStorage>,
        physical_file_cache: Option<Arc<PhysicalFileCache>>,
    ) -> Self {
        Self {
            inner,
            physical_file_cache,
        }
    }

    pub(crate) fn cache_input_refs<'a>(
        &self,
        inputs: &'a [Input],
    ) -> Option<PhysicalFileCacheRefGuard<'a>> {
        self.physical_file_cache
            .as_ref()
            .map(|cache| PhysicalFileCacheRefGuard::new(Arc::clone(cache), inputs))
    }
}

/// A record from log files.
#[derive(PartialEq, Eq, PartialOrd, Ord, Debug)]
pub struct Record {
    pub key: Vec<u8>,
    pub value: Vec<u8>,
}

impl Record {
    #[inline(always)]
    pub fn cmp_key(&self, other: &Self) -> std::cmp::Ordering {
        self.key.cmp(&other.key)
    }

    pub fn ts(&self) -> Result<u64> {
        let ts = Key::decode_ts_from(&self.key)?.into_inner();
        Ok(ts)
    }
}

impl Source {
    /// Load the content of an input.
    pub(crate) async fn load_remote(
        &self,
        input: Input,
        stat: &mut Option<&mut LoadStatistic>,
    ) -> Result<Vec<u8>> {
        let error_during_downloading = Arc::new(AtomicU64::new(0));
        let counter = error_during_downloading.clone();
        let ext = RetryExt::default()
            .with_fail_hook(move |_: &JustRetry<std::io::Error>| counter.inc_by(1));
        let fetch = || {
            let storage = self.inner.clone();
            let physical_file_cache = self.physical_file_cache.clone();
            let id = input.id.clone();
            let compression = input.compression;
            let file_real_size = input.file_real_size;
            async move {
                if let Some(cache) = physical_file_cache {
                    if let Some((content, physical_bytes_in)) = cache
                        .load_part(storage.clone(), &id.physical.name, id.offset, id.length)
                        .await?
                    {
                        let (content, _) =
                            load_compressed(compression, Cursor::new(content), file_real_size)
                                .await?;
                        return std::io::Result::Ok((content, physical_bytes_in));
                    }
                }

                // Only trace remote reads, so cache hits never format a file path.
                let span = tracing::info_span!(
                    "download_range",
                    name = %id.physical.name,
                    offset = id.offset,
                    length = id.length,
                );
                async {
                    let source = storage.read_part(&id.physical.name, id.offset, id.length);
                    load_compressed(compression, source, file_real_size).await
                }
                .instrument(span)
                .await
            }
        };
        let (content, size) = retry_all_ext(fetch, ext).await?;
        if let Some(stat) = stat.as_mut() {
            stat.physical_bytes_in += size;
            stat.error_during_downloading += error_during_downloading.get();
        }
        Ok(content)
    }

    pub(crate) async fn load(
        &self,
        input: Input,
        mut stat: Option<&mut LoadStatistic>,
        mut on_key_value: impl FnMut(&[u8], &[u8]),
    ) -> Result<()> {
        let content = self.load_remote(input, &mut stat).await?;

        let mut co = Cooperate::default();
        let mut iter = stream_event::EventIterator::new(&content);
        while let Some((k, v)) = iter.get_next()? {
            co.step().await;
            on_key_value(k, v);
            if let Some(stat) = stat.as_mut() {
                stat.keys_in += 1;
                stat.logical_key_bytes_in += iter.key().len() as u64;
                stat.logical_value_bytes_in += iter.value().len() as u64;
            }
        }
        if let Some(stat) = stat.as_mut() {
            stat.files_in += 1;
        }
        Ok(())
    }
}

async fn load_compressed(
    compression: brpb::CompressionType,
    source: impl AsyncRead + Unpin,
    file_real_size: u64,
) -> std::io::Result<(Vec<u8>, u64)> {
    let mut content = Vec::with_capacity(file_real_size as usize);
    let item = pin!(Cursor::new(&mut content));
    let mut decompress = decompress(compression, item)?;
    let n = futures::io::copy(source, &mut decompress).await?;
    decompress.close().await?;
    drop(decompress);
    Ok((content, n))
}

fn decompress(
    compression: brpb::CompressionType,
    input: Pin<&mut (impl AsyncWrite + Send)>,
) -> std::io::Result<impl AsyncWrite + Send + '_> {
    match compression {
        kvproto::brpb::CompressionType::Zstd => Ok(ZstdDecoder::new(input)),
        compress => Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            format!("the compression type ({:?}) isn't supported", compress),
        )),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use protobuf::Chars;

    use super::Source;
    use crate::{
        cache::{PhysicalFileCache, PhysicalFileCacheRefGuard, RegisterPhysicalFileResult},
        compaction::{Input, Subcompaction},
        statistic::LoadStatistic,
        storage::{LogFile, LogFileId, MetaFile},
        test_util::{KvGen, LogFileBuilder, TmpStorage, gen_adjacent_with_ts},
    };

    const NUM_FLUSH: usize = 2;
    const NUM_REGION: usize = 5;
    const NUM_KV: usize = 10;

    async fn construct_storage(st: &TmpStorage) -> Vec<MetaFile> {
        let gen_builder = |batch, num_kv, num_region| {
            (0..num_region).map(move |v| {
                let it = KvGen::new(
                    gen_adjacent_with_ts(1, v * num_kv, batch).take(num_kv),
                    move |_| format!("v@{batch}").into_bytes(),
                )
                .take(num_kv);

                let mut b = LogFileBuilder::new(|b| b.region_id = v as u64);
                for kv in it {
                    b.add_encoded(&kv.key, &kv.value)
                }
                b
            })
        };
        let mut mfs = vec![];
        for i in 0..NUM_FLUSH {
            let mf = st
                .build_flush(
                    &format!("{i}.l"),
                    &format!("{i}.m"),
                    gen_builder(i as u64, NUM_KV, NUM_REGION),
                )
                .await;
            mfs.push(mf);
        }
        mfs
    }

    fn as_input(l: &LogFile) -> Input {
        Subcompaction::singleton(l.clone()).inputs.pop().unwrap()
    }

    fn input_of_physical_file(name: &Chars) -> Input {
        Input {
            id: LogFileId {
                physical: Arc::new(crate::storage::PhysicalFileInfo {
                    name: name.clone(),
                    size: 10,
                }),
                offset: 0,
                length: 0,
            },
            file_real_size: 0,
            compression: kvproto::brpb::CompressionType::Zstd,
            crc64xor: 0,
            num_of_entries: 0,
        }
    }

    #[test]
    fn test_cached_input_refs_releases_remaining_refs_on_drop() {
        let cache = Arc::new(PhysicalFileCache::new(10));
        let name = Chars::from("physical.log");
        assert!(matches!(
            cache.register_physical_file(&name, 10, 2),
            RegisterPhysicalFileResult::Registered
        ));

        let input = input_of_physical_file(&name);
        let inputs = [input.clone(), input];
        let refs = PhysicalFileCacheRefGuard::new(Arc::clone(&cache), &inputs);
        assert!(matches!(
            cache.register_physical_file(&Chars::from("another.log"), 10, 1),
            RegisterPhysicalFileResult::Full(_)
        ));

        drop(refs);
        assert!(matches!(
            cache.register_physical_file(&Chars::from("another.log"), 10, 1),
            RegisterPhysicalFileResult::Registered
        ));
    }

    #[tokio::test]
    async fn test_loading() {
        let st = TmpStorage::create();
        let m = construct_storage(&st).await;

        let so = Source::new(st.storage().clone(), None);
        for epoch in 0..NUM_FLUSH {
            for seg in 0..NUM_REGION {
                let input = as_input(&m[epoch].physical_files[0].files[seg]);
                let mut i = 0;
                let mut stat = LoadStatistic::default();
                so.load(input, Some(&mut stat), |k, v| {
                    assert_eq!(
                        k,
                        crate::test_util::sow((1, (seg * NUM_KV + i) as i64, epoch as u64))
                    );
                    assert_eq!(v, format!("v@{epoch}").as_bytes());
                    i += 1;
                })
                .await
                .unwrap();
                assert_eq!(stat.files_in, 1);
                assert_eq!(stat.keys_in, 10);
                assert_eq!(stat.logical_key_bytes_in, 350);
                assert_eq!(stat.logical_value_bytes_in, 30);
                assert_eq!(stat.error_during_downloading, 0);
            }
        }
    }
}
