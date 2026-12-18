// Copyright 2019 TiKV Project Authors. Licensed under Apache-2.0.

//! External storage support.
//! Cloud provider backends can be found under components/cloud

#[macro_use]
extern crate slog_global;
#[allow(unused_extern_crates)]
extern crate tikv_alloc;

use std::{
    any::Any,
    future::Future,
    io::{self, Write},
    marker::Unpin,
    panic::Location,
    pin::Pin,
    sync::{Arc, Mutex},
    task::Poll,
    time::Duration,
};

use async_compression::futures::bufread::ZstdDecoder;
use async_trait::async_trait;
use encryption::{DecrypterReader, FileEncryptionInfo, Iv};
use file_system::{File, Sha256Reader};
use futures::io::BufReader;
use futures_io::AsyncRead;
use futures_util::{future::LocalBoxFuture, stream::LocalBoxStream};
use kvproto::brpb::CompressionType;
use openssl::hash::{Hasher, MessageDigest};
use tikv_util::{
    future::RescheduleChecker,
    stream::READ_BUF_SIZE,
    time::{Instant, Limiter},
};
use tokio::time::{Instant as TokioInstant, Sleep, sleep};
use tokio_util::compat::{FuturesAsyncReadCompatExt, TokioAsyncReadCompatExt};
use url::Url;

mod hdfs;
pub use cloud::blob::{BlobObject, IterableStorage};
pub use hdfs::{HdfsConfig, HdfsStorage};
pub mod local;
pub use local::LocalStorage;
pub mod locking;
mod noop;
pub use noop::NoopStorage;
mod metrics;
use metrics::EXT_STORAGE_CREATE_HISTOGRAM;
mod export;
pub use export::*;

pub fn record_storage_create(start: Instant, storage: &dyn ExternalStorage) {
    EXT_STORAGE_CREATE_HISTOGRAM
        .with_label_values(&[storage.name()])
        .observe(start.saturating_elapsed().as_secs_f64());
}

/// UnpinReader is a simple wrapper for AsyncRead + Unpin + Send.
/// This wrapper would remove the lifetime at the argument of the generated
/// async function in order to make rustc happy. (And reduce the length of
/// signature of write.) see https://github.com/rust-lang/rust/issues/63033
pub struct UnpinReader<'a>(pub Box<dyn AsyncRead + Unpin + Send + 'a>);

impl<'a, R: AsyncRead + Unpin + Send + 'a> From<R> for UnpinReader<'a> {
    fn from(r: R) -> Self {
        UnpinReader(Box::new(r))
    }
}

pub type ExternalData<'a> = Box<dyn AsyncRead + Unpin + Send + 'a>;

#[derive(Debug, Default)]
pub struct BackendConfig {
    pub s3_multi_part_size: usize,
    pub hdfs_config: HdfsConfig,
}

#[derive(Debug, Default)]
pub struct RestoreConfig {
    pub range: Option<(u64, u64)>,
    pub compression_type: Option<CompressionType>,
    pub expected_plaintext_file_checksum: Option<Vec<u8>>,
    pub file_crypter: Option<FileEncryptionInfo>,
    pub opt_encrypted_file_checksum: Option<Vec<u8>>,
}

/// a reader dispatcher for different compression type.
pub fn compression_reader_dispatcher(
    compression_type: Option<CompressionType>,
    inner: ExternalData<'_>,
) -> io::Result<ExternalData<'_>> {
    match compression_type {
        Some(c) => match c {
            // The log files generated from TiKV v6.2.0 use the default value (0).
            // So here regard Unkown(0) as uncompressed type.
            CompressionType::Unknown => Ok(inner),
            CompressionType::Zstd => Ok(Box::new(ZstdDecoder::new(BufReader::new(inner)))),
            _ => Err(io::Error::other(format!(
                "the compression type is unimplemented, compression type id {:?}",
                c
            ))),
        },
        None => Ok(inner),
    }
}

/// An abstraction of an external storage.
// TODO: these should all be returning a future (i.e. async fn).
#[async_trait]
pub trait ExternalStorage: 'static + Send + Sync + Any {
    fn name(&self) -> &'static str;

    fn url(&self) -> io::Result<Url>;

    /// Write all contents of the read to the given path.
    async fn write(
        &self,
        name: &str,
        reader: UnpinReader<'_>,
        content_length: u64,
    ) -> io::Result<()>;

    /// Read all contents of the given path.
    fn read(&self, name: &str) -> ExternalData<'_>;

    /// Read part of contents of the given path.
    fn read_part(&self, name: &str, off: u64, len: u64) -> ExternalData<'_>;

    /// Read from external storage and restore to the given path
    async fn restore(
        &self,
        storage_name: &str,
        restore_name: std::path::PathBuf,
        expected_length: u64,
        speed_limiter: &Limiter,
        restore_config: RestoreConfig,
    ) -> io::Result<()> {
        let RestoreConfig {
            range,
            compression_type,
            expected_plaintext_file_checksum: expected_sha256,
            file_crypter,
            opt_encrypted_file_checksum,
        } = restore_config;

        let (reader, opt_hasher) = {
            let inner = if let Some((off, len)) = range {
                self.read_part(storage_name, off, len)
            } else {
                self.read(storage_name)
            };

            // wrap with checksum reader if needed
            //
            let (checksum_reader, opt_hasher) =
                wrap_with_checksum_reader_if_needed(opt_encrypted_file_checksum.is_some(), inner)?;

            // wrap with decrypter if needed
            //
            let encrypted_reader = encrypt_wrap_reader(file_crypter, checksum_reader)?;

            (
                compression_reader_dispatcher(compression_type, encrypted_reader)?,
                opt_hasher,
            )
        };
        let output = File::create(restore_name)?;
        // the minimum speed of reading data, in bytes/second.
        // if reading speed is slower than this rate, we will stop with
        // a "TimedOut" error.
        // (at 8 KB/s for a 2 MB buffer, this means we timeout after 4m16s.)
        let min_read_speed: usize = 8192;
        read_external_storage_into_file(
            reader,
            output,
            speed_limiter,
            expected_length,
            expected_sha256,
            min_read_speed,
            opt_encrypted_file_checksum,
            opt_hasher,
        )
        .await
    }

    /// Walk the prefix of the blob storage.
    /// It returns the stream of items.
    fn iter_prefix(
        &self,
        prefix: &str,
    ) -> LocalBoxStream<'_, std::result::Result<BlobObject, io::Error>>;

    fn delete(&self, name: &str) -> LocalBoxFuture<'_, io::Result<()>>;
}

#[track_caller]
pub fn unimplemented() -> io::Error {
    io::Error::new(
        io::ErrorKind::Unsupported,
        format!(
            "this method isn't supported, check more details at {:?}",
            Location::caller()
        ),
    )
}

#[async_trait]
impl ExternalStorage for Arc<dyn ExternalStorage> {
    fn name(&self) -> &'static str {
        (**self).name()
    }

    fn url(&self) -> io::Result<Url> {
        (**self).url()
    }

    async fn write(
        &self,
        name: &str,
        reader: UnpinReader<'_>,
        content_length: u64,
    ) -> io::Result<()> {
        (**self).write(name, reader, content_length).await
    }

    fn read(&self, name: &str) -> ExternalData<'_> {
        (**self).read(name)
    }

    fn read_part(&self, name: &str, off: u64, len: u64) -> ExternalData<'_> {
        (**self).read_part(name, off, len)
    }

    async fn restore(
        &self,
        storage_name: &str,
        restore_name: std::path::PathBuf,
        expected_length: u64,
        speed_limiter: &Limiter,
        restore_config: RestoreConfig,
    ) -> io::Result<()> {
        self.as_ref()
            .restore(
                storage_name,
                restore_name,
                expected_length,
                speed_limiter,
                restore_config,
            )
            .await
    }

    fn iter_prefix(
        &self,
        prefix: &str,
    ) -> LocalBoxStream<'_, std::result::Result<BlobObject, io::Error>> {
        (**self).iter_prefix(prefix)
    }

    fn delete(&self, name: &str) -> LocalBoxFuture<'_, io::Result<()>> {
        (**self).delete(name)
    }
}

#[async_trait]
impl ExternalStorage for Box<dyn ExternalStorage> {
    fn name(&self) -> &'static str {
        self.as_ref().name()
    }

    fn url(&self) -> io::Result<Url> {
        self.as_ref().url()
    }

    async fn write(
        &self,
        name: &str,
        reader: UnpinReader<'_>,
        content_length: u64,
    ) -> io::Result<()> {
        self.as_ref().write(name, reader, content_length).await
    }

    fn read(&self, name: &str) -> ExternalData<'_> {
        self.as_ref().read(name)
    }

    fn read_part(&self, name: &str, off: u64, len: u64) -> ExternalData<'_> {
        self.as_ref().read_part(name, off, len)
    }

    async fn restore(
        &self,
        storage_name: &str,
        restore_name: std::path::PathBuf,
        expected_length: u64,
        speed_limiter: &Limiter,
        restore_config: RestoreConfig,
    ) -> io::Result<()> {
        self.as_ref()
            .restore(
                storage_name,
                restore_name,
                expected_length,
                speed_limiter,
                restore_config,
            )
            .await
    }

    fn iter_prefix(
        &self,
        prefix: &str,
    ) -> LocalBoxStream<'_, std::result::Result<BlobObject, io::Error>> {
        self.as_ref().iter_prefix(prefix)
    }

    fn delete(&self, name: &str) -> LocalBoxFuture<'_, io::Result<()>> {
        self.as_ref().delete(name)
    }
}

/// Wrap the reader with file_crypter.
/// Return the reader directly if file_crypter is None.
pub fn encrypt_wrap_reader(
    file_crypter: Option<FileEncryptionInfo>,
    reader: ExternalData<'_>,
) -> io::Result<ExternalData<'_>> {
    let input = match file_crypter {
        Some(x) => Box::new(DecrypterReader::new(
            reader,
            x.method,
            &x.key,
            Iv::from_slice(&x.iv)?,
        )?),
        None => reader,
    };

    Ok(input)
}

pub async fn read_external_storage_into_file<In, Out>(
    mut input: In,
    mut output: Out,
    speed_limiter: &Limiter,
    expected_length: u64,
    expected_plaintext_file_checksum: Option<Vec<u8>>,
    min_read_speed: usize,
    opt_expected_encrypted_file_checksum: Option<Vec<u8>>,
    opt_encrypted_file_hasher: Option<Arc<Mutex<Hasher>>>,
) -> io::Result<()>
where
    In: AsyncRead + Unpin,
    Out: Write,
{
    let dur = Duration::from_secs((READ_BUF_SIZE / min_read_speed) as u64);

    // do the I/O copy from external_storage to the local file.
    let mut buffer = vec![0u8; READ_BUF_SIZE];
    let mut read_timeout = Box::pin(sleep(dur));
    let mut file_length = 0;
    let mut hasher = build_hasher()?;

    let mut yield_checker =
        RescheduleChecker::new(tokio::task::yield_now, Duration::from_millis(10));
    loop {
        // separate the speed limiting from actual reading so it won't
        // affect the timeout calculation.
        let bytes_read =
            read_with_stall_timeout(&mut input, &mut buffer, read_timeout.as_mut(), dur).await?;
        if bytes_read == 0 {
            break;
        }
        speed_limiter.consume(bytes_read).await;
        // In-memory writers may have reserved only the declared length.
        if expected_length != 0 && bytes_read as u64 > expected_length - file_length {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("downloaded size exceeds expected length {expected_length}"),
            ));
        }
        output.write_all(&buffer[..bytes_read])?;
        if expected_plaintext_file_checksum.is_some() {
            update_hasher(&mut hasher, &buffer[..bytes_read])?;
        }
        file_length += bytes_read as u64;
        yield_checker.check().await;
    }

    if expected_length != 0 && expected_length != file_length {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "downloaded size {}, expected {}",
                file_length, expected_length
            ),
        ));
    }

    calc_and_compare_checksums(
        opt_expected_encrypted_file_checksum,
        opt_encrypted_file_hasher,
    )?;

    if let Some(expected_s) = expected_plaintext_file_checksum {
        let cal_sha256 = finish_hasher(hasher)?;
        if !expected_s.eq(&cal_sha256) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "plaintext file checksums do not match, expect: {:?}, calculate: {:?}",
                    expected_s, cal_sha256,
                ),
            ));
        }
    }

    Ok(())
}

pub const MIN_READ_SPEED: usize = 8192;

pub async fn read_external_storage_info_buff(
    reader: &mut (dyn AsyncRead + Unpin + Send),
    speed_limiter: &Limiter,
    expected_length: u64,
    opt_expected_checksum: Option<Vec<u8>>,
    min_read_speed: usize,
    opt_expected_encrypted_file_checksum: Option<Vec<u8>>,
    opt_encrypted_file_hasher: Option<Arc<Mutex<Hasher>>>,
) -> io::Result<Vec<u8>> {
    // the minimum speed of reading data, in bytes/second.
    // if reading speed is slower than this rate, we will stop with
    // a "TimedOut" error.
    // (at 8 KB/s for a 2 MB buffer, this means we timeout after 4m16s.)
    let read_speed = if min_read_speed > 0 {
        min_read_speed
    } else {
        MIN_READ_SPEED
    };
    let dur = Duration::from_secs((READ_BUF_SIZE / read_speed) as u64);
    let mut output = Vec::new();
    let mut buffer = vec![0u8; READ_BUF_SIZE];
    let mut read_timeout = Box::pin(sleep(dur));

    loop {
        // separate the speed limiting from actual reading so it won't
        // affect the timeout calculation.
        let bytes_read =
            read_with_stall_timeout(reader, &mut buffer, read_timeout.as_mut(), dur).await?;
        if bytes_read == 0 {
            break;
        }

        speed_limiter.consume(bytes_read).await;
        output.append(&mut buffer[..bytes_read].to_vec());
    }

    // check length of file
    if expected_length > 0 && output.len() != expected_length as usize {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "length not match, downloaded size {}, expected {}",
                output.len(),
                expected_length
            ),
        ));
    }

    // check encrypted file checksum
    //
    calc_and_compare_checksums(
        opt_expected_encrypted_file_checksum,
        opt_encrypted_file_hasher,
    )?;

    // check sha256 of file
    if let Some(expected_checksum) = opt_expected_checksum {
        let mut hasher = build_hasher()?;

        update_hasher(&mut hasher, &output)?;

        let cal_sha256 = finish_hasher(hasher)?;
        if !expected_checksum.eq(&cal_sha256) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "sha256 not match, expect: {:?}, calculate: {:?}",
                    expected_checksum, cal_sha256,
                ),
            ));
        }
    }

    Ok(output)
}

// Reuse one Sleep per restore to avoid allocating and dropping a timeout future
// for every 2 MB read chunk.
async fn read_with_stall_timeout<In>(
    input: &mut In,
    buffer: &mut [u8],
    mut read_timeout: Pin<&mut Sleep>,
    dur: Duration,
) -> io::Result<usize>
where
    In: AsyncRead + Unpin + ?Sized,
{
    read_timeout.as_mut().reset(TokioInstant::now() + dur);
    futures_util::future::poll_fn(|cx| {
        if let Poll::Ready(result) = Pin::new(&mut *input).poll_read(cx, buffer) {
            return Poll::Ready(result);
        }
        if Future::poll(read_timeout.as_mut(), cx).is_ready() {
            return Poll::Ready(Err(io::ErrorKind::TimedOut.into()));
        }
        Poll::Pending
    })
    .await
}

fn build_hasher() -> Result<Hasher, io::Error> {
    Hasher::new(MessageDigest::sha256())
        .map_err(|err| io::Error::other(format!("openssl hasher failed to init: {}", err)))
}

fn update_hasher(hasher: &mut Hasher, data: &[u8]) -> Result<(), io::Error> {
    hasher
        .update(data)
        .map_err(|err| io::Error::other(format!("openssl hasher update failed: {}", err)))
}

fn finish_hasher(mut hasher: Hasher) -> Result<Vec<u8>, io::Error> {
    hasher.finish().map_or_else(
        |err| {
            Err(io::Error::other(format!(
                "openssl hasher finish failed: {}",
                err
            )))
        },
        |bytes| Ok(bytes.to_vec()),
    )
}

fn calc_and_compare_checksums(
    opt_expected_encrypted_file_checksum: Option<Vec<u8>>,
    opt_encrypted_file_hasher: Option<Arc<Mutex<Hasher>>>,
) -> Result<(), io::Error> {
    if let Some(expected_encrypted_checksum) = opt_expected_encrypted_file_checksum {
        if let Some(hasher) = opt_encrypted_file_hasher {
            let calc_checksum = hasher.lock().unwrap().finish().map_or_else(
                |err| {
                    Err(io::Error::other(format!(
                        "openssl hasher finish failed: {}",
                        err
                    )))
                },
                |bytes| Ok(bytes.to_vec()),
            )?;

            if !expected_encrypted_checksum.eq(&calc_checksum) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "encrypted file checksums do not match, expected: {:?}, calculated: {:?}",
                        expected_encrypted_checksum, calc_checksum,
                    ),
                ));
            }
        }
    }
    Ok(())
}

pub fn wrap_with_checksum_reader_if_needed(
    contains_checksum: bool,
    encrypted_reader: ExternalData<'_>,
) -> Result<(ExternalData<'_>, Option<Arc<Mutex<Hasher>>>), io::Error> {
    if contains_checksum {
        let (checksum_reader, hasher) = Sha256Reader::new(encrypted_reader.compat())?;
        Ok((Box::new(checksum_reader.compat()), Some(hasher)))
    } else {
        Ok((encrypted_reader, None))
    }
}
