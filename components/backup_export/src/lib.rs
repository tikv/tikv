// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Offline access to a Classic BR full snapshot.

use std::time::Duration;

use futures::io::{AsyncRead, AsyncReadExt};
pub mod reader;

// S3 stream stall detection is disabled in the shared client. Match the
// SST reader's 32-second idle limit without timing out an active large read.
async fn read_chunk(
    input: &mut (impl AsyncRead + Unpin),
    buf: &mut [u8],
) -> std::io::Result<usize> {
    tokio::time::timeout(Duration::from_secs(32), input.read(buf))
        .await
        .map_err(|_| std::io::ErrorKind::TimedOut)?
}

async fn read_metadata(mut input: impl AsyncRead + Unpin) -> std::io::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    let mut buf = vec![0; 64 * 1024];
    loop {
        let n = read_chunk(&mut input, &mut buf).await?;
        if n == 0 {
            return Ok(bytes);
        }
        bytes.extend_from_slice(&buf[..n]);
    }
}
