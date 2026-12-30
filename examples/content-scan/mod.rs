//! A content policy that asks ClamAV before an upload becomes visible (clamd `INSTREAM` over TCP):
//! `config.content_policy(ClamAv::new("clamd.internal:3310"))`.
//!
//! Only the answer `stream: OK` publishes. A found signature rejects (`CONTENT_REJECTED`). Everything
//! else is an error, so the library publishes nothing (`CONTENT_CHECK_FAILED`). Keep clamd on a
//! private network, because its protocol has no authentication, and set its `StreamMaxLength` to your
//! largest upload.

use bucketweave::NativeError;
use bucketweave::ports::{BoxFuture, ContentCandidate, ContentPolicy};
use futures_util::StreamExt;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;

const CHUNK: usize = 1 << 16;
const MAX_REPLY: u64 = 4096;

/// A clamd.
#[derive(Clone, Debug)]
pub struct ClamAv {
    address: String,
    /// For each step on the connection.
    step: Duration,
}

impl ClamAv {
    /// `host:port`.
    pub fn new(address: impl Into<String>) -> Self {
        ClamAv { address: address.into(), step: Duration::from_secs(30) }
    }

    pub fn step_timeout(mut self, step: Duration) -> Self {
        self.step = step;
        self
    }

    async fn scan(&self, candidate: &ContentCandidate) -> Result<bool, NativeError> {
        let mut content = candidate.read().await?;
        let mut connection = timeout(self.step, TcpStream::connect(&self.address)).await??;
        timeout(self.step, connection.write_all(b"zINSTREAM\0")).await??;
        while let Some(chunk) = content.next().await {
            for part in chunk?.chunks(CHUNK) {
                timeout(self.step, async {
                    connection.write_u32(part.len() as u32).await?;
                    connection.write_all(part).await
                })
                .await??;
            }
        }
        timeout(self.step, connection.write_u32(0)).await??;
        // clamd closes after its one answer, so everything up to the end is read and compared.
        let mut reply = Vec::new();
        timeout(self.step, connection.take(MAX_REPLY).read_to_end(&mut reply)).await??;
        let verdict = reply.strip_prefix(b"stream: ").and_then(|rest| rest.strip_suffix(b"\0"));
        match verdict.filter(|verdict| !verdict.contains(&0)) {
            Some(b"OK") => Ok(true),
            Some(found) if found.ends_with(b" FOUND") => Ok(false),
            _ => Err("clamd gave no verdict".into()),
        }
    }
}

impl ContentPolicy for ClamAv {
    fn check<'a>(&'a self, candidate: &'a ContentCandidate) -> BoxFuture<'a, Result<bool, NativeError>> {
        Box::pin(self.scan(candidate))
    }
}
