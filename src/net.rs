//! What the adapters that speak HTTP share.

use crate::domain::config::{Credentials, CredentialsSource, Target};
use crate::domain::failure::{Class, Network};
use crate::error::NativeError;
use crate::ports::{Clock as _, ProviderError, SystemClock, UploadStream};
use bytes::Bytes;
use futures_util::StreamExt;
use http_body::{Frame, SizeHint};
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use std::pin::Pin;
use std::sync::{Mutex, PoisonError};
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::time::Instant;

const VALUE: &AsciiSet = &NON_ALPHANUMERIC.remove(b'-').remove(b'_').remove(b'.').remove(b'~');
const PATH: &AsciiSet = &VALUE.remove(b'/');

/// A query value, or one segment of a path.
pub(crate) fn escape(text: &str) -> String {
    utf8_percent_encode(text, VALUE).to_string()
}

/// A path; its slashes stay.
pub(crate) fn escape_path(text: &str) -> String {
    utf8_percent_encode(text, PATH).to_string()
}

/// How long the answer of a callback is used that does not say when it ends.
const KEPT: Duration = Duration::from_secs(300);

/// The credentials of a target, with the last answer of a callback.
pub(crate) struct Keys {
    pub source: CredentialsSource,
    /// Held while the callback is asked, so that many requests ask it once.
    cached: tokio::sync::Mutex<Option<(Credentials, Instant)>>,
}

impl Keys {
    pub(crate) fn new(target: &Target) -> Result<Keys, NativeError> {
        let source = target.credentials.clone().ok_or("credentials are missing")?;
        Ok(Keys { source, cached: tokio::sync::Mutex::new(None) })
    }

    /// Credentials that are good for at least another minute, when the source has such.
    pub(crate) async fn current(&self) -> Result<Credentials, ProviderError> {
        if let CredentialsSource::Fixed(fixed) = &self.source {
            return Ok(fixed.clone());
        }
        let mut cached = self.cached.lock().await;
        let soon = SystemClock.now_ms() + 60_000;
        if let Some((keys, asked)) = cached.as_ref() {
            let is_good = match keys.expires_at_ms {
                Some(at) => at > soon,
                None => asked.elapsed() < KEPT,
            };
            if is_good {
                return Ok(keys.clone());
            }
        }
        let fresh = self.source.resolve().await.map_err(|error| ProviderError::new(Class::Auth).native(error))?;
        *cached = Some((fresh.clone(), Instant::now()));
        Ok(fresh)
    }
}

/// Whether the certificate was refused, and whether anything may have been sent.
pub(crate) fn network(error: Option<&(dyn std::error::Error + 'static)>) -> (Network, bool) {
    let mut sent = true;
    let mut next = error;
    while let Some(error) = next {
        if let Some(client) = error.downcast_ref::<hyper_util::client::legacy::Error>()
            && client.is_connect()
        {
            sent = false;
        }
        if let Some(rustls::Error::InvalidCertificate(_)) = error.downcast_ref() {
            return (Network::TlsVerify, false);
        }
        // `source()` of an I/O error skips the error it wraps, and they are nested here.
        let wrapped = error
            .downcast_ref::<std::io::Error>()
            .and_then(std::io::Error::get_ref)
            .map(|inner| inner as &(dyn std::error::Error + 'static));
        next = wrapped.or_else(|| error.source());
    }
    (Network::Broken, sent)
}

/// A stream of known length as an HTTP body.
pub(crate) struct Known {
    // Some clients ask for `Sync`; the mutex is never locked, only passed through.
    stream: Mutex<UploadStream>,
    left: u64,
}

impl Known {
    pub(crate) fn new(stream: UploadStream, size: u64) -> Self {
        Known { stream: Mutex::new(stream), left: size }
    }
}

impl http_body::Body for Known {
    type Data = Bytes;
    type Error = NativeError;

    fn poll_frame(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Result<Frame<Bytes>, NativeError>>> {
        let stream = self.stream.get_mut().unwrap_or_else(PoisonError::into_inner);
        let polled = stream.poll_next_unpin(cx);
        if let Poll::Ready(Some(Ok(chunk))) = &polled {
            self.left = self.left.saturating_sub(chunk.len() as u64);
        }
        polled.map(|chunk| chunk.map(|chunk| chunk.map(Frame::data)))
    }

    fn size_hint(&self) -> SizeHint {
        SizeHint::with_exact(self.left)
    }
}

/// Size of the whole object in a `Content-Range`.
pub(crate) fn total_of(range: &str) -> Option<u64> {
    range.rsplit_once('/')?.1.parse().ok()
}
