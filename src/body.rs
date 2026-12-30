//! Bodies of uploads.

use crate::domain::json::hex;
use crate::error::NativeError;
use crate::ports::UploadStream;
use bytes::Bytes;
use futures_util::future::{BoxFuture, join_all};
use futures_util::stream::{self, Stream, StreamExt};
use md5::Md5;
use sha2::{Digest, Sha256};
use std::fmt;
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll, ready};
use std::time::Duration;
use tokio::sync::mpsc;

/// Large chunks are cut, so that progress is visible while they are sent.
const SLICE: usize = 256 * 1024;

type OpenFn = dyn Fn() -> BoxFuture<'static, Result<UploadStream, NativeError>> + Send + Sync;

/// The content of an upload.
///
/// Bytes and factories can be sent again when an attempt fails. A plain
/// stream can be read only once.
#[derive(Clone)]
pub struct Body {
    size: Option<u64>,
    source: Source,
}

#[derive(Clone)]
enum Source {
    Bytes(Bytes),
    Factory(Arc<OpenFn>),
    Once(Arc<Mutex<Option<UploadStream>>>),
}

impl Body {
    /// Content in memory.
    pub fn bytes(bytes: impl Into<Bytes>) -> Self {
        let bytes = bytes.into();
        Body { size: Some(bytes.len() as u64), source: Source::Bytes(bytes) }
    }

    /// A function that opens the content from its start, each time it is called.
    pub fn factory<F, Fut, S>(size: u64, open: F) -> Self
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<S, NativeError>> + Send + 'static,
        S: Stream<Item = Result<Bytes, NativeError>> + Send + 'static,
    {
        Body {
            size: Some(size),
            source: Source::Factory(Arc::new(move || {
                let opening = open();
                Box::pin(async move { Ok(opening.await?.boxed()) })
            })),
        }
    }

    /// A stream that can be read once. A size must be known: `None` fails with
    /// `LENGTH_REQUIRED`.
    pub fn stream<S>(size: impl Into<Option<u64>>, stream: S) -> Self
    where
        S: Stream<Item = Result<Bytes, NativeError>> + Send + 'static,
    {
        Body { size: size.into(), source: Source::Once(Arc::new(Mutex::new(Some(stream.boxed())))) }
    }

    pub(crate) fn size(&self) -> Option<u64> {
        self.size
    }

    /// Whether another attempt can send the same bytes.
    pub(crate) fn is_replayable(&self) -> bool {
        match &self.source {
            Source::Bytes(_) | Source::Factory(_) => true,
            // Not consumed as long as no attempt asked for the first chunk.
            Source::Once(stream) => lock(stream).is_some(),
        }
    }

    /// Whether it can be read only once, so that all targets have to be served from one reading.
    pub(crate) fn is_once(&self) -> bool {
        matches!(self.source, Source::Once(_))
    }

    /// Whether every reading gives the same bytes for sure.
    pub(crate) fn is_in_memory(&self) -> bool {
        matches!(self.source, Source::Bytes(_))
    }

    /// The content with a meter that checks and hashes it.
    pub(crate) fn metered(&self, size: u64, with_md5: bool) -> (UploadStream, Meter) {
        let meter = Meter(Arc::new(Mutex::new(Reading::default())));
        let metered = Metered {
            source: self.source.clone(),
            state: Opening::NotYet,
            left: size,
            held: None,
            sha256: Sha256::new(),
            md5: with_md5.then(Md5::new),
            meter: meter.clone(),
        };
        (metered.boxed(), meter)
    }
}

impl fmt::Debug for Body {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Body").field("size", &self.size).finish_non_exhaustive()
    }
}

impl From<Bytes> for Body {
    fn from(bytes: Bytes) -> Self {
        Body::bytes(bytes)
    }
}

impl From<Vec<u8>> for Body {
    fn from(bytes: Vec<u8>) -> Self {
        Body::bytes(bytes)
    }
}

impl From<String> for Body {
    fn from(text: String) -> Self {
        Body::bytes(text)
    }
}

impl From<&'static str> for Body {
    fn from(text: &'static str) -> Self {
        Body::bytes(text)
    }
}

impl From<&'static [u8]> for Body {
    fn from(bytes: &'static [u8]) -> Self {
        Body::bytes(bytes)
    }
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Why the content cannot be used.
#[derive(Debug)]
pub(crate) enum Fault {
    /// Shorter or longer than declared.
    Length,
    /// The source failed.
    Source(NativeError),
}

/// The fault of a body inside another one, which encodes it.
#[derive(Debug)]
pub(crate) struct WrongLength;

impl fmt::Display for WrongLength {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("the body is shorter or longer than declared")
    }
}

impl std::error::Error for WrongLength {}

/// Hashes of content that was read to its end.
#[derive(Clone, Debug)]
pub(crate) struct Digests {
    pub sha256: String,
    pub md5: Option<String>,
}

#[derive(Default)]
struct Reading {
    started: bool,
    progress: u64,
    /// The source was asked for more and has not answered.
    waits: bool,
    fault: Option<Fault>,
    digests: Option<Digests>,
}

/// What is known about a body while it is sent and afterwards.
#[derive(Clone)]
pub(crate) struct Meter(Arc<Mutex<Reading>>);

impl Meter {
    pub(crate) fn progress(&self) -> u64 {
        lock(&self.0).progress
    }

    pub(crate) fn started(&self) -> bool {
        lock(&self.0).started
    }

    /// Whether an attempt that got no further was held up by the source.
    pub(crate) fn waits(&self) -> bool {
        lock(&self.0).waits
    }

    pub(crate) fn has_fault(&self) -> bool {
        lock(&self.0).fault.is_some()
    }

    pub(crate) fn take_fault(&self) -> Option<Fault> {
        lock(&self.0).fault.take()
    }

    pub(crate) fn digests(&self) -> Option<Digests> {
        lock(&self.0).digests.clone()
    }
}

enum Opening {
    NotYet,
    Waiting(BoxFuture<'static, Result<UploadStream, NativeError>>),
    Open(UploadStream),
    Over,
}

/// Passes chunks on, and fails before the last byte when the length is wrong, so that a
/// provider never sees a complete body of the wrong size.
struct Metered {
    source: Source,
    state: Opening,
    left: u64,
    held: Option<Bytes>,
    sha256: Sha256,
    md5: Option<Md5>,
    meter: Meter,
}

impl Metered {
    fn fail(&mut self, fault: Fault) -> Poll<Option<Result<Bytes, NativeError>>> {
        self.state = Opening::Over;
        self.held = None;
        lock(&self.meter.0).fault = Some(fault);
        Poll::Ready(Some(Err("the body cannot be used".into())))
    }

    fn emit(&mut self, mut chunk: Bytes) -> Poll<Option<Result<Bytes, NativeError>>> {
        if chunk.len() > SLICE {
            self.held = Some(chunk.split_off(SLICE));
        }
        self.sha256.update(&chunk);
        if let Some(md5) = &mut self.md5 {
            md5.update(&chunk);
        }
        self.left -= chunk.len() as u64;
        let mut reading = lock(&self.meter.0);
        reading.progress += 1;
        if self.left == 0 {
            reading.digests = Some(Digests {
                sha256: hex(&self.sha256.finalize_reset()),
                md5: self.md5.take().map(|md5| hex(&md5.finalize())),
            });
        }
        drop(reading);
        Poll::Ready(Some(Ok(chunk)))
    }
}

impl Stream for Metered {
    type Item = Result<Bytes, NativeError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let polled = self.advance(cx);
        lock(&self.meter.0).waits = polled.is_pending();
        polled
    }
}

impl Metered {
    fn advance(&mut self, cx: &mut Context<'_>) -> Poll<Option<Result<Bytes, NativeError>>> {
        let this = self;
        loop {
            match &mut this.state {
                Opening::NotYet => {
                    lock(&this.meter.0).started = true;
                    this.state = match &this.source {
                        Source::Bytes(bytes) => Opening::Open(stream::iter([Ok(bytes.clone())]).boxed()),
                        Source::Factory(open) => Opening::Waiting(open()),
                        Source::Once(stream) => match { lock(stream).take() } {
                            Some(stream) => Opening::Open(stream),
                            None => Opening::Waiting(Box::pin(std::future::ready(Err(
                                "the stream was already read".into()
                            )))),
                        },
                    };
                }
                Opening::Waiting(opening) => match ready!(opening.as_mut().poll(cx)) {
                    Ok(stream) => this.state = Opening::Open(stream),
                    Err(error) => return this.fail(Fault::Source(error)),
                },
                Opening::Open(source) => {
                    // The chunk that completes the size waits until the source has ended.
                    if let Some(held) = &this.held
                        && ((held.len() as u64) < this.left || held.len() > SLICE)
                    {
                        let held = this.held.take().unwrap_or_default();
                        return this.emit(held);
                    }
                    match ready!(source.as_mut().poll_next(cx)) {
                        Some(Ok(chunk)) if chunk.is_empty() => {}
                        Some(Ok(chunk)) => {
                            if this.held.is_some() || chunk.len() as u64 > this.left {
                                return this.fail(Fault::Length);
                            }
                            this.held = Some(chunk);
                        }
                        Some(Err(error)) if error.is::<WrongLength>() => return this.fail(Fault::Length),
                        Some(Err(error)) => return this.fail(Fault::Source(error)),
                        None => {
                            let held = this.held.take().unwrap_or_default();
                            if held.len() as u64 != this.left {
                                return this.fail(Fault::Length);
                            }
                            this.state = Opening::Over;
                            return match this.emit(held) {
                                // Nothing to send for empty content.
                                Poll::Ready(Some(Ok(chunk))) if chunk.is_empty() => Poll::Ready(None),
                                other => other,
                            };
                        }
                    }
                }
                Opening::Over => return Poll::Ready(None),
            }
        }
    }
}

/// Serves several uploads from one reading. The future reads the source and has to be polled
/// together with them. It keeps at most two chunks per upload, so the slowest sets the pace; one
/// that takes nothing for `patience` is left behind, and its stream fails.
pub(crate) fn tee(
    mut source: UploadStream,
    count: usize,
    patience: Duration,
) -> (impl Future<Output = ()> + Send, Vec<UploadStream>) {
    let (mut senders, streams): (Vec<_>, Vec<_>) = (0..count)
        .map(|_| {
            let (sender, mut receiver) = mpsc::channel::<Option<Bytes>>(1);
            let mut over = false;
            let stream = stream::poll_fn(move |cx| {
                if over {
                    return Poll::Ready(None);
                }
                Poll::Ready(match ready!(receiver.poll_recv(cx)) {
                    Some(Some(chunk)) => Some(Ok(chunk)),
                    end => {
                        over = true;
                        // Without the mark of the end the body is not complete.
                        end.is_none().then(|| Err("the body cannot be used".into()))
                    }
                })
            });
            (sender, stream.boxed())
        })
        .unzip();
    let pump = async move {
        loop {
            let chunk = match source.next().await {
                Some(Ok(chunk)) => Some(chunk),
                Some(Err(_)) => return,
                None => None,
            };
            let sends = senders.into_iter().map(|sender| {
                let chunk = chunk.clone();
                async move { matches!(sender.send_timeout(chunk, patience).await, Ok(())).then_some(sender) }
            });
            senders = join_all(sends).await.into_iter().flatten().collect();
            if chunk.is_none() || senders.is_empty() {
                return;
            }
        }
    };
    (pump, streams)
}
