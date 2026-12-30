//! Reads, listing and signed downloads (SPEC section 10).

use super::admission::{check_header, check_key};
use super::generations::sort_copies;
use super::put::plain_etag;
use crate::catalog::{Replica, Route, Transfer, Version, records};
use crate::domain::cache::Name;
use crate::domain::config::Target;
use crate::domain::failure::Class;
use crate::domain::json::hex;
use crate::domain::limits::Op;
use crate::domain::listing::{Offer, Page, decode_cursor, encode_cursor, page_limit};
use crate::domain::range::ByteRange;
use crate::domain::state::text;
use crate::engine::{Access, Call, Engine, Missed, Sent, provider_error, unsupported};
use crate::error::{Code, Error, Result};
use crate::health::Traffic;
use crate::ports::{DownloadStream, ObjectHead, Opened, ProviderError, SignGet};
use bytes::{Buf, Bytes};
use futures_util::stream::{self, BoxStream, Stream, StreamExt};
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fmt;
use std::ops::Range;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};
use std::time::Duration;
use tokio::io::{AsyncRead, ReadBuf};

/// What the catalog knows about a live object.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct ObjectInfo {
    /// Logical key.
    pub key: String,
    /// Id of this content version.
    pub generation: String,
    /// Route revision.
    #[serde(serialize_with = "text")]
    pub revision: i64,
    /// Provider that has it.
    pub provider_id: String,
    /// Logical size.
    #[serde(serialize_with = "text")]
    pub size: u64,
    /// SHA-256 of the content, when known.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sha256: Option<String>,
    /// ETag of the provider.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub etag: Option<String>,
    /// Content type.
    pub content_type: String,
    /// User metadata.
    pub metadata: BTreeMap<String, String>,
    /// Tags.
    pub tags: BTreeMap<String, String>,
    /// First publication, ms since the epoch.
    pub created_at: i64,
    /// Last change, ms since the epoch.
    pub updated_at: i64,
}

impl ObjectInfo {
    pub(crate) fn new(holder: Version) -> Result<Self> {
        let map = |text: &str| serde_json::from_str(text).map_err(|_| Error::new(Code::CatalogUnavailable));
        Ok(ObjectInfo {
            metadata: map(&holder.metadata)?,
            tags: map(&holder.tags)?,
            key: holder.logical_key,
            generation: holder.generation,
            revision: holder.revision,
            provider_id: holder.provider_id,
            size: holder.size as u64,
            sha256: holder.sha256,
            etag: holder.etag,
            content_type: holder.content_type,
            created_at: holder.created_at,
            updated_at: holder.updated_at,
        })
    }
}

/// Conditions of a read.
#[derive(Clone, Debug, Default)]
pub struct GetOptions {
    /// Only these bytes.
    pub range: Option<ByteRange>,
    /// Fails with `CONFLICT` for another generation.
    pub if_generation: Option<String>,
    /// Fails with `CONFLICT` for another revision.
    pub if_revision: Option<i64>,
    /// Fails with `NOT_MODIFIED` for this generation.
    pub if_none_match_generation: Option<String>,
}

/// An opened object.
#[derive(Debug)]
#[non_exhaustive]
pub struct Object {
    /// Facts from the catalog.
    pub info: ObjectInfo,
    /// First and last byte that will be delivered. `None` for the whole object.
    pub range: Option<(u64, u64)>,
    /// The content.
    pub body: Download,
}

/// The content of an object, as a stream of chunks or an `AsyncRead`.
///
/// Length and SHA-256 are checked at the end of a full read: use the content only when the
/// stream ended without an error.
pub struct Download {
    size: u64,
    stream: BoxStream<'static, Result<Bytes>>,
    rest: Bytes,
}

impl Download {
    fn new(size: u64, stream: BoxStream<'static, Result<Bytes>>) -> Self {
        // Whoever asks again after the end gets the end again.
        Download { size, stream: stream.fuse().boxed(), rest: Bytes::new() }
    }

    /// Keeps what passes in the cache, once all of it did.
    fn kept(self, engine: Arc<Engine>, name: Name) -> Self {
        let size = self.size;
        let all = bytes::BytesMut::with_capacity(size as usize);
        let stream = stream::unfold((self, all, Some(name)), move |(mut content, mut all, mut name)| {
            let engine = engine.clone();
            async move {
                let chunk = content.next().await?;
                match &chunk {
                    Ok(chunk) => all.extend_from_slice(chunk),
                    Err(_) => name = None,
                }
                if all.len() as u64 == size
                    && let (Some(name), Some(cache)) = (name.take(), &engine.cache)
                {
                    cache.put(name, std::mem::take(&mut all).freeze());
                }
                Some((chunk, (content, all, name)))
            }
        });
        Download::new(size, stream.boxed())
    }

    /// Bytes that will be delivered.
    pub fn size(&self) -> u64 {
        self.size
    }

    /// Collects the content in memory.
    pub async fn bytes(mut self) -> Result<Bytes> {
        let mut all = Vec::with_capacity(usize::try_from(self.size).unwrap_or(0).min(1 << 20));
        while let Some(chunk) = self.next().await {
            all.extend_from_slice(&chunk?);
        }
        Ok(all.into())
    }
}

impl fmt::Debug for Download {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Download").field("size", &self.size).finish_non_exhaustive()
    }
}

impl Stream for Download {
    type Item = Result<Bytes>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if !self.rest.is_empty() {
            return Poll::Ready(Some(Ok(std::mem::take(&mut self.rest))));
        }
        self.stream.poll_next_unpin(cx)
    }
}

impl AsyncRead for Download {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        while self.rest.is_empty() {
            match ready!(self.stream.poll_next_unpin(cx)) {
                Some(Ok(chunk)) => self.rest = chunk,
                Some(Err(error)) => return Poll::Ready(Err(std::io::Error::other(error))),
                None => return Poll::Ready(Ok(())),
            }
        }
        let count = self.rest.len().min(buffer.remaining());
        buffer.put_slice(&self.rest[..count]);
        self.rest.advance(count);
        Poll::Ready(Ok(()))
    }
}

/// Options of a listing.
#[derive(Clone, Debug, Default)]
pub struct ListOptions {
    /// Only keys that begin with this.
    pub prefix: String,
    /// Folds keys that share a part up to this text.
    pub delimiter: String,
    /// Keys and prefixes per page, 1 to 1000. Default 100.
    pub limit: Option<u32>,
    /// Cursor of the page before.
    pub cursor: Option<String>,
}

/// One page of a listing.
#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct ListPage {
    /// Objects in the byte order of their keys.
    pub objects: Vec<ObjectInfo>,
    /// Common prefixes.
    pub prefixes: Vec<String>,
    /// Present when something follows.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
}

/// Options of a signed download.
#[derive(Clone, Debug, Default)]
pub struct PresignGetOptions {
    /// Validity. Default: the ticket time of the client, 300 s.
    pub expires_in: Option<Duration>,
    /// `Content-Disposition` of the answer.
    pub response_content_disposition: Option<String>,
    /// `Content-Type` of the answer.
    pub response_content_type: Option<String>,
}

/// A download that works without credentials until it expires. `Debug` hides the URL.
#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct SignedDownload {
    /// Where to get the bytes.
    pub url: String,
    /// Always `GET`.
    pub method: &'static str,
    /// Headers to send; none.
    pub headers: BTreeMap<String, String>,
    /// End of the URL, ms since the epoch.
    pub expires_at: i64,
    /// Generation it delivers. A later overwrite does not change it.
    pub generation: String,
}

impl fmt::Debug for SignedDownload {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SignedDownload")
            .field("url", &"(redacted)")
            .field("expires_at", &self.expires_at)
            .field("generation", &self.generation)
            .finish_non_exhaustive()
    }
}

/// Where an object is.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct Location {
    /// Provider id.
    pub provider_id: String,
    /// Generation.
    pub generation: String,
    /// Route revision.
    #[serde(serialize_with = "text")]
    pub revision: i64,
    /// `live` or `deleted`.
    pub state: &'static str,
}

/// A physical copy that a read can use.
#[derive(Clone)]
pub(crate) struct Copy {
    target: Arc<Target>,
    physical_key: String,
    pub version: Option<String>,
    pub etag: Option<String>,
}

/// Nothing to say when one of them is not known.
fn is_same_etag(recorded: Option<&str>, given: Option<&str>) -> bool {
    recorded.zip(given).is_none_or(|(recorded, given)| plain_etag(recorded) == plain_etag(given))
}

type Answer = Result<std::result::Result<Opened, Missed>>;

/// What is left to read of the stored bytes. A copy that fails is replaced by the next one.
struct Reading {
    engine: Arc<Engine>,
    call: Call,
    /// The one in use first.
    copies: Vec<Copy>,
    /// Key and generation, to mark a copy that is gone.
    known: Option<(String, String)>,
    first: u64,
    /// The byte after the last.
    last: u64,
    /// Next byte to deliver.
    at: u64,
    /// The bytes of a full read are hashed, to be compared with this.
    hash: Option<(Sha256, String)>,
    whole: bool,
    /// Size of the stored object. Every answer has to say the same.
    stored_size: u64,
    attempts: u32,
    hedge: Option<Duration>,
    body: Option<DownloadStream>,
    over: bool,
}

impl Engine {
    pub(crate) async fn live_route(&self, call: &Call, key: &str) -> Result<Route> {
        self.db
            .read_route(call.namespace(), key)
            .await?
            .filter(|route| route.live)
            .ok_or_else(|| Error::new(Code::NotFound))
    }

    /// The copy that a row describes, or `None` when its provider is not configured or disabled.
    fn copy_at(&self, call: &Call, id: &str, fp: &str, key: &str, version: Option<&String>) -> Option<Copy> {
        let target = call.snap().recorded(id, fp)?.clone();
        Some(Copy { target, physical_key: key.to_owned(), version: version.cloned(), etag: None })
    }

    /// The place of a copy, whatever its state is.
    pub(crate) fn place_of(&self, call: &Call, copy: &Replica) -> Option<Copy> {
        let version = copy.provider_version.as_ref();
        let place = self.copy_at(call, &copy.provider_id, &copy.target_fp, &copy.physical_key, version)?;
        Some(Copy { etag: copy.etag.clone(), ..place })
    }

    /// Asks once more before a copy counts as missing: the answer to a read alone is not enough.
    pub(crate) async fn is_gone(&self, call: &Call, copy: &Copy) -> bool {
        let mut sent = Sent::default();
        let head = self.head_key(call, &copy.target, &copy.physical_key, copy.version.as_deref(), &mut sent).await;
        // Counting is not worth failing the read for.
        let _ = self.record(&copy.target, &sent).await;
        matches!(head, Ok(None))
    }

    /// The copy with the ETag and version that the provider gives now, when they are others and the
    /// size is right: somebody has copied or restored the bytes with another tool.
    pub(crate) async fn renamed(&self, call: &Call, copy: &Copy, size: i64) -> Result<Option<Copy>> {
        let mut sent = Sent::default();
        let head = self.head_key(call, &copy.target, &copy.physical_key, None, &mut sent).await;
        self.record(&copy.target, &sent).await?;
        let head = head.map_err(|missed| missed.into_error(&copy.target))?;
        let found = head.filter(|head| head.size == size as u64 && head.etag.is_some());
        let found = found.map(|head| Copy { etag: head.etag, version: head.version, ..copy.clone() });
        Ok(found.filter(|found| (&found.etag, &found.version) != (&copy.etag, &copy.version)))
    }

    pub(crate) fn copies_at(&self, call: &Call, rows: &[Replica]) -> Vec<Copy> {
        let healthy = rows.iter().filter(|copy| copy.is_healthy());
        healthy.filter_map(|copy| self.place_of(call, copy)).collect()
    }

    /// The copies of a generation that can be read, in order. `counted` is what the route says;
    /// with one copy there is nothing to look up.
    pub(crate) async fn readable(&self, call: &Call, holder: &Version, counted: Option<i64>) -> Result<Vec<Copy>> {
        let lost = || Error::new(Code::RouteUnavailable).with_provider(&holder.provider_id);
        if counted != Some(1) && (counted.is_some() || self.features().await?.has("replicas")) {
            let mut rows = records::copies(&mut &self.db, &holder.namespace, &holder.generation).await?;
            sort_copies(&call.live, &holder.target_fp, &mut rows);
            let mut copies = self.copies_at(call, &rows);
            let now = self.now();
            copies.sort_by_key(|copy| self.health.is_open(&copy.target.fp, Traffic::Read, now));
            if !copies.is_empty() {
                return Ok(copies);
            }
            match rows.iter().find(|copy| copy.target_fp == holder.target_fp).map(|copy| copy.state.as_str()) {
                Some(records::QUARANTINED) => {
                    let error = Error::detail(Code::Integrity, "no healthy copy is left");
                    return Err(error.with_provider(&holder.provider_id).with_cause(Class::Integrity));
                }
                Some(records::MISSING) => return Err(lost().with_cause(Class::Missing)),
                _ => {}
            }
        }
        let version = holder.provider_version.as_ref();
        let only = self.copy_at(call, &holder.provider_id, &holder.target_fp, &holder.physical_key, version);
        Ok(vec![Copy { etag: holder.etag.clone(), ..only.ok_or_else(lost)? }])
    }

    pub(crate) async fn head_object(
        &self,
        access: &Option<Arc<Access>>,
        key: &str,
        verify: bool,
    ) -> Result<ObjectInfo> {
        let call = self.begin(access)?;
        check_key(key)?;
        self.authorize(&call, "read", Some(key)).await?;
        let route = self.live_route(&call, key).await?;
        if verify {
            let copies = self.readable(&call, &Version::of(&route), Some(route.copies)).await?;
            let copy = &copies[0];
            let target = &copy.target;
            let backend = call.live.backend(target)?;
            let inspector = backend.inspector.as_ref().ok_or_else(|| unsupported(target, "head"))?;
            let mut attempt = 0;
            let head = loop {
                self.record(target, &Sent::one(Op::Head)).await?;
                let head = inspector.head(&copy.physical_key, copy.version.as_deref());
                match self.request(&call, target, Op::Head, Traffic::Read, || 0, head).await {
                    Ok(head) => break head,
                    Err(missed) => {
                        attempt += 1;
                        self.read_again(&call, missed, attempt).await.map_err(|missed| missed.into_error(target))?;
                    }
                }
            };
            let missing = || Error::new(Code::RouteUnavailable).with_provider(&target.id).with_cause(Class::Missing);
            let head = head.ok_or_else(missing)?;
            let same = is_same_etag(copy.etag.as_deref(), head.etag.as_deref());
            if head.size != route.stored_size as u64 || !same {
                return Err(Error::new(Code::Integrity).with_provider(&target.id));
            }
        }
        ObjectInfo::new(Version::of(&route))
    }

    /// Waits when another read may help, and gives the failure back when not.
    pub(crate) async fn read_again(
        &self,
        call: &Call,
        missed: Missed,
        attempts: u32,
    ) -> std::result::Result<(), Missed> {
        let Missed::Failed(error) = &missed else {
            return Err(missed);
        };
        let temporary = matches!(error.class, Class::Connect | Class::Transient | Class::Throttled);
        if !temporary || attempts >= call.snap().retry.read_attempts {
            return Err(missed);
        }
        self.pause(call, attempts, error.retry_after_ms).await.map_err(|_| missed)
    }

    /// HEAD with the attempts of a read.
    pub(crate) async fn head_key(
        &self,
        call: &Call,
        target: &Target,
        key: &str,
        version: Option<&str>,
        sent: &mut Sent,
    ) -> std::result::Result<Option<ObjectHead>, Missed> {
        let blind = || Missed::Failed(ProviderError::new(Class::Invalid));
        let backend = call.live.backend(target).map_err(|_| blind())?;
        let inspector = backend.inspector.as_ref().ok_or_else(blind)?;
        let mut attempts = 0;
        loop {
            sent.add(Op::Head);
            attempts += 1;
            let head = inspector.head(key, version);
            match self.request(call, target, Op::Head, Traffic::Read, || 0, head).await {
                Ok(head) => return Ok(head),
                Err(missed) => self.read_again(call, missed, attempts).await?,
            }
        }
    }

    pub(crate) async fn get(
        self: &Arc<Self>,
        access: &Option<Arc<Access>>,
        key: &str,
        options: GetOptions,
    ) -> Result<Object> {
        let call = self.begin(access)?;
        check_key(key)?;
        self.authorize(&call, "read", Some(key)).await?;
        self.current_object(&call, key, &options).await
    }

    /// Opens what a key stands for now.
    pub(crate) async fn current_object(
        self: &Arc<Self>,
        call: &Call,
        key: &str,
        options: &GetOptions,
    ) -> Result<Object> {
        let range = options.range.map(ByteRange::check).transpose()?;
        let mut route = self.live_route(call, key).await?;
        loop {
            let other = |wanted: &Option<String>| wanted.as_ref().is_some_and(|id| *id != route.generation);
            if other(&options.if_generation) || options.if_revision.is_some_and(|r| r != route.revision) {
                return Err(Error::new(Code::Conflict));
            }
            if options.if_none_match_generation.as_ref() == Some(&route.generation) {
                return Err(Error::new(Code::NotModified));
            }
            let holder = Version::of(&route);
            let copies = route.copies;
            match self.object(call, holder, Some(copies), range).await {
                // An overwrite can delete the old copy between the two steps.
                Err(error) if error.cause() == Some(Class::Missing) => {
                    let newer = self.live_route(call, key).await?;
                    if newer.generation == route.generation {
                        return Err(error);
                    }
                    route = newer;
                }
                done => return done,
            }
        }
    }

    /// Opens a stored generation for the application.
    pub(crate) async fn object(
        self: &Arc<Self>,
        call: &Call,
        holder: Version,
        copies: Option<i64>,
        range: Option<ByteRange>,
    ) -> Result<Object> {
        let size = holder.size as u64;
        let range = range.map(|range| range.resolve(size)).transpose()?;
        let (first, end) = range.map_or((0, size), |(first, last)| (first, last + 1));
        let cache = self.cache.as_ref().filter(|cache| cache.takes(end - first));
        let name: Option<Name> =
            cache.map(|_| (holder.namespace.clone(), holder.generation.clone(), holder.transform.clone(), first, end));
        if let Some(found) = cache.zip(name.as_ref()).and_then(|(cache, name)| cache.get(name)) {
            let body = Download::new(end - first, stream::iter([Ok(found)]).boxed());
            return Ok(Object { info: ObjectInfo::new(holder)?, range, body });
        }
        let copies = self.readable(call, &holder, copies).await?;
        // A range of everything is a whole read: only that checks the hash.
        let wanted = range.filter(|_| end - first < size);
        let mut body = self.open(call, &holder, copies, wanted, true).await?;
        if let Some(name) = name {
            body = body.kept(self.clone(), name);
        }
        Ok(Object { info: ObjectInfo::new(holder)?, range, body })
    }

    /// Opens bytes that are not published yet.
    pub(crate) async fn open_candidate(self: &Arc<Self>, call: &Call, holder: &Version) -> Result<Download> {
        let copies = self.readable(call, holder, Some(1)).await?;
        self.open(call, holder, copies, None, false).await
    }

    /// Opens the content of a generation, or a part of it. `mark`: a copy that is gone is marked.
    pub(crate) async fn open(
        self: &Arc<Self>,
        call: &Call,
        holder: &Version,
        copies: Vec<Copy>,
        range: Option<(u64, u64)>,
        mark: bool,
    ) -> Result<Download> {
        let (first, end) = range.map_or((0, holder.size as u64), |(first, last)| (first, last + 1));
        if holder.transform.is_some() {
            return self.open_sealed(call, holder, copies, first..end, mark).await;
        }
        let mut reading = self.reading(call, holder, copies, first..end, mark);
        reading.hash = holder.sha256.clone().filter(|_| range.is_none()).map(|expected| (Sha256::new(), expected));
        reading.connect().await?;
        Ok(reading.into_download())
    }

    /// Opens the stored bytes of a generation as they are.
    pub(crate) async fn open_stored(
        self: &Arc<Self>,
        call: &Call,
        holder: &Version,
        copies: Vec<Copy>,
    ) -> Result<Download> {
        let mut reading = self.reading(call, holder, copies, 0..holder.stored_size as u64, true);
        reading.connect().await?;
        Ok(reading.into_download())
    }

    fn reading(
        self: &Arc<Self>,
        call: &Call,
        holder: &Version,
        copies: Vec<Copy>,
        span: Range<u64>,
        mark: bool,
    ) -> Reading {
        Reading {
            engine: self.clone(),
            call: call.clone(),
            copies,
            known: mark.then(|| (holder.logical_key.clone(), holder.generation.clone())),
            first: span.start,
            last: span.end,
            at: span.start,
            hash: None,
            stored_size: holder.stored_size as u64,
            whole: span == (0..holder.stored_size as u64),
            attempts: 0,
            hedge: call.snap().hedge_after,
            body: None,
            over: false,
        }
    }

    #[cfg(not(feature = "transforms"))]
    async fn open_sealed(
        self: &Arc<Self>,
        _: &Call,
        _: &Version,
        _: Vec<Copy>,
        _: Range<u64>,
        _: bool,
    ) -> Result<Download> {
        Err(Error::detail(Code::Unsupported, "feature transforms"))
    }

    /// Opens an encrypted object. The first record is read now, so that a wrong key or a missing
    /// object is known before the first byte.
    #[cfg(feature = "transforms")]
    async fn open_sealed(
        self: &Arc<Self>,
        call: &Call,
        holder: &Version,
        copies: Vec<Copy>,
        span: Range<u64>,
        mark: bool,
    ) -> Result<Download> {
        use crate::domain::transform::{Descriptor, Opener};
        let descriptor = Descriptor::parse(holder.transform.as_deref().unwrap_or_default())?;
        let key =
            super::sealing::unwrap_key(self.transforms.as_ref(), &descriptor, &holder.namespace, &holder.generation);
        let key = tokio::time::timeout_at(call.deadline, key).await.map_err(|_| Error::new(Code::Timeout))??;
        let mut opener = Opener::new(&key, &holder.generation, descriptor, Some(holder.size), holder.stored_size)?;
        let unsigned = |span: Range<i64>| span.start as u64..span.end as u64;
        let mut footer = self.reading(call, holder, copies, unsigned(opener.footer_span()), mark);
        footer.connect().await?;
        let mut data = Vec::new();
        while let Some(chunk) = footer.step().await {
            data.extend_from_slice(&chunk?);
        }
        opener.read_footer(&data)?;
        let content = span.start as i64..span.end as i64;
        let records = opener.records_for(&content);
        let mut raw = self.reading(call, holder, footer.copies, unsigned(opener.stored_span(&records)), mark);
        // Both requests are one read, with one budget.
        (raw.attempts, raw.hedge) = (footer.attempts - 1, None);
        raw.connect().await?;
        let whole = span == (0..holder.size as u64);
        let mut unsealing = Unsealing {
            raw,
            opener,
            records,
            content,
            buffer: bytes::BytesMut::new(),
            hash: holder.sha256.clone().filter(|_| whole).map(|expected| (Sha256::new(), expected)),
            delivered: 0,
        };
        let first = unsealing.next().await?;
        let rest = stream::try_unfold(unsealing, |mut unsealing| async move {
            Ok(unsealing.next().await?.map(|chunk| (chunk, unsealing)))
        });
        let stream = stream::iter(first.map(Ok)).chain(rest);
        let stream = stream.filter(|chunk| std::future::ready(!matches!(chunk, Ok(chunk) if chunk.is_empty())));
        Ok(Download::new(span.end - span.start, stream.boxed()))
    }

    pub(crate) async fn presign_get(
        &self,
        access: &Option<Arc<Access>>,
        key: &str,
        options: PresignGetOptions,
    ) -> Result<SignedDownload> {
        let call = self.begin(access)?;
        check_key(key)?;
        if let Some(value) = &options.response_content_disposition {
            check_header(value, "responseContentDisposition")?;
        }
        if let Some(value) = &options.response_content_type {
            check_header(value, "responseContentType")?;
        }
        let wanted = options.expires_in.unwrap_or(call.snap().ticket_ttl);
        if wanted.as_secs() == 0 {
            return Err(Error::argument("expiresIn"));
        }
        self.authorize(&call, "presign-read", Some(key)).await?;
        let route = self.live_route(&call, key).await?;
        if route.transform.is_some() {
            let hint = "the object is transformed; stream it with get";
            return Err(Error::detail(Code::Unsupported, hint));
        }
        let copies = self.readable(&call, &Version::of(&route), Some(route.copies)).await?;
        let able = copies.iter().find(|copy| copy.target.has("presignGet"));
        let copy = able.ok_or_else(|| unsupported(&copies[0].target, "presignGet"))?.clone();
        let target = &copy.target;
        let now = self.now();
        let seconds = self.validity(&call, target, wanted.as_secs(), now).await?;
        let backend = call.live.backend(target)?;
        let signer = backend.signer.as_ref().ok_or_else(|| unsupported(target, "presignGet"))?;
        let sign = signer.sign_get(SignGet {
            key: copy.physical_key,
            version: copy.version,
            now,
            expires_in: seconds,
            content_disposition: options.response_content_disposition,
            content_type: options.response_content_type,
        });
        let url = tokio::time::timeout_at(call.deadline, sign)
            .await
            .map_err(|_| Error::new(Code::Timeout))?
            .map_err(|error| provider_error(error, target))?;
        Ok(SignedDownload {
            url,
            method: "GET",
            headers: BTreeMap::new(),
            expires_at: now + i64::from(seconds) * 1000,
            generation: route.generation,
        })
    }

    pub(crate) async fn list(&self, access: &Option<Arc<Access>>, options: ListOptions) -> Result<ListPage> {
        let call = self.begin(access)?;
        let limit = page_limit(options.limit)?;
        let (prefix, delimiter) = (options.prefix.as_str(), options.delimiter.as_str());
        let plain = |text: &str| text.len() <= 1024 && !text.contains(['\0', char::MAX]);
        if !plain(prefix) {
            return Err(Error::argument("prefix"));
        }
        if !plain(delimiter) {
            return Err(Error::argument("delimiter"));
        }
        self.authorize_with(&call, "list", None, Some(prefix)).await?;
        let namespace = call.namespace();
        let after = options.cursor.map(|cursor| decode_cursor(&cursor, namespace, prefix, delimiter)).transpose()?;
        let mut page = Page::new(prefix, delimiter, limit, after);
        let mut objects = Vec::new();
        // Of a folder one row is enough, so with a delimiter the first pages are short. They grow
        // while no folder is found.
        let mut step = if delimiter.is_empty() { usize::MAX } else { 8 };
        'pages: loop {
            let batch = step.min(limit + 1 - objects.len());
            let routes = self.db.live_routes(namespace, prefix, page.after.as_deref(), batch).await?;
            let is_last = routes.len() < batch;
            let mut folded = false;
            for route in routes {
                match page.offer(&route.key) {
                    Offer::Take => objects.push(ObjectInfo::new(Version::of(&route))?),
                    Offer::Folded => folded = true,
                    Offer::Stop => break 'pages,
                }
            }
            if is_last {
                break;
            }
            step = if folded { 8 } else { step.saturating_mul(4) };
        }
        let cursor =
            page.after.as_deref().filter(|_| page.more).map(|after| encode_cursor(namespace, prefix, delimiter, after));
        Ok(ListPage { objects, prefixes: page.prefixes, cursor })
    }

    pub(crate) async fn locate(&self, access: &Option<Arc<Access>>, key: &str) -> Result<Location> {
        let call = self.begin(access)?;
        check_key(key)?;
        self.authorize(&call, "read", Some(key)).await?;
        let route = self.db.read_route(call.namespace(), key).await?;
        let route = route.ok_or_else(|| Error::new(Code::NotFound))?;
        Ok(Location {
            provider_id: route.provider_id,
            generation: route.generation,
            revision: route.revision,
            state: if route.live { "live" } else { "deleted" },
        })
    }
}

/// What describes the object of a transfer that is not published yet.
pub(crate) fn holder_of(row: &Transfer) -> Version {
    Version {
        namespace: row.namespace.clone(),
        logical_key: row.key.clone(),
        revision: row.base_revision,
        generation: row.generation.clone(),
        kind: "object".to_owned(),
        provider_id: row.provider_id.clone(),
        target_fp: row.target_fp.clone(),
        physical_key: row.physical_key.clone(),
        provider_version: row.provider_version.clone(),
        ownership: "managed".to_owned(),
        size: row.size,
        stored_size: row.stored_size,
        sha256: row.sha256.clone(),
        etag: row.etag.clone(),
        content_type: row.content_type.clone(),
        metadata: row.metadata.clone(),
        tags: row.tags.clone(),
        transform: row.transform.clone(),
        policy_revision: row.policy_revision.clone(),
        noncurrent_at: None,
        retention_mode: None,
        retain_until: None,
        legal_hold: 0,
        provider_enforced: 0,
        created_at: row.created_at,
        updated_at: row.updated_at,
    }
}

impl Reading {
    fn into_download(self) -> Download {
        let size = self.last - self.first;
        let stream = stream::unfold(self, |mut reading| async move {
            let item = reading.step().await?;
            Some((item, reading))
        });
        Download::new(size, stream.boxed())
    }

    /// Opens the rest of the object, with what is left of the attempts.
    async fn connect(&mut self) -> Result<()> {
        // An empty object is asked for too: its size and ETag are compared like any other.
        loop {
            let engine = self.engine.clone();
            let open = |copy: &Copy| engine.health.is_open(&copy.target.fp, Traffic::Read, engine.now());
            if open(&self.copies[0]) {
                match self.copies.iter().position(|copy| !open(copy)) {
                    Some(at) => self.copies.rotate_left(at),
                    None => {
                        return Err(Error::new(Code::ProviderUnavailable)
                            .with_provider(&self.copies[0].target.id)
                            .with_cause(Class::Transient));
                    }
                }
            }
            let (at, answer) = match self.hedge.take().filter(|_| self.copies.len() > 1) {
                Some(after) => Box::pin(self.race(after)).await?,
                None => {
                    self.attempts += 1;
                    let asked = self.ask(&self.copies[0]);
                    (0, asked.await?)
                }
            };
            self.copies.swap(0, at);
            let missed = match answer {
                Ok(opened) if self.is_expected(&opened) => {
                    self.body = Some(opened.body);
                    return Ok(());
                }
                Ok(_) => Missed::Failed(ProviderError::new(Class::Integrity)),
                Err(missed) => missed,
            };
            self.change_copy(missed).await?;
        }
    }

    /// Whether the answer is about the object that the catalog knows, and not one that was changed
    /// at the provider.
    fn is_expected(&self, opened: &Opened) -> bool {
        opened.size == self.last - self.at
            && opened.total.is_none_or(|total| total == self.stored_size)
            && is_same_etag(self.copies[0].etag.as_deref(), opened.etag.as_deref())
    }

    /// One request for the rest of the bytes, counted before it is sent. The future holds nothing
    /// of the reading, so two of them can run at once.
    fn ask(&self, copy: &Copy) -> impl Future<Output = Answer> + Send + use<> {
        let (engine, call, copy) = (self.engine.clone(), self.call.clone(), copy.clone());
        let partial = !self.whole || self.at > self.first;
        let range = partial.then(|| (self.at, self.last - 1));
        let egress = (self.last - self.at) as i64;
        async move {
            let target = &copy.target;
            let backend = call.live.backend(target)?;
            let reader = backend.reader.as_ref().ok_or_else(|| unsupported(target, "get"))?;
            engine.record(target, &Sent { egress, ..Sent::one(Op::Get) }).await?;
            let get = reader.get(&copy.physical_key, copy.version.as_deref(), range);
            Ok(engine.request(&call, target, Op::Get, Traffic::Read, || 0, get).await)
        }
    }

    /// Asks the first copy, and the second one too when there is no answer in time. The slower
    /// request is dropped.
    async fn race(&mut self, after: Duration) -> Result<(usize, std::result::Result<Opened, Missed>)> {
        self.attempts += 1;
        let mut first = std::pin::pin!(self.ask(&self.copies[0]));
        tokio::select! {
            biased;
            answer = &mut first => return Ok((0, answer?)),
            () = tokio::time::sleep(after) => {}
        }
        self.attempts += 1;
        let mut second = std::pin::pin!(self.ask(&self.copies[1]));
        Ok(tokio::select! {
            answer = &mut first => match answer? {
                Ok(opened) => (0, Ok(opened)),
                Err(_) => (1, second.await?),
            },
            answer = &mut second => match answer? {
                Ok(opened) => (1, Ok(opened)),
                Err(_) => (0, first.await?),
            },
        })
    }

    /// Gets ready to ask again, or gives the failure back. Another copy is asked at once, the
    /// same one after a delay.
    async fn change_copy(&mut self, missed: Missed) -> Result<()> {
        let failed = self.copies[0].clone();
        let class = match &missed {
            Missed::Deadline => return Err(missed.into_error(&failed.target)),
            Missed::Failed(error) => error.class,
        };
        let bucket_gone = matches!(&missed, Missed::Failed(error) if error.no_bucket);
        if class == Class::Missing
            && !bucket_gone
            && let Some((key, generation)) = &self.known
            && self.engine.has_seen("replicas")
            && self.engine.is_gone(&self.call, &failed).await
        {
            // The read goes on without it. If it cannot be marked, the next read finds out again.
            let mark = self.engine.flag_copy(
                &self.call,
                key,
                generation,
                &failed.target.fp,
                records::MISSING,
                Code::RouteUnavailable,
            );
            let _ = mark.await;
        }
        if self.copies.len() > 1 && self.attempts < self.call.snap().retry.read_attempts && !self.call.is_over() {
            let first = self.copies.remove(0);
            if matches!(class, Class::Connect | Class::Transient | Class::Throttled) {
                self.copies.push(first);
            }
            return Ok(());
        }
        let again = self.engine.read_again(&self.call, missed, self.attempts).await;
        again.map_err(|missed| missed.into_error(&failed.target))
    }

    /// The next chunk. A broken stream goes on with a range of the same generation.
    async fn step(&mut self) -> Option<Result<Bytes>> {
        if self.over {
            return None;
        }
        loop {
            let idle = self.call.snap().timeouts.attempt_idle;
            let body = self.body.as_mut()?;
            let broken = match tokio::time::timeout(idle, body.next()).await {
                Ok(Some(Ok(chunk))) if chunk.is_empty() => continue,
                Ok(Some(Ok(chunk))) => {
                    if chunk.len() as u64 > self.last - self.at {
                        return self.fail(Error::new(Code::Integrity));
                    }
                    self.at += chunk.len() as u64;
                    if let Some((hash, _)) = &mut self.hash {
                        hash.update(&chunk);
                    }
                    if self.at == self.last
                        && let Err(error) = self.check()
                    {
                        return self.fail(error);
                    }
                    return Some(Ok(chunk));
                }
                Ok(None) if self.at == self.last => {
                    self.over = true;
                    return self.check().err().map(Err);
                }
                Ok(None) | Err(_) => ProviderError::new(Class::Transient),
                Ok(Some(Err(error))) => error,
            };
            self.body = None;
            // The stream may be read slower than an operation may last; its attempts have
            // their own time.
            self.call.deadline = tokio::time::Instant::now() + self.call.snap().timeouts.operation;
            let resumed = if self.attempts >= self.call.snap().retry.read_attempts {
                Err(Error::new(Code::PartialRead))
            } else if self.copies.len() > 1 {
                self.copies.rotate_left(1);
                self.connect().await
            } else {
                match self.engine.pause(&self.call, self.attempts, broken.retry_after_ms).await {
                    Ok(()) => self.connect().await,
                    Err(error) => Err(error),
                }
            };
            if resumed.is_err() {
                let error = Error::new(Code::PartialRead)
                    .with_provider(&self.copies[0].target.id)
                    .with_cause(broken.class)
                    .with_bytes_delivered(self.at - self.first)
                    .with_native(broken.native);
                return self.fail(error);
            }
        }
    }

    /// Compares the hash once everything was read. The last chunk is held back when it differs.
    fn check(&mut self) -> Result<()> {
        compare(self.hash.take(), &self.copies[0].target)
    }

    fn fail(&mut self, error: Error) -> Option<Result<Bytes>> {
        self.over = true;
        self.body = None;
        Some(Err(error))
    }
}

fn compare(hash: Option<(Sha256, String)>, target: &Target) -> Result<()> {
    match hash.is_none_or(|(hash, expected)| hex(&hash.finalize()) == expected) {
        true => Ok(()),
        false => Err(Error::new(Code::Integrity).with_provider(&target.id).with_cause(Class::Integrity)),
    }
}

/// Opens the records of an encrypted object one after the other.
#[cfg(feature = "transforms")]
struct Unsealing {
    raw: Reading,
    opener: crate::domain::transform::Opener,
    records: Range<i64>,
    /// The bytes of the content that are wanted.
    content: Range<i64>,
    buffer: bytes::BytesMut,
    hash: Option<(Sha256, String)>,
    delivered: u64,
}

#[cfg(feature = "transforms")]
impl Unsealing {
    async fn next(&mut self) -> Result<Option<Bytes>> {
        let Some(index) = self.records.next() else { return Ok(None) };
        let span = self.opener.stored_span(&(index..index + 1));
        let length = (span.end - span.start) as usize;
        while self.buffer.len() < length {
            match self.raw.step().await {
                Some(Ok(chunk)) => self.buffer.extend_from_slice(&chunk),
                Some(Err(error)) if error.code() == Code::PartialRead => {
                    return Err(error.with_bytes_delivered(self.delivered));
                }
                Some(Err(error)) => return Err(error),
                None => return Err(Error::new(Code::Integrity)),
            }
        }
        let record = self.buffer.split_to(length).to_vec();
        let provider = |error: Error| error.with_provider(&self.raw.copies[0].target.id);
        let plain = Bytes::from(self.opener.open_record(index, record).map_err(provider)?);
        if let Some((hash, _)) = &mut self.hash {
            hash.update(&plain);
        }
        if self.records.is_empty() {
            compare(self.hash.take(), &self.raw.copies[0].target)?;
        }
        let offset = self.opener.offset(index);
        let first = (self.content.start - offset).max(0) as usize;
        let end = ((self.content.end - offset).max(0) as usize).min(plain.len());
        let part = plain.slice(first.min(end)..end);
        self.delivered += part.len() as u64;
        Ok(Some(part))
    }
}
