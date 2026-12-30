//! What the engine needs from the outside: storage backends, time, chance and policies.
//!
//! A backend implements the traits it can and registers with
//! [`Config::backend`](crate::Config::backend). A missing trait is a missing capability.

use crate::domain::config::Target;
use crate::domain::failure::{Answer, Class, classify, is_not_implemented};
use crate::error::NativeError;
use bytes::Bytes;
use futures_util::stream::BoxStream;
use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

pub use futures_util::future::BoxFuture;

/// Bytes on their way to a provider.
pub type UploadStream = BoxStream<'static, Result<Bytes, NativeError>>;
/// Bytes on their way from a provider.
pub type DownloadStream = BoxStream<'static, Result<Bytes, ProviderError>>;
/// Answer of a backend.
pub type Answered<'a, T> = BoxFuture<'a, Result<T, ProviderError>>;

/// A failed request, classified.
pub struct ProviderError {
    pub(crate) class: Class,
    pub(crate) unsupported: bool,
    /// Not the object is missing but the whole bucket.
    pub(crate) no_bucket: bool,
    pub(crate) retry_after_ms: Option<u64>,
    pub(crate) native: Option<NativeError>,
}

impl ProviderError {
    /// A failure of a known class.
    pub fn new(class: Class) -> Self {
        ProviderError { class, unsupported: false, no_bucket: false, retry_after_ms: None, native: None }
    }

    /// Classifies an answer by the rules of the contract.
    pub fn from_answer(answer: &Answer<'_>) -> Self {
        let mut error = ProviderError::new(classify(answer));
        error.no_bucket = matches!(answer.code, Some("NoSuchBucket" | "ContainerNotFound"));
        error.unsupported = error.class == Class::Invalid && is_not_implemented(answer);
        error
    }

    /// The wait the provider asked for.
    #[must_use]
    pub fn retry_after_ms(mut self, ms: Option<u64>) -> Self {
        self.retry_after_ms = ms;
        self
    }

    /// The original error. It is never printed.
    #[must_use]
    pub fn native(mut self, error: impl Into<NativeError>) -> Self {
        self.native = Some(error.into());
        self
    }

    /// The failure class.
    pub fn class(&self) -> Class {
        self.class
    }
}

impl fmt::Debug for ProviderError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ProviderError({})", self.class)
    }
}

/// An upload.
pub struct PutObject {
    /// Physical key.
    pub key: String,
    /// Exact length of the body.
    pub size: u64,
    /// Content type to store.
    pub content_type: String,
    /// The bytes. A backend must not collect them.
    pub body: UploadStream,
}

/// What a provider said about a stored object.
#[derive(Clone, Debug, Default)]
pub struct Stored {
    /// ETag as sent, with its quotes.
    pub etag: Option<String>,
    /// Version id of a versioned bucket.
    pub version: Option<String>,
}

/// Facts about a stored object.
#[derive(Clone, Debug, Default)]
pub struct ObjectHead {
    /// Length in bytes.
    pub size: u64,
    /// ETag as sent.
    pub etag: Option<String>,
    /// Version id.
    pub version: Option<String>,
    /// Content type.
    pub content_type: Option<String>,
    /// SHA-256 of the whole object, lowercase hex, when the provider keeps one.
    pub sha256: Option<String>,
}

/// An opened download.
pub struct Opened {
    /// Bytes this answer will deliver.
    pub size: u64,
    /// Bytes of the whole object, when the answer says so.
    pub total: Option<u64>,
    /// ETag as sent.
    pub etag: Option<String>,
    /// The bytes.
    pub body: DownloadStream,
}

/// A copy within one bucket.
#[derive(Clone, Debug)]
pub struct CopyObject {
    /// Physical key to read.
    pub from: String,
    /// Physical key to write.
    pub to: String,
    /// ETag the source must still have.
    pub if_match: String,
    /// Content type of the copy. Metadata of the source is not kept.
    pub content_type: String,
    /// Whether tags have to be removed.
    pub replace_tags: bool,
}

/// Outcome of a copy that the provider answered.
#[derive(Clone, Debug)]
pub enum Copied {
    /// It is there.
    Done(Stored),
    /// The source no longer has the ETag, or is gone.
    SourceChanged,
}

/// A download to sign.
#[derive(Clone, Debug)]
pub struct SignGet {
    /// Physical key.
    pub key: String,
    /// Version id.
    pub version: Option<String>,
    /// Time of signing, ms since the epoch.
    pub now: i64,
    /// Validity in seconds.
    pub expires_in: u32,
    /// `Content-Disposition` of the answer.
    pub content_disposition: Option<String>,
    /// `Content-Type` of the answer.
    pub content_type: Option<String>,
}

/// An upload to sign.
#[derive(Clone, Debug)]
pub struct SignPut {
    /// Physical key.
    pub key: String,
    /// Exact length, to be signed.
    pub size: u64,
    /// Headers to be signed as headers, not as query parameters.
    pub headers: BTreeMap<String, String>,
    /// Time of signing, ms since the epoch.
    pub now: i64,
    /// Validity in seconds.
    pub expires_in: u32,
}

/// An object of the bucket, whoever made it.
#[derive(Clone, Debug)]
pub struct Listed {
    /// Its key at the provider.
    pub key: String,
    /// Length in bytes.
    pub size: u64,
    /// ETag as [`Inspector::head`] gives it.
    pub etag: Option<String>,
}

/// Part of a listing.
#[derive(Clone, Debug, Default)]
pub struct ListedPage {
    /// In the byte order of the keys.
    pub items: Vec<Listed>,
    /// Whether something follows.
    pub more: bool,
}

/// Which web pages may use the bucket from a browser.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CorsRule {
    /// For example `https://app.example`.
    pub origins: Vec<String>,
    /// For example `PUT`.
    pub methods: Vec<String>,
    /// Request headers the page may send.
    pub headers: Vec<String>,
    /// How long a browser keeps the answer.
    pub max_age_seconds: u32,
}

/// What a provider says about a bucket.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BucketState {
    /// Whether it is there.
    pub exists: bool,
    /// Whether the provider keeps versions. `None` when it does not tell.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub versioning: Option<bool>,
    /// `None` when the provider does not tell.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cors: Option<Vec<CorsRule>>,
    /// Days after which the provider deletes abandoned direct uploads by itself.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub staging_expiry_days: Option<u32>,
}

/// Uploads whole objects.
pub trait Writer: Send + Sync {
    /// Stores the body under the key.
    fn put(&self, object: PutObject) -> Answered<'_, Stored>;
}

/// Downloads objects.
pub trait Reader: Send + Sync {
    /// Opens the object, or the bytes from first to last inclusive.
    fn get<'a>(&'a self, key: &'a str, version: Option<&'a str>, range: Option<(u64, u64)>) -> Answered<'a, Opened>;
}

/// Looks at objects.
pub trait Inspector: Send + Sync {
    /// Facts about the object, or `None` when it is not there.
    fn head<'a>(&'a self, key: &'a str, version: Option<&'a str>) -> Answered<'a, Option<ObjectHead>>;
}

/// Deletes objects.
pub trait Deleter: Send + Sync {
    /// Deletes the object. A missing one is not an error.
    fn delete<'a>(&'a self, key: &'a str, version: Option<&'a str>) -> Answered<'a, ()>;

    /// Version ids of exactly this key, delete markers included.
    fn versions<'a>(&'a self, key: &'a str) -> Answered<'a, Vec<String>>;
}

/// Copies within the bucket.
pub trait Copier: Send + Sync {
    /// Copies if the source still has the ETag.
    fn copy(&self, copy: CopyObject) -> Answered<'_, Copied>;
}

/// Lists what is in the bucket.
pub trait Lister: Send + Sync {
    /// At most `limit` objects with the prefix whose keys come after `after`, in byte order.
    fn list<'a>(&'a self, prefix: &'a str, after: &'a str, limit: u32) -> Answered<'a, ListedPage>;
}

fn not_implemented<'a>() -> Answered<'a, ()> {
    let answer = Answer { status: 501, bytes_sent: true, ..Answer::default() };
    Box::pin(std::future::ready(Err(ProviderError::from_answer(&answer))))
}

/// Changes the bucket itself.
pub trait Admin: Send + Sync {
    /// What it is like. A missing bucket is no error.
    fn inspect(&self) -> Answered<'_, BucketState>;
    /// Makes it.
    fn create(&self) -> Answered<'_, ()>;
    /// Deletes it, if it is empty.
    fn delete_empty(&self) -> Answered<'_, ()>;
    /// Replaces its CORS rules.
    fn set_cors<'a>(&'a self, _rules: &'a [CorsRule]) -> Answered<'a, ()> {
        not_implemented()
    }
    /// Makes the provider keep versions, or stop with that.
    fn set_versioning(&self, _enabled: bool) -> Answered<'_, ()> {
        not_implemented()
    }
    /// Lets the provider delete what lies below a prefix after some days.
    fn expire<'a>(&'a self, _prefix: &'a str, _days: u32) -> Answered<'a, ()> {
        not_implemented()
    }
}

/// Makes URLs that work without credentials.
pub trait Signer: Send + Sync {
    /// What the holder of a ticket has to send besides the usual headers.
    fn ticket_headers(&self, _size: u64) -> BTreeMap<String, String> {
        BTreeMap::new()
    }
    /// Milliseconds since the epoch at which the credentials end.
    fn credentials_end(&self) -> Answered<'_, Option<i64>>;
    /// Signs a download.
    fn sign_get(&self, get: SignGet) -> Answered<'_, String>;
    /// Signs an upload.
    fn sign_put(&self, put: SignPut) -> Answered<'_, String>;
}

/// One stored part of a multipart upload.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredPart {
    /// 1 to 10000.
    pub number: u32,
    /// Size in bytes.
    pub size: u64,
    /// ETag as sent.
    pub etag: String,
}

/// A part of a multipart upload.
pub struct PutPart {
    /// Physical key of the object.
    pub key: String,
    /// Id of the upload at the provider.
    pub upload_id: String,
    /// 1 to 10000.
    pub number: u32,
    /// Exact length of the body.
    pub size: u64,
    /// The bytes.
    pub body: UploadStream,
}

/// A part that is copied from an object in the same bucket.
#[derive(Clone, Debug)]
pub struct CopyPart {
    /// Physical key of the object that is made.
    pub key: String,
    /// Id of the upload at the provider.
    pub upload_id: String,
    /// 1 to 10000.
    pub number: u32,
    /// Physical key to read.
    pub from: String,
    /// First and last byte to read.
    pub range: (u64, u64),
    /// ETag the source must still have.
    pub if_match: String,
}

/// A part to sign.
#[derive(Clone, Debug)]
pub struct SignPart {
    /// Physical key of the object.
    pub key: String,
    /// Id of the upload at the provider.
    pub upload_id: String,
    /// 1 to 10000.
    pub number: u32,
    /// Exact length, to be signed.
    pub size: u64,
    /// Headers to be signed as headers, not as query parameters.
    pub headers: BTreeMap<String, String>,
    /// Time of signing, ms since the epoch.
    pub now: i64,
    /// Validity in seconds.
    pub expires_in: u32,
}

/// Uploads in parts.
pub trait Multipart: Send + Sync {
    /// Opens an upload and returns its id.
    fn begin<'a>(&'a self, key: &'a str, content_type: &'a str) -> Answered<'a, String>;
    /// Stores a part, or replaces the one with the same number. Returns its ETag.
    fn put_part(&self, part: PutPart) -> Answered<'_, String>;
    /// Makes a part from an object. `None` when the source changed.
    fn copy_part(&self, part: CopyPart) -> Answered<'_, Option<String>>;
    /// Signs the upload of a part.
    fn sign_part(&self, part: SignPart) -> Answered<'_, String>;
    /// All parts in the order of their numbers, or `None` when there is no such upload.
    fn parts<'a>(&'a self, key: &'a str, upload_id: &'a str) -> Answered<'a, Option<Vec<StoredPart>>>;
    /// Makes the object from numbers and ETags. An error inside a good answer is an error.
    fn complete<'a>(&'a self, key: &'a str, upload_id: &'a str, parts: &'a [(u32, String)]) -> Answered<'a, Stored>;
    /// Gives an upload up. A missing one is not an error.
    fn abort<'a>(&'a self, key: &'a str, upload_id: &'a str) -> Answered<'a, ()>;
    /// Ids of the open uploads for exactly this key.
    fn uploads<'a>(&'a self, key: &'a str) -> Answered<'a, Vec<String>>;
}

/// Lets the provider itself keep an object.
pub trait Locker: Send + Sync {
    /// Keeps the version until this time, ms since the epoch. `compliance` cannot be undone.
    fn lock_until<'a>(
        &'a self,
        key: &'a str,
        version: Option<&'a str>,
        compliance: bool,
        until: i64,
    ) -> Answered<'a, ()>;
}

/// The parts of a storage backend. Leave out what it cannot do.
#[derive(Clone, Default)]
pub struct Backend {
    /// Uploads.
    pub writer: Option<Arc<dyn Writer>>,
    /// Downloads.
    pub reader: Option<Arc<dyn Reader>>,
    /// Facts.
    pub inspector: Option<Arc<dyn Inspector>>,
    /// Deletions.
    pub deleter: Option<Arc<dyn Deleter>>,
    /// Copies.
    pub copier: Option<Arc<dyn Copier>>,
    /// Signed URLs.
    pub signer: Option<Arc<dyn Signer>>,
    /// Listings.
    pub lister: Option<Arc<dyn Lister>>,
    /// Changes to the bucket.
    pub admin: Option<Arc<dyn Admin>>,
    /// Uploads in parts.
    pub multipart: Option<Arc<dyn Multipart>>,
    /// Retention at the provider.
    pub locker: Option<Arc<dyn Locker>>,
}

/// Makes the backend of a target, when it is first used.
pub type BackendFactory = Arc<dyn Fn(&Target, Duration) -> Result<Backend, NativeError> + Send + Sync>;

/// A data key that a key provider has encrypted.
#[cfg(feature = "transforms")]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WrappedKey {
    /// Id of the key it was encrypted with.
    pub kid: String,
    /// The encrypted key.
    pub wdek: Vec<u8>,
}

/// Encrypts data keys, for example with a key service. `aad` binds a key to one object.
#[cfg(feature = "transforms")]
pub trait KeyProvider: Send + Sync {
    /// Encrypts a data key with the current key.
    fn wrap<'a>(&'a self, dek: &'a [u8; 32], aad: &'a [u8]) -> BoxFuture<'a, Result<WrappedKey, NativeError>>;
    /// Decrypts a data key. An unknown `kid` is an error.
    fn unwrap<'a>(&'a self, key: &'a WrappedKey, aad: &'a [u8]) -> BoxFuture<'a, Result<[u8; 32], NativeError>>;
}

/// Keys that the application holds itself, 32 bytes each.
#[cfg(feature = "transforms")]
#[derive(Clone)]
pub struct LocalKeys {
    keys: BTreeMap<String, [u8; 32]>,
    current: String,
}

#[cfg(feature = "transforms")]
impl LocalKeys {
    /// New objects use this key.
    pub fn new(kid: impl Into<String>, key: [u8; 32]) -> Self {
        let current = kid.into();
        LocalKeys { keys: [(current.clone(), key)].into(), current }
    }

    /// An older key, for as long as an object needs it.
    #[must_use]
    pub fn with_old(mut self, kid: impl Into<String>, key: [u8; 32]) -> Self {
        self.keys.entry(kid.into()).or_insert(key);
        self
    }
}

#[cfg(feature = "transforms")]
impl fmt::Debug for LocalKeys {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LocalKeys").field("current", &self.current).finish_non_exhaustive()
    }
}

#[cfg(feature = "transforms")]
impl KeyProvider for LocalKeys {
    fn wrap<'a>(&'a self, dek: &'a [u8; 32], aad: &'a [u8]) -> BoxFuture<'a, Result<WrappedKey, NativeError>> {
        Box::pin(async move {
            let mut nonce = [0; 12];
            getrandom::fill(&mut nonce)?;
            let wdek = crate::domain::transform::wrap(&self.keys[&self.current], nonce, dek, aad);
            Ok(WrappedKey { kid: self.current.clone(), wdek })
        })
    }

    fn unwrap<'a>(&'a self, key: &'a WrappedKey, aad: &'a [u8]) -> BoxFuture<'a, Result<[u8; 32], NativeError>> {
        Box::pin(async move {
            let kek = self.keys.get(&key.kid).ok_or("the key is unknown")?;
            Ok(crate::domain::transform::unwrap(kek, &key.wdek, aad).ok_or("the data key does not authenticate")?)
        })
    }
}

/// The time.
pub trait Clock: Send + Sync {
    /// Milliseconds since the Unix epoch, UTC.
    fn now_ms(&self) -> i64;
    /// Waits before a retry.
    fn sleep(&self, time: Duration) -> BoxFuture<'static, ()>;
}

/// The clock of the operating system.
#[derive(Clone, Copy, Debug, Default)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now_ms(&self) -> i64 {
        SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |time| time.as_millis() as i64)
    }

    fn sleep(&self, time: Duration) -> BoxFuture<'static, ()> {
        Box::pin(tokio::time::sleep(time))
    }
}

/// Chance, for the jitter of retry delays. Ids always come from the operating system.
pub trait Random: Send + Sync {
    /// A number from 0 (inclusive) to 1 (exclusive).
    fn unit(&self) -> f64;
}

/// Random numbers of the operating system.
#[derive(Clone, Copy, Debug, Default)]
pub struct SystemRandom;

impl Random for SystemRandom {
    fn unit(&self) -> f64 {
        // 53 bits fill the fraction of an f64 and never round up to 1.
        let bits = getrandom::u64().unwrap_or(0) >> 11;
        bits as f64 / (1_u64 << 53) as f64
    }
}

/// What someone wants to do.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct AccessRequest {
    /// Who. Set with [`Client::for_principal`](crate::Client::for_principal).
    pub principal: String,
    /// For example `read`, `write`, `delete` or `presign-write`.
    pub action: &'static str,
    /// Namespace of the client.
    pub namespace: String,
    /// Logical key, when there is one.
    pub key: Option<String>,
    /// The new key of a copy, when `key` is the old one.
    pub target_key: Option<String>,
    /// Prefix of a listing.
    pub prefix: Option<String>,
    /// Generation, when one was named.
    pub generation: Option<String>,
    /// What the application said about the principal.
    pub attributes: BTreeMap<String, String>,
}

/// Decides who may do what. A panic denies.
pub trait Authorizer: Send + Sync {
    /// `true` allows.
    fn allow<'a>(&'a self, request: &'a AccessRequest) -> BoxFuture<'a, bool>;
}

impl<F> Authorizer for F
where
    F: Fn(&AccessRequest) -> bool + Send + Sync,
{
    fn allow<'a>(&'a self, request: &'a AccessRequest) -> BoxFuture<'a, bool> {
        Box::pin(async move { self(request) })
    }
}

/// An uploaded object that is not published yet. Its bytes cannot change any more.
#[non_exhaustive]
pub struct ContentCandidate {
    /// Logical key.
    pub key: String,
    /// Logical size.
    pub size: u64,
    /// Declared content type.
    pub content_type: String,
    /// SHA-256 of the content, when known.
    pub sha256: Option<String>,
    /// User metadata.
    pub metadata: BTreeMap<String, String>,
    /// Tags.
    pub tags: BTreeMap<String, String>,
    pub(crate) open: Box<dyn Fn() -> BoxFuture<'static, crate::Result<crate::Download>> + Send + Sync>,
}

impl ContentCandidate {
    /// Reads the content.
    pub async fn read(&self) -> crate::Result<crate::Download> {
        (self.open)().await
    }
}

impl fmt::Debug for ContentCandidate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ContentCandidate")
            .field("size", &self.size)
            .field("content_type", &self.content_type)
            .finish_non_exhaustive()
    }
}

/// Looks at every object before it is published.
pub trait ContentPolicy: Send + Sync {
    /// `Ok(false)` rejects the object. An error or a panic does not publish it either.
    fn check<'a>(&'a self, candidate: &'a ContentCandidate) -> BoxFuture<'a, Result<bool, NativeError>>;
}
