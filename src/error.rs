//! The one error type of the library.

use crate::contract::{ERRORS, ErrorEntry};
use crate::domain::failure::Class;
use serde::ser::{Serialize, SerializeMap, Serializer};
use std::collections::BTreeMap;
use std::fmt;

/// The source error of an SDK or a database driver.
pub type NativeError = Box<dyn std::error::Error + Send + Sync + 'static>;

/// Result with [`Error`].
pub type Result<T> = std::result::Result<T, Error>;

macro_rules! codes {
    ($($variant:ident = $text:literal),* $(,)?) => {
        /// Stable error code. The same strings are used by every BucketWeave engine.
        #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
        #[non_exhaustive]
        #[allow(missing_docs)]
        pub enum Code { $($variant),* }

        impl Code {
            #[cfg(test)]
            pub(crate) const ALL: &[Code] = &[$(Code::$variant),*];

            /// The code as text, for example `NOT_FOUND`.
            pub fn as_str(self) -> &'static str {
                match self { $(Code::$variant => $text),* }
            }

            pub(crate) fn parse(text: &str) -> Option<Code> {
                match text { $($text => Some(Code::$variant),)* _ => None }
            }
        }
    };
}

codes! {
    AccessDenied = "ACCESS_DENIED",
    CatalogUnavailable = "CATALOG_UNAVAILABLE",
    Closed = "CLOSED",
    ConfigConflict = "CONFIG_CONFLICT",
    Conflict = "CONFLICT",
    ContentCheckFailed = "CONTENT_CHECK_FAILED",
    ContentRejected = "CONTENT_REJECTED",
    Expired = "EXPIRED",
    IdempotencyMismatch = "IDEMPOTENCY_MISMATCH",
    Integrity = "INTEGRITY",
    InvalidArgument = "INVALID_ARGUMENT",
    InvalidConfig = "INVALID_CONFIG",
    InvalidCursor = "INVALID_CURSOR",
    InvalidRange = "INVALID_RANGE",
    InProgress = "IN_PROGRESS",
    KeyUnavailable = "KEY_UNAVAILABLE",
    LengthRequired = "LENGTH_REQUIRED",
    NotFound = "NOT_FOUND",
    NotModified = "NOT_MODIFIED",
    NotUploaded = "NOT_UPLOADED",
    NoEligibleProvider = "NO_ELIGIBLE_PROVIDER",
    PartialRead = "PARTIAL_READ",
    PolicyConflict = "POLICY_CONFLICT",
    ProviderAuth = "PROVIDER_AUTH",
    ProviderQuota = "PROVIDER_QUOTA",
    ProviderRejected = "PROVIDER_REJECTED",
    ProviderUnavailable = "PROVIDER_UNAVAILABLE",
    ReplayRequired = "REPLAY_REQUIRED",
    Retention = "RETENTION",
    RouteUnavailable = "ROUTE_UNAVAILABLE",
    Schema = "SCHEMA",
    Throttled = "THROTTLED",
    Timeout = "TIMEOUT",
    Uncertain = "UNCERTAIN",
    Unsupported = "UNSUPPORTED",
}

impl Code {
    fn entry(self) -> &'static ErrorEntry {
        ERRORS.errors.iter().find(|entry| entry.code == self.as_str()).expect("errors.json lists every code")
    }

    /// The fixed message of the code.
    pub fn message(self) -> &'static str {
        &self.entry().message
    }

    /// Whether the same call may succeed later.
    pub fn retryable(self) -> bool {
        self.entry().retryable
    }

    /// Whether the outcome is unknown.
    pub fn uncertain(self) -> bool {
        self.entry().uncertain
    }
}

impl fmt::Display for Code {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// What went wrong, with a stable [`Code`].
///
/// `Display`, `Debug` and `Serialize` show only the code, a fixed message and
/// safe context. The error of the SDK or driver can hold signed URLs and
/// headers, so it is reachable only through [`Error::native`].
pub struct Error(Box<Inner>);

struct Inner {
    code: Code,
    detail: Option<String>,
    retry_after_ms: Option<u64>,
    operation_id: Option<String>,
    provider_id: Option<String>,
    reasons: BTreeMap<String, String>,
    bytes_delivered: Option<u64>,
    cause: Option<Class>,
    native: Option<NativeError>,
    no_bucket: bool,
}

impl Error {
    pub(crate) fn new(code: Code) -> Self {
        Error(Box::new(Inner {
            code,
            detail: None,
            retry_after_ms: None,
            operation_id: None,
            provider_id: None,
            reasons: BTreeMap::new(),
            bytes_delivered: None,
            cause: None,
            no_bucket: false,
            native: None,
        }))
    }

    /// `detail` is a field path, an argument, a capability or a hint. Never a value.
    pub(crate) fn detail(code: Code, detail: impl Into<String>) -> Self {
        let mut error = Error::new(code);
        error.0.detail = Some(detail.into());
        error
    }

    pub(crate) fn config(path: impl Into<String>) -> Self {
        Error::detail(Code::InvalidConfig, path)
    }

    pub(crate) fn argument(name: &str) -> Self {
        Error::detail(Code::InvalidArgument, name)
    }

    /// The same failure when nobody knows what it did.
    pub(crate) fn into_uncertain(mut self) -> Self {
        self.0.code = Code::Uncertain;
        self.0.detail = None;
        self.0.retry_after_ms = None;
        self
    }

    /// The error of this library that ended a body, when that is what the caller has to know.
    pub(crate) fn into_source(mut self) -> Self {
        match self.0.native.take().map(|native| native.downcast::<Error>()) {
            Some(Ok(source)) => {
                let operation = self.0.operation_id.take();
                let mut source = *source;
                source.0.operation_id = operation;
                source
            }
            Some(Err(native)) => self.with_native(Some(native)),
            None => self,
        }
    }

    pub(crate) fn with_operation(mut self, id: &str) -> Self {
        self.0.operation_id = Some(id.to_owned());
        self
    }

    pub(crate) fn with_provider(mut self, id: &str) -> Self {
        self.0.provider_id = Some(id.to_owned());
        self
    }

    pub(crate) fn with_cause(mut self, cause: Class) -> Self {
        self.0.cause = Some(cause);
        self
    }

    pub(crate) fn with_no_bucket(mut self, no_bucket: bool) -> Self {
        self.0.no_bucket = no_bucket;
        self
    }

    /// Whether the whole bucket is missing, which says nothing about one object.
    pub(crate) fn is_without_bucket(&self) -> bool {
        self.0.no_bucket
    }

    pub(crate) fn with_native(mut self, native: Option<NativeError>) -> Self {
        self.0.native = native;
        self
    }

    pub(crate) fn with_reasons(mut self, reasons: BTreeMap<String, String>) -> Self {
        self.0.reasons = reasons;
        self
    }

    pub(crate) fn with_retry_after(mut self, ms: Option<u64>) -> Self {
        self.0.retry_after_ms = ms;
        self
    }

    pub(crate) fn with_bytes_delivered(mut self, bytes: u64) -> Self {
        self.0.bytes_delivered = Some(bytes);
        self
    }

    /// The stable code.
    pub fn code(&self) -> Code {
        self.0.code
    }

    /// Whether the same call may succeed later.
    pub fn retryable(&self) -> bool {
        self.0.code.retryable()
    }

    /// Whether the outcome is unknown. Look it up with the operation id.
    pub fn uncertain(&self) -> bool {
        self.0.code.uncertain()
    }

    /// Field path, argument name, capability or hint. Never a value.
    pub fn context(&self) -> Option<&str> {
        self.0.detail.as_deref()
    }

    /// How long the provider asked to wait.
    pub fn retry_after_ms(&self) -> Option<u64> {
        self.0.retry_after_ms
    }

    /// Id to use with `transfer_status`.
    pub fn operation_id(&self) -> Option<&str> {
        self.0.operation_id.as_deref()
    }

    /// The provider that failed.
    pub fn provider_id(&self) -> Option<&str> {
        self.0.provider_id.as_deref()
    }

    /// Provider id to exclusion reason, with `NO_ELIGIBLE_PROVIDER`.
    pub fn reasons(&self) -> &BTreeMap<String, String> {
        &self.0.reasons
    }

    /// Bytes handed out before a `PARTIAL_READ`.
    pub fn bytes_delivered(&self) -> Option<u64> {
        self.0.bytes_delivered
    }

    /// Failure class of the provider, for example `transient`.
    pub fn cause(&self) -> Option<Class> {
        self.0.cause
    }

    /// The error of the SDK or driver. It can hold signed URLs and headers: do not log it.
    pub fn native(&self) -> Option<&(dyn std::error::Error + Send + Sync + 'static)> {
        self.0.native.as_deref()
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.0.code.message())?;
        if let Some(detail) = &self.0.detail {
            write!(f, " ({detail})")?;
        }
        Ok(())
    }
}

impl fmt::Debug for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let inner = &self.0;
        let mut out = f.debug_struct("Error");
        out.field("code", &inner.code.as_str());
        if let Some(detail) = &inner.detail {
            out.field("context", detail);
        }
        if let Some(id) = &inner.operation_id {
            out.field("operation_id", id);
        }
        if let Some(id) = &inner.provider_id {
            out.field("provider_id", id);
        }
        if let Some(cause) = inner.cause {
            out.field("cause", &cause.as_str());
        }
        if let Some(ms) = inner.retry_after_ms {
            out.field("retry_after_ms", &ms);
        }
        if !inner.reasons.is_empty() {
            out.field("reasons", &inner.reasons);
        }
        out.finish_non_exhaustive()
    }
}

// No `source()`: error reporters print the whole chain, and the native error may hold secrets.
impl std::error::Error for Error {}

impl Serialize for Error {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        let inner = &self.0;
        let mut map = serializer.serialize_map(None)?;
        map.serialize_entry("code", inner.code.as_str())?;
        map.serialize_entry("message", &self.to_string())?;
        map.serialize_entry("retryable", &self.retryable())?;
        map.serialize_entry("uncertain", &self.uncertain())?;
        if let Some(ms) = inner.retry_after_ms {
            map.serialize_entry("retryAfterMs", &ms)?;
        }
        if let Some(id) = &inner.operation_id {
            map.serialize_entry("operationId", id)?;
        }
        if let Some(id) = &inner.provider_id {
            map.serialize_entry("providerId", id)?;
        }
        if !inner.reasons.is_empty() {
            map.serialize_entry("reasons", &inner.reasons)?;
        }
        if let Some(bytes) = inner.bytes_delivered {
            map.serialize_entry("bytesDelivered", &bytes.to_string())?;
        }
        if let Some(cause) = inner.cause {
            map.serialize_entry("cause", cause.as_str())?;
        }
        map.end()
    }
}
