//! What a provider's answer means, and how long to wait (SPEC section 9).

use crate::contract::ERRORS;
use crate::error::Code;
use std::fmt;

pub(crate) const LATE_WRITE_MS: i64 = 3_600_000;

/// Class of a provider failure.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Class {
    /// Nothing was sent.
    Connect,
    /// The provider asks to slow down.
    Throttled,
    /// It may work again, and may have worked.
    Transient,
    /// The allowance is used up.
    Quota,
    /// Credentials, clock or certificate.
    Auth,
    /// The request itself is wrong.
    Invalid,
    /// A recorded copy is gone.
    Missing,
    /// Bytes differ.
    Integrity,
}

impl Class {
    /// The name used in the contract.
    pub fn as_str(self) -> &'static str {
        match self {
            Class::Connect => "connect",
            Class::Throttled => "throttled",
            Class::Transient => "transient",
            Class::Quota => "quota",
            Class::Auth => "auth",
            Class::Invalid => "invalid",
            Class::Missing => "missing",
            Class::Integrity => "integrity",
        }
    }

    /// The public code when the budget is spent.
    pub(crate) fn code(self) -> Code {
        ERRORS
            .failure_classes
            .iter()
            .find(|entry| entry.class == self.as_str())
            .and_then(|entry| Code::parse(&entry.code))
            .expect("errors.json lists every failure class")
    }
}

impl fmt::Display for Class {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Why there was no answer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Network {
    /// Broken or timed out.
    Broken,
    /// The certificate is not trusted.
    TlsVerify,
}

/// What came back from a provider.
#[derive(Clone, Copy, Debug, Default)]
pub struct Answer<'a> {
    /// Set when there was no answer.
    pub network: Option<Network>,
    /// Whether the request, or part of it, may have reached the provider.
    pub bytes_sent: bool,
    /// HTTP status, 0 when unknown.
    pub status: u16,
    /// Error code of the document.
    pub code: Option<&'a str>,
    /// Message of the document. Read for the quota wording only, never kept.
    pub message: Option<&'a str>,
    /// Whether the request was about a copy the catalog records.
    pub recorded_copy: bool,
}

/// The class of an answer. An error code decides before the status.
pub fn classify(answer: &Answer<'_>) -> Class {
    match answer.network {
        Some(Network::TlsVerify) => return Class::Auth,
        Some(Network::Broken) if answer.bytes_sent => return Class::Transient,
        Some(Network::Broken) => return Class::Connect,
        None => {}
    }
    if let Some(code) = answer.code {
        if code == "AccessDenied"
            && answer.message.is_some_and(|text| text.to_ascii_lowercase().contains("cap exceeded"))
        {
            return Class::Quota;
        }
        for (name, class) in [
            ("quota", Class::Quota),
            ("throttled", Class::Throttled),
            ("auth", Class::Auth),
            ("integrity", Class::Integrity),
            ("transient", Class::Transient),
        ] {
            let listed = ERRORS.upstream_codes.get(name);
            if listed.is_some_and(|codes| codes.iter().any(|c| c == code)) {
                return class;
            }
        }
        if is_not_implemented(answer) {
            return Class::Invalid;
        }
    }
    match answer.status {
        404 if answer.recorded_copy => Class::Missing,
        401 | 403 => Class::Auth,
        408 => Class::Transient,
        429 => Class::Throttled,
        501 => Class::Invalid,
        507 => Class::Quota,
        // An unknown error inside a 200 answer says nothing about the outcome.
        200..=299 | 500..=599 => Class::Transient,
        _ => Class::Invalid,
    }
}

/// Whether the provider does not know the operation: `UNSUPPORTED` for the caller.
pub(crate) fn is_not_implemented(answer: &Answer<'_>) -> bool {
    answer.status == 501 || answer.code == Some("NotImplemented")
}

/// `floor(u * (cap + 1))` ms with a cap that doubles from `base` up to `max`.
fn jitter(base: i64, max: i64, retry: u32, u: f64) -> i64 {
    let cap = base.saturating_mul(1_i64 << retry.min(40)).min(max);
    ((u * (cap + 1) as f64) as i64).clamp(0, cap)
}

pub(crate) fn upstream_delay(retry: u32, u: f64) -> i64 {
    jitter(100, 2_000, retry, u)
}

pub(crate) fn catalog_delay(retry: u32, u: f64) -> i64 {
    jitter(10, 200, retry, u)
}

pub(crate) fn cleanup_delay(attempt: i64) -> i64 {
    30_000_i64.saturating_mul(1 << attempt.clamp(0, 32)).min(3_600_000)
}

/// The wait before a retry, or `Err(retry_after)` when it does not fit in the time left.
pub(crate) fn retry_wait(retry: u32, u: f64, retry_after: Option<i64>, remaining: i64) -> Result<i64, i64> {
    match retry_after {
        Some(ms) if ms > remaining => Err(ms),
        Some(ms) => Ok(ms.max(upstream_delay(retry, u))),
        None => Ok(upstream_delay(retry, u)),
    }
}
