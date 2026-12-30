//! Transfer states, leases and idempotency (SPEC sections 6 and 7.1).

use super::json::{canonical, map_value, sha256_hex};
use super::limits::names;
use crate::error::Code;
use serde::Serialize;
use serde_json::json;
use std::collections::BTreeMap;

names! {
    /// What a transfer is for.
    Kind {
        /// Streamed upload.
        Put = "put",
        /// Upload with a ticket.
        Direct = "direct",
        /// Multipart session.
        Multipart = "multipart",
        /// Copy.
        Copy = "copy",
        /// Bytes to delete.
        Cleanup = "cleanup",
    }
}

names! {
    /// Stored state of a transfer.
    State {
        /// Admitted, no byte sent.
        Reserved = "reserved",
        /// Bytes may be upstream.
        Transmitting = "transmitting",
        /// A ticket or session is out.
        Issued = "issued",
        /// The provider acknowledged; evidence is stored.
        Verifying = "verifying",
        /// Outcome upstream unknown.
        Uncertain = "uncertain",
        /// The attempt failed; the operation may go on.
        Retryable = "retryable",
        /// Published.
        Committed = "committed",
        /// Another writer was first.
        Superseded = "superseded",
        /// Validation or policy refused.
        Rejected = "rejected",
        /// The ticket ran out.
        Expired = "expired",
        /// Given up.
        Aborted = "aborted",
        /// Bytes to delete.
        Pending = "pending",
        /// Deletion confirmed.
        Done = "done",
    }
}

impl State {
    /// Every stored change is checked against this in debug builds.
    #[cfg_attr(not(debug_assertions), allow(dead_code))]
    pub(crate) fn may_become(self, to: State) -> bool {
        use State::*;
        match self {
            Reserved => matches!(to, Transmitting | Issued | Aborted | Retryable),
            Transmitting => matches!(to, Verifying | Uncertain | Retryable | Aborted),
            Issued => matches!(to, Verifying | Expired | Aborted | Rejected),
            Verifying => matches!(to, Committed | Superseded | Rejected | Uncertain | Aborted | Issued),
            Uncertain => matches!(to, Verifying | Retryable | Aborted),
            Retryable => matches!(to, Reserved | Aborted),
            Pending => to == Done,
            Committed | Superseded | Rejected | Expired | Aborted | Done => false,
        }
    }

    /// Whether nothing can change the row any more.
    pub fn is_terminal(self) -> bool {
        use State::*;
        matches!(self, Committed | Superseded | Rejected | Expired | Aborted | Done)
    }
}

/// The fence for a new lease, or `None` while another one runs.
pub(crate) fn take_lease(had_owner: bool, lease_until: i64, fence: i64, now: i64) -> Option<i64> {
    (lease_until <= now).then_some(fence + i64::from(had_owner))
}

pub(crate) fn idem_key(op: Kind, token: &str) -> String {
    token_key(op.as_str(), token)
}

/// `op` is the kind of the transfer, or `move`, whose rows have the kind `copy`.
pub(crate) fn token_key(op: &str, token: &str) -> String {
    sha256_hex(format!("{op}\n{token}"))
}

/// What the fingerprint of a copy, move or restore covers: what the caller passed, and nothing
/// of the source.
pub(crate) fn copy_text(
    op: &str,
    key: &str,
    source: Option<&str>,
    source_generation: Option<&str>,
    content_type: Option<&str>,
    metadata: Option<&BTreeMap<String, String>>,
    tags: Option<&BTreeMap<String, String>>,
) -> String {
    let mut request = json!({ "op": op, "key": key });
    if let Some(source) = source {
        request["source"] = source.into();
        request["metadataDirective"] = if metadata.is_some() { "replace" } else { "preserve" }.into();
    }
    let passed = [
        ("sourceGeneration", source_generation.map(Into::into)),
        ("contentType", content_type.map(Into::into)),
        ("metadata", metadata.map(map_value)),
        ("tags", tags.map(map_value)),
    ];
    for (name, value) in passed {
        if let Some(value) = value {
            request[name] = value;
        }
    }
    canonical(&request)
}

/// The transfer row of a finished move.
pub(crate) struct Copied<'a> {
    pub sha256: Option<&'a str>,
    pub size: i64,
    pub created_at: i64,
}

/// Whether a live source (generation, SHA-256, size, `updated_at`) is provably what an earlier
/// call copied. `wanted` is the generation the caller named.
pub(crate) fn is_what_was_copied(
    copied: &Copied<'_>,
    (generation, sha256, size, updated_at): (&str, Option<&str>, i64, i64),
    wanted: Option<&str>,
) -> bool {
    match wanted {
        Some(wanted) => wanted == generation,
        None => sha256.is_some() && sha256 == copied.sha256 && size == copied.size && updated_at <= copied.created_at,
    }
}

pub(crate) fn request_text(
    op: Kind,
    key: &str,
    size: i64,
    content_type: &str,
    metadata: &BTreeMap<String, String>,
    tags: &BTreeMap<String, String>,
    sha256: Option<&str>,
) -> String {
    let mut request = json!({
        "op": op.as_str(), "key": key, "size": size.to_string(), "contentType": content_type,
        "metadata": map_value(metadata), "tags": map_value(tags),
    });
    if let Some(sha256) = sha256 {
        request["sha256"] = sha256.into();
    }
    canonical(&request)
}

/// What a second call with the same token does.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Repeat {
    Replay,
    TakeOver,
    SignAgain,
    Fail(Code),
}

/// The stored row a token leads to.
pub(crate) struct Earlier<'a> {
    pub kind: Kind,
    pub same_request: bool,
    pub state: State,
    pub lease_until: i64,
    pub expires_at: Option<i64>,
    pub last_error: Option<&'a str>,
}

pub(crate) fn repeat(row: &Earlier<'_>, now: i64) -> Repeat {
    if !row.same_request {
        Repeat::Fail(Code::IdempotencyMismatch)
    } else if row.state == State::Committed {
        // A ticket cannot be handed out for an upload that is over.
        if row.kind == Kind::Direct { Repeat::Fail(Code::Conflict) } else { Repeat::Replay }
    } else if row.state.is_terminal() {
        Repeat::Fail(row.last_error.and_then(Code::parse).unwrap_or(Code::Conflict))
    } else if row.lease_until > now {
        Repeat::Fail(Code::InProgress)
    } else if row.state == State::Issued {
        if row.expires_at.is_some_and(|at| at <= now) { Repeat::Fail(Code::Expired) } else { Repeat::SignAgain }
    } else {
        Repeat::TakeOver
    }
}

/// What a finished write returns. Any engine can return it again.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct Receipt {
    /// Logical key.
    pub key: String,
    /// Id of this content version.
    pub generation: String,
    /// Route revision.
    #[serde(serialize_with = "text")]
    pub revision: i64,
    /// Provider that has the primary copy.
    pub provider_id: String,
    /// Id of the transfer.
    pub operation_id: String,
    /// Logical size.
    #[serde(serialize_with = "text")]
    pub size: u64,
    /// Physical size.
    #[serde(serialize_with = "text")]
    pub stored_size: u64,
    /// Content type.
    pub content_type: String,
    /// ETag of the provider.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub etag: Option<String>,
    /// SHA-256 of the content, when known.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sha256: Option<String>,
    /// Copies written now.
    #[serde(serialize_with = "text")]
    pub copies: u32,
    /// Copies left for later.
    #[serde(serialize_with = "text")]
    pub deferred: u32,
    /// Set when an earlier receipt is returned again.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub replayed: bool,
}

pub(crate) fn text<T: ToString, S: serde::Serializer>(value: &T, serializer: S) -> Result<S::Ok, S::Error> {
    serializer.serialize_str(&value.to_string())
}

impl Receipt {
    /// The `transfers.result` text.
    pub(crate) fn stored(&self) -> String {
        canonical(&serde_json::to_value(self).expect("a receipt is plain data"))
    }

    pub(crate) fn from_stored(text: &str) -> Option<Receipt> {
        let map: BTreeMap<String, String> = serde_json::from_str(text).ok()?;
        let get = |name: &str| map.get(name).cloned();
        Some(Receipt {
            key: get("key")?,
            generation: get("generation")?,
            revision: map.get("revision")?.parse().ok()?,
            provider_id: get("providerId")?,
            operation_id: get("operationId")?,
            size: map.get("size")?.parse().ok()?,
            stored_size: map.get("storedSize")?.parse().ok()?,
            content_type: get("contentType")?,
            etag: get("etag"),
            sha256: get("sha256"),
            copies: map.get("copies")?.parse().ok()?,
            deferred: map.get("deferred")?.parse().ok()?,
            replayed: true,
        })
    }
}
