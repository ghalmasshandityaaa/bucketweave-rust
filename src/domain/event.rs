//! Events for the application (SPEC section 13).

use super::json::sha256_hex;
use serde::Serialize;

/// Something that happened. Never holds credentials, URLs or, unless
/// `log_keys` is on, the logical key.
#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct Event {
    /// Version of this structure.
    pub v: u8,
    /// Unique id.
    pub id: String,
    /// For example `object.created`.
    #[serde(rename = "type")]
    pub kind: &'static str,
    /// Time in ms since the epoch.
    pub at: i64,
    /// Namespace of the client.
    pub namespace: String,
    /// Transfer the event belongs to.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub operation_id: Option<String>,
    /// Short hash of the logical key.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub key_hash: Option<String>,
    /// The logical key, only with `log_keys`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
    /// Generation concerned.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub generation: Option<String>,
    /// Route revision after the change.
    #[serde(serialize_with = "decimal", skip_serializing_if = "Option::is_none")]
    pub revision: Option<i64>,
    /// Provider concerned.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub provider_id: Option<String>,
    /// How long it took.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<u64>,
    /// Bytes concerned.
    #[serde(serialize_with = "decimal", skip_serializing_if = "Option::is_none")]
    pub bytes: Option<u64>,
    /// `ok`, `failed` or `denied`. For `quota.*` the metric, for `provider.opened` and
    /// `provider.closed` the kind of request: `read`, `write` or `delete`.
    pub outcome: &'static str,
    /// Error code or failure class.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub code: Option<&'static str>,
}

pub(crate) fn key_hash(namespace: &str, key: &str) -> String {
    let mut hash = sha256_hex(format!("bwkh1\n{namespace}\n{key}"));
    hash.truncate(16);
    hash
}

/// Counters are decimal strings in portable JSON.
pub(crate) fn decimal<T: ToString, S: serde::Serializer>(value: &Option<T>, serializer: S) -> Result<S::Ok, S::Error> {
    match value {
        Some(value) => serializer.serialize_str(&value.to_string()),
        None => serializer.serialize_none(),
    }
}
