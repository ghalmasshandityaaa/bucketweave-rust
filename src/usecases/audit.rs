//! Who changed what, in a chain of hashes.

use super::admission::check_key;
use super::journal::AUDIT;
use crate::catalog::journal::{AuditRow, document_of};
use crate::catalog::{Reads, args, key};
use crate::domain::audit::Chain;
use crate::domain::event::decimal;
use crate::domain::state::text;
use crate::engine::{Access, Call, Engine};
use crate::error::{Error, Result};
use serde::Serialize;
use serde_json::Value;
use std::sync::Arc;

const PAGE: u32 = 500;

/// One link of the chain.
#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct AuditEntry {
    /// Position, from 1 without gaps.
    #[serde(serialize_with = "text")]
    pub seq: i64,
    /// Time, ms since the epoch.
    pub occurred_at: i64,
    /// The attribute `actor` of the caller.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub actor: Option<String>,
    /// For example `write`.
    pub action: String,
    /// Logical key.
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
    /// Transfer or job.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub operation_id: Option<String>,
    /// `ok`, `denied` or `failed`.
    pub outcome: String,
    /// Error code when it is not `ok`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub code: Option<String>,
    /// More facts.
    pub details: Value,
    /// Hash of the row before.
    pub prev_hash: String,
    /// Hash of this row.
    pub hash: String,
}

impl From<AuditRow> for AuditEntry {
    fn from(row: AuditRow) -> Self {
        AuditEntry {
            seq: row.seq,
            occurred_at: row.occurred_at,
            actor: row.actor,
            action: row.action,
            key: row.logical_key,
            generation: row.generation,
            revision: row.revision,
            provider_id: row.provider_id,
            operation_id: row.operation_id,
            outcome: row.outcome,
            code: row.code,
            details: serde_json::from_str(&row.details).unwrap_or_default(),
            prev_hash: row.prev_hash,
            hash: row.hash,
        }
    }
}

/// Which links to list.
#[derive(Clone, Debug, Default)]
pub struct AuditFilter {
    /// Only those about this key.
    pub key: Option<String>,
    /// Only those after this position.
    pub after: i64,
    /// 1 to 1000. Default 100.
    pub limit: Option<u32>,
}

/// Result of [`Audit::verify_chain`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct AuditReport {
    /// Whether every link is what it was.
    pub valid: bool,
    /// Links that are right, from the first on.
    #[serde(serialize_with = "text")]
    pub rows: i64,
    /// Position and hash of the last of them, for a comparison with one that you kept elsewhere.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub head: Option<String>,
    /// The first position that was changed or is missing.
    #[serde(serialize_with = "decimal", skip_serializing_if = "Option::is_none")]
    pub first_bad_seq: Option<i64>,
}

/// A row is written in the transaction of each change, and for each call that the authorizer denied.
///
/// The actor is the attribute `actor` of [`Client::for_principal`](crate::Client::for_principal). The
/// principal itself is never stored, because it may be a credential.
pub struct Audit<'a> {
    pub(crate) engine: &'a Arc<Engine>,
    pub(crate) access: &'a Option<Arc<Access>>,
}

impl Audit<'_> {
    async fn begin(&self, key: Option<&str>) -> Result<Call> {
        let call = self.engine.begin(self.access)?;
        self.engine.authorize(&call, "audit", key).await?;
        Ok(call)
    }

    /// Records from now on, in every process and engine that uses the namespace. It cannot be
    /// undone. All writers of the namespace then wait for each other for a moment at the end of
    /// their transaction.
    pub async fn enable(&self) -> Result<()> {
        self.begin(None).await?;
        self.engine.activate(&["audit"]).await
    }

    async fn page(&self, call: &Call, about: Option<&str>, after: i64, limit: u32) -> Result<Vec<AuditRow>> {
        let mut tail = "namespace = ? AND seq > ?".to_owned();
        let mut args = args![key(call.namespace()), after].to_vec();
        if let Some(about) = about {
            tail += " AND logical_key = ?";
            args.push(key(about));
        }
        tail += &format!(" ORDER BY seq LIMIT {limit}");
        Ok((&self.engine.db).select(&tail, &args).await?)
    }

    /// Links in the order of the chain.
    pub async fn list(&self, filter: AuditFilter) -> Result<Vec<AuditEntry>> {
        filter.key.as_deref().map(check_key).transpose()?;
        let limit = filter.limit.unwrap_or(100);
        if !(1..=1000).contains(&limit) {
            return Err(Error::argument("limit"));
        }
        let call = self.begin(filter.key.as_deref()).await?;
        if !self.engine.features().await?.has("audit") {
            return Ok(Vec::new());
        }
        let rows = self.page(&call, filter.key.as_deref(), filter.after, limit).await?;
        Ok(rows.into_iter().map(AuditEntry::from).collect())
    }

    /// Finds the first row that was changed or is missing.
    ///
    /// Whoever can write to the database can also write a whole new chain. Keep `head` somewhere
    /// else and compare it.
    pub async fn verify_chain(&self) -> Result<AuditReport> {
        let call = self.begin(None).await?;
        let mut chain = Chain::default();
        if self.engine.features().await?.has("audit") {
            while chain.bad.is_none() {
                let rows = self.page(&call, None, chain.seq, PAGE).await?;
                rows.iter().for_each(|row| chain.add(&document_of(row)));
                if !rows.is_empty() {
                    continue;
                }
                // Read after the rows, so it can only be further on, if somebody has written meanwhile.
                let head = self.engine.db.cursor_values(call.namespace(), &[AUDIT.to_owned()]).await?.remove(AUDIT);
                let end = head.as_deref().and_then(|head| head.split(':').next()?.parse::<i64>().ok()).unwrap_or(0);
                if end > chain.seq && !self.page(&call, None, chain.seq, 1).await?.is_empty() {
                    continue;
                }
                chain.end(head.as_deref());
                break;
            }
        }
        Ok(AuditReport { valid: chain.bad.is_none(), rows: chain.seq, head: chain.head(), first_bad_seq: chain.bad })
    }
}
