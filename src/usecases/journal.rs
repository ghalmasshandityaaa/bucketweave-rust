//! What a change leaves behind in its own transaction: an event for the outbox, and a link of the
//! audit chain.

use crate::catalog::journal::{AuditRow, OutboxRow, document_of};
use crate::catalog::{Features, Tx, transact};
use crate::domain::audit::{Details, details_text, row_hash};
use crate::domain::json::canonical;
use crate::engine::{Call, Engine, Facts};
use crate::error::{Code, Result};

pub(crate) const AUDIT: &str = "meta:audit";

/// One change.
#[derive(Default)]
pub(crate) struct Entry<'a> {
    /// `None` for nothing in the outbox. Else `key` and `revision` are needed.
    pub event: Option<&'static str>,
    /// `None` for nothing in the audit.
    pub action: Option<&'static str>,
    pub key: Option<&'a str>,
    pub revision: Option<i64>,
    pub generation: Option<&'a str>,
    pub provider: Option<&'a str>,
    pub operation: Option<&'a str>,
    pub bytes: Option<i64>,
    /// Why it did not work.
    pub code: Option<Code>,
    /// More for the audit.
    pub details: Details,
}

/// What an administrator did, by the names that all engines use.
pub(crate) fn admin_change<'a>(change: &'static str) -> Entry<'a> {
    Entry { action: Some("admin"), details: vec![("change", change.into())], ..Entry::default() }
}

impl Engine {
    /// The last statements of a transaction. Nothing happens for a feature that is not on.
    pub(crate) async fn journal(
        &self,
        tx: &mut Tx,
        call: &Call,
        features: &Features,
        entry: Entry<'_>,
        now: i64,
    ) -> sqlx::Result<()> {
        let namespace = call.namespace();
        if let (Some(kind), Some(key)) = (entry.event, entry.key)
            && features.has("outbox")
        {
            let event = self.event(
                kind,
                Facts {
                    operation: entry.operation,
                    key: Some(key),
                    generation: entry.generation,
                    revision: entry.revision,
                    provider: entry.provider,
                    bytes: entry.bytes,
                    code: entry.code.map(Code::as_str),
                    ..Facts::default()
                },
            );
            let mut payload = serde_json::to_value(&event).expect("an event is plain data");
            if let Some(origin) = call.origin {
                payload["origin"] = origin.into();
            }
            let row = OutboxRow {
                id: event.id,
                namespace: namespace.to_owned(),
                logical_key: key.to_owned(),
                sequence: entry.revision.unwrap_or(0),
                event_type: kind.to_owned(),
                payload: canonical(&payload),
                state: "pending".to_owned(),
                attempt: 0,
                lease_owner: None,
                lease_until: 0,
                fence: 0,
                next_at: now,
                last_error: None,
                created_at: now,
                updated_at: now,
            };
            tx.insert_row(&row).await?;
        }
        if let Some(action) = entry.action
            && features.has("audit")
        {
            // Everybody who writes waits for this row, so nothing is locked after it.
            let head = tx.lock_cursor(namespace, AUDIT, now).await?;
            let (seq, previous) = head.split_once(':').unwrap_or(("0", ""));
            let mut row = AuditRow {
                namespace: namespace.to_owned(),
                seq: seq.parse::<i64>().unwrap_or(0) + 1,
                occurred_at: now,
                // The principal itself may be a credential.
                actor: call.access.as_ref().and_then(|access| access.attributes.get("actor").cloned()),
                action: action.to_owned(),
                logical_key: entry.key.map(Into::into),
                generation: entry.generation.map(Into::into),
                revision: entry.revision,
                provider_id: entry.provider.map(Into::into),
                operation_id: entry.operation.map(Into::into),
                outcome: match entry.code {
                    None => "ok",
                    Some(Code::AccessDenied) => "denied",
                    Some(_) => "failed",
                }
                .to_owned(),
                code: entry.code.map(|code| code.as_str().to_owned()),
                details: details_text(entry.details, call.origin),
                prev_hash: previous.to_owned(),
                hash: String::new(),
            };
            row.hash = row_hash(&document_of(&row));
            tx.insert_row(&row).await?;
            tx.put_cursor(namespace, AUDIT, &format!("{}:{}", row.seq, row.hash), now).await?;
        }
        Ok(())
    }

    /// Something for the audit that has no transaction of its own.
    pub(crate) async fn audit_alone<'a>(&self, call: &Call, entry: impl Fn() -> Entry<'a>) -> Result<()> {
        let now = self.now();
        transact!(&self.db, tx => {
            let features = self.check_writable(&mut tx, call.namespace()).await?;
            Ok(self.journal(&mut tx, call, &features, entry(), now).await?)
        })?;
        Ok(())
    }

    /// What has left the store or the catalog is told when it is out.
    pub(crate) async fn audit_after<'a>(&self, call: &Call, entry: impl Fn() -> Entry<'a>) -> Result<()> {
        match self.has_seen("audit") {
            true => self.audit_alone(call, entry).await,
            false => Ok(()),
        }
    }

    /// A call that the authorizer denied.
    pub(crate) async fn audit_denied(&self, call: &Call, action: &'static str, key: Option<String>) -> Result<()> {
        self.audit_alone(call, || Entry {
            action: Some(action),
            key: key.as_deref(),
            code: Some(Code::AccessDenied),
            ..Entry::default()
        })
        .await
    }
}
