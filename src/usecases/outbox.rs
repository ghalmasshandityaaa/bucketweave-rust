//! Delivering events: claimed with a lease, in order for each key, until they are acked
//! (EXTENSIONS section 10).

use super::publish::TERMINAL_KEEP_MS;
use crate::catalog::journal::OutboxRow;
use crate::catalog::{Reads, args, key, transact};
use crate::domain::names::random_id;
use crate::engine::{Access, Call, Engine};
use crate::error::{Code, Error, Result};
use serde::Serialize;
use serde_json::Value;
use std::sync::Arc;
use std::time::Duration;

/// After so many claims an event is a dead letter.
const DEAD_AFTER: i64 = 20;
const LONGEST_LEASE: Duration = Duration::from_secs(3600);
const LONGEST_DELAY: Duration = Duration::from_secs(30 * 86_400);

/// An event to deliver.
#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct OutboxEvent {
    /// The same for every delivery.
    pub id: String,
    /// For example `object.created`.
    #[serde(rename = "type")]
    pub kind: String,
    /// Logical key.
    pub key: String,
    /// Route revision after the change.
    pub sequence: i64,
    /// The event.
    pub payload: Value,
    /// The event as the text to send. A signature is made over exactly this.
    #[serde(skip)]
    pub body: String,
    /// Number of this delivery.
    pub attempt: i64,
    /// To be given back with [`Outbox::ack`] or [`Outbox::reschedule`].
    pub fence: i64,
    /// End of the lease, ms since the epoch.
    pub lease_until: i64,
    /// Time of the change, ms since the epoch.
    pub created_at: i64,
    /// Code of the last [`Outbox::reschedule`].
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
}

impl From<OutboxRow> for OutboxEvent {
    fn from(row: OutboxRow) -> Self {
        OutboxEvent {
            payload: serde_json::from_str(&row.payload).unwrap_or_default(),
            id: row.id,
            kind: row.event_type,
            key: row.logical_key,
            sequence: row.sequence,
            body: row.payload,
            attempt: row.attempt,
            fence: row.fence,
            lease_until: row.lease_until,
            created_at: row.created_at,
            last_error: row.last_error,
        }
    }
}

/// Every change to an object as an event that is delivered at least once.
///
/// The event is stored in the transaction of the change, so there is none without the other. Deliver
/// with [`Outbox::claim`], then [`Outbox::ack`]; an event that is not acked comes back with the same
/// id. Of one key the next event is only given out when the one before it is acked.
pub struct Outbox<'a> {
    pub(crate) engine: &'a Arc<Engine>,
    pub(crate) access: &'a Option<Arc<Access>>,
}

fn page(limit: u32) -> Result<u32> {
    if (1..=1000).contains(&limit) { Ok(limit) } else { Err(Error::argument("limit")) }
}

impl Outbox<'_> {
    async fn begin(&self, action: &'static str) -> Result<Call> {
        let call = self.engine.begin(self.access)?;
        self.engine.authorize(&call, action, None).await?;
        Ok(call)
    }

    /// Records events from now on, in every process and engine that uses the namespace. It cannot
    /// be undone.
    pub async fn enable(&self) -> Result<()> {
        self.begin("admin").await?;
        self.engine.activate(&["outbox"]).await
    }

    /// Takes up to `limit` events (1 to 1000) for the time of `lease`, at most an hour.
    pub async fn claim(&self, limit: u32, lease: Duration) -> Result<Vec<OutboxEvent>> {
        let limit = page(limit)?;
        if lease.as_millis() == 0 || lease > LONGEST_LEASE {
            return Err(Error::argument("lease"));
        }
        let call = self.begin("maintain").await?;
        let owner = random_id();
        let now = self.engine.now();
        let until = now + lease.as_millis() as i64;
        let rows = transact!(&self.engine.db, tx => {
            if !self.engine.check_writable(&mut tx, call.namespace()).await?.has("outbox") {
                return Ok(Vec::new());
            }
            tx.claim_events(call.namespace(), &owner, now, until, limit).await
        })?;
        Ok(rows.into_iter().map(OutboxEvent::from).collect())
    }

    async fn settle(&self, id: &str, fence: i64, change: impl Fn(&mut OutboxRow, i64)) -> Result<()> {
        let call = self.begin("maintain").await?;
        let now = self.engine.now();
        transact!(&self.engine.db, tx => {
            let missing = || Error::new(Code::NotFound);
            if !self.engine.check_writable(&mut tx, call.namespace()).await?.has("outbox") {
                return Err(missing().into());
            }
            let tail = "id = ? AND namespace = ?";
            let found: Option<OutboxRow> = tx.select(tail, args![id, key(call.namespace())]).await?.pop();
            let seen = found.ok_or_else(missing)?;
            let mut next = seen.clone();
            next.updated_at = now;
            change(&mut next, now);
            // An ack whose answer was lost is repeated.
            let again = seen.state == "acked" && next.state == "acked" && seen.fence == fence;
            if again || tx.settle_event(&next, fence).await? {
                return Ok(());
            }
            let hint = "the lease ended, and somebody else has the event or it is acked";
            Err(Error::detail(Code::Conflict, hint).into())
        })?;
        Ok(())
    }

    /// The event is delivered. `CONFLICT` when the lease ended and somebody else has it.
    pub async fn ack(&self, id: &str, fence: i64) -> Result<()> {
        self.settle(id, fence, |row, now| {
            "acked".clone_into(&mut row.state);
            row.next_at = now + TERMINAL_KEEP_MS;
            row.last_error = None;
        })
        .await
    }

    /// Gives an event back after a failure, for another try after `delay`. `code` is kept with it: a
    /// short name, no message.
    pub async fn reschedule(&self, id: &str, fence: i64, delay: Duration, code: &str) -> Result<()> {
        if delay > LONGEST_DELAY {
            return Err(Error::argument("delay"));
        }
        let plain = |b: u8| b.is_ascii_alphanumeric() || b"_.-".contains(&b);
        if !(1..=64).contains(&code.len()) || !code.bytes().all(plain) {
            return Err(Error::argument("code"));
        }
        self.settle(id, fence, |row, now| {
            row.next_at = now + delay.as_millis() as i64;
            row.last_error = Some(code.to_owned());
        })
        .await
    }

    /// Events that were claimed 20 times. They are still delivered, and hold back the later ones of
    /// their key.
    pub async fn dead_letters(&self, limit: u32) -> Result<Vec<OutboxEvent>> {
        let limit = page(limit)?;
        let call = self.begin("maintain").await?;
        if !self.engine.features().await?.has("outbox") {
            return Ok(Vec::new());
        }
        let tail =
            format!("namespace = ? AND state = 'pending' AND attempt >= ? ORDER BY created_at, id LIMIT {limit}");
        let rows: Vec<OutboxRow> = (&self.engine.db).select(&tail, args![key(call.namespace()), DEAD_AFTER]).await?;
        Ok(rows.into_iter().map(OutboxEvent::from).collect())
    }

    /// Delivers acked events again that are not older than `since_ms`, only these types unless the
    /// list is empty. They are kept for 7 days. Returns how many.
    pub async fn replay(&self, since_ms: i64, types: &[&str]) -> Result<u64> {
        let call = self.begin("maintain").await?;
        let now = self.engine.now();
        Ok(transact!(&self.engine.db, tx => {
            if !self.engine.check_writable(&mut tx, call.namespace()).await?.has("outbox") {
                return Ok(0);
            }
            Ok(tx.replay_events(call.namespace(), since_ms, types, now).await?)
        })?)
    }
}
