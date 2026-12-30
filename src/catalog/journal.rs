//! The rows of the outbox and of the audit chain.

use super::db::{Tx, args, key};
use super::records::{Reads, Record, record};
use super::{Arg, Fail};
use crate::domain::audit::Document;

record! {
    /// An event that waits for its delivery.
    OutboxRow in "bucketweave_outbox", key 1 {
        id: text,
        namespace: key,
        logical_key: key,
        sequence: int,
        event_type: text,
        payload: text,
        state: text,
        attempt: int,
        lease_owner: opt_text,
        lease_until: int,
        fence: int,
        next_at: int,
        last_error: opt_text,
        created_at: int,
        updated_at: int,
    }
}

record! {
    /// One link of the audit chain.
    AuditRow in "bucketweave_audit", key 2 {
        namespace: key,
        seq: int,
        occurred_at: int,
        actor: opt_text,
        action: text,
        logical_key: opt_key,
        generation: opt_text,
        revision: opt_int,
        provider_id: opt_text,
        operation_id: opt_text,
        outcome: text,
        code: opt_text,
        details: text,
        prev_hash: text,
        hash: text,
    }
}

/// A row as text, as audit hashes and snapshots have it.
pub(crate) fn document<'a>(columns: &[&str], values: impl IntoIterator<Item = Arg<'a>>) -> Document {
    let texts = values.into_iter().map(|value| match value {
        Arg::Int(value) => value.map(|value| value.to_string()),
        Arg::Text(value) | Arg::Key(value) => value.map(str::to_owned),
    });
    columns.iter().zip(texts).filter_map(|(name, text)| Some(((*name).to_owned(), text?))).collect()
}

pub(crate) fn document_of(row: &impl Record) -> Document {
    fn columns<R: Record>(_: &R) -> &'static [&'static str] {
        R::COLUMNS
    }
    document(columns(row), row.args())
}

const EARLIER: &str = "SELECT 1 FROM bucketweave_outbox e WHERE e.namespace = bucketweave_outbox.namespace \
     AND e.logical_key = bucketweave_outbox.logical_key AND e.state = 'pending' \
     AND (e.sequence < bucketweave_outbox.sequence OR (e.sequence = bucketweave_outbox.sequence \
     AND (e.created_at < bucketweave_outbox.created_at OR (e.created_at = bucketweave_outbox.created_at \
     AND e.id < bucketweave_outbox.id))))";

impl Tx {
    /// Leases the oldest events that are due, of each key only the first that is not acked.
    pub(crate) async fn claim_events(
        &mut self,
        namespace: &str,
        owner: &str,
        now: i64,
        until: i64,
        limit: u32,
    ) -> Result<Vec<OutboxRow>, Fail> {
        let tail = format!(
            "namespace = ? AND state = 'pending' AND next_at <= ? AND lease_until <= ? \
             AND NOT EXISTS ({EARLIER}) ORDER BY created_at, id LIMIT {limit}"
        );
        let mut due: Vec<OutboxRow> = self.select(&tail, args![key(namespace), now, now]).await?;
        // One order for all, so that two claims cannot wait for each other.
        due.sort_unstable_by(|a, b| a.id.cmp(&b.id));
        let mut taken = Vec::with_capacity(due.len());
        for mut row in due {
            // `fence` comes first because MySQL evaluates from left to right.
            let sql = "UPDATE bucketweave_outbox \
                       SET fence = fence + CASE WHEN lease_owner IS NULL THEN 0 ELSE 1 END, lease_owner = ?, \
                       lease_until = ?, attempt = attempt + 1, updated_at = ? WHERE id = ? AND fence = ? \
                       AND attempt = ? AND COALESCE(lease_owner, '') = ? AND state = 'pending' AND lease_until <= ?";
            let held = row.lease_owner.as_deref().unwrap_or_default();
            let args = args![owner, until, now, &row.id, row.fence, row.attempt, held, now];
            if self.run(sql, args).await? == 1 {
                row.fence += i64::from(row.lease_owner.is_some());
                row.attempt += 1;
                row.lease_owner = Some(owner.to_owned());
                row.lease_until = until;
                taken.push(row);
            }
        }
        taken.sort_by(|a, b| (a.created_at, &a.id).cmp(&(b.created_at, &b.id)));
        Ok(taken)
    }

    /// Stores what the holder of an event did, and gives the lease back. `false` when it was
    /// claimed again since, or is acked.
    pub(crate) async fn settle_event(&mut self, row: &OutboxRow, fence: i64) -> sqlx::Result<bool> {
        let sql = "UPDATE bucketweave_outbox SET state = ?, lease_owner = NULL, lease_until = 0, next_at = ?, \
                   last_error = ?, updated_at = ? \
                   WHERE id = ? AND fence = ? AND state = 'pending' AND lease_owner IS NOT NULL";
        let args = args![&row.state, row.next_at, &row.last_error, row.updated_at, &row.id, fence];
        Ok(self.run(sql, args).await? == 1)
    }

    /// Makes acked events pending again. Returns how many.
    pub(crate) async fn replay_events(
        &mut self,
        namespace: &str,
        since: i64,
        types: &[&str],
        now: i64,
    ) -> sqlx::Result<u64> {
        let mut sql = "UPDATE bucketweave_outbox SET state = 'pending', attempt = 0, next_at = ?, last_error = NULL, \
                       updated_at = ? WHERE namespace = ? AND state = 'acked' AND created_at >= ?"
            .to_owned();
        let mut args = args![now, now, key(namespace), since].to_vec();
        if !types.is_empty() {
            sql += &format!(" AND event_type IN ({})", super::repo::marks(types.len()));
            args.extend(types.iter().map(|name| Arg::from(*name)));
        }
        self.run(&sql, &args).await
    }

    /// Removes events that were delivered long ago.
    pub(crate) async fn prune_events(&mut self, namespace: &str, now: i64) -> sqlx::Result<u64> {
        let sql = "DELETE FROM bucketweave_outbox WHERE namespace = ? AND state = 'acked' AND next_at <= ?";
        self.run(sql, args![key(namespace), now]).await
    }
}
