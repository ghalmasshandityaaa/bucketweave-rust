//! A table of the application's own (SQLite 3.35 or newer for `RETURNING`).

use super::{Ingress, Outcome};
use crate::Clock;
use sqlx::{SqliteConnection, SqlitePool};
use std::time::Duration;

/// The table that [`Imports::poll`] reads.
pub const TABLE: &str = "CREATE TABLE IF NOT EXISTS app_imports (
  number INTEGER PRIMARY KEY, id TEXT NOT NULL UNIQUE, payload BLOB NOT NULL, state TEXT NOT NULL DEFAULT 'pending',
  due INTEGER NOT NULL DEFAULT 0, fence INTEGER NOT NULL DEFAULT 0)";

/// Adds an import in the transaction of the application, together with the change that causes it.
pub async fn announce(tx: &mut SqliteConnection, message_id: &str, payload: &[u8]) -> sqlx::Result<()> {
    let sql = "INSERT INTO app_imports (id, payload) VALUES (?, ?)";
    sqlx::query(sql).bind(message_id).bind(payload).execute(tx).await?;
    Ok(())
}

/// How to work on the table.
pub struct Imports {
    pub db: SqlitePool,
    pub source: String,
    /// Has to cover the whole batch. If it does not, a second poller repeats a row and the token stops
    /// the second write.
    pub lease: Duration,
    /// Before a failed row is tried again.
    pub retry: Duration,
    pub now: Clock,
}

impl Imports {
    /// Leases up to `limit` due rows and imports them. A row of a process that died is due again when
    /// its lease ends.
    pub async fn poll(&self, ingress: &Ingress, limit: u32) -> sqlx::Result<Vec<Outcome>> {
        let now = (self.now)();
        let mut batch: Vec<(i64, String, Vec<u8>, i64)> = sqlx::query_as(
            "UPDATE app_imports SET due = ?, fence = fence + 1 WHERE number IN (SELECT number FROM app_imports \
             WHERE state = 'pending' AND due <= ? ORDER BY number LIMIT ?) RETURNING number, id, payload, fence",
        )
        .bind(now + self.lease.as_millis() as i64)
        .bind(now)
        .bind(limit)
        .fetch_all(&self.db)
        .await?;
        batch.sort();
        let mut outcomes = Vec::with_capacity(batch.len());
        for (number, id, payload, fence) in batch {
            let outcome = ingress.receive(&self.source, &payload, &id).await;
            let state = match outcome {
                Outcome::Done => "done",
                Outcome::Retry => "pending",
                Outcome::Poison => "dead",
            };
            // The fence keeps a poller whose lease ended from overwriting what the next one decided.
            sqlx::query("UPDATE app_imports SET state = ?, due = ? WHERE number = ? AND fence = ?")
                .bind(state)
                .bind((self.now)() + self.retry.as_millis() as i64)
                .bind(number)
                .bind(fence)
                .execute(&self.db)
                .await?;
            outcomes.push(outcome);
        }
        Ok(outcomes)
    }
}
