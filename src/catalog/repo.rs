//! The statements of the engine. Written once; [`super::db`] adapts them to the driver.

use super::db::{Arg, Db, Dialect, Row, Tx, args, key};
use super::migrate::Features;
use super::rows::{ROUTE_COLUMNS, Route, TRANSFER_COLUMNS, Transfer};
use crate::domain::limits::{Charge, MOST_COUNTED, Metric};
use crate::domain::state::State;
use crate::engine::{RESTORED, SHARED};
use crate::error::{Code, Error, Result};
use std::collections::{BTreeMap, BTreeSet};

/// Reserved and committed amounts of one row of `bucketweave_usage`.
#[derive(Clone, Debug)]
pub(crate) struct UsageRow {
    pub scope: String,
    pub metric: Metric,
    pub window: String,
    pub reserved: i64,
    pub committed: i64,
}

impl UsageRow {
    pub(crate) fn total(&self) -> i64 {
        self.committed.saturating_add(self.reserved)
    }
}

pub(super) fn marks(count: usize) -> String {
    let mut out = "?, ".repeat(count);
    out.truncate(out.len().saturating_sub(2));
    out
}

fn transfer_columns() -> String {
    TRANSFER_COLUMNS.join(", ")
}

pub(super) fn decode(error: sqlx::Error) -> Error {
    Error::new(Code::CatalogUnavailable).with_native(Some(error.into()))
}

fn first<T>(rows: &[Row], read: fn(&Row) -> sqlx::Result<T>) -> sqlx::Result<Option<T>> {
    rows.first().map(read).transpose()
}

const SELECT_USAGE: &str = "SELECT scope, metric, window_id, reserved, committed FROM bucketweave_usage";

fn usage_row(row: &Row) -> sqlx::Result<Option<UsageRow>> {
    // `gate` rows are locks, not amounts.
    let Some(metric) = Metric::parse(&row.text(1)?) else {
        return Ok(None);
    };
    Ok(Some(UsageRow {
        scope: row.text(0)?,
        metric,
        window: row.text(2)?,
        reserved: row.int(3)?,
        committed: row.int(4)?,
    }))
}

fn usage_query<'a>(scopes: &'a BTreeSet<String>, windows: &'a BTreeSet<String>) -> (String, Vec<Arg<'a>>) {
    let sql =
        format!("{SELECT_USAGE} WHERE scope IN ({}) AND window_id IN ({})", marks(scopes.len()), marks(windows.len()));
    let args = scopes.iter().chain(windows).map(Arg::from).collect();
    (sql, args)
}

/// Amounts to add to usage rows: scope, metric and window to reserved and committed.
#[derive(Default)]
pub(crate) struct Ledger(BTreeMap<(String, Metric, String), (i64, i64)>);

impl Ledger {
    fn add(&mut self, charge: &Charge, reserved: i64, committed: i64) {
        let key = (charge.scope.clone(), charge.metric, charge.window.clone());
        let entry = self.0.entry(key).or_default();
        // Rows of a snapshot can say anything.
        entry.0 = entry.0.saturating_add(reserved * charge.amount);
        entry.1 = entry.1.saturating_add(committed * charge.amount);
    }

    pub(crate) fn reserve(&mut self, charges: &[Charge]) {
        charges.iter().for_each(|charge| self.add(charge, 1, 0));
    }

    pub(crate) fn unreserve(&mut self, charges: &[Charge]) {
        charges.iter().for_each(|charge| self.add(charge, -1, 0));
    }

    pub(crate) fn commit(&mut self, charges: &[Charge]) {
        charges.iter().for_each(|charge| self.add(charge, 0, 1));
    }

    pub(crate) fn release(&mut self, charges: &[Charge]) {
        charges.iter().for_each(|charge| self.add(charge, 0, -1));
    }
}

impl Tx {
    pub(crate) async fn route(&mut self, namespace: &str, logical_key: &str) -> sqlx::Result<Option<Route>> {
        let sql = format!(
            "SELECT {ROUTE_COLUMNS} FROM bucketweave_routes \
             WHERE namespace = ? AND logical_key = ?{}",
            self.dialect().for_update()
        );
        let rows = self.query(&sql, args![key(namespace), key(logical_key)]).await?;
        first(&rows, Route::read)
    }

    /// `false` when another writer made the row first.
    pub(crate) async fn insert_route(&mut self, route: &Route) -> sqlx::Result<bool> {
        let sql = format!("INSERT INTO bucketweave_routes ({ROUTE_COLUMNS}) VALUES ({})", marks(22));
        self.insert_new(&sql, &route.args()).await
    }

    /// Replaces the row if it still has revision `from`.
    pub(crate) async fn update_route(&mut self, route: &Route, from: i64) -> sqlx::Result<bool> {
        let columns: Vec<_> = ROUTE_COLUMNS.split(", ").skip(2).collect();
        let sql = format!(
            "UPDATE bucketweave_routes SET {} = ? \
             WHERE namespace = ? AND logical_key = ? AND revision = ?",
            columns.join(" = ?, ")
        );
        let all = route.args();
        let mut args = all[2..].to_vec();
        args.extend([all[0], all[1], from.into()]);
        Ok(self.run(&sql, &args).await? == 1)
    }

    pub(crate) async fn transfer(&mut self, namespace: &str, id: &str) -> sqlx::Result<Option<Transfer>> {
        let sql = format!(
            "SELECT {} FROM bucketweave_transfers WHERE id = ? AND namespace = ?{}",
            transfer_columns(),
            self.dialect().for_update()
        );
        let rows = self.query(&sql, args![id, key(namespace)]).await?;
        first(&rows, Transfer::read)
    }

    /// `false` when the idempotency key is taken.
    pub(crate) async fn insert_transfer(&mut self, row: &Transfer) -> sqlx::Result<bool> {
        let sql = format!("INSERT INTO bucketweave_transfers ({}) VALUES ({})", transfer_columns(), marks(38));
        let charges = row.charges_text();
        self.insert_new(&sql, &row.args(&charges)).await
    }

    /// Stores a change by the holder of the row, if it is still in `state` with `fence`.
    pub(crate) async fn save_transfer(&mut self, row: &Transfer, state: State, fence: i64) -> sqlx::Result<bool> {
        self.store_transfer(row, state, fence, "", &[]).await
    }

    /// Stores a change that takes the lease or needs it free. The first lease of a row does not
    /// raise the fence, so the holder has to be the one that was seen as well.
    pub(crate) async fn take_transfer(&mut self, row: &Transfer, seen: &Transfer, now: i64) -> sqlx::Result<bool> {
        let owner = seen.lease_owner.as_deref().unwrap_or_default();
        let free = " AND COALESCE(lease_owner, '') = ? AND lease_until <= ?";
        self.store_transfer(row, seen.state, seen.fence, free, args![owner, now]).await
    }

    async fn store_transfer(
        &mut self,
        row: &Transfer,
        state: State,
        fence: i64,
        condition: &str,
        more: &[Arg<'_>],
    ) -> sqlx::Result<bool> {
        debug_assert!(state == row.state || state.may_become(row.state));
        let sql = format!(
            "UPDATE bucketweave_transfers SET {} = ? WHERE id = ? AND state = ? AND fence = ?{condition}",
            TRANSFER_COLUMNS[1..].join(" = ?, ")
        );
        let charges = row.charges_text();
        let all = row.args(&charges);
        let mut args = all[1..].to_vec();
        args.extend([all[0], state.as_str().into(), fence.into()]);
        args.extend(more);
        Ok(self.run(&sql, &args).await? == 1)
    }

    /// Reads a cursor row and locks it, making it first when it is missing.
    pub(crate) async fn lock_cursor(&mut self, namespace: &str, name: &str, now: i64) -> sqlx::Result<String> {
        let sql = format!(
            "SELECT value FROM bucketweave_cursors WHERE namespace = ? AND name = ?{}",
            self.dialect().for_update()
        );
        for _ in 0..2 {
            let rows = self.query(&sql, args![key(namespace), name]).await?;
            if let Some(value) = first(&rows, |row| row.text(0))? {
                return Ok(value);
            }
            self.insert_cursor(namespace, name, "", now).await?;
        }
        Err(sqlx::Error::RowNotFound)
    }

    pub(crate) async fn insert_cursor(
        &mut self,
        namespace: &str,
        name: &str,
        value: &str,
        now: i64,
    ) -> sqlx::Result<bool> {
        self.insert_new(
            "INSERT INTO bucketweave_cursors (namespace, name, value, revision, updated_at) \
             VALUES (?, ?, ?, 1, ?)",
            args![key(namespace), name, value, now],
        )
        .await
    }

    pub(crate) async fn put_cursor(&mut self, namespace: &str, name: &str, value: &str, now: i64) -> sqlx::Result<()> {
        let changed = self
            .run(
                "UPDATE bucketweave_cursors SET value = ?, revision = revision + 1, \
                 updated_at = ? WHERE namespace = ? AND name = ?",
                args![value, now, key(namespace), name],
            )
            .await?;
        if changed == 0 {
            self.insert_cursor(namespace, name, value, now).await?;
        }
        Ok(())
    }

    pub(crate) async fn remove_cursor(&mut self, namespace: &str, name: &str) -> sqlx::Result<()> {
        let sql = "DELETE FROM bucketweave_cursors WHERE namespace = ? AND name = ?";
        self.run(sql, args![key(namespace), name]).await?;
        Ok(())
    }

    /// Values of the named rows that exist.
    pub(crate) async fn cursors(
        &mut self,
        namespace: &str,
        names: &[String],
    ) -> sqlx::Result<BTreeMap<String, String>> {
        let (sql, args) = cursors_query(namespace, names);
        read_pairs(&self.query(&sql, &args).await?)
    }

    /// Takes the admission locks of the billing groups, always in the same order.
    pub(crate) async fn lock_gates(&mut self, scopes: &BTreeSet<String>, now: i64) -> sqlx::Result<()> {
        if self.dialect() == Dialect::Sqlite {
            return Ok(());
        }
        for scope in scopes {
            let sql = "SELECT reserved FROM bucketweave_usage \
                       WHERE scope = ? AND metric = 'gate' AND window_id = '' FOR UPDATE";
            if self.query(sql, args![scope]).await?.is_empty() {
                self.insert_new(
                    "INSERT INTO bucketweave_usage \
                     (scope, metric, window_id, reserved, committed, updated_at) \
                     VALUES (?, 'gate', '', 0, 0, ?)",
                    args![scope, now],
                )
                .await?;
                self.query(sql, args![scope]).await?;
            }
        }
        Ok(())
    }

    pub(crate) async fn usage(
        &mut self,
        scopes: &BTreeSet<String>,
        windows: &BTreeSet<String>,
    ) -> sqlx::Result<Vec<UsageRow>> {
        if scopes.is_empty() {
            return Ok(Vec::new());
        }
        let (sql, args) = usage_query(scopes, windows);
        let rows = self.query(&sql, &args).await?;
        rows.iter().filter_map(|r| usage_row(r).transpose()).collect()
    }

    /// Adds the amounts in one statement.
    pub(crate) async fn apply(&mut self, ledger: Ledger, now: i64) -> sqlx::Result<()> {
        self.add_usage(ledger, now, false).await
    }

    /// Whether the bytes of every group stay within their bound with these. The gates are held.
    pub(crate) async fn has_room(&mut self, ledger: &Ledger) -> sqlx::Result<bool> {
        let added: BTreeMap<&str, i64> = ledger
            .0
            .iter()
            .filter(|((_, metric, _), _)| *metric == Metric::Bytes)
            .map(|((scope, _, _), (reserved, committed))| (scope.as_str(), reserved.saturating_add(*committed)))
            .filter(|(_, bytes)| *bytes > 0)
            .collect();
        let scopes = added.keys().map(|scope| (*scope).to_owned()).collect();
        let used = self.usage(&scopes, &[String::new()].into()).await?;
        Ok(added.iter().all(|(scope, bytes)| {
            let row = used.iter().find(|row| row.scope == *scope && row.metric == Metric::Bytes);
            row.map_or(0, UsageRow::total).saturating_add(*bytes) <= MOST_COUNTED
        }))
    }

    /// The same for requests that only read, which go on while writes are paused but are not counted
    /// then. In one statement, because a read costs only that.
    pub(crate) async fn count_reads(&mut self, ledger: Ledger, now: i64) -> sqlx::Result<()> {
        self.add_usage(ledger, now, true).await
    }

    async fn add_usage(&mut self, ledger: Ledger, now: i64, unless_paused: bool) -> sqlx::Result<()> {
        let rows: Vec<_> = ledger.0.iter().filter(|(_, amounts)| **amounts != (0, 0)).collect();
        if rows.is_empty() {
            return Ok(());
        }
        let is_mysql = self.dialect() == Dialect::MySql;
        let values = match unless_paused {
            true => {
                let from = if is_mysql { " FROM DUAL" } else { "" };
                let paused = "(SELECT 1 FROM bucketweave_cursors WHERE namespace = ? AND name = 'meta:fence')";
                let row = format!("SELECT ?, ?, ?, ?, ?, ?{from} WHERE NOT EXISTS {paused}");
                vec![row; rows.len()].join(" UNION ALL ")
            }
            false => format!("VALUES {}", vec!["(?, ?, ?, ?, ?, ?)"; rows.len()].join(", ")),
        };
        let on =
            if is_mysql { "ON DUPLICATE KEY UPDATE" } else { "ON CONFLICT (scope, metric, window_id) DO UPDATE SET" };
        let new = |column: &str| if is_mysql { format!("VALUES({column})") } else { format!("excluded.{column}") };
        let sum = |column: &str| format!("{column} = bucketweave_usage.{column} + {}", new(column));
        let update = format!("{on} {}, {}, updated_at = {}", sum("reserved"), sum("committed"), new("updated_at"));
        let sql = format!(
            "INSERT INTO bucketweave_usage \
             (scope, metric, window_id, reserved, committed, updated_at) {values} {update}"
        );
        let mut args: Vec<Arg<'_>> = Vec::with_capacity(rows.len() * 6);
        for ((scope, metric, window), (reserved, committed)) in rows {
            let values: [Arg<'_>; 6] = [
                scope.into(),
                metric.as_str().into(),
                window.into(),
                (*reserved).into(),
                (*committed).into(),
                now.into(),
            ];
            args.extend(values);
            args.extend(unless_paused.then_some(key("")));
        }
        self.run(&sql, &args).await?;
        Ok(())
    }

    pub(crate) async fn leased(&mut self, now: i64) -> sqlx::Result<BTreeMap<String, i64>> {
        read_counts(&self.query(LEASED_COUNTS, args![now]).await?)
    }

    /// Whether a live route, a version or a replica of any namespace points at the physical key.
    /// The tables count that are there, whatever features the namespace of the caller has.
    pub(crate) async fn is_referenced(&mut self, target_fp: &str, physical_key: &str) -> sqlx::Result<bool> {
        let optional = [("0002_versions", "versions"), ("0003_replicas", "replicas")];
        let there = format!("SELECT id FROM bucketweave_migrations WHERE id IN ({})", marks(optional.len()));
        let applied = self.query(&there, &optional.map(|(migration, _)| migration.into())).await?;
        let applied: Vec<_> = applied.iter().map(|row| row.text(0)).collect::<sqlx::Result<_>>()?;
        let place = "FROM bucketweave_routes WHERE target_fp = ? AND physical_key = ?";
        let mut sql = format!("SELECT 1 {place} AND state = 'live'");
        let mut args = args![target_fp, key(physical_key)].to_vec();
        for (migration, table) in optional {
            if applied.iter().any(|id| id == migration) {
                sql += &format!(" UNION ALL SELECT 1 {}", place.replace("routes", table));
                args.extend(args![target_fp, key(physical_key)]);
            }
        }
        Ok(!self.query(&sql, &args).await?.is_empty())
    }

    /// Whether a restore stopped physical deletion, here or in the whole database.
    pub(crate) async fn deletes_are_paused(&mut self, namespace: &str) -> sqlx::Result<bool> {
        let sql = "SELECT 1 FROM bucketweave_cursors WHERE name = ? AND namespace IN (?, ?)";
        Ok(!self.query(sql, args![RESTORED, key(SHARED), key(namespace)]).await?.is_empty())
    }
}

/// Leased transfers per target fingerprint.
const LEASED_COUNTS: &str = "SELECT target_fp, COUNT(*) FROM bucketweave_transfers \
     WHERE lease_until > ? AND state IN \
     ('reserved', 'transmitting', 'issued', 'verifying', 'uncertain') GROUP BY target_fp";

fn read_counts(rows: &[Row]) -> sqlx::Result<BTreeMap<String, i64>> {
    rows.iter().map(|r| Ok((r.text(0)?, r.int(1)?))).collect()
}

fn cursors_query<'a>(namespace: &'a str, names: &'a [String]) -> (String, Vec<Arg<'a>>) {
    let sql =
        format!("SELECT name, value FROM bucketweave_cursors WHERE namespace = ? AND name IN ({})", marks(names.len()));
    let mut args = vec![key(namespace)];
    args.extend(names.iter().map(Arg::from));
    (sql, args)
}

fn read_pairs(rows: &[Row]) -> sqlx::Result<BTreeMap<String, String>> {
    rows.iter().map(|r| Ok((r.text(0)?, r.text(1)?))).collect()
}

/// Counts and times of the work that is left.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Backlog {
    pub due: i64,
    pub later: i64,
    pub next_due_at: Option<i64>,
}

pub(super) const OPEN_STATES: &str =
    "'reserved', 'transmitting', 'verifying', 'uncertain', 'retryable', 'issued', 'pending'";

impl Db {
    pub(crate) async fn read_route(&self, namespace: &str, logical_key: &str) -> Result<Option<Route>> {
        let sql = format!(
            "SELECT {ROUTE_COLUMNS} FROM bucketweave_routes \
             WHERE namespace = ? AND logical_key = ?"
        );
        let rows = self.query(&sql, args![key(namespace), key(logical_key)]).await?;
        first(&rows, Route::read).map_err(decode)
    }

    async fn transfers(&self, tail: &str, args: &[Arg<'_>]) -> Result<Vec<Transfer>> {
        let sql = format!("SELECT {} FROM bucketweave_transfers WHERE {tail}", transfer_columns());
        let rows = self.query(&sql, args).await?;
        rows.iter().map(Transfer::read).collect::<sqlx::Result<_>>().map_err(decode)
    }

    pub(crate) async fn read_transfer(&self, namespace: &str, id: &str) -> Result<Option<Transfer>> {
        let tail = "id = ? AND namespace = ?";
        Ok(self.transfers(tail, args![id, key(namespace)]).await?.pop())
    }

    pub(crate) async fn transfer_by_token(&self, namespace: &str, idem_key: &str) -> Result<Option<Transfer>> {
        let tail = "namespace = ? AND idem_key = ?";
        Ok(self.transfers(tail, args![key(namespace), idem_key]).await?.pop())
    }

    /// Pending cleanup rows of a generation or of a staging key.
    pub(crate) async fn has_pending_cleanup(&self, transfer: &Transfer) -> Result<bool> {
        let tail = "namespace = ? AND logical_key = ? AND state = 'pending'";
        let args = args![key(&transfer.namespace), key(&transfer.key)];
        Ok(self.transfers(tail, args).await?.iter().any(|row| {
            row.generation == transfer.generation || Some(&row.physical_key) == transfer.staging_key.as_ref()
        }))
    }

    /// Rows in one of the states that are due and not leased, oldest first.
    pub(crate) async fn due(&self, namespace: &str, states: &str, now: i64, limit: i64) -> Result<Vec<Transfer>> {
        let tail = format!(
            "state IN ({states}) AND next_at <= ? AND lease_until <= ? AND namespace = ? \
             ORDER BY next_at, id LIMIT {limit}"
        );
        self.transfers(&tail, args![now, now, key(namespace)]).await
    }

    pub(crate) async fn backlog(&self, namespace: &str, features: &Features, now: i64) -> Result<Backlog> {
        let flag = match self.dialect() {
            Dialect::Postgres => "CASE WHEN next_at <= ? THEN 1::bigint ELSE 0::bigint END",
            _ => "CASE WHEN next_at <= ? THEN 1 ELSE 0 END",
        };
        let mut tables = vec![("transfers", OPEN_STATES)];
        if features.has("jobs") {
            tables.push(("jobs", "'pending'"));
        }
        let mut out = Backlog::default();
        for (table, states) in tables {
            let sql = format!(
                "SELECT {flag}, COUNT(*), MIN(next_at) FROM bucketweave_{table} \
                 WHERE namespace = ? AND state IN ({states}) GROUP BY 1"
            );
            for row in self.query(&sql, args![now, key(namespace)]).await? {
                let read = || Ok((row.int(0)?, row.int(1)?, row.int(2)?));
                let (due, count, next) = read().map_err(decode)?;
                if due == 1 {
                    out.due += count;
                } else {
                    out.later += count;
                    out.next_due_at = Some(out.next_due_at.map_or(next, |known: i64| known.min(next)));
                }
            }
        }
        Ok(out)
    }

    pub(crate) async fn leased(&self, now: i64) -> Result<BTreeMap<String, i64>> {
        read_counts(&self.query(LEASED_COUNTS, args![now]).await?).map_err(decode)
    }

    pub(crate) async fn cursor_values(&self, namespace: &str, names: &[String]) -> Result<BTreeMap<String, String>> {
        let (sql, args) = cursors_query(namespace, names);
        read_pairs(&self.query(&sql, &args).await?).map_err(decode)
    }

    pub(crate) async fn read_usage(
        &self,
        scopes: &BTreeSet<String>,
        windows: &BTreeSet<String>,
    ) -> Result<Vec<UsageRow>> {
        if scopes.is_empty() {
            return Ok(Vec::new());
        }
        let (sql, args) = usage_query(scopes, windows);
        let rows = self.query(&sql, &args).await?;
        rows.iter().filter_map(|r| usage_row(r).transpose()).collect::<sqlx::Result<_>>().map_err(decode)
    }

    /// Live routes from `from` (inclusive) or past `after`, in byte order.
    pub(crate) async fn live_routes(
        &self,
        namespace: &str,
        from: &str,
        after: Option<&str>,
        limit: usize,
    ) -> Result<Vec<Route>> {
        let (compare, bound) = match after {
            Some(after) if after >= from => (">", after),
            _ => (">=", from),
        };
        let sql = format!(
            "SELECT {ROUTE_COLUMNS} FROM bucketweave_routes \
             WHERE namespace = ? AND logical_key {compare} ? AND state = 'live' \
             ORDER BY logical_key LIMIT {limit}"
        );
        let rows = self.query(&sql, args![key(namespace), key(bound)]).await?;
        rows.iter().map(Route::read).collect::<sqlx::Result<_>>().map_err(decode)
    }

    fn sum(&self, column: &str) -> String {
        let kind = match self.dialect() {
            Dialect::MySql => "SIGNED",
            _ => "BIGINT",
        };
        format!("CAST(COALESCE(SUM({column}), 0) AS {kind})")
    }

    /// Live objects and their logical bytes.
    pub(crate) async fn live_totals(&self, namespace: &str) -> Result<(i64, i64)> {
        let sql = format!(
            "SELECT COUNT(*), {} FROM bucketweave_routes WHERE namespace = ? AND state = 'live'",
            self.sum("size")
        );
        let rows = self.query(&sql, args![key(namespace)]).await?;
        let read = |row: &Row| Ok((row.int(0)?, row.int(1)?));
        Ok(first(&rows, read).map_err(decode)?.unwrap_or_default())
    }

    /// Bytes waiting for deletion and the age of the oldest open work.
    pub(crate) async fn pending_totals(&self, namespace: &str) -> Result<(i64, Option<i64>)> {
        let sql = format!(
            "SELECT {} FROM bucketweave_transfers WHERE namespace = ? AND state = 'pending'",
            self.sum("stored_size")
        );
        let rows = self.query(&sql, args![key(namespace)]).await?;
        let bytes = first(&rows, |row| row.int(0)).map_err(decode)?;
        let sql = format!(
            "SELECT MIN(created_at) FROM bucketweave_transfers \
             WHERE namespace = ? AND state IN ({OPEN_STATES})"
        );
        let rows = self.query(&sql, args![key(namespace)]).await?;
        let oldest = first(&rows, |row| row.opt_int(0)).map_err(decode)?;
        Ok((bytes.unwrap_or(0), oldest.flatten()))
    }

    /// Whether any namespace has bytes on the target, or had and still has to delete them.
    #[cfg(all(feature = "fs", unix))]
    pub(crate) async fn holds_anything(&self, target_fp: &str) -> Result<bool> {
        let tables = super::transact!(self, tx => { Ok(tx.present_tables().await?) })?;
        let mut asked = Vec::new();
        for (table, condition) in [
            ("routes", "state = 'live'"),
            ("transfers", "kind = 'cleanup' AND state = 'pending'"),
            ("versions", "kind = 'object'"),
            // Such a row is made before the first byte is sent.
            ("replicas", "state <> 'writing'"),
        ] {
            if tables.iter().any(|known| known.short() == table) {
                asked.push(format!("EXISTS (SELECT 1 FROM bucketweave_{table} WHERE target_fp = ? AND {condition})"));
            }
        }
        let sql = format!("SELECT 1 FROM bucketweave_migrations WHERE {} LIMIT 1", asked.join(" OR "));
        Ok(!self.query(&sql, &vec![target_fp.into(); asked.len()]).await?.is_empty())
    }

    /// Milliseconds since the epoch by the clock of a server, or `None` for SQLite.
    pub(crate) async fn server_time(&self) -> Result<Option<i64>> {
        let sql = match self.dialect() {
            Dialect::Sqlite => return Ok(None),
            Dialect::Postgres => "SELECT CAST(EXTRACT(EPOCH FROM clock_timestamp()) * 1000 AS BIGINT)",
            Dialect::MySql => "SELECT TIMESTAMPDIFF(MICROSECOND, '1970-01-01', UTC_TIMESTAMP(6)) DIV 1000",
        };
        let rows = self.query(sql, &[]).await?;
        first(&rows, |row| row.int(0)).map_err(decode)
    }

    pub(crate) async fn applied_migrations(&self) -> Result<Vec<String>> {
        let sql = "SELECT id FROM bucketweave_migrations ORDER BY id";
        let rows = self.query(sql, &[]).await?;
        rows.iter().map(|row| row.text(0)).collect::<sqlx::Result<_>>().map_err(decode)
    }
}

impl Tx {
    /// Removes rows whose time to be kept is over. Returns how many.
    pub(crate) async fn prune(
        &mut self,
        namespace: &str,
        features: &Features,
        now: i64,
        limit: i64,
    ) -> sqlx::Result<u64> {
        let old = self
            .query(
                &format!(
                    "SELECT id FROM bucketweave_transfers WHERE state IN \
                     ('committed', 'superseded', 'rejected', 'expired', 'aborted', 'done') \
                     AND next_at <= ? AND namespace = ? ORDER BY next_at LIMIT {limit}"
                ),
                args![now, key(namespace)],
            )
            .await?;
        let ids = old.iter().map(|row| row.text(0)).collect::<sqlx::Result<Vec<_>>>()?;
        let mut removed = 0;
        if !ids.is_empty() {
            let sql = format!("DELETE FROM bucketweave_transfers WHERE id IN ({})", marks(ids.len()));
            let args: Vec<_> = ids.iter().map(Arg::from).collect();
            removed += self.run(&sql, &args).await?;
        }
        // Without its tombstone the revisions of a key would begin again and meet the old versions.
        let versions = match features.has("versions") {
            true => {
                "AND NOT EXISTS (SELECT 1 FROM bucketweave_versions v \
                 WHERE v.namespace = r.namespace AND v.logical_key = r.logical_key)"
            }
            false => "",
        };
        let keys = self
            .query(
                &format!(
                    "SELECT logical_key FROM bucketweave_routes r \
                     WHERE namespace = ? AND state = 'deleted' AND updated_at <= ? \
                     AND NOT EXISTS (SELECT 1 FROM bucketweave_transfers t \
                       WHERE t.namespace = r.namespace AND t.logical_key = r.logical_key \
                       AND t.state IN ({OPEN_STATES})) {versions} \
                     ORDER BY updated_at LIMIT {limit}"
                ),
                args![key(namespace), now - 30 * crate::domain::limits::DAY_MS],
            )
            .await?;
        for row in &keys {
            removed += self
                .run(
                    "DELETE FROM bucketweave_routes \
                     WHERE namespace = ? AND logical_key = ? AND state = 'deleted'",
                    args![key(namespace), key(&row.text(0)?)],
                )
                .await?;
        }
        // Stored window ids hold the date they begin with, so text order is time order.
        let day = crate::domain::limits::Window::Day.stored_id(now - 400 * crate::domain::limits::DAY_MS);
        let day = &day[2..];
        for (kind, bound) in [("d:", day), ("c:", day), ("m:", &day[..7])] {
            // Looked up without locks first: a DELETE by range would also lock rows in use.
            let old = self
                .query(
                    "SELECT scope, metric, window_id FROM bucketweave_usage \
                     WHERE window_id >= ? AND window_id < ? AND reserved = 0",
                    args![kind, &format!("{kind}{bound}")],
                )
                .await?;
            for row in &old {
                let (scope, metric, window) = (row.text(0)?, row.text(1)?, row.text(2)?);
                removed += self
                    .run(
                        "DELETE FROM bucketweave_usage WHERE scope = ? AND metric = ? AND window_id = ?",
                        args![&scope, &metric, &window],
                    )
                    .await?;
            }
        }
        if features.has("parts") {
            removed += self
                .run(
                    "DELETE FROM bucketweave_parts WHERE NOT EXISTS \
                     (SELECT 1 FROM bucketweave_transfers t WHERE t.id = bucketweave_parts.transfer_id)",
                    &[],
                )
                .await?;
        }
        if features.has("jobs") {
            removed += self
                .run(
                    "DELETE FROM bucketweave_jobs \
                     WHERE namespace = ? AND state IN ('done', 'cancelled') AND next_at <= ?",
                    args![key(namespace), now],
                )
                .await?;
        }
        Ok(removed)
    }
}
