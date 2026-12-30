//! Moving the whole catalog to another database, and back (EXTENSIONS section 9).

use super::journal::{AUDIT, admin_change};
use super::maintenance::later;
use crate::catalog::dump::PAGE;
use crate::catalog::{Database, Db, Fail, Tx, TxFailed, applied_ids, args, features_of, key, prepare, transact};
use crate::contract::Table;
use crate::domain::audit::{Document, details_text};
use crate::domain::json::canonical;
use crate::domain::names::random_id;
use crate::domain::snapshot::row_line;
use crate::engine::{Access, Call, Engine, SHARED, WRITE_FENCE};
use crate::error::{Code, Error, Result};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::Instant;

const CUTOVER: &str = "meta:cutover";
const TRANSFER: &str = "transfer-database";
const POSITION: &str = "meta:copy";
const ROUNDS: usize = 3;
const POLL_MS: i64 = 250;
const LONGEST: Duration = Duration::from_secs(24 * 60 * 60);

type Tables = Vec<&'static Table>;
type Counts<'a> = &'a (dyn Fn(&str, &Document) -> bool + Sync);

/// What shows that somebody has worked with a database: all but its locks and the turns of the
/// placement.
fn is_trace(table: &str, row: &Document) -> bool {
    let field = |name: &str| row.get(name).map_or("", String::as_str);
    match table {
        "usage" => field("reserved") != "0" || field("committed") != "0",
        "cursors" => field("name").starts_with("meta:"),
        _ => true,
    }
}

/// Whether the audit of the other database goes on after the one here, or has only the row of the
/// move itself more.
async fn is_only_moved(call: &Call, own: &Db, other: &Db) -> Result<bool> {
    let name = [AUDIT.to_owned()];
    let end = |mut found: BTreeMap<String, String>| found.remove(AUDIT).unwrap_or_default();
    let here = end(own.cursor_values(call.namespace(), &name).await?);
    let there = end(other.cursor_values(call.namespace(), &name).await?);
    if here == there {
        return Ok(true);
    }
    let (seq, hash) = here.split_once(':').unwrap_or(("0", ""));
    let next = seq.parse::<i64>().unwrap_or(0) + 1;
    if there.split_once(':').is_none_or(|(seq, _)| seq != next.to_string()) {
        return Ok(false);
    }
    let sql = "SELECT 1 FROM bucketweave_audit WHERE namespace = ? AND seq = ? AND prev_hash = ? AND details = ?";
    let details = details_text(admin_change(TRANSFER).details, None);
    Ok(!other.query(sql, args![key(call.namespace()), next, hash, details.as_str()]).await?.is_empty())
}

/// Result of a move.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct Relocated {
    /// Rows copied by this call, by table.
    pub tables: BTreeMap<String, u64>,
    /// Whether an earlier call had begun it.
    pub resumed: bool,
}

/// How far a copy has come.
#[derive(Deserialize)]
struct Place {
    table: String,
    after: Vec<String>,
}

async fn marks(db: &Db) -> Result<BTreeMap<String, String>> {
    Ok(transact!(db, tx => {
        if applied_ids(&mut tx).await?.is_empty() {
            return Ok(BTreeMap::new());
        }
        Ok(tx.cursors(SHARED, &[WRITE_FENCE, CUTOVER, POSITION].map(str::to_owned)).await?)
    })?)
}

async fn tables_of(db: &Db) -> Result<Tables> {
    Ok(transact!(db, tx => { Ok(tx.present_tables().await?) })?)
}

async fn set(engine: &Engine, db: &Db, name: &str, value: &str) -> Result<()> {
    Ok(transact!(db, tx => { Ok(tx.put_cursor(SHARED, name, value, engine.now()).await?) })?)
}

async fn remove(db: &Db, names: &[&str]) -> Result<()> {
    Ok(transact!(db, tx => {
        for name in names {
            tx.remove_cursor(SHARED, name).await?;
        }
        Ok(())
    })?)
}

async fn wipe(db: &Db, tables: &[&Table]) -> Result<()> {
    Ok(transact!(db, tx => {
        for table in tables {
            tx.clear_table(table).await?;
        }
        Ok(tx.remove_cursor(SHARED, POSITION).await?)
    })?)
}

/// Whether every table has only what opening a client leaves behind.
async fn is_unused(db: &Db, tables: &[&Table]) -> Result<bool> {
    Ok(transact!(db, tx => {
        for table in tables {
            let sql = match table.short() {
                "cursors" => {
                    "SELECT 1 FROM bucketweave_cursors WHERE name NOT LIKE 'meta:target:%' \
                     AND name NOT LIKE 'meta:group:%' AND name NOT LIKE 'meta:scope:%' AND name NOT LIKE 'meta:place:%' LIMIT 1"
                }
                "usage" => "SELECT 1 FROM bucketweave_usage WHERE reserved <> 0 OR committed <> 0 LIMIT 1",
                _ => {
                    if !tx.is_table_empty(table, None).await? {
                        return Ok(false);
                    }
                    continue;
                }
            };
            if !tx.query(sql, &[]).await?.is_empty() {
                return Ok(false);
            }
        }
        Ok(true)
    })?)
}

/// Waits for whoever began before the pause: first for open transactions, then for leases.
async fn drain_writers(engine: &Engine, call: &Call, db: &Db, wait: Duration) -> Result<()> {
    let hint = "an operation still runs: writes go on, try again later";
    let busy = |_| Error::detail(Code::InProgress, hint);
    let until = later(wait);
    db.wait_for_writers(until.min(call.deadline)).await.map_err(busy)?;
    let mut tables = tables_of(db).await?;
    tables.retain(|table| table.columns.iter().any(|column| column.name == "lease_until"));
    let mut waited = 0;
    loop {
        let mut leased = false;
        for table in &tables {
            let sql = format!("SELECT 1 FROM {} WHERE lease_until > ? LIMIT 1", table.name);
            leased |= !db.query(&sql, args![engine.now()]).await?.is_empty();
        }
        if !leased {
            return Ok(());
        }
        // By both clocks, as an injected one need not stand for real time.
        if call.is_over() || Instant::now() >= until || i128::from(waited) >= wait.as_millis() as i128 {
            return Err(Error::detail(Code::InProgress, hint));
        }
        engine.sleep(POLL_MS).await;
        waited += POLL_MS;
    }
}

async fn copy(
    engine: &Engine,
    call: &Call,
    source: &Db,
    target: &Db,
    tables: &[&Table],
) -> Result<BTreeMap<String, u64>> {
    let mark = marks(target).await?.remove(POSITION);
    let begun: Option<Place> = mark
        .map(|mark| serde_json::from_str(&mark))
        .transpose()
        .map_err(|error| Error::new(Code::CatalogUnavailable).with_native(Some(Box::new(error))))?;
    let mut counts = BTreeMap::new();
    let first = begun.as_ref().and_then(|place| tables.iter().position(|table| table.short() == place.table));
    for (index, table) in tables.iter().enumerate().skip(first.unwrap_or(0)) {
        let after = begun.as_ref().filter(|_| first == Some(index)).map(|place| place.after.clone());
        counts.insert(table.short().to_owned(), copy_table(engine, call, source, target, table, after).await?);
    }
    Ok(counts)
}

/// Every page goes in together with its position.
async fn copy_table(
    engine: &Engine,
    call: &Call,
    source: &Db,
    target: &Db,
    table: &Table,
    mut after: Option<Vec<String>>,
) -> Result<u64> {
    let mut count = 0;
    loop {
        if call.is_over() {
            return Err(Error::new(Code::Timeout));
        }
        let rows = transact!(source, tx => { Ok(tx.page(table, after.as_deref(), None, PAGE).await?) })?;
        let last = rows.last().map(|row| table.position(row));
        if last.is_none() && after.is_some() {
            return Ok(count);
        }
        let position = last.unwrap_or_default();
        let place = canonical(&json!({ "after": position, "table": table.short() }));
        let done = transact!(target, tx => {
            for row in &rows {
                if !tx.add_row(table, row).await? {
                    let what = format!("a row of {} exists in the target already", table.short());
                    return Err(Error::detail(Code::Conflict, what).into());
                }
            }
            Ok(tx.put_cursor(SHARED, POSITION, &place, engine.now()).await?)
        });
        match done {
            Ok(()) => {}
            Err(TxFailed { unknown: true, error }) => {
                if marks(target).await?.get(POSITION) != Some(&place) {
                    return Err(error);
                }
            }
            Err(failed) => return Err(failed.error),
        }
        engine.checkpoint("copied-page").await;
        count += rows.len() as u64;
        if rows.is_empty() {
            return Ok(count);
        }
        after = Some(position);
    }
}

/// `counts`: whether a row of a table is compared.
async fn digest(call: &Call, db: &Db, table: &Table, counts: Counts<'_>) -> Result<Vec<u8>> {
    let mut tx = db.begin_read().await?;
    let read = async {
        let mut digest = Sha256::new();
        let mut after: Option<Vec<String>> = None;
        loop {
            let rows = tx.page(table, after.as_deref(), None, PAGE).await?;
            let Some(last) = rows.last() else { return Ok(digest.finalize().to_vec()) };
            after = Some(table.position(last));
            let compared = rows.iter().filter(|row| counts(table.short(), row));
            compared.for_each(|row| digest.update(row_line(table.short(), row)));
        }
    };
    let late = |_| Err(Error::new(Code::Timeout).into());
    let read = tokio::time::timeout_at(call.deadline, read).await.unwrap_or_else(late);
    Ok(db.finish(tx, read).await?)
}

async fn differing(call: &Call, one: &Db, other: &Db, tables: &[&'static Table], counts: Counts<'_>) -> Result<Tables> {
    let mut out = Vec::new();
    for table in tables {
        if digest(call, one, table, counts).await? != digest(call, other, table, counts).await? {
            out.push(*table);
        }
    }
    Ok(out)
}

/// Compares every table, and copies one again that a straggler has changed since.
async fn settle_differences(
    engine: &Engine,
    call: &Call,
    source: &Db,
    target: &Db,
    tables: &[&'static Table],
) -> Result<()> {
    for _ in 0..ROUNDS {
        let different = differing(call, source, target, tables, &|_, _| true).await?;
        if different.is_empty() {
            return Ok(());
        }
        for table in different {
            transact!(target, tx => { Ok(tx.clear_table(table).await?) })?;
            copy_table(engine, call, source, target, table, None).await?;
        }
    }
    Err(Error::detail(Code::Integrity, "the copy differs from the source: writes go on there"))
}

/// Moving the catalog to another database, for example from SQLite to Postgres. The objects stay
/// where they are.
pub struct Relocation<'a> {
    pub(crate) engine: &'a Arc<Engine>,
    pub(crate) access: &'a Option<Arc<Access>>,
}

impl Relocation<'_> {
    async fn begin(&self, other: &Database) -> Result<(Call, Db)> {
        let mut call = self.engine.begin(self.access)?;
        self.engine.authorize(&call, "admin", None).await?;
        // The others may hold their leases for longer than an operation takes, and the catalog can be large.
        call.deadline = later(LONGEST);
        let db = Db::open(other, false, self.engine.random.clone()).await?;
        Ok((call, db))
    }

    /// Copies everything to an empty database and closes this one for writes, for good. Then open
    /// your clients on the new one.
    ///
    /// Writes to this database, of all its clients, fail with `CATALOG_UNAVAILABLE` from the
    /// beginning; reads go on. `wait` is for the operations that run: `IN_PROGRESS` when they do not
    /// end in time, and writes are possible again. After a crash, a timeout or a lost connection call
    /// it again: it goes on where it was.
    pub async fn transfer(&self, to: &Database, wait: Duration) -> Result<Relocated> {
        let (call, target) = self.begin(to).await?;
        let done = self.transfer_to(&call, &target, wait).await;
        target.close().await;
        done
    }

    async fn transfer_to(&self, call: &Call, target: &Db, wait: Duration) -> Result<Relocated> {
        let engine = self.engine;
        let source = &engine.db;
        let conflict = |what| Err(Error::detail(Code::Conflict, what));
        let applied = transact!(source, tx => { Ok(applied_ids(&mut tx).await?) })?;
        prepare(target, &features_of(&applied), true, engine.now()).await?;
        let tables = tables_of(source).await?;
        let (here, there) = (marks(source).await?, marks(target).await?);
        if here.contains_key(CUTOVER) {
            return conflict("this database was moved already");
        }
        let token = here.get(WRITE_FENCE).cloned();
        if let Some(cutover) = there.get(CUTOVER) {
            if token.as_ref() != Some(cutover) {
                return conflict("the target was the target of another move");
            }
            // Only this was missing.
            self.cut_over(target, cutover).await?;
            return Ok(Relocated { resumed: true, ..Relocated::default() });
        }
        if there.contains_key(WRITE_FENCE) {
            return conflict("the target is itself being moved");
        }
        let resumed = token.is_some() && there.contains_key(POSITION);
        if !resumed {
            if there.contains_key(POSITION) {
                // Left by a move that was given up.
                wipe(target, &tables).await?;
            } else if !is_unused(target, &tables).await? {
                return conflict("the target is not empty");
            }
        }
        let token = match token {
            Some(token) => token,
            None => {
                let token = random_id();
                set(engine, source, WRITE_FENCE, &token).await?;
                token
            }
        };
        let copied = async {
            drain_writers(engine, call, source, wait).await?;
            if !resumed {
                wipe(target, &tables).await?;
            }
            let counts = copy(engine, call, source, target, &tables).await?;
            settle_differences(engine, call, source, target, &tables).await?;
            Ok(counts)
        };
        let counts = match copied.await {
            Ok(counts) => counts,
            Err(error) => {
                let error: Error = error;
                // A database that is away, or a deadline, leaves a move that goes on with the next
                // call.
                if !matches!(error.code(), Code::CatalogUnavailable | Code::Timeout) {
                    remove(source, &[WRITE_FENCE]).await?;
                }
                return Err(error);
            }
        };
        transact!(target, tx => {
            tx.remove_cursor(SHARED, POSITION).await?;
            tx.put_cursor(SHARED, CUTOVER, &token, engine.now()).await?;
            engine.audit_move(&mut tx, call, TRANSFER).await
        })?;
        engine.checkpoint("moved").await;
        self.cut_over(target, &token).await?;
        Ok(Relocated { tables: counts, resumed })
    }

    /// The last step, only while the pause is still the one of this move: somebody may have given it
    /// up meanwhile.
    async fn cut_over(&self, target: &Db, token: &str) -> Result<()> {
        let now = self.engine.now();
        let cut = transact!(&self.engine.db, tx => {
            if tx.lock_cursor(SHARED, WRITE_FENCE, now).await? != token {
                return Err(Error::detail(Code::Conflict, "the move was given up").into());
            }
            Ok(tx.put_cursor(SHARED, CUTOVER, token, now).await?)
        });
        match cut {
            Ok(()) => Ok(()),
            Err(failed) if failed.error.code() == Code::Conflict => {
                remove(target, &[CUTOVER]).await?;
                Err(failed.error)
            }
            Err(failed) => Err(failed.error),
        }
    }

    /// Ends a move that never came to its end, so that nobody can have used the other database.
    async fn give_up(&self, call: &Call) -> Result<()> {
        let now = self.engine.now();
        Ok(transact!(&self.engine.db, tx => {
            tx.lock_cursor(SHARED, WRITE_FENCE, now).await?;
            if tx.cursors(SHARED, &[CUTOVER.to_owned()]).await?.contains_key(CUTOVER) {
                return Err(Error::detail(Code::Conflict, "the move came to its end meanwhile").into());
            }
            tx.remove_cursor(SHARED, WRITE_FENCE).await?;
            self.engine.audit_move(&mut tx, call, "rollback-transfer").await
        })?)
    }

    /// Goes back to this database after [`Relocation::transfer`], with what was written to the other
    /// one since. The other one is closed for writes. `None` when nothing was written there.
    pub async fn rollback(&self, from: &Database, wait: Duration) -> Result<Option<Relocated>> {
        let (call, other) = self.begin(from).await?;
        let done = self.rollback_from(&call, &other, wait).await;
        other.close().await;
        done
    }

    async fn rollback_from(&self, call: &Call, other: &Db, wait: Duration) -> Result<Option<Relocated>> {
        let engine = self.engine;
        let own = &engine.db;
        let (here, there) = (marks(own).await?, marks(other).await?);
        let conflict = |what| Err(Error::detail(Code::Conflict, what));
        let (cutover, token) = match (there.get(CUTOVER), here.get(WRITE_FENCE)) {
            (Some(cutover), Some(token)) => (cutover, token),
            (_, Some(_)) if !here.contains_key(CUTOVER) => {
                self.give_up(call).await?;
                return Ok(None);
            }
            _ => return conflict("nothing was moved from here to there"),
        };
        if cutover != token {
            return conflict("the other database belongs to another move");
        }
        let tables = tables_of(other).await?;
        if !there.contains_key(WRITE_FENCE) {
            set(engine, other, WRITE_FENCE, token).await?;
        }
        if let Err(error) = drain_writers(engine, call, other, wait).await {
            remove(other, &[WRITE_FENCE]).await?;
            return Err(error);
        }
        let applied = transact!(other, tx => { Ok(applied_ids(&mut tx).await?) })?;
        prepare(own, &features_of(&applied), true, engine.now()).await?;
        let resumed = here.contains_key(POSITION);
        let mut report = None;
        let is_written = |table: &str, row: &Document| {
            let is = |column: &str, value: &str| row.get(column).is_some_and(|found| found == value);
            let is_audit = table == "audit" || (table == "cursors" && is("name", AUDIT));
            is_trace(table, row) && !(is_audit && is("namespace", call.namespace()))
        };
        if resumed
            || !is_only_moved(call, own, other).await?
            || !differing(call, own, other, &tables, &is_written).await?.is_empty()
        {
            if !resumed {
                wipe(own, &tables).await?;
            }
            let counts = copy(engine, call, other, own, &tables).await?;
            settle_differences(engine, call, other, own, &tables).await?;
            report = Some(Relocated { tables: counts, resumed });
        }
        transact!(own, tx => {
            for name in [WRITE_FENCE, CUTOVER, POSITION] {
                tx.remove_cursor(SHARED, name).await?;
            }
            engine.audit_move(&mut tx, call, "rollback-transfer").await
        })?;
        Ok(report)
    }
}

impl Engine {
    /// In the chain of the database that goes on, which need not be the one of this engine.
    async fn audit_move(&self, tx: &mut Tx, call: &Call, change: &'static str) -> std::result::Result<(), Fail> {
        let features = self.check_writable(tx, call.namespace()).await?;
        Ok(self.journal(tx, call, &features, admin_change(change), self.now()).await?)
    }
}
