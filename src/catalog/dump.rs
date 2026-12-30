//! Whole tables as rows of plain text, for snapshots and for moving to another database. Driven by
//! `tables.json`.

use super::db::{Arg, Db, Dialect, Fail, Pool, Tx, bounded, key};
use super::migrate::applied_ids;
use crate::contract::{TABLES, Table};
use crate::domain::audit::Document;
use crate::domain::snapshot;
use std::sync::LazyLock;
use std::time::Duration;
use tokio::time::Instant;

/// Small in tests, so that they go through more than one page.
pub(crate) const PAGE: usize = if cfg!(test) { 2 } else { 500 };

/// The tables of a snapshot, in its order.
static ORDERED: LazyLock<Vec<&'static Table>> = LazyLock::new(|| {
    let find = |name: &&str| TABLES.iter().find(|table| table.short() == *name).expect("tables.json has every table");
    snapshot::TABLES.iter().map(find).collect()
});

fn marks(count: usize) -> String {
    vec!["?"; count].join(", ")
}

impl Table {
    /// The primary key of a row, by which pages go on.
    pub(crate) fn position(&self, row: &Document) -> Vec<String> {
        self.primary_key.iter().map(|name| row.get(name).cloned().unwrap_or_default()).collect()
    }

    /// `None` for a value that does not fit its column.
    fn arg<'a>(&self, column: &str, value: Option<&'a str>) -> Option<Arg<'a>> {
        let column = self.columns.iter().find(|known| known.name == column)?;
        Some(match column.kind.as_str() {
            "int64" => Arg::Int(value.map(str::parse).transpose().ok()?),
            "bytes-key" => Arg::Key(value),
            _ => Arg::Text(value),
        })
    }

    /// The row in the order of the columns. `None` when it does not fit the table.
    fn args<'a>(&self, row: &'a Document) -> Option<Vec<Arg<'a>>> {
        let all_known = row.keys().all(|name| self.columns.iter().any(|column| column.name == *name));
        let complete = |name: &str, nullable: bool| nullable || row.contains_key(name);
        if !all_known || !self.columns.iter().all(|column| complete(&column.name, column.nullable)) {
            return None;
        }
        self.columns.iter().map(|column| self.arg(&column.name, row.get(&column.name).map(String::as_str))).collect()
    }

    #[cfg(feature = "backup")]
    pub(crate) fn fits(&self, row: &Document) -> bool {
        self.args(row).is_some()
    }

    pub(crate) fn column_list(&self) -> String {
        self.columns.iter().map(|column| column.name.as_str()).collect::<Vec<_>>().join(", ")
    }
}

/// What a snapshot takes of a table.
fn scope<'a>(table: &Table, namespace: Option<&'a str>) -> (String, Vec<Arg<'a>>) {
    let (mut sql, mut args) = ("1 = 1".to_owned(), Vec::new());
    if table.short() == "cursors" {
        sql = format!("name NOT IN ({})", marks(snapshot::LEFT_OUT.len()));
        args.extend(snapshot::LEFT_OUT.map(Arg::from));
    }
    if let Some(namespace) = namespace {
        sql += match table.short() {
            "parts" => " AND transfer_id IN (SELECT id FROM bucketweave_transfers WHERE namespace = ?)",
            _ => " AND namespace = ?",
        };
        args.push(key(namespace));
    }
    (sql, args)
}

impl Tx {
    /// The tables that this database has.
    pub(crate) async fn present_tables(&mut self) -> sqlx::Result<Vec<&'static Table>> {
        let applied = applied_ids(self).await?;
        Ok(ORDERED.iter().copied().filter(|table| applied.contains(&table.migration)).collect())
    }

    /// Rows in the order of the primary key, those behind `after`.
    pub(crate) async fn page(
        &mut self,
        table: &Table,
        after: Option<&[String]>,
        namespace: Option<&str>,
        limit: usize,
    ) -> sqlx::Result<Vec<Document>> {
        let (mut sql, mut args) = scope(table, namespace);
        if let Some(after) = after.filter(|after| !after.is_empty()) {
            let names = &table.primary_key;
            let given: Option<Vec<_>> =
                names.iter().zip(after).map(|(name, value)| table.arg(name, Some(value))).collect();
            let given = given.ok_or_else(|| sqlx::Error::Protocol("a position does not fit its table".to_owned()))?;
            // Spelled out, because MySQL finds no index range for (a, b) > (x, y).
            let mut parts = Vec::new();
            args.push(given[0]);
            for (index, name) in names.iter().enumerate() {
                let same: String = names[..index].iter().map(|before| format!("{before} = ? AND ")).collect();
                parts.push(format!("({same}{name} > ?)"));
                args.extend(&given[..=index]);
            }
            sql += &format!(" AND {} >= ? AND ({})", names[0], parts.join(" OR "));
        }
        let sql = format!(
            "SELECT {} FROM {} WHERE {sql} ORDER BY {} LIMIT {limit}",
            table.column_list(),
            table.name,
            table.primary_key.join(", ")
        );
        let rows = self.query(&sql, &args).await?;
        let read = |row: &super::Row| {
            let mut out = Document::new();
            for (index, column) in table.columns.iter().enumerate() {
                let value = match column.kind.as_str() {
                    "int64" => row.opt_int(index)?.map(|value| value.to_string()),
                    _ => row.opt_text(index)?,
                };
                out.extend(value.map(|value| (column.name.clone(), value)));
            }
            Ok(out)
        };
        rows.iter().map(read).collect()
    }

    /// `false` when a row with one of its unique keys exists. The row has to fit.
    pub(crate) async fn add_row(&mut self, table: &Table, row: &Document) -> sqlx::Result<bool> {
        let args = table.args(row).ok_or_else(|| sqlx::Error::Protocol("a row does not fit its table".to_owned()))?;
        let sql = format!("INSERT INTO {} ({}) VALUES ({})", table.name, table.column_list(), marks(args.len()));
        self.insert_new(&sql, &args).await
    }

    pub(crate) async fn is_table_empty(&mut self, table: &Table, namespace: Option<&str>) -> sqlx::Result<bool> {
        Ok(self.page(table, None, namespace, 1).await?.is_empty())
    }

    pub(crate) async fn clear_table(&mut self, table: &Table) -> sqlx::Result<()> {
        let (scope, args) = scope(table, None);
        self.run(&format!("DELETE FROM {} WHERE {scope}", table.name), &args).await?;
        Ok(())
    }
}

impl Db {
    /// A transaction that sees the database as it is now until its end. For reading, and without a
    /// limit of time.
    pub(crate) async fn begin_read(&self) -> std::result::Result<Tx, Fail> {
        Ok(match &self.pool {
            #[cfg(feature = "sqlite")]
            Pool::Sqlite(pool) => Tx::Sqlite(pool.begin_with("BEGIN").await?),
            #[cfg(feature = "postgres")]
            Pool::Postgres(pool) => {
                Tx::Postgres(pool.begin_with("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY").await?)
            }
            #[cfg(feature = "mysql")]
            Pool::MySql(pool) => {
                let isolation = "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ";
                Tx::MySql(super::mysql::Guarded::begin(pool, isolation, false).await?)
            }
        })
    }
}

impl Db {
    /// Returns when every transaction has ended that may have written before now, or fails when one
    /// is still open at `until`.
    ///
    /// Everybody who comes later, readers too, stands behind a lock that waits. So each try waits only
    /// for a second. None is cut off from here, because the server would go on waiting for its lock.
    pub(crate) async fn wait_for_writers(&self, until: Instant) -> crate::Result<()> {
        // One table after the other, so that nobody who holds one waits for another in a circle.
        // Weaker modes do not wait for a writer that has only locked rows so far, and these not for one
        // that has read the pause and nothing else: so nobody may even read the table that it is in.
        let mut locks = vec![Vec::new()];
        if self.dialect() == Dialect::Postgres {
            let mut tx = self.begin().await?;
            let tables = tx.present_tables().await.map_err(Fail::from);
            let tables = self.finish(tx, tables).await?;
            let lock = |table: &&Table| {
                let mode = if table.short() == "cursors" { "ACCESS EXCLUSIVE" } else { "EXCLUSIVE" };
                vec!["SET LOCAL lock_timeout = '1s'".to_owned(), format!("LOCK TABLE {} IN {mode} MODE", table.name)]
            };
            locks = tables.iter().map(lock).collect();
        }
        for commands in locks {
            loop {
                match self.lock_once(&commands).await {
                    Err(Fail::Busy(_)) if Instant::now() < until => {
                        tokio::time::sleep(Duration::from_millis(100)).await
                    }
                    done => break done?,
                }
            }
        }
        Ok(())
    }

    async fn lock_once(&self, commands: &[String]) -> std::result::Result<(), Fail> {
        // On SQLite the transaction itself is the one write lock.
        let mut tx = self.begin_on(true).await?;
        let locked = bounded(async {
            if tx.dialect() == Dialect::MySql {
                let tables = tx.present_tables().await?;
                let names: Vec<_> = tables
                    .iter()
                    .map(|table| {
                        format!("{} {}", table.name, if table.short() == "cursors" { "WRITE" } else { "READ" })
                    })
                    .collect();
                tx.command("SET SESSION lock_wait_timeout = 1").await?;
                tx.command(&format!("LOCK TABLES {}", names.join(", "))).await?;
                tx.command("UNLOCK TABLES").await?;
            }
            for command in commands {
                tx.command(command).await?;
            }
            Ok(())
        })
        .await;
        self.finish(tx, locked).await
    }
}

/// `SUM` gives a decimal on Postgres and MySQL.
pub(crate) fn sum(dialect: Dialect, column: &str) -> String {
    let kind = if dialect == Dialect::MySql { "SIGNED" } else { "BIGINT" };
    format!("CAST(COALESCE(SUM({column}), 0) AS {kind})")
}
