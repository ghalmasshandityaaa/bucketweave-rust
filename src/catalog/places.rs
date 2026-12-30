//! Which physical keys of a bucket are in use, whatever managed prefix they were stored under
//! (EXTENSIONS section 11).

use super::db::{Arg, Dialect, Fail, Tx, args, key};
use super::records::Reads;
use super::repo::{OPEN_STATES, marks};
use crate::engine::{PLACE, SHARED};
use std::collections::{BTreeMap, BTreeSet};

/// Targets to ask for in one statement.
const MANY: usize = 500;

/// Those of the keys that a row of any namespace has, on a target with this place or on one whose
/// place nobody recorded.
pub(crate) async fn taken_keys(
    on: &mut impl Reads,
    dialect: Dialect,
    place: &str,
    keys: &[&str],
) -> Result<BTreeSet<String>, Fail> {
    if keys.is_empty() {
        return Ok(BTreeSet::new());
    }
    let there = "SELECT id FROM bucketweave_migrations WHERE id IN ('0002_versions', '0003_replicas')";
    let there: BTreeSet<_> = texts(on, there, &[]).await?;
    let mut tables = vec!["routes", "transfers"];
    tables.extend(there.iter().filter_map(|id| id.split_once('_')).map(|(_, table)| table));

    let sql = "SELECT name, value FROM bucketweave_cursors WHERE namespace = ? AND name LIKE 'meta:place:%'";
    let rows = on.rows(sql, args![key(SHARED)]).await?;
    let places: BTreeMap<_, _> =
        rows.iter().map(|row| Ok((row.text(0)?, row.text(1)?))).collect::<sqlx::Result<_>>()?;
    let elsewhere =
        |fp: &String| places.get(&format!("{PLACE}{fp}")).is_some_and(|other| !other.is_empty() && other != place);
    let mut targets = texts(on, &targets_of(dialect, &tables), &[]).await?;
    targets.retain(|fp| !fp.is_empty() && !elsewhere(fp));

    let columns = tables.iter().map(|table| (*table, "physical_key")).chain([("transfers", "staging_key")]);
    let columns: Vec<_> = columns.collect();
    let mut taken = BTreeSet::new();
    for some in targets.into_iter().collect::<Vec<_>>().chunks(MANY) {
        let (fps, names) = (marks(some.len()), marks(keys.len()));
        let asked = columns.iter().map(|(table, column)| {
            let open = if *table == "transfers" { format!(" AND state IN ({OPEN_STATES})") } else { String::new() };
            format!(
                "SELECT {column} FROM bucketweave_{table} WHERE target_fp IN ({fps}){open} AND {column} IN ({names})"
            )
        });
        let sql = asked.collect::<Vec<_>>().join(" UNION ");
        let once: Vec<Arg<'_>> = some.iter().map(Arg::from).chain(keys.iter().map(|name| key(name))).collect();
        taken.extend(texts(on, &sql, &once.repeat(columns.len())).await?);
    }
    Ok(taken)
}

/// Every target that the tables name. A step from one to the next through the index, because they
/// are few and the rows are many; MySQL does that by itself.
fn targets_of(dialect: Dialect, tables: &[&str]) -> String {
    if dialect == Dialect::MySql {
        let each = tables.iter().map(|table| format!("SELECT DISTINCT target_fp FROM bucketweave_{table}"));
        return each.collect::<Vec<_>>().join(" UNION ");
    }
    let each = tables.iter().map(|table| {
        format!(
            "{table}(fp) AS (SELECT MIN(target_fp) FROM bucketweave_{table} UNION ALL SELECT \
             (SELECT MIN(target_fp) FROM bucketweave_{table} WHERE target_fp > {table}.fp) \
             FROM {table} WHERE {table}.fp IS NOT NULL)"
        )
    });
    let all = tables.iter().map(|table| format!("SELECT fp FROM {table} WHERE fp IS NOT NULL"));
    format!("WITH RECURSIVE {} {}", each.collect::<Vec<_>>().join(", "), all.collect::<Vec<_>>().join(" UNION "))
}

async fn texts(on: &mut impl Reads, sql: &str, args: &[Arg<'_>]) -> Result<BTreeSet<String>, Fail> {
    let rows = on.rows(sql, args).await?;
    Ok(rows.iter().map(|row| row.text(0)).collect::<sqlx::Result<_>>()?)
}

impl Tx {
    /// Makes adoptions wait for each other that may be about the same bucket. Before the gates.
    pub(crate) async fn lock_place(&mut self, place: &str, now: i64) -> sqlx::Result<()> {
        if self.dialect() == Dialect::Sqlite {
            // It holds the only write lock.
            return Ok(());
        }
        let sql = "SELECT name FROM bucketweave_cursors WHERE namespace = ? AND name LIKE 'meta:place:%' AND value = ?";
        let rows = self.query(sql, args![key(SHARED), place]).await?;
        let names: BTreeSet<_> = rows.iter().map(|row| row.text(0)).collect::<sqlx::Result<_>>()?;
        for name in names {
            self.lock_cursor(SHARED, &name, now).await?;
        }
        Ok(())
    }
}
