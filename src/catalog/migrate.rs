//! Schema migrations (SPEC section 5.3).

use super::db::{Db, Dialect, Fail, Tx, args};
use crate::contract::{MANIFEST, Migration, SCHEMA_VERSION, sql_file};
use crate::error::{Code, Error, Result};
use std::collections::{BTreeMap, BTreeSet};

/// Names in `meta:features` that this build handles.
pub(crate) const SUPPORTED_FEATURES: &[&str] = &[
    "versions",
    "replicas",
    "parts",
    "jobs",
    "outbox",
    "audit",
    #[cfg(feature = "transforms")]
    "transforms",
];

/// Whether a namespace keeps the history of its keys (`meta:versions`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum History {
    /// It never had versions.
    #[default]
    Off,
    /// Versions that exist stay; new ones are not made.
    Suspended,
    Enabled,
}

/// The features of a namespace.
#[derive(Clone, Debug, Default)]
pub(crate) struct Features {
    list: String,
    pub history: History,
}

impl Features {
    /// Names of the cursors that [`Features::read`] needs.
    pub(crate) const CURSORS: [&str; 2] = ["meta:features", "meta:versions"];

    pub(crate) fn read(found: &mut BTreeMap<String, String>) -> Self {
        Features {
            list: found.remove(Self::CURSORS[0]).unwrap_or_default(),
            history: match found.get(Self::CURSORS[1]).map(String::as_str) {
                Some("enabled") => History::Enabled,
                Some(_) => History::Suspended,
                None => History::Off,
            },
        }
    }

    pub(crate) fn names(&self) -> impl Iterator<Item = &str> {
        self.list.split(',').filter(|name| !name.is_empty())
    }

    pub(crate) fn has(&self, name: &str) -> bool {
        self.names().any(|known| known == name)
    }

    /// The first one that this build does not know.
    pub(crate) fn unknown(&self) -> Option<&str> {
        self.names().find(|name| !SUPPORTED_FEATURES.contains(name))
    }
}

const POSTGRES_LOCK: i64 = 4_850_183_309_572_137;

/// What the recorded migrations allow this engine to do.
#[derive(Clone, Debug, Default)]
pub(crate) struct Gate {
    /// A newer migration that this engine must not write to.
    pub writes_blocked_by: Option<String>,
}

struct Applied {
    checksum: String,
    min_reader: i64,
    min_writer: i64,
}

fn wanted(features: &[&str]) -> Vec<&'static Migration> {
    let needed = |m: &&Migration| m.feature == "core" || features.contains(&m.feature.as_str());
    MANIFEST.migrations.iter().filter(needed).collect()
}

fn missing(wanted: &[&Migration], found: &BTreeMap<String, Applied>) -> Result<()> {
    match wanted.iter().find(|m| !found.contains_key(&m.id)) {
        None => Ok(()),
        Some(missing) => Err(Error::detail(Code::Schema, format!("migration {} is missing", missing.id))),
    }
}

/// Checks the recorded migrations and, when `apply` is set, runs the missing ones: those of the
/// core and of the given features.
pub(crate) async fn prepare(db: &Db, features: &[&str], apply: bool, now: i64) -> Result<Gate> {
    let wanted = wanted(features);
    let mut attempt = 0;
    loop {
        let outcome = match db.begin_on(false).await {
            Ok(mut tx) => {
                let found = applied(&mut tx).await.map_err(Fail::from);
                db.finish(tx, found).await
            }
            Err(fail) => Err(fail),
        };
        if let Some(found) = db.settle(outcome, &mut attempt).await {
            let found = found?;
            let gate = check(db.dialect(), &found)?;
            match missing(&wanted, &found) {
                Ok(()) => return Ok(gate),
                Err(_) if apply => break,
                Err(error) => return Err(error),
            }
        }
    }
    locked(db, &wanted, true, None, now).await
}

/// Turns features on in a namespace, for good: their tables and their names, under the migration
/// lock. Without `apply` the tables have to be there.
pub(crate) async fn activate(db: &Db, namespace: &str, features: &[&str], apply: bool, now: i64) -> Result<()> {
    locked(db, &wanted(features), apply, Some((namespace, features)), now).await.map(|_| ())
}

async fn locked(db: &Db, wanted: &[&Migration], apply: bool, names: Option<(&str, &[&str])>, now: i64) -> Result<Gate> {
    let mut attempt = 0;
    loop {
        let outcome = match db.begin_on(true).await {
            Ok(mut tx) => {
                let done = run(&mut tx, wanted, apply, names, now).await;
                db.finish(tx, done).await
            }
            Err(fail) => Err(fail),
        };
        if let Some(done) = db.settle(outcome, &mut attempt).await {
            return Ok(done?);
        }
    }
}

async fn run(
    tx: &mut Tx,
    wanted: &[&Migration],
    apply: bool,
    names: Option<(&str, &[&str])>,
    now: i64,
) -> std::result::Result<Gate, Fail> {
    match tx.dialect() {
        // BEGIN IMMEDIATE already keeps other initialisers out.
        Dialect::Sqlite => {}
        Dialect::Postgres => {
            tx.run("SELECT pg_advisory_xact_lock(?)", args![POSTGRES_LOCK]).await?;
        }
        Dialect::MySql => {
            let row = tx.query("SELECT GET_LOCK('bucketweave_migrate', 30)", &[]).await?;
            if row.first().map(|row| row.opt_int(0)).transpose()?.flatten() != Some(1) {
                return Err(Fail::TimedOut);
            }
        }
    }
    let found = applied(tx).await?;
    let gate = check(tx.dialect(), &found)?;
    if !apply {
        missing(wanted, &found)?;
    }
    if names.is_some() && !tx.cursors("", &["meta:fence".to_owned()]).await?.is_empty() {
        return Err(Error::detail(Code::CatalogUnavailable, "writes are paused").into());
    }
    for migration in wanted.iter().filter(|m| !found.contains_key(&m.id)) {
        let file = &migration.files[tx.dialect().name()];
        for statement in sql_file(&file.file).split("\n--;;\n") {
            tx.command(statement).await?;
        }
        tx.run(
            "INSERT INTO bucketweave_migrations \
             (id, checksum, applied_at, min_reader, min_writer) VALUES (?, ?, ?, ?, ?)",
            args![&migration.id, &file.sha256, now, migration.min_reader, migration.min_writer],
        )
        .await?;
    }
    if let Some((namespace, features)) = names {
        let listed = tx.lock_cursor(namespace, Features::CURSORS[0], now).await?;
        let mut all: BTreeSet<&str> = listed.split(',').filter(|name| !name.is_empty()).collect();
        all.extend(features);
        let all = all.into_iter().collect::<Vec<_>>().join(",");
        if all != listed {
            tx.put_cursor(namespace, Features::CURSORS[0], &all, now).await?;
        }
    }
    if tx.dialect() == Dialect::MySql {
        tx.query("SELECT RELEASE_LOCK('bucketweave_migrate')", &[]).await?;
    }
    Ok(gate)
}

async fn applied(tx: &mut Tx) -> sqlx::Result<BTreeMap<String, Applied>> {
    let exists = match tx.dialect() {
        Dialect::Sqlite => "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = ?",
        Dialect::Postgres => {
            // `to_regclass` can still miss a table that another client made while this one waited.
            "SELECT COUNT(*) FROM pg_catalog.pg_class c \
             JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
             WHERE c.relname = ? AND n.nspname = ANY (current_schemas(false))"
        }
        Dialect::MySql => {
            "SELECT COUNT(*) FROM information_schema.tables \
             WHERE table_schema = DATABASE() AND table_name = ?"
        }
    };
    let rows = tx.query(exists, args!["bucketweave_migrations"]).await?;
    if rows.first().map_or(Ok(0), |row| row.int(0))? == 0 {
        return Ok(BTreeMap::new());
    }
    tx.query("SELECT id, checksum, min_reader, min_writer FROM bucketweave_migrations", &[])
        .await?
        .iter()
        .map(|row| {
            let applied = Applied { checksum: row.text(1)?, min_reader: row.int(2)?, min_writer: row.int(3)? };
            Ok((row.text(0)?, applied))
        })
        .collect()
}

/// The recorded migrations.
pub(crate) async fn applied_ids(tx: &mut Tx) -> sqlx::Result<BTreeSet<String>> {
    Ok(applied(tx).await?.into_keys().collect())
}

/// The features whose tables these migrations made.
pub(crate) fn features_of(applied: &BTreeSet<String>) -> Vec<&'static str> {
    MANIFEST.migrations.iter().filter(|m| applied.contains(&m.id)).map(|m| m.feature.as_str()).collect()
}

fn check(dialect: Dialect, found: &BTreeMap<String, Applied>) -> Result<Gate> {
    let mut gate = Gate::default();
    for (id, applied) in found {
        match MANIFEST.migrations.iter().find(|m| m.id == *id) {
            Some(known) if known.files[dialect.name()].sha256 != applied.checksum => {
                let detail = format!("checksum drift in migration {id}");
                return Err(Error::detail(Code::Schema, detail));
            }
            Some(_) => {}
            None if applied.min_reader > SCHEMA_VERSION => {
                let detail = format!("migration {id} needs a newer version of this library");
                return Err(Error::detail(Code::Schema, detail));
            }
            None if applied.min_writer > SCHEMA_VERSION => {
                gate.writes_blocked_by = Some(id.clone());
            }
            None => {}
        }
    }
    Ok(gate)
}
