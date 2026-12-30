//! Pools, transactions and values, over the three drivers of sqlx.

#[cfg(not(any(feature = "sqlite", feature = "postgres", feature = "mysql")))]
compile_error!("bucketweave needs one of the features sqlite, postgres, mysql");

use crate::domain::failure::catalog_delay;
use crate::error::{Code, Error, Result};
use crate::ports::Random;
use sqlx::{AssertSqlSafe, Row as _};
use std::borrow::Cow;
use std::fmt;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

/// Where the catalog is.
///
/// A pool that the application made is used as it is and never closed.
#[derive(Clone, Default)]
#[non_exhaustive]
pub enum Database {
    /// The SQLite file `./.bucketweave/routes.sqlite3`.
    #[default]
    Default,
    /// An SQLite file. The directory is created when it is missing.
    Path(PathBuf),
    /// `sqlite:`, `postgres:` or `mysql:`.
    Url(String),
    /// A pool of the application.
    #[cfg(feature = "sqlite")]
    Sqlite(sqlx::SqlitePool),
    /// A pool of the application.
    #[cfg(feature = "postgres")]
    Postgres(sqlx::PgPool),
    /// A pool of the application.
    #[cfg(feature = "mysql")]
    MySql(sqlx::MySqlPool),
}

impl Database {
    /// Whether both name the same database, as far as that can be seen without asking it.
    pub(crate) fn same(&self, other: &Database) -> bool {
        match (self, other) {
            (Database::Default, Database::Default) => true,
            (Database::Path(a), Database::Path(b)) => a == b,
            (Database::Url(a), Database::Url(b)) => a == b,
            #[cfg(feature = "sqlite")]
            (Database::Sqlite(_), Database::Sqlite(_)) => true,
            #[cfg(feature = "postgres")]
            (Database::Postgres(_), Database::Postgres(_)) => true,
            #[cfg(feature = "mysql")]
            (Database::MySql(_), Database::MySql(_)) => true,
            _ => false,
        }
    }
}

// A URL holds a password, so only the kind is shown.
impl fmt::Debug for Database {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Database::Default => "Database::Default",
            Database::Path(_) => "Database::Path",
            Database::Url(_) => "Database::Url(redacted)",
            #[cfg(feature = "sqlite")]
            Database::Sqlite(_) => "Database::Sqlite",
            #[cfg(feature = "postgres")]
            Database::Postgres(_) => "Database::Postgres",
            #[cfg(feature = "mysql")]
            Database::MySql(_) => "Database::MySql",
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[allow(dead_code)]
pub(crate) enum Dialect {
    Sqlite,
    Postgres,
    MySql,
}

impl Dialect {
    pub(crate) fn name(self) -> &'static str {
        match self {
            Dialect::Sqlite => "sqlite",
            Dialect::Postgres => "postgres",
            Dialect::MySql => "mysql",
        }
    }

    /// The statements are written with `?`; Postgres wants numbers.
    fn sql(self, text: &str) -> Cow<'_, str> {
        if self != Dialect::Postgres {
            return Cow::Borrowed(text);
        }
        let mut out = String::with_capacity(text.len() + 32);
        let mut parts = text.split('?');
        out.push_str(parts.next().unwrap_or_default());
        for (index, part) in parts.enumerate() {
            out.push_str(&format!("${}", index + 1));
            out.push_str(part);
        }
        Cow::Owned(out)
    }

    /// Row lock. SQLite holds the write lock of the whole file.
    pub(crate) fn for_update(self) -> &'static str {
        match self {
            Dialect::Sqlite => "",
            _ => " FOR UPDATE",
        }
    }
}

/// A value for a statement.
#[derive(Clone, Copy)]
pub(crate) enum Arg<'a> {
    Int(Option<i64>),
    Text(Option<&'a str>),
    /// Compared as bytes: MySQL stores it as `VARBINARY`.
    Key(Option<&'a str>),
}

impl From<i64> for Arg<'_> {
    fn from(value: i64) -> Self {
        Arg::Int(Some(value))
    }
}

impl From<Option<i64>> for Arg<'_> {
    fn from(value: Option<i64>) -> Self {
        Arg::Int(value)
    }
}

impl<'a> From<&'a str> for Arg<'a> {
    fn from(value: &'a str) -> Self {
        Arg::Text(Some(value))
    }
}

impl<'a> From<&'a String> for Arg<'a> {
    fn from(value: &'a String) -> Self {
        Arg::Text(Some(value))
    }
}

impl<'a> From<&'a Option<String>> for Arg<'a> {
    fn from(value: &'a Option<String>) -> Self {
        Arg::Text(value.as_deref())
    }
}

pub(crate) fn key(value: &str) -> Arg<'_> {
    Arg::Key(Some(value))
}

macro_rules! args {
    ($($value:expr),* $(,)?) => { &[$($crate::catalog::Arg::from($value)),*] };
}
pub(crate) use args;

/// One row of an answer. Columns are read by position.
pub(crate) enum Row {
    #[cfg(feature = "sqlite")]
    Sqlite(sqlx::sqlite::SqliteRow),
    #[cfg(feature = "postgres")]
    Postgres(sqlx::postgres::PgRow),
    #[cfg(feature = "mysql")]
    MySql(sqlx::mysql::MySqlRow),
}

macro_rules! each {
    ($self:expr, $kind:ident, $inner:ident => $body:expr) => {
        match $self {
            #[cfg(feature = "sqlite")]
            $kind::Sqlite($inner) => $body,
            #[cfg(feature = "postgres")]
            $kind::Postgres($inner) => $body,
            #[cfg(feature = "mysql")]
            $kind::MySql($inner) => $body,
        }
    };
}

impl Row {
    pub(crate) fn int(&self, index: usize) -> sqlx::Result<i64> {
        each!(self, Row, row => row.try_get_unchecked(index))
    }

    pub(crate) fn opt_int(&self, index: usize) -> sqlx::Result<Option<i64>> {
        each!(self, Row, row => row.try_get_unchecked(index))
    }

    pub(crate) fn text(&self, index: usize) -> sqlx::Result<String> {
        each!(self, Row, row => row.try_get_unchecked(index))
    }

    pub(crate) fn opt_text(&self, index: usize) -> sqlx::Result<Option<String>> {
        each!(self, Row, row => row.try_get_unchecked(index))
    }
}

macro_rules! bind_all {
    ($sql:expr, $args:expr, $key:ident => $as_key:expr) => {{
        let mut query = sqlx::query(AssertSqlSafe($sql));
        for arg in $args {
            query = match *arg {
                Arg::Int(value) => query.bind(value),
                Arg::Text(value) => query.bind(value),
                Arg::Key($key) => query.bind($as_key),
            };
        }
        query
    }};
}

/// Runs `$run` on a query for the driver of `$self`.
macro_rules! on_driver {
    ($self:expr, $kind:ident, $sql:expr, $args:expr, $query:ident, $inner:ident => $run:expr) => {
        match $self {
            #[cfg(feature = "sqlite")]
            $kind::Sqlite($inner) => {
                let $query = bind_all!($sql, $args, key => key);
                $run
            }
            #[cfg(feature = "postgres")]
            $kind::Postgres($inner) => {
                let $query = bind_all!($sql, $args, key => key);
                $run
            }
            #[cfg(feature = "mysql")]
            $kind::MySql($inner) => {
                let $query = bind_all!($sql, $args, key => key.map(str::as_bytes));
                $run
            }
        }
    };
}

#[derive(Clone)]
pub(crate) enum Pool {
    #[cfg(feature = "sqlite")]
    Sqlite(sqlx::SqlitePool),
    #[cfg(feature = "postgres")]
    Postgres(sqlx::PgPool),
    #[cfg(feature = "mysql")]
    MySql(sqlx::MySqlPool),
}

#[cfg(test)]
thread_local! {
    /// How many statements this thread has sent. A test runs on one thread.
    pub(crate) static STATEMENTS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// How many rows it has read outside a transaction.
    pub(crate) static ROWS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// An open transaction. Dropping it rolls back.
pub(crate) enum Tx {
    #[cfg(feature = "sqlite")]
    Sqlite(sqlx::Transaction<'static, sqlx::Sqlite>),
    #[cfg(feature = "postgres")]
    Postgres(sqlx::Transaction<'static, sqlx::Postgres>),
    #[cfg(feature = "mysql")]
    MySql(super::mysql::Guarded),
}

/// Why a transaction did not go through.
pub(crate) enum Fail {
    /// Deadlock, serialization failure or lock timeout: run it again.
    Busy(sqlx::Error),
    Database(sqlx::Error),
    /// The connection broke during COMMIT.
    CommitUnknown(Option<sqlx::Error>),
    TimedOut,
    /// A rule of the engine refused; everything is rolled back.
    Refused(Error),
}

impl From<Error> for Fail {
    fn from(error: Error) -> Self {
        Fail::Refused(error)
    }
}

impl From<sqlx::Error> for Fail {
    fn from(error: sqlx::Error) -> Self {
        if is_busy(&error) { Fail::Busy(error) } else { Fail::Database(error) }
    }
}

pub(crate) fn is_busy(error: &sqlx::Error) -> bool {
    let sqlx::Error::Database(error) = error else {
        return false;
    };
    #[cfg(feature = "mysql")]
    if let Some(error) = error.try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>() {
        return matches!(error.number(), 1205 | 1213);
    }
    match error.code().as_deref() {
        // Serialization failure, deadlock, lock timeout.
        Some("40001" | "40P01" | "55P03") => true,
        // SQLITE_BUSY and SQLITE_LOCKED with their extended codes, and the two failures (IOERR_RDLOCK
        // and IOERR_DELETE_NOENT) while the last connection of another process removes the WAL file.
        Some(code) => code
            .parse::<u32>()
            .is_ok_and(|code| code < 10_000 && (matches!(code & 0xff, 5 | 6) || matches!(code, 2314 | 5898))),
        None => false,
    }
}

/// A failed transaction, for the caller.
#[derive(Debug)]
pub(crate) struct TxFailed {
    pub error: Error,
    /// It may have been committed all the same.
    pub unknown: bool,
}

impl From<TxFailed> for Error {
    fn from(failed: TxFailed) -> Self {
        failed.error
    }
}

impl From<Fail> for Error {
    fn from(fail: Fail) -> Self {
        match fail {
            Fail::Refused(error) => error,
            Fail::Busy(error) | Fail::Database(error) => unavailable(Some(error)),
            Fail::CommitUnknown(error) => unavailable(error),
            Fail::TimedOut => unavailable(None),
        }
    }
}

fn unavailable(error: Option<sqlx::Error>) -> Error {
    Error::new(Code::CatalogUnavailable).with_native(error.map(Into::into))
}

const ATTEMPTS: u32 = 5;
const TX_LIMIT: Duration = Duration::from_secs(30);

pub(crate) async fn bounded<T>(
    work: impl Future<Output = std::result::Result<T, Fail>>,
) -> std::result::Result<T, Fail> {
    // In a box, because the futures of the drivers are large and every operation holds several.
    tokio::time::timeout(TX_LIMIT, Box::pin(work)).await.unwrap_or(Err(Fail::TimedOut))
}

/// Runs a block in a transaction, again when the database asks for it.
///
/// `transact!(db, tx => { ...; Ok(value) })` gives `Result<value, TxFailed>`.
/// The block must not talk to a provider: locks are held.
macro_rules! transact {
    ($db:expr, $tx:ident => $body:block) => {{
        let db: &$crate::catalog::Db = $db;
        let mut attempt = 0_u32;
        loop {
            let outcome = match db.begin().await {
                Ok(mut $tx) => {
                    let result = $crate::catalog::db_bounded(async { $body }).await;
                    db.finish($tx, result).await
                }
                Err(fail) => Err(fail),
            };
            if let Some(done) = db.settle(outcome, &mut attempt).await {
                break done;
            }
        }
    }};
}
pub(crate) use transact;

/// The catalog database.
pub(crate) struct Db {
    pub(crate) pool: Pool,
    owned: bool,
    opened: std::time::Instant,
    random: Arc<dyn Random>,
    /// How many commits from now the answer gets lost, and whether that commit is carried out.
    #[cfg(test)]
    pub(crate) lose_commit: std::sync::Mutex<Option<(usize, bool)>>,
}

impl Db {
    /// Opens the database, or takes over the pool of the application.
    pub(crate) async fn open(database: &Database, allow_ephemeral: bool, random: Arc<dyn Random>) -> Result<Db> {
        let opened = std::time::Instant::now();
        let (pool, owned) = match database {
            #[cfg(feature = "sqlite")]
            Database::Default => {
                let path = PathBuf::from(".bucketweave/routes.sqlite3");
                (open_sqlite(sqlite_path(&path)?, false).await?, true)
            }
            #[cfg(feature = "sqlite")]
            Database::Path(path) if path.as_os_str() == ":memory:" => {
                (open_sqlite_url("sqlite::memory:", allow_ephemeral).await?, true)
            }
            #[cfg(feature = "sqlite")]
            Database::Path(path) => (open_sqlite(sqlite_path(path)?, false).await?, true),
            Database::Url(url) => (open_url(url, allow_ephemeral).await?, true),
            #[cfg(feature = "sqlite")]
            Database::Sqlite(pool) => (Pool::Sqlite(pool.clone()), false),
            #[cfg(feature = "postgres")]
            Database::Postgres(pool) => (Pool::Postgres(pool.clone()), false),
            #[cfg(feature = "mysql")]
            Database::MySql(pool) => (Pool::MySql(pool.clone()), false),
            #[cfg(not(feature = "sqlite"))]
            Database::Default | Database::Path(_) => {
                return Err(Error::config("database"));
            }
        };
        Ok(Db {
            pool,
            owned,
            opened,
            random,
            #[cfg(test)]
            lose_commit: std::sync::Mutex::new(None),
        })
    }

    pub(crate) fn dialect(&self) -> Dialect {
        match &self.pool {
            #[cfg(feature = "sqlite")]
            Pool::Sqlite(_) => Dialect::Sqlite,
            #[cfg(feature = "postgres")]
            Pool::Postgres(_) => Dialect::Postgres,
            #[cfg(feature = "mysql")]
            Pool::MySql(_) => Dialect::MySql,
        }
    }

    /// Whether the file is on a disk that is lost with the machine or the container.
    pub(crate) async fn is_ephemeral(&self) -> bool {
        #[cfg(feature = "sqlite")]
        if self.owned && self.dialect() == Dialect::Sqlite {
            let files = self.query("PRAGMA database_list", &[]).await.unwrap_or_default();
            let file = files.first().and_then(|row| row.opt_text(2).ok().flatten()).unwrap_or_default();
            let kind = std::path::Path::new(&file).parent().and_then(file_system);
            return kind.is_some_and(|kind| EPHEMERAL.contains(&kind.as_str()));
        }
        false
    }

    /// Open connections and how many of them are idle.
    pub(crate) fn statistics(&self) -> (u32, u32) {
        each!(&self.pool, Pool, pool => (pool.size(), pool.num_idle() as u32))
    }

    /// Closes only a pool this library opened, and does not wait forever.
    pub(crate) async fn close(&self) {
        if self.owned {
            let close = async { each!(&self.pool, Pool, pool => pool.close().await) };
            let _ = tokio::time::timeout(Duration::from_secs(5), close).await;
        }
    }

    pub(crate) async fn begin(&self) -> std::result::Result<Tx, Fail> {
        self.begin_on(false).await
    }

    /// With `single_use` a MySQL connection is closed afterwards, and with it its named locks.
    pub(crate) async fn begin_on(&self, single_use: bool) -> std::result::Result<Tx, Fail> {
        let _ = single_use;
        bounded(async {
            Ok(match &self.pool {
                #[cfg(feature = "sqlite")]
                Pool::Sqlite(pool) => Tx::Sqlite(pool.begin_with("BEGIN IMMEDIATE").await?),
                #[cfg(feature = "postgres")]
                Pool::Postgres(pool) => Tx::Postgres(
                    pool.begin_with("BEGIN ISOLATION LEVEL READ COMMITTED; SET LOCAL lock_timeout = '10s'").await?,
                ),
                #[cfg(feature = "mysql")]
                Pool::MySql(pool) => {
                    let isolation = "SET TRANSACTION ISOLATION LEVEL READ COMMITTED";
                    Tx::MySql(super::mysql::Guarded::begin(pool, isolation, single_use).await?)
                }
            })
        })
        .await
    }

    /// Commits a good result and rolls back any other.
    pub(crate) async fn finish<T>(&self, tx: Tx, result: std::result::Result<T, Fail>) -> std::result::Result<T, Fail> {
        let value = match result {
            Ok(value) => value,
            Err(fail) => {
                let undo = async { each!(tx, Tx, tx => tx.rollback().await) };
                let _ = tokio::time::timeout(Duration::from_secs(5), undo).await;
                return Err(fail);
            }
        };
        #[cfg(test)]
        if let Some(carried_out) = self.loses_commit() {
            if carried_out {
                each!(tx, Tx, tx => tx.commit().await).unwrap();
            }
            return Err(Fail::CommitUnknown(None));
        }
        let commit = async { each!(tx, Tx, tx => tx.commit().await) };
        match tokio::time::timeout(TX_LIMIT, commit).await {
            Ok(Ok(())) => Ok(value),
            // The database answered, so it is known that nothing was committed.
            Ok(Err(error @ sqlx::Error::Database(_))) => Err(error.into()),
            Ok(Err(error)) => Err(Fail::CommitUnknown(Some(error))),
            Err(_) => Err(Fail::CommitUnknown(None)),
        }
    }

    #[cfg(test)]
    fn loses_commit(&self) -> Option<bool> {
        let mut lose = self.lose_commit.lock().unwrap();
        let (left, carried_out) = (*lose)?;
        *lose = left.checked_sub(1).map(|left| (left, carried_out));
        (left == 0).then_some(carried_out)
    }

    /// The final result, or `None` after a wait when the transaction should run again.
    pub(crate) async fn settle<T>(
        &self,
        outcome: std::result::Result<T, Fail>,
        attempt: &mut u32,
    ) -> Option<std::result::Result<T, TxFailed>> {
        let (error, unknown) = match outcome {
            Ok(value) => return Some(Ok(value)),
            Err(Fail::Refused(error)) => (error, false),
            Err(Fail::Busy(error)) => {
                *attempt += 1;
                // Many processes may open one file at the same time.
                let opening = self.dialect() == Dialect::Sqlite && self.opened.elapsed() < Duration::from_secs(5);
                if *attempt < ATTEMPTS || opening {
                    let delay = catalog_delay(*attempt - 1, self.random.unit());
                    tokio::time::sleep(Duration::from_millis(delay as u64)).await;
                    return None;
                }
                (unavailable(Some(error)), false)
            }
            Err(Fail::Database(error)) => (unavailable(Some(error)), false),
            Err(Fail::TimedOut) => (unavailable(None), false),
            Err(Fail::CommitUnknown(error)) => (unavailable(error), true),
        };
        Some(Err(TxFailed { error, unknown }))
    }

    /// Reads outside a transaction.
    pub(crate) async fn query(&self, sql: &str, args: &[Arg<'_>]) -> Result<Vec<Row>> {
        let mut attempt = 0;
        loop {
            let read = bounded(async { Ok(self.query_once(sql, args).await?) }).await;
            #[cfg(test)]
            ROWS.set(ROWS.get() + read.as_ref().map_or(0, Vec::len));
            if let Some(done) = self.settle(read, &mut attempt).await {
                return done.map_err(Error::from);
            }
        }
    }

    async fn query_once(&self, sql: &str, args: &[Arg<'_>]) -> sqlx::Result<Vec<Row>> {
        #[cfg(test)]
        STATEMENTS.set(STATEMENTS.get() + 1);
        let sql = self.dialect().sql(sql).into_owned();
        #[cfg(feature = "mysql")]
        // A build for MySQL alone has no other pool.
        #[allow(irrefutable_let_patterns)]
        if let Pool::MySql(pool) = &self.pool {
            let mut on = super::mysql::Guarded::acquire(pool).await?;
            let rows = bind_all!(sql, args, key => key.map(str::as_bytes)).fetch_all(&mut *on).await;
            // After an answer of the database the connection is as good as before.
            if matches!(rows, Ok(_) | Err(sqlx::Error::Database(_))) {
                on.release();
            }
            return Ok(rows?.into_iter().map(Row::from).collect());
        }
        on_driver!(&self.pool, Pool, sql, args, query, pool => {
            Ok(query.fetch_all(pool).await?.into_iter().map(Row::from).collect())
        })
    }
}

#[cfg(feature = "sqlite")]
impl From<sqlx::sqlite::SqliteRow> for Row {
    fn from(row: sqlx::sqlite::SqliteRow) -> Self {
        Row::Sqlite(row)
    }
}

#[cfg(feature = "postgres")]
impl From<sqlx::postgres::PgRow> for Row {
    fn from(row: sqlx::postgres::PgRow) -> Self {
        Row::Postgres(row)
    }
}

#[cfg(feature = "mysql")]
impl From<sqlx::mysql::MySqlRow> for Row {
    fn from(row: sqlx::mysql::MySqlRow) -> Self {
        Row::MySql(row)
    }
}

impl Tx {
    pub(crate) fn dialect(&self) -> Dialect {
        match self {
            #[cfg(feature = "sqlite")]
            Tx::Sqlite(_) => Dialect::Sqlite,
            #[cfg(feature = "postgres")]
            Tx::Postgres(_) => Dialect::Postgres,
            #[cfg(feature = "mysql")]
            Tx::MySql(_) => Dialect::MySql,
        }
    }

    pub(crate) async fn query(&mut self, sql: &str, args: &[Arg<'_>]) -> sqlx::Result<Vec<Row>> {
        #[cfg(test)]
        STATEMENTS.set(STATEMENTS.get() + 1);
        let sql = self.dialect().sql(sql).into_owned();
        on_driver!(self, Tx, sql, args, query, tx => {
            Ok(query.fetch_all(&mut **tx).await?.into_iter().map(Row::from).collect())
        })
    }

    /// Runs a statement and returns the number of rows it matched.
    pub(crate) async fn run(&mut self, sql: &str, args: &[Arg<'_>]) -> sqlx::Result<u64> {
        #[cfg(test)]
        STATEMENTS.set(STATEMENTS.get() + 1);
        let sql = self.dialect().sql(sql).into_owned();
        on_driver!(self, Tx, sql, args, query, tx => {
            Ok(query.execute(&mut **tx).await?.rows_affected())
        })
    }

    /// Inserts a row unless its key exists. The transaction goes on either way.
    pub(crate) async fn insert_new(&mut self, sql: &str, args: &[Arg<'_>]) -> sqlx::Result<bool> {
        if self.dialect() == Dialect::MySql {
            // A duplicate undoes only the statement here, and INSERT IGNORE would hide other errors.
            return match self.run(sql, args).await {
                Ok(_) => Ok(true),
                Err(sqlx::Error::Database(error)) if error.is_unique_violation() => Ok(false),
                Err(error) => Err(error),
            };
        }
        let sql = format!("{sql} ON CONFLICT DO NOTHING");
        Ok(self.run(&sql, args).await? == 1)
    }

    /// Runs one statement that cannot be prepared, for example of a migration file.
    pub(crate) async fn command(&mut self, sql: &str) -> sqlx::Result<()> {
        use sqlx::Executor as _;
        each!(self, Tx, tx => { (&mut **tx).execute(sqlx::raw_sql(AssertSqlSafe(sql))).await?; });
        Ok(())
    }
}

async fn open_url(url: &str, allow_ephemeral: bool) -> Result<Pool> {
    let _ = allow_ephemeral;
    let scheme = url.split(':').next().unwrap_or_default();
    match scheme {
        #[cfg(feature = "sqlite")]
        "sqlite" => open_sqlite_url(url, allow_ephemeral).await,
        #[cfg(feature = "postgres")]
        "postgres" | "postgresql" => {
            let options: sqlx::postgres::PgConnectOptions = url.parse().map_err(|_| Error::config("database.url"))?;
            let pool = sqlx::postgres::PgPoolOptions::new()
                .acquire_timeout(Duration::from_secs(10))
                .connect_with(options)
                .await
                .map_err(|error| unavailable(Some(error)))?;
            Ok(Pool::Postgres(pool))
        }
        #[cfg(feature = "mysql")]
        "mysql" => {
            use sqlx::Executor as _;
            let options: sqlx::mysql::MySqlConnectOptions = url.parse().map_err(|_| Error::config("database.url"))?;
            let pool = sqlx::mysql::MySqlPoolOptions::new()
                .acquire_timeout(Duration::from_secs(10))
                .after_connect(|connection, _| {
                    Box::pin(async move {
                        connection.execute("SET SESSION innodb_lock_wait_timeout = 10").await?;
                        Ok(())
                    })
                })
                .connect_with(options)
                .await
                .map_err(|error| unavailable(Some(error)))?;
            Ok(Pool::MySql(pool))
        }
        _ => Err(Error::config("database.url")),
    }
}

/// Gone with the machine or the container.
#[cfg(feature = "sqlite")]
pub(crate) const EPHEMERAL: [&str; 3] = ["tmpfs", "ramfs", "overlay"];
#[cfg(feature = "sqlite")]
pub(crate) const NETWORK: [&str; 16] = [
    "nfs",
    "nfs4",
    "cifs",
    "smb3",
    "smbfs",
    "ceph",
    "lustre",
    "gpfs",
    "beegfs",
    "afs",
    "glusterfs",
    "fuse.glusterfs",
    "fuse.sshfs",
    "fuse.s3fs",
    "fuse.rclone",
    "fuse.gcsfuse",
];

/// Kind of the file system that holds a directory. Known only on Linux.
#[cfg(feature = "sqlite")]
fn file_system(dir: &std::path::Path) -> Option<String> {
    let mounts = std::fs::read_to_string("/proc/self/mountinfo").ok()?;
    file_system_in(&mounts, &dir.canonicalize().ok()?).map(str::to_owned)
}

/// The same by the text of `/proc/self/mountinfo`.
#[cfg(feature = "sqlite")]
pub(crate) fn file_system_in<'a>(mounts: &'a str, dir: &std::path::Path) -> Option<&'a str> {
    let read = |line: &'a str| {
        let (mount, rest) = line.split_once(" - ")?;
        // Blanks and backslashes are written in octal.
        let mut point = mount.split(' ').nth(4)?.to_owned();
        for (code, plain) in [("\\040", " "), ("\\011", "\t"), ("\\012", "\n"), ("\\134", "\\")] {
            point = point.replace(code, plain);
        }
        dir.starts_with(&point).then_some((point.len(), rest.split(' ').next()?))
    };
    // The longest one; of two at the same place the later one is on top.
    mounts.lines().filter_map(read).max_by_key(|(length, _)| *length).map(|(_, kind)| kind)
}

/// Makes the directory (0700) and the file (0600) before SQLite does it with wider rights.
#[cfg(feature = "sqlite")]
fn sqlite_path(path: &std::path::Path) -> Result<sqlx::sqlite::SqliteConnectOptions> {
    let fail = |error: std::io::Error| {
        Error::detail(Code::CatalogUnavailable, "database.path").with_native(Some(error.into()))
    };
    if let Some(dir) = path.parent().filter(|dir| !dir.as_os_str().is_empty()) {
        let mut builder = std::fs::DirBuilder::new();
        builder.recursive(true);
        #[cfg(unix)]
        std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
        builder.create(dir).map_err(fail)?;
        if file_system(dir).is_some_and(|kind| NETWORK.contains(&kind.as_str())) {
            return Err(Error::config("database.path: a network file system, where the locks of SQLite do not hold"));
        }
    }
    let mut options = std::fs::OpenOptions::new();
    options.create(true).append(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    {
        // Never one that is there: closing any descriptor of a file ends all locks that this process
        // holds on it, also those of other clients. So nobody here may connect to the new file before
        // it is closed, either.
        static CREATING: std::sync::Mutex<()> = std::sync::Mutex::new(());
        let _alone = CREATING.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if !path.exists() {
            options.open(path).map_err(fail)?;
        }
    }
    Ok(sqlx::sqlite::SqliteConnectOptions::new().filename(path))
}

#[cfg(feature = "sqlite")]
async fn open_sqlite_url(url: &str, allow_ephemeral: bool) -> Result<Pool> {
    let options: sqlx::sqlite::SqliteConnectOptions = url.parse().map_err(|_| Error::config("database.url"))?;
    let memory = url.contains(":memory:") || url.contains("mode=memory");
    if memory && !allow_ephemeral {
        return Err(Error::config("allowEphemeral"));
    }
    if memory {
        return open_sqlite(options, true).await;
    }
    let path = options.get_filename().to_owned();
    open_sqlite(sqlite_path(&path)?, false).await
}

#[cfg(feature = "sqlite")]
async fn open_sqlite(options: sqlx::sqlite::SqliteConnectOptions, memory: bool) -> Result<Pool> {
    use sqlx::Connection;
    use sqlx::sqlite::{SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous};
    let options = options
        .journal_mode(SqliteJournalMode::Wal)
        .synchronous(SqliteSynchronous::Full)
        .busy_timeout(Duration::from_secs(5))
        .foreign_keys(true);
    let mut pool = SqlitePoolOptions::new().max_connections(4).acquire_timeout(Duration::from_secs(10));
    if memory {
        // The database is gone with its last connection, and the pool may drop one whose call was
        // cancelled. This one is never used and lives as long as the pool.
        let keeper = sqlx::sqlite::SqliteConnection::connect_with(&options).await;
        let keeper = Arc::new(std::sync::Mutex::new(keeper.map_err(|error| unavailable(Some(error)))?));
        pool = pool.max_connections(1).idle_timeout(None).max_lifetime(None).after_connect(move |_, _| {
            let _ = &keeper;
            Box::pin(std::future::ready(Ok(())))
        });
    }
    // The first change to WAL needs the file alone, and SQLite does not wait for that.
    let give_up = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        match pool.clone().connect_with(options.clone()).await {
            Ok(pool) => return Ok(Pool::Sqlite(pool)),
            Err(error) if is_busy(&error) && tokio::time::Instant::now() < give_up => {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            Err(error) => return Err(unavailable(Some(error))),
        }
    }
}
