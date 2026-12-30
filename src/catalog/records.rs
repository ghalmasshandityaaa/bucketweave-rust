//! The rows of the extension tables. Only for namespaces where the feature is active: without it
//! the table may not exist.

use super::db::{Arg, Db, Fail, Row, Tx, args, key};
use super::migrate::Features;
use super::repo::marks;
use super::rows::{ROUTE_COLUMNS, Route};
use crate::domain::limits::{Charge, parse_charges};
use std::collections::BTreeSet;

/// A row that is written and read as a whole.
pub(crate) trait Record: Sized + Send + Sync {
    const TABLE: &'static str;
    const COLUMNS: &'static [&'static str];
    /// How many of the first columns are the primary key.
    const KEY: usize;
    fn args(&self) -> Vec<Arg<'_>>;
    fn read(row: &Row) -> sqlx::Result<Self>;
}

/// Declares the struct of a table. The fields are the columns, in their order in the table.
macro_rules! record {
    (@type text) => { String };
    (@type key) => { String };
    (@type int) => { i64 };
    (@type opt_text) => { Option<String> };
    (@type opt_key) => { Option<String> };
    (@type opt_int) => { Option<i64> };
    (@arg key $value:expr) => { $crate::catalog::key(&$value) };
    (@arg opt_key $value:expr) => { $crate::catalog::Arg::Key($value.as_deref()) };
    (@arg int $value:expr) => { $crate::catalog::Arg::from($value) };
    (@arg opt_int $value:expr) => { $crate::catalog::Arg::from($value) };
    (@arg $kind:ident $value:expr) => { $crate::catalog::Arg::from(&$value) };
    (@read int $row:ident $at:expr) => { $row.int($at)? };
    (@read opt_int $row:ident $at:expr) => { $row.opt_int($at)? };
    (@read opt_text $row:ident $at:expr) => { $row.opt_text($at)? };
    (@read opt_key $row:ident $at:expr) => { $row.opt_text($at)? };
    (@read $kind:ident $row:ident $at:expr) => { $row.text($at)? };
    ($(#[$doc:meta])* $name:ident in $table:literal, key $size:literal { $($field:ident: $kind:ident),* $(,)? }) => {
        $(#[$doc])*
        #[derive(Clone, Debug, PartialEq, Eq)]
        pub(crate) struct $name { $(pub $field: $crate::catalog::records::record!(@type $kind)),* }

        impl $crate::catalog::records::Record for $name {
            const TABLE: &'static str = $table;
            const COLUMNS: &'static [&'static str] = &[$(stringify!($field)),*];
            const KEY: usize = $size;

            fn args(&self) -> Vec<$crate::catalog::Arg<'_>> {
                vec![$($crate::catalog::records::record!(@arg $kind self.$field)),*]
            }

            fn read(row: &$crate::catalog::Row) -> sqlx::Result<Self> {
                let mut at = 0..;
                let mut next = || at.next().unwrap_or_default();
                Ok($name { $($field: $crate::catalog::records::record!(@read $kind row next())),* })
            }
        }
    };
}
pub(crate) use record;

record! {
    /// One generation of a key, or the marker of a delete. Also the common form of whatever
    /// describes a stored generation, made from the route when there is no row.
    Version in "bucketweave_versions", key 3 {
        namespace: key,
        logical_key: key,
        revision: int,
        generation: text,
        kind: text,
        provider_id: text,
        target_fp: text,
        physical_key: key,
        provider_version: opt_text,
        ownership: text,
        size: int,
        stored_size: int,
        sha256: opt_text,
        etag: opt_text,
        content_type: text,
        metadata: text,
        tags: text,
        transform: opt_text,
        policy_revision: text,
        noncurrent_at: opt_int,
        retention_mode: opt_text,
        retain_until: opt_int,
        legal_hold: int,
        provider_enforced: int,
        created_at: int,
        updated_at: int,
    }
}

impl Version {
    pub(crate) fn of(route: &Route) -> Self {
        Version {
            namespace: route.namespace.clone(),
            logical_key: route.key.clone(),
            revision: route.revision,
            generation: route.generation.clone(),
            kind: "object".to_owned(),
            provider_id: route.provider_id.clone(),
            target_fp: route.target_fp.clone(),
            physical_key: route.physical_key.clone(),
            provider_version: route.provider_version.clone(),
            ownership: route.ownership().to_owned(),
            size: route.size,
            stored_size: route.stored_size,
            sha256: route.sha256.clone(),
            etag: route.etag.clone(),
            content_type: route.content_type.clone(),
            metadata: route.metadata.clone(),
            tags: route.tags.clone(),
            transform: route.transform.clone(),
            policy_revision: route.policy_revision.clone(),
            noncurrent_at: None,
            retention_mode: None,
            retain_until: None,
            legal_hold: 0,
            provider_enforced: 0,
            created_at: route.created_at,
            updated_at: route.updated_at,
        }
    }

    /// The row of a live object that has none yet. It is as young as the last write of the key.
    pub(crate) fn row_of(route: &Route) -> Self {
        Version { created_at: route.updated_at, ..Version::of(route) }
    }

    pub(crate) fn is_marker(&self) -> bool {
        self.kind == "marker"
    }

    /// Under retention or legal hold: nothing may delete the bytes.
    pub(crate) fn is_protected(&self, now: i64) -> bool {
        self.legal_hold != 0 || self.retain_until.is_some_and(|until| until > now)
    }
}

pub(crate) const WRITING: &str = "writing";
pub(crate) const HEALTHY: &str = "healthy";
pub(crate) const MISSING: &str = "missing";
pub(crate) const QUARANTINED: &str = "quarantined";

record! {
    /// One physical copy of a generation.
    Replica in "bucketweave_replicas", key 3 {
        namespace: key,
        generation: text,
        target_fp: text,
        provider_id: text,
        logical_key: key,
        physical_key: key,
        provider_version: opt_text,
        ownership: text,
        state: text,
        stored_size: int,
        etag: opt_text,
        transfer_id: opt_text,
        charges: text,
        verified_at: opt_int,
        last_error: opt_text,
        created_at: int,
        updated_at: int,
    }
}

impl Replica {
    pub(crate) fn is_healthy(&self) -> bool {
        self.state == HEALTHY
    }

    /// What the row holds of the usage.
    pub(crate) fn held(&self) -> sqlx::Result<Vec<Charge>> {
        parse_charges(&self.charges)
            .ok_or_else(|| sqlx::Error::ColumnDecode { index: "charges".to_owned(), source: "unknown value".into() })
    }
}

record! {
    /// One part of a multipart upload.
    Part in "bucketweave_parts", key 2 {
        transfer_id: text,
        part_number: int,
        size: int,
        etag: opt_text,
        sha256: opt_text,
        created_at: int,
        updated_at: int,
    }
}

record! {
    /// Work that is done in steps.
    Job in "bucketweave_jobs", key 1 {
        id: text,
        namespace: key,
        kind: text,
        state: text,
        dedupe_key: opt_text,
        logical_key: opt_key,
        generation: opt_text,
        provider_id: opt_text,
        target_fp: opt_text,
        params: text,
        position: opt_text,
        progress: text,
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

/// Something that answers queries: a transaction, or the database itself for reads outside one.
pub(crate) trait Reads: Send {
    fn rows(&mut self, sql: &str, args: &[Arg<'_>]) -> impl Future<Output = Result<Vec<Row>, Fail>> + Send;

    /// What locks the rows of a query, where that is possible.
    fn lock(&self) -> &'static str;

    /// The features of a namespace. What writes asks `Engine::check_writable` instead.
    fn features(&mut self, namespace: &str) -> impl Future<Output = Result<Features, Fail>> + Send {
        async move {
            let names = Features::CURSORS;
            let sql = "SELECT name, value FROM bucketweave_cursors WHERE namespace = ? AND name IN (?, ?)";
            let rows = self.rows(sql, args![key(namespace), names[0], names[1]]).await?;
            let mut found = rows.iter().map(|r| Ok((r.text(0)?, r.text(1)?))).collect::<sqlx::Result<_>>()?;
            Ok(Features::read(&mut found))
        }
    }

    /// Rows of one table. `tail` begins after `WHERE`.
    fn select<R: Record>(&mut self, tail: &str, args: &[Arg<'_>]) -> impl Future<Output = Result<Vec<R>, Fail>> + Send {
        async move {
            let sql = format!("SELECT {} FROM {} WHERE {tail}", R::COLUMNS.join(", "), R::TABLE);
            let rows = self.rows(&sql, args).await?;
            Ok(rows.iter().map(R::read).collect::<sqlx::Result<_>>()?)
        }
    }
}

impl Reads for Tx {
    async fn rows(&mut self, sql: &str, args: &[Arg<'_>]) -> Result<Vec<Row>, Fail> {
        Ok(self.query(sql, args).await?)
    }

    fn lock(&self) -> &'static str {
        self.dialect().for_update()
    }
}

impl Reads for &Db {
    async fn rows(&mut self, sql: &str, args: &[Arg<'_>]) -> Result<Vec<Row>, Fail> {
        Ok(self.query(sql, args).await?)
    }

    fn lock(&self) -> &'static str {
        ""
    }
}

impl Tx {
    /// `false` when a row with one of its keys exists.
    pub(crate) async fn insert_row<R: Record>(&mut self, row: &R) -> sqlx::Result<bool> {
        let sql = format!("INSERT INTO {} ({}) VALUES ({})", R::TABLE, R::COLUMNS.join(", "), marks(R::COLUMNS.len()));
        self.insert_new(&sql, &row.args()).await
    }

    /// Replaces the row with the same primary key. `false` when there is none.
    pub(crate) async fn save_row<R: Record>(&mut self, row: &R) -> sqlx::Result<bool> {
        let (keys, columns) = R::COLUMNS.split_at(R::KEY);
        let sql =
            format!("UPDATE {} SET {} = ? WHERE {} = ?", R::TABLE, columns.join(" = ?, "), keys.join(" = ? AND "));
        let mut args = row.args();
        args.rotate_left(R::KEY);
        Ok(self.run(&sql, &args).await? == 1)
    }

    /// Inserts the row or replaces the one with the same primary key.
    pub(crate) async fn put_row<R: Record>(&mut self, row: &R) -> sqlx::Result<()> {
        if !self.save_row(row).await? {
            self.insert_row(row).await?;
        }
        Ok(())
    }

    pub(crate) async fn remove_row<R: Record>(&mut self, row: &R) -> sqlx::Result<bool> {
        let sql = format!("DELETE FROM {} WHERE {} = ?", R::TABLE, R::COLUMNS[..R::KEY].join(" = ? AND "));
        Ok(self.run(&sql, &row.args()[..R::KEY]).await? == 1)
    }

    /// The current version of a key, or its marker, is not current any more. Returns whether
    /// there was one.
    pub(crate) async fn end_current(&mut self, namespace: &str, logical_key: &str, now: i64) -> sqlx::Result<bool> {
        let sql = "UPDATE bucketweave_versions SET noncurrent_at = ?, updated_at = ? \
                   WHERE namespace = ? AND logical_key = ? AND noncurrent_at IS NULL";
        Ok(self.run(sql, args![now, now, key(namespace), key(logical_key)]).await? > 0)
    }

    /// The other copies that a transfer writes, and the row of its primary.
    pub(crate) async fn written_by(&mut self, namespace: &str, transfer: &str) -> Result<Vec<Replica>, Fail> {
        let tail = "transfer_id = ? AND namespace = ? AND state = 'writing' ORDER BY target_fp";
        self.select(tail, args![transfer, key(namespace)]).await
    }

    /// Targets on which a cleanup row will delete, or is deleting, this generation.
    pub(crate) async fn pending_deletions(
        &mut self,
        namespace: &str,
        logical_key: &str,
        generation: &str,
    ) -> sqlx::Result<BTreeSet<String>> {
        let sql = "SELECT target_fp FROM bucketweave_transfers WHERE namespace = ? AND logical_key = ? \
                   AND generation = ? AND kind = 'cleanup' AND state = 'pending'";
        let rows = self.query(sql, args![key(namespace), key(logical_key), generation]).await?;
        rows.iter().map(|row| row.text(0)).collect()
    }
}

pub(crate) async fn route(on: &mut impl Reads, namespace: &str, logical_key: &str) -> Result<Option<Route>, Fail> {
    let sql =
        format!("SELECT {ROUTE_COLUMNS} FROM bucketweave_routes WHERE namespace = ? AND logical_key = ?{}", on.lock());
    let rows = on.rows(&sql, args![key(namespace), key(logical_key)]).await?;
    Ok(rows.first().map(Route::read).transpose()?)
}

pub(crate) async fn version(on: &mut impl Reads, namespace: &str, generation: &str) -> Result<Option<Version>, Fail> {
    Ok(on.select("namespace = ? AND generation = ?", args![key(namespace), generation]).await?.pop())
}

/// Versions of a key, newest first.
pub(crate) async fn versions(
    on: &mut impl Reads,
    namespace: &str,
    logical_key: &str,
    before: Option<i64>,
    limit: Option<u32>,
) -> Result<Vec<Version>, Fail> {
    let limit = limit.map(|limit| format!(" LIMIT {limit}")).unwrap_or_default();
    let tail = format!("namespace = ? AND logical_key = ? AND revision < ? ORDER BY revision DESC{limit}");
    let before = before.unwrap_or(i64::MAX);
    on.select(&tail, args![key(namespace), key(logical_key), before]).await
}

pub(crate) async fn copies(on: &mut impl Reads, namespace: &str, generation: &str) -> Result<Vec<Replica>, Fail> {
    let tail = "namespace = ? AND generation = ? ORDER BY target_fp";
    on.select(tail, args![key(namespace), generation]).await
}

pub(crate) async fn parts(on: &mut impl Reads, transfer: &str) -> Result<Vec<Part>, Fail> {
    on.select("transfer_id = ? ORDER BY part_number", args![transfer]).await
}

pub(crate) async fn job(on: &mut impl Reads, namespace: &str, id: &str) -> Result<Option<Job>, Fail> {
    let tail = format!("id = ? AND namespace = ?{}", on.lock());
    Ok(on.select(&tail, args![id, key(namespace)]).await?.pop())
}

/// Keys that have versions, in the order of their bytes.
pub(crate) async fn versioned_keys(
    on: &mut impl Reads,
    namespace: &str,
    from: Position<'_>,
    limit: usize,
) -> Result<Vec<String>, Fail> {
    let (compare, bound) = from.condition();
    let sql = format!(
        "SELECT DISTINCT logical_key FROM bucketweave_versions WHERE namespace = ? AND logical_key {compare} ? \
         ORDER BY logical_key LIMIT {limit}"
    );
    let rows = on.rows(&sql, args![key(namespace), key(bound)]).await?;
    Ok(rows.iter().map(|row| row.text(0)).collect::<sqlx::Result<_>>()?)
}

/// Where a walk over the keys with a prefix goes on.
#[derive(Clone, Copy)]
pub(crate) struct Position<'a> {
    pub prefix: &'a str,
    /// The last key that is done.
    pub after: Option<&'a str>,
}

impl<'a> Position<'a> {
    fn condition(self) -> (&'static str, &'a str) {
        match self.after {
            Some(after) if after >= self.prefix => (">", after),
            _ => (">=", self.prefix),
        }
    }
}

impl Db {
    /// Keys with the prefix that are live or, with `versions`, have old versions, in order. An
    /// empty answer means that there are no more.
    pub(crate) async fn next_keys(
        &self,
        namespace: &str,
        from: Position<'_>,
        versions: bool,
    ) -> crate::Result<Vec<String>> {
        const PAGE: usize = 50;
        let live = self.live_routes(namespace, from.prefix, from.after, PAGE).await?;
        let mut keys: BTreeSet<String> = live.into_iter().map(|route| route.key).collect();
        if versions {
            let old = versioned_keys(&mut { self }, namespace, from, PAGE).await?;
            // Past the end of a full page the other list may have keys that it has not shown yet.
            let ends = [(keys.len(), keys.last()), (old.len(), old.last())];
            let end = ends.into_iter().filter(|(count, _)| *count == PAGE).filter_map(|(_, last)| last.cloned()).min();
            keys.extend(old);
            if let Some(end) = end {
                keys.retain(|key| *key <= end);
            }
        }
        Ok(keys.into_iter().take_while(|key| key.starts_with(from.prefix)).collect())
    }
}
