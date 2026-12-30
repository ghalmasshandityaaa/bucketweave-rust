//! History of a key, and what protects it: versions, retention and legal hold (EXTENSIONS
//! sections 1 and 2).

use super::admission::check_key;
use super::copying::CopyRequest;
use super::generations::{Generation, check_removable, find_generation, generation_of};
use super::journal::{Entry, admin_change};
use super::read::{Object, ObjectInfo};
use super::remove::DeleteReceipt;
use crate::catalog::{Fail, History, Ledger, Position, Replica, Tx, Version, records, transact};
use crate::domain::audit::{self, Details};
use crate::domain::limits::Op;
use crate::domain::listing::{decode_cursor, encode_cursor};
use crate::domain::names::is_id;
use crate::domain::range::ByteRange;
use crate::domain::state::{Receipt, text};
use crate::engine::{About, Access, Call, Engine, Sent, unsupported};
use crate::error::{Code, Error, Result};
use crate::health::Traffic;
use serde::Serialize;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::Instant;

const STATE: &str = "meta:versions";

/// One version of a key.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct VersionInfo {
    /// Logical key.
    pub key: String,
    /// Generation. A marker has an id of its own here.
    pub generation: String,
    /// Route revision at which it was published.
    #[serde(serialize_with = "text")]
    pub revision: i64,
    /// `object`, or `marker` for a delete.
    pub kind: String,
    /// Whether the key delivers it now.
    pub current: bool,
    /// Logical size.
    #[serde(serialize_with = "text")]
    pub size: u64,
    /// SHA-256 of the content, when known.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sha256: Option<String>,
    /// Content type.
    pub content_type: String,
    /// User metadata.
    pub metadata: BTreeMap<String, String>,
    /// Tags.
    pub tags: BTreeMap<String, String>,
    /// Creation, ms since the epoch.
    pub created_at: i64,
    /// When it stopped being current, ms since the epoch.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub noncurrent_at: Option<i64>,
    /// `governance` or `compliance`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retention_mode: Option<String>,
    /// End of the retention, ms since the epoch.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retain_until: Option<i64>,
    /// Whether it is under legal hold.
    pub legal_hold: bool,
}

impl VersionInfo {
    fn new(row: Version, current: bool) -> Result<Self> {
        let map = |text: &str| serde_json::from_str(text).map_err(|_| Error::new(Code::CatalogUnavailable));
        Ok(VersionInfo {
            metadata: map(&row.metadata)?,
            tags: map(&row.tags)?,
            key: row.logical_key,
            generation: row.generation,
            revision: row.revision,
            kind: row.kind,
            current,
            size: row.size as u64,
            sha256: row.sha256,
            content_type: row.content_type,
            created_at: row.created_at,
            noncurrent_at: row.noncurrent_at,
            retention_mode: row.retention_mode,
            retain_until: row.retain_until,
            legal_hold: row.legal_hold != 0,
        })
    }
}

/// Who may end a retention early.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RetentionMode {
    /// Whoever is allowed `bypass-retention`.
    Governance,
    /// Nobody.
    Compliance,
}

impl RetentionMode {
    fn as_str(self) -> &'static str {
        match self {
            RetentionMode::Governance => "governance",
            RetentionMode::Compliance => "compliance",
        }
    }
}

/// How long a version has to stay.
#[derive(Clone, Copy, Debug)]
pub struct Retention {
    /// Who may end it early.
    pub mode: RetentionMode,
    /// End, ms since the epoch.
    pub until: i64,
    /// Also lets the provider keep the bytes. Needs the capability `objectLock`.
    pub provider_enforced: bool,
}

/// Bounds of [`Versions::purge`].
#[derive(Clone, Debug)]
pub struct PurgeOptions {
    /// Only versions that stopped being current at least this long ago.
    pub older_than: Duration,
    /// The newest old versions of a key that stay.
    pub keep_last: u32,
    /// Only keys that begin with this.
    pub prefix: String,
    /// Versions to remove at most. Default 100.
    pub max_items: u32,
    /// Cursor of the call before.
    pub cursor: Option<String>,
}

impl Default for PurgeOptions {
    fn default() -> Self {
        PurgeOptions { older_than: Duration::ZERO, keep_last: 0, prefix: String::new(), max_items: 100, cursor: None }
    }
}

/// Result of [`Versions::purge`].
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct PurgeReport {
    /// Keys looked at.
    pub examined: u64,
    /// Versions removed, markers included.
    pub removed: u64,
    /// Versions that retention or a legal hold keeps.
    pub protected: u64,
    /// Bytes of the removed versions.
    #[serde(serialize_with = "text")]
    pub bytes_released: u64,
    /// Where to go on. Absent when every key was looked at.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
}

fn check_generation(key: &str, generation: &str) -> Result<()> {
    check_key(key)?;
    if is_id(generation) { Ok(()) } else { Err(Error::argument("generation")) }
}

/// Whether `new` would keep a version for a shorter time or less strictly than `old` does now.
fn is_weaker(old: &Version, new: &Retention, now: i64) -> bool {
    let Some(until) = old.retain_until.filter(|until| *until > now) else {
        return false;
    };
    let strict = old.retention_mode.as_deref() == Some("compliance");
    new.until < until || (strict && new.mode == RetentionMode::Governance)
}

impl Engine {
    async fn switch_versions(&self, call: &Call, state: &str) -> Result<()> {
        self.activate(&["versions"]).await?;
        let now = self.now();
        transact!(&self.db, tx => {
            let known = tx.lock_cursor(call.namespace(), STATE, now).await?;
            let features = self.check_writable(&mut tx, call.namespace()).await?;
            if known == state {
                return Ok(());
            }
            tx.put_cursor(call.namespace(), STATE, state, now).await?;
            let entry = admin_change(if state == "enabled" { "enable-versions" } else { "suspend-versions" });
            Ok(self.journal(&mut tx, call, &features, entry, now).await?)
        })?;
        Ok(())
    }

    /// Newest first. An object that is older than the feature is listed as it is.
    async fn list_versions(&self, call: &Call, key: &str, before: Option<i64>, limit: u32) -> Result<Vec<VersionInfo>> {
        let route = self.db.read_route(call.namespace(), key).await?.filter(|route| route.live);
        let rows = match self.features().await?.has("versions") {
            true => records::versions(&mut &self.db, call.namespace(), key, before, Some(limit)).await?,
            false => Vec::new(),
        };
        let mut listed = Vec::with_capacity(rows.len() + 1);
        if let Some(route) = &route
            && before.is_none_or(|before| route.revision < before)
            && !rows.iter().any(|row| row.generation == route.generation)
            && self.version_of(call, &route.generation).await?.is_none()
        {
            listed.push(VersionInfo::new(Version::row_of(route), true)?);
        }
        for row in rows {
            let current = route.as_ref().is_some_and(|route| route.generation == row.generation);
            listed.push(VersionInfo::new(row, current)?);
        }
        listed.truncate(limit as usize);
        Ok(listed)
    }

    async fn version_of(&self, call: &Call, generation: &str) -> Result<Option<Version>> {
        match self.features().await?.has("versions") {
            true => Ok(records::version(&mut &self.db, call.namespace(), generation).await?),
            false => Ok(None),
        }
    }

    /// Any stored generation of a key.
    pub(crate) async fn generation(&self, call: &Call, key: &str, generation: &str) -> Result<Generation> {
        let features = self.features().await?;
        let mut db = &self.db;
        let found = find_generation(&mut db, &call.live, &features, key, Some(generation), self.now()).await?;
        found.ok_or_else(|| Error::new(Code::NotFound))
    }

    /// Deletes one old version for good, for a caller that is allowed to.
    pub(crate) async fn remove_version(&self, call: &Call, key: &str, generation: &str) -> Result<DeleteReceipt> {
        let live = &call.live;
        let now = self.now();
        let mut attempted = None;
        let removed = transact!(&self.db, tx => {
            let route = tx.route(call.namespace(), key).await?;
            let features = self.check_writable(&mut tx, call.namespace()).await?;
            if route.as_ref().is_some_and(|route| route.live && route.generation == generation) {
                let hint = "the version is the current one; delete the key first";
                return Err(Error::detail(Code::Conflict, hint).into());
            }
            let row = match features.has("versions") {
                true => records::version(&mut tx, call.namespace(), generation).await?,
                false => None,
            };
            let row = row.filter(|row| row.logical_key == key).ok_or_else(|| Error::new(Code::NotFound))?;
            let mut cleanups = Vec::new();
            if !row.is_marker() {
                check_removable(Some(&row), now)?;
                let mut ledger = Ledger::default();
                cleanups = self.discard(&mut tx, live, &features, &row, &mut ledger, now).await?;
                tx.apply(ledger, now).await?;
            }
            tx.remove_row(&row).await?;
            let revision = route.map_or(row.revision, |route| route.revision);
            let entry = Entry {
                action: Some("permanent-delete"),
                key: Some(key),
                revision: Some(revision),
                generation: Some(generation),
                provider: Some(row.provider_id.as_str()).filter(|id| !id.is_empty()),
                operation: cleanups.first().map(|row| row.id.as_str()),
                bytes: Some(row.size),
                ..Entry::default()
            };
            self.journal(&mut tx, call, &features, entry, now).await?;
            attempted = Some((row.is_marker(), revision, cleanups.clone()));
            Ok((row.is_marker(), revision, cleanups))
        });
        let (marker, revision, cleanups) = match (removed, attempted) {
            (Ok(removed), _) => removed,
            (Err(failed), Some(removed)) if failed.unknown && self.version_of(call, generation).await?.is_none() => {
                removed
            }
            (Err(failed), _) => return Err(failed.error),
        };
        let physical = if marker { "none" } else { self.clean_now(call, &cleanups).await };
        Ok(DeleteReceipt {
            key: key.to_owned(),
            deleted: true,
            revision,
            physical,
            operation_id: cleanups.into_iter().next().map(|row| row.id),
        })
    }

    async fn purge(&self, call: &Call, options: &PurgeOptions) -> Result<PurgeReport> {
        let mut report = PurgeReport::default();
        let (namespace, prefix) = (call.namespace(), options.prefix.as_str());
        let mut after =
            options.cursor.as_deref().map(|cursor| decode_cursor(cursor, namespace, prefix, "")).transpose()?;
        if !self.features().await?.has("versions") {
            return Ok(report);
        }
        let limit = self.now() - i64::try_from(options.older_than.as_millis()).unwrap_or(i64::MAX);
        loop {
            let from = Position { prefix, after: after.as_deref() };
            let keys = records::versioned_keys(&mut &self.db, namespace, from, 50).await?;
            let is_last = keys.len() < 50;
            for key in keys {
                if !key.starts_with(prefix) {
                    return Ok(report);
                }
                let rows = records::versions(&mut &self.db, namespace, &key, None, None).await?;
                for row in outdated(rows, limit, options.keep_last as usize) {
                    if report.removed >= options.max_items.into() || Instant::now() >= call.deadline {
                        // The next call looks at this key again.
                        report.cursor = Some(encode_cursor(namespace, prefix, "", after.as_deref().unwrap_or("")));
                        return Ok(report);
                    }
                    match self.remove_version(call, &key, &row.generation).await {
                        Ok(_) => {
                            report.removed += 1;
                            report.bytes_released += row.stored_size as u64;
                        }
                        Err(error) if error.code() == Code::Retention => report.protected += 1,
                        // Someone else removed it, or made it current.
                        Err(error) if matches!(error.code(), Code::NotFound | Code::Conflict) => {}
                        Err(error) => return Err(error),
                    }
                }
                report.examined += 1;
                after = Some(key);
            }
            if is_last {
                return Ok(report);
            }
        }
    }

    /// Changes the protection of a generation. Its versions row is made if it has none.
    async fn protect(
        &self,
        call: &Call,
        key: &str,
        generation: &str,
        (action, details): (&'static str, Details),
        change: impl Fn(&mut Version, i64) -> Result<()>,
    ) -> Result<VersionInfo> {
        self.activate(&["versions"]).await?;
        // A state is never taken away again, so only the first one has to be written.
        let is_first = self.features().await?.history == History::Off;
        let now = self.now();
        let (version, current) = transact!(&self.db, tx => {
            // Before the route, as everywhere. Somebody may have turned versions on since.
            if is_first && tx.lock_cursor(call.namespace(), STATE, now).await?.is_empty() {
                tx.put_cursor(call.namespace(), STATE, "suspended", now).await?;
            }
            let route = tx.route(call.namespace(), key).await?;
            let features = self.check_writable(&mut tx, call.namespace()).await?;
            let found =
                generation_of(&mut tx, &call.live, &features, route, key, Some(generation), now).await?;
            let found = found.ok_or_else(|| Error::new(Code::NotFound))?;
            let version = self.row_of(&mut tx, &found).await?;
            let mut next = version.clone();
            change(&mut next, now)?;
            next.updated_at = now;
            tx.save_row(&next).await?;
            let entry = Entry {
                action: Some(action),
                key: Some(key),
                revision: found.latest,
                generation: Some(generation),
                provider: Some(&found.holder.provider_id),
                details: details.clone(),
                ..Entry::default()
            };
            self.journal(&mut tx, call, &features, entry, now).await?;
            Ok((next, found.route.is_some()))
        })?;
        VersionInfo::new(version, current)
    }

    async fn row_of(&self, tx: &mut Tx, found: &Generation) -> std::result::Result<Version, Fail> {
        if let Some(version) = &found.version {
            return Ok(version.clone());
        }
        let row = found.route.as_ref().map_or_else(|| found.holder.clone(), Version::row_of);
        tx.insert_row(&row).await?;
        Ok(row)
    }

    async fn set_retention(
        &self,
        call: &Call,
        key: &str,
        generation: &str,
        retention: Retention,
    ) -> Result<VersionInfo> {
        let found = self.generation(call, key, generation).await?;
        let weaker = found.version.as_ref().filter(|version| is_weaker(version, &retention, self.now()));
        let what = audit::retention(retention.mode.as_str(), retention.until, weaker.is_some());
        if let Some(version) = weaker {
            if version.retention_mode.as_deref() == Some("compliance") {
                return Err(Error::detail(Code::Retention, "compliance retention cannot be shortened"));
            }
            if version.provider_enforced != 0 {
                return Err(Error::detail(Code::Retention, "the provider keeps the bytes until the retention ends"));
            }
            let about = About { key: Some(key), generation: Some(generation), ..About::default() };
            self.authorize_about(call, "bypass-retention", about).await?;
        }
        if retention.provider_enforced {
            for copy in found.healthy() {
                self.lock_copy(call, copy, retention).await?;
            }
        }
        // What was looked at, so that nobody loosens a protection that this call did not see.
        let seen = found.version.map(|version| (version.retention_mode, version.retain_until));
        self.protect(call, key, generation, what, move |version, now| {
            let same = seen
                .as_ref()
                .is_some_and(|(mode, until)| (mode, until) == (&version.retention_mode, &version.retain_until));
            if !same && is_weaker(version, &retention, now) {
                return Err(Error::detail(Code::Conflict, "the retention was changed meanwhile"));
            }
            version.retention_mode = Some(retention.mode.as_str().to_owned());
            version.retain_until = Some(retention.until);
            version.provider_enforced |= i64::from(retention.provider_enforced);
            Ok(())
        })
        .await
    }

    /// Object lock at the provider, before the catalog relies on it.
    async fn lock_copy(&self, call: &Call, copy: &Replica, retention: Retention) -> Result<()> {
        if retention.until <= self.now() {
            return Err(Error::argument("until"));
        }
        let missing = || Error::detail(Code::Unsupported, "capability objectLock").with_provider(&copy.provider_id);
        let target = call.snap().recorded(&copy.provider_id, &copy.target_fp);
        let target = target.filter(|target| target.has("objectLock")).ok_or_else(missing)?;
        let backend = call.live.backend(target)?;
        let locker = backend.locker.as_ref().ok_or_else(|| unsupported(target, "objectLock"))?;
        self.record(target, &Sent::one(Op::Put)).await?;
        let compliance = retention.mode == RetentionMode::Compliance;
        let lock = locker.lock_until(&copy.physical_key, copy.provider_version.as_deref(), compliance, retention.until);
        let locked = self.request(call, target, Op::Put, Traffic::Write, || 0, lock).await;
        locked.map_err(|missed| missed.into_error(target))
    }
}

/// The rows of a key, newest first, that a purge removes.
fn outdated(rows: Vec<Version>, limit: i64, keep_last: usize) -> Vec<Version> {
    let is_old = |row: &Version| row.noncurrent_at.is_some_and(|at| at <= limit);
    let count = rows.len();
    let mut objects = 0;
    let mut newest = None;
    let mut gone = Vec::new();
    for row in rows {
        if row.noncurrent_at.is_none() {
            newest = Some(row).filter(|row| row.is_marker() && row.created_at <= limit);
            continue;
        }
        if !row.is_marker() {
            objects += 1;
            if objects <= keep_last {
                continue;
            }
        }
        if is_old(&row) {
            gone.push(row);
        }
    }
    // A marker that hides nothing any more is only a row.
    if let Some(marker) = newest.filter(|_| gone.len() + 1 == count) {
        gone.push(marker);
    }
    gone
}

/// Old versions of objects. Once turned on, an overwrite or a delete keeps what was there.
pub struct Versions<'a> {
    pub(crate) engine: &'a Arc<Engine>,
    pub(crate) access: &'a Option<Arc<Access>>,
}

impl Versions<'_> {
    async fn begin(&self, action: &'static str, key: &str, generation: &str) -> Result<Call> {
        let call = self.engine.begin(self.access)?;
        check_generation(key, generation)?;
        let about = About { key: Some(key), generation: Some(generation), ..About::default() };
        self.engine.authorize_about(&call, action, about).await?;
        Ok(call)
    }

    /// Keeps versions from now on, for the whole namespace.
    pub async fn enable(&self) -> Result<()> {
        let call = self.engine.begin(self.access)?;
        self.engine.authorize(&call, "admin", None).await?;
        self.engine.switch_versions(&call, "enabled").await
    }

    /// Makes no new versions. Those that exist stay.
    pub async fn suspend(&self) -> Result<()> {
        let call = self.engine.begin(self.access)?;
        self.engine.authorize(&call, "admin", None).await?;
        self.engine.switch_versions(&call, "suspended").await
    }

    /// Versions and delete markers of a key, newest first. For the next page give the revision of
    /// the last one.
    pub async fn list(&self, key: &str, limit: u32, before_revision: Option<i64>) -> Result<Vec<VersionInfo>> {
        let call = self.engine.begin(self.access)?;
        check_key(key)?;
        self.engine.authorize(&call, "version-read", Some(key)).await?;
        if !(1..=1000).contains(&limit) {
            return Err(Error::argument("limit"));
        }
        self.engine.list_versions(&call, key, before_revision, limit).await
    }

    /// Facts about one version, from the catalog.
    pub async fn head(&self, key: &str, generation: &str) -> Result<ObjectInfo> {
        let call = self.begin("version-read", key, generation).await?;
        ObjectInfo::new(self.engine.generation(&call, key, generation).await?.holder)
    }

    /// Opens one version, or a part of it.
    pub async fn get(&self, key: &str, generation: &str, range: Option<ByteRange>) -> Result<Object> {
        let range = range.map(ByteRange::check).transpose()?;
        let call = self.begin("version-read", key, generation).await?;
        let found = self.engine.generation(&call, key, generation).await?;
        let copies = found.route.map(|route| route.copies);
        self.engine.object(&call, found.holder, copies, range).await
    }

    /// Makes an old version current again, as a new generation. The old one stays.
    pub async fn restore(&self, key: &str, generation: &str, idempotency_token: Option<&str>) -> Result<Receipt> {
        let mut call = self.begin("version-read", key, generation).await?;
        self.engine.authorize(&call, "copy-destination", Some(key)).await?;
        call.restores = true;
        let request = CopyRequest::restore(key, generation, idempotency_token)?;
        if let Some((receipt, _)) = self.engine.earlier_copy(&call, &request).await? {
            return Ok(receipt);
        }
        let found = self.engine.generation(&call, key, generation).await?;
        if found.route.is_some() {
            return Err(Error::detail(Code::Conflict, "the version is the current one"));
        }
        self.engine.copy_generation(&call, found, &request, true, Some("copy-destination")).await
    }

    /// Deletes one old version, or a marker, for good. The current version is a `CONFLICT`:
    /// delete the key first.
    pub async fn delete(&self, key: &str, generation: &str) -> Result<DeleteReceipt> {
        let call = self.begin("permanent-delete", key, generation).await?;
        self.engine.remove_version(&call, key, generation).await
    }

    /// Deletes old versions for good, key by key.
    pub async fn purge(&self, options: PurgeOptions) -> Result<PurgeReport> {
        let call = self.engine.begin(self.access)?;
        if !options.prefix.is_empty() {
            check_key(&options.prefix).map_err(|_| Error::argument("prefix"))?;
        }
        if options.max_items == 0 {
            return Err(Error::argument("maxItems"));
        }
        self.engine.authorize_with(&call, "permanent-delete", None, Some(&options.prefix)).await?;
        self.engine.purge(&call, &options).await
    }

    /// Keeps a version until a time. Until then nothing in this library deletes its bytes. Longer
    /// is always possible; shorter only for `governance`, with the right `bypass-retention`.
    pub async fn set_retention(&self, key: &str, generation: &str, retention: Retention) -> Result<VersionInfo> {
        let call = self.begin("write", key, generation).await?;
        self.engine.set_retention(&call, key, generation, retention).await
    }

    /// Keeps a version until the hold is taken away, which needs `bypass-retention`.
    pub async fn set_legal_hold(&self, key: &str, generation: &str, on: bool) -> Result<VersionInfo> {
        let what = audit::legal_hold(on);
        let call = self.begin(what.0, key, generation).await?;
        self.engine
            .protect(&call, key, generation, what, |version, _| {
                version.legal_hold = on.into();
                Ok(())
            })
            .await
    }
}
