//! Backup and restore of the catalog (EXTENSIONS section 8). The objects themselves stay where they
//! are.

use super::admission::groups;
use super::journal::{Entry, admin_change};
use super::publish::Doomed;
use crate::catalog::dump::{PAGE, sum};
use crate::catalog::{Fail, Features, Ledger, SUPPORTED_FEATURES, Tx, args, key, prepare, transact};
use crate::contract::Table;
use crate::domain::audit::Document;
use crate::domain::failure::LATE_WRITE_MS;
use crate::domain::json::{canonical, hex};
use crate::domain::limits::{Charge, MOST_BYTES, MOST_COUNTED, Metric, parse_charges};
use crate::domain::names::{published_key, random_id};
use crate::domain::snapshot::{Header, LEFT_OUT, Snapshot, Writer};
use crate::domain::state::text;
use crate::engine::{Access, Call, Engine, PLACE, RESTORED, SHARED, Sent};
use crate::error::{Code, Error, Result};
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use futures_util::StreamExt;
use futures_util::stream;
use serde::{Deserialize, Serialize};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::File;
use std::io::{BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::sync::Arc;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

#[cfg(feature = "transforms")]
use crate::ports::KeyProvider;

const PROBLEMS_LISTED: usize = 1000;
const WORKERS: usize = 8;
const PIECE: usize = 1 << 16;

/// What a backup takes.
#[derive(Clone, Default)]
pub struct BackupOptions {
    /// All namespaces of the database instead of that of the client.
    pub whole_database: bool,
    /// Encrypts the file.
    #[cfg(feature = "transforms")]
    pub keys: Option<Arc<dyn KeyProvider>>,
}

/// How a backup is restored.
#[derive(Clone, Default)]
pub struct RestoreOptions {
    /// Deletions begin at once, also of objects that were written after the backup and that this
    /// catalog knows nothing about. Without it they wait for [`Backups::verify`].
    pub accept_loss: bool,
    /// For an encrypted file.
    #[cfg(feature = "transforms")]
    pub keys: Option<Arc<dyn KeyProvider>>,
}

/// Result of a backup.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct BackupReport {
    /// `None` for the whole database.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub namespace: Option<String>,
    /// The moment it shows, ms since the epoch.
    pub created_at: i64,
    /// Rows by table.
    pub tables: BTreeMap<String, u64>,
    /// Length of the file.
    #[serde(serialize_with = "text")]
    pub bytes: u64,
    /// SHA-256 of the file.
    pub sha256: String,
    /// Whether it is encrypted.
    pub encrypted: bool,
}

/// Result of a restore.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct RestoreReport {
    /// `None` for a whole database.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub namespace: Option<String>,
    /// The moment the backup shows, ms since the epoch.
    pub created_at: i64,
    /// Rows by table.
    pub tables: BTreeMap<String, u64>,
    /// Whether deletions wait for [`Backups::verify`].
    pub deletions_paused: bool,
}

/// A recorded copy that is not as recorded.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct RestoreProblem {
    /// Namespace.
    pub namespace: String,
    /// Logical key.
    pub key: String,
    /// Generation.
    pub generation: String,
    /// Provider that should have it.
    pub provider_id: String,
    /// `missing`, `mismatched` or `unreachable`.
    pub outcome: &'static str,
}

/// What the providers say about the recorded copies.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct VerifyReport {
    /// Copies that are as recorded.
    pub recoverable: u64,
    /// Copies that are gone.
    pub missing: u64,
    /// Copies whose provider did not answer, or is not configured.
    pub unreachable: u64,
    /// Copies with another size or ETag.
    pub mismatched: u64,
    /// The first 1000 that are not recoverable.
    pub problems: Vec<RestoreProblem>,
    /// Whether deletions go on. They do not while a copy is unreachable.
    pub deletions_resumed: bool,
    /// Where to go on. Absent when every copy was looked at.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
}

/// How [`Backups::verify`] works.
#[derive(Clone, Debug)]
pub struct VerifyOptions {
    /// Lets deletions go on at once, without looking at any copy.
    pub accept_loss: bool,
    /// Rows to look at in this call. Default 1000.
    pub max_items: u32,
    /// Of the report before.
    pub cursor: Option<String>,
}

impl Default for VerifyOptions {
    fn default() -> Self {
        VerifyOptions { accept_loss: false, max_items: 1000, cursor: None }
    }
}

/// How far the check of a restore has come.
#[derive(Default, Serialize, Deserialize)]
struct Checked {
    after: Vec<String>,
    table: String,
    /// Whether every copy so far could be asked for.
    reached: bool,
}

impl Checked {
    fn read(cursor: &str) -> Result<Checked> {
        let bytes = URL_SAFE_NO_PAD.decode(cursor).ok();
        let found = bytes.and_then(|bytes| serde_json::from_slice(&bytes).ok());
        found.ok_or_else(|| Error::new(Code::InvalidCursor))
    }

    fn text(&self) -> String {
        URL_SAFE_NO_PAD.encode(canonical(&json!(self)))
    }
}

pub(super) fn io(error: std::io::Error) -> Error {
    Error::detail(Code::InvalidArgument, "the stream of the snapshot failed").with_native(Some(error.into()))
}

/// Private, and gone with its handle. Only the page cache is waited for, so the plain file calls do
/// not hold up the runtime.
fn spool() -> Result<File> {
    tempfile::tempfile().map_err(io)
}

async fn read_in(mut source: impl AsyncRead + Unpin) -> Result<BufReader<File>> {
    let mut file = spool()?;
    let mut piece = vec![0; PIECE];
    loop {
        match source.read(&mut piece).await.map_err(io)? {
            0 => return Ok(BufReader::new(file)),
            count => file.write_all(&piece[..count]).map_err(io)?,
        }
    }
}

async fn write_out(mut file: File, sink: &mut (impl AsyncWrite + Unpin)) -> Result<(u64, String)> {
    file.seek(SeekFrom::Start(0)).map_err(io)?;
    let (mut digest, mut size) = (Sha256::new(), 0);
    let mut piece = vec![0; PIECE];
    loop {
        let count = file.read(&mut piece).map_err(io)?;
        if count == 0 {
            sink.flush().await.map_err(io)?;
            return Ok((size, hex(&digest.finalize())));
        }
        digest.update(&piece[..count]);
        size += count as u64;
        sink.write_all(&piece[..count]).await.map_err(io)?;
    }
}

/// Opens a file and checks all of it, so that nothing is done with a part of it.
pub(super) async fn open_checked(
    source: impl AsyncRead + Unpin,
    options: &RestoreOptions,
) -> Result<Snapshot<BufReader<File>>> {
    let mut found = Snapshot::open(read_in(source).await?)?;
    let _ = options;
    #[cfg(feature = "transforms")]
    if let Some((descriptor, generation)) = found.descriptor()? {
        use crate::ports::WrappedKey;
        let no_key = || Error::detail(Code::KeyUnavailable, "the snapshot is encrypted");
        let keys = options.keys.as_ref().ok_or_else(no_key)?;
        let aad =
            crate::domain::transform::wrap_aad(found.header.namespace.as_deref().unwrap_or_default(), &generation);
        let wrapped = WrappedKey { kid: descriptor.kid, wdek: descriptor.wdek };
        let key = keys.unwrap(&wrapped, &aad).await;
        found.unlock(key.map_err(|error| no_key().with_native(Some(error)))?);
    }
    let mut rows = found.rows()?;
    while rows.next()?.is_some() {}
    if let Some(name) = found.header.features.iter().find(|name| !SUPPORTED_FEATURES.contains(&name.as_str())) {
        return Err(Error::detail(Code::Unsupported, format!("the snapshot has the feature {name}")));
    }
    Ok(found)
}

/// Runs out with the time of the call. Not with that of an ordinary transaction, because this one
/// takes as long as the catalog is large.
async fn in_time<T>(
    call: &Call,
    work: impl Future<Output = std::result::Result<T, Fail>>,
) -> std::result::Result<T, Fail> {
    let late = |_| Err(Error::new(Code::Timeout).into());
    tokio::time::timeout_at(call.deadline, work).await.unwrap_or_else(late)
}

async fn all_features(tx: &mut Tx, namespace: Option<&str>) -> sqlx::Result<BTreeSet<String>> {
    let sql = "SELECT value FROM bucketweave_cursors WHERE name = ?";
    let rows = match namespace {
        None => tx.query(sql, args![Features::CURSORS[0]]).await?,
        Some(own) => tx.query(&format!("{sql} AND namespace = ?"), args![Features::CURSORS[0], key(own)]).await?,
    };
    let mut names = BTreeSet::new();
    for row in rows {
        names.extend(row.text(0)?.split(',').filter(|name| !name.is_empty()).map(str::to_owned));
    }
    Ok(names)
}

fn field<'a>(row: &'a Document, name: &str) -> &'a str {
    row.get(name).map_or("", String::as_str)
}

fn int(row: &Document, name: &str) -> i64 {
    field(row, name).parse().unwrap_or(0)
}

/// Nobody who held a lease exists any more.
fn without_lease(table: &str, row: &mut Document, now: i64) {
    row.remove("lease_owner");
    row.insert("lease_until".to_owned(), "0".to_owned());
    row.insert("fence".to_owned(), (int(row, "fence") + 1).to_string());
    let interrupted = ["reserved", "transmitting", "uncertain", "verifying"].contains(&field(row, "state"));
    if table == "transfers" && interrupted {
        row.insert("next_at".to_owned(), int(row, "next_at").min(now).to_string());
    }
}

impl Engine {
    async fn write_snapshot(
        &self,
        tx: &mut Tx,
        options: &BackupOptions,
        namespace: Option<&str>,
        now: i64,
    ) -> std::result::Result<(File, BTreeMap<String, u64>), Fail> {
        let features = all_features(tx, namespace).await?;
        let header =
            Header { created_at: now, features: features.into_iter().collect(), namespace: namespace.map(Into::into) };
        #[cfg(feature = "transforms")]
        let encryption = match &options.keys {
            None => None,
            Some(keys) => {
                use crate::domain::snapshot::{CHUNK, Encryption};
                let mut dek = [0; 32];
                getrandom::fill(&mut dek).map_err(|error| Error::argument("random").with_native(Some(error.into())))?;
                let generation = random_id();
                let aad = crate::domain::transform::wrap_aad(namespace.unwrap_or_default(), &generation);
                let wrapped = keys.wrap(&dek, &aad).await;
                let wrapped = wrapped.map_err(|error| Error::new(Code::KeyUnavailable).with_native(Some(error)))?;
                let (kid, wdek) = (wrapped.kid, wrapped.wdek);
                let codec = crate::domain::transform::Codec::None;
                Some(Encryption { dek, kid, wdek, generation, chunk: CHUNK, codec })
            }
        };
        #[cfg(not(feature = "transforms"))]
        let _ = options;
        let mut writer = Writer::new(
            BufWriter::new(spool()?),
            &header,
            #[cfg(feature = "transforms")]
            encryption.as_ref(),
        )?;
        let mut counts = BTreeMap::new();
        for table in tx.present_tables().await? {
            if namespace.is_some() && table.short() == "usage" {
                // Other namespaces have their part in it. The restore counts again.
                continue;
            }
            let mut after = None;
            loop {
                let rows = tx.page(table, after.as_deref(), namespace, PAGE).await?;
                let Some(last) = rows.last() else { break };
                after = Some(table.position(last));
                for row in &rows {
                    writer.row(table.short(), row)?;
                }
                *counts.entry(table.short().to_owned()).or_default() += rows.len() as u64;
            }
        }
        let file = writer.finish()?.into_inner();
        Ok((file.map_err(|error| io(error.into_error()))?, counts))
    }

    /// Puts all rows into an empty catalog, or into a catalog without this namespace.
    async fn restore_rows(
        &self,
        tx: &mut Tx,
        call: &Call,
        found: &mut Snapshot<BufReader<File>>,
        accept_loss: bool,
    ) -> std::result::Result<BTreeMap<String, u64>, Fail> {
        let now = self.now();
        let conflict = |what: &str| Fail::from(Error::detail(Code::Conflict, what));
        let namespace = found.header.namespace.clone();
        tx.lock_gates(&groups(&call.live), now).await?;
        self.check_writable(tx, call.namespace()).await?;
        let tables: BTreeMap<&str, &Table> =
            tx.present_tables().await?.into_iter().map(|table| (table.short(), table)).collect();
        for (name, table) in &tables {
            match *name {
                // What opening the client recorded is there.
                "cursors" => continue,
                "usage" if namespace.is_some() => continue,
                "usage" => {
                    tx.run("DELETE FROM bucketweave_usage WHERE reserved = 0 AND committed = 0", &[]).await?;
                }
                _ => {}
            }
            if !tx.is_table_empty(table, namespace.as_deref()).await? {
                let what = if namespace.is_some() { "the namespace is not empty" } else { "the catalog is not empty" };
                return Err(conflict(what));
            }
        }
        let mut counts = BTreeMap::new();
        let mut ledger = Ledger::default();
        let mut given_up = Vec::new();
        let mut stored = BTreeMap::new();
        let too_much = || Error::detail(Code::Integrity, "the snapshot has more bytes than can be counted");
        let has_replicas = found.header.features.iter().any(|name| name == "replicas");
        let has_versions = found.header.features.iter().any(|name| name == "versions");
        let mut rows = found.rows()?;
        while let Some((name, mut row)) = rows.next()? {
            let table = tables.get(name).filter(|table| table.fits(&row));
            let misfit = || Error::detail(Code::Schema, format!("the snapshot has a row that does not fit {name}"));
            let table = *table.ok_or_else(misfit)?;
            *counts.entry(name.to_owned()).or_default() += 1;
            let foreign = match (&namespace, name) {
                (None, _) => false,
                (Some(_), "usage") => true,
                (Some(own), "parts") => {
                    let sql = "SELECT 1 FROM bucketweave_transfers WHERE id = ? AND namespace = ?";
                    tx.query(sql, args![field(&row, "transfer_id"), key(own)]).await?.is_empty()
                }
                (Some(own), _) => field(&row, "namespace") != own,
            };
            // Sealed content is a little larger than what it holds.
            let most = |column: &str| if column == "size" { MOST_BYTES } else { 2 * MOST_BYTES };
            for column in ["size", "stored_size"].into_iter().filter(|column| row.contains_key(*column)) {
                let size = field(&row, column).parse::<u64>().ok().filter(|size| *size <= most(column));
                let odd = || Error::detail(Code::Integrity, format!("a row of {name} has an impossible {column}"));
                let size = size.ok_or_else(odd)? as i64;
                if column == "stored_size" {
                    let bytes: &mut i64 = stored.entry(table.short()).or_default();
                    // No sum of them leaves 64 bits in the database then.
                    *bytes = bytes.saturating_add(size);
                }
            }
            let count = name == "usage" && field(&row, "metric") == "bytes";
            let count = count.then(|| int(&row, "committed").saturating_add(int(&row, "reserved")));
            if count.into_iter().chain(stored.values().copied()).any(|bytes| bytes > MOST_COUNTED) {
                return Err(too_much().into());
            }
            if foreign || name == "cursors" && LEFT_OUT.contains(&field(&row, "name")) {
                let what = format!("the snapshot has a row of {name} that does not belong in it");
                return Err(Error::detail(Code::Integrity, what).into());
            }
            if name == "cursors" {
                restore_cursor(tx, table, &row, now).await?;
                continue;
            }
            if ["transfers", "jobs", "outbox"].contains(&name) {
                let held = int(&row, "lease_until") != 0;
                if (field(&row, "kind"), field(&row, "state"), held) == ("direct", "issued", true) {
                    // Somebody was completing it and may have made the final copy. No key is written
                    // twice.
                    given_up.push(row.clone());
                    let generation = random_id();
                    let old = field(&row, "physical_key");
                    let prefix = old.strip_suffix(&format!("/g/{}", field(&row, "generation"))).unwrap_or(old);
                    row.insert("physical_key".to_owned(), published_key(prefix, &generation));
                    row.insert("generation".to_owned(), generation);
                }
                without_lease(name, &mut row, now);
            }
            if !tx.add_row(table, &row).await? {
                return Err(conflict(&format!("a row of {name} exists already")));
            }
            if namespace.is_some() && ["transfers", "replicas"].contains(&name) {
                let charges = parse_charges(field(&row, "charges")).ok_or_else(misfit)?;
                let writing = match name {
                    "transfers" => field(&row, "kind") != "cleanup",
                    _ => field(&row, "state") == "writing",
                };
                if writing { ledger.reserve(&charges) } else { ledger.commit(&charges) }
            }
        }
        for old in given_up {
            let row = Doomed {
                namespace: field(&old, "namespace"),
                key: field(&old, "logical_key"),
                generation: field(&old, "generation"),
                provider_id: field(&old, "provider_id"),
                target_fp: field(&old, "target_fp"),
                physical_key: field(&old, "physical_key"),
                version: None,
                size: int(&old, "stored_size"),
                policy_revision: field(&old, "policy_revision"),
                final_after: Some(now + LATE_WRITE_MS),
                // Nobody counted a final copy.
                charges: Vec::new(),
            };
            tx.insert_transfer(&row.row(now)).await?;
        }
        if let Some(namespace) = &namespace {
            self.count_objects(tx, call, namespace, &mut ledger, has_replicas, has_versions).await?;
            if !tx.has_room(&ledger).await? {
                return Err(too_much().into());
            }
            tx.apply(ledger, now).await?;
        }
        if !accept_loss {
            let place = namespace.as_deref().unwrap_or(SHARED);
            tx.put_cursor(place, RESTORED, &now.to_string(), now).await?;
        }
        let features = self.check_writable(tx, call.namespace()).await?;
        let entry = admin_change("restore");
        self.journal(tx, call, &features, entry, now).await?;
        Ok(counts)
    }

    pub(super) async fn restore_snapshot(
        &self,
        call: &Call,
        mut found: Snapshot<BufReader<File>>,
        accept_loss: bool,
    ) -> Result<RestoreReport> {
        if found.header.namespace.as_deref().is_some_and(|namespace| namespace != call.namespace()) {
            return Err(Error::detail(Code::Conflict, "the snapshot is of another namespace"));
        }
        let features: Vec<_> = found.header.features.iter().map(String::as_str).collect();
        prepare(&self.db, &features, self.may_migrate, self.now()).await?;
        let mut attempt = 0;
        let tables = loop {
            let outcome = match self.db.begin().await {
                Ok(mut tx) => {
                    let work = self.restore_rows(&mut tx, call, &mut found, accept_loss);
                    let done = in_time(call, work).await;
                    self.db.finish(tx, done).await
                }
                Err(fail) => Err(fail),
            };
            if let Some(done) = self.db.settle(outcome, &mut attempt).await {
                break done?;
            }
        };
        // This client works with what the catalog has now.
        self.features().await?;
        Ok(RestoreReport {
            namespace: found.header.namespace,
            created_at: found.header.created_at,
            tables,
            deletions_paused: !accept_loss,
        })
    }

    /// Charges the generations without replica rows. The charges of the others are in those.
    async fn count_objects(
        &self,
        tx: &mut Tx,
        call: &Call,
        namespace: &str,
        ledger: &mut Ledger,
        has_replicas: bool,
        has_versions: bool,
    ) -> std::result::Result<(), Fail> {
        let without_row = match has_replicas {
            true => {
                " AND NOT EXISTS (SELECT 1 FROM bucketweave_replicas c WHERE c.namespace = o.namespace \
                 AND c.generation = o.generation AND c.state <> 'writing')"
            }
            false => "",
        };
        let old = "o.kind = 'object' AND NOT EXISTS (SELECT 1 FROM bucketweave_routes r \
                   WHERE r.namespace = o.namespace AND r.logical_key = o.logical_key AND r.state = 'live' \
                   AND r.generation = o.generation)";
        let mut sources = vec![("routes", "o.state = 'live'")];
        sources.extend(has_versions.then_some(("versions", old)));
        for (table, condition) in sources {
            let sql = format!(
                "SELECT o.provider_id, o.target_fp, {}, COUNT(*) FROM bucketweave_{table} o \
                 WHERE o.namespace = ? AND {condition}{without_row} GROUP BY o.provider_id, o.target_fp",
                sum(tx.dialect(), "o.stored_size")
            );
            for row in tx.query(&sql, args![key(namespace)]).await? {
                let scope = call.live.scope(tx, namespace, &row.text(0)?, &row.text(1)?).await?;
                let charge = |metric, amount| Charge { scope: scope.clone(), metric, window: String::new(), amount };
                ledger.commit(&[charge(Metric::Bytes, row.int(2)?), charge(Metric::Objects, row.int(3)?)]);
            }
        }
        Ok(())
    }

    /// Whether the provider has a recorded copy.
    async fn look_at(&self, call: &Call, row: &Document) -> Result<&'static str> {
        let Some(target) = call.snap().recorded(field(row, "provider_id"), field(row, "target_fp")).cloned() else {
            return Ok("unreachable");
        };
        let mut sent = Sent::default();
        let version = row.get("provider_version").map(String::as_str);
        let head = self.head_key(call, &target, field(row, "physical_key"), version, &mut sent).await;
        self.record(&target, &sent).await?;
        Ok(match head {
            Err(_) => "unreachable",
            Ok(None) => "missing",
            Ok(Some(head)) => {
                let same_etag = match (row.get("etag"), &head.etag) {
                    (Some(recorded), Some(found)) => recorded == found,
                    _ => true,
                };
                match same_etag && head.size.to_string() == field(row, "stored_size") {
                    true => "recoverable",
                    false => "mismatched",
                }
            }
        })
    }
}

async fn restore_cursor(tx: &mut Tx, table: &Table, row: &Document, now: i64) -> std::result::Result<(), Fail> {
    let (namespace, name) = (field(row, "namespace"), field(row, "name"));
    let there = tx.cursors(namespace, &[name.to_owned()]).await?.remove(name);
    let differs = there.as_deref().is_some_and(|value| value != field(row, "value"));
    let conflict = |what: String| Err(Error::detail(Code::ConfigConflict, what).into());
    if let Some(provider) = name.strip_prefix("meta:target:").filter(|_| differs) {
        return conflict(format!("{provider}: another target"));
    }
    if name.starts_with("meta:scope:") && differs {
        return conflict("billing_group: the snapshot counts a target for another one".to_owned());
    }
    if let Some(there) = there {
        if name == Features::CURSORS[0] {
            // A feature that is on stays on.
            let all: BTreeSet<&str> =
                there.split(',').chain(field(row, "value").split(',')).filter(|name| !name.is_empty()).collect();
            let all = all.into_iter().collect::<Vec<_>>().join(",");
            return Ok(tx.put_cursor(namespace, name, &all, now).await?);
        }
        if name.starts_with("meta:group:") || name.starts_with(PLACE) {
            // What the running configuration says.
            return Ok(());
        }
        tx.remove_cursor(namespace, name).await?;
    }
    tx.add_row(table, row).await?;
    Ok(())
}

/// The copies of a page that no other row stands for.
async fn recorded_copies(
    tx: &mut Tx,
    table: &Table,
    after: &[String],
    namespace: Option<&str>,
    limit: usize,
) -> std::result::Result<Option<(Vec<Document>, Vec<String>, usize)>, Fail> {
    let mut rows = tx.page(table, Some(after), namespace, limit).await?;
    let read = rows.len();
    let Some(last) = rows.last().map(|row| table.position(row)) else { return Ok(None) };
    let mut elsewhere = BTreeSet::new();
    if table.short() != "replicas" && tx.present_tables().await?.iter().any(|table| table.short() == "replicas") {
        let owners: BTreeSet<_> = rows.iter().map(|row| field(row, "namespace").to_owned()).collect();
        for owner in owners {
            let own: Vec<_> = rows
                .iter()
                .filter(|row| field(row, "namespace") == owner)
                .map(|row| field(row, "generation"))
                .collect();
            let sql = format!(
                "SELECT DISTINCT generation FROM bucketweave_replicas \
                 WHERE namespace = ? AND state <> 'writing' AND generation IN ({})",
                vec!["?"; own.len()].join(", ")
            );
            let args: Vec<_> = std::iter::once(key(&owner)).chain(own.into_iter().map(Into::into)).collect();
            for row in tx.query(&sql, &args).await? {
                elsewhere.insert((owner.clone(), row.text(0)?));
            }
        }
    }
    rows.retain(|row| {
        // The current version is in its route.
        let is_current = table.short() == "versions" && !row.contains_key("noncurrent_at");
        !field(row, "physical_key").is_empty()
            && !["deleted", "writing"].contains(&field(row, "state"))
            && !is_current
            && !elsewhere.contains(&(field(row, "namespace").to_owned(), field(row, "generation").to_owned()))
    });
    Ok(Some((rows, last, read)))
}

/// Backups of the catalog. Without its catalog nobody knows which bytes belong to which key.
pub struct Backups<'a> {
    pub(crate) engine: &'a Arc<Engine>,
    pub(crate) access: &'a Option<Arc<Access>>,
}

impl Backups<'_> {
    /// Writes the catalog as it is at one moment. The sink gets it after all of it was read, so the
    /// database does not wait for a slow one.
    ///
    /// The file holds keys, metadata and tags. An error while it is written leaves a part of it in
    /// the sink, which no restore accepts.
    pub async fn create(&self, mut sink: impl AsyncWrite + Unpin, options: BackupOptions) -> Result<BackupReport> {
        let engine = self.engine;
        let call = engine.begin(self.access)?;
        let action = if options.whole_database { "admin" } else { "export" };
        engine.authorize(&call, action, None).await?;
        let namespace = (!options.whole_database).then(|| call.namespace());
        let now = engine.now();
        let mut tx = engine.db.begin_read().await?;
        let written = in_time(&call, engine.write_snapshot(&mut tx, &options, namespace, now)).await;
        let (file, tables) = engine.db.finish(tx, written).await?;
        let (bytes, sha256) = write_out(file, &mut sink).await?;
        let exported = || match options.whole_database {
            true => admin_change("backup"),
            false => Entry { action: Some("export"), ..Entry::default() },
        };
        engine.audit_after(&call, exported).await?;
        #[cfg(feature = "transforms")]
        let encrypted = options.keys.is_some();
        #[cfg(not(feature = "transforms"))]
        let encrypted = false;
        Ok(BackupReport { namespace: namespace.map(Into::into), created_at: now, tables, bytes, sha256, encrypted })
    }

    /// Puts a backup into an empty catalog, or that of one namespace into a catalog without it.
    /// `CONFLICT` when something is there. Nothing is written before all of the file was checked.
    ///
    /// Uploads that were open go on with their tokens and tickets. The deletion of bytes waits until
    /// [`Backups::verify`] found every recorded copy.
    pub async fn restore(&self, source: impl AsyncRead + Unpin, options: RestoreOptions) -> Result<RestoreReport> {
        let engine = self.engine;
        let call = engine.begin(self.access)?;
        engine.authorize(&call, "admin", None).await?;
        let found = open_checked(source, &options).await?;
        engine.restore_snapshot(&call, found, options.accept_loss).await
    }

    /// Asks the providers for the recorded copies after a restore, some at a time: call it with the
    /// cursor of the report until there is none. Deletions go on when all of them could be asked, or
    /// at once with `accept_loss`.
    pub async fn verify(&self, options: VerifyOptions) -> Result<VerifyReport> {
        let engine = self.engine;
        let call = &engine.begin(self.access)?;
        engine.authorize(call, "admin", None).await?;
        let mut report = VerifyReport::default();
        if options.max_items == 0 {
            return Err(Error::argument("maxItems"));
        }
        let mut place = match &options.cursor {
            Some(cursor) => Checked::read(cursor)?,
            None => Checked { reached: true, ..Checked::default() },
        };
        let whole = !engine.db.cursor_values(SHARED, &[RESTORED.to_owned()]).await?.is_empty();
        let namespace = (!whole).then(|| call.namespace());
        if !options.accept_loss {
            let more = self.look(call, namespace, options.max_items as usize, &mut place, &mut report).await?;
            report.cursor = more.then(|| place.text());
        }
        report.deletions_resumed = options.accept_loss || (report.cursor.is_none() && place.reached);
        if report.deletions_resumed {
            transact!(&engine.db, tx => {
                let features = engine.check_writable(&mut tx, call.namespace()).await?;
                let (of, name) = (namespace.unwrap_or(SHARED), [RESTORED.to_owned()]);
                if tx.cursors(of, &name).await?.is_empty() {
                    return Ok(());
                }
                tx.remove_cursor(of, RESTORED).await?;
                Ok(engine.journal(&mut tx, call, &features, admin_change("verify-restore"), engine.now()).await?)
            })?;
        }
        Ok(report)
    }

    /// Looks at the next copies. Returns whether some may be left.
    async fn look(
        &self,
        call: &Call,
        namespace: Option<&str>,
        most: usize,
        place: &mut Checked,
        report: &mut VerifyReport,
    ) -> Result<bool> {
        let engine = self.engine;
        let mut left = most;
        let mut tables = transact!(&engine.db, tx => { Ok(tx.present_tables().await?) })?;
        tables.retain(|table| ["routes", "versions", "replicas"].contains(&table.short()));
        let from = match place.table.as_str() {
            "" => 0,
            name => {
                let at = tables.iter().position(|table| table.short() == name);
                let fits = |at: &usize| tables[*at].primary_key.len() == place.after.len();
                at.filter(fits).ok_or_else(|| Error::new(Code::InvalidCursor))?
            }
        };
        for table in tables.into_iter().skip(from) {
            if place.table != table.short() {
                (place.table, place.after) = (table.short().to_owned(), Vec::new());
            }
            loop {
                if left == 0 {
                    return Ok(true);
                }
                // So few that a page is done long before the time of the call is over.
                let size = left.min(WORKERS * 4);
                let Some((rows, last, read)) = transact!(&engine.db, tx => {
                    recorded_copies(&mut tx, table, &place.after, namespace, size).await
                })?
                else {
                    break;
                };
                let looks = stream::iter(rows).map(|row| async move { (engine.look_at(call, &row).await, row) });
                let looks: Vec<_> = looks.buffered(WORKERS).collect().await;
                if call.is_over() {
                    // What a call without time found says nothing. The next one looks at this page again.
                    return if left < most { Ok(true) } else { Err(Error::new(Code::Timeout)) };
                }
                for (outcome, row) in looks {
                    let outcome = outcome?;
                    *match outcome {
                        "recoverable" => &mut report.recoverable,
                        "missing" => &mut report.missing,
                        "mismatched" => &mut report.mismatched,
                        _ => &mut report.unreachable,
                    } += 1;
                    place.reached &= outcome != "unreachable";
                    if outcome != "recoverable" && report.problems.len() < PROBLEMS_LISTED {
                        report.problems.push(RestoreProblem {
                            namespace: field(&row, "namespace").to_owned(),
                            key: field(&row, "logical_key").to_owned(),
                            generation: field(&row, "generation").to_owned(),
                            provider_id: field(&row, "provider_id").to_owned(),
                            outcome,
                        });
                    }
                }
                place.after = last;
                left -= read;
            }
        }
        Ok(false)
    }
}
