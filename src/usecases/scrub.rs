//! Are the stored bytes still what they were? (EXTENSIONS section 4)

use super::admission::check_key;
use super::copies::{copy_entry, save_copies};
use super::generations::{Generation, generation_of};
use super::imports::ends_everything;
use super::jobs::{Handler, JobInfo, NewJob, Step, Turn};
use super::read::Copy;
use crate::catalog::{Position, Replica, Version, args, key as key_arg, records, transact};
use crate::domain::failure::Class;
use crate::domain::jobs::JobKey;
use crate::domain::json::hex;
use crate::domain::listing::{decode_cursor, encode_cursor};
use crate::domain::state::text;
use crate::engine::{Access, Call, Engine};
use crate::error::{Code, Error, Result};
use futures_util::StreamExt;
use futures_util::future::BoxFuture;
use serde::Serialize;
use serde_json::json;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::sync::Arc;
use tokio::time::Instant;

/// Result of the check of one copy.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct CopyCheck {
    /// Provider that has it.
    pub provider_id: String,
    /// `ok`; `quarantined` or `missing`, and a repair is ordered; `skipped` without the key of an
    /// encrypted object; `unreachable`; `unknown` when copies differ and nobody knows which is
    /// right.
    pub outcome: &'static str,
    /// Why it is not `ok`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub code: Option<&'static str>,
}

/// Result of a run.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct ScrubReport {
    /// Copies looked at.
    pub examined: u64,
    /// Good copies.
    pub ok: u64,
    /// Copies with other bytes, which are not read any more.
    pub quarantined: u64,
    /// Copies that are gone.
    pub missing: u64,
    /// Copies that could not be checked.
    pub failed: u64,
    /// Encrypted copies without their key.
    pub skipped: u64,
    /// Bytes read.
    #[serde(serialize_with = "text")]
    pub bytes: u64,
    /// Where to go on. Absent when every key was looked at.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
}

impl ScrubReport {
    fn add(&mut self, checks: &[CopyCheck], bytes: i64) {
        self.bytes += bytes as u64;
        for check in checks {
            self.examined += 1;
            *match check.outcome {
                "ok" => &mut self.ok,
                "quarantined" => &mut self.quarantined,
                "missing" => &mut self.missing,
                "skipped" => &mut self.skipped,
                _ => &mut self.failed,
            } += 1;
        }
    }
}

/// Bounds of [`Scrub::run`].
#[derive(Clone, Debug)]
pub struct ScrubOptions {
    /// Only keys that begin with this.
    pub prefix: String,
    /// Keys to check at most, with all their versions. Default 100.
    pub max_items: u32,
    /// Starts no new key after so many bytes were read.
    pub max_bytes: Option<u64>,
    /// Cursor of the run before.
    pub cursor: Option<String>,
}

impl Default for ScrubOptions {
    fn default() -> Self {
        ScrubOptions { prefix: String::new(), max_items: 100, max_bytes: None, cursor: None }
    }
}

/// ETag and version of a copy.
type Names = (Option<String>, Option<String>);

/// The right bytes under other names than recorded.
struct Renamed {
    from: Names,
    to: Names,
}

impl Engine {
    /// Reads every copy completely. What differs is quarantined, what is gone is missing, and both
    /// are repaired from a healthy one. Returns the bytes read as well.
    async fn check_copies(self: &Arc<Self>, call: &Call, found: &Generation) -> Result<(Vec<CopyCheck>, i64)> {
        let holder = &found.holder;
        let mut checks = Vec::new();
        let mut hashes: BTreeMap<&str, String> = BTreeMap::new();
        let mut renamed: BTreeMap<&str, Renamed> = BTreeMap::new();
        let mut read = 0;
        let healthy: Vec<_> = found.healthy().collect();
        for copy in &healthy {
            // Every copy may take as long as a read may.
            let error = match self.hash_copy(&self.renewed(call), holder, copy).await {
                Ok((hash, now)) => {
                    hashes.insert(&copy.target_fp, hash);
                    renamed.extend(now.map(|now| (copy.target_fp.as_str(), now)));
                    read += copy.stored_size;
                    continue;
                }
                Err(error) => error,
            };
            let (outcome, code) = match error.code() {
                _ if ends_everything(&error) => return Err(error),
                Code::Integrity => ("quarantined", Code::Integrity),
                Code::KeyUnavailable => ("skipped", Code::KeyUnavailable),
                code if self.is_confirmed_missing(call, copy, &error).await => ("missing", code),
                code => ("unreachable", code),
            };
            checks.push(self.set_aside(call, holder, copy, outcome, code).await?);
        }
        let mut expected = holder.sha256.clone();
        if expected.is_none() {
            let mut distinct: Vec<_> = hashes.values().collect();
            distinct.sort();
            distinct.dedup();
            if distinct.len() > 1 {
                let unknown = |copy: &&&Replica| hashes.contains_key(copy.target_fp.as_str());
                checks.extend(healthy.iter().filter(unknown).map(|copy| CopyCheck {
                    provider_id: copy.provider_id.clone(),
                    outcome: "unknown",
                    code: Some(Code::Integrity.as_str()),
                }));
                return Ok((checks, read));
            }
            if hashes.len() == healthy.len() {
                expected = distinct.first().map(|hash| (*hash).clone());
            }
        }
        let mut good = Vec::new();
        for copy in &healthy {
            let Some(hash) = hashes.get(copy.target_fp.as_str()) else { continue };
            if expected.as_ref().is_some_and(|expected| expected != hash) {
                checks.push(self.set_aside(call, holder, copy, "quarantined", Code::Integrity).await?);
            } else {
                good.push(copy.target_fp.as_str());
                checks.push(CopyCheck { provider_id: copy.provider_id.clone(), outcome: "ok", code: None });
            }
        }
        for copy in found.copies.iter().filter(|copy| !copy.is_healthy() && copy.state != records::WRITING) {
            // Copies that were given up may be good after all, if anybody knows what is good.
            let hash = match &holder.sha256 {
                Some(_) => self.hash_copy(&self.renewed(call), holder, copy).await,
                None => Err(Error::new(Code::Integrity)),
            };
            match hash {
                Ok((hash, now)) => {
                    read += copy.stored_size;
                    if holder.sha256.as_ref() == Some(&hash) {
                        renamed.extend(now.map(|now| (copy.target_fp.as_str(), now)));
                        good.push(copy.target_fp.as_str());
                        checks.push(CopyCheck { provider_id: copy.provider_id.clone(), outcome: "ok", code: None });
                        continue;
                    }
                }
                Err(error) if ends_everything(&error) => return Err(error),
                Err(_) => {}
            }
            let outcome = if copy.state == records::MISSING { "missing" } else { "quarantined" };
            let code = copy.last_error.as_deref().and_then(Code::parse).map(Code::as_str);
            checks.push(CopyCheck { provider_id: copy.provider_id.clone(), outcome, code });
        }
        if !good.is_empty() {
            let learned = expected.filter(|_| holder.sha256.is_none());
            self.note_checked(call, holder, &good, learned, &renamed).await?;
        }
        Ok((checks, read))
    }

    async fn is_confirmed_missing(&self, call: &Call, copy: &Replica, error: &Error) -> bool {
        if error.cause() != Some(Class::Missing) || error.is_without_bucket() {
            return false;
        }
        match self.place_of(call, copy) {
            Some(place) => self.is_gone(call, &place).await,
            None => false,
        }
    }

    /// SHA-256 of the content as this copy has it, and its new names when it has others than
    /// recorded.
    async fn hash_copy(
        self: &Arc<Self>,
        call: &Call,
        holder: &Version,
        copy: &Replica,
    ) -> Result<(String, Option<Renamed>)> {
        let lost = || Error::new(Code::RouteUnavailable).with_provider(&copy.provider_id);
        let place = self.place_of(call, copy).ok_or_else(lost)?;
        let error = match self.hash_place(call, holder, place.clone()).await {
            Ok(hash) => return Ok((hash, None)),
            Err(error) => error,
        };
        // A provider that does not know a recorded version says so in one of these ways.
        let by_version = place.version.is_some() && matches!(error.cause(), Some(Class::Missing | Class::Invalid));
        // Only a hash that is known can tell whether these are the right bytes.
        if holder.sha256.is_none() || !(error.code() == Code::Integrity || by_version) {
            return Err(error);
        }
        let call = &self.renewed(call);
        let Some(now) = self.renamed(call, &place, copy.stored_size).await? else { return Err(error) };
        let names = Renamed {
            from: (copy.etag.clone(), copy.provider_version.clone()),
            to: (now.etag.clone(), now.version.clone()),
        };
        Ok((self.hash_place(call, holder, now).await?, Some(names)))
    }

    async fn hash_place(self: &Arc<Self>, call: &Call, holder: &Version, place: Copy) -> Result<String> {
        // Comparing here and not in the reader tells wrong bytes from other failures.
        let unknown = Version { sha256: None, ..holder.clone() };
        let mut content = self.open(call, &unknown, vec![place], None, false).await?;
        let mut hash = Sha256::new();
        while let Some(chunk) = content.next().await {
            hash.update(&chunk?);
        }
        Ok(hex(&hash.finalize()))
    }

    async fn set_aside(
        &self,
        call: &Call,
        holder: &Version,
        copy: &Replica,
        outcome: &'static str,
        code: Code,
    ) -> Result<CopyCheck> {
        if matches!(outcome, records::QUARANTINED | records::MISSING) {
            self.activate(&["replicas", "jobs"]).await?;
            self.flag_copy(call, &holder.logical_key, &holder.generation, &copy.target_fp, outcome, code).await?;
        }
        Ok(CopyCheck { provider_id: copy.provider_id.clone(), outcome, code: Some(code.as_str()) })
    }

    /// Stores the time of the check where a copy has a row, and the hash of an object that had
    /// none, and the new names of a copy. None is a new revision. A copy that was given up and is
    /// good can be read again.
    async fn note_checked(
        &self,
        call: &Call,
        holder: &Version,
        good: &[&str],
        sha256: Option<String>,
        renamed: &BTreeMap<&str, Renamed>,
    ) -> Result<()> {
        let now = self.now();
        let (namespace, key) = (call.namespace(), &holder.logical_key);
        transact!(&self.db, tx => {
            let route = tx.route(namespace, key).await?;
            let features = self.check_writable(&mut tx, namespace).await?;
            let generation = Some(holder.generation.as_str());
            let found = generation_of(&mut tx, &call.live, &features, route, key, generation, now).await?;
            let Some(mut found) = found else { return Ok(()) };
            let mut healed = Vec::new();
            for (fp, names) in renamed {
                let Some(copy) = found.copies.iter_mut().find(|copy| copy.target_fp == *fp) else { continue };
                // Somebody may have written it again meanwhile.
                if (&copy.etag, &copy.provider_version) != (&names.from.0, &names.from.1) {
                    continue;
                }
                (copy.etag, copy.provider_version) = names.to.clone();
                for table in ["routes", "versions"] {
                    if table == "routes" || features.has(table) {
                        let sql = format!(
                            "UPDATE bucketweave_{table} SET etag = ?, provider_version = ? \
                             WHERE namespace = ? AND logical_key = ? AND generation = ? AND target_fp = ?"
                        );
                        let (etag, version) = &names.to;
                        let args = args![etag, version, key_arg(namespace), key_arg(key), &holder.generation, *fp];
                        tx.run(&sql, args).await?;
                    }
                }
            }
            for copy in found.copies.iter_mut().filter(|copy| copy.state != records::WRITING) {
                if good.contains(&copy.target_fp.as_str()) {
                    if !copy.is_healthy() {
                        healed.push(copy.provider_id.clone());
                    }
                    records::HEALTHY.clone_into(&mut copy.state);
                    copy.last_error = None;
                    copy.verified_at = Some(now);
                    copy.updated_at = now;
                }
            }
            save_copies(&mut tx, &features, &found.copies).await?;
            if !healed.is_empty() {
                let copies = found.copies.clone();
                let after = self.repoint(&mut tx, &call.live, found, copies, now).await?;
                for provider in &healed {
                    self.journal(&mut tx, call, &features, copy_entry("copy.verified", &after, provider), now).await?;
                }
            }
            if let Some(sha256) = &sha256 {
                for table in ["routes", "versions"] {
                    if table == "routes" || features.has(table) {
                        let sql = format!(
                            "UPDATE bucketweave_{table} SET sha256 = ? \
                             WHERE namespace = ? AND logical_key = ? AND generation = ? AND sha256 IS NULL"
                        );
                        let args = args![sha256, key_arg(namespace), key_arg(key), &holder.generation];
                        tx.run(&sql, args).await?;
                    }
                }
            }
            Ok(())
        })?;
        Ok(())
    }

    /// Checks every copy of every generation of a key.
    async fn check_every_version(self: &Arc<Self>, call: &Call, key: &str) -> Result<(Vec<CopyCheck>, i64)> {
        let (mut checks, mut read) = (Vec::new(), 0);
        for holder in self.holders_of(call, key).await? {
            let found = match self.generation(call, key, &holder.generation).await {
                Ok(found) => found,
                // Deleted since it was listed.
                Err(error) if error.code() == Code::NotFound => continue,
                Err(error) => return Err(error),
            };
            let (more, bytes) = self.check_copies(call, &found).await?;
            checks.extend(more);
            read += bytes;
        }
        Ok((checks, read))
    }

    /// Everything that is stored under a key: the current object and the old versions.
    pub(crate) async fn holders_of(&self, call: &Call, key: &str) -> Result<Vec<Version>> {
        let mut holders = match self.features().await?.has("versions") {
            true => records::versions(&mut &self.db, call.namespace(), key, None, None).await?,
            false => Vec::new(),
        };
        holders.retain(|row| !row.is_marker());
        if let Some(route) = self.db.read_route(call.namespace(), key).await?.filter(|route| route.live) {
            holders.retain(|row| row.generation != route.generation);
            holders.insert(0, Version::of(&route));
        }
        Ok(holders)
    }

    async fn scrub(self: &Arc<Self>, call: &Call, options: &ScrubOptions) -> Result<ScrubReport> {
        let (namespace, prefix) = (call.namespace(), options.prefix.as_str());
        let mut after =
            options.cursor.as_deref().map(|cursor| decode_cursor(cursor, namespace, prefix, "")).transpose()?;
        let versions = self.features().await?.has("versions");
        let mut report = ScrubReport::default();
        let mut keys = 0;
        loop {
            let from = Position { prefix, after: after.as_deref() };
            let page = self.db.next_keys(namespace, from, versions).await?;
            if page.is_empty() {
                return Ok(report);
            }
            for key in page {
                let full = options.max_bytes.is_some_and(|max| report.bytes >= max);
                if keys >= options.max_items || full || Instant::now() >= call.deadline {
                    report.cursor = after.as_deref().map(|after| encode_cursor(namespace, prefix, "", after));
                    return Ok(report);
                }
                let (checks, read) = self.check_every_version(call, &key).await?;
                report.add(&checks, read);
                keys += 1;
                after = Some(key);
            }
        }
    }

    async fn sample(self: &Arc<Self>, call: &Call, count: u32) -> Result<ScrubReport> {
        // Generations are random, so whatever follows a random one is a random choice.
        let begin = format!("{:08x}", (self.random.unit() * f64::from(u32::MAX)) as u32);
        let mut report = ScrubReport::default();
        let mut left = count as usize;
        for compare in [">=", "<"] {
            let sql = format!(
                "SELECT logical_key FROM bucketweave_routes WHERE namespace = ? AND state = 'live' \
                 AND generation {compare} ? ORDER BY generation LIMIT {left}"
            );
            for row in self.db.query(&sql, args![key_arg(call.namespace()), &begin]).await? {
                if Instant::now() >= call.deadline {
                    return Ok(report);
                }
                left -= 1;
                let key = row
                    .text(0)
                    .map_err(|error| Error::new(Code::CatalogUnavailable).with_native(Some(error.into())))?;
                match self.live_generation(call, &key).await {
                    Ok(found) => {
                        let (checks, read) = self.check_copies(call, &found).await?;
                        report.add(&checks, read);
                    }
                    Err(error) if error.code() == Code::NotFound => {}
                    Err(error) => return Err(error),
                }
            }
            if left == 0 {
                break;
            }
        }
        Ok(report)
    }
}

/// Checks one key per step, with all its versions.
pub(crate) struct ScrubJob;

impl Handler for ScrubJob {
    fn step<'a>(&'a self, engine: &'a Arc<Engine>, turn: &'a mut Turn) -> BoxFuture<'a, Result<Step>> {
        Box::pin(async move {
            let prefix = turn.text_param("prefix")?;
            let from = Position { prefix: &prefix, after: turn.job.position.as_deref() };
            let versions = engine.features().await?.has("versions");
            let page = engine.db.next_keys(turn.call.namespace(), from, versions).await?;
            let Some(key) = page.into_iter().next() else {
                return Ok(Step { finished: true, ..Step::default() });
            };
            let (checks, bytes) = engine.check_every_version(&turn.call, &key).await?;
            let mut report = ScrubReport::default();
            report.add(&checks, bytes);
            Ok(Step {
                position: Some(key),
                done: report.ok as i64,
                failed: (report.quarantined + report.missing + report.failed) as i64,
                skipped: report.skipped as i64,
                bytes,
                ..Step::default()
            })
        })
    }
}

/// Reads copies completely, which costs requests and traffic at the provider. A bad copy is set
/// aside as evidence and replaced from a healthy one.
pub struct Scrub<'a> {
    pub(crate) engine: &'a Arc<Engine>,
    pub(crate) access: &'a Option<Arc<Access>>,
}

impl Scrub<'_> {
    async fn begin(&self, prefix: &str) -> Result<Call> {
        let call = self.engine.begin(self.access)?;
        if !prefix.is_empty() {
            check_key(prefix).map_err(|_| Error::argument("prefix"))?;
        }
        self.engine.authorize_with(&call, "maintain", None, Some(prefix)).await?;
        Ok(call)
    }

    /// Checks every copy of one object.
    pub async fn verify(&self, key: &str) -> Result<Vec<CopyCheck>> {
        let call = self.engine.begin(self.access)?;
        check_key(key)?;
        self.engine.authorize(&call, "maintain", Some(key)).await?;
        let found = self.engine.live_generation(&call, key).await?;
        Ok(self.engine.check_copies(&call, &found).await?.0)
    }

    /// Checks so many objects, picked by chance.
    pub async fn sample(&self, count: u32) -> Result<ScrubReport> {
        let call = self.begin("").await?;
        if !(1..=1000).contains(&count) {
            return Err(Error::argument("count"));
        }
        self.engine.sample(&call, count).await
    }

    /// Checks the next keys with all their versions.
    pub async fn run(&self, options: ScrubOptions) -> Result<ScrubReport> {
        let call = self.begin(&options.prefix).await?;
        if options.max_items == 0 {
            return Err(Error::argument("maxItems"));
        }
        self.engine.scrub(&call, &options).await
    }

    /// Starts a job that checks everything with the prefix once.
    pub async fn start(&self, prefix: &str) -> Result<JobInfo> {
        let call = self.begin(prefix).await?;
        let new = NewJob::new(JobKey::Scrub, json!({ "prefix": prefix }));
        Ok(JobInfo::new(self.engine.start_equal(&call, &new).await?, self.engine.now()))
    }
}
