//! Objects that are in a bucket already: looked at, recorded where they are, or copied
//! (EXTENSIONS section 11).

use super::admission::{DEFAULT_TYPE, Draft, Wish, check_key, checked_size};
use super::jobs::{Handler, JobInfo, KeyResult, NewJob, Step, Turn};
use super::journal::Entry;
use super::put::Way;
use crate::body::Body;
use crate::catalog::places::taken_keys;
use crate::catalog::{Ledger, Route, Version, transact};
use crate::domain::config::Target;
use crate::domain::jobs::JobKey;
use crate::domain::limits::{Mode, Op, occupancy};
use crate::domain::names::{is_key, random_id, upstream_kind};
use crate::domain::state::{Kind, Receipt, text};
use crate::engine::{Access, Call, Engine, Facts, Missed, Sent, provider_error, unsupported};
use crate::error::{Code, Error, NativeError, Result};
use crate::health::Traffic;
use crate::ports::{ListedPage, ObjectHead, UploadStream};
use bytes::Bytes;
use futures_util::future::BoxFuture;
use futures_util::stream::{self, StreamExt};
use serde::Serialize;
use serde_json::json;
use std::collections::BTreeSet;
use std::sync::Arc;

const ORIGIN: &str = "import";
const PAGE: u32 = 100;

/// Who the bytes of an adopted object belong to.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Ownership {
    /// Somebody else: this library never deletes them.
    #[default]
    External,
    /// This library, from now on.
    Managed,
}

impl Ownership {
    fn as_str(self) -> &'static str {
        match self {
            Ownership::External => "external",
            Ownership::Managed => "managed",
        }
    }
}

/// How objects are brought in.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ImportMode {
    /// Recorded where they are.
    Adopt(Ownership),
    /// Copied into new objects. The originals stay as they are.
    Copy,
}

impl ImportMode {
    /// What the caller has to be allowed to do.
    fn action(self) -> &'static str {
        match self {
            ImportMode::Adopt(_) => "write",
            ImportMode::Copy => "copy-destination",
        }
    }
}

/// An object of the bucket.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct UpstreamObject {
    /// Its key at the provider.
    pub key: String,
    /// Length in bytes.
    #[serde(serialize_with = "text")]
    pub size: u64,
    /// ETag of the provider.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub etag: Option<String>,
    /// `managed` when the catalog knows it, `foreign` when it is below the prefix of this library
    /// without being known, else `external`.
    pub kind: &'static str,
}

/// Part of a scan.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct UpstreamPage {
    /// In the byte order of their keys.
    pub objects: Vec<UpstreamObject>,
    /// Present when something follows.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
}

/// Which part of a bucket to scan.
#[derive(Clone, Debug, Default)]
pub struct ScanOptions {
    /// Beginning of the upstream keys.
    pub prefix: String,
    /// Cursor of the page before.
    pub cursor: Option<String>,
    /// 1 to 1000. Default 1000.
    pub limit: Option<u32>,
}

/// An item that ended this way is met again: nobody knows whether it can be done.
pub(crate) const OUT_OF_TIME: Option<&str> = Some("TIMEOUT");

/// No other object can be worked on either.
pub(crate) fn is_away(error: &Error) -> bool {
    matches!(error.code(), Code::CatalogUnavailable | Code::Closed)
}

/// Not the fault of one object: a job stops before it, and meets it again.
pub(crate) fn ends_everything(error: &Error) -> bool {
    is_away(error) || error.code() == Code::Timeout
}

impl Engine {
    async fn list_upstream(
        &self,
        call: &Call,
        target: &Target,
        prefix: &str,
        after: &str,
        limit: u32,
    ) -> Result<ListedPage> {
        let backend = call.live.backend(target)?;
        let lister =
            backend.lister.as_ref().filter(|_| target.has("list")).ok_or_else(|| unsupported(target, "list"))?;
        let mut attempts = 0;
        loop {
            self.record(target, &Sent::one(Op::List)).await?;
            attempts += 1;
            let list = lister.list(prefix, after, limit);
            match self.request(call, target, Op::List, Traffic::Read, || 0, list).await {
                Ok(page) => return Ok(page),
                Err(missed) => {
                    self.read_again(call, missed, attempts).await.map_err(|missed| missed.into_error(target))?;
                }
            }
        }
    }

    async fn head_upstream(&self, call: &Call, target: &Target, upstream: &str) -> Result<ObjectHead> {
        let mut sent = Sent::default();
        let found = self.head_key(call, target, upstream, None, &mut sent).await;
        self.record(target, &sent).await?;
        let missing = || Error::detail(Code::NotFound, "the store has no such key").with_provider(&target.id);
        found.map_err(|missed: Missed| missed.into_error(target))?.ok_or_else(missing)
    }

    /// Which of these keys a row of any namespace has, as far as it can be about the same bucket.
    async fn known_keys(&self, target: &Target, keys: &[&str]) -> Result<BTreeSet<String>> {
        Ok(taken_keys(&mut &self.db, self.db.dialect(), &target.place, keys).await?)
    }

    async fn look_upstream(
        &self,
        call: &Call,
        target: &Target,
        prefix: &str,
        after: &str,
        limit: u32,
    ) -> Result<UpstreamPage> {
        let page = self.list_upstream(call, target, prefix, after, limit).await?;
        let keys: Vec<_> = page.items.iter().map(|item| item.key.as_str()).collect();
        let known = self.known_keys(target, &keys).await?;
        let cursor = page.items.last().map(|item| item.key.clone()).filter(|_| page.more);
        let objects = page.items.into_iter().map(|item| UpstreamObject {
            kind: upstream_kind(&item.key, &target.managed_prefix, known.contains(&item.key)).0,
            key: item.key,
            size: item.size,
            etag: item.etag,
        });
        Ok(UpstreamPage { objects: objects.collect(), cursor })
    }

    /// Records an upstream object where it is.
    async fn adopt(
        self: &Arc<Self>,
        call: &Call,
        target: &Target,
        upstream: &str,
        logical_key: &str,
        ownership: Ownership,
    ) -> Result<()> {
        let head = self.head_upstream(call, target, upstream).await?;
        let size = checked_size(head.size)?;
        let now = self.now();
        let generation = random_id();
        let new = Route {
            namespace: call.namespace().to_owned(),
            key: logical_key.to_owned(),
            live: true,
            revision: 0,
            generation: generation.clone(),
            provider_id: target.id.clone(),
            target_fp: target.fp.clone(),
            physical_key: upstream.to_owned(),
            provider_version: head.version.clone(),
            managed: ownership == Ownership::Managed,
            size,
            stored_size: size,
            sha256: head.sha256.clone(),
            etag: head.etag.clone(),
            content_type: head.content_type.clone().unwrap_or_else(|| DEFAULT_TYPE.to_owned()),
            metadata: "{}".to_owned(),
            tags: "{}".to_owned(),
            transform: None,
            copies: 1,
            policy_revision: call.snap().policy.revision.clone(),
            created_at: now,
            updated_at: now,
        };
        self.check_content(call, Version::of(&new)).await.map_err(Error::new)?;
        let adopted = transact!(&self.db, tx => {
            let conflict = |what: &str| Error::detail(Code::Conflict, what);
            tx.lock_place(&target.place, now).await?;
            tx.lock_gates(&[target.group.clone()].into(), now).await?;
            let previous = tx.route(call.namespace(), logical_key).await?;
            let features = self.check_writable(&mut tx, call.namespace()).await?;
            if previous.as_ref().is_some_and(|route| route.live) {
                return Err(conflict("the key exists").into());
            }
            // Neither published by another key, nor written or deleted just now.
            let dialect = tx.dialect();
            if !taken_keys(&mut tx, dialect, &target.place, &[upstream]).await?.is_empty() {
                return Err(conflict("the upstream object belongs to another key").into());
            }
            let revision = previous.as_ref().map_or(0, |route| route.revision) + 1;
            let route = Route { revision, ..new.clone() };
            let mut ledger = Ledger::default();
            ledger.commit(&occupancy(&target.group, size));
            let installed =
                self.install(&mut tx, &call.live, &features, &route, previous.as_ref(), &[], &mut ledger, now).await?;
            if installed.is_none() {
                return Err(conflict("the key exists").into());
            }
            if !tx.has_room(&ledger).await? {
                let reasons = [(target.id.clone(), "INSUFFICIENT_STORAGE".to_owned())].into();
                return Err(Error::new(Code::NoEligibleProvider).with_reasons(reasons).into());
            }
            tx.apply(ledger, now).await?;
            let entry = Entry {
                event: Some("object.created"),
                action: Some("write"),
                key: Some(logical_key),
                revision: Some(route.revision),
                generation: Some(&route.generation),
                provider: Some(&target.id),
                bytes: Some(size),
                details: vec![("ownership", ownership.as_str().into())],
                ..Entry::default()
            };
            self.journal(&mut tx, call, &features, entry, now).await?;
            Ok(route.revision)
        });
        let revision = match adopted {
            Ok(revision) => revision,
            Err(failed) if failed.unknown => {
                let found = self.db.read_route(call.namespace(), logical_key).await?;
                match found.filter(|route| route.generation == generation) {
                    Some(route) => route.revision,
                    None => return Err(failed.error),
                }
            }
            Err(failed) => return Err(failed.error),
        };
        let facts = Facts {
            key: Some(logical_key),
            generation: Some(&generation),
            revision: Some(revision),
            provider: Some(&target.id),
            bytes: Some(size),
            ..Facts::default()
        };
        self.emit("object.created", facts);
        Ok(())
    }

    /// The upstream object as a body. It has to be the same one at the end as at the beginning.
    async fn open_upstream(
        self: Arc<Self>,
        call: Call,
        target: Arc<Target>,
        upstream: Arc<str>,
        head: Arc<ObjectHead>,
    ) -> std::result::Result<UploadStream, NativeError> {
        let mut sent = Sent::one(Op::Get);
        sent.egress = i64::try_from(head.size)?;
        self.record(&target, &sent).await?;
        let backend = call.live.backend(&target)?;
        let reader = backend.reader.as_ref().ok_or_else(|| unsupported(&target, "get"))?;
        let get = reader.get(&upstream, head.version.as_deref(), None);
        let opened = self.request(&call, &target, Op::Get, Traffic::Read, || 0, get).await;
        let opened = opened.map_err(|missed| missed.into_error(&target))?;
        let from = target.clone();
        let content =
            opened.body.map(move |chunk| chunk.map_err(|error| NativeError::from(provider_error(error, &from))));
        let check = stream::once(async move {
            let mut sent = Sent::default();
            let now = self.head_key(&call, &target, &upstream, head.version.as_deref(), &mut sent).await;
            self.record(&target, &sent).await?;
            let now = now.map_err(|missed| missed.into_error(&target))?;
            match now {
                Some(now) if (now.size, &now.etag) == (head.size, &head.etag) => Ok(Bytes::new()),
                _ => Err(Error::detail(Code::Conflict, "the upstream object was changed meanwhile").into()),
            }
        });
        Ok(content.chain(check).boxed())
    }

    async fn import_copy(
        self: &Arc<Self>,
        call: &Call,
        target: &Arc<Target>,
        upstream: &str,
        logical_key: &str,
        token: Option<&str>,
    ) -> Result<Receipt> {
        let head = self.head_upstream(call, target, upstream).await?;
        let token = token.map(|token| format!("{token}\n{upstream}\n{}", head.etag.as_deref().unwrap_or_default()));
        let wish = Wish {
            key: logical_key.to_owned(),
            size: head.size,
            content_type: head.content_type.clone(),
            sha256: head.sha256.clone(),
            if_absent: true,
            // A token is at most 1024 bytes long, and a key alone can be that.
            token: token.map(crate::domain::json::sha256_hex),
            ..Wish::default()
        };
        let draft = Draft::new(Kind::Copy, Mode::StreamedCopy, wish)?;
        let (engine, reader, target) = (self.clone(), call.clone(), target.clone());
        let (upstream, head): (Arc<str>, _) = (upstream.into(), Arc::new(head));
        let body = Body::factory(head.size, move || {
            engine.clone().open_upstream(reader.clone(), target.clone(), upstream.clone(), head.clone())
        });
        self.write(call, draft, Way::Body(&body), None).await
    }

    /// Brings one object in. What fails is in the result.
    async fn bring(
        self: &Arc<Self>,
        call: &Call,
        target: &Arc<Target>,
        upstream: &str,
        logical_key: &str,
        mode: ImportMode,
        token: Option<&str>,
    ) -> Result<KeyResult> {
        let done = match mode {
            ImportMode::Adopt(ownership) => self.adopt(call, target, upstream, logical_key, ownership).await,
            ImportMode::Copy => self.import_copy(call, target, upstream, logical_key, token).await.map(|_| ()),
        };
        let target = (upstream != logical_key).then(|| logical_key.to_owned());
        let result = |outcome, code| Ok(KeyResult { key: upstream.to_owned(), target, outcome, code });
        match done {
            Ok(()) if mode == ImportMode::Copy => result("copied", None),
            Ok(()) => result("adopted", None),
            Err(error) if is_away(&error) => Err(error),
            Err(error) => result("failed", Some(error.into_source().code().as_str())),
        }
    }
}

/// Objects that are in a bucket already.
pub struct Imports<'a> {
    pub(crate) engine: &'a Arc<Engine>,
    pub(crate) access: &'a Option<Arc<Access>>,
}

impl Imports<'_> {
    async fn begin(&self, provider: &str, prefix: Option<&str>) -> Result<(Call, Arc<Target>)> {
        let mut call = self.engine.begin(self.access)?;
        call.origin = Some(ORIGIN);
        self.engine.authorize_with(&call, "maintain", None, prefix).await?;
        let target = call.snap().target(provider).filter(|target| target.is_enabled()).cloned();
        Ok((call, target.ok_or_else(|| Error::argument("provider"))?))
    }

    /// What is in the bucket, and which of it the catalog knows. Changes nothing.
    pub async fn scan(&self, provider: &str, options: ScanOptions) -> Result<UpstreamPage> {
        let limit = options.limit.unwrap_or(1000);
        if !(1..=1000).contains(&limit) {
            return Err(Error::argument("limit"));
        }
        let (call, target) = self.begin(provider, Some(&options.prefix)).await?;
        let after = options.cursor.unwrap_or_default();
        self.engine.look_upstream(&call, &target, &options.prefix, &after, limit).await
    }

    async fn bring<K: AsRef<str>, L: AsRef<str>>(
        &self,
        provider: &str,
        keys: impl IntoIterator<Item = (K, L)>,
        mode: ImportMode,
    ) -> Result<Vec<KeyResult>> {
        let keys: Vec<_> = keys.into_iter().collect();
        for (upstream, logical_key) in &keys {
            check_key(upstream.as_ref())?;
            check_key(logical_key.as_ref())?;
        }
        let (call, target) = self.begin(provider, None).await?;
        // Before anything is asked of the provider. An adoption looks again in its transaction.
        let mut known = BTreeSet::new();
        for some in keys.chunks(PAGE as usize) {
            let some: Vec<_> = some.iter().map(|(upstream, _)| upstream.as_ref()).collect();
            known.append(&mut self.engine.known_keys(&target, &some).await?);
        }
        let mut results = Vec::with_capacity(keys.len());
        for (upstream, logical_key) in &keys {
            let call = self.engine.renewed(&call);
            let (upstream, logical_key) = (upstream.as_ref(), logical_key.as_ref());
            let allowed = self.engine.authorize(&call, mode.action(), Some(logical_key)).await;
            let is_taken = upstream_kind(upstream, &target.managed_prefix, known.contains(upstream)).1;
            let allowed = allowed.and_then(|()| if is_taken { Err(Error::new(Code::Conflict)) } else { Ok(()) });
            results.push(match allowed {
                Ok(()) => self.engine.bring(&call, &target, upstream, logical_key, mode, None).await?,
                Err(error) => KeyResult {
                    key: upstream.to_owned(),
                    target: (upstream != logical_key).then(|| logical_key.to_owned()),
                    outcome: "failed",
                    code: Some(error.code().as_str()),
                },
            });
        }
        Ok(results)
    }

    /// Records upstream objects where they are, without copying: pairs of the upstream key and the
    /// key it gets here.
    ///
    /// A key that exists is not replaced: its result has the code `CONFLICT`.
    pub async fn adopt<K: AsRef<str>, L: AsRef<str>>(
        &self,
        provider: &str,
        keys: impl IntoIterator<Item = (K, L)>,
        ownership: Ownership,
    ) -> Result<Vec<KeyResult>> {
        self.bring(provider, keys, ImportMode::Adopt(ownership)).await
    }

    /// Copies upstream objects into new ones: pairs of the upstream key and the key it gets here.
    /// The originals stay as they are.
    pub async fn import_copy<K: AsRef<str>, L: AsRef<str>>(
        &self,
        provider: &str,
        keys: impl IntoIterator<Item = (K, L)>,
    ) -> Result<Vec<KeyResult>> {
        self.bring(provider, keys, ImportMode::Copy).await
    }

    /// Brings in everything below a prefix, under the same keys, as a job for
    /// [`Client::run_maintenance`](crate::Client::run_maintenance) or
    /// [`Jobs::run`](crate::Jobs::run).
    ///
    /// The authorizer is asked with the `prefix` and without a key: an allowance covers everything
    /// below it.
    pub async fn start(&self, provider: &str, prefix: &str, mode: ImportMode) -> Result<JobInfo> {
        if !prefix.is_empty() {
            check_key(prefix)?;
        }
        let (call, target) = self.begin(provider, Some(prefix)).await?;
        for action in [mode.action(), "write"] {
            self.engine.authorize_with(&call, action, None, Some(prefix)).await?;
        }
        let (name, ownership) = match mode {
            ImportMode::Adopt(ownership) => ("adopt", ownership),
            ImportMode::Copy => ("copy", Ownership::External),
        };
        let params = json!({ "mode": name, "ownership": ownership.as_str(), "prefix": prefix });
        let about = JobKey::Import { target_fp: &target.fp, prefix };
        let new = NewJob { target: Some((&target.id, &target.fp)), ..NewJob::new(about, params) };
        let job = self.engine.start_equal(&call, &new).await?;
        Ok(JobInfo::new(job, self.engine.now()))
    }
}

/// One page. After a crash it is done again, and what was brought in before is then `managed`.
pub(crate) struct ImportStep;

impl Handler for ImportStep {
    fn step<'a>(&'a self, engine: &'a Arc<Engine>, turn: &'a mut Turn) -> BoxFuture<'a, Result<Step>> {
        Box::pin(async move {
            turn.call.origin = Some(ORIGIN);
            let (id, fp) = (turn.job.provider_id.as_deref(), turn.job.target_fp.as_deref());
            let target = call_target(&turn.call, id.unwrap_or_default(), fp.unwrap_or_default())?;
            let mode = match (turn.text_param("mode")?.as_str(), turn.text_param("ownership")?.as_str()) {
                ("copy", _) => ImportMode::Copy,
                ("adopt", "external") => ImportMode::Adopt(Ownership::External),
                ("adopt", "managed") => ImportMode::Adopt(Ownership::Managed),
                _ => return Err(Error::detail(Code::Unsupported, "job with an unknown mode")),
            };
            let prefix = turn.text_param("prefix")?;
            let after = turn.job.position.clone().unwrap_or_default();
            let limit = PAGE.min(u32::try_from(turn.items.max(1)).unwrap_or(PAGE));
            let page = engine.look_upstream(&turn.call, &target, &prefix, &after, limit).await?;
            let mut step = Step { finished: page.cursor.is_none(), ..Step::default() };
            for object in page.objects {
                if turn.is_over() {
                    step.finished = false;
                    break;
                }
                let before = step.position.replace(object.key.clone());
                if object.kind != "external" || !is_key(&object.key) {
                    step.skipped += 1;
                    continue;
                }
                let call = engine.renewed(&turn.call);
                let token = Some(turn.job.id.as_str());
                let result = engine.bring(&call, &target, &object.key, &object.key, mode, token).await?;
                if result.code == OUT_OF_TIME {
                    (step.position, step.finished) = (before, false);
                    // Without progress it counts as a failure of the job.
                    return if step.position.is_some() { Ok(step) } else { Err(Error::new(Code::Timeout)) };
                }
                match result.code {
                    None => (step.done, step.bytes) = (step.done + 1, step.bytes + object.size as i64),
                    Some(_) => step.failed += 1,
                }
                turn.results.push(result);
            }
            Ok(step)
        })
    }
}

fn call_target(call: &Call, id: &str, fp: &str) -> Result<Arc<Target>> {
    call.snap().recorded(id, fp).cloned().ok_or_else(|| Error::new(Code::RouteUnavailable).with_provider(id))
}
