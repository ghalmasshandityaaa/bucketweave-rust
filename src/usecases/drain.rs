//! Emptying a provider: every copy on it is moved to another one, then the provider is let go
//! (EXTENSIONS section 7).

use super::copies::Purpose;
use super::imports::ends_everything;
use super::jobs::{Bounds, Handler, JobInfo, KeyResult, NewJob, Step, Turn};
use super::journal::{Entry, admin_change};
use crate::catalog::dump::sum;
use crate::catalog::{Arg, Fail, Features, Job, Reads, Tx, applied_ids, args, key, records, transact};
use crate::domain::config::{ProviderMode, Target};
use crate::domain::event::decimal;
use crate::domain::jobs::JobKey;
use crate::domain::state::text;
use crate::engine::{Access, Call, Engine, scope_row};
use crate::error::{Code, Error, Result};
use futures_util::future::BoxFuture;
use serde::Serialize;
use serde_json::json;
use std::sync::Arc;
use std::time::Duration;

/// The longest a signed link can live.
const LINK_GRACE_MS: i64 = 7 * 86_400_000;
const AGAIN_MS: i64 = 60_000;
/// When only the retention of a provider is in the way.
const BLOCKED_AGAIN_MS: i64 = 3_600_000;

/// What refers to a provider.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct DrainState {
    /// Provider id.
    pub provider_id: String,
    /// Current objects whose first copy is there.
    pub routes: i64,
    /// Old versions whose first copy is there.
    pub versions: i64,
    /// Further copies.
    pub replicas: i64,
    /// Open uploads and copies.
    pub transfers: i64,
    /// Deletions that are not confirmed.
    pub cleanups: i64,
    /// Bytes to move.
    #[serde(serialize_with = "text")]
    pub bytes: i64,
    /// Bytes that wait for their deletion.
    #[serde(serialize_with = "text")]
    pub cleanup_bytes: i64,
    /// Versions that the provider itself holds back, so that they cannot be moved.
    pub blocked: i64,
}

impl DrainState {
    /// Copies to move.
    pub fn objects(&self) -> i64 {
        self.routes + self.versions + self.replicas
    }

    /// Whether nothing refers to the provider.
    pub fn is_empty(&self) -> bool {
        self.objects() == 0 && self.transfers == 0 && self.cleanups == 0
    }
}

/// What leaving a provider means.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct DrainPlan {
    /// What has to be moved, in the namespace of the client.
    pub state: DrainState,
    /// Nano-USD by the configured prices, for reading everything and writing it to the cheapest
    /// destination. `None` when a price is missing.
    #[serde(serialize_with = "decimal", skip_serializing_if = "Option::is_none")]
    pub estimated_cost: Option<i64>,
}

/// Options of [`Drain::step`].
#[derive(Clone, Debug)]
pub struct DrainOptions {
    /// Only to these providers. Default: wherever the placement policy puts them.
    pub destinations: Option<Vec<String>>,
    /// Copies per call. Default 100.
    pub max_items: u32,
    /// Begins no new copy after this many bytes.
    pub max_bytes: Option<u64>,
    /// How long the old bytes stay, because signed links may still lead to them. Default 7 days; 0
    /// when you gave none out.
    pub link_grace: Duration,
}

impl Default for DrainOptions {
    fn default() -> Self {
        let link_grace = Duration::from_millis(LINK_GRACE_MS as u64);
        DrainOptions { destinations: None, max_items: 100, max_bytes: None, link_grace }
    }
}

const NO_ROUTE: &str = "NOT EXISTS (SELECT 1 FROM bucketweave_routes r WHERE r.namespace = bucketweave_replicas.namespace \
     AND r.logical_key = bucketweave_replicas.logical_key AND r.generation = bucketweave_replicas.generation \
     AND r.target_fp = bucketweave_replicas.target_fp)";
const NO_VERSION: &str = " AND NOT EXISTS (SELECT 1 FROM bucketweave_versions v \
     WHERE v.namespace = bucketweave_replicas.namespace AND v.generation = bucketweave_replicas.generation \
     AND v.target_fp = bucketweave_replicas.target_fp AND v.noncurrent_at IS NOT NULL)";
const OVER: &str = "'committed', 'superseded', 'rejected', 'expired', 'aborted', 'retryable', 'done'";

/// Rows and bytes of a table that refer to a target.
async fn count(
    tx: &mut Tx,
    table: &str,
    fp: &str,
    condition: &str,
    more: Option<i64>,
    namespace: Option<&str>,
) -> std::result::Result<(i64, i64), Fail> {
    let bytes = sum(tx.dialect(), "stored_size");
    let own = if namespace.is_some() { " AND namespace = ?" } else { "" };
    let sql = format!(
        "SELECT COUNT(*), {bytes} FROM bucketweave_{table} \
         WHERE target_fp = ? AND {condition}{own}"
    );
    let mut args = vec![Arg::from(fp)];
    args.extend(more.map(Arg::from));
    args.extend(namespace.map(key));
    let rows = tx.query(&sql, &args).await?;
    Ok(rows.first().map(|row| Ok::<_, sqlx::Error>((row.int(0)?, row.int(1)?))).transpose()?.unwrap_or_default())
}

/// What refers to a target, in one namespace or in all of them.
async fn state_of(
    tx: &mut Tx,
    provider_id: &str,
    fp: &str,
    namespace: Option<&str>,
    now: i64,
) -> std::result::Result<DrainState, Fail> {
    let applied = applied_ids(tx).await?;
    let mut out = DrainState { provider_id: provider_id.to_owned(), ..DrainState::default() };
    (out.routes, out.bytes) = count(tx, "routes", fp, "state = 'live'", None, namespace).await?;
    let has_versions = applied.contains("0002_versions");
    if has_versions {
        let (rows, bytes) = count(tx, "versions", fp, "noncurrent_at IS NOT NULL", None, namespace).await?;
        (out.versions, out.bytes) = (rows, out.bytes + bytes);
        let enforced = "provider_enforced = 1 AND (legal_hold = 1 OR COALESCE(retain_until, 0) > ?)";
        out.blocked = count(tx, "versions", fp, enforced, Some(now), namespace).await?.0;
    }
    if applied.contains("0003_replicas") {
        // The first copies are counted by their routes and versions.
        let condition = format!("{NO_ROUTE}{}", if has_versions { NO_VERSION } else { "" });
        let (rows, bytes) = count(tx, "replicas", fp, &condition, None, namespace).await?;
        (out.replicas, out.bytes) = (rows, out.bytes + bytes);
    }
    let open = format!("kind <> 'cleanup' AND state NOT IN ({OVER})");
    out.transfers = count(tx, "transfers", fp, &open, None, namespace).await?.0;
    (out.cleanups, out.cleanup_bytes) = count(tx, "transfers", fp, "state = 'pending'", None, namespace).await?;
    Ok(out)
}

fn cordon_first(provider_id: &str) -> Error {
    Error::detail(Code::Conflict, "set the mode of the provider to cordoned first").with_provider(provider_id)
}

/// The provider, when it takes no new objects.
fn source<'a>(call: &'a Call, provider_id: &str) -> Result<&'a Arc<Target>> {
    call.snap()
        .target(provider_id)
        .filter(|target| matches!(target.mode, ProviderMode::Cordoned | ProviderMode::ReadOnly))
        .ok_or_else(|| cordon_first(provider_id))
}

impl Engine {
    /// The recorded fingerprint: an entry may have left the configuration before its rows have.
    async fn drained_target(&self, call: &Call, provider_id: &str) -> Result<String> {
        if let Some(target) = call.snap().target(provider_id).filter(|target| target.is_enabled()) {
            return Ok(target.fp.clone());
        }
        let name = format!("meta:target:{provider_id}");
        let mut found = self.db.cursor_values(call.namespace(), std::slice::from_ref(&name)).await?;
        found.remove(&name).ok_or_else(|| Error::argument("provider"))
    }

    async fn drain_state(&self, provider_id: &str, fp: &str, namespace: Option<&str>) -> Result<DrainState> {
        let now = self.now();
        Ok(transact!(&self.db, tx => { state_of(&mut tx, provider_id, fp, namespace, now).await })?)
    }
}

/// Leaving a provider: set its mode to `cordoned`, move everything away, then detach it. Objects can
/// be read, and signed links go on working, while they are moved.
pub struct Drain<'a> {
    pub(crate) engine: &'a Arc<Engine>,
    pub(crate) access: &'a Option<Arc<Access>>,
}

impl Drain<'_> {
    async fn begin(&self, action: &'static str) -> Result<Call> {
        let call = self.engine.begin(self.access)?;
        self.engine.authorize(&call, action, None).await?;
        Ok(call)
    }

    /// What has to be moved, and what that costs by the configured prices. Changes nothing.
    pub async fn plan(&self, provider: &str, destinations: Option<&[String]>) -> Result<DrainPlan> {
        let call = self.begin("maintain").await?;
        let fp = self.engine.drained_target(&call, provider).await?;
        let state = self.engine.drain_state(provider, &fp, Some(call.namespace())).await?;
        let read = call.snap().target(provider).and_then(|target| target.costs.egress_gb);
        let write = call.snap().targets.iter().filter(|target| target.mode == ProviderMode::Active);
        let write = write
            .filter(|target| target.id != provider && destinations.is_none_or(|ids| ids.contains(&target.id)))
            .filter_map(|target| Some(target.costs.per_put? + target.costs.per_head?))
            .min();
        let cost = read.zip(write).map(|(read, write)| {
            let bytes = i128::from(state.bytes) * i128::from(read) / 1_000_000_000;
            i64::try_from(bytes + i128::from(state.objects()) * i128::from(write)).unwrap_or(i64::MAX)
        });
        Ok(DrainPlan { state, estimated_cost: cost })
    }

    /// Moves the next copies. Call it until the state is `done`, or leave it to
    /// [`Client::run_maintenance`](crate::Client::run_maintenance).
    pub async fn step(&self, provider: &str, options: DrainOptions) -> Result<JobInfo> {
        let grace = i64::try_from(options.link_grace.as_millis()).unwrap_or(i64::MAX);
        let call = self.begin("maintain").await?;
        let target = source(&call, provider)?;
        let mut params = json!({});
        if let Some(ids) = &options.destinations {
            let known =
                |id: &String| id != provider && call.snap().target(id).is_some_and(|target| target.is_enabled());
            if ids.is_empty() || !ids.iter().all(known) {
                return Err(Error::argument("destinations"));
            }
            params["destinations"] = ids.clone().into();
        }
        let new = NewJob { target: Some((provider, &target.fp)), ..NewJob::new(JobKey::Drain(&target.fp), params) };
        let job = match options.destinations.is_some() {
            true => self.engine.start_equal(&call, &new).await?,
            false => self.engine.start_job(&call, &new).await?,
        };
        let bounds = Bounds {
            items: options.max_items.into(),
            bytes: options.max_bytes.map(|max| i64::try_from(max).unwrap_or(i64::MAX)),
            until: call.deadline,
        };
        let turn = self.engine.run_job(&call, &job, &DrainStep { link_grace_ms: grace }, &bounds).await?;
        Ok(JobInfo::new(turn.job, self.engine.now()))
    }

    async fn job(&self, call: &Call, provider: &str) -> Result<Job> {
        if !self.engine.features().await?.has("jobs") {
            return Err(Error::new(Code::NotFound));
        }
        let tail = "namespace = ? AND kind = 'drain' AND provider_id = ? AND state IN ('pending', 'paused', 'failed')";
        let found: Option<Job> = (&self.engine.db).select(tail, args![key(call.namespace()), provider]).await?.pop();
        found.ok_or_else(|| Error::new(Code::NotFound))
    }

    /// Stops the drain until [`Drain::resume`].
    pub async fn pause(&self, provider: &str) -> Result<JobInfo> {
        let job = self.job(&self.begin("maintain").await?, provider).await?;
        super::jobs::Jobs { engine: self.engine, access: self.access }.pause(&job.id).await
    }

    /// Lets it go on.
    pub async fn resume(&self, provider: &str) -> Result<JobInfo> {
        let job = self.job(&self.begin("maintain").await?, provider).await?;
        super::jobs::Jobs { engine: self.engine, access: self.access }.resume(&job.id).await
    }

    /// What still refers to the provider, in all namespaces of the database.
    pub async fn verify(&self, provider: &str) -> Result<DrainState> {
        let call = self.begin("maintain").await?;
        let fp = self.engine.drained_target(&call, provider).await?;
        self.engine.drain_state(provider, &fp, None).await
    }

    /// Forgets the provider, so that its id can be used for another target. `CONFLICT` while
    /// anything refers to it.
    ///
    /// Take it out of the configuration afterwards, or the next client records it again.
    pub async fn detach(&self, provider: &str) -> Result<()> {
        let engine = self.engine;
        let call = self.begin("admin").await?;
        let fp = engine.drained_target(&call, provider).await?;
        let configured = call.snap().target(provider).filter(|target| target.is_enabled());
        if configured.is_some_and(|target| target.mode != ProviderMode::Cordoned) {
            return Err(cordon_first(provider));
        }
        let now = engine.now();
        transact!(&engine.db, tx => {
            let namespace = call.namespace();
            let group = call.live.scope(&mut tx, namespace, provider, &fp).await?;
            // Whoever admits a write to it has ended then.
            tx.lock_gates(&[group].into(), now).await?;
            let features = engine.check_writable(&mut tx, namespace).await?;
            let left = state_of(&mut tx, provider, &fp, None, now).await?;
            if !left.is_empty() {
                let what = format!(
                    "still there: {} objects, {} transfers, {} deletions",
                    left.objects(), left.transfers, left.cleanups
                );
                return Err(Error::detail(Code::Conflict, what).with_provider(provider).into());
            }
            // In the order in which an open locks them.
            tx.remove_cursor(namespace, &scope_row(&fp)).await?;
            tx.remove_cursor(namespace, &format!("meta:target:{provider}")).await?;
            let entry = Entry {
                provider: Some(provider),
                ..admin_change("detach")
            };
            Ok(engine.journal(&mut tx, &call, &features, entry, now).await?)
        })?;
        Ok(())
    }
}

/// Moves one copy. The position is the table and the physical key; at the end what is left decides.
pub(crate) struct DrainStep {
    link_grace_ms: i64,
}

impl DrainStep {
    pub(crate) const DEFAULT: DrainStep = DrainStep { link_grace_ms: LINK_GRACE_MS };

    /// The bytes that were moved, or `None` when there was nothing to move any more.
    async fn relocate(
        &self,
        engine: &Arc<Engine>,
        call: &Call,
        key: &str,
        generation: &str,
        from: &str,
        destinations: Option<&[String]>,
    ) -> Result<Option<i64>> {
        if engine.has_seen("versions") {
            let version = records::version(&mut &engine.db, call.namespace(), generation).await.map_err(Error::from)?;
            // Retention of our own allows a move: the version stays. The provider's does not.
            if version.is_some_and(|version| version.provider_enforced == 1 && version.is_protected(engine.now())) {
                return Err(Error::detail(Code::Retention, "the provider holds it back"));
            }
        }
        let purpose = Purpose::Instead { of: from, link_grace_ms: self.link_grace_ms };
        let moved = engine.make_copy(call, key, generation, purpose, destinations).await?;
        Ok(moved.map(|moved| moved.holder.stored_size))
    }
}

/// The next copy on the target: logical key, generation, physical key.
async fn next_copy(
    engine: &Engine,
    call: &Call,
    fp: &str,
    table: &str,
    after: &str,
) -> Result<Option<(String, String, String)>> {
    let condition = match table {
        "routes" => "state = 'live'",
        "versions" => "noncurrent_at IS NOT NULL",
        _ => "state <> 'writing'",
    };
    let sql = format!(
        "SELECT logical_key, generation, physical_key FROM bucketweave_{table} \
         WHERE target_fp = ? AND namespace = ? AND {condition} AND physical_key > ? ORDER BY physical_key LIMIT 1"
    );
    let rows = engine.db.query(&sql, args![fp, key(call.namespace()), key(after)]).await?;
    let read = |row: &crate::catalog::Row| Ok::<_, sqlx::Error>((row.text(0)?, row.text(1)?, row.text(2)?));
    rows.first().map(read).transpose().map_err(|error| Error::from(Fail::from(error)))
}

fn tables(features: &Features) -> Vec<&'static str> {
    ["routes", "versions", "replicas"].into_iter().filter(|name| *name == "routes" || features.has(name)).collect()
}

impl Handler for DrainStep {
    fn step<'a>(&'a self, engine: &'a Arc<Engine>, turn: &'a mut Turn) -> BoxFuture<'a, Result<Step>> {
        Box::pin(async move {
            let provider = turn.job.provider_id.clone().unwrap_or_default();
            let call = &turn.call;
            let target = source(call, &provider)?.clone();
            if turn.job.target_fp.as_deref() != Some(&target.fp) {
                let hint = "the provider is another target now";
                return Err(Error::detail(Code::Conflict, hint).with_provider(&provider));
            }
            let tables = tables(&engine.features().await?);
            let position = turn.job.position.clone().unwrap_or_else(|| "routes:".to_owned());
            let (table, after) = position.split_once(':').unwrap_or(("routes", ""));
            let next = match tables.contains(&table) {
                true => next_copy(engine, call, &target.fp, table, after).await?,
                false => None,
            };
            let Some((key, generation, physical_key)) = next else {
                let following = tables.iter().skip_while(|name| **name != table).nth(1);
                if let Some(table) = following {
                    return Ok(Step { position: Some(format!("{table}:")), ..Step::default() });
                }
                return end_of_pass(engine, call, &target).await;
            };
            let destinations = turn.param("destinations").ok();
            let destinations: Option<Vec<String>> = destinations
                .map(serde_json::from_value)
                .transpose()
                .map_err(|_| Error::detail(Code::Unsupported, "job with unknown destinations"))?;
            let mut step = Step { position: Some(format!("{table}:{physical_key}")), ..Step::default() };
            let moved = self.relocate(engine, call, &key, &generation, &target.fp, destinations.as_deref()).await;
            let mut result = KeyResult { key, target: None, outcome: "moved", code: None };
            match moved {
                Ok(Some(bytes)) => (step.done, step.bytes) = (1, bytes),
                // Somebody replaced or deleted it meanwhile.
                Ok(None) => {
                    step.skipped = 1;
                    return Ok(step);
                }
                Err(error) if ends_everything(&error) => return Err(error),
                Err(error) => {
                    // It is met again in the next pass.
                    (result.outcome, result.code) = ("failed", Some(error.code().as_str()));
                    match error.code() {
                        Code::Retention => step.skipped = 1,
                        _ => step.failed = 1,
                    }
                }
            }
            turn.results.push(result);
            Ok(step)
        })
    }
}

async fn end_of_pass(engine: &Engine, call: &Call, target: &Target) -> Result<Step> {
    let left = engine.drain_state(&target.id, &target.fp, Some(call.namespace())).await?;
    if left.objects() == 0 && left.transfers == 0 {
        return Ok(Step { finished: true, ..Step::default() });
    }
    let only_blocked = left.transfers == 0 && left.blocked >= left.objects();
    let wait_ms = if only_blocked { BLOCKED_AGAIN_MS } else { AGAIN_MS };
    Ok(Step { position: Some("routes:".to_owned()), wait_ms, ..Step::default() })
}
