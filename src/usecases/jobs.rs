//! Work that is done in steps and survives a crash (EXTENSIONS section 6).
//!
//! A job is a row with a position. Whoever takes its lease does the next steps, and writes the
//! position after each. Maintenance runs the jobs that are due.

use super::cleanup::ITEM_LEASE_MS;
use super::copies::{Backfill, Repair};
use super::copying::MovePrefix;
use super::drain::DrainStep;
use super::imports::ImportStep;
use super::lifecycle::LifecycleStep;
use super::publish::TERMINAL_KEEP_MS;
use super::scrub::ScrubJob;
use crate::catalog::{Fail, Job, Reads, Tx, args, key, records, transact};
use crate::domain::failure::cleanup_delay;
use crate::domain::jobs::{GIVE_UP_AFTER, JobKey};
use crate::domain::json::canonical;
use crate::domain::names::random_id;
use crate::domain::state::text;
use crate::engine::{Access, Call, Engine, Facts};
use crate::error::{Code, Error, Result};
use futures_util::future::BoxFuture;
use serde::Serialize;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::Instant;

/// Does the next step of a job. It may be called again for the same position after a crash.
pub(crate) trait Handler: Send + Sync {
    /// Goes on from `turn.job.position`, with at most `turn.items` items. An error is a failed
    /// step, which is tried again later.
    fn step<'a>(&'a self, engine: &'a Arc<Engine>, turn: &'a mut Turn) -> BoxFuture<'a, Result<Step>>;
}

/// The kinds that maintenance runs. `sync` is not here: its source comes with every call.
static HANDLERS: &[(&str, &dyn Handler)] = &[
    ("backfill", &Backfill),
    ("drain", &DrainStep::DEFAULT),
    ("import", &ImportStep),
    ("lifecycle", &LifecycleStep),
    ("move-prefix", &MovePrefix),
    ("repair", &Repair),
    ("scrub", &ScrubJob),
];

fn handler(kind: &str) -> Option<&'static dyn Handler> {
    HANDLERS.iter().find(|(known, _)| *known == kind).map(|(_, handler)| *handler)
}

/// What one step did. It is stored together with the position, so nothing is counted twice.
#[derive(Clone, Debug, Default)]
pub(crate) struct Step {
    /// `None` leaves it where it was.
    pub position: Option<String>,
    pub done: i64,
    pub failed: i64,
    pub skipped: i64,
    pub bytes: i64,
    pub finished: bool,
    /// Nothing more can be done before this time has passed.
    pub wait_ms: i64,
}

/// What became of one object of a job.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct KeyResult {
    /// Logical key.
    pub key: String,
    /// The key it got, when that is another one.
    #[serde(rename = "targetKey", skip_serializing_if = "Option::is_none")]
    pub target: Option<String>,
    /// For example `moved` or `failed`.
    pub outcome: &'static str,
    /// Why it failed.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub code: Option<&'static str>,
}

/// A leased job, and what its holder may still do.
pub(crate) struct Turn {
    /// Lease and time for the transfers of this step.
    pub call: Call,
    pub job: Job,
    pub items: i64,
    pub bytes: Option<i64>,
    pub until: Instant,
    pub results: Vec<KeyResult>,
}

impl Turn {
    pub(crate) fn is_over(&self) -> bool {
        self.items <= 0 || self.bytes.is_some_and(|left| left <= 0) || Instant::now() >= self.until
    }

    /// A parameter of the job, as another engine may have written it.
    pub(crate) fn param(&self, name: &str) -> Result<Value> {
        let mut params: BTreeMap<String, Value> = serde_json::from_str(&self.job.params).unwrap_or_default();
        params.remove(name).ok_or_else(|| Error::detail(Code::Unsupported, format!("job without {name}")))
    }

    pub(crate) fn text_param(&self, name: &str) -> Result<String> {
        let unknown = || Error::detail(Code::Unsupported, format!("job with an unknown {name}"));
        Ok(self.param(name)?.as_str().ok_or_else(unknown)?.to_owned())
    }

    fn is_mine(&self) -> bool {
        self.job.state == "pending" && self.job.lease_owner.is_some()
    }
}

/// Bounds of a turn.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Bounds {
    pub items: i64,
    pub bytes: Option<i64>,
    pub until: Instant,
}

/// A job to store.
pub(crate) struct NewJob<'a> {
    pub about: JobKey<'a>,
    pub params: Value,
    pub logical_key: Option<&'a str>,
    pub generation: Option<&'a str>,
    /// Id and fingerprint of the target it works on.
    pub target: Option<(&'a str, &'a str)>,
}

impl<'a> NewJob<'a> {
    pub(crate) fn new(about: JobKey<'a>, params: Value) -> Self {
        NewJob { about, params, logical_key: None, generation: None, target: None }
    }
}

const COUNTERS: [&str; 4] = ["bytes", "done", "failed", "skipped"];

fn counters(job: &Job) -> [i64; 4] {
    let stored: BTreeMap<String, String> = serde_json::from_str(&job.progress).unwrap_or_default();
    COUNTERS.map(|name| stored.get(name).and_then(|text| text.parse().ok()).unwrap_or(0))
}

fn progress(values: [i64; 4]) -> String {
    let map = COUNTERS.iter().zip(values).map(|(name, value)| ((*name).to_owned(), value.to_string().into()));
    canonical(&Value::Object(map.collect()))
}

/// The columns of a job that is over.
fn end(job: &mut Job, state: &str, now: i64) {
    state.clone_into(&mut job.state);
    job.dedupe_key = None;
    job.next_at = now + TERMINAL_KEEP_MS;
    release(job);
}

fn release(job: &mut Job) {
    job.lease_owner = None;
    job.lease_until = 0;
}

impl Tx {
    /// Stores a change of a job by whoever read it as `seen`, if nobody changed it since.
    async fn store_job(&mut self, next: &Job, seen: &Job) -> sqlx::Result<bool> {
        // MySQL evaluates from left to right; the values do not depend on each other here.
        let sql = "UPDATE bucketweave_jobs SET state = ?, dedupe_key = ?, position = ?, progress = ?, attempt = ?, \
                   lease_owner = ?, lease_until = ?, next_at = ?, last_error = ?, updated_at = ? \
                   WHERE id = ? AND state = ? AND fence = ? AND COALESCE(lease_owner, '') = ?";
        let owner = seen.lease_owner.as_deref().unwrap_or_default();
        let args = args![
            &next.state,
            &next.dedupe_key,
            &next.position,
            &next.progress,
            next.attempt,
            &next.lease_owner,
            next.lease_until,
            next.next_at,
            &next.last_error,
            next.updated_at,
            &seen.id,
            &seen.state,
            seen.fence,
            owner,
        ];
        Ok(self.run(sql, args).await? == 1)
    }

    async fn take_job(&mut self, seen: &Job, owner: &str, now: i64) -> sqlx::Result<bool> {
        // `fence` comes first because MySQL evaluates from left to right.
        let sql = "UPDATE bucketweave_jobs \
                   SET fence = fence + CASE WHEN lease_owner IS NULL THEN 0 ELSE 1 END, lease_owner = ?, \
                   lease_until = ?, updated_at = ? WHERE id = ? AND state = 'pending' AND fence = ? \
                   AND COALESCE(lease_owner, '') = ? AND lease_until <= ?";
        let held = seen.lease_owner.as_deref().unwrap_or_default();
        let args = args![owner, now + ITEM_LEASE_MS, now, &seen.id, seen.fence, held, now];
        Ok(self.run(sql, args).await? == 1)
    }
}

impl Engine {
    /// Stores a job in the transaction that makes it necessary. An open one about the same is
    /// returned instead, and one that failed begins again. The feature `jobs` has to be on.
    pub(crate) async fn add_job(
        &self,
        tx: &mut Tx,
        namespace: &str,
        new: &NewJob<'_>,
        now: i64,
    ) -> std::result::Result<Job, Fail> {
        let job = Job {
            id: random_id(),
            namespace: namespace.to_owned(),
            kind: new.about.kind().to_owned(),
            state: "pending".to_owned(),
            dedupe_key: Some(new.about.dedupe_key()),
            logical_key: new.logical_key.map(Into::into),
            generation: new.generation.map(Into::into),
            provider_id: new.target.map(|(id, _)| id.to_owned()),
            target_fp: new.target.map(|(_, fp)| fp.to_owned()),
            params: canonical(&new.params),
            position: None,
            progress: progress([0; 4]),
            attempt: 0,
            lease_owner: None,
            lease_until: 0,
            fence: 0,
            next_at: now,
            last_error: None,
            created_at: now,
            updated_at: now,
        };
        if tx.insert_row(&job).await? {
            return Ok(job);
        }
        let tail = format!("namespace = ? AND dedupe_key = ?{}", tx.lock());
        let found: Option<Job> = tx.select(&tail, args![key(namespace), &job.dedupe_key]).await?.pop();
        // It ended between the two statements.
        let found = found.ok_or_else(|| Error::detail(Code::Conflict, "the job ended just now"))?;
        if found.state != "failed" {
            return Ok(found);
        }
        let mut next = found.clone();
        "pending".clone_into(&mut next.state);
        (next.attempt, next.next_at, next.last_error, next.updated_at) = (0, now, None, now);
        tx.store_job(&next, &found).await?;
        Ok(next)
    }

    pub(crate) async fn start_job(&self, call: &Call, new: &NewJob<'_>) -> Result<Job> {
        self.activate(&["jobs"]).await?;
        let now = self.now();
        Ok(transact!(&self.db, tx => {
            self.check_writable(&mut tx, call.namespace()).await?;
            self.add_job(&mut tx, call.namespace(), new, now).await
        })?)
    }

    /// The same, but an open job about the same with other parameters is a `CONFLICT`.
    pub(crate) async fn start_equal(&self, call: &Call, new: &NewJob<'_>) -> Result<Job> {
        let job = self.start_job(call, new).await?;
        if job.params != canonical(&new.params) {
            let hint = "a job about the same with other options is not finished: cancel it first";
            return Err(Error::detail(Code::Conflict, hint).with_operation(&job.id));
        }
        Ok(job)
    }

    /// Takes the lease and does steps until the job ends or a bound is reached. A step that
    /// failed is written into the job. `IN_PROGRESS` when somebody else has it.
    pub(crate) async fn run_job(
        self: &Arc<Self>,
        call: &Call,
        job: &Job,
        handler: &dyn Handler,
        bounds: &Bounds,
    ) -> Result<Turn> {
        let owner = random_id();
        let now = self.now();
        let taken = transact!(&self.db, tx => {
            self.check_writable(&mut tx, call.namespace()).await?;
            if !tx.take_job(job, &owner, now).await? {
                return Ok(None);
            }
            records::job(&mut tx, &job.namespace, &job.id).await
        })?;
        let Some(job) = taken else {
            let found = self.job(call, &job.id).await?;
            let code = if found.state == "pending" { Code::InProgress } else { Code::Conflict };
            return Err(Error::detail(code, format!("the job is {}", found.state)).with_operation(&job.id));
        };
        let mut turn = Turn {
            call: call.clone(),
            job,
            items: bounds.items,
            bytes: bounds.bytes,
            until: bounds.until,
            results: Vec::new(),
        };
        while turn.is_mine() && !turn.is_over() {
            turn.call = self.renewed(call);
            let lost = self.keep_lease(turn.job.clone());
            let step = tokio::select! {
                step = handler.step(self, &mut turn) => step,
                // Whoever has the job now does the step again.
                () = lost => Err(Error::new(Code::InProgress)),
            };
            let mut next = turn.job.clone();
            next.updated_at = self.now();
            match step {
                Ok(step) => self.advance(&mut turn, &mut next, &step),
                Err(error) if matches!(error.code(), Code::CatalogUnavailable | Code::Closed) => return Err(error),
                Err(error) => fail(&mut next, &error),
            }
            self.write_job(&mut turn, next).await?;
        }
        if turn.is_mine() {
            let mut next = turn.job.clone();
            release(&mut next);
            next.updated_at = self.now();
            self.write_job(&mut turn, next).await?;
        }
        Ok(turn)
    }

    fn advance(&self, turn: &mut Turn, next: &mut Job, step: &Step) {
        let now = next.updated_at;
        turn.items -= (step.done + step.failed + step.skipped).max(1);
        turn.bytes = turn.bytes.map(|left| left - step.bytes);
        let mut sums = counters(next);
        for (sum, more) in sums.iter_mut().zip([step.bytes, step.done, step.failed, step.skipped]) {
            *sum += more;
        }
        next.progress = progress(sums);
        if step.position.is_some() {
            next.position.clone_from(&step.position);
        }
        next.attempt = 0;
        next.last_error = None;
        next.lease_until = now + ITEM_LEASE_MS;
        if step.finished {
            end(next, "done", now);
        } else if step.wait_ms > 0 {
            next.next_at = now + step.wait_ms;
            release(next);
        }
    }

    /// Stores what the holder did. If the lease is lost, the turn shows the job as it is now.
    async fn write_job(&self, turn: &mut Turn, next: Job) -> Result<()> {
        let seen = &turn.job;
        let saved = transact!(&self.db, tx => { Ok(tx.store_job(&next, seen).await?) })?;
        if !saved {
            turn.job = self.job(&turn.call, &next.id).await?;
            // Whatever the row says, it is not this holder that goes on.
            turn.items = 0;
            if turn.job.state == "pending" {
                turn.job.lease_owner = None;
            }
            return Ok(());
        }
        let failed = next.state == "failed";
        turn.job = next;
        if failed {
            let job = &turn.job;
            let facts = Facts {
                operation: Some(&job.id),
                key: job.logical_key.as_deref(),
                code: job.last_error.as_deref().and_then(Code::parse).map(Code::as_str),
                ..Facts::default()
            };
            self.emit("job.failed", facts);
        }
        Ok(())
    }

    /// Runs beside a step that may take long. Ends when the lease is lost.
    async fn keep_lease(&self, job: Job) {
        loop {
            tokio::time::sleep(Duration::from_millis(ITEM_LEASE_MS as u64 / 3)).await;
            let now = self.now();
            let kept = transact!(&self.db, tx => {
                let sql = "UPDATE bucketweave_jobs SET lease_until = ?, updated_at = ? \
                           WHERE id = ? AND state = 'pending' AND fence = ? AND lease_owner = ?";
                let args = args![now + ITEM_LEASE_MS, now, &job.id, job.fence, &job.lease_owner];
                Ok(tx.run(sql, args).await? == 1)
            });
            // A database that is away does not take the lease away; its end does.
            if matches!(kept, Ok(false)) {
                return;
            }
        }
    }

    pub(crate) async fn job(&self, call: &Call, id: &str) -> Result<Job> {
        if !self.features().await?.has("jobs") {
            return Err(Error::new(Code::NotFound));
        }
        let found = records::job(&mut &self.db, call.namespace(), id).await?;
        found.ok_or_else(|| Error::new(Code::NotFound))
    }

    /// Jobs that are due and free, oldest first, of the kinds that maintenance runs.
    pub(crate) async fn due_jobs(&self, call: &Call, repairs: bool, limit: i64) -> Result<Vec<Job>> {
        let now = self.now();
        let kinds = HANDLERS.iter().map(|(kind, _)| *kind).filter(|kind| (*kind == "repair") == repairs);
        let kinds = kinds.map(|kind| format!("'{kind}'")).collect::<Vec<_>>().join(", ");
        let tail = format!(
            "state = 'pending' AND next_at <= ? AND lease_until <= ? AND namespace = ? AND kind IN ({kinds}) \
             ORDER BY next_at, id LIMIT {limit}"
        );
        Ok((&self.db).select(&tail, args![now, now, key(call.namespace())]).await?)
    }

    /// The handler of a job that maintenance can run.
    pub(crate) fn job_handler(&self, job: &Job) -> Result<&'static dyn Handler> {
        let hint = || Error::detail(Code::Unsupported, format!("{}: run it with the call that started it", job.kind));
        handler(&job.kind).ok_or_else(hint)
    }

    async fn steer_job(&self, call: &Call, id: &str, action: Steer) -> Result<Job> {
        self.job(call, id).await?;
        let now = self.now();
        Ok(transact!(&self.db, tx => {
            let seen = records::job(&mut tx, call.namespace(), id).await?;
            self.check_writable(&mut tx, call.namespace()).await?;
            let seen = seen.ok_or_else(|| Error::new(Code::NotFound))?;
            let mut next = seen.clone();
            next.updated_at = now;
            match (action, seen.state.as_str()) {
                // A bad copy is not made good by looking away.
                (Steer::Cancel, "pending" | "paused" | "failed") if seen.kind == "repair" => {
                    return Err(Error::detail(Code::Conflict, "a repair cannot be cancelled").into());
                }
                (Steer::Cancel, "pending" | "paused" | "failed") => end(&mut next, "cancelled", now),
                (Steer::Cancel, "cancelled") | (Steer::Pause, "paused") | (Steer::Resume, "pending") => {
                    return Ok(seen);
                }
                (Steer::Pause, "pending") => {
                    "paused".clone_into(&mut next.state);
                    release(&mut next);
                }
                (Steer::Resume, "paused") | (Steer::Retry, "failed") => {
                    "pending".clone_into(&mut next.state);
                    (next.attempt, next.next_at, next.last_error) = (0, now, None);
                }
                (Steer::Retry, "pending") => next.next_at = next.next_at.min(now),
                (_, state) => {
                    let error = Error::detail(Code::Conflict, format!("the job is {state}"));
                    return Err(error.with_operation(id).into());
                }
            }
            tx.store_job(&next, &seen).await?;
            Ok(next)
        })?)
    }
}

fn fail(job: &mut Job, error: &Error) {
    let asked = error.retry_after_ms().and_then(|ms| i64::try_from(ms).ok()).unwrap_or(0);
    job.next_at = job.updated_at + cleanup_delay(job.attempt).max(asked);
    job.attempt += 1;
    job.last_error = Some(error.code().as_str().to_owned());
    release(job);
    if job.attempt >= GIVE_UP_AFTER {
        "failed".clone_into(&mut job.state);
    }
}

#[derive(Clone, Copy)]
enum Steer {
    Pause,
    Resume,
    Retry,
    Cancel,
}

/// A job as it is now.
#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct JobInfo {
    /// Job id.
    pub id: String,
    /// `repair`, `backfill`, `drain`, `move-prefix`, `sync`, `lifecycle`, `scrub` or `import`.
    pub kind: String,
    /// `pending`, `running`, `paused`, `done`, `failed` or `cancelled`.
    pub state: String,
    /// What it was started with.
    pub params: Value,
    /// Where it goes on, for people who look at it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub position: Option<String>,
    /// Objects that are done.
    pub done: i64,
    /// Objects that failed.
    pub failed: i64,
    /// Objects that needed nothing.
    pub skipped: i64,
    /// Bytes that were moved or read.
    #[serde(serialize_with = "text")]
    pub bytes: i64,
    /// Failures since the last progress.
    pub attempt: i64,
    /// Code of the last failure.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
    /// Object it is about.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
    /// Generation it is about.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub generation: Option<String>,
    /// Provider it works on.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub provider_id: Option<String>,
    /// Earliest time of the next step, ms since the epoch.
    pub next_at: i64,
    /// Start, ms since the epoch.
    pub created_at: i64,
    /// Last change, ms since the epoch.
    pub updated_at: i64,
}

impl JobInfo {
    pub(crate) fn new(job: Job, now: i64) -> Self {
        let running = job.state == "pending" && job.lease_owner.is_some() && job.lease_until > now;
        let [bytes, done, failed, skipped] = counters(&job);
        JobInfo {
            params: serde_json::from_str(&job.params).unwrap_or(json!({})),
            state: if running { "running".to_owned() } else { job.state },
            id: job.id,
            kind: job.kind,
            position: job.position,
            done,
            failed,
            skipped,
            bytes,
            attempt: job.attempt,
            last_error: job.last_error,
            key: job.logical_key,
            generation: job.generation,
            provider_id: job.provider_id,
            next_at: job.next_at,
            created_at: job.created_at,
            updated_at: job.updated_at,
        }
    }
}

/// What a turn did, for the report of maintenance.
pub(crate) fn difference(before: &Job, after: &Job) -> [i64; 4] {
    let (before, mut after) = (counters(before), counters(after));
    after.iter_mut().zip(before).for_each(|(sum, old)| *sum -= old);
    after
}

/// Options of [`Jobs::list`].
#[derive(Clone, Debug, Default)]
pub struct JobFilter {
    /// Only this kind.
    pub kind: Option<String>,
    /// Only this stored state.
    pub state: Option<String>,
    /// 1 to 1000. Default 100.
    pub limit: Option<u32>,
}

/// Looks at long work and steers it. [`Client::run_maintenance`](crate::Client::run_maintenance)
/// runs what is due.
pub struct Jobs<'a> {
    pub(crate) engine: &'a Arc<Engine>,
    pub(crate) access: &'a Option<Arc<Access>>,
}

impl Jobs<'_> {
    async fn begin(&self) -> Result<Call> {
        let call = self.engine.begin(self.access)?;
        self.engine.authorize(&call, "maintain", None).await?;
        Ok(call)
    }

    /// Newest first.
    pub async fn list(&self, filter: JobFilter) -> Result<Vec<JobInfo>> {
        let call = self.begin().await?;
        let limit = filter.limit.unwrap_or(100);
        if !(1..=1000).contains(&limit) {
            return Err(Error::argument("limit"));
        }
        if !self.engine.features().await?.has("jobs") {
            return Ok(Vec::new());
        }
        let mut tail = "namespace = ?".to_owned();
        let mut args = vec![key(call.namespace())];
        for (column, wanted) in [("kind", &filter.kind), ("state", &filter.state)] {
            if let Some(wanted) = wanted {
                tail += &format!(" AND {column} = ?");
                args.push(wanted.into());
            }
        }
        tail += &format!(" ORDER BY created_at DESC, id LIMIT {limit}");
        let jobs: Vec<Job> = (&self.engine.db).select(&tail, &args).await?;
        let now = self.engine.now();
        Ok(jobs.into_iter().map(|job| JobInfo::new(job, now)).collect())
    }

    /// One job.
    pub async fn get(&self, id: &str) -> Result<JobInfo> {
        let call = self.begin().await?;
        Ok(JobInfo::new(self.engine.job(&call, id).await?, self.engine.now()))
    }

    /// Does the next steps now, at most for this many items. What failed is in the job.
    pub async fn run(&self, id: &str, max_items: u32) -> Result<JobInfo> {
        let call = self.begin().await?;
        let job = self.engine.job(&call, id).await?;
        let handler = self.engine.job_handler(&job)?;
        let bounds = Bounds { items: max_items.into(), bytes: None, until: call.deadline };
        let turn = self.engine.run_job(&call, &job, handler, &bounds).await?;
        Ok(JobInfo::new(turn.job, self.engine.now()))
    }

    async fn steer(&self, id: &str, action: Steer) -> Result<JobInfo> {
        let call = self.begin().await?;
        Ok(JobInfo::new(self.engine.steer_job(&call, id, action).await?, self.engine.now()))
    }

    /// Stops a job until [`Jobs::resume`]. A step that runs elsewhere ends within seconds.
    pub async fn pause(&self, id: &str) -> Result<JobInfo> {
        self.steer(id, Steer::Pause).await
    }

    /// Lets a paused job go on.
    pub async fn resume(&self, id: &str) -> Result<JobInfo> {
        self.steer(id, Steer::Resume).await
    }

    /// Lets a failed job go on where it stopped, and one that waits after a failure at once.
    pub async fn retry(&self, id: &str) -> Result<JobInfo> {
        self.steer(id, Steer::Retry).await
    }

    /// Ends a job. What was done stays done. A repair cannot be cancelled.
    pub async fn cancel(&self, id: &str) -> Result<JobInfo> {
        self.steer(id, Steer::Cancel).await
    }
}
