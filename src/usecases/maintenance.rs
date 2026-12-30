//! Work that is left over, done when the application asks for it (SPEC section 15).

use super::cleanup::{Cleaned, ITEM_LEASE_MS};
use super::jobs::{Bounds, difference};
use crate::catalog::{Transfer, transact};
use crate::domain::names::random_id;
use crate::domain::state::{Kind, State, text};
use crate::engine::{Access, Call, Engine, Facts, LEASE_MARGIN_MS};
use crate::error::{Code, Error, Result};
use futures_util::{StreamExt, stream};
use serde::Serialize;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::Instant;

/// Bounds of one run.
#[derive(Clone, Debug)]
pub struct MaintenanceOptions {
    /// Starts no new item after this time. Default 10 s.
    pub max_time: Duration,
    /// Items per run. Default 100.
    pub max_items: u32,
    /// Starts nothing new after this many bytes were freed, moved or read.
    pub max_bytes: Option<u64>,
    /// Items at the same time. Default 4.
    pub concurrency: usize,
    /// Only counts what is due.
    pub dry_run: bool,
}

impl Default for MaintenanceOptions {
    fn default() -> Self {
        MaintenanceOptions {
            max_time: Duration::from_secs(10),
            max_items: 100,
            max_bytes: None,
            concurrency: 4,
            dry_run: false,
        }
    }
}

/// Result of one run.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct MaintenanceReport {
    /// Items looked at.
    pub examined: u64,
    /// Items that are finished or moved on.
    pub completed: u64,
    /// Items that will be tried again later.
    pub failed: u64,
    /// Items that are still due.
    pub remaining: u64,
    /// Bytes whose deletion is confirmed.
    #[serde(serialize_with = "text")]
    pub bytes_freed: u64,
    /// Items that are not due yet.
    pub due_later: u64,
    /// When the next of them is due, ms since the epoch.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_due_at: Option<i64>,
    /// Whether a bound ended the run.
    pub truncated: bool,
}

const LEASED: &str = "'reserved', 'transmitting', 'verifying', 'uncertain', 'retryable'";

/// That much later, or in a year when the clock does not reach so far.
pub(super) fn later(time: Duration) -> Instant {
    Instant::now() + time.min(Duration::from_secs(365 * 86_400))
}

struct Run<'a> {
    call: Call,
    options: &'a MaintenanceOptions,
    until: Instant,
    report: MaintenanceReport,
    /// Bytes that jobs moved.
    moved: u64,
}

impl Run<'_> {
    fn left(&self) -> i64 {
        i64::from(self.options.max_items) - self.report.examined as i64
    }

    fn may_go_on(&self) -> bool {
        self.left() > 0
            && Instant::now() < self.until
            && self.options.max_bytes.is_none_or(|max| self.report.bytes_freed + self.moved < max)
    }
}

/// Result of an item: whether it is finished, and the bytes it freed.
type Outcome = Result<(bool, i64)>;

impl Engine {
    pub(crate) async fn maintain(
        self: &Arc<Self>,
        access: &Option<Arc<Access>>,
        options: &MaintenanceOptions,
        only_cleanup: bool,
    ) -> Result<MaintenanceReport> {
        let mut call = self.begin(access)?;
        call.origin = Some("maintenance");
        if options.concurrency == 0 || options.concurrency > 64 {
            return Err(Error::argument("concurrency"));
        }
        self.authorize(&call, "maintain", None).await?;
        self.sync_clock().await?;
        if options.dry_run {
            let backlog = self.db.backlog(call.namespace(), &self.features().await?, self.now()).await?;
            return Ok(MaintenanceReport {
                examined: 0,
                remaining: backlog.due as u64,
                due_later: backlog.later as u64,
                next_due_at: backlog.next_due_at,
                ..MaintenanceReport::default()
            });
        }
        let features = transact!(&self.db, tx => {
            self.check_writable(&mut tx, call.namespace()).await
        })?;
        let mut run =
            Run { call, options, until: later(options.max_time), report: MaintenanceReport::default(), moved: 0 };
        if !only_cleanup {
            self.sweep(&mut run, LEASED).await?;
            self.sweep(&mut run, "'issued'").await?;
        }
        self.sweep(&mut run, "'pending'").await?;
        if !only_cleanup && features.has("jobs") {
            self.sweep_jobs(&mut run, true).await?;
            self.sweep_jobs(&mut run, false).await?;
        }
        if !only_cleanup && run.may_go_on() {
            let now = self.now();
            let limit = run.left();
            let namespace = run.call.namespace();
            transact!(&self.db, tx => {
                if features.has("outbox") {
                    tx.prune_events(namespace, now).await?;
                }
                Ok(tx.prune(namespace, &features, now, limit).await?)
            })?;
        }
        let backlog = self.db.backlog(run.call.namespace(), &features, self.now()).await?;
        run.report.due_later = (backlog.later as u64).saturating_sub(run.report.remaining);
        run.report.remaining += backlog.due as u64;
        run.report.next_due_at = backlog.next_due_at;
        run.report.truncated = !run.may_go_on() && backlog.due > 0;
        self.emit("maintenance.completed", Facts::default());
        Ok(run.report)
    }

    /// Handles due rows in the given states until none is left or a bound is reached.
    async fn sweep(self: &Arc<Self>, run: &mut Run<'_>, states: &str) -> Result<()> {
        while run.may_go_on() {
            let batch = run.left().min(run.options.concurrency as i64 * 4);
            let rows = self.db.due(run.call.namespace(), states, self.now(), batch).await?;
            if rows.is_empty() {
                break;
            }
            let call = run.call.clone();
            let mut items = stream::iter(rows)
                .map(|row| {
                    let call = &call;
                    async move { self.item(call, &row).await }
                })
                .buffer_unordered(run.options.concurrency);
            let mut moved = false;
            while let Some(outcome) = items.next().await {
                run.report.examined += 1;
                match outcome {
                    Ok((true, bytes)) => {
                        moved = true;
                        run.report.completed += 1;
                        run.report.bytes_freed += bytes.max(0) as u64;
                    }
                    Ok((false, _)) => run.report.failed += 1,
                    // It waits for a client with a content policy.
                    Err(error) if error.code() == Code::ContentCheckFailed && self.content_policy.is_none() => {
                        moved = true;
                        run.report.remaining += 1;
                    }
                    Err(error) if error.code() == Code::CatalogUnavailable => return Err(error),
                    Err(_) => run.report.failed += 1,
                }
            }
            // Rows that failed are due later; without progress the same ones would come back.
            if !moved {
                break;
            }
        }
        Ok(())
    }

    /// Runs the jobs that are due, one after the other.
    async fn sweep_jobs(self: &Arc<Self>, run: &mut Run<'_>, repairs: bool) -> Result<()> {
        // A job that was looked at does not come back in the same run.
        let mut seen = std::collections::BTreeSet::new();
        while run.may_go_on() {
            let jobs = self.due_jobs(&run.call, repairs, 50).await?;
            let Some(job) = jobs.into_iter().find(|job| seen.insert(job.id.clone())) else {
                break;
            };
            let bounds = Bounds {
                items: run.left(),
                bytes: run.options.max_bytes.map(|max| {
                    i64::try_from(max.saturating_sub(run.report.bytes_freed + run.moved)).unwrap_or(i64::MAX)
                }),
                until: run.until,
            };
            let turn = match self.run_job(&run.call, &job, self.job_handler(&job)?, &bounds).await {
                Ok(turn) => turn,
                Err(error) if error.code() == Code::CatalogUnavailable => return Err(error),
                // Someone else has it.
                Err(_) => continue,
            };
            let [bytes, done, failed, skipped] = difference(&job, &turn.job).map(|count| count.max(0) as u64);
            run.report.examined += (done + failed + skipped).max(1);
            run.report.completed += done;
            run.report.failed += failed + u64::from(turn.job.attempt > 0);
            run.moved += bytes;
        }
        Ok(())
    }

    async fn item(self: &Arc<Self>, call: &Call, row: &Transfer) -> Outcome {
        // Every item has its own lease, and has to be done within it.
        let mut call = call.clone();
        call.owner = random_id();
        call.deadline = Instant::now() + Duration::from_millis(ITEM_LEASE_MS as u64);
        call.deadline_ms = self.now() + ITEM_LEASE_MS - LEASE_MARGIN_MS;
        match row.state {
            State::Pending => {
                let cleaned = self.clean(&call, row).await?;
                let bytes = if cleaned == Cleaned::Done { row.stored_size } else { 0 };
                Ok((matches!(cleaned, Cleaned::Done | Cleaned::Waiting), bytes))
            }
            State::Issued if row.kind == Kind::Multipart => Ok((self.expire_session(&call, row).await?, 0)),
            State::Issued => Ok((self.expire(&call, row).await?, 0)),
            State::Retryable => {
                // The caller did not come back within the time a token is kept.
                let left = super::publish::Leaving::new(super::publish::Spent::Assumed, super::publish::Residue::None);
                let code = row.last_error.as_deref().and_then(Code::parse);
                let code = code.unwrap_or(Code::Timeout);
                let ended = self.end(&call, row, State::Aborted, code, left).await?;
                Ok((ended, 0))
            }
            _ => {
                if row.kind == Kind::Multipart && row.state != State::Verifying {
                    self.abort_unknown(&call, row).await?;
                }
                match self.recover(&call, row).await? {
                    Some(row) if row.state == State::Verifying => {
                        self.conclude(&call, &row, None).await?;
                        Ok((true, 0))
                    }
                    recovered => Ok((recovered.is_some(), 0)),
                }
            }
        }
    }
}
