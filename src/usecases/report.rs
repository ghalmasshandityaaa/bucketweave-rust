//! Usage, health, explanations and diagnostics.

use super::admission::{Among, Draft, Observed, Wish, breaker_row, check_key, groups, sum_usage, window_ids};
use crate::catalog::{UsageRow, records};
use crate::contract::{CONTRACT_VERSION, PROVIDERS, SCHEMA_VERSION};
use crate::domain::config::Strategy;
use crate::domain::event::decimal;
use crate::domain::limits::{Limit, Metric, Mode, Op, Window};
use crate::domain::planner::Decision;
use crate::domain::state::{Kind, text};
use crate::engine::{Access, Engine, Missed, SHARED, Sent};
use crate::error::Result;
use crate::health::{ProviderHealth, Traffic};
use serde::Serialize;
use std::collections::BTreeMap;
use std::sync::Arc;

/// Use of one allowance of a billing group.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct GroupUsage {
    /// Billing group.
    pub billing_group: String,
    /// Metric.
    pub metric: &'static str,
    /// Window, for example `month`.
    pub window: String,
    /// Settled.
    #[serde(serialize_with = "text")]
    pub committed: i64,
    /// Held for open operations.
    #[serde(serialize_with = "text")]
    pub reserved: i64,
    /// Declared in the configuration.
    #[serde(serialize_with = "text")]
    pub external: i64,
    /// The limit.
    #[serde(serialize_with = "decimal", skip_serializing_if = "Option::is_none")]
    pub max: Option<i64>,
    /// What is left of it.
    #[serde(serialize_with = "decimal", skip_serializing_if = "Option::is_none")]
    pub available: Option<i64>,
}

/// Counters of the catalog. They are estimates: the invoice of the provider decides.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct UsageReport {
    /// Always `estimated`.
    pub confidence: &'static str,
    /// Always `catalog`: requests outside this library are not in it.
    pub scope: &'static str,
    /// Time of the report, ms since the epoch.
    pub measured_at: i64,
    /// One entry per limit, and one for `bytes` and `objects` also without a limit.
    pub groups: Vec<GroupUsage>,
    /// Logical bytes of the live objects of this namespace.
    #[serde(serialize_with = "text")]
    pub logical_bytes: i64,
    /// Live objects of this namespace.
    #[serde(serialize_with = "text")]
    pub live_objects: i64,
    /// Bytes that wait for deletion.
    #[serde(serialize_with = "text")]
    pub pending_cleanup_bytes: i64,
    /// Start of the oldest work that is not finished.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub oldest_pending_at: Option<i64>,
    /// Revision of the placement policy.
    pub policy_revision: String,
}

/// What a write would be, for `explain_write`.
#[derive(Clone, Debug, Default)]
pub struct ExplainOptions {
    /// Size.
    pub size: u64,
    /// Whether it is a direct upload.
    pub direct: bool,
    /// Content type.
    pub content_type: Option<String>,
    /// Tags.
    pub tags: BTreeMap<String, String>,
    /// Only these providers.
    pub providers: Option<Vec<String>>,
    /// Only providers with these labels.
    pub labels: BTreeMap<String, String>,
}

/// Whether a recorded copy can be read.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct ReadCandidate {
    /// Provider id.
    pub id: String,
    /// Whether a read would use it.
    pub eligible: bool,
    /// `SELECTED`, `RANKED_LOWER`, `NOT_CONFIGURED`, `DISABLED`, `UNHEALTHY`, `MISSING`,
    /// `QUARANTINED` or `WRITING`.
    pub reason: &'static str,
}

/// Where a read would go.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct ReadDecision {
    /// Generation.
    pub generation: String,
    /// Route revision.
    #[serde(serialize_with = "text")]
    pub revision: i64,
    /// Provider that would be asked.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub selected: Option<String>,
    /// Every copy.
    pub candidates: Vec<ReadCandidate>,
}

/// Versions and state of a client.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct Inspection {
    /// Version of this library.
    pub engine_version: &'static str,
    /// Version of the behavior contract.
    pub contract_version: u32,
    /// Version of the SQL schema.
    pub schema_version: i64,
    /// Version of the provider catalog.
    pub catalog_version: &'static str,
    /// `sqlite`, `postgres` or `mysql`.
    pub database: &'static str,
    /// Migrations in the database.
    pub migrations: Vec<String>,
    /// Features that are on in this namespace.
    pub features: Vec<String>,
    /// Open connections.
    pub pool_size: u32,
    /// Open connections that nobody uses.
    pub pool_idle: u32,
    /// Revision of the placement policy.
    pub policy_revision: String,
    /// `EPHEMERAL_STORAGE` when the SQLite file is on a file system that does not outlive the
    /// machine or the container.
    pub warnings: Vec<&'static str>,
}

impl Engine {
    pub(crate) async fn usage(&self, access: &Option<Arc<Access>>) -> Result<UsageReport> {
        let call = self.begin(access)?;
        self.authorize(&call, "maintain", None).await?;
        let live = &call.live;
        let now = self.now();
        let limits = live.snap.targets.iter().flat_map(|target| &target.limits);
        let rows = self.db.read_usage(&groups(live), &window_ids(limits, now)).await?;
        let reports = groups(live)
            .into_iter()
            .flat_map(|group| {
                let target = live.snap.targets.iter().find(|target| target.is_enabled() && target.group == group);
                let external = |metric: &Metric| target.map_or(0, |t| t.external.get(metric).copied().unwrap_or(0));
                let limits = target.map_or(&[] as &[Limit], |target| &target.limits);
                let mut windows: Vec<(Metric, Window, Option<i64>)> =
                    limits.iter().map(|limit| (limit.metric, limit.window, Some(limit.max))).collect();
                // Occupancy is always counted, with or without a limit.
                for metric in [Metric::Bytes, Metric::Objects] {
                    if !windows.iter().any(|(known, _, _)| *known == metric) {
                        windows.push((metric, Window::None, None));
                    }
                }
                windows.sort();
                let rows = &rows;
                windows
                    .into_iter()
                    .map(move |(metric, window, max)| {
                        let ids = window.sum_ids(now);
                        let sum = |amount: fn(&UsageRow) -> i64| -> i64 {
                            rows.iter()
                                .filter(|row| row.scope == group && row.metric == metric)
                                .filter(|row| ids.contains(&row.window))
                                .map(amount)
                                .fold(0, i64::saturating_add)
                        };
                        let (committed, reserved) = (sum(|r| r.committed), sum(|r| r.reserved));
                        let external = external(&metric);
                        GroupUsage {
                            billing_group: group.clone(),
                            metric: metric.as_str(),
                            window: window.to_string(),
                            committed,
                            reserved,
                            external,
                            max,
                            available: max.map(|max| {
                                let used = committed.saturating_add(reserved).saturating_add(external);
                                max.saturating_sub(used).max(0)
                            }),
                        }
                    })
                    .collect::<Vec<_>>()
            })
            .collect();
        let (live_objects, logical_bytes) = self.db.live_totals(call.namespace()).await?;
        let (pending_cleanup_bytes, oldest_pending_at) = self.db.pending_totals(call.namespace()).await?;
        Ok(UsageReport {
            confidence: "estimated",
            scope: "catalog",
            measured_at: now,
            groups: reports,
            logical_bytes,
            live_objects,
            pending_cleanup_bytes,
            oldest_pending_at,
            policy_revision: live.snap.policy.revision.clone(),
        })
    }

    pub(crate) async fn health(&self, access: &Option<Arc<Access>>, probe: bool) -> Result<Vec<ProviderHealth>> {
        let call = self.begin(access)?;
        self.authorize(&call, "maintain", None).await?;
        let mut out = Vec::new();
        for target in &call.snap().targets {
            let mut result = None;
            if probe && target.is_enabled() {
                let backend = call.live.backend(target)?;
                if let Some(inspector) = &backend.inspector {
                    self.record(target, &Sent::one(Op::Head)).await?;
                    let key = format!("{}/g/{}", target.managed_prefix, "0".repeat(32));
                    let head = inspector.head(&key, None);
                    let asked = self.request(&call, target, Op::Head, Traffic::Read, || 0, head).await;
                    result = Some(match asked {
                        Ok(_) => "ok",
                        Err(Missed::Deadline) => "timeout",
                        Err(Missed::Failed(error)) => error.class().as_str(),
                    });
                }
            }
            let now = self.now();
            let sample = self.health.sample(&target.fp, now);
            let suspended = if target.is_enabled() {
                let name = breaker_row(&target.fp);
                let rows = self.db.cursor_values(SHARED, std::slice::from_ref(&name));
                rows.await?.get(&name).and_then(|until| until.parse().ok())
            } else {
                None
            };
            out.push(ProviderHealth {
                id: target.id.clone(),
                mode: target.mode.as_str(),
                breakers: self.health.report(&target.fp, now),
                throttled_until: Some(self.health.throttled_until(&target.fp)).filter(|until| *until > now),
                suspended_until: suspended.filter(|until| *until > now),
                p50_ms: sample.map(|sample| sample.p50_ms),
                fail_ppm: sample.map(|sample| sample.fail_ppm),
                probe: result,
            });
        }
        Ok(out)
    }

    pub(crate) async fn explain_write(
        &self,
        access: &Option<Arc<Access>>,
        key: &str,
        options: ExplainOptions,
    ) -> Result<Decision> {
        let call = self.begin(access)?;
        let (kind, mode) = if options.direct { (Kind::Direct, Mode::Direct) } else { (Kind::Put, Mode::Stream) };
        let draft = Draft::new(
            kind,
            mode,
            Wish {
                key: key.to_owned(),
                size: options.size,
                content_type: options.content_type,
                tags: options.tags,
                providers: options.providers,
                labels: options.labels,
                ..Wish::default()
            },
        )?;
        self.authorize(&call, "write", Some(key)).await?;
        let live = &call.live;
        let namespace = call.namespace();
        let now = self.now();
        let route = self.db.read_route(namespace, key).await?;
        let current = match route.filter(|route| route.live) {
            Some(route) => {
                let features = self.features().await?;
                Some(self.holders(&mut &self.db, live, &features, &route).await?)
            }
            None => None,
        };
        let limits = live.snap.targets.iter().flat_map(|target| &target.limits);
        let rows = self.db.read_usage(&groups(live), &window_ids(limits, now)).await?;
        let names: Vec<_> = live.snap.targets.iter().map(|t| breaker_row(&t.fp)).collect();
        let policy = &live.snap.policy;
        let cursor = match policy.strategy.cursor_name(&policy.pool) {
            Some(name) => self.db.cursor_values(namespace, std::slice::from_ref(&name)).await?.remove(&name),
            None => None,
        };
        let observed = Observed {
            usage: sum_usage(live, &rows, now),
            leased: match policy.strategy {
                Strategy::LeastActive => self.db.leased(now).await?,
                _ => BTreeMap::new(),
            },
            suspended: self.db.cursor_values(SHARED, &names).await?,
            cursor,
        };
        let among = Among::default();
        Ok(self.plan(live, &draft, &among, &observed, current.as_deref(), now)?.decision)
    }

    pub(crate) async fn explain_read(&self, access: &Option<Arc<Access>>, key: &str) -> Result<ReadDecision> {
        let call = self.begin(access)?;
        check_key(key)?;
        self.authorize(&call, "read", Some(key)).await?;
        let found = self.live_generation(&call, key).await?;
        let mut candidates = Vec::new();
        let mut selected = None;
        for copy in &found.copies {
            let target = call.snap().target(&copy.provider_id);
            let reason = match (copy.state.as_str(), target) {
                (records::MISSING, _) => "MISSING",
                (records::QUARANTINED, _) => "QUARANTINED",
                (records::WRITING, _) => "WRITING",
                (_, None) => "NOT_CONFIGURED",
                (_, Some(target)) if !target.is_enabled() => "DISABLED",
                (_, Some(target)) if target.fp != copy.target_fp => "NOT_CONFIGURED",
                (_, Some(target)) if self.health.is_open(&target.fp, Traffic::Read, self.now()) => "UNHEALTHY",
                _ if selected.is_some() => "RANKED_LOWER",
                _ => "SELECTED",
            };
            if reason == "SELECTED" {
                selected = Some(copy.provider_id.clone());
            }
            let eligible = matches!(reason, "SELECTED" | "RANKED_LOWER");
            candidates.push(ReadCandidate { id: copy.provider_id.clone(), eligible, reason });
        }
        Ok(ReadDecision { generation: found.holder.generation, revision: found.holder.revision, selected, candidates })
    }

    pub(crate) async fn inspect(&self, access: &Option<Arc<Access>>) -> Result<Inspection> {
        let call = self.begin(access)?;
        self.authorize(&call, "maintain", None).await?;
        let features = self.features().await?;
        let (pool_size, pool_idle) = self.db.statistics();
        Ok(Inspection {
            engine_version: env!("CARGO_PKG_VERSION"),
            contract_version: CONTRACT_VERSION,
            schema_version: SCHEMA_VERSION,
            catalog_version: &PROVIDERS.catalog_version,
            database: self.db.dialect().name(),
            migrations: self.db.applied_migrations().await?,
            features: features.names().map(Into::into).collect(),
            pool_size,
            pool_idle,
            policy_revision: call.snap().policy.revision.clone(),
            warnings: self.db.is_ephemeral().await.then_some("EPHEMERAL_STORAGE").into_iter().collect(),
        })
    }
}
