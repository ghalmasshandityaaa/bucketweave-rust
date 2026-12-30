//! Rules that delete objects and old versions: planned first, then applied to what is still as
//! planned.

use super::imports::OUT_OF_TIME;
use super::jobs::{Handler, JobInfo, KeyResult, NewJob, Step, Turn};
use crate::catalog::{History, Position, records};
use crate::domain::jobs::JobKey;
use crate::domain::lifecycle::{Item, LifecycleRule, check, common_prefix};
use crate::domain::listing::{decode_cursor, encode_cursor};
use crate::domain::names::is_identifier;
use crate::domain::state::text;
use crate::engine::{Access, Call, Engine};
use crate::error::{Code, Error, Result};
use futures_util::future::BoxFuture;
use serde::Serialize;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::Arc;

/// One deletion that a rule asks for.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct LifecycleAction {
    /// Id of the rule.
    pub rule: String,
    /// `delete` for an object, `delete-version` for an old version.
    pub kind: &'static str,
    /// Logical key.
    pub key: String,
    /// Generation.
    pub generation: String,
    /// Revision of the route, or of the version.
    #[serde(serialize_with = "text")]
    pub revision: i64,
    /// Logical size.
    #[serde(serialize_with = "text")]
    pub size: i64,
    /// Under retention or legal hold: applying will not delete it.
    pub protected: bool,
}

/// What the rules would delete now.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct LifecyclePlan {
    /// The rules it was made from.
    pub rules: Vec<LifecycleRule>,
    /// In the order of the keys.
    pub actions: Vec<LifecycleAction>,
    /// Keys looked at.
    pub examined: u64,
    /// Present when something follows, for the next plan.
    pub cursor: Option<String>,
}

/// Bounds of [`Lifecycle::plan`].
#[derive(Clone, Debug)]
pub struct LifecyclePlanOptions {
    /// Cursor of the plan before.
    pub cursor: Option<String>,
    /// 1 to 100000. Default 1000. The last key can bring some more.
    pub max_actions: u32,
}

impl Default for LifecyclePlanOptions {
    fn default() -> Self {
        LifecyclePlanOptions { cursor: None, max_actions: 1000 }
    }
}

/// Bounds of [`Lifecycle::apply`].
#[derive(Clone, Copy, Debug, Default)]
pub struct LifecycleBounds {
    /// Only the first actions of the plan.
    pub max_items: Option<usize>,
    /// Begins no deletion that would go over this many bytes.
    pub max_bytes: Option<u64>,
}

/// What became of an action.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct LifecycleResult {
    /// The action.
    pub action: LifecycleAction,
    /// `deleted`, `retained`, `changed` when the rules do not say so any more, or `failed`.
    pub outcome: &'static str,
    /// Why it was not deleted.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub code: Option<&'static str>,
}

fn tags_of(text: &str) -> Result<BTreeMap<String, String>> {
    serde_json::from_str(text).map_err(|_| Error::new(Code::CatalogUnavailable))
}

impl Engine {
    /// Each object and version once, by the first rule that removes it.
    async fn plan_key(&self, call: &Call, rules: &[LifecycleRule], key: &str) -> Result<Vec<LifecycleAction>> {
        let now = self.now();
        let features = self.features().await?;
        let route = self.db.read_route(call.namespace(), key).await?.filter(|route| route.live);
        let versions = match features.has("versions") {
            true => records::versions(&mut &self.db, call.namespace(), key, None, None).await?,
            false => Vec::new(),
        };
        let mut actions = Vec::new();
        if let Some(route) = route {
            let tags = tags_of(&route.tags)?;
            let item = Item { key, size: route.size, tags: &tags, since: route.updated_at };
            let row = versions.iter().find(|row| row.generation == route.generation);
            let rule = rules.iter().find(|rule| rule.noncurrent.is_none() && rule.matches(&item, now));
            actions.extend(rule.map(|rule| LifecycleAction {
                rule: rule.id.clone(),
                kind: "delete",
                key: key.to_owned(),
                // While versions are kept the bytes stay, and so does what protects them.
                protected: features.history != History::Enabled && row.is_some_and(|row| row.is_protected(now)),
                generation: route.generation,
                revision: route.revision,
                size: route.size,
            }));
        }
        let old = versions.iter().filter(|row| !row.is_marker()).filter_map(|row| Some((row, row.noncurrent_at?)));
        for (place, (row, since)) in old.enumerate() {
            let tags = tags_of(&row.tags)?;
            let item = Item { key, size: row.size, tags: &tags, since: row.created_at };
            let rule = rules.iter().find(|rule| {
                rule.noncurrent.is_some_and(|old| old.matches(place, since, now)) && rule.matches(&item, now)
            });
            actions.extend(rule.map(|rule| LifecycleAction {
                rule: rule.id.clone(),
                kind: "delete-version",
                key: key.to_owned(),
                generation: row.generation.clone(),
                revision: row.revision,
                size: row.size,
                protected: row.is_protected(now),
            }));
        }
        Ok(actions)
    }

    async fn lifecycle_keys(&self, call: &Call, prefix: &str, after: Option<&str>) -> Result<Vec<String>> {
        let versions = self.features().await?.has("versions");
        self.db.next_keys(call.namespace(), Position { prefix, after }, versions).await
    }

    /// Only if the rules still say so: the object may have been replaced, or newer versions be
    /// gone.
    async fn apply_action(
        &self,
        call: &Call,
        rules: &[LifecycleRule],
        action: &LifecycleAction,
    ) -> Result<LifecycleResult> {
        let result = |outcome, code: Option<Code>| {
            Ok(LifecycleResult { action: action.clone(), outcome, code: code.map(Code::as_str) })
        };
        let same = |now: &LifecycleAction| {
            (now.kind, &now.generation, now.revision) == (action.kind, &action.generation, action.revision)
        };
        if !self.plan_key(call, rules, &action.key).await?.iter().any(same) {
            return result("changed", None);
        }
        let (key, live) = (action.key.as_str(), action.kind == "delete");
        let done = async {
            if live {
                self.delete_route(call, key, Some(action.revision)).await?;
            } else {
                self.remove_version(call, key, &action.generation).await?;
            }
            Ok(())
        };
        match done.await {
            Ok(()) => result("deleted", None),
            Err(error) => {
                let error: Error = error;
                match error.code() {
                    Code::CatalogUnavailable | Code::Closed => Err(error),
                    Code::Retention => result("retained", Some(Code::Retention)),
                    code @ (Code::Conflict | Code::NotFound) => result("changed", Some(code)),
                    code => result("failed", Some(code)),
                }
            }
        }
    }
}

/// Deletes by age, size, tags and number of versions. It runs when you call it.
///
/// The authorizer is asked with the `prefix` that all rules share and without a key: an allowance
/// covers everything below it, and no single object is asked for later.
pub struct Lifecycle<'a> {
    pub(crate) engine: &'a Arc<Engine>,
    pub(crate) access: &'a Option<Arc<Access>>,
}

impl Lifecycle<'_> {
    /// Asks once for everything below what the rules have in common.
    async fn begin(&self, rules: &[LifecycleRule], deletes: bool) -> Result<Call> {
        let call = self.engine.begin(self.access)?;
        let mut actions = vec!["maintain"];
        if deletes {
            actions.extend(rules.iter().any(|rule| rule.noncurrent.is_none()).then_some("delete"));
            actions.extend(rules.iter().any(|rule| rule.noncurrent.is_some()).then_some("permanent-delete"));
        }
        let prefix = common_prefix(rules);
        for action in actions {
            self.engine.authorize_with(&call, action, None, Some(&prefix)).await?;
        }
        Ok(call)
    }

    /// What the rules would delete now. Changes nothing.
    pub async fn plan(&self, rules: &[LifecycleRule], options: LifecyclePlanOptions) -> Result<LifecyclePlan> {
        check(rules)?;
        if !(1..=100_000).contains(&options.max_actions) {
            return Err(Error::argument("maxActions"));
        }
        let call = self.begin(rules, false).await?;
        let prefix = common_prefix(rules);
        let position = options.cursor.map(|cursor| decode_cursor(&cursor, call.namespace(), &prefix, ""));
        let mut position = position.transpose()?;
        let mut plan = LifecyclePlan { rules: rules.to_vec(), actions: Vec::new(), examined: 0, cursor: None };
        loop {
            let keys = self.engine.lifecycle_keys(&call, &prefix, position.as_deref()).await?;
            if keys.is_empty() {
                return Ok(plan);
            }
            for key in keys {
                let full = plan.actions.len() >= options.max_actions as usize || call.is_over();
                if let Some(position) = position.as_deref().filter(|_| full && plan.examined > 0) {
                    plan.cursor = Some(encode_cursor(call.namespace(), &prefix, "", position));
                    return Ok(plan);
                }
                plan.actions.extend(self.engine.plan_key(&call, rules, &key).await?);
                plan.examined += 1;
                position = Some(key);
            }
        }
    }

    /// Does what was planned, as far as the rules still say so. Retention and legal hold always win.
    pub async fn apply(&self, plan: &LifecyclePlan, bounds: LifecycleBounds) -> Result<Vec<LifecycleResult>> {
        check(&plan.rules)?;
        let call = self.begin(&plan.rules, true).await?;
        let mut bytes = 0_u64;
        let mut results = Vec::new();
        for action in plan.actions.iter().take(bounds.max_items.unwrap_or(usize::MAX)) {
            let size = action.size as u64;
            if call.is_over() || bounds.max_bytes.is_some_and(|max| bytes + size > max) {
                break;
            }
            let result = self.engine.apply_action(&call, &plan.rules, action).await?;
            bytes += if result.outcome == "deleted" { size } else { 0 };
            results.push(result);
        }
        Ok(results)
    }

    /// Goes once through the whole namespace as a job, with
    /// [`Client::run_maintenance`](crate::Client::run_maintenance) or
    /// [`Jobs::run`](crate::Jobs::run). `CONFLICT` while a run of this name with other rules is not
    /// finished.
    pub async fn start(&self, name: &str, rules: &[LifecycleRule]) -> Result<JobInfo> {
        check(rules)?;
        if !is_identifier(name) {
            return Err(Error::argument("name"));
        }
        let call = self.begin(rules, true).await?;
        let params = json!({ "rules": rules.iter().map(LifecycleRule::document).collect::<Vec<_>>() });
        let job = self.engine.start_equal(&call, &NewJob::new(JobKey::Lifecycle(name), params)).await?;
        Ok(JobInfo::new(job, self.engine.now()))
    }
}

/// The next keys, up to the first one with something to delete.
pub(crate) struct LifecycleStep;

impl Handler for LifecycleStep {
    fn step<'a>(&'a self, engine: &'a Arc<Engine>, turn: &'a mut Turn) -> BoxFuture<'a, Result<Step>> {
        Box::pin(async move {
            let unknown = || Error::detail(Code::Unsupported, "a rule that this version does not know");
            let rules: Value = turn.param("rules")?;
            let rules: Option<Vec<_>> =
                rules.as_array().and_then(|rules| rules.iter().map(LifecycleRule::parse).collect());
            let rules = rules.ok_or_else(unknown)?;
            check(&rules).map_err(|_| unknown())?;
            let keys = engine.lifecycle_keys(&turn.call, &common_prefix(&rules), turn.job.position.as_deref()).await?;
            let mut step = Step { finished: keys.is_empty(), ..Step::default() };
            let mut examined = 0;
            for key in keys {
                let actions = engine.plan_key(&turn.call, &rules, &key).await?;
                for action in &actions {
                    let result = engine.apply_action(&turn.call, &rules, action).await?;
                    if result.code == OUT_OF_TIME {
                        let progress = examined > 0 || step.done + step.failed + step.skipped > 0;
                        return if progress { Ok(step) } else { Err(Error::new(Code::Timeout)) };
                    }
                    match result.outcome {
                        "deleted" => (step.done, step.bytes) = (step.done + 1, step.bytes + action.size),
                        "failed" => step.failed += 1,
                        "retained" => step.skipped += 1,
                        // Something else became of it meanwhile.
                        _ => {}
                    }
                    let (outcome, code) = (result.outcome, result.code);
                    turn.results.push(KeyResult { key: key.clone(), target: None, outcome, code });
                }
                examined += 1;
                step.position = Some(key);
                if !actions.is_empty() || examined >= turn.items || turn.is_over() {
                    break;
                }
            }
            Ok(step)
        })
    }
}
