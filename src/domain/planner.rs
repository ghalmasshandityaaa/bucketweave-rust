//! Placement (SPEC section 8). Pure: everything it uses is in the input.

use super::config::{OrderRequest, Overwrite, Policy, ProviderMode, QuotaMode, Rule, Strategy, Target};
use super::event::decimal;
use super::json::canonical_map;
use super::limits::{Limit, MOST_COUNTED, Metric, Mode, Op, Window};
use super::state::Kind;
use crate::error::{Error, Result};
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet};

/// What was observed about a target by this process.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Sample {
    pub p50_ms: i64,
    pub fail_ppm: i64,
    pub count: i64,
    /// Age of the tenth newest observation.
    pub age_ms: i64,
}

impl Sample {
    fn is_warm(&self) -> bool {
        self.count >= 10 && self.age_ms <= 300_000
    }
}

#[derive(Clone, Debug)]
pub(crate) struct Candidate<'a> {
    pub target: &'a Target,
    pub leased: i64,
    pub breaker_open: bool,
    pub throttled_until: i64,
    pub suspended_until: i64,
    pub sample: Option<Sample>,
}

#[derive(Clone, Debug)]
pub(crate) struct Request<'a> {
    pub namespace: &'a str,
    pub key: &'a str,
    pub kind: Kind,
    pub mode: Mode,
    /// Logical size.
    pub size: i64,
    pub stored_size: i64,
    pub part_size: Option<i64>,
    pub content_type: &'a str,
    pub tags: &'a BTreeMap<String, String>,
    /// Only these providers.
    pub providers: Option<&'a [String]>,
    pub labels: &'a BTreeMap<String, String>,
}

/// Use of each (scope, metric, window), committed plus reserved.
pub(crate) type Usage = BTreeMap<(String, Metric, Window), i64>;

pub(crate) struct Input<'a> {
    pub now: i64,
    pub policy: &'a Policy,
    pub request: Request<'a>,
    /// In the order of the configuration.
    pub candidates: Vec<Candidate<'a>>,
    pub usage: &'a Usage,
    /// Stored state of the strategy.
    pub cursor: Option<&'a str>,
    /// Providers that hold the live object. `None` for a new object.
    pub current: Option<&'a [String]>,
}

/// Why a provider was or was not picked.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct CandidateReport {
    /// Provider id.
    pub id: String,
    /// Whether it could take the object.
    pub eligible: bool,
    /// Reason from the contract, for example `INSUFFICIENT_STORAGE`.
    pub reason: &'static str,
    /// Free bytes before this object, when a limit is known.
    #[serde(serialize_with = "decimal", skip_serializing_if = "Option::is_none")]
    pub available_bytes: Option<i64>,
}

/// A placement decision, explained.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct Decision {
    /// `put`, `direct`, `multipart` or `copy`.
    pub operation: &'static str,
    /// Name of the strategy.
    pub policy: &'static str,
    /// Revision of the policy.
    pub policy_revision: String,
    /// `new-object` or `existing-object`.
    pub scope: &'static str,
    /// Copies the policy asks for.
    pub required_copies: usize,
    /// Selected providers, best first.
    pub selected: Vec<String>,
    /// Copies left for later.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub deferred: Option<usize>,
    /// Every provider, in base order.
    pub candidates: Vec<CandidateReport>,
    /// Whether capacity was reserved.
    pub reservation_created: bool,
}

#[derive(Debug)]
pub(crate) struct Plan {
    pub decision: Decision,
    /// Every eligible target in order of preference, for the fixtures of the contract.
    #[cfg(test)]
    pub ranking: Vec<String>,
    /// Totals of the `adaptive` strategy, for the fixtures.
    #[cfg(test)]
    pub totals: BTreeMap<String, i64>,
    /// Value to store for the strategy.
    pub cursor: Option<String>,
}

/// Use of a limit including what the caller declared.
pub(crate) fn used(target: &Target, limit: &Limit, usage: &Usage) -> i64 {
    let key = (target.group.clone(), limit.metric, limit.window);
    let counted = usage.get(&key).copied().unwrap_or(0);
    counted.saturating_add(target.external.get(&limit.metric).copied().unwrap_or(0))
}

/// How long writes to a billing group stop after its provider refused one for a quota, and which
/// metric that is about: the limit of the configuration that is reached and ends last.
pub(crate) fn suspension(target: &Target, usage: &Usage, now: i64) -> (i64, &'static str) {
    let reached = target.limits.iter().filter(|limit| used(target, limit, usage) >= limit.max);
    let last = reached.map(|limit| (limit.window.ends_at(now), Reverse(limit.metric.as_str()))).max();
    let an_hour = now + 3_600_000;
    last.map_or((an_hour, "unknown"), |(end, Reverse(metric))| (end.unwrap_or(an_hour), metric))
}

/// The smallest free amount over the limits of a metric. `None` without a limit.
pub(crate) fn available(target: &Target, metric: Metric, usage: &Usage) -> Option<i64> {
    target
        .limits
        .iter()
        .filter(|limit| limit.metric == metric)
        .map(|limit| limit.max.saturating_sub(used(target, limit, usage)).max(0))
        .min()
}

/// Bytes that the catalog counts for the group, with or without a limit.
pub(crate) fn counted_bytes(target: &Target, usage: &Usage) -> i64 {
    usage.get(&(target.group.clone(), Metric::Bytes, Window::None)).copied().unwrap_or(0)
}

/// Why the group cannot take that much more of a metric.
pub(crate) fn refusal(target: &Target, metric: Metric, usage: &Usage, more: i64) -> Option<&'static str> {
    // The counter of the bytes has a bound of its own, because it must not leave 64 bits.
    let passes =
        metric == Metric::Bytes && more > 0 && counted_bytes(target, usage).saturating_add(more) > MOST_COUNTED;
    if !passes && available(target, metric, usage).is_none_or(|free| more <= free) {
        return None;
    }
    Some(match metric {
        Metric::Bytes | Metric::Objects => "INSUFFICIENT_STORAGE",
        _ => "BUDGET_EXHAUSTED",
    })
}

/// Estimated nano-USD, or `None` when a needed price is missing.
pub(crate) fn estimate(costs: &super::config::Costs, mode: Mode, size: i64, part_size: Option<i64>) -> Option<i128> {
    let months = i128::from(costs.horizon_months.unwrap_or(1));
    let mut requests = 0;
    for (op, count) in mode.operations(size, part_size) {
        let price = match op {
            Op::Head => costs.per_head?,
            Op::Copy => costs.per_copy?,
            _ => costs.per_put?,
        };
        requests += i128::from(count) * i128::from(price);
    }
    let storage = i128::from(size) * i128::from(costs.storage_gb_month?) * months;
    Some(storage / 1_000_000_000 + requests)
}

/// Rendezvous score of a provider for a key.
pub(crate) fn affinity(namespace: &str, key: &str, id: &str, weight: u32) -> u64 {
    let base = Sha256::new_with_prefix(format!("bwrh1\n{namespace}\n{key}\n{id}\n"));
    (0..weight)
        .map(|index| {
            let hash = base.clone().chain_update(index.to_string()).finalize();
            u64::from_be_bytes(hash[..8].try_into().expect("a hash has 32 bytes"))
        })
        .max()
        .unwrap_or(0)
}

struct Entry<'a> {
    candidate: &'a Candidate<'a>,
    needs: BTreeMap<Metric, i64>,
    available: Option<i64>,
    excluded: Option<&'static str>,
}

impl Entry<'_> {
    fn id(&self) -> &str {
        &self.candidate.target.id
    }

    fn charge(&self) -> i64 {
        self.needs.get(&Metric::Bytes).copied().unwrap_or(0)
    }
}

pub(crate) fn plan(input: &Input<'_>) -> Result<Plan> {
    let policy = input.policy;
    let request = &input.request;
    let mut entries: Vec<Entry<'_>> = input
        .candidates
        .iter()
        .map(|candidate| {
            let target = candidate.target;
            let needs = request.mode.needs(&target.operations, request.stored_size, request.part_size);
            let excluded = exclusion(input, candidate, &needs);
            Entry {
                candidate,
                needs,
                available: target.is_enabled().then(|| available(target, Metric::Bytes, input.usage)).flatten(),
                excluded,
            }
        })
        .collect();
    entries.sort_by(|a, b| {
        let order = |e: &Entry<'_>| (e.candidate.target.priority, e.candidate.target.ordinal);
        order(a).cmp(&order(b)).then_with(|| a.id().cmp(b.id()))
    });

    let current = input.current.unwrap_or_default();
    let holds = |entry: &Entry<'_>| current.iter().any(|id| id == entry.id());
    let pinned = input.current.is_some() && policy.overwrite == Overwrite::Pinned;
    let only_current = pinned && current.len() >= policy.copies;
    if only_current {
        entries.retain(|entry| holds(entry));
    }

    let eligible: Vec<&Entry<'_>> = entries.iter().filter(|e| e.excluded.is_none()).collect();
    let ranked = rank(input, &entries, eligible)?;
    #[cfg(test)]
    let totals = ranked.totals;
    let (mut ranking, state) = (ranked.list, ranked.weights);
    let must_hold = if pinned && !only_current {
        ranking.sort_by_key(|entry| !holds(entry));
        current.len()
    } else {
        0
    };
    // A current target that cannot take the object makes every set incomplete.
    let possible = ranking.iter().filter(|entry| holds(entry)).count() >= must_hold;

    let mut selected = Vec::new();
    let mut deferred = None;
    if possible {
        let find = |count: usize| {
            let mut set = Vec::new();
            search(input, &ranking, 0, count, &mut set)
                .then_some(set)
                .filter(|set| set.iter().filter(|e| holds(e)).count() >= must_hold.min(count))
        };
        if let Some(set) = find(policy.copies) {
            selected = set;
        } else if policy.allow_deferred && active_domains(input) >= policy.copies {
            let fewer = (policy.min_writes..policy.copies).rev();
            if let Some((count, set)) =
                fewer.filter(|count| *count >= must_hold).find_map(|count| Some((count, find(count)?)))
            {
                selected = set;
                deferred = Some(policy.copies - count);
            }
        }
    }

    let first = selected.first().map(|entry| entry.id().to_owned());
    let may_store = input.current.is_none() || policy.overwrite == Overwrite::Relocate;
    let cursor =
        first.as_deref().filter(|_| may_store && policy.strategy.cursor_name(&policy.pool).is_some()).map(|first| {
            match state {
                Some(mut weights) => {
                    let total: i64 = ranking.iter().map(|entry| i64::from(entry.candidate.target.weight)).sum();
                    if let Some(weight) = weights.get_mut(first) {
                        *weight -= total;
                    }
                    let text = weights.into_iter().map(|(id, weight)| (id, weight.to_string())).collect();
                    canonical_map(&text)
                }
                None => first.to_owned(),
            }
        });

    let picked: BTreeSet<&str> = selected.iter().map(|entry| entry.id()).collect();
    let candidates = entries
        .iter()
        .map(|entry| CandidateReport {
            id: entry.id().to_owned(),
            eligible: entry.excluded.is_none(),
            reason: match entry.excluded {
                Some(reason) => reason,
                None if picked.contains(entry.id()) => policy.strategy.reason(),
                None if picked.is_empty() => "NO_INDEPENDENT_SET",
                None => "RANKED_LOWER",
            },
            available_bytes: entry.available,
        })
        .collect();
    Ok(Plan {
        decision: Decision {
            operation: request.kind.as_str(),
            policy: policy.strategy.as_str(),
            policy_revision: policy.revision.clone(),
            scope: if input.current.is_some() { "existing-object" } else { "new-object" },
            required_copies: policy.copies,
            selected: selected.iter().map(|entry| entry.id().to_owned()).collect(),
            deferred,
            candidates,
            reservation_created: false,
        },
        #[cfg(test)]
        ranking: ranking.iter().map(|entry| entry.id().to_owned()).collect(),
        #[cfg(test)]
        totals,
        cursor,
    })
}

fn rule_matches(rule: &Rule, request: &Request<'_>) -> bool {
    let size = request.size as u64;
    rule.key_prefix.as_deref().is_none_or(|prefix| request.key.starts_with(prefix))
        && rule.min_size.is_none_or(|min| size >= min)
        && rule.max_size.is_none_or(|max| size <= max)
        && rule.content_type.as_deref().is_none_or(|kind| kind == request.content_type)
        && rule.operation.as_deref().is_none_or(|kind| kind == request.kind.as_str())
        && contains(request.tags, &rule.tags)
}

fn contains(have: &BTreeMap<String, String>, want: &BTreeMap<String, String>) -> bool {
    want.iter().all(|(name, value)| have.get(name) == Some(value))
}

fn exclusion(input: &Input<'_>, candidate: &Candidate<'_>, needs: &BTreeMap<Metric, i64>) -> Option<&'static str> {
    let target = candidate.target;
    let request = &input.request;
    match target.mode {
        ProviderMode::Disabled => return Some("DISABLED"),
        ProviderMode::ReadOnly => return Some("READ_ONLY"),
        ProviderMode::Cordoned => return Some("CORDONED"),
        ProviderMode::Active => {}
    }
    let listed = |ids: &[String]| ids.contains(&target.id);
    let allowed = request.providers.is_none_or(listed)
        && contains(&target.labels, request.labels)
        && input.policy.rules.iter().filter(|rule| rule_matches(rule, request)).all(|rule| {
            rule.require_providers.as_deref().is_none_or(listed) && contains(&target.labels, &rule.require_labels)
        });
    if !allowed {
        return Some("NOT_ALLOWED");
    }
    if !missing_capabilities(target, request.mode).is_empty() {
        return Some("UNSUPPORTED_CAPABILITY");
    }
    let over = |max: Option<i64>| max.is_some_and(|max| request.stored_size > max);
    if over(target.max_object_bytes) || (request.mode != Mode::Multipart && over(target.max_put_bytes)) {
        return Some("OBJECT_TOO_LARGE");
    }
    if candidate.breaker_open {
        return Some("UNHEALTHY");
    }
    if candidate.throttled_until > input.now {
        return Some("THROTTLED");
    }
    if candidate.suspended_until > input.now {
        return Some("SUSPENDED");
    }
    if input.policy.quota_mode == QuotaMode::Strict && available(target, Metric::Bytes, input.usage).is_none() {
        return Some("UNKNOWN_LIMIT");
    }
    let refusals = || needs.iter().filter_map(|(metric, need)| refusal(target, *metric, input.usage, *need));
    refusals().find(|reason| *reason == "INSUFFICIENT_STORAGE").or_else(|| refusals().next())
}

/// Capabilities the mode needs and the target does not have.
pub(crate) fn missing_capabilities(target: &Target, mode: Mode) -> Vec<&'static str> {
    let needed: &[&str] = match mode {
        Mode::Stream | Mode::StreamedCopy => &["put"],
        // No header is known that would guard a ticket of Google against an added copy source.
        Mode::Direct if target.driver == "gcs" => &["presignPut", "copyIfMatch", "head", "signedHeadersEnforced"],
        Mode::Direct => &["presignPut", "copyIfMatch", "head"],
        Mode::Multipart => &["multipart"],
        Mode::NativeCopy => &["copy"],
        #[cfg(test)]
        Mode::CopySource => &["get"],
    };
    needed.iter().copied().filter(|name| !target.has(name)).collect()
}

fn active_domains(input: &Input<'_>) -> usize {
    input
        .candidates
        .iter()
        .filter(|c| c.target.mode == ProviderMode::Active)
        .map(|c| &c.target.domain)
        .collect::<BTreeSet<_>>()
        .len()
}

/// Depth first: the first set by rank with distinct domains whose charges fit every group.
fn search<'e, 'a>(
    input: &Input<'_>,
    ranking: &[&'e Entry<'a>],
    from: usize,
    count: usize,
    set: &mut Vec<&'e Entry<'a>>,
) -> bool {
    if set.len() == count {
        return true;
    }
    for index in from..ranking.len() {
        let entry = ranking[index];
        let target = entry.candidate.target;
        if set.iter().any(|other| other.candidate.target.domain == target.domain) {
            continue;
        }
        let fits = entry.needs.iter().all(|(metric, need)| {
            let shared: i64 = set
                .iter()
                .filter(|other| other.candidate.target.group == target.group)
                .filter_map(|other| other.needs.get(metric))
                .fold(0, |sum: i64, need| sum.saturating_add(*need));
            refusal(target, *metric, input.usage, need.saturating_add(shared)).is_none()
        });
        if !fits {
            continue;
        }
        set.push(entry);
        if search(input, ranking, index + 1, count, set) {
            return true;
        }
        set.pop();
    }
    false
}

struct Ranked<'e, 'a> {
    list: Vec<&'e Entry<'a>>,
    /// State of `weighted`.
    weights: Option<BTreeMap<String, i64>>,
    /// Totals of `adaptive`.
    #[cfg(test)]
    totals: BTreeMap<String, i64>,
}

/// Orders the eligible entries. The sorts are stable, so base order breaks ties.
fn rank<'e, 'a>(input: &Input<'_>, entries: &'e [Entry<'a>], mut list: Vec<&'e Entry<'a>>) -> Result<Ranked<'e, 'a>> {
    let request = &input.request;
    let mut state = None;
    #[cfg(test)]
    let mut all_totals = BTreeMap::new();
    let cursor = input.cursor.filter(|value| !value.is_empty());
    let bytes_limit = |entry: &Entry<'_>| {
        let target = entry.candidate.target;
        target
            .limits
            .iter()
            .find(|limit| limit.metric == Metric::Bytes)
            .map(|limit| (used(target, limit, input.usage), limit.max))
    };
    let cost = |entry: &Entry<'_>| {
        let estimate = estimate(&entry.candidate.target.costs, request.mode, request.stored_size, request.part_size);
        (estimate.is_none(), estimate)
    };
    match &input.policy.strategy {
        Strategy::Priority => {}
        Strategy::RoundRobin => {
            let ring: Vec<_> = entries.iter().filter(|entry| entry.candidate.target.is_enabled()).collect();
            let start = cursor.and_then(|last| ring.iter().position(|entry| entry.id() == last)).map_or(0, |at| at + 1);
            let (before, after) = ring.split_at(start);
            list = after.iter().chain(before).copied().filter(|entry| entry.excluded.is_none()).collect();
        }
        Strategy::Weighted => {
            let stored: BTreeMap<String, String> =
                cursor.and_then(|text| serde_json::from_str(text).ok()).unwrap_or_default();
            let weights: BTreeMap<String, i64> = entries
                .iter()
                .filter(|entry| entry.candidate.target.is_enabled())
                .map(|entry| {
                    let old = stored.get(entry.id()).and_then(|text| text.parse().ok());
                    let gain = match entry.excluded {
                        None => i64::from(entry.candidate.target.weight),
                        Some(_) => 0,
                    };
                    (entry.id().to_owned(), old.unwrap_or(0) + gain)
                })
                .collect();
            list.sort_by_key(|entry| Reverse(weights[entry.id()]));
            state = Some(weights);
        }
        Strategy::Spread => list.sort_by_key(|entry| {
            let share = bytes_limit(entry).map(|(used, max)| match max {
                0 => 1_000_000,
                _ => (i128::from(used) + i128::from(entry.charge())) * 1_000_000 / i128::from(max),
            });
            (share.is_none(), share)
        }),
        Strategy::MostRemaining => list.sort_by_key(|entry| {
            let left = entry.available.map(|free| Reverse(free - entry.charge()));
            (left.is_none(), left)
        }),
        Strategy::LeastActive => list.sort_by_key(|entry| entry.candidate.leased),
        Strategy::Latency => {
            let score = |entry: &Entry<'_>| {
                let sample = entry.candidate.sample.filter(Sample::is_warm)?;
                Some(i128::from(sample.p50_ms) * (1_000_000 + 4 * i128::from(sample.fail_ppm)) / 1_000_000)
            };
            let best = list.iter().filter_map(|entry| score(entry)).min();
            list.sort_by_key(|entry| score(entry).or(best));
        }
        Strategy::Cost => list.sort_by_key(|entry| cost(entry)),
        Strategy::FreeFirst => {
            list.sort_by_key(|entry| (entry.available.is_none(), cost(entry)));
        }
        Strategy::Rendezvous => list.sort_by_cached_key(|entry| {
            let target = entry.candidate.target;
            Reverse(affinity(request.namespace, request.key, &target.id, target.weight))
        }),
        Strategy::Adaptive => {
            let totals = adaptive_totals(&list, bytes_limit);
            let best = totals.values().max().copied().unwrap_or(0);
            let keep = cursor.filter(|id| totals.get(*id).is_some_and(|total| *total >= best - 300));
            list.sort_by_key(|entry| (Some(entry.id()) != keep, Reverse(totals[entry.id()])));
            #[cfg(test)]
            {
                all_totals = totals;
            }
        }
        Strategy::Custom(order) => {
            let eligible: Vec<&str> = list.iter().map(|entry| entry.id()).collect();
            let wanted = order(&OrderRequest {
                namespace: request.namespace,
                key: request.key,
                size: request.stored_size as u64,
                eligible: &eligible,
            });
            let mut ranked = Vec::with_capacity(list.len());
            for id in &wanted {
                let at = list.iter().position(|entry| entry.id() == id);
                ranked.push(list.remove(at.ok_or_else(|| Error::config("strategy"))?));
            }
            ranked.append(&mut list);
            list = ranked;
        }
    }
    Ok(Ranked {
        list,
        weights: state,
        #[cfg(test)]
        totals: all_totals,
    })
}

fn adaptive_totals(
    list: &[&Entry<'_>],
    bytes_limit: impl Fn(&Entry<'_>) -> Option<(i64, i64)>,
) -> BTreeMap<String, i64> {
    let warm = |entry: &Entry<'_>| entry.candidate.sample.filter(Sample::is_warm);
    let fastest = list.iter().filter_map(|entry| Some(warm(entry)?.p50_ms)).min().unwrap_or(1).max(1);
    let count = list.len() as i64;
    list.iter()
        .enumerate()
        .map(|(index, entry)| {
            let capacity = match (entry.available, bytes_limit(entry)) {
                (Some(_), Some((_, 0))) => 0,
                (Some(free), Some((_, max))) => (i128::from(free - entry.charge()) * 1000 / i128::from(max)) as i64,
                _ => 500,
            };
            let (latency, health) = match warm(entry) {
                Some(sample) => (1000 * fastest / sample.p50_ms.max(1), (1_000_000 - sample.fail_ppm) / 1000),
                None => (500, 900),
            };
            let preference = 1000 * (count - index as i64) / count;
            let total = 3 * capacity + 3 * latency + 3 * health + preference;
            (entry.id().to_owned(), total)
        })
        .collect()
}
