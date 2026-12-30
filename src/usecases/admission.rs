//! Choosing a target and reserving capacity (SPEC section 7.2).

use super::generations::sort_copies;
use crate::catalog::{Fail, Features, Ledger, Reads, Replica, Route, Transfer, Tx, UsageRow, records, transact};
use crate::domain::config::{Policy, Strategy, Target};
use crate::domain::json::{canonical_map, sha256_hex};
use crate::domain::limits::{Charge, Charges, Limit, MOST_BYTES, MOST_COUNTED, Metric, Mode, Window, charges_text};
use crate::domain::names::{is_key, published_key, random_id, staging_key};
use crate::domain::planner::{
    self, Candidate, Decision, Input, Plan, Usage, counted_bytes, missing_capabilities, used,
};
use crate::domain::state::{Kind, State, idem_key, request_text};
use crate::engine::{Call, Engine, Facts, Live, SHARED};
use crate::error::{Code, Error, Result};
use crate::health::Traffic;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

pub(crate) const DEFAULT_TYPE: &str = "application/octet-stream";

/// A normalised write, before a target is known.
pub(crate) struct Draft {
    pub kind: Kind,
    pub mode: Mode,
    pub key: String,
    pub size: i64,
    /// What a transformed object takes at most, when that is not `size`.
    pub stored_size: i64,
    pub part_size: Option<i64>,
    pub content_type: String,
    pub metadata: BTreeMap<String, String>,
    pub tags: BTreeMap<String, String>,
    pub sha256: Option<String>,
    pub if_absent: bool,
    pub if_revision: Option<i64>,
    pub providers: Option<Vec<String>>,
    pub labels: BTreeMap<String, String>,
    pub caller_scope: Option<String>,
    pub token: Option<Token>,
}

pub(crate) struct Token {
    pub key: String,
    pub fingerprint: String,
}

/// Input of a [`Draft`] as the application gave it.
#[derive(Default)]
pub(crate) struct Wish {
    pub key: String,
    pub size: u64,
    pub content_type: Option<String>,
    pub metadata: BTreeMap<String, String>,
    pub tags: BTreeMap<String, String>,
    pub sha256: Option<String>,
    pub if_absent: bool,
    pub if_revision: Option<i64>,
    pub providers: Option<Vec<String>>,
    pub labels: BTreeMap<String, String>,
    pub caller_scope: Option<String>,
    pub token: Option<String>,
    pub part_size: Option<i64>,
}

pub(crate) fn check_key(key: &str) -> Result<()> {
    if is_key(key) { Ok(()) } else { Err(Error::argument("key")) }
}

/// A header value: no control characters, no text outside ASCII.
pub(crate) fn check_header(value: &str, name: &str) -> Result<()> {
    if !value.is_empty() && value.len() <= 1024 && value.bytes().all(|b| (0x20..0x7f).contains(&b)) {
        Ok(())
    } else {
        Err(Error::argument(name))
    }
}

/// Checked before any SQL: a counter that leaves 64 bits would stop a whole billing group.
pub(crate) fn checked_size(size: u64) -> Result<i64> {
    if size > MOST_BYTES { Err(Error::argument("size")) } else { Ok(size as i64) }
}

fn check_map(map: &BTreeMap<String, String>, name: &str) -> Result<()> {
    let bytes: usize = map.iter().map(|(k, v)| k.len() + v.len()).sum();
    let plain = |text: &str| !text.contains('\0');
    if bytes <= 1024 * 1024 && map.iter().all(|(k, v)| !k.is_empty() && plain(k) && plain(v)) {
        Ok(())
    } else {
        Err(Error::argument(name))
    }
}

impl Draft {
    pub(crate) fn new(kind: Kind, mode: Mode, wish: Wish) -> Result<Draft> {
        check_key(&wish.key)?;
        let size = checked_size(wish.size)?;
        let content_type = wish.content_type.unwrap_or_else(|| DEFAULT_TYPE.to_owned());
        check_header(&content_type, "contentType")?;
        check_map(&wish.metadata, "metadata")?;
        check_map(&wish.tags, "tags")?;
        let sha256 = wish.sha256.map(|hash| hash.to_ascii_lowercase());
        if let Some(hash) = &sha256
            && crate::domain::json::unhex32(hash).is_none()
        {
            return Err(Error::argument("sha256"));
        }
        if wish.if_revision.is_some_and(|revision| revision < 0) {
            return Err(Error::argument("ifRevision"));
        }
        let token = match wish.token {
            None => None,
            Some(token) if token.is_empty() || token.len() > 1024 => {
                return Err(Error::argument("idempotencyToken"));
            }
            Some(token) => Some(Token {
                key: idem_key(kind, &token),
                fingerprint: sha256_hex(request_text(
                    kind,
                    &wish.key,
                    size,
                    &content_type,
                    &wish.metadata,
                    &wish.tags,
                    sha256.as_deref(),
                )),
            }),
        };
        Ok(Draft {
            kind,
            mode,
            key: wish.key,
            size,
            stored_size: size,
            part_size: wish.part_size,
            content_type,
            metadata: wish.metadata,
            tags: wish.tags,
            sha256,
            if_absent: wish.if_absent,
            if_revision: wish.if_revision,
            providers: wish.providers,
            labels: wish.labels,
            caller_scope: wish.caller_scope.map(sha256_hex),
            token,
        })
    }

    /// Takes over what may have changed since an earlier attempt: the source of a copy.
    fn describe(&self, row: &mut Transfer) {
        row.size = self.size;
        row.stored_size = self.stored_size;
        row.sha256.clone_from(&self.sha256);
        row.content_type.clone_from(&self.content_type);
        row.metadata = canonical_map(&self.metadata);
        row.tags = canonical_map(&self.tags);
        row.transform = None;
    }

    /// The row of a new operation. The target is filled in by the admission.
    pub(crate) fn row(&self, namespace: &str, now: i64) -> Transfer {
        Transfer {
            id: random_id(),
            namespace: namespace.to_owned(),
            key: self.key.clone(),
            kind: self.kind,
            state: State::Reserved,
            generation: String::new(),
            base_revision: 0,
            provider_id: String::new(),
            target_fp: String::new(),
            physical_key: String::new(),
            staging_key: None,
            provider_version: None,
            remote_upload_id: None,
            part_size: self.part_size,
            size: self.size,
            stored_size: self.stored_size,
            sha256: self.sha256.clone(),
            etag: None,
            content_type: self.content_type.clone(),
            metadata: canonical_map(&self.metadata),
            tags: canonical_map(&self.tags),
            transform: None,
            caller_scope: self.caller_scope.clone(),
            idem_key: self.token.as_ref().map(|token| token.key.clone()),
            idem_fp: self.token.as_ref().map(|token| token.fingerprint.clone()),
            charges: Vec::new(),
            attempt: 0,
            lease_owner: None,
            lease_until: 0,
            fence: 0,
            expires_at: None,
            next_at: 0,
            final_after: None,
            last_error: None,
            result: None,
            policy_revision: String::new(),
            created_at: now,
            updated_at: now,
        }
    }
}

/// An operation with its targets and a reservation on each.
pub(crate) struct Admitted {
    pub transfer: Transfer,
    /// In the order of the plan. The transfer is about the first; the others have rows in the
    /// replicas.
    pub targets: Vec<Arc<Target>>,
}

/// Which targets a repeated attempt may use.
#[derive(Default)]
pub(crate) struct Among<'a> {
    pub only: Option<&'a str>,
    pub without: BTreeSet<String>,
    /// One target, whatever the policy says.
    pub single: bool,
    /// The operation goes on only while the route has this revision.
    pub base: Option<i64>,
}

/// A decision made under the locks of an admission.
struct Choice {
    plan: Plan,
    targets: Vec<Arc<Target>>,
    base_revision: i64,
    /// Providers and the metrics whose warning line was crossed.
    warnings: Vec<(String, Metric)>,
}

/// Billing groups of the enabled targets.
pub(crate) fn groups(live: &Live) -> BTreeSet<String> {
    let enabled = live.snap.targets.iter().filter(|t| t.is_enabled());
    enabled.map(|target| target.group.clone()).collect()
}

/// Stored window ids that the limits add up.
pub(crate) fn window_ids<'a>(limits: impl Iterator<Item = &'a Limit>, now: i64) -> BTreeSet<String> {
    let mut ids: BTreeSet<String> = limits.flat_map(|limit| limit.window.sum_ids(now)).collect();
    ids.insert(String::new());
    ids
}

/// The sum of rows, which stops at the largest number instead of passing it.
pub(crate) fn total<'a>(rows: impl Iterator<Item = &'a UsageRow>) -> i64 {
    rows.fold(0, |sum, row| sum.saturating_add(row.total()))
}

/// Adds the stored rows up to one amount per limit, and one for the bytes of every group.
pub(crate) fn sum_usage(live: &Live, rows: &[UsageRow], now: i64) -> Usage {
    let mut usage = Usage::new();
    for target in live.snap.targets.iter().filter(|t| t.is_enabled()) {
        let limited = target.limits.iter().map(|limit| (limit.metric, limit.window));
        for (metric, window) in limited.chain([(Metric::Bytes, Window::None)]) {
            usage.entry((target.group.clone(), metric, window)).or_insert_with(|| {
                let ids = window.sum_ids(now);
                let counts =
                    |row: &&UsageRow| row.scope == target.group && row.metric == metric && ids.contains(&row.window);
                total(rows.iter().filter(counts))
            });
        }
    }
    usage
}

pub(crate) fn breaker_row(fp: &str) -> String {
    format!("breaker:{fp}:write")
}

/// What is known once the locks of an admission are held.
pub(crate) struct Entered {
    /// State of the strategy.
    cursor: Option<String>,
    features: Features,
}

/// The row of a copy while its bytes are being sent.
pub(crate) fn writing(row: &Transfer, target: &Target, charges: &[Charge], now: i64) -> Replica {
    Replica {
        namespace: row.namespace.clone(),
        generation: row.generation.clone(),
        target_fp: target.fp.clone(),
        provider_id: target.id.clone(),
        logical_key: row.key.clone(),
        physical_key: published_key(&target.managed_prefix, &row.generation),
        provider_version: None,
        ownership: "managed".to_owned(),
        state: records::WRITING.to_owned(),
        stored_size: row.stored_size,
        etag: None,
        transfer_id: Some(row.id.clone()),
        charges: charges_text(charges),
        verified_at: None,
        last_error: None,
        created_at: now,
        updated_at: now,
    }
}

/// What an admission reads before it plans.
pub(crate) struct Observed {
    pub usage: Usage,
    pub leased: BTreeMap<String, i64>,
    /// Suspensions by row name.
    pub suspended: BTreeMap<String, String>,
    pub cursor: Option<String>,
}

impl Engine {
    pub(crate) async fn observe(
        &self,
        tx: &mut Tx,
        live: &Live,
        cursor: Option<String>,
        now: i64,
    ) -> std::result::Result<Observed, Fail> {
        let limits = live.snap.targets.iter().flat_map(|target| &target.limits);
        let rows = tx.usage(&groups(live), &window_ids(limits, now)).await?;
        let names: Vec<_> = live
            .snap
            .targets
            .iter()
            .filter(|target| target.is_enabled())
            .map(|target| breaker_row(&target.fp))
            .collect();
        Ok(Observed {
            usage: sum_usage(live, &rows, now),
            leased: match live.snap.policy.strategy {
                Strategy::LeastActive => tx.leased(now).await?,
                _ => BTreeMap::new(),
            },
            suspended: if names.is_empty() { BTreeMap::new() } else { tx.cursors(SHARED, &names).await? },
            cursor,
        })
    }

    /// Runs the planner on what was read.
    pub(crate) fn plan(
        &self,
        live: &Live,
        draft: &Draft,
        among: &Among<'_>,
        observed: &Observed,
        current: Option<&[String]>,
        now: i64,
    ) -> Result<Plan> {
        let policy: &Policy = &live.snap.policy;
        // A ticket, a session and a repair have one target; further copies follow later.
        let single = policy.copies > 1 && (among.single || matches!(draft.mode, Mode::Direct | Mode::Multipart));
        let one = single.then(|| Policy { copies: 1, min_writes: 1, allow_deferred: false, ..policy.clone() });
        let candidates = live
            .snap
            .targets
            .iter()
            .map(|target| Candidate {
                target,
                leased: observed.leased.get(&target.fp).copied().unwrap_or(0),
                breaker_open: self.health.is_open(&target.fp, Traffic::Write, now),
                throttled_until: self.health.throttled_until(&target.fp),
                suspended_until: observed
                    .suspended
                    .get(&breaker_row(&target.fp))
                    .and_then(|until| until.parse().ok())
                    .unwrap_or(0),
                sample: self.health.sample(&target.fp, now),
            })
            .collect();
        let allowed: Option<Vec<String>> = if among.only.is_some() || !among.without.is_empty() {
            let ids = live.snap.targets.iter().map(|target| &target.id);
            Some(
                ids.filter(|id| among.only.is_none_or(|only| only == *id))
                    .filter(|id| !among.without.contains(*id))
                    .filter(|id| draft.providers.as_ref().is_none_or(|list| list.contains(id)))
                    .cloned()
                    .collect(),
            )
        } else {
            draft.providers.clone()
        };
        let mut plan = planner::plan(&Input {
            now,
            policy: one.as_ref().unwrap_or(policy),
            request: planner::Request {
                namespace: &live.snap.namespace,
                key: &draft.key,
                kind: draft.kind,
                mode: draft.mode,
                size: draft.size,
                stored_size: draft.stored_size,
                part_size: draft.part_size,
                content_type: &draft.content_type,
                tags: &draft.tags,
                providers: allowed.as_deref(),
                labels: &draft.labels,
            },
            candidates,
            usage: &observed.usage,
            cursor: observed.cursor.as_deref(),
            current,
        })?;
        if single && !among.single {
            plan.decision.required_copies = policy.copies;
            plan.decision.deferred = (!plan.decision.selected.is_empty()).then_some(policy.copies - 1);
        }
        Ok(plan)
    }

    /// Refuses a write that goes to one target where the policy wants several at once.
    pub(crate) fn check_single(&self, live: &Live, alternative: &str) -> Result<()> {
        let policy = &live.snap.policy;
        if policy.copies > 1 && !(policy.allow_deferred && policy.min_writes == 1) {
            let hint =
                format!("one copy with copies > 1: allow deferred copies with min_writes 1, or use {alternative}");
            return Err(Error::detail(Code::Unsupported, hint));
        }
        if self.seals() {
            return Err(Error::detail(Code::Unsupported, format!("it would not be encrypted: use {alternative}")));
        }
        Ok(())
    }

    /// The providers that have a readable copy of the live object, the primary first.
    pub(crate) async fn holders(
        &self,
        on: &mut impl Reads,
        live: &Live,
        features: &Features,
        route: &Route,
    ) -> std::result::Result<Vec<String>, Fail> {
        if route.copies == 1 || !features.has("replicas") {
            return Ok(vec![route.provider_id.clone()]);
        }
        let mut copies = records::copies(on, &route.namespace, &route.generation).await?;
        copies.retain(|copy| copy.is_healthy() && live.snap.recorded(&copy.provider_id, &copy.target_fp).is_some());
        sort_copies(live, &route.target_fp, &mut copies);
        let mut holders = vec![route.provider_id.clone()];
        holders.extend(copies.into_iter().map(|copy| copy.provider_id).filter(|id| *id != route.provider_id));
        Ok(holders)
    }

    /// Takes the first locks of every admission: the strategy, then the billing groups.
    async fn lock_admission(&self, tx: &mut Tx, live: &Live, now: i64) -> std::result::Result<Entered, Fail> {
        let namespace = &live.snap.namespace;
        let policy = &live.snap.policy;
        let cursor = match policy.strategy.cursor_name(&policy.pool) {
            Some(name) => Some(tx.lock_cursor(namespace, &name, now).await?),
            None => None,
        };
        tx.lock_gates(&groups(live), now).await?;
        let features = self.check_writable(tx, namespace).await?;
        Ok(Entered { cursor, features })
    }

    /// Locks the route, checks the preconditions and picks a target.
    async fn choose(
        &self,
        tx: &mut Tx,
        live: &Arc<Live>,
        draft: &Draft,
        among: &Among<'_>,
        entered: Entered,
        now: i64,
    ) -> std::result::Result<Choice, Fail> {
        let route = tx.route(&live.snap.namespace, &draft.key).await?;
        let revision = route.as_ref().map_or(0, |route| route.revision);
        let route = route.filter(|route| route.live);
        let changed = draft.if_revision.is_some_and(|wanted| wanted != revision)
            || among.base.is_some_and(|base| base != revision);
        if changed || (draft.if_absent && route.is_some()) {
            return Err(Error::new(Code::Conflict).into());
        }
        let current = match &route {
            Some(route) => Some(self.holders(tx, live, &entered.features, route).await?),
            None => None,
        };
        let observed = self.observe(tx, live, entered.cursor, now).await?;
        let plan = self.plan(live, draft, among, &observed, current.as_deref(), now)?;
        let targets: Vec<_> = plan.decision.selected.iter().filter_map(|id| live.snap.target(id)).cloned().collect();
        if targets.is_empty() {
            return Err(no_provider(live, draft.mode, &plan.decision).into());
        }
        let mut warnings = Vec::new();
        for target in &targets {
            let needs = draft.mode.needs(&target.operations, draft.stored_size, draft.part_size);
            let crossed = target.limits.iter().filter(|limit| {
                let Some(percent) = limit.warn_percent else {
                    return false;
                };
                let line = i128::from(limit.max) * i128::from(percent) / 100;
                let before = i128::from(used(target, limit, &observed.usage));
                let need = i128::from(needs.get(&limit.metric).copied().unwrap_or(0));
                before < line && before + need >= line
            });
            warnings.extend(crossed.map(|limit| (target.id.clone(), limit.metric)));
        }
        Ok(Choice { targets, plan, base_revision: revision, warnings })
    }

    /// Gives the row its identity on the chosen targets, and reserves on each.
    async fn occupy(
        &self,
        tx: &mut Tx,
        call: &Call,
        row: &mut Transfer,
        draft: &Draft,
        choice: &Choice,
        now: i64,
    ) -> std::result::Result<(), Fail> {
        let target = &choice.targets[0];
        draft.describe(row);
        row.state = State::Reserved;
        row.generation = random_id();
        row.base_revision = choice.base_revision;
        row.provider_id.clone_from(&target.id);
        row.target_fp.clone_from(&target.fp);
        row.physical_key = published_key(&target.managed_prefix, &row.generation);
        if row.kind == Kind::Direct {
            row.staging_key = Some(staging_key(&target.managed_prefix, &row.id));
        }
        row.provider_version = None;
        row.etag = None;
        row.remote_upload_id = None;
        row.attempt += 1;
        row.lease_owner = Some(call.owner.clone());
        row.lease_until = call.lease_until();
        row.next_at = row.lease_until;
        row.last_error = None;
        row.policy_revision.clone_from(&call.snap().policy.revision);
        row.updated_at = now;
        let reserve = |target: &Target| {
            let mut charges = Charges::default();
            let needs = draft.mode.needs(&target.operations, draft.stored_size, draft.part_size);
            charges.add(&target.group, &target.limits, &needs, now);
            charges.into_vec()
        };
        row.charges = reserve(target);
        let mut ledger = Ledger::default();
        ledger.reserve(&row.charges);
        if choice.targets.len() > 1 {
            // These rows make an interrupted copy recoverable.
            tx.insert_row(&writing(row, target, &[], now)).await?;
            for other in &choice.targets[1..] {
                let charges = reserve(other);
                ledger.reserve(&charges);
                tx.insert_row(&writing(row, other, &charges, now)).await?;
            }
        }
        tx.apply(ledger, now).await?;
        let policy = &call.snap().policy;
        if let (Some(value), Some(name)) = (&choice.plan.cursor, policy.strategy.cursor_name(&policy.pool)) {
            tx.put_cursor(call.namespace(), &name, value, now).await?;
        }
        Ok(())
    }

    fn warn(&self, row: &Transfer, warnings: &[(String, Metric)]) {
        for (provider, metric) in warnings {
            let outcome = Some(metric.as_str());
            self.emit("quota.warning", Facts { provider: Some(provider), outcome, ..Facts::of(row) });
        }
    }

    /// Starts an operation. `None` when another call took the same token meanwhile.
    pub(crate) async fn admit(&self, call: &Call, draft: &Draft) -> Result<Option<Admitted>> {
        let live = &call.live;
        let now = self.now();
        let mut row = draft.row(call.namespace(), now);
        let mut placed = None;
        let admitted = transact!(&self.db, tx => {
            let entered = self.lock_admission(&mut tx, live, now).await?;
            let among = Among::default();
            let choice = self.choose(&mut tx, live, draft, &among, entered, now).await?;
            row.attempt = 0;
            self.occupy(&mut tx, call, &mut row, draft, &choice, now).await?;
            placed = Some(choice.targets.clone());
            if tx.insert_transfer(&row).await? {
                Ok(Some(choice))
            } else {
                Err(Error::new(Code::InProgress).into())
            }
        });
        let choice = match admitted {
            Ok(choice) => choice,
            Err(failed) if failed.unknown => {
                // The row decides whether the reservation is there.
                match self.db.read_transfer(call.namespace(), &row.id).await? {
                    Some(_) => {
                        // `row` is as the last attempt of the transaction wrote it.
                        let targets = placed.ok_or(failed.error)?;
                        return Ok(Some(Admitted { transfer: row, targets }));
                    }
                    None => return Err(failed.error),
                }
            }
            Err(failed) if failed.error.code() == Code::InProgress => return Ok(None),
            Err(failed) => return Err(failed.error),
        };
        Ok(choice.map(|choice| {
            self.warn(&row, &choice.warnings);
            Admitted { targets: choice.targets, transfer: row }
        }))
    }

    /// Takes a `retryable` row through admission again. `None` when someone else has it.
    pub(crate) async fn admit_again(&self, call: &Call, draft: &Draft, row: &Transfer) -> Result<Option<Admitted>> {
        let live = &call.live;
        let now = self.now();
        let (choice, row) = transact!(&self.db, tx => {
            let entered = self.lock_admission(&mut tx, live, now).await?;
            let among = Among::default();
            let choice = self.choose(&mut tx, live, draft, &among, entered, now).await?;
            let mut next = row.clone();
            self.occupy(&mut tx, call, &mut next, draft, &choice, now).await?;
            if tx.save_transfer(&next, State::Retryable, row.fence).await? {
                Ok((Some(choice), next))
            } else {
                Err(Error::new(Code::InProgress).into())
            }
        })
        .or_else(|failed| match failed.error.code() {
            Code::InProgress => Ok((None, row.clone())),
            _ => Err(failed.error.with_operation(&row.id)),
        })?;
        Ok(choice.map(|choice| {
            self.warn(&row, &choice.warnings);
            Admitted { targets: choice.targets, transfer: row }
        }))
    }

    /// Gives up the identity of a running attempt and admits the operation again, in one
    /// transaction. Fails with `NO_ELIGIBLE_PROVIDER` and changes nothing when no target is left.
    pub(crate) async fn move_on(
        &self,
        call: &Call,
        draft: &Draft,
        row: &Transfer,
        left: &super::publish::Leaving<'_>,
        among: &Among<'_>,
    ) -> Result<Admitted> {
        let live = &call.live;
        let now = self.now();
        let (choice, next) = transact!(&self.db, tx => {
            let entered = self.lock_admission(&mut tx, live, now).await?;
            let mut next = row.clone();
            self.leave(&mut tx, live, &mut next, left, now).await?;
            let choice = self.choose(&mut tx, live, draft, among, entered, now).await?;
            next.state = State::Retryable;
            let mine = tx.save_transfer(&next, row.state, row.fence).await?;
            self.occupy(&mut tx, call, &mut next, draft, &choice, now).await?;
            if mine && tx.save_transfer(&next, State::Retryable, row.fence).await? {
                Ok((choice, next))
            } else {
                Err(Error::new(Code::InProgress).into())
            }
        })?;
        self.warn(&next, &choice.warnings);
        Ok(Admitted { targets: choice.targets, transfer: next })
    }
}

/// `NO_ELIGIBLE_PROVIDER` with the reasons, and the missing capability when that is why.
pub(crate) fn no_provider(live: &Live, mode: Mode, decision: &Decision) -> Error {
    let reasons =
        decision.candidates.iter().map(|candidate| (candidate.id.clone(), candidate.reason.to_owned())).collect();
    let missing: BTreeSet<&str> = decision
        .candidates
        .iter()
        .filter(|candidate| candidate.reason == "UNSUPPORTED_CAPABILITY")
        .filter_map(|candidate| live.snap.target(&candidate.id))
        .flat_map(|target| missing_capabilities(target, mode))
        .collect();
    let error = if missing.is_empty() {
        Error::new(Code::NoEligibleProvider)
    } else {
        let names = missing.into_iter().collect::<Vec<_>>().join(", ");
        let hint = match mode {
            Mode::Direct => "; use a streamed put",
            _ => "",
        };
        Error::detail(Code::NoEligibleProvider, format!("missing capability {names}{hint}"))
    };
    error.with_reasons(reasons)
}

/// Whether bytes and objects of the group are within the limits of this target.
pub(crate) fn over_occupancy(target: &Target, usage: &Usage) -> bool {
    let is_over = target
        .limits
        .iter()
        .filter(|limit| matches!(limit.metric, Metric::Bytes | Metric::Objects))
        .any(|limit| used(target, limit, usage) > limit.max);
    is_over || counted_bytes(target, usage) > MOST_COUNTED
}

/// Usage rows of the occupancy of one group.
pub(crate) async fn occupancy_usage(tx: &mut Tx, live: &Live, group: &str, now: i64) -> sqlx::Result<Usage> {
    let rows = tx.usage(&[group.to_owned()].into(), &[Window::None.stored_id(now)].into()).await?;
    Ok(sum_usage(live, &rows, now))
}
