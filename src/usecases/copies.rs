//! Further copies of a stored generation: made, moved, set aside and given up (EXTENSIONS
//! section 3).
//!
//! A copy keeps the generation, so on a target its physical key is always the same one. A target
//! on which that key exists, is being written or waits for its deletion is never chosen.

use super::admission::{Admitted, Among, Draft, Wish, check_key, groups, no_provider, writing};
use super::generations::{Generation, generation_of};
use super::imports::ends_everything;
use super::jobs::{Bounds, Handler, JobInfo, NewJob, Step, Turn};
use super::journal::Entry;
use super::publish::{Leaving, Residue, Spent, TERMINAL_KEEP_MS};
use super::put::Way;
use crate::body::Body;
use crate::catalog::{
    Fail, Features, Ledger, Position, Reads, Replica, Route, Transfer, Tx, Version, args, key, records, transact,
};
use crate::domain::config::Target;
use crate::domain::failure::Class;
use crate::domain::jobs::JobKey;
use crate::domain::limits::{Charges, Mode, occupancy};
use crate::domain::names::published_key;
use crate::domain::state::{Kind, State, text};
use crate::engine::{Access, Call, Engine, Facts};
use crate::error::{Code, Error, NativeError, Result};
use futures_util::StreamExt;
use futures_util::future::BoxFuture;
use serde::Serialize;
use serde_json::json;
use std::collections::BTreeSet;
use std::sync::Arc;

/// How long a repair waits for a copy that somebody else is writing.
const WAIT_FOR_OTHERS_MS: i64 = 30_000;

/// What another copy is for.
#[derive(Clone, Copy)]
pub(crate) enum Purpose<'a> {
    /// One more, up to so many. Those that are being written count.
    More(usize),
    /// To take the place of the copy on this target, whose bytes are deleted after the time.
    Instead { of: &'a str, link_grace_ms: i64 },
}

/// A copy with its reservation.
struct Reserved {
    draft: Draft,
    transfer: Transfer,
    target: Arc<Target>,
    found: Generation,
    /// It is a missing copy, written again at its own key.
    revives: bool,
}

impl Engine {
    /// Copies a generation to one more target, which the planner chooses. `None` when there is
    /// nothing to do any more.
    pub(crate) async fn make_copy(
        self: &Arc<Self>,
        call: &Call,
        key: &str,
        generation: &str,
        purpose: Purpose<'_>,
        providers: Option<&[String]>,
    ) -> Result<Option<Generation>> {
        // Every copy has a lease and a time of its own.
        let call = &self.renewed(call);
        let now = self.now();
        let reserved = transact!(&self.db, tx => {
            self.reserve_copy(&mut tx, call, key, generation, purpose, providers, now).await
        })?;
        let Some(Reserved { draft, transfer, target, found, revives }) = reserved else {
            return Ok(None);
        };
        self.checkpoint("copy-reserved").await;
        let sources = self.copies_at(call, &found.copies);
        let (engine, reader, holder) = (self.clone(), call.clone(), found.holder.clone());
        let body = Body::factory(holder.stored_size as u64, move || {
            let (engine, reader, holder, sources) = (engine.clone(), reader.clone(), holder.clone(), sources.clone());
            async move {
                let stored = engine.open_stored(&reader, &holder, sources).await?;
                Ok::<_, NativeError>(stored.map(|chunk| chunk.map_err(NativeError::from)))
            }
        });
        let admitted = Admitted { transfer, targets: vec![target.clone()] };
        let sent = match Box::pin(self.send(call, &draft, Way::Raw(&body), admitted)).await {
            Ok((row, evidence)) => {
                self.checkpoint("copy-sent").await;
                let placed = evidence.copies.into_iter().next();
                placed.and_then(|placed| Some((row, placed.outcome.ok()?, placed.sent)))
            }
            Err(error) => {
                let error = error.into_source();
                if error.cause() == Some(Class::Missing) && !self.is_there(call, key, generation).await? {
                    // Replaced or deleted meanwhile, and its bytes with it.
                    return Ok(None);
                }
                return Err(error);
            }
        };
        let Some((row, stored, sent)) = sent else {
            return Ok(None);
        };
        let now = self.now();
        let (after, cleanups) = transact!(&self.db, tx => {
            tx.lock_gates(&groups(&call.live), now).await?;
            let route = tx.route(call.namespace(), key).await?;
            let features = self.check_writable(&mut tx, call.namespace()).await?;
            let found =
                generation_of(&mut tx, &call.live, &features, route, key, Some(generation), now).await?;
            let replaces = |copy: &Replica| matches!(purpose, Purpose::Instead { of, .. } if copy.target_fp == of);
            let moves = matches!(purpose, Purpose::Instead { .. });
            let is_there = |found: &Generation| {
                let own = |copy: &Replica| copy.target_fp == target.fp;
                (!moves || found.copies.iter().any(replaces)) && (!revives || found.copies.iter().any(own))
            };
            let Some(found) = found.filter(is_there) else {
                let mut next = row.clone();
                let left = Leaving::new(Spent::Known(&sent), Residue::Present);
                let cleanups = self.leave(&mut tx, &call.live, &mut next, &left, now).await?;
                finish(&mut next, State::Aborted, now);
                next.last_error = Some(Code::Conflict.as_str().to_owned());
                self.save_copy_row(&mut tx, &next, &row).await?;
                return Ok((None, cleanups));
            };
            let copy = Replica {
                state: records::HEALTHY.to_owned(),
                transfer_id: None,
                etag: stored.etag.clone(),
                provider_version: stored.version.clone(),
                ..writing(&row, &target, &occupancy(&target.group, row.stored_size), now)
            };
            let mut ledger = Ledger::default();
            ledger.unreserve(&row.charges);
            ledger.commit(&sent.charges(&target, now));
            ledger.commit(&copy.held()?);
            let (old, mut copies): (Vec<_>, Vec<_>) = found.copies.iter().cloned().partition(replaces);
            for own in copies.extract_if(.., |other| other.target_fp == copy.target_fp) {
                // A copy that was missing kept its space.
                if own.state != records::WRITING {
                    ledger.release(&own.held()?);
                }
            }
            copies.push(copy);
            if let Purpose::Instead { link_grace_ms, .. } = purpose {
                // Not under the rules of retention: the generation stays, only its place changes.
                for old in &old {
                    if features.has("replicas") {
                        tx.remove_row(old).await?;
                    }
                    self.drop_copy(&mut tx, &found.holder, old, now.saturating_add(link_grace_ms), &mut ledger, now).await?;
                }
            }
            save_copies(&mut tx, &features, &copies).await?;
            let after = self.repoint(&mut tx, &call.live, found, copies, now).await?;
            // Both steps in one transaction: the evidence is of no use without the rows above.
            let mut next = row.clone();
            next.state = State::Verifying;
            next.etag.clone_from(&stored.etag);
            next.provider_version.clone_from(&stored.version);
            self.save_copy_row(&mut tx, &next, &row).await?;
            let verified = next.clone();
            finish(&mut next, State::Committed, now);
            next.charges.clear();
            self.save_copy_row(&mut tx, &next, &verified).await?;
            tx.apply(ledger, now).await?;
            let entry = Entry { operation: Some(&row.id), ..copy_entry("copy.repaired", &after, &target.id) };
            self.journal(&mut tx, call, &features, entry, now).await?;
            Ok((Some(after), Vec::new()))
        })?;
        self.clean_now(call, &cleanups).await;
        if after.is_some() {
            self.emit("copy.repaired", Facts { bytes: Some(row.stored_size), ..Facts::of(&row) });
        }
        Ok(after)
    }

    async fn save_copy_row(&self, tx: &mut Tx, next: &Transfer, seen: &Transfer) -> std::result::Result<(), Fail> {
        match tx.save_transfer(next, seen.state, seen.fence).await? {
            true => Ok(()),
            false => Err(Error::new(Code::Conflict).with_operation(&seen.id).into()),
        }
    }

    async fn is_there(&self, call: &Call, key: &str, generation: &str) -> Result<bool> {
        let features = self.features().await?;
        let route = self.db.read_route(call.namespace(), key).await?;
        let found =
            generation_of(&mut &self.db, &call.live, &features, route, key, Some(generation), self.now()).await?;
        Ok(found.is_some())
    }

    #[allow(clippy::too_many_arguments)]
    async fn reserve_copy(
        &self,
        tx: &mut Tx,
        call: &Call,
        key: &str,
        generation: &str,
        purpose: Purpose<'_>,
        providers: Option<&[String]>,
        now: i64,
    ) -> std::result::Result<Option<Reserved>, Fail> {
        let live = &call.live;
        tx.lock_gates(&groups(live), now).await?;
        let route = tx.route(call.namespace(), key).await?;
        let features = self.check_writable(tx, call.namespace()).await?;
        let found = generation_of(tx, live, &features, route, key, Some(generation), now).await?;
        let Some(found) = found else { return Ok(None) };
        let leaving = match purpose {
            Purpose::More(_) => None,
            Purpose::Instead { of, .. } => Some(of),
        };
        let present: Vec<_> =
            found.copies.iter().filter(|copy| copy.is_healthy() || copy.state == records::WRITING).collect();
        let nothing_to_do = match purpose {
            Purpose::More(most) => present.len() >= most,
            Purpose::Instead { of, .. } => found.copies.iter().all(|copy| copy.target_fp != of),
        };
        if nothing_to_do {
            return Ok(None);
        }
        if self.copies_at(call, &found.copies).is_empty() {
            let error = Error::detail(Code::RouteUnavailable, "there is no healthy copy to copy from");
            return Err(error.with_provider(&found.holder.provider_id).into());
        }
        let holder = &found.holder;
        let mut taken: BTreeSet<&str> = found.copies.iter().map(|copy| copy.target_fp.as_str()).collect();
        let pending = tx.pending_deletions(call.namespace(), key, generation).await?;
        taken.extend(pending.iter().map(String::as_str));
        let domains: BTreeSet<&str> = present
            .iter()
            .filter(|copy| Some(copy.target_fp.as_str()) != leaving)
            .filter_map(|copy| live.snap.recorded(&copy.provider_id, &copy.target_fp))
            .map(|target| target.domain.as_str())
            .collect();
        let free = live.snap.targets.iter().filter(|target| target.is_enabled()).filter(|target| {
            !taken.contains(target.fp.as_str())
                && !domains.contains(target.domain.as_str())
                && providers.is_none_or(|ids| ids.contains(&target.id))
        });
        let free = free.map(|target| target.id.clone()).collect();
        // The space of a missing copy is still held. Where its key waits to be deleted it is not
        // written again.
        let revivable = live.snap.targets.iter().filter(|target| {
            let own = |copy: &&Replica| copy.target_fp == target.fp && copy.state == records::MISSING;
            target.is_enabled()
                && !pending.contains(&target.fp)
                && !domains.contains(target.domain.as_str())
                && providers.is_none_or(|ids| ids.contains(&target.id))
                && found
                    .copies
                    .iter()
                    .find(own)
                    .is_some_and(|copy| copy.physical_key == published_key(&target.managed_prefix, generation))
        });
        let revivable: Vec<String> = revivable.map(|target| target.id.clone()).collect();
        let texts = |text: &str| serde_json::from_str(text).map_err(|_| Error::new(Code::CatalogUnavailable));
        let mut draft = Draft::new(
            Kind::Copy,
            Mode::StreamedCopy,
            Wish {
                key: key.to_owned(),
                size: holder.size as u64,
                content_type: Some(holder.content_type.clone()),
                metadata: texts(&holder.metadata)?,
                tags: texts(&holder.tags)?,
                // The stored bytes are sent, and their hash is known only when they are the content.
                sha256: holder.sha256.clone().filter(|_| holder.transform.is_none()),
                providers: Some(free),
                ..Wish::default()
            },
        )?;
        draft.stored_size = holder.stored_size;
        let observed = self.observe(tx, live, None, now).await?;
        let among = Among { single: true, ..Among::default() };
        let mut revived = None;
        if !revivable.is_empty() {
            let free = draft.providers.replace(revivable);
            let sizes = (std::mem::take(&mut draft.size), std::mem::take(&mut draft.stored_size));
            let plan = self.plan(live, &draft, &among, &observed, None, now)?;
            revived = plan.decision.selected.first().and_then(|id| live.snap.target(id)).cloned();
            (draft.size, draft.stored_size) = sizes;
            draft.providers = free;
        }
        let revives = revived.is_some();
        let target = match revived {
            Some(target) => target,
            None => {
                let plan = self.plan(live, &draft, &among, &observed, None, now)?;
                let target = plan.decision.selected.first().and_then(|id| live.snap.target(id));
                target.ok_or_else(|| no_provider(live, draft.mode, &plan.decision))?.clone()
            }
        };

        let mut row = draft.row(call.namespace(), now);
        row.generation.clone_from(&holder.generation);
        row.base_revision = found.route.as_ref().map_or(0, |route| route.revision);
        row.provider_id.clone_from(&target.id);
        row.target_fp.clone_from(&target.fp);
        row.physical_key = published_key(&target.managed_prefix, generation);
        row.sha256.clone_from(&holder.sha256);
        row.transform.clone_from(&holder.transform);
        row.attempt = 1;
        row.lease_owner = Some(call.owner.clone());
        row.lease_until = call.lease_until();
        row.next_at = row.lease_until;
        row.policy_revision.clone_from(&live.snap.policy.revision);
        let mut charges = Charges::default();
        charges.add(&target.group, &target.limits, &draft.mode.needs(&target.operations, draft.stored_size, None), now);
        row.charges = charges.into_vec();
        if revives {
            row.charges.retain(|charge| !charge.is_occupancy());
        } else if tx.is_referenced(&target.fp, &row.physical_key).await? {
            let error = Error::detail(Code::Conflict, "another object has this physical key there");
            return Err(error.with_provider(&target.id).into());
        }
        tx.insert_transfer(&row).await?;
        if features.has("replicas") && !revives {
            tx.insert_row(&writing(&row, &target, &[], now)).await?;
        }
        let mut ledger = Ledger::default();
        ledger.reserve(&row.charges);
        tx.apply(ledger, now).await?;
        Ok(Some(Reserved { draft, transfer: row, target, found, revives }))
    }

    /// One copy is `missing` or `quarantined`: it is not read any more, the route moves away from
    /// it, and a repair is ordered. `None` when the generation or the copy changed meanwhile.
    pub(crate) async fn flag_copy(
        &self,
        call: &Call,
        key: &str,
        generation: &str,
        target_fp: &str,
        state: &str,
        code: Code,
    ) -> Result<Option<Generation>> {
        let live = &call.live;
        let now = self.now();
        let flagged = transact!(&self.db, tx => {
            let route = tx.route(call.namespace(), key).await?;
            let features = self.check_writable(&mut tx, call.namespace()).await?;
            if !features.has("replicas") {
                return Ok(None);
            }
            let Some(found) = generation_of(&mut tx, live, &features, route, key, Some(generation), now).await? else {
                return Ok(None);
            };
            let healthy = found.healthy().count();
            let mut copies = found.copies.clone();
            let bad = copies.iter_mut().find(|copy| copy.is_healthy() && copy.target_fp == target_fp);
            let Some(bad) = bad else { return Ok(None) };
            state.clone_into(&mut bad.state);
            bad.last_error = Some(code.as_str().to_owned());
            bad.updated_at = now;
            let provider = bad.provider_id.clone();
            save_copies(&mut tx, &features, &copies).await?;
            let after = self.repoint(&mut tx, live, found, copies, now).await?;
            if healthy > 1 {
                let wanted = live.snap.policy.copies.max(healthy);
                self.want_copies(&mut tx, &features, &after.holder, wanted, now).await?;
            }
            let entry = Entry { code: Some(code), ..copy_entry("copy.quarantined", &after, &provider) };
            self.journal(&mut tx, call, &features, entry, now).await?;
            Ok(Some((after, provider)))
        })?;
        let Some((after, provider)) = flagged else {
            return Ok(None);
        };
        let facts = Facts {
            key: Some(key),
            generation: Some(generation),
            provider: Some(&provider),
            code: Some(code.as_str()),
            ..Facts::default()
        };
        self.emit("copy.quarantined", facts);
        Ok(Some(after))
    }

    /// Gives up the copies beyond `copies`, those that are read last first.
    async fn trim(&self, call: &Call, key: &str, copies: usize, with_bad: bool) -> Result<Generation> {
        let live = &call.live;
        let now = self.now();
        let (after, cleanups) = transact!(&self.db, tx => {
            tx.lock_gates(&groups(live), now).await?;
            let route = tx.route(call.namespace(), key).await?;
            let features = self.check_writable(&mut tx, call.namespace()).await?;
            let found = generation_of(&mut tx, live, &features, route, key, None, now).await?;
            let found = found.ok_or_else(|| Error::new(Code::NotFound))?;
            let healthy: Vec<_> = found.healthy().map(|copy| copy.target_fp.clone()).collect();
            let is_extra = |copy: &Replica| match copy.is_healthy() {
                true => healthy.iter().position(|fp| *fp == copy.target_fp).is_some_and(|at| at >= copies),
                false => with_bad && healthy.len() >= copies && copy.state != records::WRITING,
            };
            let (extra, kept): (Vec<_>, Vec<_>) = found.copies.iter().cloned().partition(is_extra);
            if extra.is_empty() {
                return Ok((found, Vec::new()));
            }
            found.check_removable(now)?;
            let mut ledger = Ledger::default();
            let mut cleanups = Vec::new();
            for copy in &extra {
                tx.remove_row(copy).await?;
                cleanups.push(self.drop_copy(&mut tx, &found.holder, copy, now, &mut ledger, now).await?);
            }
            tx.apply(ledger, now).await?;
            let after = self.repoint(&mut tx, live, found, kept, now).await?;
            let entry = Entry {
                action: Some("permanent-delete"),
                event: None,
                ..copy_entry("", &after, &extra[0].provider_id)
            };
            self.journal(&mut tx, call, &features, entry, now).await?;
            Ok((after, cleanups))
        })?;
        self.clean_now(call, &cleanups).await;
        Ok(after)
    }

    pub(crate) async fn live_generation(&self, call: &Call, key: &str) -> Result<Generation> {
        let route: Route = self.live_route(call, key).await?;
        let features = self.features().await?;
        let mut db = &self.db;
        let found = generation_of(&mut db, &call.live, &features, Some(route), key, None, self.now()).await?;
        found.ok_or_else(|| Error::new(Code::NotFound))
    }

    /// Gives a generation that is older than the feature the row of its only copy.
    async fn give_rows(&self, call: &Call, key: &str, generation: &str) -> Result<()> {
        let now = self.now();
        transact!(&self.db, tx => {
            let route = tx.route(call.namespace(), key).await?;
            let features = self.check_writable(&mut tx, call.namespace()).await?;
            let known = records::copies(&mut tx, call.namespace(), generation).await?;
            let found =
                generation_of(&mut tx, &call.live, &features, route, key, Some(generation), now).await?;
            if let Some(found) = found.filter(|_| known.is_empty()) {
                save_copies(&mut tx, &features, &found.copies).await?;
            }
            Ok(())
        })?;
        Ok(())
    }

    async fn order_repair(&self, call: &Call, holder: &Version, copies: usize) -> Result<()> {
        let now = self.now();
        Ok(transact!(&self.db, tx => {
            let features = self.check_writable(&mut tx, call.namespace()).await?;
            self.want_copies(&mut tx, &features, holder, copies, now).await
        })?)
    }
}

/// The columns of a transfer that is over.
fn finish(row: &mut Transfer, state: State, now: i64) {
    row.state = state;
    row.lease_owner = None;
    row.lease_until = 0;
    row.next_at = now + TERMINAL_KEEP_MS;
    row.updated_at = now;
}

pub(crate) fn copy_entry<'a>(event: &'static str, found: &'a Generation, provider: &'a str) -> Entry<'a> {
    Entry {
        event: Some(event),
        action: Some("maintain"),
        key: Some(&found.holder.logical_key),
        revision: found.latest,
        generation: Some(&found.holder.generation),
        provider: Some(provider),
        bytes: Some(found.holder.stored_size),
        ..Entry::default()
    }
}

/// Also the row of a generation that had none, because it is older than the feature.
pub(crate) async fn save_copies(tx: &mut Tx, features: &Features, copies: &[Replica]) -> sqlx::Result<()> {
    if features.has("replicas") {
        for copy in copies {
            tx.put_row(copy).await?;
        }
    }
    Ok(())
}

/// Adds the missing copies of one generation, one per step.
pub(crate) struct Repair;

impl Handler for Repair {
    fn step<'a>(&'a self, engine: &'a Arc<Engine>, turn: &'a mut Turn) -> BoxFuture<'a, Result<Step>> {
        Box::pin(async move {
            let copies = copies_param(turn)?;
            let (Some(key), Some(generation)) = (turn.job.logical_key.clone(), turn.job.generation.clone()) else {
                return Err(Error::detail(Code::Unsupported, "a repair without its object"));
            };
            engine.activate(&["replicas"]).await?;
            let after = engine.make_copy(&turn.call, &key, &generation, Purpose::More(copies), None).await?;
            if let Some(after) = after {
                let finished = after.healthy().count() >= copies;
                return Ok(Step { done: 1, bytes: after.holder.stored_size, finished, ..Step::default() });
            }
            let features = engine.features().await?;
            let route = engine.db.read_route(turn.call.namespace(), &key).await?;
            let mut db = &engine.db;
            let found =
                generation_of(&mut db, &turn.call.live, &features, route, &key, Some(&generation), engine.now());
            let finished = found.await?.is_none_or(|found| found.healthy().count() >= copies);
            // Else somebody else is writing the copy.
            Ok(Step { finished, wait_ms: if finished { 0 } else { WAIT_FOR_OTHERS_MS }, ..Step::default() })
        })
    }
}

fn copies_param(turn: &Turn) -> Result<usize> {
    let unknown = || Error::detail(Code::Unsupported, "job with an unknown copies");
    turn.text_param("copies")?.parse().map_err(|_| unknown())
}

/// Gives every object its copies, in the order of the keys.
pub(crate) struct Backfill;

impl Handler for Backfill {
    /// The next objects, up to the first one that needs a copy.
    fn step<'a>(&'a self, engine: &'a Arc<Engine>, turn: &'a mut Turn) -> BoxFuture<'a, Result<Step>> {
        Box::pin(async move {
            let (copies, prefix) = (copies_param(turn)?, turn.text_param("prefix")?);
            engine.activate(&["replicas"]).await?;
            let from = Position { prefix: &prefix, after: turn.job.position.as_deref() };
            let routes = engine.db.live_routes(turn.call.namespace(), from.prefix, from.after, 50).await?;
            let mut step = Step { finished: routes.len() < 50, ..Step::default() };
            for route in routes {
                if !route.key.starts_with(&prefix) {
                    step.finished = true;
                    break;
                }
                step.position = Some(route.key.clone());
                let made = engine.fill(&turn.call, &route, copies, &mut step.bytes).await;
                match made {
                    Ok(0) => step.skipped += 1,
                    Ok(_) => step.done += 1,
                    Err(error) if ends_everything(&error) => return Err(error),
                    Err(_) => {
                        // This object gets a job of its own, and the others do not wait for it.
                        engine.order_repair(&turn.call, &Version::of(&route), copies).await?;
                        step.failed += 1;
                    }
                }
                if step.done + step.failed > 0 || step.skipped >= turn.items {
                    step.finished = false;
                    break;
                }
            }
            Ok(step)
        })
    }
}

impl Engine {
    /// Makes the missing copies of an object. Returns how many.
    async fn fill(self: &Arc<Self>, call: &Call, route: &Route, copies: usize, bytes: &mut i64) -> Result<u32> {
        self.give_rows(call, &route.key, &route.generation).await?;
        let mut made = 0;
        while let Some(after) = self.make_copy(call, &route.key, &route.generation, Purpose::More(copies), None).await?
        {
            *bytes += after.holder.stored_size;
            made += 1;
        }
        Ok(made)
    }
}

/// One physical copy of an object.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct CopyInfo {
    /// Provider that has it.
    pub provider_id: String,
    /// `healthy`, `writing`, `missing` or `quarantined`.
    pub state: String,
    /// Physical size.
    #[serde(serialize_with = "text")]
    pub stored_size: i64,
    /// ETag of the provider.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub etag: Option<String>,
    /// When its bytes were last read and matched, ms since the epoch.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub verified_at: Option<i64>,
    /// Code of the last failed check.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
}

fn infos(found: Generation) -> Vec<CopyInfo> {
    let info = |copy: Replica| CopyInfo {
        provider_id: copy.provider_id,
        state: copy.state,
        stored_size: copy.stored_size,
        etag: copy.etag,
        verified_at: copy.verified_at,
        last_error: copy.last_error,
    };
    found.copies.into_iter().map(info).collect()
}

/// Several copies of an object on providers of different domains. New objects get as many as
/// [`Config::copies`](crate::Config::copies) says; this is for objects that have fewer or too many.
pub struct Replicas<'a> {
    pub(crate) engine: &'a Arc<Engine>,
    pub(crate) access: &'a Option<Arc<Access>>,
}

impl Replicas<'_> {
    async fn begin(&self, action: &'static str, key: &str) -> Result<Call> {
        let call = self.engine.begin(self.access)?;
        check_key(key)?;
        self.engine.authorize(&call, action, Some(key)).await?;
        Ok(call)
    }

    fn wanted(&self, call: &Call, copies: Option<usize>) -> Result<usize> {
        let copies = copies.unwrap_or(call.snap().policy.copies);
        if (1..=5).contains(&copies) { Ok(copies) } else { Err(Error::argument("copies")) }
    }

    /// The copies of the current object, in the order in which they are read.
    pub async fn list(&self, key: &str) -> Result<Vec<CopyInfo>> {
        let call = self.begin("read", key).await?;
        Ok(infos(self.engine.live_generation(&call, key).await?))
    }

    /// Makes the missing copies of an object now. Without `copies` as many as configured.
    pub async fn replicate(&self, key: &str, copies: Option<usize>) -> Result<Vec<CopyInfo>> {
        let call = self.begin("write", key).await?;
        let copies = self.wanted(&call, copies)?;
        let route = self.engine.live_route(&call, key).await?;
        self.engine.activate(&["replicas"]).await?;
        self.engine.fill(&call, &route, copies, &mut 0).await?;
        Ok(infos(self.engine.live_generation(&call, key).await?))
    }

    /// Works on the stored repairs now, whether they are due or not. Maintenance does the same
    /// when they are due.
    pub async fn repair(&self, max_items: u32) -> Result<Vec<JobInfo>> {
        let call = self.engine.begin(self.access)?;
        self.engine.authorize(&call, "maintain", None).await?;
        let mut done = Vec::new();
        if !self.engine.features().await?.has("jobs") {
            return Ok(done);
        }
        let tail = format!(
            "namespace = ? AND kind = 'repair' AND state = 'pending' ORDER BY next_at, id LIMIT {}",
            max_items.min(1000)
        );
        let jobs: Vec<crate::catalog::Job> = (&self.engine.db).select(&tail, args![key(call.namespace())]).await?;
        for job in jobs {
            let bounds = Bounds { items: 5, bytes: None, until: call.deadline };
            match self.engine.run_job(&call, &job, &Repair, &bounds).await {
                Ok(turn) => done.push(JobInfo::new(turn.job, self.engine.now())),
                Err(error) if matches!(error.code(), Code::InProgress | Code::Conflict | Code::NotFound) => {}
                Err(error) => return Err(error),
            }
        }
        Ok(done)
    }

    /// Starts a job that gives every object with the prefix its copies.
    pub async fn backfill(&self, prefix: &str, copies: Option<usize>) -> Result<JobInfo> {
        let call = self.engine.begin(self.access)?;
        self.engine.authorize_with(&call, "maintain", None, Some(prefix)).await?;
        if !prefix.is_empty() {
            check_key(prefix).map_err(|_| Error::argument("prefix"))?;
        }
        let copies = self.wanted(&call, copies)?;
        self.engine.activate(&["replicas", "jobs"]).await?;
        let new = NewJob::new(JobKey::Backfill, json!({ "copies": copies.to_string(), "prefix": prefix }));
        Ok(JobInfo::new(self.engine.start_equal(&call, &new).await?, self.engine.now()))
    }

    /// Deletes the copies beyond `copies`, those that are read last first. The last healthy one
    /// always stays. `include_bad` also removes the missing and quarantined ones, if enough
    /// healthy ones are left.
    pub async fn trim(&self, key: &str, copies: Option<usize>, include_bad: bool) -> Result<Vec<CopyInfo>> {
        let call = self.begin("permanent-delete", key).await?;
        let copies = self.wanted(&call, copies)?;
        if !self.engine.features().await?.has("replicas") {
            return Ok(infos(self.engine.live_generation(&call, key).await?));
        }
        Ok(infos(self.engine.trim(&call, key, copies, include_bad).await?))
    }
}
