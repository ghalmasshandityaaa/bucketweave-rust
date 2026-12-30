//! From acknowledged bytes to a route, or to a clean end (SPEC sections 6 and 7.4 to 7.6).
//!
//! Every way out of an attempt goes through [`Engine::leave`], so usage rows and cleanup rows
//! are made in one place.

use super::admission::{groups, occupancy_usage, over_occupancy};
use super::generations::copy_of;
use super::journal::Entry;
use super::read::holder_of;
use crate::catalog::{Fail, Ledger, Replica, Route, Transfer, Tx, TxFailed, Version, records, transact};
use crate::domain::config::{ProviderMode, Target};
use crate::domain::limits::{Charge, DAY_MS, charges_text, occupancy};
use crate::domain::names::{published_key, random_id};
use crate::domain::state::{Kind, Receipt, State};
use crate::engine::{Call, Engine, Facts, Live, Sent};
use crate::error::{Code, Error, Result};
use crate::ports::{ContentCandidate, Stored};
use futures_util::FutureExt;
use std::collections::{BTreeMap, BTreeSet};
use std::panic::AssertUnwindSafe;
use std::sync::Arc;

pub(crate) const TERMINAL_KEEP_MS: i64 = 7 * DAY_MS;
pub(crate) const TICKET_GRACE_MS: i64 = 60_000;
const STAGING_GRACE_MS: i64 = 900_000;
const CHECK_AGAIN_MS: i64 = 60_000;
/// For a client that cannot make the check, so that another one finds the row free.
const NO_POLICY_MS: i64 = 600_000;

/// Which requests an identity that is given up has sent.
pub(crate) enum Spent<'a> {
    Known(&'a Sent),
    /// Nobody can tell any more: everything that was reserved.
    Assumed,
}

/// Whether the final key of an identity that is given up can hold bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Residue {
    None,
    Present,
    /// A request without an answer may still store them.
    MayArrive,
}

pub(crate) struct Leaving<'a> {
    pub spent: Spent<'a>,
    pub residue: Residue,
    /// The same for further copies of the write, by target fingerprint. Nothing was sent to one
    /// that is not in it, unless everything is assumed.
    pub others: BTreeMap<&'a str, (&'a Sent, Residue)>,
}

impl<'a> Leaving<'a> {
    pub(crate) fn new(spent: Spent<'a>, residue: Residue) -> Self {
        Leaving { spent, residue, others: BTreeMap::new() }
    }
}

/// One copy of a write, after its requests.
pub(crate) struct Placed {
    pub target: Arc<Target>,
    pub sent: Sent,
    /// What the provider said, or what may be left when the write goes on without this copy.
    pub outcome: std::result::Result<Stored, Residue>,
    /// A request before the last one got no answer, and may still land.
    pub may_arrive: bool,
}

/// What the providers said and what was computed.
pub(crate) struct Evidence {
    /// In the order of the plan. The first one that is stored becomes the primary.
    pub copies: Vec<Placed>,
    pub sha256: Option<String>,
    pub stored_size: i64,
    pub transform: Option<String>,
}

/// A row that asks for the deletion of one physical key.
pub(crate) struct Doomed<'a> {
    pub namespace: &'a str,
    pub key: &'a str,
    pub generation: &'a str,
    pub provider_id: &'a str,
    pub target_fp: &'a str,
    pub physical_key: &'a str,
    pub version: Option<&'a str>,
    pub size: i64,
    pub policy_revision: &'a str,
    pub final_after: Option<i64>,
    /// Bytes and objects that are committed for it.
    pub charges: Vec<Charge>,
}

impl Doomed<'_> {
    pub(crate) fn row(self, now: i64) -> Transfer {
        Transfer {
            id: random_id(),
            namespace: self.namespace.to_owned(),
            key: self.key.to_owned(),
            kind: Kind::Cleanup,
            state: State::Pending,
            generation: self.generation.to_owned(),
            base_revision: 0,
            provider_id: self.provider_id.to_owned(),
            target_fp: self.target_fp.to_owned(),
            physical_key: self.physical_key.to_owned(),
            staging_key: None,
            provider_version: self.version.map(Into::into),
            remote_upload_id: None,
            part_size: None,
            size: self.size,
            stored_size: self.size,
            sha256: None,
            etag: None,
            content_type: String::new(),
            metadata: "{}".to_owned(),
            tags: "{}".to_owned(),
            transform: None,
            caller_scope: None,
            idem_key: None,
            idem_fp: None,
            charges: self.charges,
            attempt: 0,
            lease_owner: None,
            lease_until: 0,
            fence: 0,
            expires_at: None,
            next_at: now,
            final_after: self.final_after,
            last_error: None,
            result: None,
            policy_revision: self.policy_revision.to_owned(),
            created_at: now,
            updated_at: now,
        }
    }
}

pub(crate) fn scopes(row: &Transfer) -> BTreeSet<String> {
    row.charges.iter().map(|c| c.scope.clone()).collect()
}

/// The billing group a transfer holds its space in.
fn scope_of<'a>(live: &'a Live, row: &'a Transfer) -> &'a str {
    let held = row.charges.first().map(|charge| charge.scope.as_str());
    let target = || live.snap.recorded(&row.provider_id, &row.target_fp).map(|target| target.group.as_str());
    held.or_else(target).unwrap_or(&row.provider_id)
}

/// Cleanup row of the final key of a transfer. Without a residue it holds no charges.
fn final_cleanup(live: &Live, row: &Transfer, residue: Residue, now: i64) -> Transfer {
    let late = crate::domain::failure::LATE_WRITE_MS;
    let mut cleanup = Doomed {
        namespace: &row.namespace,
        key: &row.key,
        generation: &row.generation,
        provider_id: &row.provider_id,
        target_fp: &row.target_fp,
        physical_key: &row.physical_key,
        version: row.provider_version.as_deref(),
        size: row.stored_size,
        policy_revision: &row.policy_revision,
        final_after: (residue == Residue::MayArrive).then_some(now + late),
        charges: match residue {
            Residue::None => Vec::new(),
            _ => occupancy(scope_of(live, row), row.stored_size),
        },
    }
    .row(now);
    if row.state != State::Verifying {
        // Its parts count until the session is gone. With evidence there is an object instead.
        cleanup.remote_upload_id.clone_from(&row.remote_upload_id);
    }
    cleanup
}

/// Cleanup row of the staging key, once a ticket was out.
fn staging_cleanup(live: &Live, row: &Transfer, now: i64) -> Option<Transfer> {
    let (staging, expires_at) = row.staging_key.as_deref().zip(row.expires_at)?;
    Some(
        Doomed {
            namespace: &row.namespace,
            key: &row.key,
            generation: &row.generation,
            provider_id: &row.provider_id,
            target_fp: &row.target_fp,
            physical_key: staging,
            version: None,
            size: row.stored_size,
            policy_revision: &row.policy_revision,
            final_after: Some(expires_at + STAGING_GRACE_MS),
            charges: occupancy(scope_of(live, row), row.stored_size),
        }
        .row(now),
    )
}

/// A transfer as if it wrote this further copy of its generation.
fn as_copy(row: &Transfer, copy: &Replica, held: Vec<Charge>) -> Transfer {
    Transfer {
        provider_id: copy.provider_id.clone(),
        target_fp: copy.target_fp.clone(),
        physical_key: copy.physical_key.clone(),
        provider_version: copy.provider_version.clone(),
        remote_upload_id: None,
        charges: held,
        ..row.clone()
    }
}

pub(crate) fn is_marked(row: &Transfer) -> bool {
    row.last_error.as_deref() == Some(Code::ContentCheckFailed.as_str())
}

/// Takes the requests out of what a row holds, and returns them.
fn split_requests(charges: &[Charge]) -> Vec<Charge> {
    charges.iter().filter(|charge| !charge.is_occupancy()).cloned().collect()
}

enum Published {
    Done(Box<Publication>),
    Superseded,
    Refused(&'static str),
    /// Someone else has the row now.
    Moved(Option<Box<Transfer>>),
}

#[derive(Clone)]
struct Publication {
    receipt: Receipt,
    cleanups: Vec<Transfer>,
    replaced: bool,
}

impl Engine {
    /// The billing groups whose use changes when this row ends. Which further copies it has is
    /// known only once it is locked, and that is after the groups.
    pub(crate) fn gates(&self, live: &Live, row: &Transfer) -> BTreeSet<String> {
        let mut scopes = scopes(row);
        if self.has_seen("replicas") {
            scopes.extend(groups(live));
        }
        scopes
    }

    /// Settles the charges of an identity that is given up and stores its cleanup rows, which it
    /// returns. The rows of its further copies go with it.
    pub(crate) async fn leave(
        &self,
        tx: &mut Tx,
        live: &Live,
        row: &mut Transfer,
        left: &Leaving<'_>,
        now: i64,
    ) -> std::result::Result<Vec<Transfer>, Fail> {
        // Evidence remembers that a request before it got no answer.
        let may_arrive = row.state == State::Verifying && row.final_after.is_some();
        let late = |residue: Residue| if may_arrive { Residue::MayArrive } else { residue };
        // A missing copy that is written again keeps its row, and with it its key.
        let is_kept = row.kind == Kind::Copy && self.has_seen("replicas") && {
            let copies = records::copies(tx, &row.namespace, &row.generation).await?;
            copies.iter().any(|copy| copy.target_fp == row.target_fp && copy.state != records::WRITING)
        };
        let mut ledger = Ledger::default();
        let mut settle = |row: &Transfer, spent: Option<&Sent>| {
            ledger.unreserve(&row.charges);
            match (spent, live.snap.target(&row.provider_id)) {
                (Some(sent), Some(target)) => ledger.commit(&sent.charges(target, now)),
                (Some(_), None) => {}
                (None, _) => ledger.commit(&split_requests(&row.charges)),
            }
        };
        let known = match left.spent {
            Spent::Known(sent) => Some(sent),
            Spent::Assumed => None,
        };
        settle(row, known);
        let mut cleanups = Vec::new();
        // Every identity that is given up gets a row, also one that holds nothing. A ticket never
        // used its final key, and a `retryable` row has no identity any more.
        let has_key = left.residue != Residue::None || (row.kind != Kind::Direct && row.state != State::Retryable);
        if has_key && !is_kept {
            cleanups.push(final_cleanup(live, row, late(left.residue), now));
        }
        cleanups.extend(staging_cleanup(live, row, now));
        if self.has_seen("replicas") {
            for copy in tx.written_by(&row.namespace, &row.id).await? {
                tx.remove_row(&copy).await?;
                if copy.target_fp == row.target_fp {
                    continue;
                }
                let held = as_copy(row, &copy, copy.held()?);
                match (known, left.others.get(copy.target_fp.as_str())) {
                    (None, _) => {
                        settle(&held, None);
                        cleanups.push(final_cleanup(live, &held, late(left.residue), now));
                    }
                    (Some(_), Some((sent, residue))) => {
                        settle(&held, Some(sent));
                        cleanups.push(final_cleanup(live, &held, *residue, now));
                    }
                    (Some(_), None) => settle(&held, Some(&Sent::default())),
                }
            }
        }
        for cleanup in &cleanups {
            ledger.commit(&cleanup.charges);
            tx.insert_transfer(cleanup).await?;
        }
        row.charges.clear();
        tx.apply(ledger, now).await?;
        Ok(cleanups)
    }

    /// Ends an operation without publishing. `false` when someone else moved the row.
    pub(crate) async fn end(
        &self,
        call: &Call,
        row: &Transfer,
        state: State,
        error: Code,
        left: Leaving<'_>,
    ) -> std::result::Result<bool, TxFailed> {
        let live = &call.live;
        let now = self.now();
        transact!(&self.db, tx => {
            tx.lock_gates(&self.gates(live, row), now).await?;
            let mut next = row.clone();
            self.leave(&mut tx, live, &mut next, &left, now).await?;
            next.state = state;
            next.last_error = Some(error.as_str().to_owned());
            next.lease_owner = None;
            next.lease_until = 0;
            next.next_at = match state {
                State::Retryable => row.created_at + DAY_MS,
                _ => now + TERMINAL_KEEP_MS,
            };
            next.updated_at = now;
            if tx.save_transfer(&next, row.state, row.fence).await? {
                Ok(true)
            } else {
                // Roll back: whoever has the row settles it.
                Err(Error::new(Code::InProgress).into())
            }
        })
        .or_else(|failed| match failed.error.code() {
            Code::InProgress => Ok(false),
            _ => Err(failed),
        })
    }

    /// Stores what the providers acknowledged. From here on the operation can be finished by
    /// anyone. The requests are settled now, the space stays reserved, and copies that failed go
    /// to cleanup rows.
    pub(crate) async fn store_evidence(&self, call: &Call, row: &mut Transfer, evidence: Evidence) -> Result<()> {
        let live = &call.live;
        let now = self.now();
        let mut next = row.clone();
        next.state = State::Verifying;
        next.sha256 = evidence.sha256;
        next.updated_at = now;
        next.stored_size = evidence.stored_size;
        next.transform = evidence.transform;
        next.last_error = self.check_mark();
        if evidence.copies.iter().any(|placed| placed.may_arrive) {
            next.final_after = Some(now + crate::domain::failure::LATE_WRITE_MS);
        }
        let several = evidence.copies.len() > 1;
        // What stays reserved for a copy: a ticket holds the space of its staging key as well.
        let kept = |held: &[Charge], target: &Target| match row.stored_size == next.stored_size {
            true => held.iter().filter(|charge| charge.is_occupancy()).cloned().collect(),
            false => occupancy(&target.group, next.stored_size),
        };
        let stored = transact!(&self.db, tx => {
            let mut next = next.clone();
            tx.lock_gates(&self.gates(live, row), now).await?;
            let mut rows = match several {
                true => tx.written_by(&row.namespace, &row.id).await?,
                false => Vec::new(),
            };
            let mut ledger = Ledger::default();
            let mut has_primary = false;
            for placed in &evidence.copies {
                let target = &placed.target;
                let at = rows.iter().position(|copy| copy.target_fp == target.fp);
                let copy = at.map(|at| rows.swap_remove(at));
                let held = match &copy {
                    Some(copy) if target.fp != row.target_fp => copy.held()?,
                    _ => row.charges.clone(),
                };
                ledger.unreserve(&held);
                ledger.commit(&placed.sent.charges(target, now));
                let mut charges = Vec::new();
                match &placed.outcome {
                    Ok(stored) => {
                        charges = kept(&held, target);
                        ledger.reserve(&charges);
                        if !has_primary {
                            has_primary = true;
                            next.provider_id.clone_from(&target.id);
                            next.target_fp.clone_from(&target.fp);
                            next.physical_key = published_key(&target.managed_prefix, &row.generation);
                            next.etag.clone_from(&stored.etag);
                            next.provider_version.clone_from(&stored.version);
                            next.charges = std::mem::take(&mut charges);
                        }
                    }
                    Err(residue) => {
                        if let Some(copy) = &copy {
                            let lost = Transfer { stored_size: next.stored_size, ..as_copy(row, copy, held) };
                            let cleanup = final_cleanup(live, &lost, *residue, now);
                            ledger.commit(&cleanup.charges);
                            tx.insert_transfer(&cleanup).await?;
                        }
                    }
                }
                let Some(mut copy) = copy else { continue };
                if let Ok(stored) = &placed.outcome {
                    copy.etag.clone_from(&stored.etag);
                    copy.provider_version.clone_from(&stored.version);
                    copy.stored_size = next.stored_size;
                    copy.charges = charges_text(&charges);
                    copy.updated_at = now;
                    tx.save_row(&copy).await?;
                } else {
                    tx.remove_row(&copy).await?;
                }
            }
            tx.apply(ledger, now).await?;
            if tx.save_transfer(&next, row.state, row.fence).await? {
                Ok(next)
            } else {
                Err(Error::new(Code::InProgress).into())
            }
        });
        match stored {
            Ok(next) => {
                *row = next;
                Ok(())
            }
            // If the evidence is there after all, recovery will publish the object.
            Err(failed) if failed.unknown => Err(self.uncertain(row, failed.error)),
            Err(failed) => Err(failed.error.with_operation(&row.id)),
        }
    }

    pub(crate) fn uncertain(&self, row: &Transfer, error: Error) -> Error {
        self.emit("transfer.uncertain", Facts { code: Some(Code::Uncertain.as_str()), ..Facts::of(row) });
        error.into_uncertain().with_operation(&row.id).with_provider(&row.provider_id)
    }

    /// Asks the content policy and the authorizer, then publishes a row in `verifying`.
    pub(crate) async fn conclude(
        self: &Arc<Self>,
        call: &Call,
        row: &Transfer,
        action: Option<&'static str>,
    ) -> Result<Receipt> {
        if let Err(error) = self.can_check(row) {
            self.ask_again(row, NO_POLICY_MS).await?;
            return Err(error);
        }
        let refuse = |code: Code| (State::Rejected, code);
        let mut refused = self.check_content(call, holder_of(row)).await.err().map(refuse);
        if refused.is_none()
            && let Some(action) = action
            && self.authorize(call, action, Some(&row.key)).await.is_err()
        {
            refused = Some(refuse(Code::AccessDenied));
        }
        if refused.is_none() && call.is_over() {
            refused = Some((State::Aborted, Code::Timeout));
        }
        if let Some((state, code)) = refused {
            if code == Code::ContentCheckFailed && row.kind == Kind::Direct {
                let none = Sent::default();
                self.return_ticket(call, row, &none, Residue::Present).await?;
            } else if code == Code::ContentCheckFailed && row.kind == Kind::Multipart {
                self.ask_again(row, CHECK_AGAIN_MS).await?;
            } else {
                let left = Leaving::new(Spent::Assumed, Residue::Present);
                self.end(call, row, state, code, left).await.map_err(|failed| self.uncertain(row, failed.error))?;
                if matches!(code, Code::ContentRejected | Code::ContentCheckFailed) {
                    self.emit("content.quarantined", Facts { code: Some(code.as_str()), ..Facts::of(row) });
                }
                self.emit("upload.rejected", Facts { code: Some(code.as_str()), ..Facts::of(row) });
            }
            return Err(Error::new(code).with_operation(&row.id));
        }
        self.publish(call, row).await
    }

    /// What tells every other process in `last_error` that the content has to be checked first.
    pub(crate) fn check_mark(&self) -> Option<String> {
        self.content_policy.as_ref().map(|_| Code::ContentCheckFailed.as_str().to_owned())
    }

    /// Fails when the content waits for a check that this client cannot make.
    pub(crate) fn can_check(&self, row: &Transfer) -> Result<()> {
        if self.content_policy.is_some() || !is_marked(row) {
            return Ok(());
        }
        let hint = "this client has no content policy, and the upload was begun with one";
        Err(Error::detail(Code::ContentCheckFailed, hint).with_operation(&row.id))
    }

    /// The object is complete, so only the check is repeated, by the next call or by maintenance.
    async fn ask_again(&self, row: &Transfer, after_ms: i64) -> Result<()> {
        let mut next = row.clone();
        next.updated_at = self.now();
        next.next_at = next.updated_at + after_ms;
        next.last_error = Some(Code::ContentCheckFailed.as_str().to_owned());
        next.lease_owner = None;
        next.lease_until = 0;
        transact!(&self.db, tx => { Ok(tx.save_transfer(&next, row.state, row.fence).await?) })?;
        Ok(())
    }

    /// Asks the application about bytes that are not visible yet.
    pub(crate) async fn check_content(self: &Arc<Self>, call: &Call, row: Version) -> std::result::Result<(), Code> {
        let Some(policy) = &self.content_policy else {
            return Ok(());
        };
        let failed = |_| Code::ContentCheckFailed;
        let maps =
            serde_json::from_str(&row.metadata).and_then(|metadata| Ok((metadata, serde_json::from_str(&row.tags)?)));
        let (metadata, tags) = maps.map_err(failed)?;
        let (engine, reader, copy) = (self.clone(), call.clone(), row.clone());
        let candidate = ContentCandidate {
            key: row.logical_key.clone(),
            size: row.size as u64,
            content_type: row.content_type.clone(),
            sha256: row.sha256.clone(),
            metadata,
            tags,
            open: Box::new(move || {
                let (engine, reader, copy) = (engine.clone(), reader.clone(), copy.clone());
                Box::pin(async move { engine.open_candidate(&reader, &copy).await })
            }),
        };
        let asked = AssertUnwindSafe(async { policy.check(&candidate).await }).catch_unwind();
        match tokio::time::timeout_at(call.deadline, asked).await {
            Ok(Ok(Ok(true))) => Ok(()),
            Ok(Ok(Ok(false))) => Err(Code::ContentRejected),
            _ => Err(Code::ContentCheckFailed),
        }
    }

    /// Makes the object visible if nobody else changed the key since the admission.
    async fn publish(self: &Arc<Self>, call: &Call, row: &Transfer) -> Result<Receipt> {
        let newest = self.current();
        let now = self.now();
        // What the last run of the transaction did, in case the answer to its COMMIT is lost.
        let mut attempted = None;
        let result = transact!(&self.db, tx => {
            let published = self.publish_in(&mut tx, call, &newest, row, now).await;
            if let Ok(Published::Done(done)) = &published {
                attempted = Some(done.clone());
            }
            published
        });
        let published = match result {
            Ok(published) => published,
            // The evidence is stored: either it is published, or recovery will do it.
            Err(failed) => {
                let found = self.db.read_transfer(call.namespace(), &row.id).await;
                match (found, attempted) {
                    // Under the same lease nobody else can have done it.
                    (Ok(Some(found)), Some(done)) if found.state == State::Committed && found.fence == row.fence => {
                        Published::Done(done)
                    }
                    (Ok(Some(found)), _) if found.state == State::Committed => Published::Moved(Some(Box::new(found))),
                    _ => return Err(self.uncertain(row, failed.error)),
                }
            }
        };
        self.checkpoint("after-publication").await;
        let refuse = |code: Code| Error::new(code).with_operation(&row.id);
        match published {
            Published::Done(done) => {
                let Publication { receipt, cleanups, replaced } = *done;
                let facts = || Facts { revision: Some(receipt.revision), ..Facts::of(row) };
                self.emit(published_event(call, replaced), facts());
                if matches!(row.kind, Kind::Direct | Kind::Multipart) {
                    self.emit("upload.completed", facts());
                }
                self.clean_now(call, &cleanups).await;
                Ok(receipt)
            }
            Published::Superseded => Err(refuse(Code::Conflict)),
            Published::Refused(reason) => {
                let reasons = [(row.provider_id.clone(), reason.to_owned())].into();
                Err(refuse(Code::NoEligibleProvider).with_reasons(reasons))
            }
            Published::Moved(found) => {
                let receipt = found
                    .filter(|found| found.state == State::Committed)
                    .and_then(|found| Receipt::from_stored(found.result.as_deref()?));
                match receipt {
                    Some(mut receipt) => {
                        receipt.replayed = false;
                        Ok(receipt)
                    }
                    None => Err(refuse(Code::InProgress)),
                }
            }
        }
    }

    async fn publish_in(
        &self,
        tx: &mut Tx,
        call: &Call,
        newest: &Live,
        row: &Transfer,
        now: i64,
    ) -> std::result::Result<Published, Fail> {
        let live: &Live = &call.live;
        tx.lock_gates(&self.gates(live, row), now).await?;
        let route = tx.route(&row.namespace, &row.key).await?;
        let stored = tx.transfer(&row.namespace, &row.id).await?;
        if stored.as_ref().is_none_or(|stored| stored.state != State::Verifying || stored.fence != row.fence) {
            return Ok(Published::Moved(stored.map(Box::new)));
        }
        let features = self.check_writable(tx, &row.namespace).await?;
        let mut others = match features.has("replicas") {
            true => tx.written_by(&row.namespace, &row.id).await?,
            false => Vec::new(),
        };
        others.retain(|copy| copy.target_fp != row.target_fp);

        let mut next = row.clone();
        next.lease_owner = None;
        next.lease_until = 0;
        next.next_at = now + TERMINAL_KEEP_MS;
        next.updated_at = now;

        // The newest configuration may be stricter than the one at admission.
        let mut refused = self.refused_now(tx, newest, &row.provider_id, &row.target_fp, now).await?;
        for copy in &others {
            if refused.is_none() {
                refused = self.refused_now(tx, newest, &copy.provider_id, &copy.target_fp, now).await?;
            }
        }

        let base = route.as_ref().map_or(0, |route| route.revision);
        // A row of kind `copy` can also be a further copy of a stored generation, made by a job
        // that ended here. The job makes it again.
        let exists = row.kind == Kind::Copy
            && (route.as_ref().is_some_and(|route| route.generation == row.generation)
                || features.has("versions") && records::version(tx, &row.namespace, &row.generation).await?.is_some());
        let mut superseded = exists || base != row.base_revision;
        let revision = base + 1;
        let fresh = Route {
            namespace: row.namespace.clone(),
            key: row.key.clone(),
            live: true,
            revision,
            generation: row.generation.clone(),
            provider_id: row.provider_id.clone(),
            target_fp: row.target_fp.clone(),
            physical_key: row.physical_key.clone(),
            provider_version: row.provider_version.clone(),
            managed: true,
            size: row.size,
            stored_size: row.stored_size,
            sha256: row.sha256.clone(),
            etag: row.etag.clone(),
            content_type: row.content_type.clone(),
            metadata: row.metadata.clone(),
            tags: row.tags.clone(),
            transform: row.transform.clone(),
            copies: 1 + others.len() as i64,
            policy_revision: row.policy_revision.clone(),
            created_at: route.as_ref().map_or(now, |route| match route.live {
                true => route.created_at,
                false => now,
            }),
            updated_at: now,
        };
        let mut ledger = Ledger::default();
        let replaced = route.as_ref().is_some_and(|route| route.live);
        let mut cleanups = Vec::new();
        if !superseded && refused.is_none() {
            let mut copies = Vec::new();
            if !others.is_empty() {
                copies.push(copy_of(tx, live, &Version::of(&fresh), now).await?);
                for copy in &others {
                    let held = copy.held()?;
                    ledger.unreserve(&held);
                    ledger.commit(&held);
                    copies.push(Replica {
                        state: records::HEALTHY.to_owned(),
                        transfer_id: None,
                        updated_at: now,
                        ..copy.clone()
                    });
                }
            }
            let installed =
                self.install(tx, live, &features, &fresh, route.as_ref(), &copies, &mut ledger, now).await?;
            match installed {
                Some(retired) => cleanups = retired,
                None => superseded = true,
            }
        }

        let outcome = if superseded {
            next.state = State::Superseded;
            next.last_error = Some(Code::Conflict.as_str().to_owned());
            Published::Superseded
        } else if let Some(reason) = refused {
            next.state = State::Aborted;
            next.last_error = Some(Code::NoEligibleProvider.as_str().to_owned());
            Published::Refused(reason)
        } else {
            let wanted = live.snap.policy.copies;
            let deferred = wanted.saturating_sub(1 + others.len());
            if deferred > 0 {
                self.want_copies(tx, &features, &Version::of(&fresh), wanted, now).await?;
            }
            let receipt = Receipt {
                key: row.key.clone(),
                generation: row.generation.clone(),
                revision,
                provider_id: row.provider_id.clone(),
                operation_id: row.id.clone(),
                size: row.size as u64,
                stored_size: row.stored_size as u64,
                content_type: row.content_type.clone(),
                etag: row.etag.clone(),
                sha256: row.sha256.clone(),
                copies: 1 + others.len() as u32,
                deferred: deferred as u32,
                replayed: false,
            };
            next.state = State::Committed;
            next.last_error = None;
            next.result = Some(receipt.stored());
            ledger.unreserve(&row.charges);
            ledger.commit(&occupancy(scope_of(live, row), row.stored_size));
            if let Some(staging) = staging_cleanup(live, row, now) {
                ledger.commit(&staging.charges);
                tx.insert_transfer(&staging).await?;
                cleanups.push(staging);
            }
            tx.apply(ledger, now).await?;
            next.charges.clear();
            Published::Done(Box::new(Publication { receipt, cleanups, replaced }))
        };
        if !matches!(outcome, Published::Done(_)) {
            let left = Leaving::new(Spent::Assumed, Residue::Present);
            self.leave(tx, live, &mut next, &left, now).await?;
        }
        if !tx.save_transfer(&next, State::Verifying, row.fence).await? {
            return Err(Error::new(Code::InProgress).into());
        }
        if let Published::Done(done) = &outcome {
            let entry = Entry {
                event: Some(published_event(call, done.replaced)),
                action: Some(match row.kind {
                    Kind::Direct | Kind::Multipart => "complete",
                    Kind::Copy => "copy-destination",
                    _ => "write",
                }),
                key: Some(&row.key),
                revision: Some(revision),
                generation: Some(&row.generation),
                provider: Some(&row.provider_id),
                operation: Some(&row.id),
                bytes: Some(row.size),
                ..Entry::default()
            };
            self.journal(tx, call, &features, entry, now).await?;
        }
        Ok(outcome)
    }

    /// Why a target must not get another object now, by the newest configuration.
    async fn refused_now(
        &self,
        tx: &mut Tx,
        newest: &Live,
        provider_id: &str,
        target_fp: &str,
        now: i64,
    ) -> std::result::Result<Option<&'static str>, Fail> {
        let target = newest.snap.recorded(provider_id, target_fp);
        let Some(target) = target else {
            return Ok(Some("DISABLED"));
        };
        Ok(match target.mode {
            ProviderMode::Disabled => Some("DISABLED"),
            ProviderMode::ReadOnly => Some("READ_ONLY"),
            ProviderMode::Cordoned => Some("CORDONED"),
            ProviderMode::Active => {
                let usage = occupancy_usage(tx, newest, &target.group, now).await?;
                over_occupancy(target, &usage).then_some("INSUFFICIENT_STORAGE")
            }
        })
    }

    /// Hands a direct upload back to the ticket holder. After a copy was sent the final key is
    /// not used again: the row gets a new one, and the old one a cleanup row.
    pub(crate) async fn return_ticket(
        &self,
        call: &Call,
        row: &Transfer,
        sent: &Sent,
        residue: Residue,
    ) -> Result<Transfer> {
        self.keep_ticket(call, row, Spent::Known(sent), residue, false).await
    }

    /// The same, but the caller goes on with the lease.
    pub(crate) async fn keep_ticket(
        &self,
        call: &Call,
        row: &Transfer,
        spent: Spent<'_>,
        residue: Residue,
        hold: bool,
    ) -> Result<Transfer> {
        let live = &call.live;
        let now = self.now();
        let (full, next) = transact!(&self.db, tx => {
            tx.lock_gates(&self.gates(live, row), now).await?;
            let mut next = row.clone();
            let mut ledger = Ledger::default();
            let target = live.snap.target(&row.provider_id);
            match spent {
                Spent::Known(sent) => {
                    if let Some(target) = target {
                        ledger.commit(&sent.charges(target, now));
                    }
                }
                // All that was reserved for whoever had the lease, the upload of the client too.
                Spent::Assumed => {
                    let requests = split_requests(&row.charges);
                    ledger.unreserve(&requests);
                    ledger.commit(&requests);
                    next.charges.retain(Charge::is_occupancy);
                }
            }
            let old = (residue != Residue::None).then(|| final_cleanup(live, row, residue, now));
            if let Some(old) = &old {
                // One more copy: the old one is committed, the new one stays reserved.
                ledger.commit(&old.charges);
            }
            tx.apply(ledger, now).await?;
            if let Some(old) = &old {
                tx.insert_transfer(old).await?;
                next.generation = random_id();
                let prefix = target.map(|target| target.managed_prefix.as_str());
                next.physical_key = published_key(prefix.unwrap_or_default(), &next.generation);
            }
            next.state = State::Issued;
            next.provider_version = None;
            next.etag = None;
            next.updated_at = now;
            if !hold {
                next.lease_owner = None;
                next.lease_until = 0;
                next.next_at = row.expires_at.unwrap_or(now) + TICKET_GRACE_MS;
            }
            let mut full = false;
            if old.is_some() && let Some(target) = target {
                let usage = occupancy_usage(&mut tx, live, &target.group, now).await?;
                full = over_occupancy(target, &usage);
            }
            if full {
                let left = Leaving::new(Spent::Assumed, Residue::None);
                self.leave(&mut tx, live, &mut next, &left, now).await?;
                next.state = State::Rejected;
                next.last_error = Some(Code::NoEligibleProvider.as_str().to_owned());
                next.lease_owner = None;
                next.lease_until = 0;
                next.next_at = now + TERMINAL_KEEP_MS;
            }
            if tx.save_transfer(&next, row.state, row.fence).await? {
                Ok((full, next))
            } else {
                Err(Error::new(Code::InProgress).into())
            }
        })
        .map_err(|failed| failed.error.with_operation(&row.id))?;
        if full {
            let reasons = [(row.provider_id.clone(), "INSUFFICIENT_STORAGE".to_owned())].into();
            return Err(Error::new(Code::NoEligibleProvider).with_operation(&row.id).with_reasons(reasons));
        }
        Ok(next)
    }
}

/// The event of a publication. A restored version says so.
fn published_event(call: &Call, replaced: bool) -> &'static str {
    match (call.restores, replaced) {
        (true, _) => "object.restored",
        (false, true) => "object.replaced",
        (false, false) => "object.created",
    }
}
