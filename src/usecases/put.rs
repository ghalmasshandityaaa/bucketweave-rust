//! Streamed uploads: attempts, reconciliation and idempotent repeats (SPEC sections 7 and 9).

use super::admission::{Admitted, Among, Draft, Wish};
use super::publish::{Evidence, Leaving, Placed, Residue, Spent};
use super::sealing::Payload;
use crate::body::{Body, Digests, Fault, Meter, tee};
use crate::catalog::{Replica, Transfer, transact};
use crate::domain::config::{Policy, Target};
use crate::domain::failure::{Class, retry_wait};
use crate::domain::limits::{Mode, Op};
use crate::domain::names::published_key;
use crate::domain::state::{Earlier, Kind, Receipt, Repeat, State, repeat, take_lease};
use crate::engine::{Access, Call, Engine, Missed, SHARED, Sent, provider_error, unsupported};
use crate::error::{Code, Error, Result};
use crate::health::Traffic;
use crate::ports::{Copied, CopyObject, ObjectHead, ProviderError, PutObject, Stored, UploadStream};
use futures_util::StreamExt;
use futures_util::future::{Either, join_all, select};
use std::collections::{BTreeMap, BTreeSet};
use std::pin::pin;
use std::sync::Arc;

/// Where the bytes of a write come from.
#[derive(Clone, Copy)]
pub(crate) enum Way<'a> {
    /// Content of the application, to be sealed when that is configured.
    Body(&'a Body),
    /// Stored bytes as they are, for one more copy of the same generation. There is no other
    /// identity to move to.
    Raw(&'a Body),
    /// These copies, each on its own target.
    Native(&'a [Replica]),
}

impl Way<'_> {
    fn is_replayable(&self, payload: Option<&Payload>) -> bool {
        match self {
            Way::Body(body) | Way::Raw(body) => {
                body.is_replayable() || payload.is_some_and(|payload| payload.is_spooled())
            }
            Way::Native(_) => true,
        }
    }
}

/// What a single request at one target led to.
enum Tried {
    /// With the SHA-256 of the content, when it is known.
    Stored(Stored, Option<String>),
    /// It failed, and what it left is known.
    Failed(Failure),
    /// The content is unusable; no other attempt can help.
    Broken(Fault),
    /// The object that was to be copied is not the one that was looked at.
    SourceChanged,
    /// Not even a HEAD was answered.
    Uncertain(ProviderError),
    OutOfTime,
}

struct Failure {
    error: ProviderError,
    /// The bytes at the key are not the ones that were sent: the key is given up.
    wrong_bytes: bool,
    /// The caller's checksum does not match the content.
    callers_fault: bool,
}

impl Failure {
    fn new(error: ProviderError) -> Self {
        Failure { error, wrong_bytes: false, callers_fault: false }
    }

    fn mismatch() -> Self {
        Failure { wrong_bytes: true, ..Failure::new(ProviderError::new(Class::Integrity)) }
    }
}

/// One copy of a generation, while its bytes are being sent.
struct Place {
    target: Arc<Target>,
    key: String,
    sent: Sent,
    residue: Residue,
    stored: Option<Stored>,
    /// Given up: the write goes on without this copy.
    lost: bool,
}

/// A generation at its targets.
struct Identity {
    row: Transfer,
    places: Vec<Place>,
    payload: Option<Payload>,
    sha256: Option<String>,
}

impl Identity {
    fn new(admitted: Admitted) -> Self {
        let generation = &admitted.transfer.generation;
        let place = |target: Arc<Target>| Place {
            key: published_key(&target.managed_prefix, generation),
            target,
            sent: Sent::default(),
            residue: Residue::None,
            stored: None,
            lost: false,
        };
        Identity {
            places: admitted.targets.into_iter().map(place).collect(),
            row: admitted.transfer,
            payload: None,
            sha256: None,
        }
    }

    fn leaving(&self) -> Leaving<'_> {
        let used = self.places[1..].iter().filter(|place| !place.sent.ops.is_empty());
        Leaving {
            spent: Spent::Known(&self.places[0].sent),
            residue: self.places[0].residue,
            others: used.map(|place| (place.target.fp.as_str(), (&place.sent, place.residue))).collect(),
        }
    }

    /// Whether the write still succeeds with one more copy missing.
    fn can_lose_one(&self, policy: &Policy) -> bool {
        let left = self.places.iter().filter(|place| !place.lost).count();
        policy.allow_deferred && left > policy.min_writes.max(1)
    }

    fn evidence(self) -> (Transfer, Evidence) {
        let stored_size = self.payload.as_ref().map_or(self.row.stored_size, |payload| payload.stored_size);
        let evidence = Evidence {
            copies: self
                .places
                .into_iter()
                .map(|place| Placed {
                    target: place.target,
                    sent: place.sent,
                    may_arrive: place.residue == Residue::MayArrive,
                    outcome: place.stored.ok_or(place.residue),
                })
                .collect(),
            sha256: self.sha256,
            stored_size,
            transform: match self.payload {
                Some(payload) => payload.transform.or(self.row.transform.clone()),
                None => self.row.transform.clone(),
            },
        };
        (self.row, evidence)
    }
}

pub(crate) fn plain_etag(etag: &str) -> &str {
    etag.trim_start_matches("W/").trim_matches('"')
}

impl Engine {
    pub(crate) async fn put(
        self: &Arc<Self>,
        access: &Option<Arc<Access>>,
        body: Body,
        mut wish: Wish,
    ) -> Result<Receipt> {
        let call = self.begin(access)?;
        wish.size = body.size().ok_or_else(|| Error::new(Code::LengthRequired))?;
        let draft = Draft::new(Kind::Put, Mode::Stream, wish)?;
        self.authorize(&call, "write", Some(&draft.key)).await?;
        self.write(&call, draft, Way::Body(&body), Some("write")).await
    }

    /// Uploads and publishes, or goes on with what an earlier call with the same token left. The
    /// caller has authorised it; `action` is asked for again before the publication.
    pub(crate) async fn write(
        self: &Arc<Self>,
        call: &Call,
        mut draft: Draft,
        way: Way<'_>,
        action: Option<&'static str>,
    ) -> Result<Receipt> {
        if let Way::Body(_) = way {
            draft.stored_size = self.upper_bound(draft.size);
        }
        let draft = &draft;
        // Another call with the same token can be faster between two steps; then look again.
        for _ in 0..3 {
            let admitted = match self.earlier(call, draft).await? {
                None => self.admit(call, draft).await?,
                Some(row) => match self.verdict(draft, &row) {
                    Repeat::Replay => {
                        let receipt = row.result.as_deref().and_then(Receipt::from_stored);
                        return receipt.ok_or_else(|| Error::new(Code::CatalogUnavailable));
                    }
                    Repeat::Fail(code) => return Err(Error::new(code).with_operation(&row.id)),
                    Repeat::TakeOver | Repeat::SignAgain => match self.recover(call, &row).await? {
                        None => None,
                        Some(row) if row.state == State::Verifying => {
                            return self.conclude(call, &row, action).await;
                        }
                        Some(row) => self.admit_again(call, draft, &row).await?,
                    },
                },
            };
            if let Some(admitted) = admitted {
                self.checkpoint("after-admission").await;
                let (mut row, evidence) = Box::pin(self.send(call, draft, way, admitted)).await?;
                self.store_evidence(call, &mut row, evidence).await?;
                self.checkpoint("after-evidence").await;
                return self.conclude(call, &row, action).await;
            }
        }
        Err(Error::new(Code::InProgress))
    }

    /// The operation an idempotency token stands for.
    pub(crate) async fn earlier(&self, call: &Call, draft: &Draft) -> Result<Option<Transfer>> {
        match &draft.token {
            Some(token) => self.db.transfer_by_token(call.namespace(), &token.key).await,
            None => Ok(None),
        }
    }

    pub(crate) fn verdict(&self, draft: &Draft, row: &Transfer) -> Repeat {
        let same_caller = row.caller_scope == draft.caller_scope;
        self.verdict_of(draft.token.as_ref().map(|token| &token.fingerprint).filter(|_| same_caller), row)
    }

    pub(crate) fn verdict_of(&self, fingerprint: Option<&String>, row: &Transfer) -> Repeat {
        let earlier = Earlier {
            kind: row.kind,
            same_request: row.idem_fp.as_ref() == fingerprint,
            state: row.state,
            lease_until: row.lease_until,
            expires_at: row.expires_at,
            last_error: row.last_error.as_deref(),
        };
        repeat(&earlier, self.now())
    }

    /// Takes over a row whose holder is gone. A row with evidence comes back leased, to be
    /// published; any other one is cleaned up and comes back `retryable`, or ends `aborted`
    /// when it has no token. `None` when someone else was faster.
    pub(crate) async fn recover(&self, call: &Call, seen: &Transfer) -> Result<Option<Transfer>> {
        let live = &call.live;
        let now = self.now();
        let recovered = transact!(&self.db, tx => {
            tx.lock_gates(&self.gates(live, seen), now).await?;
            let Some(row) = tx.transfer(&seen.namespace, &seen.id).await? else {
                return Ok(None);
            };
            self.check_writable(&mut tx, call.namespace()).await?;
            let open = matches!(
                row.state,
                State::Reserved | State::Transmitting | State::Uncertain | State::Verifying
                    | State::Retryable
            );
            let fence = take_lease(row.lease_owner.is_some(), row.lease_until, row.fence, now);
            let (true, Some(fence)) = (open, fence) else {
                return Ok(None);
            };
            let mut next = row.clone();
            next.fence = fence;
            next.updated_at = now;
            match row.state {
                State::Retryable => return Ok(Some(row)),
                State::Verifying => {
                    next.lease_owner = Some(call.owner.clone());
                    next.lease_until = call.lease_until();
                    next.next_at = next.lease_until;
                }
                _ => {
                    // Nobody knows what was sent: assume all of it, and that it may still land.
                    // Only a row that never got to `transmitting` is known to have sent nothing.
                    let unsent = row.state == State::Reserved;
                    let nothing = Sent::default();
                    let left = Leaving::new(
                        if unsent { Spent::Known(&nothing) } else { Spent::Assumed },
                        if unsent { Residue::None } else { Residue::MayArrive },
                    );
                    self.leave(&mut tx, live, &mut next, &left, now).await?;
                    next.lease_owner = None;
                    next.lease_until = 0;
                    if row.idem_key.is_some() {
                        next.state = State::Retryable;
                        next.next_at = row.created_at + crate::domain::limits::DAY_MS;
                    } else {
                        next.state = State::Aborted;
                        next.next_at = now + super::publish::TERMINAL_KEEP_MS;
                    }
                    next.last_error = Some(
                        row.last_error.clone().unwrap_or_else(|| Code::Timeout.as_str().into()),
                    );
                }
            }
            if tx.take_transfer(&next, &row, now).await? {
                Ok(Some(next))
            } else {
                Ok(None)
            }
        })?;
        Ok(recovered)
    }

    /// Moves a row of this call to another state.
    async fn step(&self, row: &mut Transfer, state: State) -> Result<()> {
        let mut next = row.clone();
        next.state = state;
        next.updated_at = self.now();
        let saved = transact!(&self.db, tx => {
            Ok(tx.save_transfer(&next, row.state, row.fence).await?)
        });
        match saved {
            Ok(true) => {
                *row = next;
                Ok(())
            }
            Ok(false) => Err(Error::new(Code::InProgress).with_operation(&row.id)),
            Err(failed) => Err(failed.error.with_operation(&row.id)),
        }
    }

    /// Sends the bytes, on other targets too, until enough copies are stored or the budget is
    /// spent. After an error the row has ended, or can be taken over.
    pub(crate) async fn send(
        &self,
        call: &Call,
        draft: &Draft,
        way: Way<'_>,
        admitted: Admitted,
    ) -> Result<(Transfer, Evidence)> {
        let mut it = Identity::new(admitted);
        let budget = call.snap().retry;
        let policy = &call.snap().policy;
        let mut failures = 0;
        let mut per_target: BTreeMap<String, u32> = BTreeMap::new();
        let mut shunned: BTreeSet<String> = BTreeSet::new();
        loop {
            if it.payload.is_none() {
                let payload = match way {
                    Way::Body(body) => self.payload(call, body, &it.row).await.map(Some),
                    Way::Raw(body) => Ok(Some(Payload::plain(body.clone(), it.row.stored_size))),
                    Way::Native(_) => Ok(None),
                };
                match payload {
                    Ok(payload) => it.payload = payload,
                    Err(error) => return Err(self.give_up(call, &it, error).await),
                }
            }
            if it.row.state == State::Reserved {
                self.step(&mut it.row, State::Transmitting).await?;
            }
            // A body that can be read only once goes to all targets at the same time.
            let once = it.payload.as_ref().is_some_and(Payload::is_for_one_reading);
            let at_once = once && it.places.len() > 1;
            let next = match at_once {
                true => self.send_at_once(call, draft, way, &mut it).await?,
                false => it.places.iter().position(|place| place.stored.is_none() && !place.lost).map(|at| (at, None)),
            };
            let Some((at, failed)) = next else {
                self.checkpoint("after-upload").await;
                return Ok(it.evidence());
            };
            let target = it.places[at].target.clone();
            let tried = match (failed, way) {
                (Some(failure), _) => Ok(Tried::Failed(failure)),
                (None, Way::Native(sources)) => self.try_copy(call, draft, sources, &it.row, &mut it.places[at]).await,
                (None, _) => self.try_put(call, draft, &mut it, at).await,
            };
            let failure = match tried {
                Ok(Tried::Stored(stored, sha256)) => {
                    it.places[at].residue = it.places[at].residue.max(Residue::Present);
                    if it.sha256.is_some() && it.sha256 != sha256 {
                        // The source gave other bytes than for the copy before.
                        return Err(self.give_up(call, &it, broken(Fault::Length)).await);
                    }
                    it.places[at].stored = Some(stored);
                    it.sha256 = sha256;
                    continue;
                }
                Ok(Tried::Uncertain(error)) => {
                    it.places[at].residue = Residue::MayArrive;
                    if it.can_lose_one(policy) {
                        it.places[at].lost = true;
                        continue;
                    }
                    if let Way::Raw(_) = way {
                        // Unlike a write of the application, this can simply be done again.
                        return Err(self.give_up(call, &it, provider_error(error, &target)).await);
                    }
                    return Err(self.leave_uncertain(&it, &target, error).await);
                }
                Ok(Tried::Broken(fault)) => return Err(self.give_up(call, &it, broken(fault)).await),
                Ok(Tried::SourceChanged) => {
                    let error = Error::detail(Code::Conflict, "the source was changed or deleted meanwhile");
                    return Err(self.give_up(call, &it, error).await);
                }
                Ok(Tried::OutOfTime) => {
                    it.places[at].residue = Residue::MayArrive;
                    let error = Error::new(Code::Timeout).with_provider(&target.id);
                    return Err(self.give_up(call, &it, error).await);
                }
                Ok(Tried::Failed(failure)) => failure,
                // The backend cannot be used at all.
                Err(error) => return Err(self.give_up(call, &it, error).await),
            };

            failures += 1;
            let here = per_target.entry(target.id.clone()).or_default();
            *here += 1;
            let here = *here;
            let class = failure.error.class;
            let wrong_bytes = failure.wrong_bytes;
            if wrong_bytes {
                it.places[at].residue = it.places[at].residue.max(Residue::Present);
            }
            if class == Class::Quota {
                self.suspend(call, &target).await?;
                let members = call.snap().targets.iter().filter(|t| t.group == target.group);
                shunned.extend(members.map(|t| t.id.clone()));
            }
            let spare = !at_once && it.can_lose_one(policy);
            let hopeless =
                matches!(class, Class::Auth | Class::Invalid | Class::Missing) || failures >= budget.write_attempts;
            let again_here = here < budget.write_attempts_per_target && class != Class::Quota;
            if spare && !failure.callers_fault && (hopeless || !again_here) {
                it.places[at].lost = true;
                continue;
            }
            if hopeless || failure.callers_fault {
                return Err(self.give_up(call, &it, provider_error(failure.error, &target)).await);
            }
            if !way.is_replayable(it.payload.as_ref()) {
                let error = Error::new(Code::ReplayRequired)
                    .with_provider(&target.id)
                    .with_cause(class)
                    .with_native(failure.error.native);
                return Err(self.give_up(call, &it, error).await);
            }

            if !again_here {
                shunned.insert(target.id.clone());
            }
            let may_move = !matches!(way, Way::Raw(_));
            let base = Some(it.row.base_revision);
            // A target that names a time to wait is left alone while another one can take over.
            let asked_to_wait = class == Class::Throttled && failure.error.retry_after_ms.is_some();
            let mut moved = None;
            if asked_to_wait && !spare || !again_here {
                let mut without = shunned.clone();
                without.insert(target.id.clone());
                let among = Among { without, base, ..Among::default() };
                if may_move {
                    moved = match self.move_on(call, draft, &it.row, &it.leaving(), &among).await {
                        Ok(admitted) => Some(admitted),
                        Err(error) if error.code() == Code::NoEligibleProvider => None,
                        Err(error) => return Err(self.give_up(call, &it, error).await),
                    };
                }
                if moved.is_none() && !again_here {
                    return Err(self.give_up(call, &it, provider_error(failure.error, &target)).await);
                }
            }
            if moved.is_none() {
                if let Err(error) = self.pause(call, failures, failure.error.retry_after_ms).await {
                    let error = error.with_provider(&target.id).with_cause(class);
                    return Err(self.give_up(call, &it, error).await);
                }
                // The same bytes to the same key: the identity stays. A source that is opened again
                // may give others, and those must not be sealed with the same key.
                if !wrong_bytes && !(once && it.payload.as_ref().is_some_and(|payload| payload.transform.is_some())) {
                    continue;
                }
                let among = match it.places.len() {
                    1 => Among { only: Some(&target.id), base, ..Among::default() },
                    _ => Among { without: shunned.clone(), base, ..Among::default() },
                };
                if may_move {
                    moved = self.move_on(call, draft, &it.row, &it.leaving(), &among).await.ok();
                }
            }
            match moved {
                Some(admitted) => it = Identity::new(admitted),
                None => return Err(self.give_up(call, &it, provider_error(failure.error, &target)).await),
            }
        }
    }

    /// Sends one reading of the body to all targets. None of them can be served again: a failure
    /// that is returned needs another identity.
    async fn send_at_once(
        &self,
        call: &Call,
        draft: &Draft,
        way: Way<'_>,
        it: &mut Identity,
    ) -> Result<Option<(usize, Option<Failure>)>> {
        let policy = &call.snap().policy;
        let payload = it.payload.take();
        let result = match &payload {
            Some(payload) => self.fan_out(call, draft, payload, it).await,
            None => return Ok(None),
        };
        it.payload = payload;
        let tried = match result {
            Ok(tried) => tried,
            Err(error) => return Err(self.give_up(call, it, error).await),
        };
        // First what every target has now: bytes that nobody noted would be deleted without having
        // been counted.
        for (place, tried) in it.places.iter_mut().zip(&tried) {
            match tried {
                Tried::Stored(stored, sha256) => {
                    place.residue = place.residue.max(Residue::Present);
                    place.stored = Some(stored.clone());
                    it.sha256.clone_from(sha256);
                }
                Tried::Failed(Failure { wrong_bytes: true, .. }) => place.residue = place.residue.max(Residue::Present),
                _ => {}
            }
        }
        for (at, tried) in tried.into_iter().enumerate() {
            let target = it.places[at].target.clone();
            let error = match tried {
                Tried::Stored(..) => continue,
                Tried::Broken(fault) => broken(fault),
                Tried::OutOfTime => Error::new(Code::Timeout).with_provider(&target.id),
                Tried::Uncertain(_) if !it.can_lose_one(policy) => {
                    let Tried::Uncertain(error) = tried else { continue };
                    return Err(self.leave_uncertain(it, &target, error).await);
                }
                Tried::Failed(failure) if failure.callers_fault => provider_error(failure.error, &target),
                Tried::Failed(Failure { error, .. }) => {
                    if it.can_lose_one(policy) {
                        it.places[at].lost = true;
                        continue;
                    }
                    if way.is_replayable(it.payload.as_ref()) {
                        return Ok(Some((at, Some(Failure::new(error)))));
                    }
                    Error::new(Code::ReplayRequired)
                        .with_provider(&target.id)
                        .with_cause(error.class)
                        .with_native(error.native)
                }
                Tried::Uncertain(_) | Tried::SourceChanged => {
                    it.places[at].lost = true;
                    continue;
                }
            };
            return Err(self.give_up(call, it, error).await);
        }
        Ok(None)
    }

    async fn fan_out(&self, call: &Call, draft: &Draft, payload: &Payload, it: &mut Identity) -> Result<Vec<Tried>> {
        let with_md5 = it.places.iter().any(|place| place.target.has("etagMd5"));
        let (stream, meter) = payload.body.metered(payload.stored_size as u64, with_md5);
        let patience = call.snap().timeouts.attempt_idle / 2;
        let (pump, streams) = tee(stream, it.places.len(), patience);
        let row = &it.row;
        let mut puts = Vec::new();
        for (place, stream) in it.places.iter_mut().zip(streams) {
            puts.push(self.put_object(call, row, payload.stored_size, place, stream, &meter));
        }
        // A source that never goes on must not hold up the end of the uploads.
        let answers = match select(pin!(join_all(puts)), pin!(pump)).await {
            Either::Left((answers, _)) => answers,
            Either::Right(((), puts)) => puts.await,
        };
        if let Some(fault) = meter.take_fault() {
            it.places.iter_mut().for_each(|place| place.residue = Residue::MayArrive);
            return Ok(vec![Tried::Broken(fault)]);
        }
        let mut tried = Vec::new();
        for (place, answer) in it.places.iter_mut().zip(answers) {
            let digests = meter.digests();
            tried.push(self.judge(call, draft, payload, place, answer?, digests).await);
        }
        Ok(tried)
    }

    /// Waits before the next attempt. Fails when that does not fit in the time left.
    pub(crate) async fn pause(&self, call: &Call, attempts: u32, retry_after: Option<u64>) -> Result<()> {
        let retry_after = retry_after.map(|ms| i64::try_from(ms).unwrap_or(i64::MAX));
        let unit = self.random.unit();
        match retry_wait(attempts - 1, unit, retry_after, call.remaining_ms()) {
            Ok(delay) => {
                self.sleep(delay).await;
                Ok(())
            }
            Err(ms) => Err(Error::new(Code::Throttled).with_retry_after(u64::try_from(ms).ok())),
        }
    }

    /// Ends the operation and returns the error for the caller. If the catalog is away, the
    /// row stays for the recovery.
    async fn give_up(&self, call: &Call, it: &Identity, error: Error) -> Error {
        let state = match it.row.idem_key {
            Some(_) => State::Retryable,
            None => State::Aborted,
        };
        let _ = self.end(call, &it.row, state, error.code(), it.leaving()).await;
        error.with_operation(&it.row.id)
    }

    /// Keeps the reservation, settles the requests and lets the lease go.
    async fn leave_uncertain(&self, it: &Identity, target: &Target, error: ProviderError) -> Error {
        let now = self.now();
        let row = &it.row;
        let mut next = row.clone();
        next.state = State::Uncertain;
        next.last_error = Some(Code::Uncertain.as_str().to_owned());
        next.lease_owner = None;
        next.lease_until = 0;
        next.next_at = now;
        next.updated_at = now;
        next.charges.retain(|charge| charge.is_occupancy());
        // Further copies keep all that they hold; whoever takes the row over settles them.
        let spent = it.places[0].sent.charges(&it.places[0].target, now);
        // If this fails the lease runs out and the recovery does the same.
        let _ = transact!(&self.db, tx => {
            tx.lock_gates(&super::publish::scopes(row), now).await?;
            let mut ledger = crate::catalog::Ledger::default();
            ledger.unreserve(&row.charges);
            ledger.reserve(&next.charges);
            ledger.commit(&spent);
            tx.apply(ledger, now).await?;
            if tx.save_transfer(&next, row.state, row.fence).await? {
                Ok(())
            } else {
                Err(Error::new(Code::InProgress).into())
            }
        });
        self.uncertain(row, provider_error(error, target))
    }

    /// Sends one PUT. The outer error means that the target cannot be used at all.
    async fn put_object(
        &self,
        call: &Call,
        row: &Transfer,
        size: i64,
        place: &mut Place,
        body: UploadStream,
        meter: &Meter,
    ) -> Result<std::result::Result<Stored, Missed>> {
        let target = &place.target;
        let backend = call.live.backend(target)?;
        let writer = backend.writer.as_ref().ok_or_else(|| unsupported(target, "put"))?;
        if !target.has("etagMd5") && backend.inspector.is_none() {
            // The upload could never be checked.
            return Err(unsupported(target, "head"));
        }
        #[cfg(all(feature = "fs", unix))]
        if target.driver == "fs" && crate::fs::is_missing(target).await && !self.db.holds_anything(&target.fp).await? {
            crate::fs::make_root(target).await;
        }
        place.sent.add(Op::Put);
        place.sent.ingress += size;
        let object =
            PutObject { key: place.key.clone(), size: size as u64, content_type: row.content_type.clone(), body };
        Ok(self.request_body(call, target, Op::Put, meter, writer.put(object)).await)
    }

    /// One PUT and what is needed to know its outcome.
    async fn try_put(&self, call: &Call, draft: &Draft, it: &mut Identity, at: usize) -> Result<Tried> {
        let Identity { row, places, payload: Some(payload), .. } = it else {
            return Err(Error::new(Code::ReplayRequired));
        };
        let place = &mut places[at];
        let size = payload.stored_size;
        let (mut stream, meter) = payload.body.metered(size as u64, place.target.has("etagMd5"));
        if size == 0 {
            // HTTP clients do not read an empty body, but the source has to be checked.
            let empty = tokio::time::timeout_at(call.deadline, stream.next()).await;
            if empty.is_err() {
                return Ok(Tried::OutOfTime);
            }
            if let Some(fault) = meter.take_fault() {
                return Ok(Tried::Broken(fault));
            }
        }
        let answer = self.put_object(call, row, size, place, stream, &meter).await?;
        if let Some(fault) = meter.take_fault() {
            // The provider got at most a part, under a length it does not match.
            if meter.started() {
                place.residue = Residue::MayArrive;
            }
            return Ok(Tried::Broken(fault));
        }
        Ok(self.judge(call, draft, payload, place, answer, meter.digests()).await)
    }

    /// Compares what was sent with what the provider says it has.
    async fn judge(
        &self,
        call: &Call,
        draft: &Draft,
        payload: &Payload,
        place: &mut Place,
        answer: std::result::Result<Stored, Missed>,
        digests: Option<Digests>,
    ) -> Tried {
        let target = place.target.clone();
        let etag_is_md5 = target.has("etagMd5");
        let size = payload.stored_size as u64;
        let accept = |stored: Stored, digests: Digests| {
            // The bytes are there; the last question is whether they are the ones announced.
            let sha256 = payload.sha256(digests.sha256);
            if draft.sha256.as_ref().is_some_and(|hash| *hash != sha256) {
                return Tried::Failed(Failure { callers_fault: true, ..Failure::mismatch() });
            }
            Tried::Stored(stored, Some(sha256))
        };
        match answer {
            Err(Missed::Deadline) => {
                place.residue = Residue::MayArrive;
                Tried::OutOfTime
            }
            Err(Missed::Failed(error)) if error.class == Class::Transient => {
                place.residue = Residue::MayArrive;
                match self.head_key(call, &target, &place.key, None, &mut place.sent).await {
                    Err(Missed::Deadline) => Tried::OutOfTime,
                    Err(Missed::Failed(blind)) => Tried::Uncertain(blind),
                    Ok(None) => Tried::Failed(Failure::new(error)),
                    Ok(Some(head)) => {
                        let same = digests.filter(|digests| matches(&head, size, digests, etag_is_md5));
                        match same {
                            Some(digests) => accept(Stored { etag: head.etag, version: head.version }, digests),
                            None => Tried::Failed(Failure { wrong_bytes: true, ..Failure::new(error) }),
                        }
                    }
                }
            }
            Err(Missed::Failed(error)) => Tried::Failed(Failure::new(error)),
            Ok(stored) => {
                let Some(digests) = digests else {
                    // Acknowledged before the body was read to its end.
                    return Tried::Failed(Failure::mismatch());
                };
                if etag_is_md5 {
                    let etag = stored.etag.as_deref().map(plain_etag);
                    if etag != digests.md5.as_deref() {
                        return Tried::Failed(Failure::mismatch());
                    }
                    return accept(stored, digests);
                }
                match self.head_key(call, &target, &place.key, None, &mut place.sent).await {
                    Err(Missed::Deadline) => Tried::OutOfTime,
                    Err(Missed::Failed(blind)) => {
                        place.residue = Residue::MayArrive;
                        Tried::Uncertain(blind)
                    }
                    Ok(Some(head)) if head.size == size => accept(stored, digests),
                    Ok(_) => Tried::Failed(Failure::mismatch()),
                }
            }
        }
    }

    /// Asks the provider to copy from an object on the same target, and looks at the copy.
    async fn try_copy(
        &self,
        call: &Call,
        draft: &Draft,
        sources: &[Replica],
        row: &Transfer,
        place: &mut Place,
    ) -> Result<Tried> {
        let target = place.target.clone();
        let backend = call.live.backend(&target)?;
        let copier = backend.copier.as_ref().ok_or_else(|| unsupported(&target, "copy"))?;
        let source = sources.iter().find(|copy| copy.target_fp == target.fp);
        let source = source.ok_or_else(|| Error::new(Code::RouteUnavailable).with_provider(&target.id))?;
        place.sent.add(Op::Copy);
        let copy = copier.copy(CopyObject {
            from: source.physical_key.clone(),
            to: place.key.clone(),
            if_match: source.etag.clone().unwrap_or_default(),
            content_type: row.content_type.clone(),
            replace_tags: target.has("tagging"),
        });
        let failed = match self.request_quiet(call, &target, Op::Copy, Traffic::Write, copy).await {
            Ok(Copied::SourceChanged) => return Ok(Tried::SourceChanged),
            Ok(Copied::Done(stored)) => {
                place.residue = place.residue.max(Residue::Present);
                Ok(stored)
            }
            Err(Missed::Deadline) => return Ok(Tried::OutOfTime),
            Err(Missed::Failed(error)) if error.class == Class::Transient => {
                place.residue = Residue::MayArrive;
                Err(error)
            }
            Err(Missed::Failed(error)) => return Ok(Tried::Failed(Failure::new(error))),
        };
        // Only this operation writes the key, and only from the ETag that was looked up.
        Ok(match (self.head_key(call, &target, &place.key, None, &mut place.sent).await, failed) {
            (Err(Missed::Deadline), _) => Tried::OutOfTime,
            (Err(Missed::Failed(blind)), _) => {
                place.residue = Residue::MayArrive;
                Tried::Uncertain(blind)
            }
            (Ok(Some(head)), answer) if head.size == draft.stored_size as u64 => {
                let version = answer.ok().and_then(|stored| stored.version).or(head.version);
                Tried::Stored(Stored { etag: head.etag, version }, draft.sha256.clone())
            }
            (Ok(None), Err(error)) => Tried::Failed(Failure::new(error)),
            (Ok(_), _) => Tried::Failed(Failure::mismatch()),
        })
    }

    /// Stops writes to the whole billing group, in every process and namespace.
    async fn suspend(&self, call: &Call, target: &Target) -> Result<()> {
        let live = &call.live;
        let now = self.now();
        let windows = super::admission::window_ids(target.limits.iter(), now);
        let groups = [target.group.clone()].into();
        let rows = self.db.read_usage(&groups, &windows).await?;
        let usage = super::admission::sum_usage(live, &rows, now);
        // The metric that ran out is known when a limit of the configuration is reached.
        let (until, metric) = crate::domain::planner::suspension(target, &usage, now);
        let until = until.to_string();
        let mut names: Vec<_> = live
            .snap
            .targets
            .iter()
            .filter(|other| other.is_enabled() && other.group == target.group)
            .map(|other| super::admission::breaker_row(&other.fp))
            .collect();
        names.sort();
        transact!(&self.db, tx => {
            for name in &names {
                tx.put_cursor(SHARED, name, &until, now).await?;
            }
            Ok(())
        })?;
        self.emit(
            "quota.exhausted",
            crate::engine::Facts {
                provider: Some(&target.id),
                outcome: Some(metric),
                code: Some(Class::Quota.as_str()),
                ..Default::default()
            },
        );
        Ok(())
    }
}

fn matches(head: &ObjectHead, size: u64, digests: &Digests, etag_is_md5: bool) -> bool {
    head.size == size && (!etag_is_md5 || head.etag.as_deref().map(plain_etag) == digests.md5.as_deref())
}

/// The error of content that cannot be used.
pub(crate) fn broken(fault: Fault) -> Error {
    let (code, native) = match fault {
        Fault::Length => (Code::Integrity, None),
        Fault::Source(error) => (Code::ReplayRequired, Some(error)),
    };
    Error::detail(code, "body").with_native(native)
}
