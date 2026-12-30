//! Uploads that go straight from a browser to the provider (SPEC section 11).

use super::admission::{Admitted, Draft, Wish};
use super::publish::{Evidence, Leaving, Placed, Residue, Spent, TICKET_GRACE_MS};
use crate::catalog::{Transfer, transact};
use crate::domain::config::Target;
use crate::domain::event::decimal;
use crate::domain::failure::Class;
use crate::domain::json::sha256_hex;
use crate::domain::limits::{Mode, Op};
use crate::domain::state::{Kind, Receipt, Repeat, State, take_lease, text};
use crate::domain::ticket;
use crate::engine::{Access, Call, Engine, Facts, Missed, Sent, provider_error, unsupported};
use crate::error::{Code, Error, Result};
use crate::health::Traffic;
use crate::ports::{Copied, CopyObject, ObjectHead, ProviderError, SignPut, Stored};
use futures_util::StreamExt;
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

/// Permission to upload one object, for a browser.
///
/// The URL works without credentials until `expires_at`: hand it only to the client that may
/// upload. `Debug` does not show it.
#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct UploadTicket {
    /// Id for `complete_upload` and `abort_upload`.
    pub upload_id: String,
    /// Always `PUT`.
    pub method: &'static str,
    /// Where to send the bytes.
    pub url: String,
    /// Headers the client must send exactly like this.
    pub headers: BTreeMap<String, String>,
    /// What the signature enforces besides the headers.
    pub signed_constraints: SignedConstraints,
    /// End of the ticket, ms since the epoch.
    pub expires_at: i64,
    /// Size of the upload.
    #[serde(serialize_with = "text")]
    pub max_bytes: u64,
}

/// What the signature of a ticket enforces.
#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct SignedConstraints {
    /// The exact length. A browser sets this header itself.
    #[serde(serialize_with = "text")]
    pub content_length: u64,
}

impl fmt::Debug for UploadTicket {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("UploadTicket")
            .field("upload_id", &self.upload_id)
            .field("url", &"(redacted)")
            .field("expires_at", &self.expires_at)
            .finish_non_exhaustive()
    }
}

/// What is known about an operation.
#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct TransferStatus {
    /// Id of the operation.
    pub operation_id: String,
    /// `put`, `direct`, `multipart`, `copy` or `cleanup`.
    pub kind: &'static str,
    /// Stored state, or `cleanup-pending` when it is over but bytes wait for deletion.
    pub status: &'static str,
    /// Stored state.
    pub state: &'static str,
    /// Logical key.
    pub key: String,
    /// Provider of the last attempt.
    pub provider_id: String,
    /// Size.
    #[serde(serialize_with = "text")]
    pub size: u64,
    /// Number of the attempt.
    pub attempt: i64,
    /// Stable code of the last failure.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
    /// Receipt of a committed operation.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub receipt: Option<Receipt>,
    /// End of the ticket.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<i64>,
    /// Bytes freed when the pending deletion is done.
    #[serde(serialize_with = "decimal", skip_serializing_if = "Option::is_none")]
    pub pending_bytes: Option<i64>,
    /// Start of the operation.
    pub created_at: i64,
    /// Last change.
    pub updated_at: i64,
}

/// How completing failed, and what has to happen to the row.
enum Stop {
    /// The ticket stays valid.
    Return(Error),
    /// The upload is over.
    Reject(Error),
}

/// An object under its final key that was looked at.
pub(crate) struct Found {
    pub target: Arc<Target>,
    pub stored: Stored,
    pub sha256: Option<String>,
}

impl Evidence {
    /// Evidence of a write to one target that stored the bytes as they are.
    pub(crate) fn of_one(row: &Transfer, found: Found, sent: Sent) -> Self {
        Evidence {
            copies: vec![Placed { target: found.target, sent, outcome: Ok(found.stored), may_arrive: false }],
            sha256: found.sha256,
            stored_size: row.stored_size,
            transform: None,
        }
    }
}

impl Engine {
    pub(crate) async fn presign_put(
        self: &Arc<Self>,
        access: &Option<Arc<Access>>,
        wish: Wish,
        expires_in: Option<Duration>,
    ) -> Result<UploadTicket> {
        let call = self.begin(access)?;
        let draft = Draft::new(Kind::Direct, Mode::Direct, wish)?;
        let wanted = expires_in.unwrap_or(call.snap().ticket_ttl).as_secs();
        if wanted == 0 {
            return Err(Error::argument("expiresIn"));
        }
        self.authorize(&call, "presign-write", Some(&draft.key)).await?;
        self.check_single(&call.live, "put")?;
        for _ in 0..3 {
            let admitted = match self.earlier(&call, &draft).await? {
                None => self.admit(&call, &draft).await?,
                Some(row) => match self.verdict(&draft, &row) {
                    Repeat::Fail(code) => return Err(Error::new(code).with_operation(&row.id)),
                    Repeat::SignAgain => return self.sign_again(&call, &row).await,
                    Repeat::TakeOver | Repeat::Replay => match self.recover(&call, &row).await? {
                        Some(row) if row.state == State::Retryable => self.admit_again(&call, &draft, &row).await?,
                        // Evidence was stored: the upload is being finished.
                        Some(row) => {
                            self.conclude(&call, &row, None).await?;
                            return Err(Error::new(Code::Conflict).with_operation(&row.id));
                        }
                        None => None,
                    },
                },
            };
            if let Some(admitted) = admitted {
                self.checkpoint("after-admission").await;
                return self.issue(&call, admitted, wanted).await;
            }
        }
        Err(Error::new(Code::InProgress))
    }

    async fn issue(&self, call: &Call, admitted: Admitted, wanted: u64) -> Result<UploadTicket> {
        let Admitted { transfer, targets } = admitted;
        let target = targets[0].clone();
        let now = self.now();
        let signed = async {
            let seconds = self.validity(call, &target, wanted, now).await?;
            let expires_at = now + i64::from(seconds) * 1000;
            let ticket = self.sign_ticket(call, &transfer, &target, seconds, expires_at, now).await?;
            Ok((ticket, expires_at))
        };
        let (ticket, expires_at) = match signed.await {
            Ok(signed) => signed,
            Err(error) => {
                let error: Error = error;
                let state = match transfer.idem_key {
                    Some(_) => State::Retryable,
                    None => State::Aborted,
                };
                let none = Sent::default();
                let left = Leaving::new(Spent::Known(&none), Residue::None);
                let _ = self.end(call, &transfer, state, error.code(), left).await;
                return Err(error.with_operation(&transfer.id));
            }
        };
        let mut next = transfer.clone();
        next.state = State::Issued;
        next.expires_at = Some(expires_at);
        next.next_at = expires_at + TICKET_GRACE_MS;
        next.last_error = self.check_mark();
        next.lease_owner = None;
        next.lease_until = 0;
        next.updated_at = now;
        let saved = transact!(&self.db, tx => {
            Ok(tx.save_transfer(&next, State::Reserved, transfer.fence).await?)
        });
        match saved {
            Ok(true) => {
                self.emit("upload.issued", Facts::of(&next));
                Ok(ticket)
            }
            Ok(false) => Err(Error::new(Code::InProgress).with_operation(&transfer.id)),
            Err(failed) => Err(failed.error.with_operation(&transfer.id)),
        }
    }

    async fn sign_again(&self, call: &Call, row: &Transfer) -> Result<UploadTicket> {
        let route_lost = || Error::new(Code::RouteUnavailable).with_operation(&row.id);
        let target = call.snap().recorded(&row.provider_id, &row.target_fp).ok_or_else(route_lost)?;
        let now = self.now();
        let expires_at = row.expires_at.unwrap_or(now);
        let left = u64::try_from((expires_at - now) / 1000).unwrap_or(0);
        if left == 0 {
            return Err(Error::new(Code::Expired).with_operation(&row.id));
        }
        let seconds = self.validity(call, target, left, now).await?;
        self.sign_ticket(call, row, target, seconds, expires_at, now).await
    }

    /// Seconds a signature can be valid.
    pub(crate) async fn validity(&self, call: &Call, target: &Target, wanted: u64, now: i64) -> Result<u32> {
        let backend = call.live.backend(target)?;
        let signer = backend.signer.as_ref().ok_or_else(|| unsupported(target, "presignGet"))?;
        let end = tokio::time::timeout_at(call.deadline, signer.credentials_end())
            .await
            .map_err(|_| Error::new(Code::Timeout))?
            .map_err(|error| provider_error(error, target))?;
        let most = u64::from(target.max_presign_seconds.unwrap_or(604_800));
        let mut seconds = wanted.min(call.snap().max_ttl.as_secs()).min(most);
        if let Some(end) = end {
            seconds = seconds.min(u64::try_from((end - now) / 1000).unwrap_or(0));
        }
        match u32::try_from(seconds) {
            Ok(seconds) if seconds > 0 => Ok(seconds),
            // The credentials have ended.
            _ => Err(Error::new(Code::ProviderAuth).with_provider(&target.id).with_cause(Class::Auth)),
        }
    }

    async fn sign_ticket(
        &self,
        call: &Call,
        row: &Transfer,
        target: &Target,
        seconds: u32,
        expires_at: i64,
        now: i64,
    ) -> Result<UploadTicket> {
        let backend = call.live.backend(target)?;
        let signer = backend.signer.as_ref().ok_or_else(|| unsupported(target, "presignPut"))?;
        let mut headers = ticket::headers(
            target.has("signedHeadersEnforced"),
            target.has("checksumSha256"),
            &row.content_type,
            row.sha256.as_deref(),
        );
        let size = row.size as u64;
        headers.extend(signer.ticket_headers(size));
        let sign = signer.sign_put(SignPut {
            key: row.staging_key.clone().unwrap_or_default(),
            size,
            headers: headers.clone(),
            now,
            expires_in: seconds,
        });
        let url = tokio::time::timeout_at(call.deadline, sign)
            .await
            .map_err(|_| Error::new(Code::Timeout))?
            .map_err(|error| provider_error(error, target))?;
        Ok(UploadTicket {
            upload_id: row.id.clone(),
            method: "PUT",
            url,
            headers,
            signed_constraints: SignedConstraints { content_length: size },
            expires_at,
            max_bytes: size,
        })
    }

    /// Loads a row by id for a caller, with the authorization that belongs to ids.
    pub(crate) async fn by_id(&self, call: &Call, id: &str, action: &'static str) -> Result<Transfer> {
        let row = self.db.read_transfer(call.namespace(), id).await?;
        let key = row.as_ref().map(|row| row.key.as_str());
        self.authorize(call, action, key).await?;
        row.ok_or_else(|| Error::new(Code::NotFound))
    }

    async fn upload(
        &self,
        call: &Call,
        id: &str,
        caller_scope: Option<&str>,
        action: &'static str,
    ) -> Result<Transfer> {
        let row = self.by_id(call, id, action).await?;
        if row.kind != Kind::Direct || row.caller_scope != caller_scope.map(sha256_hex) {
            return Err(Error::new(Code::NotFound));
        }
        Ok(row)
    }

    pub(crate) async fn complete_upload(
        self: &Arc<Self>,
        access: &Option<Arc<Access>>,
        id: &str,
        caller_scope: Option<&str>,
    ) -> Result<Receipt> {
        let call = self.begin(access)?;
        let row = self.upload(&call, id, caller_scope, "complete").await?;
        let fail = |code: Code| Err(Error::new(code).with_operation(id));
        match row.state {
            State::Committed => {
                let receipt = row.result.as_deref().and_then(Receipt::from_stored);
                return receipt.ok_or_else(|| Error::new(Code::CatalogUnavailable));
            }
            State::Expired => return fail(Code::Expired),
            State::Issued => {}
            State::Verifying => {
                return match self.recover(&call, &row).await? {
                    Some(row) => self.conclude(&call, &row, Some("complete")).await,
                    None => fail(Code::InProgress),
                };
            }
            state if state.is_terminal() => return fail(Code::Conflict),
            _ => return fail(Code::NotUploaded),
        }
        if self.now() > row.expires_at.unwrap_or(0) + TICKET_GRACE_MS {
            return match self.expire(&call, &row).await? {
                true => fail(Code::Expired),
                false => fail(Code::InProgress),
            };
        }
        self.can_check(&row)?;
        let mut row = self.lease_ticket(&call, &row).await?;
        self.checkpoint("after-lease").await;

        let mut sent = Sent::default();
        // The upload itself was sent by the client. It is counted once.
        if row.charges.iter().any(|charge| !charge.is_occupancy()) {
            sent.add(Op::Put);
            sent.ingress = row.size;
        }
        let client_put = sent.clone();
        let mut residue = Residue::None;
        let promoted = self.promote(&call, &mut row, &mut sent, &mut residue).await;
        let evidence = match promoted {
            Ok(evidence) => evidence,
            // The row ended already: there is no room for another copy.
            Err(Stop::Return(error)) if error.code() == Code::NoEligibleProvider => {
                return Err(error.with_operation(id));
            }
            Err(Stop::Return(error)) => {
                // What this call sent is counted now, the client's upload when the ticket ends.
                for (op, count) in &client_put.ops {
                    *sent.ops.entry(*op).or_insert(0) -= count;
                }
                sent.ingress -= client_put.ingress;
                self.return_ticket(&call, &row, &sent, residue).await?;
                return Err(error.with_operation(id));
            }
            Err(Stop::Reject(error)) => {
                let left = Leaving::new(Spent::Known(&sent), residue);
                self.end(&call, &row, State::Rejected, error.code(), left).await?;
                self.emit("upload.rejected", Facts { code: Some(error.code().as_str()), ..Facts::of(&row) });
                return Err(error.with_operation(id));
            }
        };
        let evidence = Evidence::of_one(&row, evidence, sent);
        self.store_evidence(&call, &mut row, evidence).await?;
        self.checkpoint("after-evidence").await;
        self.conclude(&call, &row, Some("complete")).await
    }

    /// Takes the lease of an issued row. A lease that ran out may have left a copy behind, so
    /// the row gets a new final key then.
    async fn lease_ticket(&self, call: &Call, seen: &Transfer) -> Result<Transfer> {
        let now = self.now();
        let busy = || Error::new(Code::InProgress).with_operation(&seen.id);
        let Some(fence) = take_lease(seen.lease_owner.is_some(), seen.lease_until, seen.fence, now) else {
            return Err(busy());
        };
        let mut next = seen.clone();
        next.fence = fence;
        next.lease_owner = Some(call.owner.clone());
        next.lease_until = call.lease_until();
        next.next_at = next.lease_until;
        next.updated_at = now;
        let leased = transact!(&self.db, tx => {
            let taken = tx.take_transfer(&next, seen, now).await?;
            self.check_writable(&mut tx, call.namespace()).await?;
            Ok(taken)
        })?;
        if !leased {
            return Err(busy());
        }
        if seen.lease_owner.is_some() {
            next = self.keep_ticket(call, &next, Spent::Assumed, Residue::MayArrive, true).await?;
        }
        Ok(next)
    }

    /// Checks the staged upload, copies it to the final key and checks the copy.
    async fn promote(
        &self,
        call: &Call,
        row: &mut Transfer,
        sent: &mut Sent,
        residue: &mut Residue,
    ) -> std::result::Result<Found, Stop> {
        let target = call
            .snap()
            .recorded(&row.provider_id, &row.target_fp)
            .cloned()
            .ok_or_else(|| Stop::Return(Error::new(Code::RouteUnavailable)))?;
        let staging = row.staging_key.clone().unwrap_or_default();
        let lost = |missed: Missed| Stop::Return(missed.into_error(&target));
        let wrong = || Stop::Reject(Error::new(Code::Integrity).with_provider(&target.id));
        let fits = |head: &ObjectHead, row: &Transfer| {
            head.size == row.size as u64 && head.content_type.as_ref() == Some(&row.content_type)
        };
        let mut stored = None;
        for _ in 0..2 {
            let staged = self.head_key(call, &target, &staging, None, sent).await.map_err(lost)?;
            let Some(staged) = staged else {
                return Err(Stop::Return(Error::new(Code::NotUploaded)));
            };
            if !fits(&staged, row) {
                return Err(wrong());
            }
            let etag = staged.etag.unwrap_or_default();
            match self.copy(call, &target, row, &staging, etag, sent, residue).await? {
                Copied::Done(copy) => {
                    stored = Some(copy);
                    break;
                }
                // Someone replaced the upload between the two requests: look again, once.
                Copied::SourceChanged => {}
            }
        }
        let Some(mut stored) = stored else {
            return Err(Stop::Return(Error::new(Code::Conflict).with_provider(&target.id)));
        };
        self.checkpoint("after-upload").await;
        let version = stored.version.clone();
        let copy = self.head_key(call, &target, &row.physical_key, version.as_deref(), sent).await.map_err(lost)?;
        let copy = copy.filter(|copy| fits(copy, row)).ok_or_else(wrong)?;
        stored.etag = copy.etag.or(stored.etag);
        stored.version = stored.version.or(copy.version);
        let sha256 = match (&row.sha256, copy.sha256) {
            (None, given) => given,
            (Some(declared), given) => {
                let found = match given {
                    Some(given) => given,
                    None => {
                        row.provider_version.clone_from(&stored.version);
                        self.hash(call, &target, row, sent).await.map_err(Stop::Return)?
                    }
                };
                if found != *declared {
                    return Err(wrong());
                }
                Some(found)
            }
        };
        Ok(Found { target, stored, sha256 })
    }

    #[allow(clippy::too_many_arguments)]
    async fn copy(
        &self,
        call: &Call,
        target: &Target,
        row: &mut Transfer,
        staging: &str,
        etag: String,
        sent: &mut Sent,
        residue: &mut Residue,
    ) -> std::result::Result<Copied, Stop> {
        let backend = call.live.backend(target).map_err(Stop::Return)?;
        let copier = backend.copier.as_ref().ok_or_else(|| Stop::Return(unsupported(target, "copyIfMatch")))?;
        let mut attempt = 0;
        loop {
            sent.add(Op::Copy);
            *residue = Residue::MayArrive;
            let copy = copier.copy(CopyObject {
                from: staging.to_owned(),
                to: row.physical_key.clone(),
                if_match: etag.clone(),
                content_type: row.content_type.clone(),
                replace_tags: target.has("tagging"),
            });
            let missed = match self.request_quiet(call, target, Op::Copy, Traffic::Write, copy).await {
                Ok(Copied::SourceChanged) => {
                    *residue = Residue::Present;
                    return Ok(Copied::SourceChanged);
                }
                Ok(done) => {
                    *residue = Residue::Present;
                    return Ok(done);
                }
                Err(missed) => missed,
            };
            let unknown = match &missed {
                Missed::Deadline => true,
                Missed::Failed(error) => error.class == Class::Transient,
            };
            if !unknown {
                *residue = Residue::Present;
            } else if let Missed::Failed(_) = &missed
                && let Ok(Some(head)) = self.head_key(call, target, &row.physical_key, None, sent).await
                && head.size == row.size as u64
            {
                // Only this copy writes the key, and only from the ETag that was checked.
                *residue = Residue::Present;
                return Ok(Copied::Done(Stored { etag: head.etag, version: head.version }));
            }
            attempt += 1;
            let again = match &missed {
                Missed::Failed(error) => {
                    matches!(error.class, Class::Connect | Class::Transient | Class::Throttled)
                        && attempt < call.snap().retry.write_attempts_per_target
                }
                Missed::Deadline => false,
            };
            if !again {
                return Err(Stop::Return(missed.into_error(target)));
            }
            let wait = match &missed {
                Missed::Failed(error) => error.retry_after_ms,
                Missed::Deadline => None,
            };
            self.pause(call, attempt, wait).await.map_err(|error| Stop::Return(error.with_provider(&target.id)))?;
            if *residue == Residue::MayArrive {
                // No final key is ever written twice.
                *row = self
                    .keep_ticket(call, row, Spent::Known(&Sent::default()), *residue, true)
                    .await
                    .map_err(Stop::Return)?;
                *residue = Residue::None;
            }
        }
    }

    /// Reads the final copy and hashes it.
    pub(crate) async fn hash(&self, call: &Call, target: &Target, row: &Transfer, sent: &mut Sent) -> Result<String> {
        let backend = call.live.backend(target)?;
        let reader = backend.reader.as_ref().ok_or_else(|| unsupported(target, "get"))?;
        let mut attempt = 0;
        loop {
            sent.add(Op::Get);
            sent.egress += row.stored_size;
            let progress = std::sync::atomic::AtomicU64::new(0);
            let count = &progress;
            let read = async {
                let mut opened = reader.get(&row.physical_key, row.provider_version.as_deref(), None).await?;
                let mut hash = Sha256::new();
                while let Some(chunk) = opened.body.next().await {
                    hash.update(chunk?);
                    count.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
                Ok::<_, ProviderError>(crate::domain::json::hex(&hash.finalize()))
            };
            let seen = || count.load(std::sync::atomic::Ordering::Relaxed);
            match self.request(call, target, Op::Get, Traffic::Read, seen, read).await {
                Ok(hash) => return Ok(hash),
                Err(missed) => {
                    attempt += 1;
                    let again = self.read_again(call, missed, attempt).await;
                    again.map_err(|missed| missed.into_error(target))?;
                }
            }
        }
    }

    /// Ends a ticket whose time is over. `false` when someone else has the row.
    pub(crate) async fn expire(&self, call: &Call, row: &Transfer) -> Result<bool> {
        self.finish_ticket(call, row, State::Expired, Code::Expired).await
    }

    async fn finish_ticket(&self, call: &Call, row: &Transfer, state: State, code: Code) -> Result<bool> {
        let now = self.now();
        let had_owner = row.lease_owner.is_some();
        if take_lease(had_owner, row.lease_until, row.fence, now).is_none() {
            return Ok(false);
        }
        let mut sent = Sent::default();
        if row.charges.iter().any(|charge| !charge.is_occupancy()) {
            sent.add(Op::Put);
            sent.ingress = row.size;
        }
        // A lease that ran out may have sent a copy, and nobody knows what else.
        let left = Leaving::new(
            if had_owner { Spent::Assumed } else { Spent::Known(&sent) },
            if had_owner { Residue::MayArrive } else { Residue::None },
        );
        let live = &call.live;
        let done = transact!(&self.db, tx => {
            tx.lock_gates(&self.gates(live, row), now).await?;
            let mut next = row.clone();
            self.leave(&mut tx, live, &mut next, &left, now).await?;
            next.state = state;
            next.fence = row.fence + i64::from(had_owner);
            next.last_error = Some(code.as_str().to_owned());
            next.lease_owner = None;
            next.lease_until = 0;
            next.next_at = now + super::publish::TERMINAL_KEEP_MS;
            next.updated_at = now;
            let taken = tx.take_transfer(&next, row, now).await?;
            self.check_writable(&mut tx, call.namespace()).await?;
            if taken {
                Ok(true)
            } else {
                // Roll back: whoever has the row settles it.
                Err(Error::new(Code::InProgress).into())
            }
        });
        match done {
            Err(failed) if failed.error.code() == Code::InProgress => Ok(false),
            done => Ok(done?),
        }
    }

    pub(crate) async fn abort_upload(
        self: &Arc<Self>,
        access: &Option<Arc<Access>>,
        id: &str,
        caller_scope: Option<&str>,
    ) -> Result<()> {
        let call = self.begin(access)?;
        let fail = |code: Code| Err(Error::new(code).with_operation(id));
        for _ in 0..3 {
            let row = self.upload(&call, id, caller_scope, "abort").await?;
            match row.state {
                State::Committed => return fail(Code::Conflict),
                State::Issued => {
                    if self.finish_ticket(&call, &row, State::Aborted, Code::Conflict).await? {
                        self.emit("upload.aborted", Facts::of(&row));
                        return Ok(());
                    }
                    if row.lease_until > self.now() {
                        return fail(Code::InProgress);
                    }
                }
                // Nothing can be published any more.
                state if state.is_terminal() => return Ok(()),
                _ => return fail(Code::InProgress),
            }
        }
        fail(Code::InProgress)
    }

    pub(crate) async fn transfer_status(&self, access: &Option<Arc<Access>>, id: &str) -> Result<TransferStatus> {
        let call = self.begin(access)?;
        let row = self.by_id(&call, id, "read").await?;
        let pending = row.state.is_terminal() && self.db.has_pending_cleanup(&row).await?;
        Ok(TransferStatus {
            kind: row.kind.as_str(),
            status: if pending { "cleanup-pending" } else { row.state.as_str() },
            state: row.state.as_str(),
            provider_id: row.provider_id,
            size: row.size as u64,
            attempt: row.attempt,
            last_error: row.last_error,
            receipt: row.result.as_deref().and_then(Receipt::from_stored),
            expires_at: row.expires_at,
            pending_bytes: (row.state == State::Pending || pending).then_some(row.stored_size),
            created_at: row.created_at,
            updated_at: row.updated_at,
            operation_id: row.id,
            key: row.key,
        })
    }
}
