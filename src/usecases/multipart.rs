//! Uploads in parts: a session that several processes can fill, also after a restart
//! (EXTENSIONS section 5).

use super::admission::{Admitted, Draft, Wish, check_key};
use super::direct::{Found, SignedConstraints};
use super::generations::generation_of;
use super::publish::{Evidence, Leaving, Residue, Spent, TERMINAL_KEEP_MS, TICKET_GRACE_MS, is_marked};
use crate::body::Body;
use crate::catalog::{Ledger, Part, Transfer, records, transact};
use crate::domain::config::Target;
use crate::domain::failure::Class;
use crate::domain::json::sha256_hex;
use crate::domain::limits::{Mode, Op};
use crate::domain::range::ByteRange;
use crate::domain::state::{Kind, Receipt, Repeat, State, take_lease, text};
use crate::domain::ticket;
use crate::engine::{Access, Call, Engine, Facts, Missed, Sent, provider_error, unsupported};
use crate::error::{Code, Error, Result};
use crate::health::Traffic;
use crate::ports::{Backend, CopyPart, Multipart, ProviderError, PutPart, SignPart, StoredPart};
use futures_util::StreamExt as _;
use serde::Serialize;
use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

const MIB: u64 = 1 << 20;
const SMALLEST_PART: u64 = 5 * MIB;
const LARGEST_PART: u64 = 5 << 30;
const MOST_PARTS: u64 = 10_000;
const USUAL_PART: u64 = 8 * MIB;
const SESSION: Duration = Duration::from_secs(86_400);

/// 8 MiB, or as many whole MiB as the number of parts asks for.
fn usual_part_size(size: u64) -> u64 {
    (size.div_ceil(MOST_PARTS * MIB) * MIB).max(USUAL_PART)
}

/// Options of [`Uploads::begin`].
#[derive(Clone, Debug, Default)]
pub struct MultipartOptions {
    /// Exact size of the whole object, at least 1.
    pub size: u64,
    /// Size of every part but the last, 5 MiB to 5 GiB. Default 8 MiB, or more for very large
    /// objects.
    pub part_size: Option<u64>,
    /// Default `application/octet-stream`.
    pub content_type: Option<String>,
    /// SHA-256 the content must have, as hex. It is read back when it is complete.
    pub sha256: Option<String>,
    /// How long the session is open. Default 24 hours, at most 7 days.
    pub expires_in: Option<Duration>,
    /// Who the session is for. Every later call needs the same value.
    pub caller_scope: Option<String>,
    /// Kept in the catalog.
    pub metadata: BTreeMap<String, String>,
    /// Kept in the catalog, and used by placement rules.
    pub tags: BTreeMap<String, String>,
    /// Fails with `CONFLICT` when the key exists.
    pub if_absent: bool,
    /// Fails with `CONFLICT` when the route has another revision.
    pub if_revision: Option<i64>,
    /// The same token and request give the same session.
    pub idempotency_token: Option<String>,
    /// Only these providers.
    pub providers: Option<Vec<String>>,
    /// Only providers with these labels.
    pub labels: BTreeMap<String, String>,
}

/// An open upload in parts.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct MultipartSession {
    /// Id for every later call.
    pub upload_id: String,
    /// Logical key.
    pub key: String,
    /// Size of the whole object.
    #[serde(serialize_with = "text")]
    pub size: u64,
    /// Size of every part but the last.
    #[serde(serialize_with = "text")]
    pub part_size: u64,
    /// How many parts that makes.
    pub part_count: u64,
    /// End of the session, ms since the epoch.
    pub expires_at: i64,
}

impl MultipartSession {
    fn of(row: &Transfer) -> Self {
        let part_size = row.part_size.unwrap_or(1).max(1) as u64;
        MultipartSession {
            upload_id: row.id.clone(),
            key: row.key.clone(),
            size: row.size as u64,
            part_size,
            part_count: part_count(row.size as u64, part_size),
            expires_at: row.expires_at.unwrap_or(0),
        }
    }
}

/// One part.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct PartInfo {
    /// 1 to 10000.
    pub part_number: u32,
    /// Size.
    #[serde(serialize_with = "text")]
    pub size: u64,
    /// Whether the provider has it. Else it was only signed.
    pub uploaded: bool,
    /// ETag of the provider.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub etag: Option<String>,
    /// SHA-256, when known.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sha256: Option<String>,
}

/// Permission to upload one part, for a browser. `Debug` does not show the URL.
#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct PartTicket {
    /// Number of the part, 1 to 10000.
    pub number: u32,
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
}

impl fmt::Debug for PartTicket {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PartTicket")
            .field("number", &self.number)
            .field("url", &"(redacted)")
            .field("expires_at", &self.expires_at)
            .finish_non_exhaustive()
    }
}

/// Options of [`Uploads::sign_part`].
#[derive(Clone, Debug, Default)]
pub struct SignPartOptions {
    /// The size, to have it checked: only the one that the session says is accepted.
    pub size: Option<u64>,
    /// SHA-256 the part must have, as hex.
    pub sha256: Option<String>,
    /// Validity. Default: the ticket time of the client.
    pub expires_in: Option<Duration>,
}

fn multipart<'a>(backend: &'a Backend, target: &Target) -> Result<&'a dyn Multipart> {
    backend.multipart.as_deref().ok_or_else(|| unsupported(target, "multipart"))
}

fn no_tags(etag: &str) -> &str {
    etag.trim_matches('"')
}

/// How completing failed: whether the session can go on.
type Checked<T> = std::result::Result<T, Error>;

impl Engine {
    async fn begin_session(
        self: &Arc<Self>,
        access: &Option<Arc<Access>>,
        key: &str,
        options: MultipartOptions,
    ) -> Result<MultipartSession> {
        let call = self.begin(access)?;
        let part_size = options.part_size.unwrap_or_else(|| usual_part_size(options.size));
        if !(SMALLEST_PART..=LARGEST_PART).contains(&part_size) || part_count(options.size, part_size) > MOST_PARTS {
            return Err(Error::argument("partSize"));
        }
        let time = options.expires_in.unwrap_or(SESSION).min(call.snap().max_ttl);
        if time.as_secs() == 0 {
            return Err(Error::argument("expiresIn"));
        }
        let draft = Draft::new(
            Kind::Multipart,
            Mode::Multipart,
            Wish {
                key: key.to_owned(),
                size: options.size,
                part_size: Some(part_size as i64),
                content_type: options.content_type,
                metadata: options.metadata,
                tags: options.tags,
                sha256: options.sha256,
                if_absent: options.if_absent,
                if_revision: options.if_revision,
                providers: options.providers,
                labels: options.labels,
                caller_scope: options.caller_scope,
                token: options.idempotency_token,
            },
        )?;
        self.authorize(&call, "write", Some(&draft.key)).await?;
        self.check_single(&call.live, "put")?;
        self.activate(&["parts"]).await?;
        for _ in 0..3 {
            let admitted = match self.earlier(&call, &draft).await? {
                None => self.admit(&call, &draft).await?,
                Some(row) => match self.verdict(&draft, &row) {
                    Repeat::Fail(code) => return Err(Error::new(code).with_operation(&row.id)),
                    Repeat::Replay => return Err(Error::new(Code::Conflict).with_operation(&row.id)),
                    Repeat::SignAgain => return Ok(MultipartSession::of(&row)),
                    Repeat::TakeOver => {
                        if row.state != State::Verifying {
                            self.abort_unknown(&call, &row).await?;
                        }
                        match self.recover(&call, &row).await? {
                            Some(row) if row.state == State::Retryable => self.admit_again(&call, &draft, &row).await?,
                            Some(row) => {
                                self.conclude(&call, &row, None).await?;
                                return Err(Error::new(Code::Conflict).with_operation(&row.id));
                            }
                            None => None,
                        }
                    }
                },
            };
            if let Some(admitted) = admitted {
                self.checkpoint("after-admission").await;
                return self.open_session(&call, admitted, time).await;
            }
        }
        Err(Error::new(Code::InProgress))
    }

    /// Creates the upload at the provider and stores its id.
    async fn open_session(&self, call: &Call, admitted: Admitted, time: Duration) -> Result<MultipartSession> {
        let Admitted { transfer, targets } = admitted;
        let target = &targets[0];
        let mut sent = Sent::default();
        let created = async {
            let backend = call.live.backend(target)?;
            let port = multipart(&backend, target)?;
            let mut attempt = 0;
            loop {
                sent.add(Op::MultipartBegin);
                attempt += 1;
                let begin = port.begin(&transfer.physical_key, &transfer.content_type);
                let missed = match self.request(call, target, Op::MultipartBegin, Traffic::Write, || 0, begin).await {
                    Ok(id) => return Ok(id),
                    Err(missed) => missed,
                };
                let again = attempt < call.snap().retry.write_attempts_per_target
                    && matches!(&missed, Missed::Failed(e) if matches!(e.class, Class::Connect | Class::Throttled));
                if !again {
                    return Err(missed.into_error(target));
                }
                let wait = match &missed {
                    Missed::Failed(error) => error.retry_after_ms,
                    Missed::Deadline => None,
                };
                self.pause(call, attempt, wait).await.map_err(|error| error.with_provider(&target.id))?;
            }
        };
        let id: Result<String> = created.await;
        let id = match id {
            Ok(id) => id,
            Err(error) => {
                let error: Error = error.with_operation(&transfer.id);
                let unknown = error.cause() == Some(Class::Transient) || error.code() == Code::Timeout;
                if !unknown {
                    let state = match transfer.idem_key {
                        Some(_) => State::Retryable,
                        None => State::Aborted,
                    };
                    let left = Leaving::new(Spent::Known(&sent), Residue::None);
                    let _ = self.end(call, &transfer, state, error.code(), left).await;
                }
                // Else the upload may exist, and nobody knows its id: the lease ends, and
                // maintenance looks for it.
                return Err(error);
            }
        };
        self.checkpoint("after-create").await;
        let now = self.now();
        let mut next = transfer.clone();
        next.state = State::Issued;
        next.remote_upload_id = Some(id);
        next.expires_at = Some(now + time.as_millis() as i64);
        next.next_at = now + time.as_millis() as i64 + TICKET_GRACE_MS;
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
                Ok(MultipartSession::of(&next))
            }
            Ok(false) => Err(Error::new(Code::InProgress).with_operation(&transfer.id)),
            Err(failed) => Err(failed.error.with_operation(&transfer.id)),
        }
    }

    /// Gives up the uploads that a crash between creating one and storing its id left behind.
    pub(crate) async fn abort_unknown(&self, call: &Call, row: &Transfer) -> Result<()> {
        let target = call.snap().recorded(&row.provider_id, &row.target_fp).filter(|target| target.has("multipart"));
        let Some(target) = target else { return Ok(()) };
        let backend = call.live.backend(target)?;
        let port = multipart(&backend, target)?;
        let mut sent = Sent::one(Op::List);
        let asked = async {
            let uploads =
                self.request(call, target, Op::List, Traffic::Delete, || 0, port.uploads(&row.physical_key)).await?;
            for id in uploads {
                sent.add(Op::MultipartAbort);
                let abort = port.abort(&row.physical_key, &id);
                self.request(call, target, Op::MultipartAbort, Traffic::Delete, || 0, abort).await?;
            }
            Ok(())
        };
        let result: std::result::Result<(), Missed> = asked.await;
        self.record(target, &sent).await?;
        result.map_err(|missed| missed.into_error(target).with_operation(&row.id))
    }

    /// The row of a session for a caller, whatever its state.
    async fn session(&self, call: &Call, id: &str, scope: Option<&str>, action: &'static str) -> Result<Transfer> {
        let row = self.by_id(call, id, action).await?;
        if row.kind != Kind::Multipart || row.caller_scope != scope.map(sha256_hex) {
            return Err(Error::new(Code::NotFound));
        }
        Ok(row)
    }

    fn target_of(&self, call: &Call, row: &Transfer) -> Result<Arc<Target>> {
        let target = call.snap().recorded(&row.provider_id, &row.target_fp).cloned();
        target.ok_or_else(|| Error::new(Code::RouteUnavailable).with_operation(&row.id).with_provider(&row.provider_id))
    }

    async fn open_row(
        &self,
        call: &Call,
        id: &str,
        scope: Option<&str>,
        action: &'static str,
    ) -> Result<(Transfer, Arc<Target>, String)> {
        let row = self.session(call, id, scope, action).await?;
        let over = row.state == State::Expired || row.expires_at.is_some_and(|at| self.now() > at);
        let upload = match (row.state, &row.remote_upload_id) {
            (State::Issued, Some(upload)) if !over => upload.clone(),
            _ => {
                let code = if over { Code::Expired } else { Code::Conflict };
                return Err(Error::detail(code, "the upload is not open any more").with_operation(id));
            }
        };
        let target = self.target_of(call, &row)?;
        Ok((row, target, upload))
    }

    /// Writes the row of a part unless the session has ended meanwhile. Returns whether it
    /// replaced another one.
    async fn store_part(&self, call: &Call, session: &Transfer, part: Part) -> Result<bool> {
        let now = self.now();
        Ok(transact!(&self.db, tx => {
            let row = tx.transfer(call.namespace(), &session.id).await?;
            self.check_writable(&mut tx, call.namespace()).await?;
            let refuse = |code: Code, why: &str| Err(Error::detail(code, why).with_operation(&session.id).into());
            match row {
                Some(row) if row.state != State::Issued => {
                    return refuse(Code::Conflict, "the upload is not open any more");
                }
                Some(row) if row.lease_until > now => {
                    return refuse(Code::InProgress, "the upload is being completed");
                }
                Some(_) => {}
                None => return refuse(Code::Conflict, "the upload is not open any more"),
            }
            if tx.save_row(&part).await? {
                return Ok(true);
            }
            tx.insert_row(&part).await?;
            Ok(false)
        })?)
    }

    fn part_row(
        &self,
        session: &Transfer,
        number: u32,
        size: u64,
        etag: Option<String>,
        sha256: Option<String>,
    ) -> Part {
        let now = self.now();
        Part {
            transfer_id: session.id.clone(),
            part_number: number.into(),
            size: size as i64,
            etag,
            sha256,
            created_at: now,
            updated_at: now,
        }
    }

    async fn sign_part(
        &self,
        call: &Call,
        (row, target, upload): (Transfer, Arc<Target>, String),
        number: u32,
        options: SignPartOptions,
    ) -> Result<PartTicket> {
        if !target.has("presignPut") {
            let hint = "capability presignPut; upload_part sends the bytes through this process";
            return Err(Error::detail(Code::Unsupported, hint).with_provider(&target.id));
        }
        let size = session_part(&row, number, options.size)?;
        if options.sha256.as_deref().is_some_and(|hash| ticket::checksum_base64(hash).is_none()) {
            return Err(Error::argument("sha256"));
        }
        let now = self.now();
        let left = ((row.expires_at.unwrap_or(now) - now) / 1000).max(1) as u64;
        let wanted = options.expires_in.unwrap_or(call.snap().ticket_ttl).as_secs().min(left);
        if wanted == 0 {
            return Err(Error::argument("expiresIn"));
        }
        let seconds = self.validity(call, &target, wanted, now).await?;
        let mut headers = ticket::headers(
            target.has("signedHeadersEnforced"),
            target.has("checksumSha256"),
            "",
            options.sha256.as_deref(),
        );
        headers.remove("content-type");
        let backend = call.live.backend(&target)?;
        let sign = multipart(&backend, &target)?.sign_part(SignPart {
            key: row.physical_key.clone(),
            upload_id: upload,
            number,
            size,
            headers: headers.clone(),
            now,
            expires_in: seconds,
        });
        let url = tokio::time::timeout_at(call.deadline, sign)
            .await
            .map_err(|_| Error::new(Code::Timeout))?
            .map_err(|error| provider_error(error, &target))?;
        let part = self.part_row(&row, number, size, None, options.sha256);
        if self.store_part(call, &row, part).await? {
            // The first upload of a part is counted with the session, a second one is not.
            let more = Sent { ingress: size as i64, ..Sent::one(Op::MultipartPart) };
            self.record(&target, &more).await?;
        }
        Ok(PartTicket {
            number,
            method: "PUT",
            url,
            headers,
            signed_constraints: SignedConstraints { content_length: size },
            expires_at: now + i64::from(seconds) * 1000,
        })
    }

    async fn upload_part(
        &self,
        call: &Call,
        (row, target, upload): (Transfer, Arc<Target>, String),
        number: u32,
        body: Body,
    ) -> Result<PartInfo> {
        let size = body.size().ok_or_else(|| Error::new(Code::LengthRequired))?;
        let size = session_part(&row, number, Some(size))?;
        let backend = call.live.backend(&target)?;
        let port = multipart(&backend, &target)?;
        let with_md5 = target.has("etagMd5");
        let mut sent = Sent::default();
        let mut attempt = 0;
        let stored = loop {
            attempt += 1;
            let (mut stream, meter) = body.metered(size, with_md5);
            // HTTP clients do not read an empty body, but the source has to be checked.
            if size == 0 && tokio::time::timeout_at(call.deadline, stream.next()).await.is_err() {
                break Err(Missed::Deadline.into_error(&target));
            }
            if let Some(fault) = meter.take_fault() {
                break Err(super::put::broken(fault));
            }
            sent.add(Op::MultipartPart);
            sent.ingress += size as i64;
            let put = port.put_part(PutPart {
                key: row.physical_key.clone(),
                upload_id: upload.clone(),
                number,
                size,
                body: stream,
            });
            let answer = self.request_body(call, &target, Op::MultipartPart, &meter, put).await;
            if let Some(fault) = meter.take_fault() {
                break Err(super::put::broken(fault));
            }
            let missed = match (answer, meter.digests()) {
                (Ok(etag), Some(digests)) if !with_md5 || Some(no_tags(&etag)) == digests.md5.as_deref() => {
                    break Ok((etag, digests.sha256));
                }
                (Ok(_), _) => Missed::Failed(ProviderError::new(Class::Integrity)),
                (Err(missed), _) => missed,
            };
            let class = match &missed {
                Missed::Failed(error) => Some((error.class, error.retry_after_ms)),
                Missed::Deadline => None,
            };
            let again = class.filter(|(class, _)| {
                matches!(class, Class::Connect | Class::Transient | Class::Throttled | Class::Integrity)
                    && body.is_replayable()
                    && attempt < call.snap().retry.write_attempts
            });
            let Some((_, wait)) = again else { break Err(missed.into_error(&target)) };
            if let Err(error) = self.pause(call, attempt, wait).await {
                break Err(error.with_provider(&target.id));
            }
        };
        let stored = match stored {
            Ok((etag, sha256)) => {
                // A part that arrives after `complete` began is refused here, and not in the object.
                let part = self.part_row(&row, number, size, Some(etag.clone()), Some(sha256.clone()));
                self.store_part(call, &row, part).await.map(|replaced| (etag, sha256, replaced))
            }
            Err(error) => Err(error.with_operation(&row.id)),
        };
        if matches!(stored, Ok((_, _, false))) {
            // One request and its bytes are counted with the session.
            sent.ops.entry(Op::MultipartPart).and_modify(|count| *count -= 1);
            sent.ingress -= size as i64;
        }
        self.record(&target, &sent).await?;
        let (etag, sha256, _) = stored?;
        Ok(PartInfo { part_number: number, size, uploaded: true, etag: Some(etag), sha256: Some(sha256) })
    }

    /// A part from an object that has a copy on the same target; its bytes stay there.
    async fn copy_part(
        &self,
        call: &Call,
        (row, target, upload): (Transfer, Arc<Target>, String),
        number: u32,
        source: &str,
        range: Option<ByteRange>,
    ) -> Result<PartInfo> {
        check_key(source).map_err(|_| Error::argument("source"))?;
        let range = range.map(ByteRange::check).transpose()?;
        self.authorize(call, "copy-source", Some(source)).await?;
        let route = self.live_route(call, source).await?;
        let features = self.features().await?;
        let found = generation_of(&mut &self.db, &call.live, &features, Some(route), source, None, self.now()).await?;
        let found = found.ok_or_else(|| Error::new(Code::NotFound))?;
        let copy = found.healthy().find(|copy| copy.target_fp == target.fp);
        let backend = call.live.backend(&target)?;
        let port = multipart(&backend, &target)?;
        let near = copy.filter(|_| found.holder.transform.is_none() && target.has("uploadPartCopy"));
        let Some((copy, etag)) = near.and_then(|copy| Some((copy, copy.etag.clone()?))) else {
            let hint = "it needs an unencrypted copy on the target of the upload; read it and use upload_part";
            return Err(Error::detail(Code::Unsupported, hint).with_operation(&row.id));
        };
        let whole = found.holder.size as u64;
        let (first, last) = range.unwrap_or(ByteRange::From(0)).resolve(whole)?;
        let size = session_part(&row, number, Some(last - first + 1))?;
        let mut sent = Sent::default();
        let mut attempt = 0;
        let answer = loop {
            attempt += 1;
            sent.add(Op::MultipartPart);
            let part = port.copy_part(CopyPart {
                key: row.physical_key.clone(),
                upload_id: upload.clone(),
                number,
                from: copy.physical_key.clone(),
                range: (first, last),
                if_match: etag.clone(),
            });
            match self.request_quiet(call, &target, Op::MultipartPart, Traffic::Write, part).await {
                Ok(Some(etag)) => break Ok(etag),
                Ok(None) => break Err(Error::detail(Code::Conflict, "the source was changed or deleted meanwhile")),
                Err(missed) => {
                    if let Err(missed) = self.read_again(call, missed, attempt).await {
                        break Err(missed.into_error(&target));
                    }
                }
            }
        };
        let stored = match answer {
            Ok(etag) => {
                let part = self.part_row(&row, number, size, Some(etag.clone()), None);
                self.store_part(call, &row, part).await.map(|replaced| (etag, replaced))
            }
            Err(error) => Err(error.with_operation(&row.id)),
        };
        if matches!(stored, Ok((_, false))) {
            sent.ops.entry(Op::MultipartPart).and_modify(|count| *count -= 1);
        }
        self.record(&target, &sent).await?;
        let (etag, _) = stored?;
        Ok(PartInfo { part_number: number, size, uploaded: true, etag: Some(etag), sha256: None })
    }

    /// The parts that the provider has. `None` when it has no such upload any more.
    async fn upstream(
        &self,
        call: &Call,
        target: &Target,
        key: &str,
        upload: &str,
        sent: &mut Sent,
    ) -> Result<Option<BTreeMap<u32, StoredPart>>> {
        let backend = call.live.backend(target)?;
        let port = multipart(&backend, target)?;
        let mut attempt = 0;
        loop {
            attempt += 1;
            sent.add(Op::List);
            match self.request(call, target, Op::List, Traffic::Read, || 0, port.parts(key, upload)).await {
                Ok(parts) => {
                    return Ok(parts.map(|parts| parts.into_iter().map(|part| (part.number, part)).collect()));
                }
                Err(missed) => {
                    let again = self.read_again(call, missed, attempt).await;
                    again.map_err(|missed| missed.into_error(target))?;
                }
            }
        }
    }

    async fn list_parts(
        &self,
        call: &Call,
        (row, target, upload): (Transfer, Arc<Target>, String),
    ) -> Result<Vec<PartInfo>> {
        let mut sent = Sent::default();
        let stored = self.upstream(call, &target, &row.physical_key, &upload, &mut sent).await;
        self.record(&target, &sent).await?;
        let mut stored = stored?.unwrap_or_default();
        let mut listed = Vec::new();
        for part in records::parts(&mut &self.db, &row.id).await? {
            let number = part.part_number as u32;
            listed.push(match stored.remove(&number) {
                Some(there) => PartInfo {
                    part_number: number,
                    size: there.size,
                    uploaded: true,
                    sha256: part.sha256.filter(|_| part.etag.as_deref().map(no_tags) == Some(no_tags(&there.etag))),
                    etag: Some(there.etag),
                },
                None => PartInfo {
                    part_number: number,
                    size: part.size as u64,
                    uploaded: false,
                    etag: None,
                    sha256: part.sha256,
                },
            });
        }
        listed.extend(stored.into_values().map(|there| PartInfo {
            part_number: there.number,
            size: there.size,
            uploaded: true,
            etag: Some(there.etag),
            sha256: None,
        }));
        listed.sort_by_key(|part| part.part_number);
        Ok(listed)
    }

    async fn complete_session(
        self: &Arc<Self>,
        access: &Option<Arc<Access>>,
        id: &str,
        scope: Option<&str>,
    ) -> Result<Receipt> {
        let call = self.begin(access)?;
        let row = self.session(&call, id, scope, "complete").await?;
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
            _ => return fail(Code::Conflict),
        }
        let now = self.now();
        if now > row.expires_at.unwrap_or(0) + TICKET_GRACE_MS {
            return fail(Code::Expired);
        }
        self.can_check(&row)?;
        let Some(fence) = take_lease(row.lease_owner.is_some(), row.lease_until, row.fence, now) else {
            return fail(Code::InProgress);
        };
        let mut leased = row.clone();
        leased.fence = fence;
        leased.lease_owner = Some(call.owner.clone());
        leased.lease_until = call.lease_until();
        leased.next_at = leased.lease_until;
        leased.updated_at = now;
        let taken = transact!(&self.db, tx => {
            tx.lock_gates(&super::publish::scopes(&row), now).await?;
            let taken = tx.take_transfer(&leased, &row, now).await?;
            self.check_writable(&mut tx, call.namespace()).await?;
            if row.lease_owner.is_some() {
                // Nobody knows how far the call went that had the lease: count all it may have sent.
                let mut dead = Sent::one(Op::List);
                dead.add(Op::MultipartComplete);
                dead.add(Op::Head);
                if row.sha256.is_some() {
                    dead.add(Op::Get);
                    dead.egress = row.size;
                }
                if let Some(target) = call.snap().recorded(&row.provider_id, &row.target_fp) {
                    let mut ledger = Ledger::default();
                    ledger.commit(&dead.charges(target, now));
                    tx.apply(ledger, now).await?;
                }
            }
            Ok(taken)
        })?;
        if !taken {
            return fail(Code::InProgress);
        }
        self.checkpoint("after-lease").await;
        let parts = records::parts(&mut &self.db, id).await?;
        // The requests before this call are counted with the session.
        let mut sent = session_sent(&parts);
        let before = sent.clone();
        match self.assemble(&call, &leased, &parts, &mut sent).await {
            Ok(found) => {
                self.checkpoint("after-upload").await;
                let evidence = Evidence::of_one(&leased, found, sent);
                self.store_evidence(&call, &mut leased, evidence).await?;
                self.checkpoint("after-evidence").await;
                self.conclude(&call, &leased, Some("complete")).await
            }
            Err(error) => {
                self.free_session(&leased, Some(error.code()), self.now()).await?;
                for (op, count) in &before.ops {
                    *sent.ops.entry(*op).or_insert(0) -= count;
                }
                sent.ingress = 0;
                let target = self.target_of(&call, &row)?;
                self.record(&target, &sent).await?;
                Err(error.with_operation(id))
            }
        }
    }

    /// Gives the lease back; the session stays open.
    async fn free_session(&self, row: &Transfer, error: Option<Code>, now: i64) -> Result<bool> {
        let mut next = row.clone();
        next.lease_owner = None;
        next.lease_until = 0;
        next.next_at = row.expires_at.unwrap_or(now) + TICKET_GRACE_MS;
        // Parts that are missing are no failure of the session.
        if !is_marked(row) && error != Some(Code::NotUploaded) {
            next.last_error = error.map(|code| code.as_str().to_owned());
        }
        next.updated_at = now;
        Ok(transact!(&self.db, tx => { Ok(tx.save_transfer(&next, State::Issued, row.fence).await?) })?)
    }

    /// Compares the parts, completes the upload and looks at the object.
    async fn assemble(&self, call: &Call, row: &Transfer, parts: &[Part], sent: &mut Sent) -> Checked<Found> {
        let target = self.target_of(call, row)?;
        let backend = call.live.backend(&target)?;
        let port = multipart(&backend, &target)?;
        let upload = row.remote_upload_id.as_deref().unwrap_or_default();
        let stored = self.upstream(call, &target, &row.physical_key, upload, sent).await?;
        let mut failed = None;
        let known = stored.is_some();
        if let Some(stored) = stored {
            let numbers = check_parts(row, parts, &stored)?;
            sent.add(Op::MultipartComplete);
            let complete = port.complete(&row.physical_key, upload, &numbers);
            failed = match self.request_quiet(call, &target, Op::MultipartComplete, Traffic::Write, complete).await {
                Ok(_) => None,
                Err(Missed::Deadline) => return Err(Missed::Deadline.into_error(&target)),
                Err(Missed::Failed(error)) if matches!(error.class, Class::Transient | Class::Missing) => Some(error),
                Err(missed) => return Err(missed.into_error(&target)),
            };
        }
        // Without an upload at the provider it was completed before, and the answer was lost.
        let head = self.head_key(call, &target, &row.physical_key, None, sent).await;
        let Some(head) = head.map_err(|missed| missed.into_error(&target))? else {
            return Err(match failed {
                Some(error) => provider_error(error, &target),
                None if known => Error::new(Code::ProviderUnavailable).with_provider(&target.id),
                None => Error::detail(Code::Conflict, "the provider does not have the upload any more"),
            });
        };
        let wrong = |what: &str| Error::detail(Code::Integrity, what).with_provider(&target.id);
        if head.size != row.size as u64 {
            return Err(wrong("the size differs from the declared one"));
        }
        let mut sha256 = head.sha256;
        if let Some(declared) = &row.sha256 {
            if sha256.is_none() {
                let mut found = row.clone();
                found.provider_version.clone_from(&head.version);
                sha256 = Some(self.hash(call, &target, &found, sent).await?);
            }
            if sha256.as_ref() != Some(declared) {
                return Err(wrong("sha256 differs from the declared one"));
            }
        }
        let stored = crate::ports::Stored { etag: head.etag, version: head.version };
        Ok(Found { target, stored, sha256 })
    }

    async fn abort_session(
        self: &Arc<Self>,
        access: &Option<Arc<Access>>,
        id: &str,
        scope: Option<&str>,
    ) -> Result<()> {
        let call = self.begin(access)?;
        for _ in 0..3 {
            let row = self.session(&call, id, scope, "abort").await?;
            match row.state {
                State::Committed => break,
                state if state.is_terminal() => return Ok(()),
                State::Issued | State::Verifying if row.lease_until <= self.now() => {
                    if self.close_session(&call, &row, State::Aborted, Code::Conflict).await? {
                        self.emit("upload.aborted", Facts::of(&row));
                        return Ok(());
                    }
                }
                _ => return Err(Error::new(Code::InProgress).with_operation(id)),
            }
        }
        Err(Error::new(Code::Conflict).with_operation(id))
    }

    /// For maintenance: a session that is over, or one whose `complete` crashed and that can
    /// still be completed.
    pub(crate) async fn expire_session(&self, call: &Call, row: &Transfer) -> Result<bool> {
        let now = self.now();
        if now >= row.expires_at.unwrap_or(0) + TICKET_GRACE_MS {
            return self.close_session(call, row, State::Expired, Code::Expired).await;
        }
        let mut next = row.clone();
        next.fence += i64::from(row.lease_owner.is_some());
        next.lease_owner = None;
        next.lease_until = 0;
        next.next_at = row.expires_at.unwrap_or(now) + TICKET_GRACE_MS;
        next.updated_at = now;
        Ok(transact!(&self.db, tx => {
            let taken = tx.take_transfer(&next, row, now).await?;
            self.check_writable(&mut tx, call.namespace()).await?;
            Ok(taken)
        })?)
    }

    /// Ends a session so that nothing of it can be published. Its parts go to a cleanup row, and
    /// count until the provider has confirmed that they are gone.
    async fn close_session(&self, call: &Call, row: &Transfer, state: State, code: Code) -> Result<bool> {
        let live = &call.live;
        let now = self.now();
        let had_owner = row.lease_owner.is_some();
        let Some(fence) = take_lease(had_owner, row.lease_until, row.fence, now) else {
            return Ok(false);
        };
        let done = transact!(&self.db, tx => {
            tx.lock_gates(&self.gates(live, row), now).await?;
            let mut next = row.clone();
            // With evidence the requests are settled already.
            let sent = match row.state {
                State::Issued => session_sent(&records::parts(&mut tx, &row.id).await?),
                _ => Sent::default(),
            };
            // Whoever had the lease may have sent a `complete` that is still on its way.
            let late = had_owner && row.state == State::Issued;
            let left = Leaving::new(
                if had_owner { Spent::Assumed } else { Spent::Known(&sent) },
                if late { Residue::MayArrive } else { Residue::Present },
            );
            let cleanups = self.leave(&mut tx, live, &mut next, &left, now).await?;
            next.state = state;
            next.fence = fence;
            next.last_error = Some(code.as_str().to_owned());
            next.lease_owner = None;
            next.lease_until = 0;
            next.next_at = now + TERMINAL_KEEP_MS;
            next.updated_at = now;
            let taken = tx.take_transfer(&next, row, now).await?;
            self.check_writable(&mut tx, call.namespace()).await?;
            match taken {
                true => Ok(cleanups),
                // Roll back: whoever has the row settles it.
                false => Err(Error::new(Code::InProgress).into()),
            }
        });
        match done {
            Ok(cleanups) => {
                self.clean_now(call, &cleanups).await;
                Ok(true)
            }
            Err(failed) if failed.error.code() == Code::InProgress => Ok(false),
            Err(failed) => Err(failed.error),
        }
    }
}

/// How many parts an object has. An empty one has an empty part.
pub(crate) fn part_count(size: u64, part_size: u64) -> u64 {
    size.div_ceil(part_size.max(1)).max(1)
}

/// The size of a part. No other is accepted, because some providers want them all equal.
pub(crate) fn part_size(size: u64, part_size: u64, number: u32, given: Option<u64>) -> Result<u64> {
    if number == 0 || u64::from(number) > part_count(size, part_size) {
        return Err(Error::argument("partNumber"));
    }
    let expected = part_size.min(size - part_size * u64::from(number - 1));
    match given.is_none_or(|given| given == expected) {
        true => Ok(expected),
        false => Err(Error::argument("size")),
    }
}

/// Fails with `NOT_UPLOADED` unless every part is among those that the provider has.
pub(crate) fn check_complete(size: u64, part_size: u64, is_there: impl Fn(u32) -> bool) -> Result<()> {
    match (1..=part_count(size, part_size) as u32).find(|number| !is_there(*number)) {
        Some(number) => Err(Error::detail(Code::NotUploaded, format!("part {number} is missing"))),
        None => Ok(()),
    }
}

fn session_part(row: &Transfer, number: u32, given: Option<u64>) -> Result<u64> {
    let (size, usual) = sizes(row);
    part_size(size, usual, number, given)
}

/// Size of the object and of its parts.
fn sizes(row: &Transfer) -> (u64, u64) {
    (row.size as u64, row.part_size.unwrap_or(1).max(1) as u64)
}

/// What a session sent before it is completed. Replaced parts were counted when they were sent.
fn session_sent(parts: &[Part]) -> Sent {
    let mut sent = Sent::one(Op::MultipartBegin);
    if !parts.is_empty() {
        sent.ops.insert(Op::MultipartPart, parts.len() as i64);
    }
    sent.ingress = parts.iter().map(|part| part.size).sum();
    sent
}

/// Compares the parts of the catalog with those of the provider, and gives what to complete with.
fn check_parts(row: &Transfer, known: &[Part], stored: &BTreeMap<u32, StoredPart>) -> Checked<Vec<(u32, String)>> {
    let (size, usual) = sizes(row);
    check_complete(size, usual, |number| {
        stored.contains_key(&number) && known.iter().any(|part| part.part_number == i64::from(number))
    })?;
    let mut numbers = Vec::with_capacity(known.len());
    for part in known {
        let number = part.part_number as u32;
        let wrong = |what: &str| Err(Error::detail(Code::Integrity, format!("part {number} {what}")));
        // A part that the session does not have can only be of a client that did not check it.
        let (Ok(size), Some(found)) = (part_size(size, usual, number, None), stored.get(&number)) else {
            return wrong("does not belong to the session");
        };
        if part.etag.as_deref().is_some_and(|etag| no_tags(etag) != no_tags(&found.etag)) {
            return wrong("was replaced behind the catalog; upload it again");
        }
        if found.size != size {
            return wrong("has another size than the session says");
        }
        numbers.push((number, found.etag.clone()));
    }
    Ok(numbers)
}

/// Uploads in parts, for large objects and for uploads that go on after a restart. Nothing is
/// visible before [`Uploads::complete`].
///
/// `caller_scope` has to be the value that the session was begun with.
pub struct Uploads<'a> {
    pub(crate) engine: &'a Arc<Engine>,
    pub(crate) access: &'a Option<Arc<Access>>,
}

impl Uploads<'_> {
    /// Opens a session.
    pub async fn begin(&self, key: &str, options: MultipartOptions) -> Result<MultipartSession> {
        self.engine.begin_session(self.access, key, options).await
    }

    /// Signs the upload of one part, for a browser. Needs the capability `presignPut`.
    pub async fn sign_part(
        &self,
        upload_id: &str,
        part_number: u32,
        options: SignPartOptions,
        caller_scope: Option<&str>,
    ) -> Result<PartTicket> {
        let call = self.engine.begin(self.access)?;
        let open = self.engine.open_row(&call, upload_id, caller_scope, "presign-write").await?;
        self.engine.sign_part(&call, open, part_number, options).await
    }

    /// Uploads one part. The same number again replaces it.
    pub async fn upload_part(
        &self,
        upload_id: &str,
        part_number: u32,
        body: impl Into<Body>,
        caller_scope: Option<&str>,
    ) -> Result<PartInfo> {
        let call = self.engine.begin(self.access)?;
        let open = self.engine.open_row(&call, upload_id, caller_scope, "write").await?;
        self.engine.upload_part(&call, open, part_number, body.into()).await
    }

    /// Makes a part from an object, or a range of it, that has a copy on the same provider.
    pub async fn copy_part(
        &self,
        upload_id: &str,
        part_number: u32,
        source: &str,
        range: Option<ByteRange>,
        caller_scope: Option<&str>,
    ) -> Result<PartInfo> {
        let call = self.engine.begin(self.access)?;
        let open = self.engine.open_row(&call, upload_id, caller_scope, "write").await?;
        self.engine.copy_part(&call, open, part_number, source, range).await
    }

    /// The parts, as the provider has them.
    pub async fn list_parts(&self, upload_id: &str, caller_scope: Option<&str>) -> Result<Vec<PartInfo>> {
        let call = self.engine.begin(self.access)?;
        let open = self.engine.open_row(&call, upload_id, caller_scope, "read").await?;
        self.engine.list_parts(&call, open).await
    }

    /// An open session with its parts, to go on after a restart.
    pub async fn resume(
        &self,
        upload_id: &str,
        caller_scope: Option<&str>,
    ) -> Result<(MultipartSession, Vec<PartInfo>)> {
        let call = self.engine.begin(self.access)?;
        let open = self.engine.open_row(&call, upload_id, caller_scope, "read").await?;
        let session = MultipartSession::of(&open.0);
        Ok((session, self.engine.list_parts(&call, open).await?))
    }

    /// Checks the parts, makes the object and publishes it. Repeating it returns the same receipt.
    pub async fn complete(&self, upload_id: &str, caller_scope: Option<&str>) -> Result<Receipt> {
        self.engine.complete_session(self.access, upload_id, caller_scope).await
    }

    /// Gives a session up. Nothing can be published afterwards. Can be repeated.
    pub async fn abort(&self, upload_id: &str, caller_scope: Option<&str>) -> Result<()> {
        self.engine.abort_session(self.access, upload_id, caller_scope).await
    }
}
