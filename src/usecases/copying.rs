//! Copying an object to another key, or an old version to its own: always a new generation.

use super::admission::{Draft, Token, Wish, check_key};
use super::generations::Generation;
use super::imports::ends_everything;
use super::jobs::{Handler, JobInfo, KeyResult, NewJob, Step, Turn};
use super::put::Way;
use super::remove::DeleteReceipt;
use crate::body::Body;
use crate::catalog::{History, Position, Replica, Transfer, Version};
use crate::domain::failure::Class;
use crate::domain::jobs::JobKey;
use crate::domain::json::sha256_hex;
use crate::domain::limits::Mode;
use crate::domain::state::{Copied, Kind, Receipt, Repeat, State, copy_text, is_what_was_copied, token_key};
use crate::engine::{About, Access, Call, Engine};
use crate::error::{Code, Error, NativeError, Result};
use futures_util::StreamExt;
use futures_util::future::BoxFuture;
use serde::Serialize;
use serde_json::json;
use std::collections::BTreeMap;
use std::sync::Arc;

/// Options of a copy or a move. What is not given comes from the source.
#[derive(Clone, Debug, Default)]
pub struct CopyOptions {
    /// Fails with `CONFLICT` when the source has another generation.
    pub if_source_generation: Option<String>,
    /// Another content type.
    pub content_type: Option<String>,
    /// Replaces the metadata.
    pub metadata: Option<BTreeMap<String, String>>,
    /// Replaces the tags.
    pub tags: Option<BTreeMap<String, String>>,
    /// Lets the bytes pass through this process where the provider cannot copy them itself: to
    /// another provider, and always for encrypted objects.
    pub allow_transfer: bool,
    /// Fails with `CONFLICT` when the new key exists.
    pub if_absent: bool,
    /// Fails with `CONFLICT` when the new key has another revision.
    pub if_revision: Option<i64>,
    /// The same token and request give the same receipt, also when the source is gone.
    pub idempotency_token: Option<String>,
    /// Only these providers.
    pub providers: Option<Vec<String>>,
    /// Only providers with these labels.
    pub labels: BTreeMap<String, String>,
}

/// Result of a move.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct MoveReceipt {
    /// The new object.
    #[serde(flatten)]
    pub receipt: Receipt,
    /// What became of the old one. `deleted` is `false` when it changed since it was copied, or
    /// when that cannot be ruled out, so it is still there; or it was gone already.
    pub source: DeleteReceipt,
}

/// A copy, move or restore as the caller asked for it, before the source is read.
pub(crate) struct CopyRequest {
    key: String,
    options: CopyOptions,
    token: Option<Token>,
}

impl CopyRequest {
    fn new(op: &str, source: &str, key: &str, options: CopyOptions) -> Result<Self> {
        let text = copy_text(
            op,
            key,
            (op != "restore").then_some(source),
            options.if_source_generation.as_deref(),
            options.content_type.as_deref(),
            options.metadata.as_ref(),
            options.tags.as_ref(),
        );
        let token = match &options.idempotency_token {
            None => None,
            Some(token) if token.is_empty() || token.len() > 1024 => {
                return Err(Error::argument("idempotencyToken"));
            }
            Some(token) => Some(Token {
                key: token_key(if op == "move" { "move" } else { "copy" }, token),
                fingerprint: sha256_hex(text),
            }),
        };
        Ok(CopyRequest { key: key.to_owned(), options, token })
    }

    pub(crate) fn restore(key: &str, generation: &str, token: Option<&str>) -> Result<Self> {
        let options = CopyOptions {
            if_source_generation: Some(generation.to_owned()),
            idempotency_token: token.map(Into::into),
            ..CopyOptions::default()
        };
        CopyRequest::new("restore", key, key, options)
    }

    fn draft(&self, holder: &Version, mode: Mode) -> Result<Draft> {
        let map = |text: &str| serde_json::from_str(text).map_err(|_| Error::new(Code::CatalogUnavailable));
        let options = &self.options;
        let wish = Wish {
            key: self.key.clone(),
            size: holder.size as u64,
            content_type: Some(options.content_type.clone().unwrap_or_else(|| holder.content_type.clone())),
            metadata: options.metadata.clone().map_or_else(|| map(&holder.metadata), Ok)?,
            tags: options.tags.clone().map_or_else(|| map(&holder.tags), Ok)?,
            sha256: holder.sha256.clone(),
            if_absent: options.if_absent,
            if_revision: options.if_revision,
            providers: options.providers.clone(),
            labels: options.labels.clone(),
            ..Wish::default()
        };
        let mut draft = Draft::new(Kind::Copy, mode, wish)?;
        draft.token =
            self.token.as_ref().map(|token| Token { key: token.key.clone(), fingerprint: token.fingerprint.clone() });
        Ok(draft)
    }
}

impl Engine {
    /// What an earlier call with the same token made. Asked before the source is read, which may
    /// be gone.
    pub(crate) async fn earlier_copy(
        self: &Arc<Self>,
        call: &Call,
        request: &CopyRequest,
    ) -> Result<Option<(Receipt, Transfer)>> {
        let Some(token) = &request.token else { return Ok(None) };
        let Some(row) = self.db.transfer_by_token(call.namespace(), &token.key).await? else {
            return Ok(None);
        };
        match self.verdict_of(Some(&token.fingerprint), &row) {
            Repeat::Replay => {
                let receipt = row.result.as_deref().and_then(Receipt::from_stored);
                Ok(Some((receipt.ok_or_else(|| Error::new(Code::CatalogUnavailable))?, row)))
            }
            Repeat::Fail(code) => Err(Error::new(code).with_operation(&row.id)),
            Repeat::TakeOver if row.state == State::Verifying => match self.recover(call, &row).await? {
                Some(row) => {
                    let mut receipt = self.conclude(call, &row, Some("copy-destination")).await?;
                    receipt.replayed = true;
                    Ok(Some((receipt, row)))
                }
                None => Err(Error::new(Code::InProgress).with_operation(&row.id)),
            },
            Repeat::TakeOver | Repeat::SignAgain => Ok(None),
        }
    }

    /// Writes a stored generation under the wanted key. The provider copies it where the source
    /// and the new object can be on the same target; else its bytes pass through this process.
    pub(crate) async fn copy_generation(
        self: &Arc<Self>,
        call: &Call,
        found: Generation,
        request: &CopyRequest,
        allow_transfer: bool,
        action: Option<&'static str>,
    ) -> Result<Receipt> {
        let holder = &found.holder;
        // An encrypted object is bound to its generation, and a new one gets a new key.
        let sources: Vec<Replica> = match holder.transform.is_none() && !self.seals() {
            true => found
                .healthy()
                .filter(|copy| copy.etag.is_some())
                .filter(|copy| {
                    let target = call.snap().recorded(&copy.provider_id, &copy.target_fp);
                    target.is_some_and(|target| target.has("copy") && target.has("copyIfMatch"))
                })
                .cloned()
                .collect(),
            false => Vec::new(),
        };
        let mut reasons = BTreeMap::new();
        if !sources.is_empty() {
            let mut draft = request.draft(holder, Mode::NativeCopy)?;
            let near = sources.iter().map(|copy| copy.provider_id.clone());
            draft.providers =
                Some(near.filter(|id| draft.providers.as_ref().is_none_or(|ids| ids.contains(id))).collect());
            match self.write(call, draft, Way::Native(&sources), action).await {
                Err(error) if error.code() == Code::NoEligibleProvider && error.operation_id().is_none() => {
                    reasons = error.reasons().clone();
                }
                done => return done,
            }
        }
        if !allow_transfer {
            let hint = "the provider cannot copy it by itself; allow_transfer lets the bytes pass through this process";
            return Err(match reasons.is_empty() {
                true => Error::detail(Code::Unsupported, hint),
                false => Error::detail(Code::NoEligibleProvider, hint).with_reasons(reasons),
            });
        }
        let (engine, reader, copied) = (self.clone(), call.clone(), holder.clone());
        let counted = found.route.as_ref().map(|route| route.copies);
        let body = Body::factory(holder.size as u64, move || {
            let (engine, reader, holder) = (engine.clone(), reader.clone(), copied.clone());
            async move {
                let copies = engine.readable(&reader, &holder, counted).await?;
                let content = engine.open(&reader, &holder, copies, None, true).await?;
                Ok::<_, NativeError>(content.map(|chunk| chunk.map_err(NativeError::from)))
            }
        });
        let draft = request.draft(holder, Mode::StreamedCopy)?;
        let written = self.write(call, draft, Way::Body(&body), action).await.map_err(Error::into_source);
        match written {
            Err(error)
                if error.cause() == Some(Class::Missing)
                    && self.generation(call, &holder.logical_key, &holder.generation).await.is_err() =>
            {
                let error = Error::detail(Code::Conflict, "the source was changed or deleted meanwhile");
                Err(error)
            }
            done => done,
        }
    }

    async fn source(&self, call: &Call, key: &str, generation: Option<&String>) -> Result<Generation> {
        let found = self.live_generation(call, key).await?;
        match generation.is_none_or(|wanted| *wanted == found.holder.generation) {
            true => Ok(found),
            false => Err(Error::detail(Code::Conflict, "ifSourceGeneration")),
        }
    }

    async fn may_copy(&self, call: &Call, source: &str, target: &str) -> Result<()> {
        check_key(source).map_err(|_| Error::argument("source"))?;
        check_key(target).map_err(|_| Error::argument("destination"))?;
        let about = About { key: Some(source), target_key: Some(target), ..About::default() };
        self.authorize_about(call, "copy-source", about).await?;
        self.authorize(call, "copy-destination", Some(target)).await
    }

    pub(crate) async fn copy_object(
        self: &Arc<Self>,
        access: &Option<Arc<Access>>,
        source: &str,
        target: &str,
        options: CopyOptions,
    ) -> Result<Receipt> {
        let call = self.begin(access)?;
        self.may_copy(&call, source, target).await?;
        let request = CopyRequest::new("copy", source, target, options)?;
        if let Some((receipt, _)) = self.earlier_copy(&call, &request).await? {
            return Ok(receipt);
        }
        let options = &request.options;
        let found = self.source(&call, source, options.if_source_generation.as_ref()).await?;
        self.copy_generation(&call, found, &request, options.allow_transfer, Some("copy-destination")).await
    }

    pub(crate) async fn move_object(
        self: &Arc<Self>,
        access: &Option<Arc<Access>>,
        source: &str,
        target: &str,
        options: CopyOptions,
    ) -> Result<MoveReceipt> {
        let call = self.begin(access)?;
        self.may_copy(&call, source, target).await?;
        self.authorize(&call, "delete", Some(source)).await?;
        Ok(self.move_one(&call, source, target, options, Some("copy-destination")).await?.0)
    }

    /// Copies, publishes, then deletes the source if it is still the object that was copied. Also
    /// tells why it could not be deleted.
    async fn move_one(
        self: &Arc<Self>,
        call: &Call,
        source: &str,
        target: &str,
        options: CopyOptions,
        action: Option<&'static str>,
    ) -> Result<(MoveReceipt, Option<&'static str>)> {
        if source == target {
            return Err(Error::argument("destination"));
        }
        let request = CopyRequest::new("move", source, target, options)?;
        let wanted = request.options.if_source_generation.as_ref();
        let (receipt, revision) = match self.earlier_copy(call, &request).await? {
            Some((receipt, row)) => {
                let latest = self.db.read_route(call.namespace(), source).await?.filter(|route| route.live);
                let copied = Copied { sha256: row.sha256.as_deref(), size: row.size, created_at: row.created_at };
                let same = latest.filter(|route| {
                    let of = (route.generation.as_str(), route.sha256.as_deref(), route.size, route.updated_at);
                    is_what_was_copied(&copied, of, wanted.map(String::as_str))
                });
                (receipt, same.map(|route| route.revision))
            }
            None => {
                let found = self.source(call, source, wanted).await?;
                if self.features().await?.history != History::Enabled {
                    // The copy would be made, and the source could not be deleted.
                    found.check_removable(self.now())?;
                }
                let revision = found.holder.revision;
                let allow = request.options.allow_transfer;
                (self.copy_generation(call, found, &request, allow, action).await?, Some(revision))
            }
        };
        self.checkpoint("after-copy").await;
        let mut kept = None;
        let mut deleted = None;
        if let Some(revision) = revision {
            match self.delete_route(call, source, Some(revision)).await {
                Ok(done) => deleted = Some(done),
                Err(error) if matches!(error.code(), Code::Conflict | Code::Retention) => {
                    kept = Some(error.code().as_str());
                }
                Err(error) => return Err(error.with_operation(&receipt.operation_id)),
            }
        }
        let source = match deleted {
            Some(done) => done,
            None => DeleteReceipt {
                key: source.to_owned(),
                deleted: false,
                revision: self.db.read_route(call.namespace(), source).await?.map_or(0, |route| route.revision),
                physical: "none",
                operation_id: None,
            },
        };
        Ok((MoveReceipt { receipt, source }, kept))
    }

    pub(crate) async fn move_prefix(
        &self,
        access: &Option<Arc<Access>>,
        from: &str,
        to: &str,
        allow_transfer: bool,
    ) -> Result<JobInfo> {
        let call = self.begin(access)?;
        check_key(from).map_err(|_| Error::argument("source"))?;
        check_key(to).map_err(|_| Error::argument("destination"))?;
        if from.starts_with(to) || to.starts_with(from) {
            return Err(Error::argument("destination"));
        }
        for (action, prefix) in [("copy-source", from), ("copy-destination", to), ("delete", from)] {
            self.authorize_with(&call, action, None, Some(prefix)).await?;
        }
        let params = json!({ "allowTransfer": allow_transfer, "from": from, "to": to });
        let job = self.start_equal(&call, &NewJob::new(JobKey::MovePrefix { from, to }, params)).await?;
        Ok(JobInfo::new(job, self.now()))
    }
}

/// Moves one object per step. After a crash the token of the same source generation finds the
/// copy that was made.
pub(crate) struct MovePrefix;

impl Handler for MovePrefix {
    fn step<'a>(&'a self, engine: &'a Arc<Engine>, turn: &'a mut Turn) -> BoxFuture<'a, Result<Step>> {
        Box::pin(async move {
            let (from, to) = (turn.text_param("from")?, turn.text_param("to")?);
            let allow_transfer = turn.param("allowTransfer")?.as_bool() == Some(true);
            let position = Position { prefix: &from, after: turn.job.position.as_deref() };
            let routes = engine.db.live_routes(turn.call.namespace(), position.prefix, position.after, 1).await?;
            let Some(route) = routes.into_iter().next().filter(|route| route.key.starts_with(&from)) else {
                return Ok(Step { finished: true, ..Step::default() });
            };
            let target = format!("{to}{}", &route.key[from.len()..]);
            let options = CopyOptions {
                allow_transfer,
                if_absent: true,
                idempotency_token: Some(format!("{}\n{}", turn.job.id, route.generation)),
                ..CopyOptions::default()
            };
            let moved = match target.len() > 1024 {
                true => Err(Error::argument("destination")),
                false => engine.move_one(&turn.call, &route.key, &target, options, None).await,
            };
            let code = match moved {
                Ok((moved, _)) if moved.source.deleted => None,
                Ok((_, kept)) => Some(kept.unwrap_or(Code::Conflict.as_str())),
                Err(error) if ends_everything(&error) => return Err(error),
                Err(error) => Some(error.code().as_str()),
            };
            turn.results.push(KeyResult {
                key: route.key.clone(),
                target: Some(target),
                outcome: if code.is_some() { "failed" } else { "moved" },
                code,
            });
            let step = Step { position: Some(route.key), ..Step::default() };
            Ok(match code {
                Some(_) => Step { failed: 1, ..step },
                None => Step { done: 1, bytes: route.size, ..step },
            })
        })
    }
}
