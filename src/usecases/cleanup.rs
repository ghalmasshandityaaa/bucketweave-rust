//! Physical deletion (SPEC section 10).

use super::publish::{TERMINAL_KEEP_MS, scopes};
use crate::catalog::{Ledger, Transfer, transact};
use crate::domain::config::{ProviderMode, Target};
use crate::domain::failure::cleanup_delay;
use crate::domain::limits::Op;
use crate::domain::names::random_id;
use crate::domain::state::{State, take_lease};
use crate::engine::{Call, Engine, Missed, Sent, unsupported};
use crate::error::{Code, Error, Result};
use crate::health::Traffic;

pub(crate) const ITEM_LEASE_MS: i64 = 60_000;

/// What became of a cleanup row.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Cleaned {
    /// The bytes are gone.
    Done,
    /// They are gone, but a late write may bring them back until `final_after`.
    Waiting,
    /// It could not be done now.
    Failed,
    /// Someone else works on it.
    Busy,
}

impl Engine {
    /// Tries one physical deletion and writes down the result.
    pub(crate) async fn clean(&self, call: &Call, seen: &Transfer) -> Result<Cleaned> {
        debug_assert!(seen.state == State::Pending, "a row that is done may name bytes that are not ours");
        let now = self.now();
        let fence = take_lease(seen.lease_owner.is_some(), seen.lease_until, seen.fence, now);
        let Some(fence) = fence else {
            return Ok(Cleaned::Busy);
        };
        let mut row = seen.clone();
        row.fence = fence;
        row.lease_owner = Some(random_id());
        row.lease_until = now + ITEM_LEASE_MS;
        row.updated_at = now;
        let leased = transact!(&self.db, tx => {
            if !tx.take_transfer(&row, seen, now).await? {
                return Ok(None);
            }
            self.check_writable(&mut tx, call.namespace()).await?;
            if tx.deletes_are_paused(call.namespace()).await? {
                return Err(Error::new(Code::InProgress).into());
            }
            // A key that is in use again must never be deleted.
            let used = tx.is_referenced(&row.target_fp, &row.physical_key).await?;
            Ok(Some(used))
        });
        let used = match leased {
            Ok(Some(used)) => used,
            Ok(None) => return Ok(Cleaned::Busy),
            Err(failed) if failed.error.code() == Code::InProgress => return Ok(Cleaned::Busy),
            Err(failed) => return Err(failed.error),
        };
        let deleted = if used { Err(Error::new(Code::Conflict)) } else { self.delete_bytes(call, &row).await };

        let now = self.now();
        let mut next = row.clone();
        next.lease_owner = None;
        next.lease_until = 0;
        next.updated_at = now;
        let outcome = match &deleted {
            Ok(()) if row.final_after.is_some_and(|after| now < after) => {
                next.next_at = row.final_after.unwrap_or(now);
                next.last_error = None;
                Cleaned::Waiting
            }
            Ok(()) => {
                next.state = State::Done;
                next.next_at = now + TERMINAL_KEEP_MS;
                next.last_error = None;
                next.charges.clear();
                Cleaned::Done
            }
            Err(error) => {
                next.next_at = now + cleanup_delay(row.attempt);
                next.attempt += 1;
                next.last_error = Some(error.code().as_str().to_owned());
                Cleaned::Failed
            }
        };
        let saved = transact!(&self.db, tx => {
            tx.lock_gates(&scopes(&row), now).await?;
            if outcome == Cleaned::Done {
                let mut ledger = Ledger::default();
                ledger.release(&row.charges);
                tx.apply(ledger, now).await?;
            }
            if tx.save_transfer(&next, State::Pending, row.fence).await? {
                Ok(())
            } else {
                Err(Error::new(Code::InProgress).into())
            }
        });
        match saved {
            Ok(()) => Ok(outcome),
            Err(failed) if failed.error.code() == Code::InProgress => Ok(Cleaned::Busy),
            Err(failed) => Err(failed.error),
        }
    }

    async fn delete_bytes(&self, call: &Call, row: &Transfer) -> Result<()> {
        // The mode counts as it is now, not as it was when the operation began.
        let live = self.current();
        let target = live
            .snap
            .recorded(&row.provider_id, &row.target_fp)
            .ok_or_else(|| Error::new(Code::RouteUnavailable).with_provider(&row.provider_id))?;
        if target.mode == ProviderMode::ReadOnly {
            return Err(Error::detail(Code::Unsupported, "provider is read-only").with_provider(&target.id));
        }
        if self.health.is_open(&target.fp, Traffic::Delete, self.now()) {
            return Err(Error::new(Code::ProviderUnavailable).with_provider(&target.id));
        }
        let mut sent = Sent::default();
        let result = self.delete_and_confirm(call, &live, target, row, &mut sent).await;
        self.record(target, &sent).await?;
        result
    }

    async fn delete_and_confirm(
        &self,
        call: &Call,
        live: &crate::engine::Live,
        target: &Target,
        row: &Transfer,
        sent: &mut Sent,
    ) -> Result<()> {
        let failed = |missed: Missed| missed.into_error(target);
        let still_there = || Error::new(Code::ProviderUnavailable).with_provider(&target.id);
        let backend = live.backend(target)?;
        let deleter = backend.deleter.as_ref().ok_or_else(|| unsupported(target, "delete"))?;
        let key = row.physical_key.as_str();
        if let Some(upload) = row.remote_upload_id.as_deref() {
            // First the parts: without the session no late one can bring bytes back.
            let multipart = backend.multipart.as_ref().ok_or_else(|| unsupported(target, "multipart"))?;
            sent.add(Op::MultipartAbort);
            let abort = multipart.abort(key, upload);
            self.request(call, target, Op::MultipartAbort, Traffic::Delete, || 0, abort).await.map_err(failed)?;
            sent.add(Op::List);
            let parts = multipart.parts(key, upload);
            if self.request(call, target, Op::List, Traffic::Delete, || 0, parts).await.map_err(failed)?.is_some() {
                return Err(still_there());
            }
        }
        if target.has("versionedBucket") {
            // A plain DELETE would only hide the bytes there.
            for round in 0..2 {
                sent.add(Op::List);
                let versions = self
                    .request(call, target, Op::List, Traffic::Delete, || 0, deleter.versions(key))
                    .await
                    .map_err(failed)?;
                if versions.is_empty() {
                    return Ok(());
                }
                if round == 1 {
                    break;
                }
                for version in &versions {
                    sent.add(Op::Delete);
                    let delete = deleter.delete(key, Some(version));
                    self.request(call, target, Op::Delete, Traffic::Delete, || 0, delete).await.map_err(failed)?;
                }
            }
            return Err(still_there());
        }
        let version = row.provider_version.as_deref();
        sent.add(Op::Delete);
        let delete = deleter.delete(key, version);
        self.request(call, target, Op::Delete, Traffic::Delete, || 0, delete).await.map_err(failed)?;
        let inspector = backend.inspector.as_ref().ok_or_else(|| unsupported(target, "head"))?;
        sent.add(Op::Head);
        let head = inspector.head(key, version);
        match self.request(call, target, Op::Head, Traffic::Read, || 0, head).await.map_err(failed)? {
            None => Ok(()),
            Some(_) => Err(still_there()),
        }
    }
}

/// What became of the bytes of a delete: `deleted`, `pending` or `retained`.
pub(crate) type Physical = &'static str;

impl Engine {
    /// One attempt at every cleanup row, right after the commit that made them. What fails stays
    /// for maintenance. The row of an adopted object is done from the start: its bytes stay.
    pub(crate) async fn clean_now(&self, call: &Call, cleanups: &[Transfer]) -> Physical {
        let mut physical = "retained";
        for row in cleanups.iter().filter(|row| row.state == State::Pending) {
            match self.clean(call, row).await {
                Ok(Cleaned::Done) if physical != "pending" => physical = "deleted",
                Ok(Cleaned::Done) => {}
                _ => physical = "pending",
            }
        }
        physical
    }
}
