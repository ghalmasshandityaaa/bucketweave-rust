//! Logical deletes (SPEC section 10).

use super::admission::check_key;
use super::generations::check_removable;
use super::journal::Entry;
use crate::catalog::{History, Ledger, Route, Transfer, Version, records, transact};
use crate::domain::names::random_id;
use crate::domain::state::text;
use crate::engine::{Access, Call, Engine, Facts};
use crate::error::{Code, Error, Result};
use serde::Serialize;
use std::sync::Arc;

/// Result of a delete.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct DeleteReceipt {
    /// Logical key.
    pub key: String,
    /// Whether an object was there.
    pub deleted: bool,
    /// Route revision after the delete, 0 for an unknown key.
    #[serde(serialize_with = "text")]
    pub revision: i64,
    /// `deleted`, `pending`, `retained` or `none`: what happened to the bytes.
    pub physical: &'static str,
    /// Id of the deletion of the bytes, when they are deleted.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub operation_id: Option<String>,
}

/// The tombstone that replaces a live route.
fn tombstone(route: &Route, now: i64) -> Route {
    Route {
        live: false,
        revision: route.revision + 1,
        generation: String::new(),
        provider_id: String::new(),
        target_fp: String::new(),
        physical_key: String::new(),
        provider_version: None,
        size: 0,
        stored_size: 0,
        sha256: None,
        etag: None,
        content_type: String::new(),
        metadata: "{}".to_owned(),
        tags: "{}".to_owned(),
        transform: None,
        copies: 0,
        policy_revision: String::new(),
        updated_at: now,
        ..route.clone()
    }
}

impl Engine {
    pub(crate) async fn delete(
        &self,
        access: &Option<Arc<Access>>,
        key: &str,
        if_revision: Option<i64>,
    ) -> Result<DeleteReceipt> {
        let call = self.begin(access)?;
        check_key(key)?;
        self.authorize(&call, "delete", Some(key)).await?;
        self.delete_route(&call, key, if_revision).await
    }

    /// Deletes a key for a caller that is allowed to.
    pub(crate) async fn delete_route(&self, call: &Call, key: &str, if_revision: Option<i64>) -> Result<DeleteReceipt> {
        let live = &call.live;
        let now = self.now();
        // Kept outside to find out what a COMMIT without an answer did.
        let mut attempted = None;
        let deleted = transact!(&self.db, tx => {
            let route = tx.route(call.namespace(), key).await?;
            let features = self.check_writable(&mut tx, call.namespace()).await?;
            let revision = route.as_ref().map_or(0, |route| route.revision);
            if if_revision.is_some_and(|wanted| wanted != revision) {
                return Err(Error::new(Code::Conflict).into());
            }
            let Some(route) = route.filter(|route| route.live) else {
                return Ok(Err(revision));
            };
            if features.has("versions") && features.history != History::Enabled {
                let version = records::version(&mut tx, call.namespace(), &route.generation).await?;
                check_removable(version.as_ref(), now)?;
            }
            let gone = tombstone(&route, now);
            tx.update_route(&gone, revision).await?;
            let mut ledger = Ledger::default();
            let cleanups: Vec<Transfer> =
                self.retire(&mut tx, live, &features, &route, &mut ledger, now).await?;
            tx.apply(ledger, now).await?;
            if features.history == History::Enabled {
                let marker = Version {
                    kind: "marker".to_owned(),
                    generation: random_id(),
                    created_at: now,
                    ..Version::of(&gone)
                };
                tx.insert_row(&marker).await?;
            }
            let entry = Entry {
                event: Some("object.deleted"),
                action: Some("delete"),
                key: Some(key),
                revision: Some(gone.revision),
                generation: Some(&route.generation),
                provider: Some(&route.provider_id),
                operation: cleanups.first().map(|row| row.id.as_str()),
                bytes: Some(route.size),
                ..Entry::default()
            };
            self.journal(&mut tx, call, &features, entry, now).await?;
            attempted = Some((route.clone(), cleanups.clone()));
            Ok(Ok((route, cleanups)))
        });
        let deleted = match (deleted, attempted) {
            (Ok(deleted), _) => deleted,
            (Err(failed), Some((route, cleanups))) if failed.unknown => {
                let now = self.db.read_route(call.namespace(), key).await;
                let now = now.map_err(|_| Error::new(Code::Uncertain))?;
                if now.is_none_or(|now| now.revision <= route.revision) {
                    return Err(failed.error);
                }
                Ok((route, cleanups))
            }
            (Err(failed), _) => return Err(failed.error),
        };
        let (route, cleanups) = match deleted {
            Ok(deleted) => deleted,
            Err(revision) => {
                return Ok(DeleteReceipt {
                    key: key.to_owned(),
                    deleted: false,
                    revision,
                    physical: "none",
                    operation_id: None,
                });
            }
        };
        self.checkpoint("after-delete").await;
        let revision = route.revision + 1;
        self.emit(
            "object.deleted",
            Facts {
                operation: cleanups.first().map(|row| row.id.as_str()),
                key: Some(key),
                generation: Some(&route.generation),
                revision: Some(revision),
                provider: Some(&route.provider_id),
                bytes: Some(route.size),
                ..Facts::default()
            },
        );
        let physical = self.clean_now(call, &cleanups).await;
        Ok(DeleteReceipt {
            key: key.to_owned(),
            deleted: true,
            revision,
            physical,
            operation_id: cleanups.into_iter().next().map(|row| row.id),
        })
    }
}
