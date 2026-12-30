//! Moving encrypted objects from an old key to the current one. The stored bytes stay as they
//! are (SPEC section 12).

use super::admission::check_key;
use super::generations::generation_of;
use super::journal::Entry;
use super::sealing::{unwrap_key, wrap_key};
use crate::catalog::{Position, Version, transact};
use crate::domain::listing::{decode_cursor, encode_cursor};
use crate::domain::transform::Descriptor;
use crate::engine::{Access, Call, Engine};
use crate::error::{Code, Error, Result};
use serde::Serialize;
use std::sync::Arc;
use tokio::time::Instant;

/// Bounds of [`Encryption::rewrap`].
#[derive(Clone, Debug)]
pub struct RewrapOptions {
    /// Only objects of this key. Default: of every key but the current one.
    pub from_kid: Option<String>,
    /// Only keys that begin with this.
    pub prefix: String,
    /// Keys to look at. Default 100.
    pub max_items: u32,
    /// Cursor of the call before.
    pub cursor: Option<String>,
}

impl Default for RewrapOptions {
    fn default() -> Self {
        RewrapOptions { from_kid: None, prefix: String::new(), max_items: 100, cursor: None }
    }
}

/// Result of [`Encryption::rewrap`].
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct RewrapReport {
    /// Keys looked at.
    pub examined: u64,
    /// Objects and old versions that the current key protects now.
    pub rewrapped: u64,
    /// Those whose old key is not available.
    pub failed: u64,
    /// Where to go on. Absent when every key was looked at.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
}

impl Engine {
    async fn rewrap(&self, call: &Call, options: &RewrapOptions) -> Result<RewrapReport> {
        let (namespace, prefix) = (call.namespace(), options.prefix.as_str());
        let mut after =
            options.cursor.as_deref().map(|cursor| decode_cursor(cursor, namespace, prefix, "")).transpose()?;
        let versions = self.features().await?.has("versions");
        let mut report = RewrapReport::default();
        loop {
            let from = Position { prefix, after: after.as_deref() };
            let page = self.db.next_keys(namespace, from, versions).await?;
            if page.is_empty() {
                return Ok(report);
            }
            for key in page {
                if report.examined >= options.max_items.into() || Instant::now() >= call.deadline {
                    report.cursor = after.as_deref().map(|after| encode_cursor(namespace, prefix, "", after));
                    return Ok(report);
                }
                for holder in self.holders_of(call, &key).await? {
                    match self.rewrap_one(call, &holder, options.from_kid.as_deref()).await {
                        Ok(done) => report.rewrapped += u64::from(done),
                        Err(error)
                            if matches!(error.code(), Code::KeyUnavailable | Code::Integrity | Code::Unsupported) =>
                        {
                            report.failed += 1;
                        }
                        Err(error) => return Err(error),
                    }
                }
                report.examined += 1;
                after = Some(key);
            }
        }
    }

    async fn rewrap_one(&self, call: &Call, holder: &Version, from_kid: Option<&str>) -> Result<bool> {
        let Some(text) = holder.transform.as_deref() else { return Ok(false) };
        let old = Descriptor::parse(text)?;
        if from_kid.is_some_and(|wanted| wanted != old.kid) {
            return Ok(false);
        }
        let settings = self.transforms.as_ref();
        let current = settings.ok_or_else(|| Error::detail(Code::KeyUnavailable, "transforms"))?;
        let dek = unwrap_key(settings, &old, &holder.namespace, &holder.generation).await?;
        let key = wrap_key(current, &dek, &holder.namespace, &holder.generation).await?;
        if key.kid == old.kid {
            return match from_kid {
                Some(_) => Err(Error::argument("fromKid")),
                None => Ok(false),
            };
        }
        let kid = key.kid.clone();
        let next = Descriptor { kid: key.kid, wdek: key.wdek, ..old }.text();
        let now = self.now();
        Ok(transact!(&self.db, tx => {
            let route = tx.route(call.namespace(), &holder.logical_key).await?;
            let features = self.check_writable(&mut tx, call.namespace()).await?;
            let generation = Some(holder.generation.as_str());
            let found = generation_of(
                &mut tx, &call.live, &features, route, &holder.logical_key, generation, now,
            )
            .await?;
            let Some(found) = found.filter(|found| found.holder.transform == holder.transform) else {
                return Ok(false);
            };
            let mut revision = found.latest;
            if let Some(mut route) = found.route {
                route.transform = Some(next.clone());
                route.revision += 1;
                route.updated_at = now;
                tx.update_route(&route, route.revision - 1).await?;
                revision = Some(route.revision);
            }
            if let Some(mut version) = found.version {
                version.transform = Some(next.clone());
                version.updated_at = now;
                tx.save_row(&version).await?;
            }
            let entry = Entry {
                action: Some("maintain"),
                key: Some(&holder.logical_key),
                revision,
                generation,
                provider: Some(&holder.provider_id),
                details: vec![("kid", kid.as_str().into())],
                ..Entry::default()
            };
            self.journal(&mut tx, call, &features, entry, now).await?;
            Ok(true)
        })?)
    }
}

/// The keys of encrypted objects. Encryption itself is turned on with
/// [`Config::transforms`](crate::Config::transforms).
pub struct Encryption<'a> {
    pub(crate) engine: &'a Arc<Engine>,
    pub(crate) access: &'a Option<Arc<Access>>,
}

impl Encryption<'_> {
    /// Protects objects of old keys with the current one, old versions too. No content is read or
    /// written.
    ///
    /// The old key can go when a run from the beginning ends without a cursor and with nothing
    /// rewrapped or failed.
    pub async fn rewrap(&self, options: RewrapOptions) -> Result<RewrapReport> {
        let call = self.engine.begin(self.access)?;
        if !options.prefix.is_empty() {
            check_key(&options.prefix).map_err(|_| Error::argument("prefix"))?;
        }
        if options.max_items == 0 {
            return Err(Error::argument("maxItems"));
        }
        self.engine.authorize_with(&call, "maintain", None, Some(&options.prefix)).await?;
        if !self.engine.seals() {
            return Err(Error::detail(Code::KeyUnavailable, "transforms"));
        }
        self.engine.rewrap(&call, &options).await
    }
}
