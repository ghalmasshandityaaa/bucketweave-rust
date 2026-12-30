//! The few changes to a bucket that the library's own work needs.

use super::journal::{Entry, admin_change};
use crate::domain::config::{ProviderMode, Target};
use crate::domain::limits::Op;
use crate::engine::{Access, Call, Engine, Sent, unsupported};
use crate::error::{Code, Error, Result};
use crate::health::Traffic;
use crate::ports::{self, BucketState, CorsRule, ProviderError};
use std::sync::Arc;

const METHODS: [&str; 5] = ["GET", "HEAD", "PUT", "POST", "DELETE"];

/// Changes to a bucket. Each call needs the action `admin`, and credentials that may administrate
/// the bucket.
///
/// Keep such credentials out of the process that serves users: a client for this can be opened, used
/// and closed.
pub struct Admin<'a> {
    pub(crate) engine: &'a Arc<Engine>,
    pub(crate) access: &'a Option<Arc<Access>>,
}

impl Admin<'_> {
    async fn begin(&self, provider: &str) -> Result<(Call, Arc<Target>)> {
        let call = self.engine.begin(self.access)?;
        self.engine.authorize(&call, "admin", None).await?;
        let target = call.snap().target(provider).filter(|target| target.is_enabled()).cloned();
        Ok((call, target.ok_or_else(|| Error::argument("provider"))?))
    }

    async fn ask<T>(
        &self,
        call: &Call,
        target: &Target,
        request: impl AsyncFnOnce(&dyn ports::Admin) -> std::result::Result<T, ProviderError>,
    ) -> Result<T> {
        let backend = call.live.backend(target)?;
        let bucket = backend.admin.as_ref().ok_or_else(|| {
            Error::detail(Code::Unsupported, "the driver has no administration").with_provider(&target.id)
        })?;
        // Providers bill these like listings.
        self.engine.record(target, &Sent::one(Op::List)).await?;
        let asked = self.engine.request(call, target, Op::List, Traffic::Read, || 0, request(bucket.as_ref())).await;
        asked.map_err(|missed| missed.into_error(target))
    }

    async fn change(
        &self,
        (call, target): (Call, Arc<Target>),
        what: &'static str,
        capability: Option<&str>,
        request: impl AsyncFnOnce(&dyn ports::Admin) -> std::result::Result<(), ProviderError>,
    ) -> Result<()> {
        if let Some(missing) = capability.filter(|name| !target.has(name)) {
            return Err(unsupported(&target, missing));
        }
        if target.mode == ProviderMode::ReadOnly {
            return Err(Error::detail(Code::Conflict, "the provider is read-only").with_provider(&target.id));
        }
        let changed = self.ask(&call, &target, request).await;
        if self.engine.has_seen("audit") {
            let code = changed.as_ref().err().map(Error::code);
            let entry = || Entry { provider: Some(&target.id), code, ..admin_change(what) };
            // The bucket is changed already, so a catalog that is away does not make the call fail.
            let _ = self.engine.audit_alone(&call, entry).await;
        }
        changed
    }

    /// What the bucket is like. A missing one is no error.
    pub async fn inspect_bucket(&self, provider: &str) -> Result<BucketState> {
        let (call, target) = self.begin(provider).await?;
        self.ask(&call, &target, async |bucket| bucket.inspect().await).await
    }

    /// Makes the bucket.
    pub async fn create_bucket(&self, provider: &str) -> Result<()> {
        self.change(self.begin(provider).await?, "create-bucket", None, async |bucket| bucket.create().await).await
    }

    /// Deletes the bucket. `PROVIDER_REJECTED` while anything is in it.
    pub async fn delete_empty_bucket(&self, provider: &str) -> Result<()> {
        self.change(self.begin(provider).await?, "delete-bucket", None, async |bucket| bucket.delete_empty().await)
            .await
    }

    /// Replaces all CORS rules of the bucket. For direct upload allow `PUT` and the headers of the
    /// ticket.
    pub async fn set_cors(&self, provider: &str, rules: &[CorsRule]) -> Result<()> {
        for (index, rule) in rules.iter().enumerate() {
            let known = rule.methods.iter().all(|method| METHODS.contains(&method.as_str()));
            if rule.origins.is_empty() || rule.methods.is_empty() || !known {
                return Err(Error::argument(&format!("rules[{index}]")));
            }
        }
        self.change(self.begin(provider).await?, "set-cors", Some("cors"), async |bucket| bucket.set_cors(rules).await)
            .await
    }

    /// Versions kept by the provider, which the versions of this library do not need.
    ///
    /// Set the capability `versionedBucket` of this provider before you turn it on: without it
    /// deleted bytes would stay in the bucket.
    pub async fn set_versioning(&self, provider: &str, enabled: bool) -> Result<()> {
        let begun = self.begin(provider).await?;
        if enabled && !begun.1.has("versionedBucket") {
            let error = Error::detail(Code::Conflict, "set the capability versionedBucket first");
            return Err(error.with_provider(provider));
        }
        self.change(begun, "set-versioning", Some("versioning"), async |bucket| bucket.set_versioning(enabled).await)
            .await
    }

    /// Lets the provider delete abandoned direct uploads by itself after some days, which must be
    /// more than a ticket can last. Published objects are never below this prefix.
    pub async fn expire_staging(&self, provider: &str, days: u32) -> Result<()> {
        let begun = self.begin(provider).await?;
        let least = begun.0.snap().max_ttl.as_secs() / 86_400 + 1;
        if !(least..=3650).contains(&u64::from(days)) {
            return Err(Error::argument("days"));
        }
        let prefix = format!("{}/s/", begun.1.managed_prefix);
        self.change(begun, "expire-staging", Some("lifecycle"), async |bucket| bucket.expire(&prefix, days).await).await
    }
}
