//! Configuration as the application gives it, and the validated snapshot made from it.

use super::json::{canonical, map_value, sha256_hex};
use super::limits::{Limit, MOST_COUNTED, Metric, Op, Window, limits_value, names};
use super::names::{
    DEFAULT_PREFIX, fingerprint, is_bucket, is_identifier, is_managed_prefix, is_namespace, normalise_endpoint, place,
    prefixes_overlap,
};
use crate::contract::{PROVIDERS, Preset};
use crate::error::{Error, NativeError, Result};
use futures_util::future::BoxFuture;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

names! {
    /// Whether a provider takes new objects.
    ProviderMode {
        /// Reads, writes and deletes.
        Active = "active",
        /// Reads only. Nothing is deleted either.
        ReadOnly = "read-only",
        /// Reads and deletes, no new objects.
        Cordoned = "cordoned",
        /// Never contacted.
        Disabled = "disabled",
    }
}

names! {
    /// Where a new version of an existing object goes.
    Overwrite {
        /// To the provider that has it now.
        Pinned = "pinned",
        /// To the provider the strategy picks.
        Relocate = "relocate",
    }
}

names! {
    /// What happens with a provider without a `bytes` limit.
    QuotaMode {
        /// It can be used; its free space is unknown.
        Conservative = "conservative",
        /// It is excluded.
        Strict = "strict",
    }
}

/// What a custom strategy may look at.
#[derive(Debug)]
#[non_exhaustive]
pub struct OrderRequest<'a> {
    /// Namespace of the client.
    pub namespace: &'a str,
    /// Logical key.
    pub key: &'a str,
    /// Physical size.
    pub size: u64,
    /// The providers that can take the object, in base order.
    pub eligible: &'a [&'a str],
}

/// Returns eligible provider ids, best first. Missing ones follow in base order.
pub type OrderFn = Arc<dyn Fn(&OrderRequest<'_>) -> Vec<String> + Send + Sync>;

/// How a provider is picked among those that can take the object.
#[derive(Clone, Default)]
#[allow(missing_docs)]
pub enum Strategy {
    /// By `priority`, then in the order of the configuration.
    #[default]
    Priority,
    RoundRobin,
    Weighted,
    /// Least used share of the `bytes` limit.
    Spread,
    /// Most free bytes.
    MostRemaining,
    LeastActive,
    Latency,
    Cost,
    /// Providers with a known allowance first.
    FreeFirst,
    /// The same key goes to the same provider while the set does not change.
    Rendezvous,
    Adaptive,
    Custom(OrderFn),
}

impl Strategy {
    /// The name used in the contract.
    pub fn as_str(&self) -> &'static str {
        self.names().0
    }

    /// The reason a decision gives for the selected provider.
    pub(crate) fn reason(&self) -> &'static str {
        self.names().1
    }

    fn names(&self) -> (&'static str, &'static str) {
        match self {
            Strategy::Priority => ("priority", "FIRST_ELIGIBLE"),
            Strategy::RoundRobin => ("round-robin", "ROUND_ROBIN"),
            Strategy::Weighted => ("weighted", "WEIGHTED"),
            Strategy::Spread => ("spread", "LEAST_USED"),
            Strategy::MostRemaining => ("most-remaining", "MOST_REMAINING"),
            Strategy::LeastActive => ("least-active", "LEAST_ACTIVE"),
            Strategy::Latency => ("latency", "FASTEST"),
            Strategy::Cost => ("cost", "CHEAPEST"),
            Strategy::FreeFirst => ("free-first", "FREE_FIRST"),
            Strategy::Rendezvous => ("rendezvous", "AFFINITY"),
            Strategy::Adaptive => ("adaptive", "ADAPTIVE"),
            Strategy::Custom(_) => ("custom", "CUSTOM"),
        }
    }

    /// Name of the row that holds the state of the strategy.
    pub(crate) fn cursor_name(&self, pool: &str) -> Option<String> {
        let prefix = match self {
            Strategy::RoundRobin => "rr",
            Strategy::Weighted => "wrr",
            Strategy::Adaptive => "adaptive",
            _ => return None,
        };
        Some(format!("{prefix}:{pool}"))
    }
}

impl fmt::Debug for Strategy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Access key of a provider. `Debug` never shows it.
#[derive(Clone)]
pub struct Credentials {
    pub(crate) access_key: String,
    pub(crate) secret_key: String,
    pub(crate) session_token: Option<String>,
    pub(crate) expires_at_ms: Option<i64>,
}

impl Credentials {
    /// A permanent key.
    pub fn new(access_key: impl Into<String>, secret_key: impl Into<String>) -> Self {
        Credentials {
            access_key: access_key.into(),
            secret_key: secret_key.into(),
            session_token: None,
            expires_at_ms: None,
        }
    }

    /// Token of a temporary key.
    #[must_use]
    pub fn session_token(mut self, token: impl Into<String>) -> Self {
        self.session_token = Some(token.into());
        self
    }

    /// End of a temporary key, in ms since the epoch. Signed URLs do not outlive it.
    #[must_use]
    pub fn expires_at_ms(mut self, at: i64) -> Self {
        self.expires_at_ms = Some(at);
        self
    }

    /// The access key id.
    pub fn access_key(&self) -> &str {
        &self.access_key
    }

    /// The secret key.
    pub fn secret_key(&self) -> &str {
        &self.secret_key
    }
}

impl fmt::Debug for Credentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Credentials(redacted)")
    }
}

type CredentialsFn = dyn Fn() -> BoxFuture<'static, std::result::Result<Credentials, NativeError>> + Send + Sync;

/// Fixed credentials, or a function that returns them.
#[derive(Clone)]
pub enum CredentialsSource {
    /// The same for the life of the client.
    Fixed(Credentials),
    /// Asked before a request when the last ones are about to end.
    Callback(Arc<CredentialsFn>),
}

impl From<Credentials> for CredentialsSource {
    fn from(credentials: Credentials) -> Self {
        CredentialsSource::Fixed(credentials)
    }
}

impl CredentialsSource {
    /// Credentials from an async function, for example one that asks a vault.
    pub fn callback<F, Fut>(get: F) -> Self
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = std::result::Result<Credentials, NativeError>> + Send + 'static,
    {
        CredentialsSource::Callback(Arc::new(move || Box::pin(get())))
    }

    /// The credentials to use now.
    pub async fn resolve(&self) -> std::result::Result<Credentials, NativeError> {
        match self {
            CredentialsSource::Fixed(credentials) => Ok(credentials.clone()),
            CredentialsSource::Callback(get) => get().await,
        }
    }
}

impl fmt::Debug for CredentialsSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("CredentialsSource(redacted)")
    }
}

/// Prices in nano-USD, for the `cost` and `free-first` strategies.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Costs {
    /// One GB (10^9 bytes) for one month.
    pub storage_gb_month: Option<u64>,
    /// One upload request.
    pub per_put: Option<u64>,
    /// One copy request.
    pub per_copy: Option<u64>,
    /// One head request.
    pub per_head: Option<u64>,
    /// One GB read. Not part of a write estimate.
    pub egress_gb: Option<u64>,
    /// How long an object is expected to stay. Default 1.
    pub horizon_months: Option<u32>,
}

impl Costs {
    fn value(&self) -> Value {
        let fields = [
            ("storageGbMonth", self.storage_gb_month),
            ("perPut", self.per_put),
            ("perCopy", self.per_copy),
            ("perHead", self.per_head),
            ("egressGb", self.egress_gb),
            ("horizonMonths", self.horizon_months.map(u64::from)),
        ];
        fields
            .into_iter()
            .filter_map(|(name, value)| Some((name.to_owned(), value?.to_string().into())))
            .collect::<serde_json::Map<_, _>>()
            .into()
    }
}

/// A placement rule: objects that match may only go to providers that fit.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Rule {
    /// Key begins with this.
    pub key_prefix: Option<String>,
    /// Smallest logical size, inclusive.
    pub min_size: Option<u64>,
    /// Largest logical size, inclusive.
    pub max_size: Option<u64>,
    /// Exact content type.
    pub content_type: Option<String>,
    /// Tags the object has.
    pub tags: BTreeMap<String, String>,
    /// `put`, `direct`, `multipart` or `copy`.
    pub operation: Option<String>,
    /// Only these providers.
    pub require_providers: Option<Vec<String>>,
    /// Only providers with these labels.
    pub require_labels: BTreeMap<String, String>,
}

impl Rule {
    fn value(&self) -> Value {
        let mut matches = json!({});
        let texts = [
            ("keyPrefix", self.key_prefix.clone()),
            ("minSize", self.min_size.map(|n| n.to_string())),
            ("maxSize", self.max_size.map(|n| n.to_string())),
            ("contentType", self.content_type.clone()),
            ("operation", self.operation.clone()),
        ];
        for (name, value) in texts {
            if let Some(value) = value {
                matches[name] = value.into();
            }
        }
        if !self.tags.is_empty() {
            matches["tags"] = map_value(&self.tags);
        }
        let mut require = json!({});
        if let Some(providers) = &self.require_providers {
            require["providers"] = providers.clone().into();
        }
        if !self.require_labels.is_empty() {
            require["labels"] = map_value(&self.require_labels);
        }
        json!({ "match": matches, "require": require })
    }
}

macro_rules! setters {
    ($($(#[$doc:meta])* $name:ident: $ty:ty => $field:ident),* $(,)?) => {
        $($(#[$doc])*
        #[must_use]
        pub fn $name(mut self, value: impl Into<$ty>) -> Self {
            self.$field = Some(value.into());
            self
        })*
    };
}

/// One bucket at one provider.
#[derive(Clone, Debug)]
pub struct Provider {
    pub(crate) id: String,
    pub(crate) preset: Option<String>,
    pub(crate) driver: Option<String>,
    pub(crate) endpoint: Option<String>,
    pub(crate) region: Option<String>,
    pub(crate) account_id: Option<String>,
    pub(crate) bucket: Option<String>,
    pub(crate) credentials: Option<CredentialsSource>,
    pub(crate) managed_prefix: Option<String>,
    pub(crate) path_style: Option<bool>,
    pub(crate) mode: ProviderMode,
    pub(crate) priority: Option<i64>,
    pub(crate) weight: Option<u32>,
    pub(crate) billing_group: Option<String>,
    pub(crate) domain: Option<String>,
    pub(crate) limits: Option<Vec<Limit>>,
    pub(crate) external_usage: BTreeMap<Metric, u64>,
    pub(crate) max_object_bytes: Option<u64>,
    pub(crate) max_put_bytes: Option<u64>,
    pub(crate) capabilities: BTreeMap<String, bool>,
    pub(crate) labels: BTreeMap<String, String>,
    pub(crate) costs: Costs,
    pub(crate) allow_insecure: bool,
    pub(crate) ca_certificate_pem: Option<Vec<u8>>,
}

impl Provider {
    fn empty(id: impl Into<String>) -> Self {
        Provider {
            id: id.into(),
            preset: None,
            driver: None,
            endpoint: None,
            region: None,
            account_id: None,
            bucket: None,
            credentials: None,
            managed_prefix: None,
            path_style: None,
            mode: ProviderMode::Active,
            priority: None,
            weight: None,
            billing_group: None,
            domain: None,
            limits: None,
            external_usage: BTreeMap::new(),
            max_object_bytes: None,
            max_put_bytes: None,
            capabilities: BTreeMap::new(),
            labels: BTreeMap::new(),
            costs: Costs::default(),
            allow_insecure: false,
            ca_certificate_pem: None,
        }
    }

    /// A provider from the catalog, for example `r2-standard` or `s3-compatible`.
    pub fn preset(id: impl Into<String>, preset: impl Into<String>) -> Self {
        Provider { preset: Some(preset.into()), ..Provider::empty(id) }
    }

    /// A provider that uses a backend registered with [`Config::backend`](crate::Config::backend).
    pub fn driver(id: impl Into<String>, driver: impl Into<String>) -> Self {
        Provider { driver: Some(driver.into()), ..Provider::empty(id) }
    }

    /// An entry that is kept in the configuration but never used.
    pub fn disabled(id: impl Into<String>) -> Self {
        Provider::empty(id).mode(ProviderMode::Disabled)
    }

    setters! {
        /// Base URL of the service. Needed when the preset has none.
        endpoint: String => endpoint,
        /// Region of the bucket.
        region: String => region,
        /// Account id in the endpoint of the preset.
        account_id: String => account_id,
        /// Name of the bucket.
        bucket: String => bucket,
        /// Access key, or a function that returns it.
        credentials: CredentialsSource => credentials,
        /// Prefix that belongs to this library alone. Default `bw1`.
        managed_prefix: String => managed_prefix,
        /// Bucket in the path (`true`) or in the host name.
        path_style: bool => path_style,
        /// Lower goes first. Default: the position in the configuration.
        priority: i64 => priority,
        /// Share for `weighted` and `rendezvous`, 1 to 100.
        weight: u32 => weight,
        /// Providers that share one allowance have the same group. Default: the id.
        billing_group: String => billing_group,
        /// Providers that fail together have the same domain. Default: the id.
        domain: String => domain,
        /// Replaces the limits of the preset.
        limits: Vec<Limit> => limits,
        /// Largest object.
        max_object_bytes: u64 => max_object_bytes,
        /// Largest object in one request.
        max_put_bytes: u64 => max_put_bytes,
        /// Certificate authority to trust besides the public ones, as PEM.
        ca_certificate_pem: Vec<u8> => ca_certificate_pem,
    }

    /// Whether it takes new objects.
    #[must_use]
    pub fn mode(mut self, mode: ProviderMode) -> Self {
        self.mode = mode;
        self
    }

    /// Use of the allowance outside this library, added to what is counted.
    #[must_use]
    pub fn external_usage(mut self, metric: Metric, amount: u64) -> Self {
        self.external_usage.insert(metric, amount);
        self
    }

    /// Overrides what the catalog says, after you tested it.
    #[must_use]
    pub fn capability(mut self, name: impl Into<String>, value: bool) -> Self {
        self.capabilities.insert(name.into(), value);
        self
    }

    /// A label for placement rules.
    #[must_use]
    pub fn label(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.labels.insert(name.into(), value.into());
        self
    }

    /// Prices for the `cost` strategy.
    #[must_use]
    pub fn costs(mut self, costs: Costs) -> Self {
        self.costs = costs;
        self
    }

    /// Allows an `http:` endpoint.
    #[must_use]
    pub fn allow_insecure(mut self, allow: bool) -> Self {
        self.allow_insecure = allow;
        self
    }
}

/// Request budget (SPEC section 9).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Retry {
    /// Upload attempts per operation. Default 3.
    pub write_attempts: u32,
    /// Upload attempts per provider within an operation. Default 2.
    pub write_attempts_per_target: u32,
    /// Read attempts per operation. Default 3.
    pub read_attempts: u32,
}

impl Default for Retry {
    fn default() -> Self {
        Retry { write_attempts: 3, write_attempts_per_target: 2, read_attempts: 3 }
    }
}

/// Time limits.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Timeouts {
    /// A whole operation. Default 300 s.
    pub operation: Duration,
    /// An attempt without progress. Default 60 s.
    pub attempt_idle: Duration,
    /// Opening a connection. Default 10 s.
    pub connect: Duration,
}

impl Default for Timeouts {
    fn default() -> Self {
        Timeouts {
            operation: Duration::from_secs(300),
            attempt_idle: Duration::from_secs(60),
            connect: Duration::from_secs(10),
        }
    }
}

/// Where a provider is, after the preset was applied.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct Target {
    /// Provider id.
    pub id: String,
    /// Name of the backend.
    pub driver: String,
    /// Normalised endpoint.
    pub endpoint: String,
    /// Region, may be empty.
    pub region: String,
    /// Bucket, may be empty.
    pub bucket: String,
    /// Prefix of every key of this library.
    pub managed_prefix: String,
    /// Bucket in the path.
    pub path_style: bool,
    /// Where credentials come from.
    pub credentials: Option<CredentialsSource>,
    /// Additional certificate authority.
    pub ca_certificate_pem: Option<Vec<u8>>,
    pub(crate) fp: String,
    /// The same for every managed prefix in the bucket.
    pub(crate) place: String,
    pub(crate) ordinal: usize,
    pub(crate) mode: ProviderMode,
    pub(crate) priority: i64,
    pub(crate) weight: u32,
    pub(crate) group: String,
    pub(crate) domain: String,
    pub(crate) limits: Vec<Limit>,
    pub(crate) external: BTreeMap<Metric, i64>,
    pub(crate) max_object_bytes: Option<i64>,
    pub(crate) max_put_bytes: Option<i64>,
    pub(crate) max_presign_seconds: Option<u32>,
    /// `None` is unverified, which acts as `false`.
    pub(crate) capabilities: BTreeMap<String, Option<bool>>,
    pub(crate) operations: BTreeMap<Op, Metric>,
    pub(crate) labels: BTreeMap<String, String>,
    pub(crate) costs: Costs,
}

impl Target {
    pub(crate) fn blank(id: &str, ordinal: usize, mode: ProviderMode) -> Self {
        Target {
            id: id.to_owned(),
            driver: String::new(),
            endpoint: String::new(),
            region: String::new(),
            bucket: String::new(),
            managed_prefix: DEFAULT_PREFIX.to_owned(),
            path_style: true,
            credentials: None,
            ca_certificate_pem: None,
            fp: String::new(),
            place: String::new(),
            ordinal,
            mode,
            priority: ordinal as i64,
            weight: 1,
            group: id.to_owned(),
            domain: id.to_owned(),
            limits: Vec::new(),
            external: BTreeMap::new(),
            max_object_bytes: None,
            max_put_bytes: None,
            max_presign_seconds: None,
            capabilities: BTreeMap::new(),
            operations: BTreeMap::new(),
            labels: BTreeMap::new(),
            costs: Costs::default(),
        }
    }

    /// Whether the capability is known to be there.
    pub fn has(&self, capability: &str) -> bool {
        self.capabilities.get(capability) == Some(&Some(true))
    }

    pub(crate) fn is_enabled(&self) -> bool {
        self.mode != ProviderMode::Disabled
    }

    fn value(&self) -> Value {
        if !self.is_enabled() {
            return json!({ "id": self.id, "mode": self.mode.as_str() });
        }
        let mut out = json!({
            "id": self.id, "fp": self.fp, "mode": self.mode.as_str(),
            "priority": self.priority.to_string(), "weight": self.weight.to_string(),
            "group": self.group, "domain": self.domain, "limits": limits_value(&self.limits),
        });
        if !self.labels.is_empty() {
            out["labels"] = map_value(&self.labels);
        }
        if self.costs != Costs::default() {
            out["costs"] = self.costs.value();
        }
        out
    }

    /// Everything an operator may see. Credentials are only mentioned.
    pub(crate) fn effective(&self) -> Value {
        let mut out = self.value();
        if self.is_enabled() {
            out["driver"] = self.driver.clone().into();
            out["endpoint"] = self.endpoint.clone().into();
            out["region"] = self.region.clone().into();
            out["bucket"] = self.bucket.clone().into();
            out["managedPrefix"] = self.managed_prefix.clone().into();
            out["pathStyle"] = self.path_style.into();
            out["credentials"] = match &self.credentials {
                None => "none",
                Some(CredentialsSource::Fixed(_)) => "static",
                Some(CredentialsSource::Callback(_)) => "callback",
            }
            .into();
            out["capabilities"] = self
                .capabilities
                .iter()
                .map(|(name, value)| {
                    let value = value.map_or_else(|| "unverified".into(), Value::from);
                    (name.clone(), value)
                })
                .collect::<serde_json::Map<_, _>>()
                .into();
            for (name, value) in [("maxObjectBytes", self.max_object_bytes), ("maxPutBytes", self.max_put_bytes)] {
                if let Some(value) = value {
                    out[name] = value.to_string().into();
                }
            }
            if !self.external.is_empty() {
                out["externalUsage"] = self
                    .external
                    .iter()
                    .map(|(metric, amount)| (metric.as_str().to_owned(), Value::from(amount.to_string())))
                    .collect::<serde_json::Map<_, _>>()
                    .into();
            }
        }
        out
    }
}

/// The part of the configuration that decides placement.
#[derive(Clone, Debug)]
pub(crate) struct Policy {
    pub strategy: Strategy,
    pub pool: String,
    pub overwrite: Overwrite,
    pub copies: usize,
    pub min_writes: usize,
    pub allow_deferred: bool,
    pub quota_mode: QuotaMode,
    pub rules: Vec<Rule>,
    pub revision: String,
}

impl Policy {
    pub(crate) fn document(&self, targets: &[Arc<Target>]) -> Value {
        let mut out = json!({
            "strategy": self.strategy.as_str(), "pool": self.pool,
            "overwrite": self.overwrite.as_str(), "copies": self.copies.to_string(),
            "minWrites": self.min_writes.to_string(), "quotaMode": self.quota_mode.as_str(),
            "providers": targets.iter().map(|target| target.value()).collect::<Vec<_>>(),
        });
        if !self.rules.is_empty() {
            out["rules"] = self.rules.iter().map(Rule::value).collect();
        }
        out
    }

    pub(crate) fn computed_revision(&self, targets: &[Arc<Target>]) -> String {
        let hash = sha256_hex(canonical(&self.document(targets)));
        format!("p{}", &hash[..12])
    }
}

/// Validated configuration. Every operation keeps the one it started with.
#[derive(Clone, Debug)]
pub(crate) struct Snapshot {
    pub namespace: String,
    pub policy: Policy,
    pub targets: Vec<Arc<Target>>,
    pub hedge_after: Option<Duration>,
    pub retry: Retry,
    pub timeouts: Timeouts,
    pub ticket_ttl: Duration,
    pub max_ttl: Duration,
}

/// The parts of a client configuration that a snapshot is made from.
#[derive(Clone, Debug)]
pub(crate) struct Settings {
    pub namespace: String,
    pub providers: Vec<Provider>,
    pub strategy: Strategy,
    pub pool: String,
    pub overwrite: Overwrite,
    pub copies: usize,
    pub min_writes: usize,
    pub allow_deferred: bool,
    pub rules: Vec<Rule>,
    pub quota_mode: QuotaMode,
    pub policy_revision: Option<String>,
    pub retry: Retry,
    pub timeouts: Timeouts,
    pub ticket_ttl: Duration,
    pub max_ttl: Duration,
    pub hedge_after: Option<Duration>,
}

impl Snapshot {
    /// `drivers` are the registered backends with their capabilities.
    pub(crate) fn build(settings: &Settings, drivers: &BTreeMap<String, BTreeMap<String, bool>>) -> Result<Snapshot> {
        let check = |valid: bool, path: &str| {
            if valid { Ok(()) } else { Err(Error::config(path)) }
        };
        check(is_namespace(&settings.namespace), "namespace")?;
        check(is_identifier(&settings.pool), "pool")?;
        check(!settings.providers.is_empty(), "providers")?;
        let attempts = 1..=10;
        check(attempts.contains(&settings.retry.write_attempts), "retry.writeAttempts")?;
        check(attempts.contains(&settings.retry.write_attempts_per_target), "retry.writeAttemptsPerTarget")?;
        check(attempts.contains(&settings.retry.read_attempts), "retry.readAttempts")?;
        let day = Duration::from_secs(86_400);
        let time = |value: Duration| !value.is_zero() && value <= day;
        check(time(settings.timeouts.operation), "timeouts.operation")?;
        check(time(settings.timeouts.attempt_idle), "timeouts.attemptIdle")?;
        check(time(settings.timeouts.connect), "timeouts.connect")?;
        let seconds = 1..=604_800;
        check(seconds.contains(&settings.max_ttl.as_secs()), "maxTtl")?;
        check(
            seconds.contains(&settings.ticket_ttl.as_secs()) && settings.ticket_ttl <= settings.max_ttl,
            "ticketTtl",
        )?;
        if let Some(revision) = &settings.policy_revision {
            let printable = revision.bytes().all(|b| (0x20..0x7f).contains(&b));
            check(printable && (1..=128).contains(&revision.len()), "policyRevision")?;
        }
        for (index, rule) in settings.rules.iter().enumerate() {
            let known = ["put", "direct", "multipart", "copy"];
            check(
                rule.operation.as_deref().is_none_or(|op| known.contains(&op)),
                &format!("rules[{index}].match.operation"),
            )?;
            check(
                rule.min_size.zip(rule.max_size).is_none_or(|(min, max)| min <= max),
                &format!("rules[{index}].match.maxSize"),
            )?;
            check(
                rule.require_providers.is_some() || !rule.require_labels.is_empty(),
                &format!("rules[{index}].require"),
            )?;
        }

        let targets = settings
            .providers
            .iter()
            .enumerate()
            .map(|(index, provider)| resolve(provider, index, drivers).map(Arc::new))
            .collect::<Result<Vec<_>>>()?;
        check_targets(&targets)?;

        check((1..=5).contains(&settings.copies), "copies")?;
        check((1..=settings.copies).contains(&settings.min_writes), "minWrites")?;
        // A set of read-only providers can still be opened for reading.
        let active: BTreeSet<_> =
            targets.iter().filter(|target| target.mode == ProviderMode::Active).map(|target| &target.domain).collect();
        check(settings.copies == 1 || active.len() >= settings.copies, "copies")?;

        let mut policy = Policy {
            strategy: settings.strategy.clone(),
            pool: settings.pool.clone(),
            overwrite: settings.overwrite,
            copies: settings.copies,
            min_writes: settings.min_writes,
            allow_deferred: settings.allow_deferred,
            quota_mode: settings.quota_mode,
            rules: settings.rules.clone(),
            revision: String::new(),
        };
        policy.revision = match &settings.policy_revision {
            Some(revision) => revision.clone(),
            None => policy.computed_revision(&targets),
        };
        Ok(Snapshot {
            namespace: settings.namespace.clone(),
            policy,
            targets,
            retry: settings.retry,
            timeouts: settings.timeouts,
            ticket_ttl: settings.ticket_ttl,
            max_ttl: settings.max_ttl,
            hedge_after: settings.hedge_after,
        })
    }

    pub(crate) fn target(&self, id: &str) -> Option<&Arc<Target>> {
        self.targets.iter().find(|target| target.id == id)
    }

    /// The configured target a row refers to, unless it is disabled or was remapped.
    pub(crate) fn recorded(&self, id: &str, fp: &str) -> Option<&Arc<Target>> {
        self.target(id).filter(|target| target.is_enabled() && target.fp == fp)
    }

    /// The effective configuration without secrets.
    pub(crate) fn effective(&self) -> Value {
        let mut out = self.policy.document(&self.targets);
        out["namespace"] = self.namespace.clone().into();
        out["policyRevision"] = self.policy.revision.clone().into();
        out["allowDeferred"] = self.policy.allow_deferred.into();
        out["providers"] = self.targets.iter().map(|t| t.effective()).collect();
        out["retry"] = json!({
            "writeAttempts": self.retry.write_attempts,
            "writeAttemptsPerTarget": self.retry.write_attempts_per_target,
            "readAttempts": self.retry.read_attempts,
        });
        out["timeouts"] = json!({
            "operationMs": self.timeouts.operation.as_millis() as u64,
            "attemptIdleMs": self.timeouts.attempt_idle.as_millis() as u64,
            "connectMs": self.timeouts.connect.as_millis() as u64,
        });
        out["ticketTtlSeconds"] = self.ticket_ttl.as_secs().into();
        out["maxTtlSeconds"] = self.max_ttl.as_secs().into();
        if let Some(after) = self.hedge_after {
            out["hedgeAfterMs"] = (after.as_millis() as u64).into();
        }
        out
    }
}

/// What the drivers without a preset can do. A name that is missing counts as `false`.
#[cfg_attr(not(any(feature = "azblob", feature = "gcs", all(feature = "fs", unix))), allow(dead_code))]
pub(crate) fn built_in_capabilities(driver: &str) -> BTreeMap<String, bool> {
    let more: &[&str] = match driver {
        // `presignPut` is missing: a shared access signature cannot bind the length of an upload.
        "azblob" => &["presignGet"],
        "gcs" => &["presignGet", "presignPut", "versioning", "lifecycle", "cors"],
        _ => &[],
    };
    let basic = ["put", "get", "head", "delete", "list", "copy", "copyIfMatch"];
    basic.iter().chain(more).map(|name| ((*name).to_owned(), true)).collect()
}

/// Replaces a placeholder with text that cannot change the shape of the URL.
fn fill(template: &str, name: &str, value: Option<&str>, path: &str) -> Result<String> {
    if !template.contains(name) {
        return Ok(template.to_owned());
    }
    let plain = |b: u8| b.is_ascii_alphanumeric() || b == b'-';
    let value = value
        .filter(|value| !value.is_empty() && value.len() <= 63 && value.bytes().all(plain))
        .ok_or_else(|| Error::config(path))?;
    Ok(template.replace(name, value))
}

fn resolve(provider: &Provider, ordinal: usize, drivers: &BTreeMap<String, BTreeMap<String, bool>>) -> Result<Target> {
    let at = |field: &str| format!("providers[{ordinal}].{field}");
    let fail = |field: &str| Error::config(at(field));
    if !is_identifier(&provider.id) {
        return Err(fail("id"));
    }
    let mut target = Target::blank(&provider.id, ordinal, provider.mode);
    // Also a disabled one keeps its place among the others.
    target.priority = provider.priority.unwrap_or(ordinal as i64);
    if !target.is_enabled() {
        return Ok(target);
    }

    let preset: Option<&Preset> = match (&provider.preset, provider.driver.as_deref()) {
        (Some(name), _) => Some(PROVIDERS.providers.get(name).ok_or_else(|| fail("preset"))?),
        // The bare S3 driver is the generic entry of the catalog.
        (None, Some("s3")) => PROVIDERS.providers.get("s3-compatible"),
        (None, Some(_)) => None,
        (None, None) => return Err(fail("preset")),
    };
    target.driver = match (&provider.driver, preset) {
        (Some(driver), Some(preset)) if *driver != preset.driver => return Err(fail("driver")),
        (_, Some(preset)) => preset.driver.clone(),
        (Some(driver), None) => driver.clone(),
        (None, None) => return Err(fail("preset")),
    };
    let own = drivers.get(&target.driver).ok_or_else(|| fail("driver"))?;

    let mut region = provider.region.clone();
    if let Some(preset) = preset {
        let rule = &preset.region;
        region = match (rule.rule.as_str(), region) {
            ("fixed", Some(region)) if Some(&region) != rule.default.as_ref() => {
                return Err(fail("region"));
            }
            ("required", None) => return Err(fail("region")),
            (_, region) => region.or_else(|| rule.default.clone()),
        };
        if let (Some(allowed), Some(region)) = (&preset.allowed_regions, &region)
            && !allowed.contains(region)
        {
            return Err(fail("region"));
        }
    }
    let region = region.unwrap_or_default();
    let printable = |text: &str| text.bytes().all(|b| (0x21..0x7f).contains(&b));
    if provider.region.as_deref() == Some("") || region.len() > 128 || !printable(&region) {
        return Err(fail("region"));
    }

    let template = preset.and_then(|preset| preset.endpoint.as_deref());
    let endpoint = match (&provider.endpoint, template) {
        (Some(endpoint), _) => endpoint.clone(),
        (None, Some(template)) => {
            let account = provider.account_id.as_deref();
            let endpoint = fill(template, "{accountId}", account, &at("accountId"))?;
            fill(&endpoint, "{region}", Some(&region), &at("region"))?
        }
        (None, None) => return Err(fail("endpoint")),
    };
    target.endpoint = normalise_endpoint(&endpoint).ok_or_else(|| fail("endpoint"))?;
    if target.endpoint.starts_with("http://") && !provider.allow_insecure {
        return Err(fail("allowInsecure"));
    }
    let web = matches!(target.driver.as_str(), "s3" | "azblob" | "gcs");
    if web && !target.endpoint.starts_with("http") {
        return Err(fail("endpoint"));
    }
    if target.driver == "fs" {
        let folder = target.endpoint.strip_prefix("file:///").unwrap_or_default();
        if folder.split('/').any(|segment| matches!(segment, "" | "." | "..")) {
            return Err(fail("endpoint"));
        }
        if provider.bucket.is_some() {
            return Err(fail("bucket"));
        }
        if provider.credentials.is_some() {
            return Err(fail("credentials"));
        }
    }
    target.region = region;

    target.bucket = provider.bucket.clone().unwrap_or_default();
    if !is_bucket(&target.bucket) && (!target.bucket.is_empty() || web || preset.is_some() || provider.bucket.is_some())
    {
        return Err(fail("bucket"));
    }
    if let Some(prefix) = &provider.managed_prefix {
        if !is_managed_prefix(prefix) {
            return Err(fail("managedPrefix"));
        }
        target.managed_prefix.clone_from(prefix);
    }
    if web && provider.credentials.is_none() {
        return Err(fail("credentials"));
    }
    if let Some(CredentialsSource::Fixed(fixed)) = &provider.credentials
        && (fixed.access_key.is_empty()
            || fixed.secret_key.is_empty()
            || !printable(&fixed.access_key)
            || fixed.session_token.as_deref() == Some(""))
    {
        return Err(fail("credentials"));
    }
    target.credentials.clone_from(&provider.credentials);
    target.ca_certificate_pem.clone_from(&provider.ca_certificate_pem);
    target.path_style = provider.path_style.unwrap_or_else(|| preset.is_none_or(|preset| preset.path_style));

    target.weight = provider.weight.unwrap_or(1);
    if !(1..=100).contains(&target.weight) {
        return Err(fail("weight"));
    }
    for (value, field, slot) in
        [(&provider.billing_group, "billingGroup", &mut target.group), (&provider.domain, "domain", &mut target.domain)]
    {
        if let Some(value) = value {
            if !is_identifier(value) {
                return Err(fail(field));
            }
            slot.clone_from(value);
        }
    }

    target.limits = match (&provider.limits, preset) {
        (Some(limits), _) => limits.clone(),
        (None, Some(preset)) => preset_limits(preset),
        (None, None) => Vec::new(),
    };
    let mut seen = BTreeSet::new();
    for (index, limit) in target.limits.iter().enumerate() {
        let occupancy = matches!(limit.metric, Metric::Bytes | Metric::Objects);
        if !limit.window.is_valid() || (occupancy && limit.window != Window::None) {
            return Err(fail(&format!("limits[{index}].window")));
        }
        if !(0..=MOST_COUNTED).contains(&limit.max) {
            return Err(fail(&format!("limits[{index}].max")));
        }
        if limit.warn_percent.is_some_and(|p| !(1..=100).contains(&p)) {
            return Err(fail(&format!("limits[{index}].warnPercent")));
        }
        if !seen.insert((limit.metric, limit.window)) {
            return Err(fail(&format!("limits[{index}]")));
        }
    }
    for (metric, amount) in &provider.external_usage {
        let amount = i64::try_from(*amount).ok().filter(|amount| *amount <= MOST_COUNTED);
        let amount = amount.ok_or_else(|| fail("externalUsage"))?;
        target.external.insert(*metric, amount);
    }

    let catalog_max = |text: Option<&String>| text.and_then(|text| text.parse::<i64>().ok());
    for (value, catalog, field, slot) in [
        (
            provider.max_object_bytes,
            preset.and_then(|p| catalog_max(p.max_object_bytes.as_ref())),
            "maxObjectBytes",
            &mut target.max_object_bytes,
        ),
        (
            provider.max_put_bytes,
            preset.and_then(|p| catalog_max(p.max_put_bytes.as_ref())),
            "maxPutBytes",
            &mut target.max_put_bytes,
        ),
    ] {
        *slot = match value {
            Some(value) => {
                let value = i64::try_from(value).ok().filter(|value| *value <= MOST_COUNTED);
                Some(value.ok_or_else(|| fail(field))?)
            }
            None => catalog,
        };
    }
    if target.max_put_bytes.is_none() {
        target.max_put_bytes = match target.driver.as_str() {
            "azblob" => Some(5000 << 20),
            "gcs" => Some(5 << 40),
            _ => None,
        };
    }
    target.max_presign_seconds = preset.and_then(|preset| preset.max_presign_seconds);

    target.capabilities = match preset {
        Some(preset) => {
            preset.capabilities.iter().map(|(name, capability)| (name.clone(), capability.value.as_bool())).collect()
        }
        None => own.iter().map(|(name, value)| (name.clone(), Some(*value))).collect(),
    };
    if target.driver == "gcs" {
        // Nothing says that Google refuses an `x-goog-*` header that was not signed.
        target.capabilities.insert("signedHeadersEnforced".to_owned(), None);
    }
    for (name, value) in &provider.capabilities {
        if !PROVIDERS.capability_names.contains(name) {
            return Err(fail("capabilities"));
        }
        target.capabilities.insert(name.clone(), Some(*value));
    }
    if let Some(preset) = preset {
        for (op, metric) in &preset.operations {
            if let (Some(op), Some(metric)) = (Op::parse(op), metric.as_deref().and_then(Metric::parse)) {
                target.operations.insert(op, metric);
            }
        }
    }
    target.labels.clone_from(&provider.labels);
    target.costs.clone_from(&provider.costs);
    target.fp = fingerprint(&target.driver, &target.endpoint, &target.region, &target.bucket, &target.managed_prefix);
    target.place = place(&target.driver, &target.endpoint, &target.bucket);
    Ok(target)
}

fn preset_limits(preset: &Preset) -> Vec<Limit> {
    preset
        .limits
        .iter()
        .filter_map(|limit| {
            Some(Limit {
                metric: Metric::parse(&limit.metric)?,
                window: Window::parse(&limit.window)?,
                max: limit.max.parse().ok()?,
                warn_percent: limit.warn_percent,
            })
        })
        .collect()
}

fn check_targets(targets: &[Arc<Target>]) -> Result<()> {
    for (index, target) in targets.iter().enumerate() {
        let fail = |field: &str| Error::config(format!("providers[{index}].{field}"));
        for other in &targets[..index] {
            if other.id == target.id {
                return Err(fail("id"));
            }
            if !other.is_enabled() || !target.is_enabled() {
                continue;
            }
            if other.fp == target.fp {
                return Err(fail("bucket"));
            }
            let same_bucket =
                (&other.driver, &other.endpoint, &other.bucket) == (&target.driver, &target.endpoint, &target.bucket);
            if same_bucket && prefixes_overlap(&other.managed_prefix, &target.managed_prefix) {
                return Err(fail("managedPrefix"));
            }
            if other.group == target.group {
                if limits_value(&other.limits) != limits_value(&target.limits) {
                    return Err(fail("limits"));
                }
                if other.external != target.external {
                    return Err(fail("externalUsage"));
                }
            }
        }
    }
    Ok(())
}
