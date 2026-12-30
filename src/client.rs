//! Configuration of a client, and the client.

use crate::body::Body;
use crate::catalog::{Database, Db, SUPPORTED_FEATURES, prepare};
use crate::domain::cache::{Cache, CacheStats};
use crate::domain::config::{Overwrite, Provider, QuotaMode, Retry, Rule, Settings, Snapshot, Strategy, Timeouts};
use crate::domain::event::Event;
use crate::domain::planner::Decision;
use crate::domain::state::Receipt;
use crate::engine::{Access, Engine, EventFn, Live, ask};
use crate::error::{Code, Error, NativeError, Result};
use crate::health::{Health, ProviderHealth};
use crate::ports::{
    AccessRequest, Authorizer, Backend, BackendFactory, Clock, ContentPolicy, Random, SystemClock, SystemRandom,
};
use crate::usecases::admin::Admin;
use crate::usecases::admission::Wish;
use crate::usecases::audit::Audit;
use crate::usecases::copies::Replicas;
use crate::usecases::copying::{CopyOptions, MoveReceipt};
use crate::usecases::direct::{TransferStatus, UploadTicket};
use crate::usecases::drain::Drain;
use crate::usecases::imports::Imports;
use crate::usecases::jobs::{JobInfo, Jobs};
use crate::usecases::lifecycle::Lifecycle;
use crate::usecases::maintenance::{MaintenanceOptions, MaintenanceReport};
use crate::usecases::metrics::Metrics;
use crate::usecases::multipart::Uploads;
use crate::usecases::open::check_records;
use crate::usecases::outbox::Outbox;
use crate::usecases::portability::Portability;
use crate::usecases::read::{
    GetOptions, ListOptions, ListPage, Location, Object, ObjectInfo, PresignGetOptions, SignedDownload,
};
use crate::usecases::relocation::Relocation;
use crate::usecases::remove::DeleteReceipt;
use crate::usecases::report::{ExplainOptions, Inspection, ReadDecision, UsageReport};
#[cfg(feature = "transforms")]
use crate::usecases::rewrap::Encryption;
use crate::usecases::scrub::Scrub;
#[cfg(feature = "transforms")]
use crate::usecases::sealing::Transforms;
#[cfg(feature = "backup")]
use crate::usecases::snapshots::Backups;
use crate::usecases::versions::Versions;
use serde_json::Value;
use std::collections::BTreeMap;
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU32, Ordering};
use std::sync::{Arc, PoisonError, RwLock};
use std::time::Duration;

/// When the tables are made.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Migrations {
    /// While the client opens.
    #[default]
    Auto,
    /// Never: opening fails when something is missing.
    Validate,
    /// Only by [`Client::migrate`]. Opening fails when something is missing.
    Manual,
}

type Drivers = BTreeMap<String, (BTreeMap<String, bool>, BackendFactory)>;

/// Configuration of a [`Client`].
///
/// The library reads no environment variables and no files of its own: the application maps
/// its configuration once, with its own names.
#[derive(Clone)]
pub struct Config {
    pub(crate) settings: Settings,
    database: Database,
    migrations: Migrations,
    authorizer: Option<Arc<dyn Authorizer>>,
    content_policy: Option<Arc<dyn ContentPolicy>>,
    on_event: Option<EventFn>,
    log_keys: bool,
    clock: Option<Arc<dyn Clock>>,
    random: Arc<dyn Random>,
    features: Vec<String>,
    cache: Option<(u64, u64)>,
    #[cfg(feature = "transforms")]
    transforms: Option<Transforms>,
    adopt_policy: bool,
    allow_ephemeral: bool,
    drivers: Drivers,
}

impl Config {
    /// A configuration for one namespace, for example the name of the application.
    pub fn new(namespace: impl Into<String>) -> Self {
        Config {
            settings: Settings {
                namespace: namespace.into(),
                providers: Vec::new(),
                strategy: Strategy::default(),
                pool: "default".to_owned(),
                overwrite: Overwrite::Pinned,
                copies: 1,
                min_writes: 1,
                allow_deferred: false,
                rules: Vec::new(),
                quota_mode: QuotaMode::Conservative,
                policy_revision: None,
                retry: Retry::default(),
                timeouts: Timeouts::default(),
                ticket_ttl: Duration::from_secs(300),
                max_ttl: Duration::from_secs(604_800),
                hedge_after: None,
            },
            database: Database::Default,
            migrations: Migrations::Auto,
            authorizer: None,
            content_policy: None,
            on_event: None,
            log_keys: false,
            clock: None,
            random: Arc::new(SystemRandom),
            features: Vec::new(),
            cache: None,
            #[cfg(feature = "transforms")]
            transforms: None,
            adopt_policy: false,
            allow_ephemeral: false,
            drivers: built_in_drivers(),
        }
    }

    /// Adds a provider. The order matters: it is the default priority.
    #[must_use]
    pub fn provider(mut self, provider: Provider) -> Self {
        self.settings.providers.push(provider);
        self
    }

    /// How a provider is picked. Default: the first one that can take the object.
    #[must_use]
    pub fn strategy(mut self, strategy: Strategy) -> Self {
        self.settings.strategy = strategy;
        self
    }

    /// Name of the state that `round-robin`, `weighted` and `adaptive` share. Default `default`.
    #[must_use]
    pub fn pool(mut self, pool: impl Into<String>) -> Self {
        self.settings.pool = pool.into();
        self
    }

    /// Where a new version of an existing object goes. Default: where it is.
    #[must_use]
    pub fn overwrite(mut self, overwrite: Overwrite) -> Self {
        self.settings.overwrite = overwrite;
        self
    }

    /// Copies of every object, on providers of different domains, and how many of them have to be
    /// written before an object becomes visible. With fewer than `copies` only if
    /// [`Config::allow_deferred`] is set.
    #[must_use]
    pub fn copies(mut self, copies: usize, min_writes: usize) -> Self {
        self.settings.copies = copies;
        self.settings.min_writes = min_writes;
        self
    }

    /// Lets a write succeed with fewer copies and make the others later.
    #[must_use]
    pub fn allow_deferred(mut self, allow: bool) -> Self {
        self.settings.allow_deferred = allow;
        self
    }

    /// Adds a placement rule.
    #[must_use]
    pub fn rule(mut self, rule: Rule) -> Self {
        self.settings.rules.push(rule);
        self
    }

    /// Whether providers without a `bytes` limit can be used. Default: they can.
    #[must_use]
    pub fn quota_mode(mut self, mode: QuotaMode) -> Self {
        self.settings.quota_mode = mode;
        self
    }

    /// Your own name for this policy, instead of a hash of it.
    #[must_use]
    pub fn policy_revision(mut self, revision: impl Into<String>) -> Self {
        self.settings.policy_revision = Some(revision.into());
        self
    }

    /// Where the catalog is. Default: the SQLite file `./.bucketweave/routes.sqlite3`.
    #[must_use]
    pub fn database(mut self, database: Database) -> Self {
        self.database = database;
        self
    }

    /// When the tables are made. Default: while the client opens.
    #[must_use]
    pub fn migrations(mut self, migrations: Migrations) -> Self {
        self.migrations = migrations;
        self
    }

    /// Request budget.
    #[must_use]
    pub fn retry(mut self, retry: Retry) -> Self {
        self.settings.retry = retry;
        self
    }

    /// Time limits.
    #[must_use]
    pub fn timeouts(mut self, timeouts: Timeouts) -> Self {
        self.settings.timeouts = timeouts;
        self
    }

    /// Default validity of tickets and signed downloads. Default 300 s.
    #[must_use]
    pub fn ticket_ttl(mut self, ttl: Duration) -> Self {
        self.settings.ticket_ttl = ttl;
        self
    }

    /// Longest validity of tickets and signed downloads. Default 7 days.
    #[must_use]
    pub fn max_ttl(mut self, ttl: Duration) -> Self {
        self.settings.max_ttl = ttl;
        self
    }

    /// Decides who may do what. With one, every call needs [`Client::for_principal`].
    #[must_use]
    pub fn authorizer(mut self, authorizer: impl Authorizer + 'static) -> Self {
        self.authorizer = Some(Arc::new(authorizer));
        self
    }

    /// Looks at every object before it is published.
    #[must_use]
    pub fn content_policy(mut self, policy: impl ContentPolicy + 'static) -> Self {
        self.content_policy = Some(Arc::new(policy));
        self
    }

    /// Hears of everything that happens. It runs inside the operation, so it must be quick;
    /// a panic is ignored.
    #[must_use]
    pub fn on_event(mut self, on_event: impl Fn(&Event) + Send + Sync + 'static) -> Self {
        self.on_event = Some(Arc::new(on_event));
        self
    }

    /// Puts logical keys into events. Default: only a hash.
    #[must_use]
    pub fn log_keys(mut self, log_keys: bool) -> Self {
        self.log_keys = log_keys;
        self
    }

    /// Another clock, for tests.
    #[must_use]
    pub fn clock(mut self, clock: impl Clock + 'static) -> Self {
        self.clock = Some(Arc::new(clock));
        self
    }

    /// Other jitter for retry delays, for tests.
    #[must_use]
    pub fn random(mut self, random: impl Random + 'static) -> Self {
        self.random = Arc::new(random);
        self
    }

    /// Asks a second copy when the first one has not answered after this time, and takes the
    /// answer that comes first. Both requests count. Default: never.
    #[must_use]
    pub fn hedge_after(mut self, time: Duration) -> Self {
        self.settings.hedge_after = Some(time);
        self
    }

    /// Keeps content that was read in the memory of this client, up to `max_bytes`, and nothing
    /// larger than `max_object_bytes` at once. The catalog is still asked for every read.
    #[must_use]
    pub fn cache(mut self, max_bytes: u64, max_object_bytes: u64) -> Self {
        self.cache = Some((max_bytes, max_object_bytes));
        self
    }

    /// Encrypts every new object before it leaves the process. Objects from before stay readable.
    #[cfg(feature = "transforms")]
    #[must_use]
    pub fn transforms(mut self, transforms: Transforms) -> Self {
        self.transforms = Some(transforms);
        self
    }

    /// Turns an extension on when the client opens, instead of when it is first used: `versions`,
    /// `replicas`, `parts` or `jobs`. An extension is never turned off again.
    ///
    /// With [`Migrations::Manual`] this is how [`Client::migrate`] knows which tables to make.
    #[must_use]
    pub fn feature(mut self, name: impl Into<String>) -> Self {
        self.features.push(name.into());
        self
    }

    /// Accepts limits that differ from the recorded ones of a billing group.
    #[must_use]
    pub fn adopt_policy(mut self, adopt: bool) -> Self {
        self.adopt_policy = adopt;
        self
    }

    /// Allows an SQLite database in memory. It is lost with the client, and with it the
    /// knowledge of where every object is.
    #[must_use]
    pub fn allow_ephemeral(mut self, allow: bool) -> Self {
        self.allow_ephemeral = allow;
        self
    }

    /// Registers a storage backend under a driver name, for [`Provider::driver`].
    ///
    /// `make` is called when a provider with this driver is first used.
    #[must_use]
    pub fn backend<F>(
        mut self,
        driver: impl Into<String>,
        capabilities: impl IntoIterator<Item = (&'static str, bool)>,
        make: F,
    ) -> Self
    where
        F: Fn(&crate::Target) -> std::result::Result<Backend, NativeError> + Send + Sync + 'static,
    {
        let capabilities = capabilities.into_iter().map(|(name, value)| (name.to_owned(), value)).collect();
        let factory: BackendFactory = Arc::new(move |target, _| make(target));
        self.drivers.insert(driver.into(), (capabilities, factory));
        self
    }

    #[cfg(test)]
    pub(crate) fn edit_providers(mut self, edit: impl FnOnce(&mut Vec<Provider>)) -> Self {
        edit(&mut self.settings.providers);
        self
    }

    fn snapshot(&self) -> Result<Snapshot> {
        let drivers =
            self.drivers.iter().map(|(name, (capabilities, _))| (name.clone(), capabilities.clone())).collect();
        Snapshot::build(&self.settings, &drivers)
    }

    #[cfg(all(feature = "backup", feature = "sqlite"))]
    pub(crate) fn now(&self) -> i64 {
        self.clock.as_ref().map_or_else(|| SystemClock.now_ms(), |clock| clock.now_ms())
    }

    /// The same providers over another, private catalog.
    #[cfg(all(feature = "backup", feature = "sqlite"))]
    pub(crate) fn for_recovery(self, path: std::path::PathBuf) -> Self {
        Config { database: Database::Path(path), migrations: Migrations::Auto, ..self }
    }

    /// Checks everything that can be checked without a database or a provider.
    pub fn validate(&self) -> Result<()> {
        self.snapshot().map(|_| ())
    }

    /// The configuration with every default and preset filled in, without secrets.
    pub fn effective(&self) -> Result<Value> {
        let mut out = self.snapshot()?.effective();
        out["database"] = match &self.database {
            Database::Default | Database::Path(_) => "sqlite",
            Database::Url(url) => match url.split(':').next().unwrap_or_default() {
                "postgresql" => "postgres",
                "postgres" => "postgres",
                "mysql" => "mysql",
                _ => "sqlite",
            },
            _ => "pool",
        }
        .into();
        Ok(out)
    }

    /// Paths that differ between the effective forms of two configurations, with the value
    /// before and after.
    pub fn diff(&self, newer: &Config) -> Result<Vec<ConfigChange>> {
        let mut changes = Vec::new();
        compare("", &self.effective()?, &newer.effective()?, &mut changes);
        Ok(changes)
    }

    /// The extensions that this configuration needs.
    fn needed_features(&self) -> Result<Vec<&'static str>> {
        let mut needed = Vec::new();
        for name in &self.features {
            let known = SUPPORTED_FEATURES.iter().find(|known| *known == name);
            needed.push(*known.ok_or_else(|| Error::config("features"))?);
        }
        #[cfg(feature = "transforms")]
        if let Some(transforms) = &self.transforms {
            transforms.check()?;
            needed.push("transforms");
        }
        if self.settings.copies > 1 {
            needed.push("replicas");
            if self.settings.allow_deferred {
                needed.push("jobs");
            }
        }
        Ok(needed)
    }

    fn live(&self, snap: Snapshot) -> Live {
        let factories = self.drivers.iter().map(|(name, (_, factory))| (name.clone(), factory.clone())).collect();
        Live::new(snap, factories)
    }
}

impl fmt::Debug for Config {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Config")
            .field("settings", &self.settings)
            .field("database", &self.database)
            .finish_non_exhaustive()
    }
}

/// One difference between two configurations.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct ConfigChange {
    /// For example `providers[1].mode`.
    pub path: String,
    /// `None` when it was added.
    pub before: Option<Value>,
    /// `None` when it was removed.
    pub after: Option<Value>,
}

fn compare(path: &str, before: &Value, after: &Value, out: &mut Vec<ConfigChange>) {
    let mut each = |path: String, before: Option<&Value>, after: Option<&Value>| match (before, after) {
        (Some(before), Some(after)) => compare(&path, before, after, out),
        (before, after) => out.push(ConfigChange { path, before: before.cloned(), after: after.cloned() }),
    };
    match (before, after) {
        (Value::Object(a), Value::Object(b)) => {
            let names: std::collections::BTreeSet<_> = a.keys().chain(b.keys()).collect();
            for name in names {
                let dot = if path.is_empty() { "" } else { "." };
                each(format!("{path}{dot}{name}"), a.get(name), b.get(name));
            }
        }
        (Value::Array(a), Value::Array(b)) => {
            for index in 0..a.len().max(b.len()) {
                each(format!("{path}[{index}]"), a.get(index), b.get(index));
            }
        }
        _ if before != after => {
            out.push(ConfigChange { path: path.to_owned(), before: Some(before.clone()), after: Some(after.clone()) })
        }
        _ => {}
    }
}

fn built_in_drivers() -> Drivers {
    #[allow(unused_mut)]
    let mut drivers = Drivers::new();
    #[cfg(feature = "s3")]
    drivers.insert("s3".to_owned(), (BTreeMap::new(), Arc::new(crate::s3::backend)));
    #[cfg(any(feature = "azblob", feature = "gcs", all(feature = "fs", unix)))]
    {
        use crate::domain::config::built_in_capabilities as known;
        #[cfg(feature = "azblob")]
        drivers.insert("azblob".to_owned(), (known("azblob"), Arc::new(crate::azblob::backend)));
        #[cfg(feature = "gcs")]
        drivers.insert("gcs".to_owned(), (known("gcs"), Arc::new(crate::gcs::backend)));
        #[cfg(all(feature = "fs", unix))]
        drivers.insert("fs".to_owned(), (known("fs"), Arc::new(crate::fs::backend)));
    }
    drivers
}

/// Options of [`Client::put`].
#[derive(Clone, Debug, Default)]
pub struct PutOptions {
    /// Default `application/octet-stream`.
    pub content_type: Option<String>,
    /// Kept in the catalog, not sent to the provider.
    pub metadata: BTreeMap<String, String>,
    /// Kept in the catalog, and used by placement rules.
    pub tags: BTreeMap<String, String>,
    /// SHA-256 the content must have, as hex.
    pub sha256: Option<String>,
    /// Fails with `CONFLICT` when the key exists.
    pub if_absent: bool,
    /// Fails with `CONFLICT` when the route has another revision. 0 means that it does not exist.
    pub if_revision: Option<i64>,
    /// The same token and request give the same receipt, for at least 24 hours.
    pub idempotency_token: Option<String>,
    /// Only these providers.
    pub providers: Option<Vec<String>>,
    /// Only providers with these labels.
    pub labels: BTreeMap<String, String>,
}

/// Options of [`Client::presign_put`].
#[derive(Clone, Debug, Default)]
pub struct PresignPutOptions {
    /// Exact size of the upload.
    pub size: u64,
    /// Default `application/octet-stream`. The client has to send the same.
    pub content_type: Option<String>,
    /// SHA-256 the content must have, as hex.
    pub sha256: Option<String>,
    /// Validity. Default: the ticket time of the client, 300 s.
    pub expires_in: Option<Duration>,
    /// Who the ticket is for, for example a user id. Completing needs the same value.
    pub caller_scope: Option<String>,
    /// Kept in the catalog.
    pub metadata: BTreeMap<String, String>,
    /// Kept in the catalog, and used by placement rules.
    pub tags: BTreeMap<String, String>,
    /// Fails with `CONFLICT` when the key exists.
    pub if_absent: bool,
    /// Fails with `CONFLICT` when the route has another revision.
    pub if_revision: Option<i64>,
    /// The same token and request give the same upload.
    pub idempotency_token: Option<String>,
    /// Only these providers.
    pub providers: Option<Vec<String>>,
    /// Only providers with these labels.
    pub labels: BTreeMap<String, String>,
}

/// Stores, reads, signs and deletes objects by a stable key.
///
/// Make one and share it: a clone is cheap and is the same client. Nothing runs in the
/// background. Dropping a future stops the operation where it is; what it left is recorded
/// and cleaned up by [`Client::run_maintenance`].
#[derive(Clone)]
pub struct Client {
    engine: Arc<Engine>,
    access: Option<Arc<Access>>,
    /// What `reload` compares with.
    config: Arc<RwLock<Config>>,
}

impl fmt::Debug for Client {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Client").finish_non_exhaustive()
    }
}

impl Client {
    /// Opens the catalog and checks the configuration against it. No provider is contacted.
    pub async fn open(config: Config) -> Result<Client> {
        let snap = config.snapshot()?;
        let features = config.needed_features()?;
        let db = Db::open(&config.database, config.allow_ephemeral, config.random.clone()).await?;
        let clock: Arc<dyn Clock> = match &config.clock {
            Some(clock) => clock.clone(),
            None => Arc::new(SystemClock),
        };
        let apply = config.migrations == Migrations::Auto;
        let gate = match prepare(&db, &[], apply, clock.now_ms()).await {
            Ok(gate) => gate,
            Err(error) => {
                db.close().await;
                return Err(error);
            }
        };
        let engine = Engine {
            db,
            health: Health::default(),
            injected_clock: config.clock.is_some(),
            clock,
            offset: AtomicI64::new(0),
            random: config.random.clone(),
            authorizer: config.authorizer.clone(),
            content_policy: config.content_policy.clone(),
            on_event: config.on_event.clone(),
            log_keys: config.log_keys,
            closed: AtomicBool::new(false),
            gate,
            may_migrate: apply,
            cache: config.cache.map(|(most, largest)| Cache::new(most, largest)),
            #[cfg(feature = "transforms")]
            transforms: config.transforms.clone(),
            meter: RwLock::new(None),
            seen: AtomicU32::new(0),
            live: RwLock::new(Arc::new(config.live(snap))),
            #[cfg(test)]
            stop_at: std::sync::Mutex::new(None),
        };
        let checked = async {
            engine.sync_clock().await?;
            let live = engine.current();
            check_records(&engine.db, &live.snap, config.adopt_policy, engine.now()).await?;
            // Tells what this namespace records, also when this configuration does not mention it.
            engine.features().await?;
            engine.activate(&features).await
        };
        if let Err(error) = checked.await {
            engine.db.close().await;
            return Err(error);
        }
        Ok(Client { engine: Arc::new(engine), access: None, config: Arc::new(RwLock::new(config)) })
    }

    /// Makes the missing tables. For [`Migrations::Manual`], before the client opens.
    ///
    /// With an authorizer in the configuration, `principal` has to be somebody it allows.
    pub async fn migrate(config: &Config, principal: Option<&str>) -> Result<()> {
        if let Some(authorizer) = &config.authorizer {
            let request = AccessRequest {
                principal: principal.ok_or_else(|| Error::new(Code::AccessDenied))?.to_owned(),
                action: "maintain",
                namespace: config.settings.namespace.clone(),
                key: None,
                target_key: None,
                prefix: None,
                generation: None,
                attributes: BTreeMap::new(),
            };
            let until = tokio::time::Instant::now() + config.settings.timeouts.operation;
            ask(authorizer.as_ref(), &request, until).await?;
        }
        let features = config.needed_features()?;
        let db = Db::open(&config.database, config.allow_ephemeral, config.random.clone()).await?;
        let now = match &config.clock {
            Some(clock) => clock.now_ms(),
            None => SystemClock.now_ms(),
        };
        let done = prepare(&db, &features, true, now).await;
        db.close().await;
        done.map(|_| ())
    }

    /// The same client, acting for someone. The authorizer sees both values.
    #[must_use]
    pub fn for_principal(&self, principal: impl Into<String>, attributes: BTreeMap<String, String>) -> Client {
        Client {
            engine: self.engine.clone(),
            config: self.config.clone(),
            access: Some(Arc::new(Access { principal: principal.into(), attributes })),
        }
    }

    /// Stores an object. It becomes visible when it is complete and checked, never before.
    pub async fn put(&self, key: &str, body: impl Into<Body>, options: PutOptions) -> Result<Receipt> {
        let wish = Wish {
            key: key.to_owned(),
            size: 0,
            content_type: options.content_type,
            metadata: options.metadata,
            tags: options.tags,
            sha256: options.sha256,
            if_absent: options.if_absent,
            if_revision: options.if_revision,
            providers: options.providers,
            labels: options.labels,
            caller_scope: None,
            token: options.idempotency_token,
            part_size: None,
        };
        self.engine.put(&self.access, body.into(), wish).await
    }

    /// Opens an object. The checks of length and SHA-256 come at the end of the stream.
    pub async fn get(&self, key: &str, options: GetOptions) -> Result<Object> {
        self.engine.get(&self.access, key, options).await
    }

    /// Facts from the catalog. No provider is asked.
    pub async fn head(&self, key: &str) -> Result<ObjectInfo> {
        self.engine.head_object(&self.access, key, false).await
    }

    /// Like [`Client::head`], and asks the provider whether the copy is still there.
    pub async fn verify(&self, key: &str) -> Result<ObjectInfo> {
        self.engine.head_object(&self.access, key, true).await
    }

    /// Whether the key exists. An error stays an error.
    pub async fn exists(&self, key: &str) -> Result<bool> {
        match self.head(key).await {
            Ok(_) => Ok(true),
            Err(error) if error.code() == Code::NotFound => Ok(false),
            Err(error) => Err(error),
        }
    }

    /// Signs a URL that delivers the current generation without credentials.
    pub async fn presign_get(&self, key: &str, options: PresignGetOptions) -> Result<SignedDownload> {
        self.engine.presign_get(&self.access, key, options).await
    }

    /// Makes a ticket for an upload that goes straight to the provider. The key does not change
    /// before [`Client::complete_upload`].
    pub async fn presign_put(&self, key: &str, options: PresignPutOptions) -> Result<UploadTicket> {
        let wish = Wish {
            key: key.to_owned(),
            size: options.size,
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
            part_size: None,
        };
        self.engine.presign_put(&self.access, wish, options.expires_in).await
    }

    /// Checks a direct upload and publishes it. Repeating it returns the same receipt.
    pub async fn complete_upload(&self, upload_id: &str, caller_scope: Option<&str>) -> Result<Receipt> {
        self.engine.complete_upload(&self.access, upload_id, caller_scope).await
    }

    /// Gives up a direct upload. Nothing can be published afterwards. Can be repeated.
    pub async fn abort_upload(&self, upload_id: &str, caller_scope: Option<&str>) -> Result<()> {
        self.engine.abort_upload(&self.access, upload_id, caller_scope).await
    }

    /// What became of an operation, by the id of a receipt, ticket or error.
    pub async fn transfer_status(&self, operation_id: &str) -> Result<TransferStatus> {
        self.engine.transfer_status(&self.access, operation_id).await
    }

    /// Deletes an object. The key is gone at once; the receipt says whether the bytes are.
    /// With `if_revision` another revision is a `CONFLICT`.
    pub async fn delete(&self, key: &str, if_revision: Option<i64>) -> Result<DeleteReceipt> {
        self.engine.delete(&self.access, key, if_revision).await
    }

    /// Copies an object. The new one has a life of its own.
    pub async fn copy(&self, from: &str, to: &str, options: CopyOptions) -> Result<Receipt> {
        self.engine.copy_object(&self.access, from, to, options).await
    }

    /// Copies an object, then deletes the old key, but only if it is still what was copied.
    pub async fn move_object(&self, from: &str, to: &str, options: CopyOptions) -> Result<MoveReceipt> {
        self.engine.move_object(&self.access, from, to, options).await
    }

    /// Starts a job that moves every object below one prefix to another. Existing keys are not
    /// replaced. Follow it with [`Client::jobs`].
    pub async fn move_prefix(&self, from: &str, to: &str, allow_transfer: bool) -> Result<JobInfo> {
        self.engine.move_prefix(&self.access, from, to, allow_transfer).await
    }

    /// Lists live objects in the byte order of their keys.
    pub async fn list(&self, options: ListOptions) -> Result<ListPage> {
        self.engine.list(&self.access, options).await
    }

    /// Where an object is, also when it was deleted.
    pub async fn locate(&self, key: &str) -> Result<Location> {
        self.engine.locate(&self.access, key).await
    }

    /// What is counted per billing group. Estimates: the invoice of the provider decides.
    pub async fn usage(&self) -> Result<UsageReport> {
        self.engine.usage(&self.access).await
    }

    /// What this process knows about its providers. With `probe` it asks each of them.
    pub async fn health(&self, probe: bool) -> Result<Vec<ProviderHealth>> {
        self.engine.health(&self.access, probe).await
    }

    /// Where a write would go, and why. Nothing is reserved.
    pub async fn explain_write(&self, key: &str, options: ExplainOptions) -> Result<Decision> {
        self.engine.explain_write(&self.access, key, options).await
    }

    /// Where a read would go, and why.
    pub async fn explain_read(&self, key: &str) -> Result<ReadDecision> {
        self.engine.explain_read(&self.access, key).await
    }

    /// Versions, features and the state of the connection pool.
    pub async fn inspect(&self) -> Result<Inspection> {
        self.engine.inspect(&self.access).await
    }

    /// Finishes or cleans up what crashed operations left, deletes bytes that nobody refers to
    /// and removes old rows. Nothing calls it for you.
    pub async fn run_maintenance(&self, options: MaintenanceOptions) -> Result<MaintenanceReport> {
        self.engine.maintain(&self.access, &options, false).await
    }

    /// [`Client::run_maintenance`] for pending deletions only.
    pub async fn cleanup(&self, options: MaintenanceOptions) -> Result<MaintenanceReport> {
        self.engine.maintain(&self.access, &options, true).await
    }

    /// Long work: repairs, backfills and the like.
    pub fn jobs(&self) -> Jobs<'_> {
        Jobs { engine: &self.engine, access: &self.access }
    }

    /// Old versions of objects, retention and legal hold.
    pub fn versions(&self) -> Versions<'_> {
        Versions { engine: &self.engine, access: &self.access }
    }

    /// Copies of objects at more than one provider.
    pub fn replicas(&self) -> Replicas<'_> {
        Replicas { engine: &self.engine, access: &self.access }
    }

    /// Checks of the stored bytes.
    pub fn scrub(&self) -> Scrub<'_> {
        Scrub { engine: &self.engine, access: &self.access }
    }

    /// Uploads in parts that can go on after a crash.
    pub fn uploads(&self) -> Uploads<'_> {
        Uploads { engine: &self.engine, access: &self.access }
    }

    /// Keys of encrypted objects.
    #[cfg(feature = "transforms")]
    pub fn encryption(&self) -> Encryption<'_> {
        Encryption { engine: &self.engine, access: &self.access }
    }

    /// What the cache holds. `None` without one.
    pub fn cache_stats(&self) -> Option<CacheStats> {
        self.engine.cache.as_ref().map(Cache::stats)
    }

    /// Empties the cache.
    pub fn clear_cache(&self) {
        if let Some(cache) = &self.engine.cache {
            cache.clear();
        }
    }

    /// Changes to a bucket.
    pub fn admin(&self) -> Admin<'_> {
        Admin { engine: &self.engine, access: &self.access }
    }

    /// Who changed what.
    pub fn audit(&self) -> Audit<'_> {
        Audit { engine: &self.engine, access: &self.access }
    }

    /// Counts and durations of requests in this process.
    pub fn metrics(&self) -> Metrics<'_> {
        Metrics { engine: &self.engine }
    }

    /// Changes as events that are delivered at least once.
    pub fn outbox(&self) -> Outbox<'_> {
        Outbox { engine: &self.engine, access: &self.access }
    }

    /// Rules that delete objects and old versions.
    pub fn lifecycle(&self) -> Lifecycle<'_> {
        Lifecycle { engine: &self.engine, access: &self.access }
    }

    /// Leaving a provider.
    pub fn drain(&self) -> Drain<'_> {
        Drain { engine: &self.engine, access: &self.access }
    }

    /// Objects that are in a bucket already.
    pub fn imports(&self) -> Imports<'_> {
        Imports { engine: &self.engine, access: &self.access }
    }

    /// Objects out of this namespace, into it, and from another one.
    pub fn portability(&self) -> Portability<'_> {
        Portability { engine: &self.engine, access: &self.access }
    }

    /// Backup and restore of the catalog.
    #[cfg(feature = "backup")]
    pub fn backups(&self) -> Backups<'_> {
        Backups { engine: &self.engine, access: &self.access }
    }

    /// Moving the catalog to another database.
    pub fn relocation(&self) -> Relocation<'_> {
        Relocation { engine: &self.engine, access: &self.access }
    }

    pub(crate) fn parts(&self) -> (&Arc<Engine>, &Option<Arc<Access>>) {
        (&self.engine, &self.access)
    }

    /// Switches to a new configuration at once, or keeps the old one and fails. Namespace,
    /// database and the place behind a provider id cannot change.
    ///
    /// Providers, policy, limits, retries and times are taken from `config`. Hooks, clock and
    /// authorizer stay as they were when the client opened.
    pub async fn reload(&self, config: Config) -> Result<()> {
        let call = self.engine.begin(&self.access)?;
        self.engine.authorize(&call, "maintain", None).await?;
        let snap = config.snapshot()?;
        let features = config.needed_features()?;
        let old = self.config.read().unwrap_or_else(PoisonError::into_inner).clone();
        let conflict = |path: &str| Err(Error::detail(Code::ConfigConflict, path));
        if snap.namespace != old.settings.namespace {
            return conflict("namespace");
        }
        if !config.database.same(&old.database) {
            return conflict("database");
        }
        check_records(&self.engine.db, &snap, config.adopt_policy, self.engine.now()).await?;
        self.engine.activate(&features).await?;
        let live = Arc::new(config.live(snap));
        *self.engine.live.write().unwrap_or_else(PoisonError::into_inner) = live;
        *self.config.write().unwrap_or_else(PoisonError::into_inner) = config;
        Ok(())
    }

    /// Refuses new calls and closes the database pool, if the client opened it.
    pub async fn close(&self) {
        self.engine.closed.store(true, Ordering::Relaxed);
        self.engine.db.close().await;
    }

    #[cfg(test)]
    pub(crate) fn engine(&self) -> &Arc<Engine> {
        &self.engine
    }
}
