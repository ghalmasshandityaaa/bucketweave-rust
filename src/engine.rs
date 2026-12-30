//! Shared state of a client and the helpers every use case needs.

use crate::body;
use crate::catalog::{
    Db, Fail, Features, Gate, Reads, SUPPORTED_FEATURES, Transfer, Tx, activate, args, key, transact,
};
use crate::domain::cache::Cache;
use crate::domain::config::{Snapshot, Target};
use crate::domain::event::{Event, key_hash};
use crate::domain::failure::Class;
use crate::domain::limits::{Charges, Metric, Op, OpCounts, op_metrics};
use crate::domain::meter::Meter;
use crate::domain::names::random_id;
use crate::error::{Code, Error, Result};
use crate::health::{Change, Health, Traffic};
use crate::ports::{AccessRequest, Authorizer, Backend, BackendFactory, Clock, ContentPolicy, ProviderError, Random};
use futures_util::FutureExt;
use std::collections::BTreeMap;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock, PoisonError, RwLock};
use std::time::Duration;
use tokio::time::Instant;

pub(crate) const LEASE_MARGIN_MS: i64 = 30_000;
pub(crate) const WRITE_FENCE: &str = "meta:fence";
/// Present while the copies of a restored catalog are not checked: nothing may be deleted.
pub(crate) const RESTORED: &str = "meta:restored";
/// Begins the names of the rows with the place of a target.
pub(crate) const PLACE: &str = "meta:place:";

/// Namespace of the rows that concern the whole database.
pub(crate) const SHARED: &str = "";

/// Name of the row that holds the billing group of a target.
pub(crate) fn scope_row(target_fp: &str) -> String {
    format!("meta:scope:{target_fp}")
}

pub(crate) type EventFn = Arc<dyn Fn(&Event) + Send + Sync>;

/// Who is asking.
#[derive(Clone, Debug, Default)]
pub(crate) struct Access {
    pub principal: String,
    pub attributes: BTreeMap<String, String>,
}

/// A configuration with the backends made from it.
pub(crate) struct Live {
    pub snap: Snapshot,
    backends: Vec<OnceLock<Arc<Backend>>>,
    factories: BTreeMap<String, BackendFactory>,
}

impl Live {
    pub(crate) fn new(snap: Snapshot, factories: BTreeMap<String, BackendFactory>) -> Self {
        Live { backends: snap.targets.iter().map(|_| OnceLock::new()).collect(), snap, factories }
    }

    /// The backend of a target, made when it is first used.
    pub(crate) fn backend(&self, target: &Target) -> Result<Arc<Backend>> {
        let slot = &self.backends[target.ordinal];
        if let Some(backend) = slot.get() {
            return Ok(backend.clone());
        }
        let fail = || Error::config(format!("providers[{}]", target.ordinal));
        let make = self.factories.get(&target.driver).ok_or_else(fail)?;
        let backend = make(target, self.snap.timeouts.connect).map_err(|error| fail().with_native(Some(error)))?;
        Ok(slot.get_or_init(|| Arc::new(backend)).clone())
    }

    /// The billing group that bytes without charges of their own count for.
    pub(crate) async fn scope(
        &self,
        on: &mut impl Reads,
        namespace: &str,
        provider_id: &str,
        target_fp: &str,
    ) -> std::result::Result<String, Fail> {
        if let Some(target) = self.snap.recorded(provider_id, target_fp) {
            return Ok(target.group.clone());
        }
        // No longer configured: as it was recorded, and else it had its own.
        let sql = "SELECT value FROM bucketweave_cursors WHERE namespace = ? AND name = ?";
        let rows = on.rows(sql, args![key(namespace), &scope_row(target_fp)]).await?;
        Ok(rows.first().map(|row| row.text(0)).transpose()?.unwrap_or_else(|| provider_id.to_owned()))
    }
}

pub(crate) struct Engine {
    pub db: Db,
    pub live: RwLock<Arc<Live>>,
    pub health: Health,
    pub clock: Arc<dyn Clock>,
    /// Clock of the database server minus the local one, in ms.
    pub offset: AtomicI64,
    pub injected_clock: bool,
    pub random: Arc<dyn Random>,
    pub authorizer: Option<Arc<dyn Authorizer>>,
    pub content_policy: Option<Arc<dyn ContentPolicy>>,
    pub on_event: Option<EventFn>,
    pub log_keys: bool,
    pub closed: AtomicBool,
    pub gate: Gate,
    /// Counts requests while the application wants that.
    pub meter: RwLock<Option<Meter>>,
    /// Whether an extension may make its tables when it is first used.
    pub may_migrate: bool,
    pub cache: Option<Cache>,
    #[cfg(feature = "transforms")]
    pub transforms: Option<crate::usecases::sealing::Transforms>,
    /// The features this client has seen, as bits in the order of [`SUPPORTED_FEATURES`]. They
    /// are never turned off.
    pub seen: AtomicU32,
    #[cfg(test)]
    pub stop_at: std::sync::Mutex<Option<(&'static str, Arc<tokio::sync::Notify>)>>,
}

/// One call of the application.
#[derive(Clone)]
pub(crate) struct Call {
    pub live: Arc<Live>,
    pub access: Option<Arc<Access>>,
    /// Holder of the leases this call takes. Two calls of one client are strangers.
    pub owner: String,
    pub deadline: Instant,
    /// The deadline by the clock of the catalog.
    pub deadline_ms: i64,
    /// Set for work that nobody asked for just now: `maintenance` or `import`.
    pub origin: Option<&'static str>,
    /// The object is an old version that becomes current again.
    pub restores: bool,
}

impl Call {
    pub(crate) fn snap(&self) -> &Snapshot {
        &self.live.snap
    }

    pub(crate) fn namespace(&self) -> &str {
        &self.live.snap.namespace
    }

    pub(crate) fn remaining_ms(&self) -> i64 {
        let left = self.deadline.saturating_duration_since(Instant::now());
        left.as_millis() as i64
    }

    pub(crate) fn is_over(&self) -> bool {
        Instant::now() >= self.deadline
    }

    pub(crate) fn lease_until(&self) -> i64 {
        self.deadline_ms + LEASE_MARGIN_MS
    }
}

/// Requests that were sent, to be counted.
#[derive(Clone, Debug, Default)]
pub(crate) struct Sent {
    pub ops: OpCounts,
    pub ingress: i64,
    pub egress: i64,
}

impl Sent {
    pub(crate) fn one(op: Op) -> Self {
        let mut sent = Sent::default();
        sent.add(op);
        sent
    }

    pub(crate) fn add(&mut self, op: Op) {
        *self.ops.entry(op).or_insert(0) += 1;
    }

    /// Only metrics that the group limits are counted.
    pub(crate) fn charges(&self, target: &Target, now: i64) -> Vec<crate::domain::limits::Charge> {
        let mut needs = op_metrics(&target.operations, &self.ops);
        needs.insert(Metric::Ingress, self.ingress);
        needs.insert(Metric::Egress, self.egress);
        let mut charges = Charges::default();
        charges.add(&target.group, &target.limits, &needs, now);
        charges.into_vec()
    }
}

/// Why a request to a provider gave nothing.
pub(crate) enum Missed {
    /// The operation ran out of time.
    Deadline,
    Failed(ProviderError),
}

impl Missed {
    pub(crate) fn into_error(self, target: &Target) -> Error {
        match self {
            Missed::Deadline => Error::new(Code::Timeout),
            Missed::Failed(error) => provider_error(error, target),
        }
    }
}

/// The public error of a failure class.
pub(crate) fn provider_error(error: ProviderError, target: &Target) -> Error {
    let code = if error.unsupported { Code::Unsupported } else { error.class.code() };
    Error::new(code)
        .with_provider(&target.id)
        .with_cause(error.class)
        .with_retry_after(error.retry_after_ms)
        .with_no_bucket(error.no_bucket)
        .with_native(error.native)
}

pub(crate) fn unsupported(target: &Target, capability: &str) -> Error {
    Error::detail(Code::Unsupported, format!("capability {capability}")).with_provider(&target.id)
}

/// What an action is about, for the authorizer.
#[derive(Clone, Copy, Default)]
pub(crate) struct About<'a> {
    pub key: Option<&'a str>,
    pub target_key: Option<&'a str>,
    pub prefix: Option<&'a str>,
    pub generation: Option<&'a str>,
}

/// Facts of an event besides its type.
#[derive(Default)]
pub(crate) struct Facts<'a> {
    pub operation: Option<&'a str>,
    pub key: Option<&'a str>,
    pub generation: Option<&'a str>,
    pub revision: Option<i64>,
    pub provider: Option<&'a str>,
    pub duration_ms: Option<u64>,
    pub bytes: Option<i64>,
    pub code: Option<&'static str>,
    /// What the outcome says, when it is not `ok` or `failed`.
    pub outcome: Option<&'static str>,
}

impl<'a> Facts<'a> {
    pub(crate) fn of(transfer: &'a Transfer) -> Self {
        Facts {
            operation: Some(&transfer.id),
            key: Some(&transfer.key),
            generation: Some(&transfer.generation),
            provider: Some(&transfer.provider_id),
            bytes: Some(transfer.size),
            ..Facts::default()
        }
    }
}

impl Engine {
    pub(crate) fn now(&self) -> i64 {
        self.clock.now_ms() + self.offset.load(Ordering::Relaxed)
    }

    pub(crate) fn current(&self) -> Arc<Live> {
        self.live.read().unwrap_or_else(PoisonError::into_inner).clone()
    }

    /// Asks a database server for its time. An injected clock is used as it is.
    pub(crate) async fn sync_clock(&self) -> Result<()> {
        if self.injected_clock {
            return Ok(());
        }
        let before = self.clock.now_ms();
        if let Some(server) = self.db.server_time().await? {
            let middle = before + (self.clock.now_ms() - before) / 2;
            self.offset.store(server - middle, Ordering::Relaxed);
        }
        Ok(())
    }

    pub(crate) fn begin(&self, access: &Option<Arc<Access>>) -> Result<Call> {
        if self.authorizer.is_some() && access.is_none() {
            return Err(Error::new(Code::AccessDenied));
        }
        self.begin_unasked(access.clone())
    }

    /// A call that the library makes for itself.
    pub(crate) fn begin_unasked(&self, access: Option<Arc<Access>>) -> Result<Call> {
        if self.closed.load(Ordering::Relaxed) {
            return Err(Error::new(Code::Closed));
        }
        let live = self.current();
        let limit = live.snap.timeouts.operation;
        Ok(Call {
            access,
            owner: random_id(),
            deadline: Instant::now() + limit,
            deadline_ms: self.now() + limit.as_millis() as i64,
            origin: None,
            restores: false,
            live,
        })
    }

    /// The same caller with a lease and a time of its own, for one item of a longer work.
    pub(crate) fn renewed(&self, call: &Call) -> Call {
        let limit = call.snap().timeouts.operation;
        Call {
            owner: random_id(),
            deadline: Instant::now() + limit,
            deadline_ms: self.now() + limit.as_millis() as i64,
            ..call.clone()
        }
    }

    pub(crate) async fn authorize(&self, call: &Call, action: &'static str, key: Option<&str>) -> Result<()> {
        self.authorize_with(call, action, key, None).await
    }

    pub(crate) async fn authorize_with(
        &self,
        call: &Call,
        action: &'static str,
        key: Option<&str>,
        prefix: Option<&str>,
    ) -> Result<()> {
        self.authorize_about(call, action, About { key, prefix, ..About::default() }).await
    }

    pub(crate) async fn authorize_about(&self, call: &Call, action: &'static str, about: About<'_>) -> Result<()> {
        let Some(authorizer) = &self.authorizer else {
            return Ok(());
        };
        let access = call.access.as_ref().ok_or_else(|| Error::new(Code::AccessDenied))?;
        let request = AccessRequest {
            principal: access.principal.clone(),
            action,
            namespace: call.namespace().to_owned(),
            key: about.key.map(Into::into),
            target_key: about.target_key.map(Into::into),
            prefix: about.prefix.map(Into::into),
            generation: about.generation.map(Into::into),
            attributes: access.attributes.clone(),
        };
        let asked = ask(authorizer.as_ref(), &request, call.deadline).await;
        if asked.is_err() && self.has_seen("audit") {
            let key = about.key.map(str::to_owned);
            // A catalog that is away does not turn the denial into another error.
            let _ = Box::pin(self.audit_denied(call, action, key)).await;
        }
        asked
    }

    /// Something that happened, for the application or the outbox.
    pub(crate) fn event(&self, kind: &'static str, facts: Facts<'_>) -> Event {
        let live = self.current();
        let namespace = &live.snap.namespace;
        Event {
            v: 1,
            id: random_id(),
            kind,
            at: self.now(),
            namespace: namespace.clone(),
            operation_id: facts.operation.map(Into::into),
            key_hash: facts.key.map(|key| key_hash(namespace, key)),
            key: facts.key.filter(|_| self.log_keys).map(Into::into),
            generation: facts.generation.map(Into::into),
            revision: facts.revision,
            provider_id: facts.provider.map(Into::into),
            duration_ms: facts.duration_ms,
            bytes: facts.bytes.and_then(|bytes| u64::try_from(bytes).ok()),
            outcome: match facts.code {
                _ if facts.outcome.is_some() => facts.outcome.unwrap_or_default(),
                Some(code) if code == Code::AccessDenied.as_str() => "denied",
                Some(_) => "failed",
                None => "ok",
            },
            code: facts.code,
        }
    }

    pub(crate) fn emit(&self, kind: &'static str, facts: Facts<'_>) {
        let Some(on_event) = &self.on_event else {
            return;
        };
        let event = self.event(kind, facts);
        // An application's callback must not change the outcome of the operation.
        let _ = catch_unwind(AssertUnwindSafe(|| on_event(&event)));
    }

    /// Runs one request to a provider within the deadline and the time without progress, and
    /// keeps what it says about the health of the target.
    pub(crate) async fn request<T>(
        &self,
        call: &Call,
        target: &Target,
        op: Op,
        traffic: Traffic,
        progress: impl Fn() -> u64,
        work: impl Future<Output = std::result::Result<T, ProviderError>>,
    ) -> std::result::Result<T, Missed> {
        self.request_with(call, target, op, traffic, progress, None, work).await
    }

    /// A request that sends a body of the application, which can be what is wrong.
    pub(crate) async fn request_body<T>(
        &self,
        call: &Call,
        target: &Target,
        op: Op,
        body: &body::Meter,
        work: impl Future<Output = std::result::Result<T, ProviderError>>,
    ) -> std::result::Result<T, Missed> {
        self.request_with(call, target, op, Traffic::Write, || body.progress(), Some(body), work).await
    }

    #[allow(clippy::too_many_arguments)]
    async fn request_with<T>(
        &self,
        call: &Call,
        target: &Target,
        op: Op,
        traffic: Traffic,
        progress: impl Fn() -> u64,
        body: Option<&body::Meter>,
        work: impl Future<Output = std::result::Result<T, ProviderError>>,
    ) -> std::result::Result<T, Missed> {
        let started = self.now();
        let asked = self.health.start(&target.fp, traffic, started);
        let idle = call.snap().timeouts.attempt_idle;
        let mut work = std::pin::pin!(work);
        let mut seen = progress();
        let mut since = Instant::now();
        let result = loop {
            let wake = (since + idle).min(call.deadline);
            tokio::select! {
                biased;
                result = &mut work => break result.map_err(Missed::Failed),
                () = tokio::time::sleep_until(wake) => {
                    if call.is_over() {
                        break Err(Missed::Deadline);
                    }
                    let now = progress();
                    if now == seen {
                        let silent = Err(Missed::Failed(ProviderError::new(Class::Transient)));
                        if body.is_some_and(body::Meter::waits) {
                            return silent;
                        }
                        break silent;
                    }
                    (seen, since) = (now, Instant::now());
                }
            }
        };
        let now = self.now();
        let failed = match &result {
            Ok(_) => None,
            // Too little time was left, or the body broke; that says nothing about the provider.
            Err(Missed::Deadline) => return result,
            Err(_) if body.is_some_and(body::Meter::has_fault) => return result,
            Err(Missed::Failed(error)) => Some(error),
        };
        if let Some(error) = failed
            && error.class == Class::Throttled
            && let Some(ms) = error.retry_after_ms
        {
            let until = now.saturating_add(i64::try_from(ms).unwrap_or(i64::MAX));
            self.health.throttle(&target.fp, until);
        }
        let class = failed.map(|error| error.class);
        if let Some(meter) = &*self.meter.read().unwrap_or_else(PoisonError::into_inner) {
            meter.record(&target.id, op, class.map_or("ok", Class::as_str), now - started, now);
        }
        let change = asked.finish(class, now);
        let facts = || Facts {
            provider: Some(&target.id),
            duration_ms: u64::try_from(now - started).ok(),
            code: class.map(Class::as_str),
            ..Facts::default()
        };
        self.emit("provider.attempt", facts());
        match change {
            Some(Change::Opened) => self.emit("provider.opened", Facts { outcome: Some(traffic.as_str()), ..facts() }),
            Some(Change::Closed) => self.emit("provider.closed", Facts { outcome: Some(traffic.as_str()), ..facts() }),
            None => {}
        }
        result
    }

    /// A request that shows no progress while it runs: only the deadline ends it.
    pub(crate) async fn request_quiet<T>(
        &self,
        call: &Call,
        target: &Target,
        op: Op,
        traffic: Traffic,
        work: impl Future<Output = std::result::Result<T, ProviderError>>,
    ) -> std::result::Result<T, Missed> {
        let asked = AtomicU64::new(0);
        self.request(call, target, op, traffic, || asked.fetch_add(1, Ordering::Relaxed), work).await
    }

    /// Counts requests that no transfer reserved. Costs nothing when the group has no limit.
    pub(crate) async fn record(&self, target: &Target, sent: &Sent) -> Result<()> {
        let now = self.now();
        let charges = sent.charges(target, now);
        if charges.is_empty() {
            return Ok(());
        }
        transact!(&self.db, tx => {
            let mut ledger = crate::catalog::Ledger::default();
            ledger.commit(&charges);
            tx.count_reads(ledger, now).await?;
            Ok(())
        })?;
        Ok(())
    }

    /// Refuses a change of the catalog that this build must not make, and tells which features
    /// the change has to respect. Asked after the locks of the transaction are held, so that a
    /// pause or a feature that somebody waited for with the same locks is seen.
    pub(crate) async fn check_writable(&self, tx: &mut Tx, namespace: &str) -> std::result::Result<Features, Fail> {
        if let Some(id) = &self.gate.writes_blocked_by {
            let detail = format!("migration {id} needs a newer version of this library");
            return Err(Error::detail(Code::Schema, detail).into());
        }
        let shared = tx.cursors(SHARED, &[WRITE_FENCE.to_owned()]).await?;
        if !shared.is_empty() {
            return Err(Error::detail(Code::CatalogUnavailable, "writes are paused").into());
        }
        let features = tx.features(namespace).await?;
        if let Some(name) = features.unknown() {
            return Err(Error::detail(Code::Unsupported, format!("feature {name}")).into());
        }
        self.saw(features.names());
        Ok(features)
    }

    fn saw<'a>(&self, names: impl Iterator<Item = &'a str>) {
        let bits = names.filter_map(feature_bit).fold(0, |all, bit| all | bit);
        self.seen.fetch_or(bits, Ordering::Relaxed);
    }

    /// Whether this client knows that the feature is on. Only what must be right asks the catalog.
    pub(crate) fn has_seen(&self, feature: &str) -> bool {
        feature_bit(feature).is_some_and(|bit| self.seen.load(Ordering::Relaxed) & bit != 0)
    }

    /// The features, for something that only reads.
    pub(crate) async fn features(&self) -> Result<Features> {
        let features = (&self.db).features(&self.current().snap.namespace).await?;
        self.saw(features.names());
        Ok(features)
    }

    /// Turns features on for good, for a call that needs them. Never for a read.
    pub(crate) async fn activate(&self, wanted: &[&'static str]) -> Result<()> {
        if let Some(name) = wanted.iter().find(|name| !SUPPORTED_FEATURES.contains(name)) {
            return Err(Error::detail(Code::Unsupported, format!("feature {name}")));
        }
        if wanted.iter().all(|name| self.has_seen(name)) {
            return Ok(());
        }
        let known = self.features().await?;
        if !wanted.iter().all(|name| known.has(name)) {
            if let Some(id) = &self.gate.writes_blocked_by {
                let detail = format!("migration {id} needs a newer version of this library");
                return Err(Error::detail(Code::Schema, detail));
            }
            let namespace = self.current().snap.namespace.clone();
            activate(&self.db, &namespace, wanted, self.may_migrate, self.now()).await?;
        }
        self.saw(wanted.iter().copied());
        Ok(())
    }

    pub(crate) async fn sleep(&self, ms: i64) {
        if ms > 0 {
            self.clock.sleep(Duration::from_millis(ms as u64)).await;
        }
    }

    /// Where a test can stop an operation as a crash would.
    #[cfg(test)]
    pub(crate) async fn checkpoint(&self, name: &'static str) {
        let stop = self.stop_at.lock().unwrap().clone();
        if let Some((_, reached)) = stop.filter(|(wanted, _)| *wanted == name) {
            reached.notify_one();
            std::future::pending::<()>().await;
        }
    }

    #[cfg(not(test))]
    #[inline(always)]
    pub(crate) async fn checkpoint(&self, _name: &'static str) {}
}

/// Asks an authorizer. A panic, or no answer in time, denies.
pub(crate) async fn ask(authorizer: &dyn Authorizer, request: &AccessRequest, until: Instant) -> Result<()> {
    // The block keeps a panic before the first await inside as well.
    let asked = AssertUnwindSafe(async { authorizer.allow(request).await }).catch_unwind();
    match tokio::time::timeout_at(until, asked).await {
        Ok(Ok(true)) => Ok(()),
        _ => Err(Error::new(Code::AccessDenied)),
    }
}

fn feature_bit(name: &str) -> Option<u32> {
    SUPPORTED_FEATURES.iter().position(|known| *known == name).map(|at| 1 << at)
}
