//! A storage backend in memory with scripted faults, a clock that only moves when told, and
//! a database per test.

use crate::catalog::{Db, transact};
use crate::domain::failure::{Answer, Class};
use crate::domain::limits::{Metric, Op, parse_charges};
use crate::ports::*;
use crate::*;
use bytes::Bytes;
use futures_util::{StreamExt, stream};
use md5::{Digest, Md5};
use std::collections::BTreeMap;
use std::result::Result;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::Notify;

pub const T0: i64 = 1_798_372_800_000;
pub const DAY: i64 = 86_400_000;

/// Milliseconds since the epoch that move only by `advance` and by waiting for a retry.
#[derive(Clone)]
pub struct TestClock(pub Arc<AtomicI64>);

impl TestClock {
    pub fn new() -> Self {
        TestClock(Arc::new(AtomicI64::new(T0)))
    }

    pub fn advance(&self, ms: i64) {
        self.0.fetch_add(ms, Ordering::SeqCst);
    }
}

impl Clock for TestClock {
    fn now_ms(&self) -> i64 {
        self.0.load(Ordering::SeqCst)
    }

    fn sleep(&self, time: Duration) -> BoxFuture<'static, ()> {
        self.advance(time.as_millis() as i64);
        Box::pin(std::future::ready(()))
    }
}

pub struct Unit(pub f64);

impl Random for Unit {
    fn unit(&self) -> f64 {
        self.0
    }
}

#[derive(Clone, Debug)]
pub struct Stored1 {
    pub bytes: Bytes,
    pub content_type: String,
}

#[derive(Clone, Debug)]
pub enum Fault {
    /// Nothing was sent.
    Refuse,
    /// Status, code and `Retry-After` in ms. Nothing is stored.
    Answer(u16, Option<&'static str>, Option<u64>),
    /// It is carried out, but the answer is lost.
    Lost,
    /// The connection breaks before it is carried out.
    Broken,
    /// Other bytes are stored than were sent.
    Corrupt,
    /// Other bytes are stored, and the answer is lost.
    Garbled,
    /// Works as it should; keeps the place of a request in a script.
    Fine,
    /// Waits until the test says so, then goes on.
    Hold(Arc<Hold>),
}

#[derive(Debug, Default)]
pub struct Hold {
    pub reached: Notify,
    pub go_on: Notify,
}

#[derive(Default)]
pub struct Memory {
    pub objects: Mutex<BTreeMap<String, Stored1>>,
    /// Open uploads in parts, by key and id.
    pub uploads: Mutex<BTreeMap<(String, String), Parts>>,
    /// Mode and end of locks.
    pub locks: Mutex<BTreeMap<String, (bool, i64)>>,
    pub faults: Mutex<Vec<(Op, Fault)>>,
    pub log: Mutex<Vec<(Op, String)>>,
    /// Time of each request in `log`.
    pub times: Mutex<Vec<i64>>,
    pub clock: std::sync::OnceLock<TestClock>,
}

fn etag(bytes: &[u8]) -> String {
    format!("\"{}\"", crate::domain::json::hex(&Md5::digest(bytes)))
}

impl Memory {
    pub fn fail(&self, op: Op, fault: Fault) -> &Self {
        self.faults.lock().unwrap().push((op, fault));
        self
    }

    pub fn count(&self, op: Op) -> usize {
        let log = self.log.lock().unwrap();
        log.iter().filter(|(seen, _)| *seen == op).count()
    }

    /// Puts an object there that nobody of us wrote.
    pub fn place(&self, key: &str, content: &str) {
        let object = Stored1 { bytes: Bytes::from(content.to_owned()), content_type: "text/plain".into() };
        self.objects.lock().unwrap().insert(key.into(), object);
    }

    pub fn keys(&self) -> Vec<String> {
        self.objects.lock().unwrap().keys().cloned().collect()
    }

    /// Logs the request and applies its fault. `true` when the answer gets lost afterwards.
    async fn enter(&self, op: Op, key: &str) -> Result<Option<Fault>, ProviderError> {
        self.log.lock().unwrap().push((op, key.to_owned()));
        self.times.lock().unwrap().push(self.clock.get().map_or(0, Clock::now_ms));
        let fault = {
            let mut faults = self.faults.lock().unwrap();
            let at = faults.iter().position(|(wanted, _)| *wanted == op);
            at.map(|at| faults.remove(at).1)
        };
        match fault {
            Some(Fault::Refuse) => Err(ProviderError::new(Class::Connect)),
            Some(Fault::Broken) => Err(ProviderError::new(Class::Transient)),
            Some(Fault::Answer(status, code, wait)) => Err(ProviderError::from_answer(&Answer {
                status,
                code,
                bytes_sent: true,
                recorded_copy: matches!(op, Op::Get | Op::Head),
                ..Answer::default()
            })
            .retry_after_ms(wait)),
            Some(Fault::Hold(hold)) => {
                hold.reached.notify_one();
                hold.go_on.notified().await;
                Ok(None)
            }
            other => Ok(other),
        }
    }

    fn lost(fault: Option<Fault>) -> Result<(), ProviderError> {
        match fault {
            Some(Fault::Lost | Fault::Garbled) => Err(ProviderError::new(Class::Transient)),
            _ => Ok(()),
        }
    }

    pub fn backend(self: &Arc<Self>) -> Backend {
        Backend {
            writer: Some(self.clone()),
            reader: Some(self.clone()),
            inspector: Some(self.clone()),
            deleter: Some(self.clone()),
            copier: Some(self.clone()),
            signer: Some(self.clone()),
            multipart: Some(self.clone()),
            locker: Some(self.clone()),
            lister: Some(self.clone()),
            ..Backend::default()
        }
    }
}

impl Writer for Memory {
    fn put(&self, object: PutObject) -> Answered<'_, Stored> {
        Box::pin(async move {
            let fault = self.enter(Op::Put, &object.key).await;
            let refused = matches!(&fault, Err(error) if error.class() == Class::Connect);
            let mut bytes = Vec::new();
            let mut body = object.body;
            while !refused && let Some(chunk) = body.next().await {
                let chunk = chunk.map_err(|e| ProviderError::new(Class::Transient).native(e))?;
                bytes.extend_from_slice(&chunk);
            }
            let fault = fault?;
            if matches!(fault, Some(Fault::Corrupt | Fault::Garbled)) {
                bytes[0] ^= 1;
            }
            let stored = Stored1 { bytes: bytes.into(), content_type: object.content_type };
            let etag = etag(&stored.bytes);
            self.objects.lock().unwrap().insert(object.key, stored);
            Memory::lost(fault)?;
            Ok(Stored { etag: Some(etag), version: None })
        })
    }
}

impl Reader for Memory {
    fn get<'a>(&'a self, key: &'a str, _: Option<&'a str>, range: Option<(u64, u64)>) -> Answered<'a, Opened> {
        Box::pin(async move {
            let fault = self.enter(Op::Get, key).await?;
            let found = self.objects.lock().unwrap().get(key).cloned();
            let found = found.ok_or_else(|| ProviderError::new(Class::Missing))?;
            let whole = found.bytes.clone();
            let mut bytes = match range {
                Some((first, last)) => found.bytes.slice(first as usize..=last as usize),
                None => found.bytes,
            };
            let (size, total) = (bytes.len() as u64, Some(whole.len() as u64));
            let etag = Some(etag(&whole));
            let mut chunks = Vec::new();
            match fault {
                // Half of it, then the connection breaks.
                Some(Fault::Lost) => {
                    chunks.push(Ok(bytes.split_to(bytes.len() / 2)));
                    chunks.push(Err(ProviderError::new(Class::Transient)));
                }
                Some(Fault::Corrupt) => {
                    let mut wrong = bytes.to_vec();
                    wrong[0] ^= 1;
                    chunks.push(Ok(wrong.into()));
                }
                _ => chunks.push(Ok(bytes)),
            }
            Ok(Opened { size, total, etag, body: stream::iter(chunks).boxed() })
        })
    }
}

impl Inspector for Memory {
    fn head<'a>(&'a self, key: &'a str, _: Option<&'a str>) -> Answered<'a, Option<ObjectHead>> {
        Box::pin(async move {
            self.enter(Op::Head, key).await?;
            let objects = self.objects.lock().unwrap();
            Ok(objects.get(key).map(|object| ObjectHead {
                size: object.bytes.len() as u64,
                etag: Some(etag(&object.bytes)),
                content_type: Some(object.content_type.clone()),
                ..ObjectHead::default()
            }))
        })
    }
}

impl Deleter for Memory {
    fn delete<'a>(&'a self, key: &'a str, _: Option<&'a str>) -> Answered<'a, ()> {
        Box::pin(async move {
            let fault = self.enter(Op::Delete, key).await?;
            self.objects.lock().unwrap().remove(key);
            Memory::lost(fault)
        })
    }

    fn versions<'a>(&'a self, key: &'a str) -> Answered<'a, Vec<String>> {
        Box::pin(async move {
            self.enter(Op::List, key).await?;
            Ok(self.keys().into_iter().filter(|known| known == key).collect())
        })
    }
}

impl Lister for Memory {
    fn list<'a>(&'a self, prefix: &'a str, after: &'a str, limit: u32) -> Answered<'a, ListedPage> {
        Box::pin(async move {
            self.enter(Op::List, prefix).await?;
            let objects = self.objects.lock().unwrap();
            let found = objects.iter().filter(|(key, _)| key.starts_with(prefix) && key.as_str() > after);
            let listed = |(key, object): (&String, &Stored1)| Listed {
                key: key.clone(),
                size: object.bytes.len() as u64,
                etag: Some(etag(&object.bytes)),
            };
            let mut items: Vec<_> = found.take(limit as usize + 1).map(listed).collect();
            let more = items.len() > limit as usize;
            items.truncate(limit as usize);
            Ok(ListedPage { items, more })
        })
    }
}

impl Copier for Memory {
    fn copy(&self, copy: CopyObject) -> Answered<'_, Copied> {
        Box::pin(async move {
            let fault = self.enter(Op::Copy, &copy.to).await?;
            let mut objects = self.objects.lock().unwrap();
            let source = objects.get(&copy.from).cloned();
            let Some(source) = source.filter(|s| etag(&s.bytes) == copy.if_match) else {
                return Ok(Copied::SourceChanged);
            };
            let etag = etag(&source.bytes);
            let stored = Stored1 { bytes: source.bytes, content_type: copy.content_type };
            objects.insert(copy.to, stored);
            Memory::lost(fault)?;
            Ok(Copied::Done(Stored { etag: Some(etag), version: None }))
        })
    }
}

impl Signer for Memory {
    fn credentials_end(&self) -> Answered<'_, Option<i64>> {
        Box::pin(async { Ok(None) })
    }

    fn sign_get(&self, get: SignGet) -> Answered<'_, String> {
        Box::pin(async move { Ok(format!("memory://signed/{}", get.key)) })
    }

    fn sign_put(&self, put: SignPut) -> Answered<'_, String> {
        Box::pin(async move { Ok(format!("memory://signed/{}", put.key)) })
    }
}

/// Part numbers to content.
pub type Parts = BTreeMap<u32, Bytes>;

fn no_upload() -> ProviderError {
    ProviderError::from_answer(&Answer {
        status: 404,
        code: Some("NoSuchUpload"),
        bytes_sent: true,
        ..Answer::default()
    })
}

impl Multipart for Memory {
    fn begin<'a>(&'a self, key: &'a str, _: &'a str) -> Answered<'a, String> {
        Box::pin(async move {
            let fault = self.enter(Op::MultipartBegin, key).await?;
            let id = crate::domain::names::random_id();
            self.uploads.lock().unwrap().insert((key.to_owned(), id.clone()), Parts::new());
            Memory::lost(fault)?;
            Ok(id)
        })
    }

    fn put_part(&self, part: PutPart) -> Answered<'_, String> {
        Box::pin(async move {
            let fault = self.enter(Op::MultipartPart, &part.key).await?;
            let mut bytes = Vec::new();
            let mut body = part.body;
            while let Some(chunk) = body.next().await {
                bytes.extend_from_slice(&chunk.map_err(|e| ProviderError::new(Class::Transient).native(e))?);
            }
            let etag = etag(&bytes);
            let mut uploads = self.uploads.lock().unwrap();
            let parts = uploads.get_mut(&(part.key, part.upload_id)).ok_or_else(no_upload)?;
            parts.insert(part.number, bytes.into());
            Memory::lost(fault)?;
            Ok(etag)
        })
    }

    fn copy_part(&self, part: CopyPart) -> Answered<'_, Option<String>> {
        Box::pin(async move {
            let fault = self.enter(Op::MultipartPart, &part.key).await?;
            let source = self.objects.lock().unwrap().get(&part.from).cloned();
            let Some(source) = source.filter(|source| etag(&source.bytes) == part.if_match) else {
                return Ok(None);
            };
            let bytes = source.bytes.slice(part.range.0 as usize..=part.range.1 as usize);
            let etag = etag(&bytes);
            let mut uploads = self.uploads.lock().unwrap();
            let parts = uploads.get_mut(&(part.key, part.upload_id)).ok_or_else(no_upload)?;
            parts.insert(part.number, bytes);
            Memory::lost(fault)?;
            Ok(Some(etag))
        })
    }

    fn sign_part(&self, part: SignPart) -> Answered<'_, String> {
        Box::pin(async move { Ok(format!("memory://part/{}/{}/{}", part.key, part.upload_id, part.number)) })
    }

    fn parts<'a>(&'a self, key: &'a str, upload_id: &'a str) -> Answered<'a, Option<Vec<StoredPart>>> {
        Box::pin(async move {
            self.enter(Op::List, key).await?;
            let uploads = self.uploads.lock().unwrap();
            let parts = uploads.get(&(key.to_owned(), upload_id.to_owned()));
            Ok(parts.map(|parts| {
                let part = |(number, bytes): (&u32, &Bytes)| StoredPart {
                    number: *number,
                    size: bytes.len() as u64,
                    etag: etag(bytes),
                };
                parts.iter().map(part).collect()
            }))
        })
    }

    fn complete<'a>(&'a self, key: &'a str, upload_id: &'a str, parts: &'a [(u32, String)]) -> Answered<'a, Stored> {
        Box::pin(async move {
            let fault = self.enter(Op::MultipartComplete, key).await?;
            let stored = self.uploads.lock().unwrap().remove(&(key.to_owned(), upload_id.to_owned()));
            let stored = stored.ok_or_else(no_upload)?;
            let bytes: Vec<u8> = parts.iter().flat_map(|(number, _)| stored[number].to_vec()).collect();
            let etag = etag(&bytes);
            let object = Stored1 { bytes: bytes.into(), content_type: "multipart".into() };
            self.objects.lock().unwrap().insert(key.to_owned(), object);
            Memory::lost(fault)?;
            Ok(Stored { etag: Some(etag), version: None })
        })
    }

    fn abort<'a>(&'a self, key: &'a str, upload_id: &'a str) -> Answered<'a, ()> {
        Box::pin(async move {
            self.enter(Op::MultipartAbort, key).await?;
            self.uploads.lock().unwrap().remove(&(key.to_owned(), upload_id.to_owned()));
            Ok(())
        })
    }

    fn uploads<'a>(&'a self, key: &'a str) -> Answered<'a, Vec<String>> {
        Box::pin(async move {
            self.enter(Op::List, key).await?;
            let uploads = self.uploads.lock().unwrap();
            Ok(uploads.keys().filter(|(known, _)| known == key).map(|(_, id)| id.clone()).collect())
        })
    }
}

impl Locker for Memory {
    fn lock_until<'a>(&'a self, key: &'a str, _: Option<&'a str>, compliance: bool, until: i64) -> Answered<'a, ()> {
        Box::pin(async move {
            self.enter(Op::Put, key).await?;
            self.locks.lock().unwrap().insert(key.to_owned(), (compliance, until));
            Ok(())
        })
    }
}

pub const ABILITIES: [(&str, bool); 13] = [
    ("list", true),
    ("put", true),
    ("get", true),
    ("head", true),
    ("delete", true),
    ("copy", true),
    ("copyIfMatch", true),
    ("presignGet", true),
    ("presignPut", true),
    ("etagMd5", true),
    ("multipart", true),
    ("uploadPartCopy", true),
    ("objectLock", true),
];

/// A few stores in memory with one client configuration.
pub struct World {
    pub stores: Vec<Arc<Memory>>,
    pub clock: TestClock,
    pub config: Config,
}

pub fn provider(id: &str) -> Provider {
    Provider::driver(id, "memory").endpoint(format!("memory://{id}"))
}

impl World {
    /// Stores `a`, `b`, ... behind providers with the same ids.
    pub fn new(count: usize, database: Database) -> World {
        let ids = ["a", "b", "c", "d"];
        let providers = ids[..count].iter().map(|id| provider(id));
        World::with(providers.collect(), database)
    }

    pub fn with(providers: Vec<Provider>, database: Database) -> World {
        let stores: Vec<_> = providers.iter().map(|_| Arc::new(Memory::default())).collect();
        let by_endpoint: BTreeMap<String, Arc<Memory>> = providers
            .iter()
            .zip(&stores)
            .map(|(p, store)| (p.endpoint.clone().unwrap_or_default(), store.clone()))
            .collect();
        let clock = TestClock::new();
        for store in &stores {
            let _ = store.clock.set(clock.clone());
        }
        let mut config = Config::new("test")
            .database(database)
            .allow_ephemeral(true)
            .clock(clock.clone())
            .random(Unit(0.0))
            .backend("memory", ABILITIES, move |target| Ok(by_endpoint[&target.endpoint].backend()));
        for provider in providers {
            config = config.provider(provider);
        }
        World { stores, clock, config }
    }

    /// The same configuration with other provider ids.
    pub fn rename(config: Config, ids: &[&str]) -> Config {
        config.edit_providers(|providers| {
            for (provider, id) in providers.iter_mut().zip(ids) {
                provider.id = (*id).to_owned();
            }
        })
    }

    pub fn set_mode(config: Config, index: usize, mode: ProviderMode) -> Config {
        config.edit_providers(|providers| providers[index].mode = mode)
    }

    pub async fn open(&self) -> Client {
        Client::open(self.config.clone()).await.unwrap()
    }

    /// Runs maintenance until nothing is left, past every time a late write may land.
    pub async fn settle(&self, client: &Client) {
        for _ in 0..6 {
            self.clock.advance(3_700_000);
            let options = MaintenanceOptions { max_time: Duration::from_secs(60), ..Default::default() };
            client.run_maintenance(options).await.unwrap();
        }
    }

    /// Every stored object is known to the catalog: live, to be deleted, or in work.
    pub async fn check_no_orphans_but_open(&self, client: &Client) {
        let db = &client.engine().db;
        let mut known = Vec::new();
        let features = client.engine().features().await.unwrap();
        let mut tables = vec![
            "SELECT physical_key FROM bucketweave_routes WHERE state = 'live'",
            "SELECT physical_key FROM bucketweave_transfers WHERE state NOT IN \
             ('committed', 'superseded', 'rejected', 'expired', 'aborted', 'done')",
        ];
        if features.has("versions") {
            tables.push("SELECT physical_key FROM bucketweave_versions");
        }
        if features.has("replicas") {
            tables.push("SELECT physical_key FROM bucketweave_replicas");
        }
        for sql in tables {
            known.extend(texts(db, sql).await);
        }
        for store in &self.stores {
            for key in store.keys() {
                assert!(known.contains(&key), "{key} belongs to nobody");
            }
        }
    }

    /// Uploads with a ticket, as a browser would.
    pub fn stage(&self, store: usize, ticket: &UploadTicket, content: &str) {
        let key = ticket.url.strip_prefix("memory://signed/").unwrap();
        let object =
            Stored1 { bytes: Bytes::from(content.to_owned()), content_type: ticket.headers["content-type"].clone() };
        self.stores[store].objects.lock().unwrap().insert(key.into(), object);
    }
}

pub fn memory_db() -> Database {
    Database::Path(":memory:".into())
}

pub async fn texts(db: &Db, sql: &str) -> Vec<String> {
    let rows = db.query(sql, &[]).await.unwrap();
    rows.iter().map(|row| row.text(0).unwrap()).collect()
}

pub async fn ints(db: &Db, sql: &str) -> Vec<i64> {
    let rows = db.query(sql, &[]).await.unwrap();
    rows.iter().map(|row| row.int(0).unwrap()).collect()
}

pub async fn execute(db: &Db, sql: &str) {
    transact!(db, tx => {
        tx.run(sql, &[]).await?;
        Ok(())
    })
    .unwrap();
}

/// Runs an operation until it reaches the point, then drops it as a killed process would.
pub async fn crash<T>(client: &Client, point: &'static str, operation: impl Future<Output = T>) {
    let reached = Arc::new(tokio::sync::Notify::new());
    *client.engine().stop_at.lock().unwrap() = Some((point, reached.clone()));
    tokio::select! {
        _ = operation => panic!("{point} was not reached"),
        () = reached.notified() => {}
    }
    *client.engine().stop_at.lock().unwrap() = None;
}

pub async fn read(client: &Client, key: &str) -> Option<String> {
    match client.get(key, GetOptions::default()).await {
        Ok(object) => {
            let bytes = object.body.bytes().await.unwrap();
            Some(String::from_utf8(bytes.to_vec()).unwrap())
        }
        Err(error) if error.code() == Code::NotFound => None,
        Err(error) => panic!("{error:?}"),
    }
}

/// Longer than the deadline of an operation and the margin of its lease.
pub const LEASE: i64 = 331_000;

pub async fn put(client: &Client, key: &str, content: &str) -> Receipt {
    client.put(key, content.to_owned(), PutOptions::default()).await.unwrap()
}

/// Code of the error.
pub fn code<T>(result: crate::Result<T>) -> Code {
    result.map(|_| ()).unwrap_err().code()
}

/// Runs a job until it ends or waits.
pub async fn finish(client: &Client, job: &JobInfo) -> JobInfo {
    let mut now = client.jobs().get(&job.id).await.unwrap();
    for _ in 0..100 {
        if now.state != "pending" {
            break;
        }
        now = client.jobs().run(&job.id, 1000).await.unwrap();
    }
    now
}

/// The usage rows are exactly what the open transfers, live routes and cleanup rows explain.
pub async fn check_usage(client: &Client) {
    let features = client.engine().features().await.unwrap();
    // At one moment: a call that was dropped may still be committing.
    let mut tx = client.engine().db.begin_read().await.map_err(Error::from).unwrap();
    let live = client.engine().current();
    let mut expected: BTreeMap<(String, Metric, String), (i64, i64)> = BTreeMap::new();
    let rows = tx.query("SELECT state, charges FROM bucketweave_transfers", &[]).await.unwrap();
    for row in rows {
        let state = row.text(0).unwrap();
        for charge in parse_charges(&row.text(1).unwrap()).unwrap() {
            let key = (charge.scope, charge.metric, charge.window);
            let entry = expected.entry(key).or_default();
            if state == "pending" {
                entry.1 += charge.amount;
            } else {
                entry.0 += charge.amount;
            }
        }
    }
    // Bytes of a generation: by its copies, and without such rows by its route or version.
    let mut counted = std::collections::BTreeSet::new();
    if features.has("replicas") {
        let sql = "SELECT generation, state, charges FROM bucketweave_replicas";
        for row in tx.query(sql, &[]).await.unwrap() {
            let writing = row.text(1).unwrap() == "writing";
            if !writing {
                counted.insert(row.text(0).unwrap());
            }
            for charge in parse_charges(&row.text(2).unwrap()).unwrap() {
                let entry = expected.entry((charge.scope, charge.metric, charge.window)).or_default();
                *(if writing { &mut entry.0 } else { &mut entry.1 }) += charge.amount;
            }
        }
    }
    let mut stored = vec!["bucketweave_routes WHERE state = 'live'"];
    if features.has("versions") {
        stored.push("bucketweave_versions WHERE kind = 'object'");
    }
    let mut rows = Vec::new();
    for from in stored {
        let sql = format!("SELECT provider_id, stored_size, generation, target_fp, namespace FROM {from}");
        rows.extend(tx.query(&sql, &[]).await.unwrap());
    }
    for row in rows {
        if !counted.insert(row.text(2).unwrap()) {
            continue;
        }
        let (id, fp, namespace) = (row.text(0).unwrap(), row.text(3).unwrap(), row.text(4).unwrap());
        let scope = live.scope(&mut tx, &namespace, &id, &fp).await.map_err(Error::from).unwrap();
        let size = row.int(1).unwrap();
        for (metric, amount) in [(Metric::Bytes, size), (Metric::Objects, 1)] {
            let key = (scope.clone(), metric, String::new());
            expected.entry(key).or_default().1 += amount;
        }
    }
    let rows =
        tx.query("SELECT scope, metric, window_id, reserved, committed FROM bucketweave_usage", &[]).await.unwrap();
    client.engine().db.finish(tx, Ok(())).await.map_err(Error::from).unwrap();
    let mut found = BTreeMap::new();
    for row in rows {
        let Some(metric) = Metric::parse(&row.text(1).unwrap()) else {
            continue;
        };
        let key = (row.text(0).unwrap(), metric, row.text(2).unwrap());
        found.insert(key, (row.int(3).unwrap(), row.int(4).unwrap()));
    }
    for (key, amounts) in &found {
        let wanted = expected.remove(key).unwrap_or_default();
        assert_eq!(amounts.0, wanted.0, "reserved {key:?}");
        if matches!(key.1, Metric::Bytes | Metric::Objects) {
            assert_eq!(amounts.1, wanted.1, "committed {key:?}");
        }
    }
    expected.retain(|_, amounts| *amounts != (0, 0));
    assert!(expected.is_empty(), "not counted: {expected:?}");
}

#[cfg(any(feature = "postgres", feature = "mysql", feature = "s3"))]
/// A value of the environment, or `None` when this test cannot run here.
pub fn env(name: &str) -> Option<String> {
    let value = std::env::var(name).ok().filter(|value| !value.is_empty());
    if value.is_none() {
        assert!(std::env::var("BW_REQUIRE_INTEGRATION").as_deref() != Ok("1"), "{name} is needed");
        eprintln!("skipped: {name} is not set");
    }
    value
}

/// Runs a test on SQLite in a file, and on the servers the environment names.
pub async fn on_every_database<F, Fut>(name: &str, test: F)
where
    F: Fn(Database) -> Fut,
    Fut: Future<Output = ()>,
{
    #[cfg(feature = "sqlite")]
    {
        let dir = TempDir::new(name);
        test(Database::Path(dir.0.join("routes.sqlite3"))).await;
    }
    #[cfg(feature = "postgres")]
    if let Some(url) = env("BW_PG_URL") {
        let (admin, own) = (sqlx::PgPool::connect(&url).await.unwrap(), database_name(name));
        let run = |sql: String| {
            let admin = admin.clone();
            async move { sqlx::raw_sql(sqlx::AssertSqlSafe(sql)).execute(&admin).await.unwrap() }
        };
        run(format!("DROP DATABASE IF EXISTS {own} WITH (FORCE)")).await;
        run(format!("CREATE DATABASE {own}")).await;
        test(Database::Url(with_database(&url, &own))).await;
        run(format!("DROP DATABASE {own} WITH (FORCE)")).await;
    }
    #[cfg(feature = "mysql")]
    if let Some(url) = env("BW_MYSQL_URL") {
        let (admin, own) = (sqlx::MySqlPool::connect(&url).await.unwrap(), database_name(name));
        let run = |sql: String| {
            let admin = admin.clone();
            async move { sqlx::raw_sql(sqlx::AssertSqlSafe(sql)).execute(&admin).await.unwrap() }
        };
        run(format!("DROP DATABASE IF EXISTS {own}")).await;
        run(format!("CREATE DATABASE {own}")).await;
        test(Database::Url(with_database(&url, &own))).await;
        run(format!("DROP DATABASE {own}")).await;
    }
}

#[cfg(any(feature = "postgres", feature = "mysql"))]
fn database_name(name: &str) -> String {
    format!("bw_rust_{name}_{}", std::process::id())
}

#[cfg(any(feature = "postgres", feature = "mysql"))]
fn with_database(url: &str, name: &str) -> String {
    let (base, query) = url.split_once('?').map_or((url, None), |(a, b)| (a, Some(b)));
    let base = &base[..base.rfind('/').unwrap()];
    match query {
        Some(query) => format!("{base}/{name}?{query}"),
        None => format!("{base}/{name}"),
    }
}

/// A directory that is removed at the end of the test.
pub struct TempDir(pub std::path::PathBuf);

impl TempDir {
    pub fn new(name: &str) -> Self {
        let id = crate::domain::names::random_id();
        let path = std::env::temp_dir().join(format!("bucketweave-{name}-{id}"));
        std::fs::create_dir_all(&path).unwrap();
        TempDir(path)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        // SQLite may still be closing its files in its own thread.
        for _ in 0..100 {
            if std::fs::remove_dir_all(&self.0).is_ok() || !self.0.exists() {
                return;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}
