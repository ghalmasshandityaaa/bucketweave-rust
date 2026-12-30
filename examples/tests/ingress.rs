use crate::support::*;
use base64::Engine as _;
use bucketweave::ports::BoxFuture;
use bucketweave::{Client, ListOptions, NativeError, webhook};
use bucketweave_examples::ingress::{DeadLetters, Ingress, Outcome, Rejected, database, signed_webhook};
use bytes::Bytes;
use futures_util::{StreamExt, stream};
use serde_json::json;
use sqlx::SqlitePool;
use sqlx::sqlite::SqliteConnectOptions;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

pub const POISON: &str = "poison";
const FLAKY: &str = r#"{"id":"f","key":"flaky","size":4,"reference":"r"}"#;

pub fn message(key: &str, id: &str) -> String {
    let data = base64::engine::general_purpose::STANDARD.encode("body");
    json!({ "id": id, "key": key, "size": 4, "data": data }).to_string()
}

/// The first delivery of a, the same again, poison, and one whose fetch fails the first time.
pub fn sent() -> Vec<String> {
    vec![message("a", "1"), message("a", "1"), POISON.into(), FLAKY.into()]
}

/// The sink of a test.
#[derive(Default)]
pub struct Sink {
    pub kept: Mutex<Vec<String>>,
    full: AtomicBool,
}

impl DeadLetters for Sink {
    fn keep<'a>(&'a self, _: &'a str, payload: &'a [u8], _: &'a str) -> BoxFuture<'a, Result<(), NativeError>> {
        Box::pin(async move {
            if self.full.load(Ordering::SeqCst) {
                return Err("full".into());
            }
            self.kept.lock().unwrap().push(String::from_utf8_lossy(payload).into_owned());
            Ok(())
        })
    }
}

pub struct Setup {
    pub ingress: Ingress,
    pub sink: Arc<Sink>,
    _folder: Folder,
}

impl Setup {
    /// The first fetch of a reference fails.
    pub async fn new() -> Self {
        let folder = Folder::new();
        let client = Client::open(config(&folder)).await.unwrap();
        let (sink, fetched) = (Arc::new(Sink::default()), Arc::new(AtomicUsize::new(0)));
        let fetch = move |reference: String| -> BoxFuture<'static, _> {
            let first = fetched.fetch_add(1, Ordering::SeqCst) == 0;
            Box::pin(async move {
                match (reference.as_str(), first) {
                    ("refused", _) => Err(Rejected.into()),
                    (_, true) => Err("the other system is away".into()),
                    _ => Ok(stream::iter([Ok(Bytes::from("body"))]).boxed()),
                }
            })
        };
        let ingress = Ingress { client, dead_letters: sink.clone(), fetch: Some(Arc::new(fetch)) };
        Setup { ingress, sink, _folder: folder }
    }

    /// Waits until the keys are there, and checks that nothing was stored twice.
    pub async fn stored(&self, keys: &[&str]) {
        let mut wanted: Vec<_> = keys.iter().map(|key| (*key).to_owned()).collect();
        wanted.sort();
        let mut have = Vec::new();
        for _ in 0..1500 {
            let options = ListOptions { limit: Some(1000), ..Default::default() };
            let page = self.ingress.client.list(options).await.unwrap().objects;
            assert!(page.iter().all(|object| object.revision == 1), "something was stored twice");
            have = page.into_iter().map(|object| object.key).collect();
            if have == wanted {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("got {have:?}, wanted {wanted:?}");
    }

    pub fn poisoned(&self, wanted: &[&str]) {
        assert_eq!(*self.sink.kept.lock().unwrap(), wanted);
    }
}

#[tokio::test]
async fn one_decision_for_every_source() {
    let setup = Setup::new().await;
    let folder = Folder::new();
    let small = bucketweave::Provider::driver("s", "fs").endpoint(format!("file://{}/s", folder.0.display()));
    let small = bucketweave::Config::new("app")
        .database(bucketweave::Database::Path(folder.0.join("routes.sqlite3")))
        .provider(small.max_object_bytes(3u64));
    let small = Ingress { client: Client::open(small).await.unwrap(), fetch: None, ..setup.ingress.clone() };
    let own = &setup.ingress;
    let wrong_hash = format!(r#"{{"id":"7","key":"n","size":4,"data":"Ym9keQ==","sha256":"{}"}}"#, "0".repeat(64));
    use Outcome::*;
    for (ingress, payload, id, wanted) in [
        (own, message("a", "1").as_str(), "", Done),
        (own, &message("a", "1"), "another delivery", Done),
        // The token of another message.
        (own, &message("b", "1"), "", Poison),
        // Replaces it.
        (own, &message("a", "2"), "", Done),
        // No id at all, then that of the transport.
        (own, r#"{"key":"n","size":0,"data":""}"#, "", Poison),
        (own, r#"{"key":"n","size":0,"data":""}"#, "3", Done),
        // Both, neither, another size, another hash.
        (own, r#"{"id":"4","key":"n","size":1,"data":"","reference":"r"}"#, "", Poison),
        (own, r#"{"id":"5","key":"n","size":1}"#, "", Poison),
        (own, r#"{"id":"6","key":"n","size":5,"data":"Ym9keQ=="}"#, "", Poison),
        (own, &wrong_hash, "", Poison),
        (own, r#"{"id":"8","key":"n","size":4,"data":"***"}"#, "", Poison),
        (own, r#"{"id":8,"key":"n","size":4,"data":"Ym9keQ=="}"#, "", Poison),
        (own, r#"{"id":"9","key":"","size":4,"data":"Ym9keQ=="}"#, "", Poison),
        // For ever too large, and no fetcher.
        (&small, &message("a", "1"), "", Poison),
        (&small, r#"{"id":"r","key":"r","size":1,"reference":"r"}"#, "", Poison),
        (own, FLAKY, "", Retry),
        (own, FLAKY, "", Done),
        (own, r#"{"id":"x","key":"x","size":4,"reference":"refused"}"#, "", Poison),
    ] {
        assert_eq!(ingress.receive("test", payload.as_bytes(), id).await, wanted, "{payload}");
    }
    setup.sink.full.store(true, Ordering::SeqCst);
    assert_eq!(own.receive("test", POISON.as_bytes(), "").await, Retry);
}

#[tokio::test]
async fn a_table_of_the_application() {
    let setup = Setup::new().await;
    let folder = Folder::new();
    let options = SqliteConnectOptions::new().filename(folder.0.join("app.sqlite3")).create_if_missing(true);
    let db = SqlitePool::connect_with(options).await.unwrap();
    sqlx::query(database::TABLE).execute(&db).await.unwrap();
    let mut tx = db.begin().await.unwrap();
    database::announce(&mut tx, "never", message("never", "0").as_bytes()).await.unwrap();
    tx.rollback().await.unwrap();
    let mut tx = db.begin().await.unwrap();
    let flaky = r#"{"key":"flaky","size":4,"reference":"r"}"#;
    for (id, payload) in [("a", message("a", "1").as_str()), ("b", POISON), ("c", flaky)] {
        database::announce(&mut tx, id, payload.as_bytes()).await.unwrap();
    }
    tx.commit().await.unwrap();
    let clock = TestClock::new();
    let imports = database::Imports {
        db,
        source: "app".into(),
        lease: Duration::from_secs(60),
        retry: Duration::from_secs(30),
        now: clock.clock(),
    };
    let poll = async || imports.poll(&setup.ingress, 10).await.unwrap();
    assert_eq!(poll().await, [Outcome::Done, Outcome::Poison, Outcome::Retry]);
    assert_eq!(poll().await, []);
    clock.advance(30_000);
    assert_eq!(poll().await, [Outcome::Done]);
    clock.advance(3_600_000);
    assert_eq!(poll().await, []);
    setup.stored(&["a", "flaky"]).await;
    setup.poisoned(&[POISON]);
}

#[tokio::test]
async fn a_signed_webhook() {
    let setup = Setup::new().await;
    let clock = TestClock::new();
    let now = clock.now();
    let url = serve(signed_webhook::router(setup.ingress.clone(), "partner", "secret", 1000, clock.clock())).await;
    let post = async |body: &str, signature: String| {
        let request = reqwest::Client::new().post(&url).header(webhook::HEADER, signature).body(body.to_owned());
        request.send().await.unwrap().status().as_u16()
    };
    let sign = |body: &str| webhook::sign("secret", body.as_bytes(), now);
    let good = message("a", "1");
    assert_eq!(post(&good, sign(&good)).await, 200);
    assert_eq!(post(&good, sign(&good)).await, 200);
    assert_eq!(post(&format!("{good} "), sign(&good)).await, 401);
    assert_eq!(post(&good, webhook::sign("other", good.as_bytes(), now)).await, 401);
    assert_eq!(post(&good, webhook::sign("secret", good.as_bytes(), now - 3_600_000)).await, 401);
    assert_eq!(post(&good, String::new()).await, 401);
    assert_eq!(post(POISON, sign(POISON)).await, 422);
    assert_eq!(post(FLAKY, sign(FLAKY)).await, 503);
    assert_eq!(post(&"x".repeat(1001), String::new()).await, 413);
    assert_eq!(reqwest::get(&url).await.unwrap().status(), 405);
    setup.stored(&["a"]).await;
    setup.poisoned(&[POISON]);
}
