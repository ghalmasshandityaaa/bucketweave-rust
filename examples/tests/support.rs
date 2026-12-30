use axum::Router;
use bucketweave::{Client, Config, Credentials, Database, GetOptions, Provider, PutOptions};
use bucketweave_examples::Clock;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

/// A directory that is removed at the end of the test.
pub struct Folder(pub PathBuf);

impl Folder {
    pub fn new() -> Self {
        let path = std::env::temp_dir().join(unique("bw-examples-"));
        std::fs::create_dir_all(&path).unwrap();
        Folder(path)
    }
}

impl Drop for Folder {
    fn drop(&mut self) {
        // SQLite may still be closing its files in its own thread.
        for _ in 0..100 {
            if std::fs::remove_dir_all(&self.0).is_ok() || !self.0.exists() {
                return;
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
    }
}

pub fn unique(prefix: &str) -> String {
    format!("{prefix}{}", uuid::Uuid::new_v4().simple())
}

/// A value of the environment, or `None` when this test cannot run here.
pub fn env(name: &str, optional: bool) -> Option<String> {
    let value = std::env::var(name).ok().filter(|value| !value.is_empty());
    if value.is_none() {
        assert!(optional || std::env::var("BW_REQUIRE_INTEGRATION").as_deref() != Ok("1"), "{name} is needed");
        eprintln!("skipped: {name} is not set");
    }
    value
}

/// Stores in the directory.
pub fn config(folder: &Folder) -> Config {
    let store = Provider::driver("fs", "fs").endpoint(format!("file://{}/store", folder.0.display()));
    Config::new("app").database(Database::Path(folder.0.join("routes.sqlite3"))).provider(store)
}

/// An S3 store of the environment, below a prefix of its own.
pub fn s3(id: &str, store: &str) -> Option<Provider> {
    let get = |name: &str| env(&format!("BW_S3_{store}_{name}"), false);
    let preset = if store == "A" { "seaweedfs" } else { "rustfs" };
    Some(
        Provider::preset(id, preset)
            .endpoint(get("ENDPOINT")?)
            .region(get("REGION")?)
            .bucket(get("BUCKET")?)
            .managed_prefix(unique("rust-examples/"))
            .credentials(Credentials::new(get("ACCESS_KEY")?, get("SECRET_KEY")?))
            .allow_insecure(true),
    )
}

pub async fn put(client: &Client, key: &str, content: &str) {
    let options = PutOptions { content_type: Some("text/plain".into()), ..Default::default() };
    client.put(key, content.to_owned(), options).await.unwrap();
}

pub async fn read(client: &Client, key: &str) -> String {
    let content = client.get(key, GetOptions::default()).await.unwrap().body.bytes().await.unwrap();
    String::from_utf8(content.to_vec()).unwrap()
}

/// A clock that the test moves.
#[derive(Clone)]
pub struct TestClock(Arc<AtomicI64>);

impl TestClock {
    pub fn new() -> Self {
        TestClock(Arc::new(AtomicI64::new(bucketweave_examples::system_clock()())))
    }

    pub fn now(&self) -> i64 {
        self.0.load(Ordering::SeqCst)
    }

    pub fn advance(&self, ms: i64) {
        self.0.fetch_add(ms, Ordering::SeqCst);
    }

    pub fn clock(&self) -> Clock {
        let clock = self.clone();
        Arc::new(move || clock.now())
    }
}

/// Serves until the test ends. Returns the URL.
pub async fn serve(router: Router) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    url
}
