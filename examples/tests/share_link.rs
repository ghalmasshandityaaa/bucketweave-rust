use crate::support::*;
use bucketweave::Client;
use bucketweave::ports::AccessRequest;
use bucketweave_examples::share_link::{Link, LinkError, Links};
use sqlx::SqlitePool;
use sqlx::sqlite::SqliteConnectOptions;
use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;

const KEY: &str = "docs/ä b.txt";

struct Setup {
    _folder: Folder,
    links: Links,
    root: Client,
    db: SqlitePool,
    clock: TestClock,
    readers: Arc<Mutex<BTreeSet<&'static str>>>,
    url: String,
}

impl Setup {
    async fn new() -> Setup {
        let folder = Folder::new();
        let readers = Arc::new(Mutex::new(BTreeSet::from(["ann", "bob"])));
        let known = readers.clone();
        let config = config(&folder).authorizer(move |request: &AccessRequest| {
            request.principal == "root"
                || request.action == "read" && known.lock().unwrap().contains(request.principal.as_str())
        });
        let client = Client::open(config).await.unwrap();
        let options = SqliteConnectOptions::new().filename(folder.0.join("links.sqlite3")).create_if_missing(true);
        let db = SqlitePool::connect_with(options).await.unwrap();
        let clock = TestClock::new();
        let links = Links::new(client.clone(), db.clone(), clock.clock()).await.unwrap();
        let root = client.for_principal("root", Default::default());
        put(&root, KEY, "hello").await;
        let url = serve(axum::Router::new().nest("/s", links.clone().router())).await;
        Setup { _folder: folder, links, root, db, clock, readers, url }
    }

    async fn link(&self, uses: u32) -> Link {
        self.links.create(KEY, "ann", Duration::from_secs(3600), uses).await.unwrap()
    }

    async fn status(&self, token: &str) -> u16 {
        reqwest::get(format!("{}/s/{token}", self.url)).await.unwrap().status().as_u16()
    }
}

#[tokio::test]
async fn a_link_opens_one_generation_and_ends() {
    let setup = Setup::new().await;
    let link = setup.link(2).await;
    let head = reqwest::Client::new().head(format!("{}/s/{}", setup.url, link.token)).send().await.unwrap();
    assert_eq!(head.status(), 405);
    let answer = reqwest::get(format!("{}/s/{}", setup.url, link.token)).await.unwrap();
    let header = |name: &str| answer.headers()[name].to_str().unwrap().to_owned();
    assert_eq!((answer.status().as_u16(), header("content-length")), (200, "5".to_owned()));
    assert_eq!((header("cache-control"), header("content-type")), ("no-store".into(), "text/plain".into()));
    assert!(header("content-disposition").contains("%C3%A4%20b%2Etxt"));
    assert_eq!(answer.text().await.unwrap(), "hello");
    assert_eq!(setup.status(&link.token).await, 200);
    // Used up, the id instead of the token, and an unknown one.
    for token in [&link.token, &setup.link(1).await.id, "nothing"] {
        assert_eq!(setup.status(token).await, 404);
    }
    let stored: Vec<String> =
        sqlx::query_scalar("SELECT token_hash FROM share_links").fetch_all(&setup.db).await.unwrap();
    assert!(stored.contains(&link.id) && !stored.contains(&link.token));

    let expired = setup.link(1).await;
    setup.clock.advance(3_600_000);
    assert_eq!(setup.status(&expired.token).await, 404);
    let revoked = setup.link(1).await;
    assert!(!setup.links.revoke(&revoked.id, "bob").await.unwrap());
    assert!(setup.links.revoke(&revoked.id, "ann").await.unwrap());
    assert_eq!(setup.status(&revoked.token).await, 404);
    let late = setup.link(1).await;
    setup.readers.lock().unwrap().remove("ann");
    assert_eq!(setup.status(&late.token).await, 404);
    assert!(matches!(
        setup.links.create(KEY, "ann", Duration::from_secs(1), 1).await,
        Err(LinkError::Library(error)) if error.code() == bucketweave::Code::AccessDenied
    ));
    setup.readers.lock().unwrap().insert("ann");
    let replaced = setup.link(1).await;
    put(&setup.root, KEY, "another text").await;
    assert_eq!(setup.status(&replaced.token).await, 404);
}

#[tokio::test(flavor = "multi_thread")]
async fn of_many_at_the_same_time_only_the_uses_win() {
    let setup = Setup::new().await;
    let link = Arc::new(setup.link(3).await);
    let tries = (0..12).map(|_| {
        let (links, link) = (setup.links.clone(), link.clone());
        tokio::spawn(async move { links.redeem(&link.token).await })
    });
    let mut opened = 0;
    for one in tries.collect::<Vec<_>>() {
        match one.await.unwrap() {
            Ok(_) => opened += 1,
            Err(LinkError::NoLink) => {}
            Err(error) => panic!("{error:?}"),
        }
    }
    assert_eq!(opened, 3);
}
