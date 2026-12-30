//! Export, import and sync.

use super::support::*;
use crate::*;
use std::collections::BTreeMap;

/// Another namespace with a store and a catalog of its own.
async fn other(name: &str) -> (World, Client) {
    let mut world = World::new(1, memory_db());
    let store = world.stores[0].clone();
    world.config = Config::new(name)
        .database(memory_db())
        .allow_ephemeral(true)
        .clock(world.clock.clone())
        .random(Unit(0.0))
        .provider(provider("a"))
        .backend("memory", ABILITIES, move |_| Ok(store.backend()));
    let client = world.open().await;
    (world, client)
}

async fn contents(client: &Client) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    for object in client.list(ListOptions::default()).await.unwrap().objects {
        let content = read(client, &object.key).await.unwrap();
        out.insert(object.key, content);
    }
    out
}

fn pairs(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs.iter().map(|(key, value)| ((*key).to_owned(), (*value).to_owned())).collect()
}

#[tokio::test]
async fn export_to_a_folder_and_back() {
    let dir = TempDir::new("export");
    let (_world, client) = other("source").await;
    let options = PutOptions {
        content_type: Some("text/plain".into()),
        metadata: pairs(&[("x", "1")]),
        tags: pairs(&[("t", "é")]),
        ..Default::default()
    };
    client.put("a/ä", "one", options).await.unwrap();
    put(&client, "a/empty", "").await;
    put(&client, "b", "no").await;
    let mut folder = ExportFolder::new(dir.0.join("out"));
    let options = ExportOptions { prefix: "a/".into(), max_objects: Some(1), ..Default::default() };
    let first = client.portability().export_objects(&mut folder, options.clone()).await.unwrap();
    assert_eq!((first.objects, first.next.as_deref()), (1, Some("a/empty")));
    let options = ExportOptions { after: first.next, max_objects: None, ..options };
    let second = client.portability().export_objects(&mut folder, options).await.unwrap();
    assert_eq!((second.objects, second.bytes, second.next), (1, 3, None));
    let manifest = std::fs::read_to_string(dir.0.join("out/manifest.ndjson")).unwrap();
    let info = client.head("a/ä").await.unwrap();
    let wanted = serde_json::json!({
        "key": "a/ä", "generation": info.generation, "revision": "1", "size": "3", "sha256": info.sha256,
        "contentType": "text/plain", "metadata": {"x": "1"}, "tags": {"t": "é"}, "createdAt": info.created_at,
    });
    assert_eq!(serde_json::from_str::<serde_json::Value>(manifest.lines().nth(1).unwrap()).unwrap(), wanted);

    let (_world, target) = other("target").await;
    put(&target, "a/empty", "mine").await;
    let report = target.portability().import_objects(folder.items().unwrap()).await.unwrap();
    assert_eq!((report.imported, report.unchanged), (1, 0));
    assert_eq!((report.failed[0].key.as_str(), report.failed[0].code), ("a/empty", Some("CONFLICT")));
    let found = target.head("a/ä").await.unwrap();
    assert_eq!((found.metadata, found.tags, found.sha256), (info.metadata, info.tags, info.sha256));
    let again = target.portability().import_objects(folder.items().unwrap()).await.unwrap();
    assert_eq!((again.imported, again.unchanged), (0, 1));

    let (mut wrong, _) = folder.items().unwrap().remove(0);
    wrong.key = "wrong".into();
    wrong.size = 3;
    wrong.sha256 = Some("0".repeat(64));
    let report = target.portability().import_objects([(wrong, Body::bytes("abc"))]).await.unwrap();
    assert_eq!(report.failed[0].code, Some("INTEGRITY"));
    assert!(!target.exists("wrong").await.unwrap());
}

struct Lazy;

impl ExportSink for Lazy {
    fn store<'a>(
        &'a mut self,
        _: &'a ExportedObject,
        _: &'a mut Download,
    ) -> futures_util::future::BoxFuture<'a, std::result::Result<(), NativeError>> {
        Box::pin(async { Ok(()) })
    }
}

#[tokio::test]
async fn an_import_asks_for_every_key() {
    let dir = TempDir::new("export");
    let (_world, client) = other("source").await;
    for key in ["a", "private/x", "private/y", "z"] {
        put(&client, key, "x").await;
    }
    let mut folder = ExportFolder::new(dir.0.join("out"));
    client.portability().export_objects(&mut folder, ExportOptions::default()).await.unwrap();
    let mut world = World::new(1, memory_db());
    world.config = world.config.authorizer(|request: &crate::ports::AccessRequest| {
        request.key.as_deref().is_none_or(|key| !key.starts_with("private/"))
    });
    let target = world.open().await.for_principal("p", BTreeMap::new());
    let report = target.portability().import_objects(folder.items().unwrap()).await.unwrap();
    assert_eq!(report.imported, 2);
    let failed: Vec<_> = report.failed.iter().map(|failed| (failed.key.as_str(), failed.code)).collect();
    assert_eq!(failed, [("private/x", Some("ACCESS_DENIED")), ("private/y", Some("ACCESS_DENIED"))]);
    assert_eq!(contents(&target).await.into_keys().collect::<Vec<_>>(), ["a", "z"]);
    assert_eq!(world.stores[0].keys().len(), 2);
}

#[tokio::test]
async fn a_sink_that_does_not_read_is_a_mistake() {
    let (_world, client) = other("source").await;
    put(&client, "k", "abc").await;
    let done = client.portability().export_objects(&mut Lazy, ExportOptions::default()).await;
    assert_eq!(code(done), Code::InvalidArgument);
}

#[tokio::test]
async fn a_sync_copies_what_is_new_or_changed() {
    let (_one, source) = other("source").await;
    let (_two, client) = other("target").await;
    for number in 0..5 {
        let options = PutOptions { metadata: pairs(&[("m", "1")]), ..Default::default() };
        source.put(&format!("k{number}"), number.to_string(), options).await.unwrap();
    }
    put(&client, "k3", "mine").await;
    let options = SyncOptions { name: "nightly".into(), max_objects: 2, ..Default::default() };
    let sync = |options: &SyncOptions| {
        let (options, client, source) = (options.clone(), client.clone(), source.clone());
        async move { client.portability().sync_one_way(&source, options).await }
    };
    let mut report = sync(&options).await.unwrap();
    assert_eq!(report.job.state, "pending");
    while report.job.state != "done" {
        report = sync(&options).await.unwrap();
    }
    assert_eq!((report.job.done, report.job.failed), (4, 0));
    let wanted = [("k0", "0"), ("k1", "1"), ("k2", "2"), ("k3", "mine"), ("k4", "4")];
    assert_eq!(contents(&client).await, pairs(&wanted));
    let origin = format!("source:{}", source.head("k1").await.unwrap().generation);
    assert_eq!(client.head("k1").await.unwrap().metadata, pairs(&[("m", "1"), ("bw-origin", &origin)]));

    put(&source, "k1", "changed").await;
    source.delete("k2", None).await.unwrap();
    let options = SyncOptions { name: "nightly".into(), ..Default::default() };
    let report = sync(&options).await.unwrap();
    assert_eq!((report.job.state.as_str(), report.job.done), ("done", 1));
    assert_eq!(read(&client, "k1").await.as_deref(), Some("changed"));
    // Nothing is deleted.
    assert_eq!(read(&client, "k2").await.as_deref(), Some("2"));
    // Without the origin it is a change of our own.
    put(&client, "k1", "here").await;
    put(&source, "k1", "there").await;
    sync(&options).await.unwrap();
    assert_eq!(read(&client, "k1").await.as_deref(), Some("here"));
    let strict = SyncOptions { conflict: SyncConflict::Fail, ..options };
    let strict = sync(&strict).await;
    assert!(strict.is_err() || strict.unwrap().job.last_error.as_deref() == Some("CONFLICT"));
    check_usage(&client).await;
}

#[tokio::test]
async fn two_syncs_in_opposite_directions_do_not_go_round() {
    let (_one, one) = other("one").await;
    let (_two, two) = other("two").await;
    put(&one, "a", "from one").await;
    put(&two, "b", "from two").await;
    let named = |name: &str| SyncOptions { name: name.into(), ..Default::default() };
    for _ in 0..3 {
        two.portability().sync_one_way(&one, named("there")).await.unwrap();
        one.portability().sync_one_way(&two, named("back")).await.unwrap();
    }
    let both = pairs(&[("a", "from one"), ("b", "from two")]);
    assert_eq!((contents(&one).await, contents(&two).await), (both.clone(), both));
    for client in [&one, &two] {
        for key in ["a", "b"] {
            assert_eq!(client.head(key).await.unwrap().revision, 1);
        }
    }
    one.delete("a", None).await.unwrap();
    one.portability().sync_one_way(&two, named("back")).await.unwrap();
    assert!(!one.exists("a").await.unwrap());
    let itself = one.portability().sync_one_way(&one, named("x")).await;
    assert_eq!(code(itself), Code::InvalidArgument);
}
