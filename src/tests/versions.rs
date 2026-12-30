//! Versions, retention and legal hold.

use super::support::*;
use crate::domain::limits::Op;
use crate::ports::AccessRequest;
use crate::*;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

fn until(at: i64) -> Retention {
    Retention { mode: RetentionMode::Governance, until: at, provider_enforced: false }
}

async fn kinds(client: &Client, key: &str) -> Vec<String> {
    client.versions().list(key, 100, None).await.unwrap().into_iter().map(|version| version.kind).collect()
}

async fn text(client: &Client, key: &str, generation: &str) -> String {
    let object = client.versions().get(key, generation, None).await.unwrap();
    String::from_utf8(object.body.bytes().await.unwrap().to_vec()).unwrap()
}

#[tokio::test]
async fn history_on_every_database() {
    on_every_database("versions", |database| async move {
        let world = World::new(1, database);
        let client = world.open().await;
        let first = put(&client, "k", "one").await;
        assert_eq!(client.versions().list("k", 10, None).await.unwrap().len(), 1);
        client.versions().enable().await.unwrap();
        let second = put(&client, "k", "two").await;
        client.versions().set_legal_hold("k", &second.generation, true).await.unwrap();
        client.versions().set_legal_hold("k", &second.generation, false).await.unwrap();
        let deleted = client.delete("k", None).await.unwrap();
        // Bytes that stay are not an operation of their own.
        assert_eq!((deleted.physical, deleted.operation_id, deleted.revision), ("retained", None, 3));
        client.delete("k", None).await.unwrap();
        assert_eq!(kinds(&client, "k").await, ["marker", "object", "object"]);
        assert_eq!(code(client.get("k", GetOptions::default()).await), Code::NotFound);
        assert_eq!(text(&client, "k", &first.generation).await, "one");
        let range = ByteRange::Inclusive(1, 1);
        let part = client.versions().get("k", &second.generation, Some(range)).await.unwrap();
        assert_eq!(part.body.bytes().await.unwrap(), "w");
        assert_eq!(client.versions().head("k", &first.generation).await.unwrap().size, 3);
        check_usage(&client).await;

        let restored = client.versions().restore("k", &first.generation, None).await.unwrap();
        assert_eq!((read(&client, "k").await.as_deref(), restored.revision), (Some("one"), 4));
        assert!(![&first.generation, &second.generation].contains(&&restored.generation));
        assert_eq!(kinds(&client, "k").await, ["object", "marker", "object", "object"]);
        let listed = client.versions().list("k", 1, None).await.unwrap();
        assert!(listed[0].current && listed[0].generation == restored.generation);
        let next = client.versions().list("k", 2, Some(listed[0].revision)).await.unwrap();
        assert_eq!(next.iter().map(|version| version.revision).collect::<Vec<_>>(), [3, 2]);
        check_usage(&client).await;

        // The current one goes with the key, an old one and a marker by themselves.
        assert_eq!(code(client.versions().delete("k", &restored.generation).await), Code::Conflict);
        let gone = client.versions().delete("k", &first.generation).await.unwrap();
        assert_eq!(gone.physical, "deleted");
        assert_eq!(client.versions().delete("k", &next[0].generation).await.unwrap().physical, "none");
        assert_eq!(code(client.versions().get("k", &first.generation, None).await), Code::NotFound);
        assert_eq!(kinds(&client, "k").await, ["object", "object"]);
        world.settle(&client).await;
        assert_eq!(world.stores[0].keys().len(), 2);
        check_usage(&client).await;
        client.close().await;
    })
    .await;
}

#[tokio::test]
async fn suspended_keeps_only_what_was_kept() {
    let world = World::new(1, memory_db());
    let client = world.open().await;
    client.versions().enable().await.unwrap();
    let first = put(&client, "k", "one").await;
    put(&client, "k", "two").await;
    client.versions().suspend().await.unwrap();
    // The current one was made while versions were on, so it stays; the next one does not.
    put(&client, "k", "three").await;
    put(&client, "k", "four").await;
    assert_eq!(kinds(&client, "k").await, ["object", "object", "object"]);
    assert_eq!(text(&client, "k", &first.generation).await, "one");
    assert_eq!(world.stores[0].keys().len(), 3);
    check_usage(&client).await;
}

#[tokio::test]
async fn purge_by_age_and_number() {
    let world = World::new(1, memory_db());
    let client = world.open().await;
    client.versions().enable().await.unwrap();
    for key in ["a", "b"] {
        for content in ["1", "2", "3", "4"] {
            put(&client, key, content).await;
            world.clock.advance(DAY);
        }
    }
    let old = client.versions().list("a", 10, None).await.unwrap().pop().unwrap();
    client.versions().set_retention("a", &old.generation, until(T0 + 100 * DAY)).await.unwrap();
    client.delete("b", None).await.unwrap();
    let options = |cursor| PurgeOptions { keep_last: 1, max_items: 1, cursor, ..PurgeOptions::default() };
    let (mut cursor, mut removed, mut calls) = (None, 0, 0);
    loop {
        let report = client.versions().purge(options(cursor)).await.unwrap();
        removed += report.removed;
        calls += 1;
        cursor = report.cursor;
        if cursor.is_none() {
            break;
        }
        assert!(calls < 10, "it goes on");
    }
    // a: 4 current, 3 kept, 2 removed, 1 retained. b: marker, 4 kept, 3 to 1 removed.
    assert_eq!(removed, 4);
    assert_eq!(kinds(&client, "a").await.len(), 3);
    assert_eq!(kinds(&client, "b").await, ["marker", "object"]);
    let young = PurgeOptions { older_than: Duration::from_secs(86_400 * 2), ..PurgeOptions::default() };
    let report = client.versions().purge(young).await.unwrap();
    assert_eq!((report.removed, report.protected), (1, 1));
    let report = client.versions().purge(PurgeOptions::default()).await.unwrap();
    // The marker hides nothing any more.
    assert_eq!((report.removed, report.protected, report.bytes_released), (2, 1, 1));
    assert!(kinds(&client, "b").await.is_empty());
    check_usage(&client).await;
    world.settle(&client).await;
    assert_eq!(world.stores[0].keys().len(), 2);
}

#[tokio::test]
async fn a_tombstone_with_history_is_not_pruned() {
    let world = World::new(1, memory_db());
    let client = world.open().await;
    client.versions().enable().await.unwrap();
    let first = put(&client, "k", "one").await;
    client.delete("k", None).await.unwrap();
    world.clock.advance(60 * DAY);
    world.settle(&client).await;
    assert_eq!(client.locate("k").await.unwrap().state, "deleted");
    client.versions().restore("k", &first.generation, None).await.unwrap();
    assert_eq!(client.head("k").await.unwrap().revision, 3);
}

#[tokio::test]
async fn retention_holds_against_every_deletion() {
    // Without versions, so that nothing but the protection keeps the bytes.
    for mode in ["retention", "hold"] {
        let world = World::new(2, memory_db());
        let client = world.open().await;
        let kept = put(&client, "k", "content").await;
        put(&client, "other", "x").await;
        let protected = match mode {
            "hold" => client.versions().set_legal_hold("k", &kept.generation, true).await,
            _ => client.versions().set_retention("k", &kept.generation, until(T0 + 90 * DAY)).await,
        };
        assert!(protected.unwrap().current);
        assert_eq!(code(client.delete("k", None).await), Code::Retention);
        assert_eq!(code(client.move_object("k", "n", CopyOptions::default()).await), Code::Retention);
        assert_eq!(client.replicas().trim("k", Some(1), true).await.unwrap().len(), 1);
        // An overwrite keeps the bytes, although versions are not on.
        put(&client, "k", "new").await;
        put(&client, "k", "newer").await;
        assert_eq!(world.stores[0].keys().len(), 3);
        client.versions().enable().await.unwrap();
        assert_eq!(code(client.versions().delete("k", &kept.generation).await), Code::Retention);
        assert_eq!(client.versions().purge(PurgeOptions::default()).await.unwrap().protected, 1);
        // A pending deletion of the same bytes, whoever ordered it, finds the protection too.
        for store in &world.stores {
            store.fail(Op::Delete, Fault::Broken);
        }
        assert_eq!(client.delete("other", None).await.unwrap().physical, "retained");
        let _ = client.versions().purge(PurgeOptions::default()).await.unwrap();
        let db = &client.engine().db;
        let physical =
            texts(db, "SELECT physical_key FROM bucketweave_versions WHERE logical_key = 'k' ORDER BY revision")
                .await
                .remove(0);
        execute(db, &format!("UPDATE bucketweave_transfers SET physical_key = '{physical}' WHERE kind = 'cleanup' AND state = 'pending'")).await;
        assert_eq!(
            ints(db, "SELECT COUNT(*) FROM bucketweave_transfers WHERE kind = 'cleanup' AND state = 'pending'").await,
            [1]
        );
        world.settle(&client).await;
        assert_eq!(text(&client, "k", &kept.generation).await, "content");
        check_usage(&client).await;
        if mode == "hold" {
            client.versions().set_legal_hold("k", &kept.generation, false).await.unwrap();
        } else {
            world.clock.advance(91 * DAY);
        }
        assert_eq!(client.versions().delete("k", &kept.generation).await.unwrap().physical, "deleted");
    }
}

#[tokio::test]
async fn who_may_shorten_a_retention() {
    let asked: Arc<Mutex<Vec<AccessRequest>>> = Arc::default();
    let log = asked.clone();
    let mut world = World::new(1, memory_db());
    world.config = world.config.authorizer(move |request: &AccessRequest| {
        log.lock().unwrap().push(request.clone());
        request.action != "bypass-retention" || request.principal == "boss"
    });
    let base = world.open().await;
    let [clerk, boss] = ["clerk", "boss"].map(|name| base.for_principal(name, BTreeMap::new()));
    let kept = put(&clerk, "k", "x").await.generation;
    clerk.versions().set_retention("k", &kept, until(T0 + 10 * DAY)).await.unwrap();
    clerk.versions().set_retention("k", &kept, until(T0 + 20 * DAY)).await.unwrap();
    assert_eq!(code(clerk.versions().set_retention("k", &kept, until(T0 + DAY)).await), Code::AccessDenied);
    let last = asked.lock().unwrap().last().unwrap().clone();
    assert_eq!((last.action, last.generation.as_ref()), ("bypass-retention", Some(&kept)));
    boss.versions().set_retention("k", &kept, until(T0 + DAY)).await.unwrap();
    clerk.versions().set_legal_hold("k", &kept, true).await.unwrap();
    assert_eq!(code(clerk.versions().set_legal_hold("k", &kept, false).await), Code::AccessDenied);
    boss.versions().set_legal_hold("k", &kept, false).await.unwrap();
    let strict = Retention { mode: RetentionMode::Compliance, ..until(T0 + 30 * DAY) };
    boss.versions().set_retention("k", &kept, strict).await.unwrap();
    assert_eq!(code(boss.versions().set_retention("k", &kept, until(T0 + 40 * DAY)).await), Code::Retention);
    let shorter = Retention { until: T0 + 29 * DAY, ..strict };
    assert_eq!(code(boss.versions().set_retention("k", &kept, shorter).await), Code::Retention);
    let info = boss.versions().list("k", 1, None).await.unwrap().remove(0);
    assert_eq!((info.retention_mode.as_deref(), info.retain_until), (Some("compliance"), Some(T0 + 30 * DAY)));
}

#[tokio::test]
async fn a_provider_that_enforces_it_needs_the_capability() {
    let lock = Retention { mode: RetentionMode::Compliance, until: T0 + DAY, provider_enforced: true };
    let world = World::with(vec![provider("a").capability("objectLock", false)], memory_db());
    let client = world.open().await;
    let kept = put(&client, "k", "x").await.generation;
    assert_eq!(code(client.versions().set_retention("k", &kept, lock).await), Code::Unsupported);
    assert!(client.versions().list("k", 1, None).await.unwrap()[0].retain_until.is_none());

    let world = World::new(1, memory_db());
    let client = world.open().await;
    let kept = put(&client, "k", "x").await.generation;
    client.versions().set_retention("k", &kept, lock).await.unwrap();
    let locks = world.stores[0].locks.lock().unwrap().clone();
    assert_eq!(locks.values().collect::<Vec<_>>(), [&(true, T0 + DAY)]);
}

#[tokio::test]
async fn a_restore_that_stops_goes_on_with_its_token() {
    for (point, copied) in [("copy-reserved", false), ("copy-sent", true), ("after-evidence", true)] {
        let world = World::new(1, memory_db());
        let client = world.open().await;
        client.versions().enable().await.unwrap();
        let first = put(&client, "k", "one").await;
        put(&client, "k", "two").await;
        let token = Some("restore-1");
        if point.starts_with("copy") {
            // Those points belong to further copies.
            continue;
        }
        crash(&client, point, client.versions().restore("k", &first.generation, token)).await;
        assert_eq!(code(client.versions().restore("k", &first.generation, token).await), Code::InProgress);
        world.clock.advance(LEASE);
        let restored = client.versions().restore("k", &first.generation, token).await.unwrap();
        assert!(copied && restored.replayed);
        assert_eq!(read(&client, "k").await.as_deref(), Some("one"));
        assert_eq!(world.stores[0].count(Op::Copy), 1);
        // The version may be gone when the receipt is asked for again.
        client.versions().delete("k", &first.generation).await.unwrap();
        let again = client.versions().restore("k", &first.generation, token).await.unwrap();
        assert_eq!(again.generation, restored.generation);
        world.settle(&client).await;
        world.check_no_orphans_but_open(&client).await;
        check_usage(&client).await;
    }
}

#[tokio::test]
async fn a_crash_after_the_commit_changes_nothing() {
    let world = World::new(1, memory_db());
    let client = world.open().await;
    client.versions().enable().await.unwrap();
    let first = put(&client, "k", "one").await;
    crash(&client, "after-publication", client.put("k", "two", PutOptions::default())).await;
    crash(&client, "after-delete", client.delete("k", None)).await;
    assert_eq!(kinds(&client, "k").await, ["marker", "object", "object"]);
    world.settle(&client).await;
    assert_eq!(world.stores[0].keys().len(), 2);
    assert_eq!(text(&client, "k", &first.generation).await, "one");
    check_usage(&client).await;
}

#[tokio::test]
async fn versions_with_several_copies() {
    let mut world = World::new(3, memory_db());
    world.config = world.config.copies(2, 2);
    let client = world.open().await;
    client.versions().enable().await.unwrap();
    let first = put(&client, "k", "one").await;
    let second = put(&client, "k", "two").await;
    assert_eq!((first.copies, second.copies), (2, 2));
    check_usage(&client).await;
    // One of the two copies of the old version is gone.
    for store in &world.stores {
        let mut objects = store.objects.lock().unwrap();
        if let Some(key) = objects.iter().find(|(_, object)| object.bytes == "one").map(|(key, _)| key.clone()) {
            objects.remove(&key);
            break;
        }
    }
    assert_eq!(text(&client, "k", &first.generation).await, "one");
    // The read found out, and there are not enough targets left that have the bytes.
    let restored = client.versions().restore("k", &first.generation, None).await.unwrap();
    assert_eq!((restored.copies, read(&client, "k").await.as_deref()), (2, Some("one")));
    assert_eq!(client.versions().delete("k", &second.generation).await.unwrap().physical, "deleted");
    world.settle(&client).await;
    check_usage(&client).await;
    world.check_no_orphans_but_open(&client).await;
    client.versions().purge(PurgeOptions::default()).await.unwrap();
    world.settle(&client).await;
    assert_eq!(world.stores.iter().map(|store| store.keys().len()).sum::<usize>(), 2);
    check_usage(&client).await;
}

#[tokio::test]
async fn nothing_of_this_without_the_feature() {
    let world = World::new(1, memory_db());
    let client = world.open().await;
    let only = put(&client, "k", "one").await.generation;
    assert_eq!(text(&client, "k", &only).await, "one");
    let unknown = "0".repeat(32);
    assert_eq!(code(client.versions().head("k", &unknown).await), Code::NotFound);
    assert_eq!(code(client.versions().delete("k", &unknown).await), Code::NotFound);
    assert_eq!(client.versions().purge(PurgeOptions::default()).await.unwrap(), PurgeReport::default());
    assert_eq!(code(client.versions().restore("k", &only, None).await), Code::Conflict);
    assert!(client.inspect().await.unwrap().features.is_empty());
}

#[tokio::test]
async fn a_version_is_as_young_as_its_last_write() {
    let world = World::new(1, memory_db());
    let client = world.open().await;
    put(&client, "k", "1").await;
    world.clock.advance(DAY);
    // The key is a day old, this object is not.
    put(&client, "k", "2").await;
    client.versions().enable().await.unwrap();
    assert_eq!(client.versions().list("k", 9, None).await.unwrap()[0].created_at, T0 + DAY);
    world.clock.advance(DAY);
    put(&client, "k", "3").await;
    let times: Vec<_> = client.versions().list("k", 9, None).await.unwrap().iter().map(|v| v.created_at).collect();
    assert_eq!(times, [T0 + 2 * DAY, T0 + DAY]);
    assert_eq!(client.head("k").await.unwrap().created_at, T0);
}

/// A catalog has many namespaces, and each may have other features.
#[tokio::test]
async fn bytes_that_another_namespace_refers_to_stay() {
    on_every_database("namespaces", |database| async move {
        let world = World::new(1, database.clone());
        let client = world.open().await;
        client.versions().enable().await.unwrap();
        put(&client, "k", "old").await;
        put(&client, "k", "new").await;
        let db = &client.engine().db;
        let old = texts(db, "SELECT physical_key FROM bucketweave_versions ORDER BY revision").await.remove(0);
        // The other one has no features, and a deletion with this key in it.
        let other = world.stores[0].clone();
        let config = Config::new("other").database(database).clock(world.clock.clone());
        let config = config.random(Unit(0.0)).allow_ephemeral(true).provider(provider("a"));
        let second = Client::open(config.backend("memory", ABILITIES, move |_| Ok(other.backend()))).await.unwrap();
        put(&second, "x", "x").await;
        crash(&second, "after-delete", second.delete("x", None)).await;
        execute(db, &format!("UPDATE bucketweave_transfers SET physical_key = '{old}' WHERE kind = 'cleanup'")).await;
        second.cleanup(MaintenanceOptions::default()).await.unwrap();
        assert!(world.stores[0].keys().contains(&old));
        let state = "SELECT last_error FROM bucketweave_transfers WHERE kind = 'cleanup'";
        assert_eq!(texts(db, state).await, ["CONFLICT"]);
        let adopted = second.imports().adopt("a", [(old.as_str(), "mine")], Ownership::Managed).await.unwrap();
        assert_eq!((adopted[0].outcome, adopted[0].code), ("failed", Some("CONFLICT")));
        second.close().await;
        client.close().await;
    })
    .await;
}
