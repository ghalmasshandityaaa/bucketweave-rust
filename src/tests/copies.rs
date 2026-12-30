//! Copy, move, and moving a prefix.

use super::support::*;
use crate::domain::limits::Op;
use crate::ports::AccessRequest;
use crate::*;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

fn with_token(token: &str) -> CopyOptions {
    CopyOptions { idempotency_token: Some(token.into()), ..CopyOptions::default() }
}

fn through() -> CopyOptions {
    CopyOptions { allow_transfer: true, ..CopyOptions::default() }
}

#[tokio::test]
async fn the_provider_copies_on_one_target() {
    on_every_database("copy", |database| async move {
        let world = World::new(2, database);
        let client = world.open().await;
        let source = client
            .put("a", "content", PutOptions { content_type: Some("text/a".into()), ..Default::default() })
            .await
            .unwrap();
        let copy = client.copy("a", "b", CopyOptions::default()).await.unwrap();
        assert_ne!(copy.generation, source.generation);
        assert_eq!((copy.provider_id.as_str(), copy.content_type.as_str(), copy.revision), ("a", "text/a", 1));
        assert_eq!(copy.sha256, source.sha256);
        assert_eq!((world.stores[0].count(Op::Copy), world.stores[0].count(Op::Get)), (1, 0));
        let tags = BTreeMap::from([("t".to_owned(), "1".to_owned())]);
        let options = CopyOptions { content_type: Some("text/b".into()), tags: Some(tags.clone()), ..through() };
        client.copy("a", "c", options).await.unwrap();
        let info = client.head("c").await.unwrap();
        assert_eq!((info.content_type.as_str(), &info.tags), ("text/b", &tags));
        // Each of them lives by itself.
        client.delete("a", None).await.unwrap();
        assert_eq!(read(&client, "b").await.as_deref(), Some("content"));
        check_usage(&client).await;

        let moved = client.move_object("b", "d", CopyOptions::default()).await.unwrap();
        assert!(moved.source.deleted);
        assert_eq!((read(&client, "b").await, read(&client, "d").await.as_deref()), (None, Some("content")));
        world.settle(&client).await;
        assert_eq!(world.stores[0].keys().len(), 2);
        check_usage(&client).await;
        client.close().await;
    })
    .await;
}

#[tokio::test]
async fn conditions() {
    let world = World::new(1, memory_db());
    let client = world.open().await;
    put(&client, "a", "one").await;
    put(&client, "b", "two").await;
    let stale = CopyOptions { if_source_generation: Some("0".repeat(32)), ..CopyOptions::default() };
    assert_eq!(code(client.copy("a", "c", stale).await), Code::Conflict);
    let absent = CopyOptions { if_absent: true, ..CopyOptions::default() };
    assert_eq!(code(client.copy("a", "b", absent).await), Code::Conflict);
    let revision = CopyOptions { if_revision: Some(7), ..CopyOptions::default() };
    assert_eq!(code(client.copy("a", "b", revision).await), Code::Conflict);
    assert_eq!(code(client.copy("none", "b", CopyOptions::default()).await), Code::NotFound);
    let same = client.move_object("a", "a", CopyOptions::default()).await.unwrap_err();
    assert_eq!((same.code(), same.context()), (Code::InvalidArgument, Some("destination")));
    // Onto itself makes a new generation.
    client.copy("a", "a", CopyOptions::default()).await.unwrap();
    assert_eq!(client.head("a").await.unwrap().revision, 2);
    check_usage(&client).await;
}

#[tokio::test]
async fn bytes_pass_through_only_if_allowed() {
    let mut world = World::with(vec![provider("a").capability("copyIfMatch", false), provider("b")], memory_db());
    world.config = world.config.overwrite(Overwrite::Relocate);
    let client = world.open().await;
    put(&client, "a", "content").await;
    let error = client.copy("a", "b", CopyOptions::default()).await.unwrap_err();
    assert_eq!(error.code(), Code::Unsupported);
    assert!(error.context().unwrap().contains("allow_transfer"));
    let to_b = CopyOptions { providers: Some(vec!["b".into()]), ..through() };
    assert_eq!(client.copy("a", "b", to_b.clone()).await.unwrap().provider_id, "b");
    assert_eq!(read(&client, "b").await.as_deref(), Some("content"));
    // The source breaks once and is asked again.
    world.stores[0].fail(Op::Get, Fault::Lost);
    client.copy("a", "c", to_b.clone()).await.unwrap();
    // A failure of the source is not one of the new object.
    world.stores[0].fail(Op::Get, Fault::Corrupt);
    let error = client.copy("a", "d", to_b).await.unwrap_err();
    assert_eq!((error.code(), error.provider_id()), (Code::Integrity, Some("a")));
    assert!(!client.exists("d").await.unwrap());
    world.settle(&client).await;
    world.check_no_orphans_but_open(&client).await;
    check_usage(&client).await;
}

#[tokio::test]
async fn failures_of_the_native_copy() {
    let world = World::new(1, memory_db());
    let client = world.open().await;
    put(&client, "a", "content").await;
    // An answer that is lost is looked up; a refused one is tried again.
    world.stores[0].fail(Op::Copy, Fault::Lost);
    client.copy("a", "b", CopyOptions::default()).await.unwrap();
    assert_eq!(world.stores[0].count(Op::Copy), 1);
    world.stores[0].fail(Op::Copy, Fault::Broken);
    client.copy("a", "c", CopyOptions::default()).await.unwrap();
    check_usage(&client).await;
    // Somebody changed the bytes behind the catalog.
    let key = world.stores[0].keys().remove(0);
    let bytes = texts(&client.engine().db, "SELECT physical_key FROM bucketweave_routes WHERE logical_key = 'a'").await;
    assert!(world.stores[0].keys().contains(&bytes[0]), "{key}");
    world.stores[0].objects.lock().unwrap().get_mut(&bytes[0]).unwrap().bytes = "changed".into();
    assert_eq!(code(client.copy("a", "d", CopyOptions::default()).await), Code::Conflict);
    world.settle(&client).await;
    world.check_no_orphans_but_open(&client).await;
    check_usage(&client).await;
}

#[tokio::test]
async fn a_move_that_stops_is_finished_with_its_token() {
    for point in ["after-evidence", "after-publication", "after-copy", "after-delete"] {
        let world = World::new(1, memory_db());
        let client = world.open().await;
        put(&client, "a", "content").await;
        crash(&client, point, client.move_object("a", "b", with_token("m"))).await;
        world.clock.advance(LEASE);
        let moved = client.move_object("a", "b", with_token("m")).await.unwrap();
        assert!(moved.receipt.replayed, "{point}");
        assert_eq!(moved.source.deleted, point != "after-delete", "{point}");
        assert_eq!((read(&client, "a").await, read(&client, "b").await.as_deref()), (None, Some("content")));
        world.settle(&client).await;
        assert_eq!(world.stores[0].keys().len(), 1, "{point}");
        check_usage(&client).await;
    }
}

#[tokio::test]
async fn a_repeated_move_deletes_only_what_was_copied() {
    for (content, wait, deleted) in [("content", 0, true), ("content", 1, false), ("changed", 0, false)] {
        let world = World::new(1, memory_db());
        let client = world.open().await;
        put(&client, "a", "content").await;
        crash(&client, "after-copy", client.move_object("a", "b", with_token("m"))).await;
        // Another process writes the source in between.
        world.clock.advance(wait);
        put(&client, "a", content).await;
        let moved = client.move_object("a", "b", with_token("m")).await.unwrap();
        assert_eq!((moved.receipt.replayed, moved.source.deleted), (true, deleted));
        let source = serde_json::to_value(&moved.source).unwrap();
        let revision = if deleted { 3 } else { 2 };
        let physical = if deleted { "deleted" } else { "none" };
        assert_eq!((source["key"].as_str(), moved.source.revision), (Some("a"), revision));
        assert_eq!((source["physical"].as_str(), source["operationId"].is_string()), (Some(physical), deleted));
        assert_eq!(read(&client, "a").await.is_some(), !deleted);
        check_usage(&client).await;
    }
    // With the generation named there is nothing to guess.
    let world = World::new(1, memory_db());
    let client = world.open().await;
    let generation = put(&client, "a", "content").await.generation;
    let options = || CopyOptions { if_source_generation: Some(generation.clone()), ..with_token("m") };
    crash(&client, "after-copy", client.move_object("a", "b", options())).await;
    execute(&client.engine().db, "UPDATE bucketweave_routes SET sha256 = NULL, updated_at = updated_at + 5").await;
    assert!(client.move_object("a", "b", options()).await.unwrap().source.deleted);
    assert_eq!(code(client.move_object("a", "b", with_token("m")).await), Code::IdempotencyMismatch);
}

#[tokio::test]
async fn a_source_that_changes_during_a_move_stays() {
    let world = World::new(1, memory_db());
    let client = world.open().await;
    put(&client, "a", "one").await;
    let hold = Arc::new(Hold::default());
    world.stores[0].fail(Op::Copy, Fault::Hold(hold.clone()));
    let mover = client.clone();
    let moving = tokio::spawn(async move { mover.move_object("a", "b", CopyOptions::default()).await });
    hold.reached.notified().await;
    let receipt = client.put("a", "two", PutOptions::default()).await.unwrap();
    hold.go_on.notify_one();
    let done = moving.await.unwrap();
    // The bytes of the old generation are gone when the copy starts, or the move leaves the new one.
    if let Ok(moved) = done {
        assert!(!moved.source.deleted);
        assert_eq!((moved.source.revision, moved.source.physical), (2, "none"));
    }
    assert_eq!(client.head("a").await.unwrap().generation, receipt.generation);
    world.settle(&client).await;
    world.check_no_orphans_but_open(&client).await;
    check_usage(&client).await;
}

#[tokio::test]
async fn tokens_of_copy_move_and_restore() {
    let world = World::new(1, memory_db());
    let client = world.open().await;
    client.versions().enable().await.unwrap();
    let first = put(&client, "a", "one").await;
    let copied = client.copy("a", "b", with_token("t")).await.unwrap();
    // What the source is now does not matter.
    put(&client, "a", "two").await;
    let again = client.copy("a", "b", with_token("t")).await.unwrap();
    assert!(again.replayed && again.generation == copied.generation);
    client.delete("a", None).await.unwrap();
    assert!(client.copy("a", "b", with_token("t")).await.unwrap().replayed);
    assert_eq!(code(client.copy("a", "c", with_token("t")).await), Code::IdempotencyMismatch);
    let other = CopyOptions { tags: Some(BTreeMap::new()), ..with_token("t") };
    assert_eq!(code(client.copy("a", "b", other).await), Code::IdempotencyMismatch);
    let restored = client.versions().restore("a", &first.generation, Some("t")).await;
    assert_eq!(code(restored), Code::IdempotencyMismatch);
    // A move has tokens of its own, a put too.
    client.versions().restore("a", &first.generation, Some("r")).await.unwrap();
    assert!(client.move_object("a", "b", with_token("t")).await.unwrap().source.deleted);
    check_usage(&client).await;
}

#[tokio::test]
async fn moving_a_prefix_goes_on_and_reports() {
    on_every_database("move_prefix", |database| async move {
        let world = World::new(1, database);
        let client = world.open().await;
        for key in ["a/1", "a/2", "a/3", "ab"] {
            put(&client, key, key).await;
        }
        put(&client, "b/2", "there").await;
        assert_eq!(code(client.move_prefix("a/", "a/b/", false).await), Code::InvalidArgument);
        let job = client.move_prefix("a/", "b/", false).await.unwrap();
        assert_eq!(client.move_prefix("a/", "b/", false).await.unwrap().id, job.id);
        crash(&client, "after-copy", client.jobs().run(&job.id, 1)).await;
        check_usage(&client).await;
        world.clock.advance(LEASE);
        let done = finish(&client, &job).await;
        assert_eq!((done.state.as_str(), done.done, done.failed), ("done", 2, 1));
        assert_eq!(read(&client, "b/1").await.as_deref(), Some("a/1"));
        assert_eq!(read(&client, "b/2").await.as_deref(), Some("there"));
        assert_eq!(read(&client, "a/2").await.as_deref(), Some("a/2"));
        assert_eq!(read(&client, "ab").await.as_deref(), Some("ab"));
        world.settle(&client).await;
        assert_eq!(world.stores[0].keys().len(), 5);
        check_usage(&client).await;
        client.close().await;
    })
    .await;
}

#[tokio::test]
async fn who_may_copy() {
    let asked: Arc<Mutex<Vec<AccessRequest>>> = Arc::default();
    let log = asked.clone();
    let mut world = World::new(1, memory_db());
    world.config = world.config.authorizer(move |request: &AccessRequest| {
        log.lock().unwrap().push(request.clone());
        true
    });
    let client = world.open().await.for_principal("p", BTreeMap::new());
    put(&client, "a", "x").await;
    asked.lock().unwrap().clear();
    client.move_object("a", "b", CopyOptions::default()).await.unwrap();
    let seen: Vec<_> = asked.lock().unwrap().iter().map(|r| (r.action, r.key.clone(), r.target_key.clone())).collect();
    let [a, b] = ["a", "b"].map(|key| Some(key.to_owned()));
    assert_eq!(
        seen[..3],
        [("copy-source", a.clone(), b.clone()), ("copy-destination", b.clone(), None), ("delete", a, None),]
    );
    // Asked again before the new object is published.
    assert!(seen[3..].iter().all(|(action, key, _)| *action == "copy-destination" && *key == b));
}

#[tokio::test]
async fn copies_with_replicas() {
    let mut world = World::new(3, memory_db());
    world.config = world.config.copies(2, 2);
    let client = world.open().await;
    put(&client, "a", "content").await;
    let copy = client.copy("a", "b", CopyOptions::default()).await.unwrap();
    assert_eq!((copy.copies, copy.deferred), (2, 0));
    assert_eq!(world.stores.iter().map(|store| store.count(Op::Copy)).sum::<usize>(), 2);
    check_usage(&client).await;
    client.move_object("b", "c", CopyOptions::default()).await.unwrap();
    world.settle(&client).await;
    world.check_no_orphans_but_open(&client).await;
    check_usage(&client).await;
}
