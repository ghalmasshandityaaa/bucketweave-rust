//! Several copies: writing, reading, repair, backfill, trim, hedging, scrub.

use super::support::*;
use crate::domain::limits::Op;
use crate::*;
use std::sync::Arc;
use std::time::Duration;

fn several(count: usize, copies: usize, min_writes: usize, database: Database) -> World {
    let mut world = World::new(count, database);
    world.config = world.config.copies(copies, min_writes);
    world
}

async fn states(client: &Client, key: &str) -> Vec<(String, String)> {
    let copies = client.replicas().list(key).await.unwrap();
    copies.into_iter().map(|copy| (copy.provider_id, copy.state)).collect()
}

fn healthy(ids: &[&str]) -> Vec<(String, String)> {
    ids.iter().map(|id| ((*id).to_owned(), "healthy".to_owned())).collect()
}

fn stream(content: &str) -> Body {
    Body::stream(content.len() as u64, futures_util::stream::iter([Ok(content.to_owned().into())]))
}

fn sizes(world: &World) -> Vec<usize> {
    world.stores.iter().map(|store| store.keys().len()).collect()
}

/// Empties a store without telling anyone.
fn lose(world: &World, store: usize) {
    world.stores[store].objects.lock().unwrap().clear();
}

async fn check(world: &World, client: &Client) {
    check_usage(client).await;
    world.settle(client).await;
    check_usage(client).await;
    world.check_no_orphans_but_open(client).await;
}

#[tokio::test]
async fn a_put_writes_every_copy() {
    on_every_database("copies", |database| async move {
        let world = several(3, 2, 2, database);
        let client = world.open().await;
        assert_eq!(client.inspect().await.unwrap().features, ["replicas"]);
        for body in [Body::bytes("body"), stream("body")] {
            let receipt = client.put("k", body, PutOptions::default()).await.unwrap();
            assert_eq!((receipt.copies, receipt.deferred, receipt.provider_id.as_str()), (2, 0, "a"));
            assert_eq!(states(&client, "k").await, healthy(&["a", "b"]));
            check_usage(&client).await;
            assert_eq!(sizes(&world), [1, 1, 0]);
        }
        assert_eq!(client.delete("k", None).await.unwrap().physical, "deleted");
        assert_eq!(sizes(&world), [0, 0, 0]);
        check(&world, &client).await;
        client.close().await;
    })
    .await;
}

#[tokio::test]
async fn a_failed_copy_moves_the_write_to_other_targets() {
    let world = several(3, 2, 2, memory_db());
    let client = world.open().await;
    world.stores[1].fail(Op::Put, Fault::Refuse).fail(Op::Put, Fault::Refuse);
    let receipt = client.put("k", "body", PutOptions::default()).await.unwrap();
    assert_eq!((receipt.copies, receipt.provider_id.as_str()), (2, "a"));
    assert_eq!(states(&client, "k").await, healthy(&["a", "c"]));
    check(&world, &client).await;
    assert_eq!(sizes(&world), [1, 0, 1]);
}

#[tokio::test]
async fn without_enough_targets_nothing_is_published() {
    let world = several(2, 2, 2, memory_db());
    let client = world.open().await;
    for _ in 0..9 {
        world.stores[1].fail(Op::Put, Fault::Refuse);
    }
    assert_eq!(code(client.put("k", "body", PutOptions::default()).await), Code::ProviderUnavailable);
    assert!(!client.exists("k").await.unwrap());
    check(&world, &client).await;
    assert_eq!(sizes(&world), [0, 0]);
}

#[tokio::test]
async fn a_missing_copy_is_repaired_later() {
    for (bad, good) in [(0, "b"), (1, "a")] {
        for body in [Body::bytes("body"), stream("body")] {
            let mut world = several(2, 2, 1, memory_db());
            world.config = world.config.allow_deferred(true);
            let client = world.open().await;
            world.stores[bad].fail(Op::Put, Fault::Refuse).fail(Op::Put, Fault::Refuse);
            let receipt = client.put("k", body, PutOptions::default()).await.unwrap();
            assert_eq!((receipt.provider_id.as_str(), receipt.copies, receipt.deferred), (good, 1, 1));
            assert_eq!(read(&client, "k").await.as_deref(), Some("body"));
            check_usage(&client).await;
            let job = client.jobs().list(JobFilter::default()).await.unwrap().remove(0);
            assert_eq!((job.kind.as_str(), &job.params["copies"]), ("repair", &serde_json::json!("2")));
            for _ in 0..3 {
                client.run_maintenance(MaintenanceOptions::default()).await.unwrap();
                world.clock.advance(60_000);
            }
            assert_eq!(client.jobs().get(&job.id).await.unwrap().state, "done");
            let mut now = states(&client, "k").await;
            now.sort();
            assert_eq!(now, healthy(&["a", "b"]));
            assert_eq!(client.head("k").await.unwrap().revision, 2);
            check(&world, &client).await;
        }
    }
}

#[tokio::test]
async fn fewer_than_min_writes_is_a_failure() {
    let mut world = several(3, 3, 2, memory_db());
    world.config = world.config.allow_deferred(true);
    let client = world.open().await;
    for store in &world.stores[1..] {
        for _ in 0..9 {
            store.fail(Op::Put, Fault::Refuse);
        }
    }
    assert_eq!(code(client.put("k", "body", PutOptions::default()).await), Code::ProviderUnavailable);
    let error = client.put("k", stream("body"), PutOptions::default()).await.unwrap_err();
    assert!(matches!(error.code(), Code::ReplayRequired | Code::ProviderUnavailable), "{error}");
    check(&world, &client).await;
    assert_eq!(sizes(&world), [0, 0, 0]);
}

#[tokio::test]
async fn a_full_target_defers_a_copy() {
    let providers = || vec![provider("a"), provider("b").limits(vec![Limit::new(Metric::Bytes, Window::None, 3)])];
    let mut world = World::with(providers(), memory_db());
    world.config = world.config.copies(2, 1).allow_deferred(true);
    let client = world.open().await;
    let receipt = client.put("k", "body", PutOptions::default()).await.unwrap();
    assert_eq!((receipt.copies, receipt.deferred), (1, 1));
    let options = ExplainOptions { size: 4, ..ExplainOptions::default() };
    assert_eq!(client.explain_write("x", options).await.unwrap().deferred, Some(1));
    check_usage(&client).await;
    let mut world = World::with(providers(), memory_db());
    world.config = world.config.copies(2, 2);
    let client = world.open().await;
    let error = client.put("k", "body", PutOptions::default()).await.unwrap_err();
    assert_eq!(error.code(), Code::NoEligibleProvider);
    assert_eq!(error.reasons()["b"], "INSUFFICIENT_STORAGE");
    assert_eq!(error.reasons()["a"], "NO_INDEPENDENT_SET");
}

#[tokio::test]
async fn a_large_stream_goes_to_all_in_small_pieces() {
    let world = several(3, 3, 3, memory_db());
    let client = world.open().await;
    let chunk = bytes::Bytes::from(vec![7; 1 << 16]);
    let body = Body::stream(20 << 20, futures_util::stream::iter((0..320).map(move |_| Ok(chunk.clone()))));
    assert_eq!(client.put("k", body, PutOptions::default()).await.unwrap().copies, 3);
    for store in &world.stores {
        assert_eq!(store.objects.lock().unwrap().values().next().unwrap().bytes.len(), 20 << 20);
    }
    // One that breaks breaks all of them.
    let body = Body::stream(9, futures_util::stream::iter([Ok("four".into()), Err("disk".into())]));
    assert!(client.put("k", body, PutOptions::default()).await.is_err());
    check(&world, &client).await;
}

/// What one of them has stored is counted until it is deleted, also when the other refused.
#[tokio::test]
async fn a_stream_that_one_of_two_refuses_leaves_counted_bytes() {
    for refusing in [0, 1] {
        let world = several(2, 2, 2, memory_db());
        let client = world.open().await;
        world.stores[refusing].fail(Op::Put, Fault::Refuse);
        world.stores[1 - refusing].fail(Op::Delete, Fault::Answer(500, None, None));
        let body = Body::stream(4, futures_util::stream::iter([Ok("body".into())]));
        assert!(client.put("k", body, PutOptions::default()).await.is_err());
        assert_eq!(world.stores[1 - refusing].keys().len(), 1);
        let bytes = "SELECT committed FROM bucketweave_usage WHERE metric = 'bytes' AND committed <> 0";
        assert_eq!(ints(&client.engine().db, bytes).await, [4], "{refusing}");
        check(&world, &client).await;
        assert!(world.stores[1 - refusing].keys().is_empty());
    }
}

#[tokio::test]
async fn a_crash_while_writing_copies() {
    let token = || PutOptions { idempotency_token: Some("t".into()), ..PutOptions::default() };
    for deferred in [false, true] {
        for (point, published) in
            [("after-admission", false), ("after-upload", false), ("after-evidence", true), ("after-publication", true)]
        {
            let mut world = several(2, 2, if deferred { 1 } else { 2 }, memory_db());
            world.config = world.config.allow_deferred(deferred);
            let client = world.open().await;
            put(&client, "old", "x").await;
            if deferred {
                world.stores[1].fail(Op::Put, Fault::Refuse).fail(Op::Put, Fault::Refuse);
            }
            crash(&client, point, client.put("k", "body", token())).await;
            check(&world, &client).await;
            assert_eq!(client.exists("k").await.unwrap(), published, "{point}");
            if published {
                let mut now = states(&client, "k").await;
                now.sort();
                assert_eq!(now, healthy(&["a", "b"]), "{point}");
            }
            assert!(client.put("k", "body", token()).await.unwrap().copies >= 1);
            assert_eq!(read(&client, "k").await.as_deref(), Some("body"));
            check(&world, &client).await;
        }
    }
}

#[tokio::test]
async fn a_direct_upload_has_one_copy_first() {
    let world = several(2, 2, 2, memory_db());
    let client = world.open().await;
    let options = || PresignPutOptions { size: 4, ..PresignPutOptions::default() };
    let error = client.presign_put("k", options()).await.unwrap_err();
    assert_eq!(error.code(), Code::Unsupported);
    assert!(error.context().unwrap().contains("deferred"), "{error}");
    let mut world = several(2, 2, 1, memory_db());
    world.config = world.config.allow_deferred(true);
    let client = world.open().await;
    let ticket = client.presign_put("k", options()).await.unwrap();
    world.stage(0, &ticket, "body");
    let receipt = client.complete_upload(&ticket.upload_id, None).await.unwrap();
    assert_eq!((receipt.copies, receipt.deferred), (1, 1));
    client.run_maintenance(MaintenanceOptions::default()).await.unwrap();
    assert_eq!(states(&client, "k").await, healthy(&["a", "b"]));
    check(&world, &client).await;
}

#[tokio::test]
async fn reads_change_to_another_copy() {
    let world = several(2, 2, 2, memory_db());
    let client = world.open().await;
    put(&client, "k", "0123456789").await;
    // At the start, and in the middle of the stream.
    for fault in [Fault::Refuse, Fault::Lost] {
        let before = world.stores[1].count(Op::Get);
        world.stores[0].fail(Op::Get, fault);
        assert_eq!(read(&client, "k").await.as_deref(), Some("0123456789"));
        assert_eq!(world.stores[1].count(Op::Get), before + 1);
    }
    world.stores[0].fail(Op::Get, Fault::Lost);
    let options = GetOptions { range: Some(ByteRange::Inclusive(2, 7)), ..GetOptions::default() };
    assert_eq!(client.get("k", options).await.unwrap().body.bytes().await.unwrap(), "234567");
    check_usage(&client).await;
}

#[tokio::test]
async fn a_copy_that_is_gone_is_marked_and_replaced() {
    let mut world = several(2, 2, 1, memory_db());
    world.config = world.config.allow_deferred(true);
    let client = world.open().await;
    put(&client, "k", "body").await;
    lose(&world, 0);
    assert_eq!(read(&client, "k").await.as_deref(), Some("body"));
    let missing = ("a".to_owned(), "missing".to_owned());
    assert_eq!(states(&client, "k").await, [healthy(&["b"]).remove(0), missing]);
    assert_eq!(client.locate("k").await.unwrap().provider_id, "b");
    client.verify("k").await.unwrap();
    let decision = client.explain_read("k").await.unwrap();
    assert_eq!((decision.selected.as_deref(), decision.candidates.len()), (Some("b"), 2));
    assert_eq!(client.jobs().list(JobFilter::default()).await.unwrap()[0].kind, "repair");
    // A failed try leaves nothing behind: the key belongs to the copy that is missing.
    for _ in 0..9 {
        world.stores[0].fail(Op::Put, Fault::Broken);
    }
    assert!(client.replicas().replicate("k", None).await.is_err());
    check_usage(&client).await;
    world.stores[0].faults.lock().unwrap().clear();
    let wait = "SELECT COUNT(*) FROM bucketweave_transfers WHERE kind = 'cleanup' AND state = 'pending'";
    assert_eq!(ints(&client.engine().db, wait).await, [0]);
    crash(&client, "copy-sent", client.replicas().replicate("k", None)).await;
    world.clock.advance(LEASE);
    client.run_maintenance(MaintenanceOptions::default()).await.unwrap();
    assert_eq!(ints(&client.engine().db, wait).await, [0]);
    // It is written again at its own key.
    client.replicas().replicate("k", None).await.unwrap();
    assert_eq!(sizes(&world), [1, 1]);
    let mut now = states(&client, "k").await;
    now.sort();
    assert_eq!(now, healthy(&["a", "b"]));
    check(&world, &client).await;
}

#[tokio::test]
async fn a_read_turns_no_feature_on() {
    let world = several(2, 2, 2, memory_db());
    let client = world.open().await;
    put(&client, "k", "body").await;
    lose(&world, 0);
    read(&client, "k").await.unwrap();
    assert_eq!(states(&client, "k").await.len(), 2);
    assert_eq!(client.inspect().await.unwrap().features, ["replicas"]);
    // All of them are gone.
    lose(&world, 1);
    for _ in 0..2 {
        let error = client.get("k", GetOptions::default()).await.unwrap_err();
        assert_eq!((error.code(), error.cause()), (Code::RouteUnavailable, Some(Class::Missing)));
    }
    assert!(client.delete("k", None).await.unwrap().deleted);
    check(&world, &client).await;
}

#[tokio::test]
async fn a_copy_behind_an_open_breaker_is_asked_last() {
    let world = several(2, 2, 2, memory_db());
    let client = world.open().await;
    put(&client, "k", "body").await;
    for _ in 0..3 {
        world.stores[0].fail(Op::Get, Fault::Refuse);
    }
    for _ in 0..4 {
        assert_eq!(read(&client, "k").await.as_deref(), Some("body"));
    }
    assert_eq!(world.stores[0].count(Op::Get), 3);
    let decision = client.explain_read("k").await.unwrap();
    assert_eq!(decision.selected.as_deref(), Some("b"));
}

#[tokio::test]
async fn a_hedged_read() {
    let mut world = several(2, 2, 2, memory_db());
    world.config = world.config.hedge_after(Duration::from_millis(5));
    let client = world.open().await;
    put(&client, "k", "body").await;
    world.stores[0].fail(Op::Get, Fault::Hold(Arc::default()));
    assert_eq!(read(&client, "k").await.as_deref(), Some("body"));
    assert_eq!((world.stores[0].count(Op::Get), world.stores[1].count(Op::Get)), (1, 1));
    // A quick answer costs no second request, and a failure is no reason to wait.
    world.config = world.config.hedge_after(Duration::from_secs(3600));
    client.reload(world.config.clone()).await.unwrap();
    assert_eq!(read(&client, "k").await.as_deref(), Some("body"));
    assert_eq!(world.stores[1].count(Op::Get), 1);
    world.stores[0].fail(Op::Get, Fault::Refuse);
    assert_eq!(read(&client, "k").await.as_deref(), Some("body"));
    check_usage(&client).await;
}

#[tokio::test]
async fn backfill_and_trim() {
    on_every_database("backfill", |database| async move {
        let mut world = World::new(3, database);
        let client = world.open().await;
        client.versions().enable().await.unwrap();
        for key in ["a", "b", "c"] {
            put(&client, key, "old").await;
        }
        put(&client, "a", "new").await;
        world.config = world.config.copies(2, 2);
        client.reload(world.config.clone()).await.unwrap();
        let job = client.replicas().backfill("", None).await.unwrap();
        crash(&client, "copy-sent", client.jobs().run(&job.id, 100)).await;
        check_usage(&client).await;
        world.clock.advance(LEASE);
        let done = finish(&client, &job).await;
        assert_eq!((done.state.as_str(), done.failed), ("done", 0), "{done:?}");
        for key in ["a", "b", "c"] {
            assert_eq!(states(&client, key).await.len(), 2, "{key}");
        }
        check(&world, &client).await;
        let left = client.replicas().trim("b", Some(1), false).await.unwrap();
        assert_eq!(left.len(), 1);
        assert_eq!(read(&client, "b").await.as_deref(), Some("old"));
        check(&world, &client).await;
        client.close().await;
    })
    .await;
}

#[tokio::test]
async fn trim_keeps_what_is_protected() {
    let world = several(2, 2, 2, memory_db());
    let client = world.open().await;
    let kept = put(&client, "k", "body").await.generation;
    client.versions().set_legal_hold("k", &kept, true).await.unwrap();
    assert_eq!(code(client.replicas().trim("k", Some(1), false).await), Code::Retention);
    assert_eq!(sizes(&world), [1, 1]);
    client.versions().set_legal_hold("k", &kept, false).await.unwrap();
    client.replicas().trim("k", Some(1), false).await.unwrap();
    check(&world, &client).await;
    assert_eq!(sizes(&world).iter().sum::<usize>(), 1);
}

#[tokio::test]
async fn a_crash_while_a_copy_is_made() {
    for point in ["copy-reserved", "copy-sent", "after-evidence"] {
        let mut world = World::new(2, memory_db());
        let client = world.open().await;
        put(&client, "k", "body").await;
        world.config = world.config.copies(2, 2);
        client.reload(world.config.clone()).await.unwrap();
        if point == "after-evidence" {
            continue;
        }
        crash(&client, point, client.replicas().replicate("k", None)).await;
        check(&world, &client).await;
        client.replicas().replicate("k", None).await.unwrap();
        assert_eq!(states(&client, "k").await.len(), 2, "{point}");
        check(&world, &client).await;
        assert_eq!(sizes(&world), [1, 1], "{point}");
    }
}

#[tokio::test]
async fn an_object_that_is_replaced_while_it_is_copied() {
    let mut world = World::new(2, memory_db());
    let client = world.open().await;
    put(&client, "k", "old").await;
    world.config = world.config.copies(2, 1).allow_deferred(true);
    client.reload(world.config.clone()).await.unwrap();
    let hold = Arc::new(Hold::default());
    world.stores[1].fail(Op::Put, Fault::Hold(hold.clone()));
    let copier = client.clone();
    let copying = tokio::spawn(async move { copier.replicas().replicate("k", None).await });
    hold.reached.notified().await;
    client.delete("k", None).await.unwrap();
    hold.go_on.notify_one();
    let _ = copying.await.unwrap();
    check(&world, &client).await;
    assert_eq!(sizes(&world), [0, 0]);
}

#[tokio::test]
async fn the_bytes_of_a_bad_source_are_not_passed_on() {
    let mut world = World::new(2, memory_db());
    let client = world.open().await;
    put(&client, "k", "body").await;
    world.config = world.config.copies(2, 2);
    client.reload(world.config.clone()).await.unwrap();
    let key = world.stores[0].keys().remove(0);
    world.stores[0].objects.lock().unwrap().get_mut(&key).unwrap().bytes = "wron".into();
    assert_eq!(code(client.replicas().replicate("k", None).await), Code::Integrity);
    check(&world, &client).await;
    assert_eq!(sizes(&world), [1, 0]);
}

#[tokio::test]
async fn scrub_sets_a_bad_copy_aside_and_replaces_it() {
    on_every_database("scrub", |database| async move {
        let world = several(3, 2, 2, database);
        let client = world.open().await;
        put(&client, "k", "body").await;
        put(&client, "l", "body").await;
        world.stores[0].objects.lock().unwrap().values_mut().next().unwrap().bytes = "wron".into();
        let first = client.scrub().run(ScrubOptions { max_items: 1, ..Default::default() }).await.unwrap();
        let next = ScrubOptions { cursor: first.cursor.clone(), ..Default::default() };
        let second = client.scrub().run(next).await.unwrap();
        assert!(first.cursor.is_some() && second.cursor.is_none());
        // The bad one is read too: with another ETag it could still be the right content.
        assert_eq!(
            (first.ok + second.ok, first.quarantined + second.quarantined, first.bytes + second.bytes),
            (3, 1, 16)
        );
        check_usage(&client).await;
        client.run_maintenance(MaintenanceOptions::default()).await.unwrap();
        for key in ["k", "l"] {
            let checks = client.scrub().verify(key).await.unwrap();
            assert_eq!(checks.iter().filter(|check| check.outcome == "ok").count(), 2, "{key}: {checks:?}");
            assert_eq!(read(&client, key).await.as_deref(), Some("body"));
        }
        let copies = client.replicas().list("k").await.unwrap();
        assert!(copies.iter().any(|copy| copy.verified_at.is_some()));
        // Evidence is looked at by a person, who gives it up here.
        for key in ["k", "l"] {
            client.replicas().trim(key, Some(2), true).await.unwrap();
        }
        let job = client.scrub().start("").await.unwrap();
        let done = finish(&client, &job).await;
        assert_eq!((done.done, done.failed, done.state.as_str()), (4, 0, "done"));
        assert_eq!(client.scrub().sample(2).await.unwrap().ok, 4);
        check(&world, &client).await;
        client.close().await;
    })
    .await;
}

#[tokio::test]
async fn scrub_finds_a_copy_that_is_good_after_all() {
    let world = several(2, 2, 2, memory_db());
    let client = world.open().await;
    put(&client, "k", "body").await;
    let objects = world.stores[0].objects.lock().unwrap().clone();
    let set = |content: &'static str| {
        for object in world.stores[0].objects.lock().unwrap().values_mut() {
            object.bytes = content.into();
        }
    };
    set("wron");
    assert!(client.scrub().verify("k").await.unwrap().iter().any(|check| check.outcome == "quarantined"));
    assert_eq!(states(&client, "k").await[1].1, "quarantined");
    let still = client.scrub().verify("k").await.unwrap();
    assert!(still.iter().any(|check| check.outcome == "quarantined" && check.code == Some("INTEGRITY")));
    set("body");
    assert!(client.scrub().verify("k").await.unwrap().iter().all(|check| check.outcome == "ok"));
    assert!(states(&client, "k").await.iter().all(|(_, state)| state == "healthy"));
    lose(&world, 0);
    assert_eq!(client.scrub().verify("k").await.unwrap().iter().filter(|check| check.outcome == "missing").count(), 1);
    *world.stores[0].objects.lock().unwrap() = objects;
    let report = client.scrub().run(ScrubOptions::default()).await.unwrap();
    assert_eq!((report.ok, report.missing), (2, 0));
    assert_eq!(client.locate("k").await.unwrap().state, "live");
    check(&world, &client).await;
}

#[tokio::test]
async fn scrub_of_an_only_copy_and_of_an_unknown_hash() {
    let world = World::new(1, memory_db());
    let client = world.open().await;
    put(&client, "k", "body").await;
    let db = &client.engine().db;
    execute(db, "UPDATE bucketweave_routes SET sha256 = NULL").await;
    client.scrub().verify("k").await.unwrap();
    let info = client.head("k").await.unwrap();
    // Nothing but the hash is new.
    assert_eq!((info.revision, info.sha256.as_deref()), (1, Some(crate::domain::json::sha256_hex("body").as_str())));
    assert!(client.inspect().await.unwrap().features.is_empty());
    let key = world.stores[0].keys().remove(0);
    world.stores[0].objects.lock().unwrap().get_mut(&key).unwrap().bytes = "wron".into();
    let checks = client.scrub().verify("k").await.unwrap();
    assert_eq!((checks[0].outcome, checks[0].code), ("quarantined", Some("INTEGRITY")));
    assert_eq!(code(client.get("k", GetOptions::default()).await), Code::Integrity);
    client.delete("k", None).await.unwrap();
    check(&world, &client).await;
}

#[tokio::test]
async fn a_copy_that_does_not_answer_is_left_alone() {
    let world = several(2, 2, 2, memory_db());
    let client = world.open().await;
    put(&client, "k", "body").await;
    for _ in 0..9 {
        world.stores[1].fail(Op::Get, Fault::Refuse);
    }
    let checks = client.scrub().verify("k").await.unwrap();
    let outcomes: Vec<_> = checks.iter().map(|check| check.outcome).collect();
    assert!(outcomes.contains(&"ok") && outcomes.contains(&"unreachable"), "{outcomes:?}");
    assert_eq!(states(&client, "k").await, healthy(&["a", "b"]));
}
