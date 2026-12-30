//! The outbox, the audit chain and the metrics.

use super::support::*;
use crate::domain::limits::Op;
use crate::ports::AccessRequest;
use crate::*;
use std::collections::BTreeMap;
use std::time::Duration;

const MINUTE: Duration = Duration::from_secs(60);

async fn recorded(world: &World) -> Client {
    let client = world.open().await;
    client.outbox().enable().await.unwrap();
    client.audit().enable().await.unwrap();
    client
}

fn actor(client: &Client, name: &str) -> Client {
    client.for_principal("TOKENCANARY", BTreeMap::from([("actor".to_owned(), name.to_owned())]))
}

async fn put(client: &Client, key: &str) -> Receipt {
    client.put(key, "x", PutOptions::default()).await.unwrap()
}

#[tokio::test]
async fn every_change_has_its_event_and_its_audit_row() {
    on_every_database("journal", |database| async move {
        let world = World::new(1, database);
        let client = recorded(&world).await;
        let user = actor(&client, "user:7");
        let first = put(&user, "ä").await;
        let second = put(&user, "ä").await;
        user.delete("ä", None).await.unwrap();
        assert!(!client.delete("ä", None).await.unwrap().deleted);
        let stale = PutOptions { if_revision: Some(99), ..Default::default() };
        assert_eq!(client.put("ä", "x", stale).await.unwrap_err().code(), Code::Conflict);
        world.stores[0].fail(Op::Put, Fault::Answer(400, None, None));
        assert!(client.put("refused", "x", PutOptions::default()).await.is_err());

        let rows = client.audit().list(AuditFilter::default()).await.unwrap();
        let facts: Vec<_> = rows
            .iter()
            .map(|row| (row.seq, row.action.as_str(), row.revision, row.outcome.as_str(), row.actor.as_deref()))
            .collect();
        let actor = Some("user:7");
        let written = |seq| (seq, "write", Some(seq), "ok", actor);
        assert_eq!(facts, [written(1), written(2), (3, "delete", Some(3), "ok", actor)]);
        assert_eq!(rows[0].generation.as_ref(), Some(&first.generation));
        assert_eq!(rows[1].generation.as_ref(), Some(&second.generation));
        let page = AuditFilter { after: 1, limit: Some(1), ..Default::default() };
        assert_eq!(client.audit().list(page).await.unwrap(), rows[1..2]);
        let report = client.audit().verify_chain().await.unwrap();
        assert_eq!((report.valid, report.rows, report.first_bad_seq), (true, 3, None));
        assert_eq!(report.head, Some(format!("3:{}", rows[2].hash)));

        let mut seen = Vec::new();
        loop {
            let events = client.outbox().claim(100, MINUTE).await.unwrap();
            if events.is_empty() {
                break;
            }
            for event in events {
                assert_eq!(serde_json::from_str::<serde_json::Value>(&event.body).unwrap(), event.payload);
                assert_eq!(event.payload["id"], event.id);
                assert_eq!(event.payload["bytes"], "1");
                assert!(event.payload.get("key").is_none());
                client.outbox().ack(&event.id, event.fence).await.unwrap();
                seen.push((event.kind, event.key, event.sequence));
            }
        }
        let event = |kind: &str, sequence| (kind.to_owned(), "ä".to_owned(), sequence);
        assert_eq!(seen, [event("object.created", 1), event("object.replaced", 2), event("object.deleted", 3)]);

        // Another client on the same catalog records too, without being told.
        let other = world.open().await;
        put(&other, "from another").await;
        assert_eq!(client.outbox().claim(100, MINUTE).await.unwrap().len(), 1);
        assert_eq!(client.audit().verify_chain().await.unwrap().rows, 4);

        let db = &client.engine().db;
        execute(db, "UPDATE bucketweave_audit SET actor = 'user:9' WHERE seq = 3").await;
        let report = client.audit().verify_chain().await.unwrap();
        assert_eq!((report.valid, report.first_bad_seq), (false, Some(3)));
        execute(db, "UPDATE bucketweave_audit SET actor = 'user:7' WHERE seq = 3").await;
        assert!(client.audit().verify_chain().await.unwrap().valid);
        execute(db, "DELETE FROM bucketweave_audit WHERE seq = 4").await;
        assert_eq!(client.audit().verify_chain().await.unwrap().first_bad_seq, Some(4));
    })
    .await;
}

/// Rows that no publication makes, with the exact text of their details.
#[tokio::test]
async fn what_else_is_in_the_audit() {
    on_every_database("auditrows", |database| async move {
        let world = World::new(2, database);
        let client = recorded(&world).await;
        let old = put(&client, "k").await.generation;
        let versions = client.versions();
        versions.enable().await.unwrap();
        // Nothing changes.
        versions.enable().await.unwrap();
        put(&client, "k").await;
        let until = |until| Retention { mode: RetentionMode::Governance, until, provider_enforced: false };
        versions.set_retention("k", &old, until(T0 + 9)).await.unwrap();
        versions.set_retention("k", &old, until(T0 + 5)).await.unwrap();
        versions.set_legal_hold("k", &old, true).await.unwrap();
        versions.set_legal_hold("k", &old, false).await.unwrap();
        world.clock.advance(10);
        assert!(client.delete("k", None).await.unwrap().operation_id.is_none());
        versions.delete("k", &old).await.unwrap();
        versions.suspend().await.unwrap();
        world.stores[0].place("old/a", "hello");
        client.imports().adopt("a", [("old/a", "l")], Ownership::External).await.unwrap();
        client.reload(World::set_mode(world.config.clone(), 0, ProviderMode::Cordoned)).await.unwrap();
        client.drain().step("a", DrainOptions::default()).await.unwrap();

        let rows = client.audit().list(AuditFilter { after: 1, ..Default::default() }).await.unwrap();
        let rows: Vec<_> =
            rows.iter().map(|row| (row.action.as_str(), row.revision, row.details.to_string())).collect();
        let row = |action, revision, details: &str| (action, revision, details.to_owned());
        let retained = |until: i64| format!(r#"{{"mode":"governance","until":"{until}"}}"#);
        let wanted = [
            row("admin", None, r#"{"change":"enable-versions"}"#),
            row("write", Some(2), "{}"),
            // Of the route, although it is the older generation that is protected.
            row("write", Some(2), &retained(T0 + 9)),
            row("bypass-retention", Some(2), &retained(T0 + 5)),
            row("write", Some(2), r#"{"legalHold":true}"#),
            row("bypass-retention", Some(2), r#"{"legalHold":false}"#),
            row("delete", Some(3), "{}"),
            row("permanent-delete", Some(3), "{}"),
            row("admin", None, r#"{"change":"suspend-versions"}"#),
            row("write", Some(1), r#"{"origin":"import","ownership":"external"}"#),
        ];
        assert_eq!(rows[..wanted.len()], wanted);
        // The versions and the object that the drain moved, in the name of the caller.
        let rest = &rows[wanted.len()..];
        assert!(
            !rest.is_empty() && rest.iter().all(|(action, _, details)| (*action, &**details) == ("maintain", "{}"))
        );

        let sql = "SELECT payload FROM bucketweave_outbox WHERE event_type = 'object.deleted'";
        let gone: serde_json::Value = serde_json::from_str(&texts(&client.engine().db, sql).await[0]).unwrap();
        assert_eq!((&gone["bytes"], gone.get("operationId"), gone.get("origin")), (&"1".into(), None, None));
        assert!(client.audit().verify_chain().await.unwrap().valid);
    })
    .await;
}

#[tokio::test]
async fn events_of_one_key_are_delivered_in_order() {
    on_every_database("outbox", |database| async move {
        let world = World::new(1, database);
        let client = recorded(&world).await;
        let outbox = client.outbox();
        for key in ["a", "a", "b"] {
            put(&client, key).await;
            world.clock.advance(1);
        }
        let claimed = outbox.claim(100, MINUTE).await.unwrap();
        let [first, other] = claimed.as_slice() else { panic!("{claimed:?}") };
        assert_eq!((first.key.as_str(), first.sequence), ("a", 1));
        assert_eq!((other.key.as_str(), other.sequence), ("b", 1));
        assert!(outbox.claim(100, MINUTE).await.unwrap().is_empty());
        outbox.ack(&other.id, other.fence).await.unwrap();
        outbox.reschedule(&first.id, first.fence, Duration::from_secs(5), "HTTP_500").await.unwrap();
        // The later event of `a` waits for the earlier one.
        assert!(outbox.claim(100, MINUTE).await.unwrap().is_empty());
        world.clock.advance(5000);
        let again = outbox.claim(100, MINUTE).await.unwrap().remove(0);
        assert_eq!((&again.id, again.attempt, again.last_error.as_deref()), (&first.id, 2, Some("HTTP_500")));
        // Nobody confirms it within the lease.
        world.clock.advance(60_000);
        let taken = outbox.claim(100, MINUTE).await.unwrap().remove(0);
        assert_eq!((&taken.id, taken.fence, taken.attempt), (&first.id, again.fence + 1, 3));
        assert_eq!(outbox.ack(&again.id, again.fence).await.unwrap_err().code(), Code::Conflict);
        outbox.ack(&taken.id, taken.fence).await.unwrap();
        // The answer to that was lost.
        outbox.ack(&taken.id, taken.fence).await.unwrap();
        let last = outbox.claim(100, MINUTE).await.unwrap().remove(0);
        assert_eq!((last.key.as_str(), last.sequence), ("a", 2));
        assert_eq!(outbox.ack(&"0".repeat(32), 0).await.unwrap_err().code(), Code::NotFound);
        let message = outbox.reschedule(&last.id, 0, MINUTE, "a message").await;
        assert_eq!(message.unwrap_err().code(), Code::InvalidArgument);
        outbox.ack(&last.id, last.fence).await.unwrap();

        // Twenty failures make a dead letter, which can still be delivered, and later be replayed.
        let since = world.clock.0.load(std::sync::atomic::Ordering::SeqCst);
        put(&client, "k").await;
        for attempt in 1..=20 {
            assert!(outbox.dead_letters(100).await.unwrap().is_empty());
            let event = outbox.claim(1, MINUTE).await.unwrap().remove(0);
            assert_eq!(event.attempt, attempt);
            outbox.reschedule(&event.id, event.fence, Duration::ZERO, "down").await.unwrap();
        }
        let dead = outbox.dead_letters(100).await.unwrap().remove(0);
        let event = outbox.claim(1, MINUTE).await.unwrap().remove(0);
        assert_eq!(event.id, dead.id);
        outbox.ack(&event.id, event.fence).await.unwrap();
        assert_eq!(outbox.replay(since + 1, &[]).await.unwrap(), 0);
        assert_eq!(outbox.replay(since, &["object.deleted"]).await.unwrap(), 0);
        assert_eq!(outbox.replay(since, &["object.created"]).await.unwrap(), 1);
        let event = outbox.claim(1, MINUTE).await.unwrap().remove(0);
        assert_eq!((&event.id, event.attempt), (&dead.id, 1));
        outbox.ack(&event.id, event.fence).await.unwrap();
        world.clock.advance(7 * DAY);
        client.run_maintenance(MaintenanceOptions::default()).await.unwrap();
        assert_eq!(ints(&client.engine().db, "SELECT COUNT(*) FROM bucketweave_outbox").await, [0]);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_writers_and_consumers() {
    on_every_database("consumers", |database| async move {
        let world = World::new(1, database);
        let clients = [recorded(&world).await, world.open().await];
        let puts = (0..24).map(|number| {
            let client = clients[number % 2].clone();
            tokio::spawn(async move { put(&client, &format!("k{number}")).await })
        });
        for put in puts.collect::<Vec<_>>() {
            put.await.unwrap();
        }
        let report = clients[1].audit().verify_chain().await.unwrap();
        assert_eq!((report.valid, report.rows), (true, 24));
        let claims = (0..8).map(|number| {
            let client = clients[number % 2].clone();
            tokio::spawn(async move { client.outbox().claim(5, MINUTE).await.unwrap() })
        });
        let mut ids = Vec::new();
        for claim in claims.collect::<Vec<_>>() {
            ids.extend(claim.await.unwrap().into_iter().map(|event| event.id));
        }
        ids.extend(clients[0].outbox().claim(100, MINUTE).await.unwrap().into_iter().map(|event| event.id));
        assert_eq!(ids.len(), 24);
        ids.sort();
        ids.dedup();
        assert_eq!(ids.len(), 24);
    })
    .await;
}

#[tokio::test]
async fn a_denied_call_is_recorded_without_the_principal() {
    let mut world = World::new(1, memory_db());
    world.config = world.config.authorizer(|request: &AccessRequest| request.action != "delete");
    let client = actor(&world.open().await, "user:8");
    client.audit().enable().await.unwrap();
    put(&client, "k").await;
    assert_eq!(client.delete("k", None).await.unwrap_err().code(), Code::AccessDenied);
    let rows = client.audit().list(AuditFilter::default()).await.unwrap();
    let denied = &rows[1];
    assert_eq!(rows.len(), 2);
    assert_eq!((denied.action.as_str(), denied.outcome.as_str()), ("delete", "denied"));
    assert_eq!((denied.code.as_deref(), denied.actor.as_deref()), (Some("ACCESS_DENIED"), Some("user:8")));
    assert!(client.audit().verify_chain().await.unwrap().valid);
    let db = &client.engine().db;
    let all = "SELECT COALESCE(actor, '') || details || COALESCE(logical_key, '') FROM bucketweave_audit";
    assert!(texts(db, all).await.iter().all(|row| !row.contains("TOKENCANARY")));
}

#[tokio::test]
async fn without_them_nothing_is_there() {
    let world = World::new(1, memory_db());
    let client = world.open().await;
    put(&client, "k").await;
    assert!(client.outbox().claim(10, MINUTE).await.unwrap().is_empty());
    assert!(client.outbox().dead_letters(10).await.unwrap().is_empty());
    assert_eq!(client.outbox().replay(0, &[]).await.unwrap(), 0);
    assert!(client.audit().list(AuditFilter::default()).await.unwrap().is_empty());
    assert!(client.audit().verify_chain().await.unwrap().valid);
    let tables = "SELECT name FROM sqlite_master WHERE name IN ('bucketweave_outbox', 'bucketweave_audit')";
    assert!(texts(&client.engine().db, tables).await.is_empty());
}

#[tokio::test]
async fn metrics_count_in_fixed_buckets() {
    let world = World::new(1, memory_db());
    let client = world.open().await;
    put(&client, "before").await;
    let metrics = client.metrics();
    metrics.start();
    assert!(metrics.snapshot(5 * MINUTE).unwrap().is_empty());
    for number in 0..9 {
        put(&client, &format!("k{number}")).await;
    }
    world.stores[0].fail(Op::Get, Fault::Answer(500, None, None));
    assert_eq!(read(&client, "k0").await.as_deref(), Some("x"));
    let found = metrics.snapshot(5 * MINUTE).unwrap();
    let of = |name: &str| found.iter().find(|row| row.operation == name).unwrap();
    assert_eq!((of("put").count, of("put").failed, of("put").p50_ms), (9, 0, Some(5)));
    assert_eq!((of("get").count, of("get").failed, of("get").outcomes["transient"]), (2, 1, 1));
    assert_eq!(serde_json::to_value(of("put")).unwrap()["p50Ms"], 5);
    world.clock.advance(6 * 60_000);
    assert!(metrics.snapshot(5 * MINUTE).unwrap().is_empty());
    assert_eq!(metrics.snapshot(60 * MINUTE).unwrap().len(), 2);
    world.clock.advance(60 * 60_000);
    assert!(metrics.snapshot(60 * MINUTE).unwrap().is_empty());
    metrics.stop();
    read(&client, "k0").await;
    assert!(metrics.snapshot(5 * MINUTE).unwrap().is_empty());
}

#[cfg(feature = "s3")]
#[tokio::test]
async fn a_bucket_through_the_client() {
    use crate::domain::names::random_id;
    use crate::ports::CorsRule;
    let Some(mut provider) = super::stores::s3("b", "B") else { return };
    provider.bucket = Some(format!("bw-rust-{}", random_id()));
    let provider = provider.capability("versionedBucket", true);
    let store = super::stores::open(vec![provider], |config| {
        config.authorizer(|request: &AccessRequest| request.principal == "ops" || request.action == "audit")
    });
    let store = store.await;
    let named = |name: &str| store.client.for_principal(name, BTreeMap::from([("actor".into(), name.into())]));
    let (client, guest) = (named("ops"), named("guest"));
    client.audit().enable().await.unwrap();
    let admin = client.admin();
    let rule = CorsRule {
        origins: vec!["https://app.example".into()],
        methods: vec!["PUT".into()],
        headers: vec!["content-type".into()],
        max_age_seconds: 60,
    };
    assert!(!admin.inspect_bucket("b").await.unwrap().exists);
    admin.create_bucket("b").await.unwrap();
    admin.set_cors("b", std::slice::from_ref(&rule)).await.unwrap();
    admin.expire_staging("b", 8).await.unwrap();
    admin.set_versioning("b", true).await.unwrap();
    let state = admin.inspect_bucket("b").await.unwrap();
    assert_eq!((state.versioning, state.cors, state.staging_expiry_days), (Some(true), Some(vec![rule]), Some(8)));
    assert_eq!(guest.admin().set_cors("b", &[]).await.unwrap_err().code(), Code::AccessDenied);
    admin.delete_empty_bucket("b").await.unwrap();
    assert!(admin.set_versioning("b", true).await.is_err());
    let no_origin = CorsRule { methods: vec!["PUT".into()], ..CorsRule::default() };
    assert_eq!(admin.set_cors("b", &[no_origin]).await.unwrap_err().code(), Code::InvalidArgument);
    // A ticket can last seven days.
    assert_eq!(admin.expire_staging("b", 7).await.unwrap_err().code(), Code::InvalidArgument);
    let rows = client.audit().list(AuditFilter::default()).await.unwrap();
    let rows: Vec<_> = rows.iter().map(|row| (row.details["change"].as_str(), row.outcome.as_str())).collect();
    let ok = |change| (Some(change), "ok");
    let wanted = [
        ok("create-bucket"),
        ok("set-cors"),
        ok("expire-staging"),
        ok("set-versioning"),
        (None, "denied"),
        ok("delete-bucket"),
        (Some("set-versioning"), "failed"),
    ];
    assert_eq!(rows, wanted);
}

#[tokio::test]
async fn a_driver_without_administration() {
    let client = World::new(1, memory_db()).open().await;
    assert_eq!(client.admin().inspect_bucket("a").await.unwrap_err().code(), Code::Unsupported);
    assert_eq!(client.admin().inspect_bucket("nobody").await.unwrap_err().code(), Code::InvalidArgument);
}
