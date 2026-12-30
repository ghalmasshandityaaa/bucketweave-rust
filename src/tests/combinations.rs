//! Extensions together.

use super::support::*;
use crate::domain::limits::Op;
use crate::*;
use std::time::Duration;

fn cordoned(world: &World, index: usize) -> Config {
    World::set_mode(world.config.clone(), index, ProviderMode::Cordoned)
}

fn at_once() -> DrainOptions {
    DrainOptions { link_grace: Duration::ZERO, ..DrainOptions::default() }
}

#[tokio::test]
async fn protected_versions_outlive_lifecycle_and_drain() {
    on_every_database("protected", |database| async move {
        let mut world = World::new(3, database);
        world.config = world.config.copies(2, 2);
        let client = world.open().await;
        client.versions().enable().await.unwrap();
        let held = put(&client, "k", "held").await.generation;
        put(&client, "k", "old").await;
        put(&client, "k", "new").await;
        client.versions().set_legal_hold("k", &held, true).await.unwrap();
        world.clock.advance(DAY);
        let rule = LifecycleRule {
            id: "old".into(),
            prefix: Some(String::new()),
            noncurrent: Some(Noncurrent { keep_last: Some(0), older_than: None }),
            ..LifecycleRule::default()
        };
        let plan = client.lifecycle().plan(&[rule], LifecyclePlanOptions::default()).await.unwrap();
        let mut results = client.lifecycle().apply(&plan, LifecycleBounds::default()).await.unwrap();
        results.retain(|result| result.action.generation != held || result.outcome != "retained");
        assert_eq!(results.iter().map(|result| result.outcome).collect::<Vec<_>>(), ["deleted"]);
        check_usage(&client).await;

        // Moving the bytes to another provider is allowed, losing them is not.
        client.reload(cordoned(&world, 0)).await.unwrap();
        crash(&client, "copy-sent", client.drain().step("a", at_once())).await;
        check_usage(&client).await;
        world.clock.advance(LEASE);
        for _ in 0..3 {
            if client.drain().step("a", at_once()).await.unwrap().state == "done" {
                break;
            }
            world.clock.advance(3_600_000);
            // It finds out what the copy that stopped left at c.
            client.run_maintenance(MaintenanceOptions::default()).await.unwrap();
        }
        // Maintenance went on with the job, and leaves links a week.
        world.clock.advance(8 * DAY);
        world.settle(&client).await;
        assert!(world.stores[0].keys().is_empty());
        let old = client.versions().get("k", &held, None).await.unwrap();
        assert_eq!(old.body.bytes().await.unwrap(), "held");
        assert_eq!(read(&client, "k").await.as_deref(), Some("new"));
        let report = client.scrub().run(ScrubOptions::default()).await.unwrap();
        assert_eq!((report.ok, report.examined), (4, 4));
        world.check_no_orphans_but_open(&client).await;
        check_usage(&client).await;
        client.close().await;
    })
    .await;
}

#[tokio::test]
async fn a_change_its_event_and_its_audit_entry_are_one() {
    on_every_database("together", |database| async move {
        let mut world = World::new(2, database);
        world.config = world.config.copies(2, 2);
        let client = world.open().await;
        client.outbox().enable().await.unwrap();
        client.audit().enable().await.unwrap();
        client.versions().enable().await.unwrap();
        let first = put(&client, "k", "one").await.generation;
        put(&client, "k", "two").await;
        client.copy("k", "copy", CopyOptions::default()).await.unwrap();
        client.move_object("copy", "moved", CopyOptions::default()).await.unwrap();
        client.versions().restore("k", &first, None).await.unwrap();
        client.delete("k", None).await.unwrap();
        client.versions().delete("k", &first).await.unwrap();
        // Two that stop: one before the transaction, one after it.
        crash(&client, "after-upload", client.put("lost", "x", PutOptions::default())).await;
        crash(&client, "after-publication", client.put("kept", "x", PutOptions::default())).await;
        let report = client.audit().verify_chain().await.unwrap();
        assert!(report.valid, "{report:?}");
        let db = &client.engine().db;
        let count = |sql: &'static str| async move { ints(db, sql).await[0] };
        let published = "SELECT COUNT(*) FROM bucketweave_outbox WHERE event_type IN ('object.created', 'object.replaced', 'object.restored')";
        // Six writes and the one that was only cut off afterwards.
        let transfers = "SELECT COUNT(*) FROM bucketweave_transfers WHERE state = 'committed'";
        assert_eq!(count(published).await, count(transfers).await);
        let deleted = "SELECT COUNT(*) FROM bucketweave_outbox WHERE event_type = 'object.deleted'";
        let entries = "SELECT COUNT(*) FROM bucketweave_audit WHERE action IN ('delete', 'permanent-delete')";
        assert!(count(deleted).await >= 2 && count(entries).await == 3);
        for key in ["k", "copy", "moved", "kept"] {
            let filter = AuditFilter { key: Some(key.into()), ..AuditFilter::default() };
            assert!(!client.audit().list(filter).await.unwrap().is_empty(), "{key}");
        }
        let filter = AuditFilter { key: Some("lost".into()), ..AuditFilter::default() };
        assert!(client.audit().list(filter).await.unwrap().is_empty());
        world.settle(&client).await;
        assert!(client.audit().verify_chain().await.unwrap().valid);
        check_usage(&client).await;
        client.close().await;
    })
    .await;
}

#[tokio::test]
async fn an_adopted_object_with_and_without_versions() {
    for versions in [false, true] {
        let world = World::new(1, memory_db());
        let theirs = || Stored1 { bytes: "theirs".into(), content_type: "text/plain".into() };
        world.stores[0].objects.lock().unwrap().insert("old/a".into(), theirs());
        let client = world.open().await;
        if versions {
            client.versions().enable().await.unwrap();
        }
        client.imports().adopt("a", [("old/a", "old/a")], Ownership::External).await.unwrap();
        check_usage(&client).await;
        let adopted = client.head("old/a").await.unwrap().generation;
        put(&client, "old/a", "ours").await;
        // Bytes that are not ours are counted as long as we know them, and never deleted.
        check_usage(&client).await;
        if versions {
            let object = client.versions().get("old/a", &adopted, None).await.unwrap();
            assert_eq!(object.body.bytes().await.unwrap(), "theirs");
            client.versions().delete("old/a", &adopted).await.unwrap();
        }
        let there = || world.stores[0].keys().contains(&"old/a".to_owned());
        assert!(there(), "after the overwrite {versions}");
        client.delete("old/a", None).await.unwrap();
        assert!(there(), "after the delete {versions}");
        // Maintenance went on with the job, and leaves links a week.
        world.clock.advance(8 * DAY);
        world.settle(&client).await;
        assert!(world.stores[0].keys().contains(&"old/a".to_owned()));
        check_usage(&client).await;
    }
}

#[tokio::test]
async fn a_target_keeps_its_billing_group_while_it_is_used() {
    on_every_database("group", |database| async move {
        let mut world = World::new(1, database);
        let client = world.open().await;
        put(&client, "k", "body").await;
        client.close().await;
        let old = world.config.clone();
        world.config =
            old.clone().edit_providers(|providers| providers[0] = providers[0].clone().billing_group("shared"));
        for adopt in [false, true] {
            let error = Client::open(world.config.clone().adopt_policy(adopt)).await.unwrap_err();
            assert_eq!(error.code(), Code::ConfigConflict);
        }
        // Nothing refers to it any more.
        let client = Client::open(old).await.unwrap();
        client.delete("k", None).await.unwrap();
        world.settle(&client).await;
        client.close().await;
        let client = world.open().await;
        put(&client, "k", "body").await;
        check_usage(&client).await;
        let scopes = "SELECT DISTINCT scope FROM bucketweave_usage WHERE metric = 'bytes' AND committed > 0";
        assert_eq!(texts(&client.engine().db, scopes).await.len(), 1);
        assert_eq!(world.stores[0].count(Op::Put), 2);
        client.close().await;
    })
    .await;
}
