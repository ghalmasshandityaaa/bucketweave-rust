//! Leaving a provider.

use super::support::*;
use crate::domain::limits::Op;
use crate::*;
use std::sync::Arc;
use std::time::Duration;

fn at_once() -> DrainOptions {
    DrainOptions { link_grace: Duration::ZERO, ..Default::default() }
}

fn cordoned(world: &World, index: usize) -> Config {
    World::set_mode(world.config.clone(), index, ProviderMode::Cordoned)
}

async fn drain(world: &World, client: &Client, provider: &str, options: DrainOptions) -> JobInfo {
    for _ in 0..50 {
        let job = client.drain().step(provider, options.clone()).await.unwrap();
        if job.state == "done" {
            return job;
        }
        world.clock.advance(3_600_000);
    }
    panic!("not empty: {:?}", client.drain().verify(provider).await)
}

async fn maintain(client: &Client) {
    client.run_maintenance(MaintenanceOptions::default()).await.unwrap();
}

#[tokio::test]
async fn a_provider_is_emptied_and_let_go() {
    on_every_database("drain", |database| async move {
        let world = World::new(3, database);
        let client = world.open().await;
        client.audit().enable().await.unwrap();
        for number in 0..5 {
            put(&client, &format!("k{number}"), &number.to_string()).await;
        }
        // It still takes writes.
        assert_eq!(client.drain().step("a", at_once()).await.unwrap_err().code(), Code::Conflict);
        client.reload(cordoned(&world, 0)).await.unwrap();
        let plan = client.drain().plan("a", None).await.unwrap();
        assert_eq!((plan.state.routes, plan.state.bytes, plan.estimated_cost), (5, 5, None));
        let options = DrainOptions { destinations: Some(vec!["b".into()]), ..Default::default() };
        let job = drain(&world, &client, "a", options).await;
        assert_eq!((job.done, job.failed, job.bytes), (5, 0, 5));
        for number in 0..5 {
            let key = format!("k{number}");
            assert_eq!(client.locate(&key).await.unwrap().provider_id, "b");
            assert_eq!(read(&client, &key).await, Some(number.to_string()));
        }
        // Signed links lead to the old place for a while.
        maintain(&client).await;
        assert_eq!(world.stores[0].keys().len(), 5);
        let state = client.drain().verify("a").await.unwrap();
        assert_eq!((state.objects(), state.cleanups, state.is_empty()), (0, 5, false));
        assert_eq!(client.drain().detach("a").await.unwrap_err().code(), Code::Conflict);
        check_usage(&client).await;
        world.clock.advance(7 * DAY);
        maintain(&client).await;
        assert!(world.stores[0].keys().is_empty());
        client.drain().detach("a").await.unwrap();
        assert!(client.audit().verify_chain().await.unwrap().valid);
        let without = world.config.clone().edit_providers(|providers| drop(providers.remove(0)));
        client.reload(without.clone()).await.unwrap();
        // The id is free for another target.
        let again = without.edit_providers(|providers| {
            let mut again = provider("a").bucket("another");
            again.endpoint.clone_from(&providers[0].endpoint);
            providers.push(again);
        });
        Client::open(again).await.unwrap().close().await;
        check_usage(&client).await;
    })
    .await;
}

#[tokio::test]
async fn a_read_only_provider_is_emptied_but_not_deleted_from() {
    let world = World::new(2, memory_db());
    let client = world.open().await;
    put(&client, "k", "x").await;
    let read_only = World::set_mode(world.config.clone(), 0, ProviderMode::ReadOnly);
    client.reload(read_only).await.unwrap();
    drain(&world, &client, "a", at_once()).await;
    maintain(&client).await;
    assert_eq!((client.locate("k").await.unwrap().provider_id, world.stores[0].keys().len()), ("b".to_owned(), 1));
    assert_eq!(client.drain().detach("a").await.unwrap_err().code(), Code::Conflict);
    client.reload(cordoned(&world, 0)).await.unwrap();
    world.clock.advance(DAY);
    maintain(&client).await;
    assert!(world.stores[0].keys().is_empty());
    client.drain().detach("a").await.unwrap();
}

#[tokio::test]
async fn further_copies_move_to_another_provider() {
    on_every_database("draincopies", |database| async move {
        let mut world = World::new(3, database);
        world.config = world.config.copies(2, 2);
        let client = world.open().await;
        for number in 0..3 {
            put(&client, &format!("k{number}"), "x").await;
        }
        assert_eq!(world.stores[1].keys().len(), 3);
        client.reload(cordoned(&world, 1)).await.unwrap();
        assert_eq!(client.drain().plan("b", None).await.unwrap().state.replicas, 3);
        drain(&world, &client, "b", at_once()).await;
        maintain(&client).await;
        assert!(world.stores[1].keys().is_empty());
        assert_eq!((world.stores[0].keys().len(), world.stores[2].keys().len()), (3, 3));
        client.drain().detach("b").await.unwrap();
        check_usage(&client).await;
    })
    .await;
}

#[tokio::test]
async fn a_drain_waits_for_open_tickets() {
    let world = World::new(2, memory_db());
    let client = world.open().await;
    let ticket = client.presign_put("late", PresignPutOptions { size: 1, ..Default::default() }).await.unwrap();
    client.reload(cordoned(&world, 0)).await.unwrap();
    assert_eq!(client.drain().step("a", at_once()).await.unwrap().state, "pending");
    assert_eq!(client.drain().verify("a").await.unwrap().transfers, 1);
    client.abort_upload(&ticket.upload_id, None).await.unwrap();
    drain(&world, &client, "a", at_once()).await;
}

#[tokio::test]
async fn what_cannot_be_moved_is_tried_again() {
    // The first target of the failed copy has to be cleaned up before it can be one again.
    let world = World::new(3, memory_db());
    let client = world.open().await;
    put(&client, "bad", "x").await;
    put(&client, "good", "x").await;
    client.reload(cordoned(&world, 0)).await.unwrap();
    world.stores[0].fail(Op::Get, Fault::Answer(400, None, None));
    let job = client.drain().step("a", at_once()).await.unwrap();
    assert_eq!((job.state.as_str(), job.done, job.failed), ("pending", 1, 1));
    drain(&world, &client, "a", at_once()).await;
    for key in ["bad", "good"] {
        assert_eq!(read(&client, key).await.as_deref(), Some("x"));
        assert_ne!(client.locate(key).await.unwrap().provider_id, "a");
    }
    check_usage(&client).await;
}

#[tokio::test]
async fn a_drain_can_pause_and_a_write_wins_over_it() {
    on_every_database("drainpause", |database| async move {
        let mut world = World::new(2, database);
        world.config = world.config.overwrite(Overwrite::Relocate);
        let client = world.open().await;
        for number in 0..3 {
            put(&client, &format!("k{number}"), "old").await;
        }
        client.reload(cordoned(&world, 0)).await.unwrap();
        client.drain().step("a", DrainOptions { max_items: 1, ..at_once() }).await.unwrap();
        assert_eq!(client.drain().pause("a").await.unwrap().state, "paused");
        assert_eq!(client.drain().step("a", at_once()).await.unwrap_err().code(), Code::Conflict);
        assert_eq!(client.drain().resume("a").await.unwrap().state, "pending");
        // The next object is replaced after its bytes were read, so the copy must not win.
        let hold = Arc::new(Hold::default());
        world.stores[1].fail(Op::Put, Fault::Hold(hold.clone()));
        let left = client.list(ListOptions::default()).await.unwrap().objects;
        let left: Vec<_> = left.into_iter().filter(|object| object.provider_id == "a").collect();
        assert_eq!(left.len(), 2);
        let write = async {
            hold.reached.notified().await;
            for object in &left {
                put(&client, &object.key, "new").await;
            }
            hold.go_on.notify_one();
        };
        let drains = client.drain();
        let (job, ()) = tokio::join!(drains.step("a", at_once()), write);
        assert_eq!(job.unwrap().failed, 0);
        drain(&world, &client, "a", at_once()).await;
        for object in &left {
            assert_eq!(read(&client, &object.key).await.as_deref(), Some("new"));
        }
        world.settle(&client).await;
        assert_eq!((world.stores[0].keys().len(), world.stores[1].keys().len()), (0, 3));
        check_usage(&client).await;
    })
    .await;
}

#[tokio::test]
async fn a_drain_that_crashed_goes_on() {
    for point in ["copy-reserved", "copy-sent"] {
        let dir = TempDir::new("drain");
        let mut world = World::new(2, Database::Path(dir.0.join("routes.sqlite3")));
        let client = world.open().await;
        put(&client, "k", "x").await;
        world.config = cordoned(&world, 0);
        client.reload(world.config.clone()).await.unwrap();
        crash(&client, point, client.drain().step("a", at_once())).await;
        let after = world.open().await;
        assert_eq!(read(&after, "k").await.as_deref(), Some("x"), "{point}");
        world.settle(&after).await;
        drain(&world, &after, "a", at_once()).await;
        // Maintenance takes the time that links can live.
        world.clock.advance(8 * DAY);
        world.settle(&after).await;
        assert_eq!(after.locate("k").await.unwrap().provider_id, "b");
        assert_eq!((world.stores[0].keys().len(), world.stores[1].keys().len()), (0, 1), "{point}");
        check_usage(&after).await;
    }
}
