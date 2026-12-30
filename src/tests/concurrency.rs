//! Races, on every database, with two clients that share only the database.

use super::support::*;
use crate::domain::limits::Op;
use crate::*;
use futures_util::future::join_all;
use std::sync::Arc;

fn held(store: &Memory, op: Op) -> Arc<Hold> {
    let hold = Arc::new(Hold::default());
    store.fail(op, Fault::Hold(hold.clone()));
    hold
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_last_slot_is_given_once() {
    on_every_database("last_slot", |database| async move {
        let providers = vec![
            provider("a").limits(vec![Limit::new(Metric::Objects, Window::None, 1)]),
            provider("b").limits(vec![Limit::new(Metric::Bytes, Window::None, 25)]),
        ];
        let world = World::with(providers, database);
        let (one, two) = (world.open().await, world.open().await);
        let results = join_all((0..12).map(|n| {
            let client = if n % 2 == 0 { one.clone() } else { two.clone() };
            async move {
                tokio::spawn(async move { client.put(&format!("k{n}"), "0123456789", PutOptions::default()).await })
                    .await
                    .unwrap()
            }
        }))
        .await;
        let (good, bad): (Vec<_>, Vec<_>) = results.into_iter().partition(|r| r.is_ok());
        // One object at a, and two of ten bytes at b.
        assert_eq!(good.len(), 3);
        for error in bad {
            let error = error.unwrap_err();
            assert_eq!(error.code(), Code::NoEligibleProvider);
            assert_eq!(error.reasons()["a"], "INSUFFICIENT_STORAGE");
        }
        check_usage(&one).await;
        one.close().await;
        two.close().await;
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn clients_open_a_new_database_together() {
    on_every_database("open", |database| async move {
        let world = World::new(4, database);
        let clients = join_all((0..12).map(|number| {
            // The same providers in another order each, with groups that some of them share.
            let config = world.config.clone().edit_providers(|providers| {
                for (index, provider) in providers.iter_mut().enumerate() {
                    provider.billing_group = Some(["z", "y", "z", "x"][index].into());
                    provider.priority = Some(index as i64);
                }
                providers.rotate_left(number % 4);
                if number % 2 == 1 {
                    providers.reverse();
                }
            });
            async move { tokio::spawn(Client::open(config)).await.unwrap() }
        }))
        .await;
        for client in clients {
            let client = client.unwrap();
            assert_eq!(client.inspect().await.unwrap().migrations, ["0001_core"]);
            client.close().await;
        }
    })
    .await;
}

#[tokio::test]
async fn of_two_writers_one_wins() {
    on_every_database("writers", |database| async move {
        for existing in [false, true] {
            let world = World::new(1, database.clone());
            let store = &world.stores[0];
            let (one, two) = (world.open().await, world.open().await);
            let key = format!("key-{existing}");
            if existing {
                one.put(&key, "old", PutOptions::default()).await.unwrap();
            }
            let hold = held(store, Op::Put);
            let slow = async { one.put(&key, "slow", PutOptions::default()).await };
            let fast = async {
                hold.reached.notified().await;
                let fast = two.put(&key, "fast", PutOptions::default()).await;
                hold.go_on.notify_one();
                fast
            };
            let (slow, fast) = tokio::join!(slow, fast);
            let fast = fast.unwrap();
            let slow = slow.unwrap_err();
            assert_eq!(slow.code(), Code::Conflict);
            let status = one.transfer_status(slow.operation_id().unwrap()).await.unwrap();
            assert_eq!((status.state, status.status), ("superseded", "cleanup-pending"));
            check_usage(&one).await;
            one.cleanup(MaintenanceOptions::default()).await.unwrap();
            assert_eq!(store.keys(), [format!("bw1/g/{}", fast.generation)]);
            assert_eq!(one.head(&key).await.unwrap().generation, fast.generation);
            check_usage(&one).await;
            one.delete(&key, None).await.unwrap();
            one.close().await;
            two.close().await;
        }
    })
    .await;
}

#[tokio::test]
async fn a_delete_beats_a_stale_publish() {
    on_every_database("stale", |database| async move {
        let world = World::new(1, database);
        let client = world.open().await;
        client.put("k", "old", PutOptions::default()).await.unwrap();
        let hold = held(&world.stores[0], Op::Put);
        let put = async { client.put("k", "new", PutOptions::default()).await };
        let delete = async {
            hold.reached.notified().await;
            let deleted = client.delete("k", None).await;
            hold.go_on.notify_one();
            deleted
        };
        let (put, delete) = tokio::join!(put, delete);
        assert_eq!(put.unwrap_err().code(), Code::Conflict);
        assert_eq!(delete.unwrap().physical, "deleted");
        assert!(!client.exists("k").await.unwrap());
        client.cleanup(MaintenanceOptions::default()).await.unwrap();
        assert!(world.stores[0].keys().is_empty());
        check_usage(&client).await;
        client.close().await;
    })
    .await;
}

#[tokio::test]
async fn abort_and_complete_exclude_each_other() {
    on_every_database("abort", |database| async move {
        let world = World::new(1, database);
        let client = world.open().await;
        let options = || PresignPutOptions { size: 6, ..Default::default() };
        let ticket = client.presign_put("up", options()).await.unwrap();
        world.stage(0, &ticket, "upload");
        let id = ticket.upload_id.as_str();
        let hold = held(&world.stores[0], Op::Copy);
        let complete = async { client.complete_upload(id, None).await };
        let others = async {
            hold.reached.notified().await;
            let abort = client.abort_upload(id, None).await;
            let second = client.complete_upload(id, None).await;
            hold.go_on.notify_one();
            (abort, second)
        };
        let (complete, (abort, second)) = tokio::join!(complete, others);
        complete.unwrap();
        assert_eq!(abort.unwrap_err().code(), Code::InProgress);
        assert_eq!(second.unwrap_err().code(), Code::InProgress);
        assert_eq!(client.abort_upload(id, None).await.unwrap_err().code(), Code::Conflict);

        let ticket = client.presign_put("up2", options()).await.unwrap();
        world.stage(0, &ticket, "upload");
        client.abort_upload(&ticket.upload_id, None).await.unwrap();
        client.abort_upload(&ticket.upload_id, None).await.unwrap();
        let late = client.complete_upload(&ticket.upload_id, None).await;
        assert_eq!(late.unwrap_err().code(), Code::Conflict);
        assert!(!client.exists("up2").await.unwrap());
        check_usage(&client).await;
        world.settle(&client).await;
        assert_eq!(world.stores[0].keys().len(), 1);
        check_usage(&client).await;
        client.close().await;
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_token_makes_one_object() {
    on_every_database("token", |database| async move {
        let world = World::new(1, database);
        let (one, two) = (world.open().await, world.open().await);
        let results = join_all((0..8).map(|n| {
            let client = if n % 2 == 0 { one.clone() } else { two.clone() };
            async move {
                tokio::spawn(async move {
                    let options = PutOptions { idempotency_token: Some("t".into()), ..Default::default() };
                    client.put("k", "content", options).await
                })
                .await
                .unwrap()
            }
        }))
        .await;
        let mut generations = Vec::new();
        for result in results {
            match result {
                Ok(receipt) => generations.push(receipt.generation),
                Err(error) => assert_eq!(error.code(), Code::InProgress, "{error:?}"),
            }
        }
        generations.dedup();
        assert_eq!(generations.len(), 1);
        assert_eq!(world.stores[0].count(Op::Put), 1);
        check_usage(&one).await;
        one.close().await;
        two.close().await;
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn many_writers_leave_exact_counters() {
    on_every_database("many", |database| async move {
        let limits = || {
            vec![
                Limit::new(Metric::Bytes, Window::None, 1_000_000),
                Limit::new(Metric::Requests, Window::Month, 100_000),
            ]
        };
        let providers = ["a", "b"].map(|id| provider(id).limits(limits()));
        let mut world = World::with(providers.to_vec(), database);
        world.config = world.config.strategy(Strategy::RoundRobin);
        let (one, two) = (world.open().await, world.open().await);
        join_all((0..24).map(|n| {
            let client = if n % 2 == 0 { one.clone() } else { two.clone() };
            tokio::spawn(async move {
                let key = format!("k{}", n % 5);
                match n % 3 {
                    0 => drop(client.delete(&key, None).await),
                    _ => drop(client.put(&key, format!("{n}"), PutOptions::default()).await),
                }
            })
        }))
        .await;
        world.settle(&one).await;
        check_usage(&one).await;
        let live = texts(&one.engine().db, "SELECT physical_key FROM bucketweave_routes WHERE state = 'live'").await;
        let stored: usize = world.stores.iter().map(|store| store.keys().len()).sum();
        assert_eq!(stored, live.len());
        one.close().await;
        two.close().await;
    })
    .await;
}

#[tokio::test]
async fn a_slow_holder_cannot_go_on_after_a_takeover() {
    on_every_database("takeover", |database| async move {
        let world = World::new(1, database);
        let (slow, next) = (world.open().await, world.open().await);
        let options =
            PresignPutOptions { size: 6, expires_in: Some(std::time::Duration::from_secs(3600)), ..Default::default() };
        let ticket = slow.presign_put("up", options).await.unwrap();
        world.stage(0, &ticket, "upload");
        let id = ticket.upload_id.as_str();
        let first = held(&world.stores[0], Op::Copy);
        let second = held(&world.stores[0], Op::Copy);
        let old = async {
            let result = slow.complete_upload(id, None).await;
            // The other one is still at work, on the same row in the same state.
            second.go_on.notify_one();
            result
        };
        let new = async {
            first.reached.notified().await;
            world.clock.advance(331_000);
            next.complete_upload(id, None).await
        };
        let release = async {
            second.reached.notified().await;
            first.go_on.notify_one();
        };
        let (old, new, ()) = tokio::join!(old, new, release);
        assert_eq!(old.unwrap_err().code(), Code::InProgress);
        let receipt = new.unwrap();
        check_usage(&next).await;
        world.settle(&next).await;
        assert_eq!(world.stores[0].keys(), [format!("bw1/g/{}", receipt.generation)]);
        check_usage(&next).await;
        slow.close().await;
        next.close().await;
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_free_lease_is_taken_once() {
    on_every_database("lease", |database| async move {
        let world = World::new(1, database);
        let (one, two) = (world.open().await, world.open().await);
        for round in 0..6 {
            let options = PresignPutOptions { size: 6, ..Default::default() };
            let ticket = one.presign_put(&format!("up{round}"), options).await.unwrap();
            world.stage(0, &ticket, "upload");
            let calls = (0..8).map(|n| {
                let client = if n % 2 == 0 { one.clone() } else { two.clone() };
                let id = ticket.upload_id.clone();
                tokio::spawn(async move { client.complete_upload(&id, None).await })
            });
            let mut generations = Vec::new();
            for result in join_all(calls).await {
                match result.unwrap() {
                    Ok(receipt) => generations.push(receipt.generation),
                    Err(error) => assert_eq!(error.code(), Code::InProgress, "{error:?}"),
                }
            }
            generations.dedup();
            assert_eq!(generations.len(), 1);
            assert_eq!(world.stores[0].count(Op::Copy), round + 1);
            check_usage(&one).await;
        }
        // Two maintenance runs meet at the same cleanup rows.
        world.stores[0].log.lock().unwrap().clear();
        for round in 0..6 {
            let key = format!("gone{round}");
            one.put(&key, "x", PutOptions::default()).await.unwrap();
            world.stores[0].fail(Op::Delete, Fault::Answer(403, None, None));
            one.delete(&key, None).await.unwrap();
        }
        let before = world.stores[0].count(Op::Delete);
        world.clock.advance(30_000);
        let runs = [one.clone(), two.clone(), one.clone(), two.clone()]
            .map(|client| tokio::spawn(async move { client.cleanup(MaintenanceOptions::default()).await }));
        let mut freed = 0;
        for run in join_all(runs).await {
            freed += run.unwrap().unwrap().bytes_freed;
        }
        assert_eq!(world.stores[0].count(Op::Delete) - before, 6);
        assert_eq!(freed, 6);
        check_usage(&one).await;
        one.close().await;
        two.close().await;
    })
    .await;
}
