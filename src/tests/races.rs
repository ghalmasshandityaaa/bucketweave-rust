//! Races and stops at every await of what the extensions add.

use super::support::*;
use crate::domain::limits::Op;
use crate::*;
use futures_util::future::join_all;
use std::pin::Pin;
use std::task::{Context, Poll};

/// Drops the future when it asks for another poll after `left` of them.
struct Limited<F> {
    future: Pin<Box<F>>,
    left: usize,
}

impl<F: Future> Future for Limited<F> {
    type Output = bool;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<bool> {
        if self.left == 0 {
            return Poll::Ready(false);
        }
        self.left -= 1;
        self.future.as_mut().poll(cx).map(|_| true)
    }
}

/// Runs an operation again and again, each time a little further.
async fn at_every_await<Fut>(world: &World, client: &Client, name: &str, run: impl Fn(usize) -> Fut)
where
    Fut: Future<Output = ()>,
{
    for left in 0..2000 {
        let done = Limited { future: Box::pin(run(left)), left }.await;
        check_usage(client).await;
        if done {
            println!("{name}: {left} polls");
            world.check_no_orphans_but_open(client).await;
            return;
        }
    }
    panic!("{name} does not end");
}

/// Nothing is open and nothing is stored that nobody knows.
async fn check_settled(world: &World, client: &Client) {
    // Upload sessions are open for a day.
    world.clock.advance(DAY);
    world.settle(client).await;
    check_usage(client).await;
    world.check_no_orphans_but_open(client).await;
    let open = "SELECT COUNT(*) FROM bucketweave_transfers WHERE state NOT IN \
                ('committed', 'superseded', 'rejected', 'expired', 'aborted', 'done')";
    assert_eq!(ints(&client.engine().db, open).await, [0]);
}

#[tokio::test]
async fn the_new_operations_can_be_dropped_at_every_await() {
    on_every_database("drops", |database| async move {
        let mut world = World::new(2, database);
        world.config = world.config.copies(2, 1).allow_deferred(true);
        let client = world.open().await;
        client.versions().enable().await.unwrap();
        let first = put(&client, "k", "one").await.generation;
        put(&client, "k", "two").await;

        at_every_await(&world, &client, "put", |n| {
            let client = &client;
            async move { drop(client.put(&format!("put/{}", n % 3), "body", PutOptions::default()).await.unwrap()) }
        })
        .await;
        at_every_await(&world, &client, "copy", |_| async {
            client.copy("k", "copy", CopyOptions::default()).await.unwrap();
        })
        .await;
        at_every_await(&world, &client, "restore", |_| async {
            client.versions().restore("k", &first, None).await.unwrap();
        })
        .await;
        at_every_await(&world, &client, "retention", |_| async {
            client.versions().set_legal_hold("k", &first, true).await.unwrap();
            client.versions().set_legal_hold("k", &first, false).await.unwrap();
        })
        .await;
        at_every_await(&world, &client, "trim", |_| async {
            client.replicas().trim("k", Some(1), false).await.unwrap();
            // The place is free again only after the deletion.
            drop(client.replicas().replicate("k", Some(2)).await);
        })
        .await;
        at_every_await(&world, &client, "multipart", |n| {
            let client = &client;
            async move {
                let options = MultipartOptions { size: 4, ..MultipartOptions::default() };
                let id = client.uploads().begin(&format!("parts/{}", n % 3), options).await.unwrap().upload_id;
                client.uploads().upload_part(&id, 1, "body", None).await.unwrap();
                client.uploads().complete(&id, None).await.unwrap();
            }
        })
        .await;
        at_every_await(&world, &client, "purge", |_| async {
            client.versions().purge(PurgeOptions { max_items: 3, ..PurgeOptions::default() }).await.unwrap();
        })
        .await;
        at_every_await(&world, &client, "scrub", |_| async {
            client.scrub().verify("k").await.unwrap();
        })
        .await;
        check_settled(&world, &client).await;
        assert!(read(&client, "k").await.is_some());
    })
    .await;
}

#[tokio::test]
async fn a_move_can_be_dropped_at_every_await() {
    on_every_database("dropmove", |database| async move {
        let world = World::new(1, database);
        let client = world.open().await;
        for left in 0..2000 {
            let (from, to) = (format!("from/{left}"), format!("to/{left}"));
            put(&client, &from, "body").await;
            let options = || CopyOptions { idempotency_token: Some(format!("t{left}")), ..CopyOptions::default() };
            let moving = async {
                client.move_object(&from, &to, options()).await.unwrap();
            };
            let done = Limited { future: Box::pin(moving), left }.await;
            check_usage(&client).await;
            // The object is always at one place or the other, and the token finishes it.
            assert!(client.exists(&from).await.unwrap() || client.exists(&to).await.unwrap(), "{left}");
            world.clock.advance(LEASE);
            client.run_maintenance(MaintenanceOptions::default()).await.unwrap();
            client.move_object(&from, &to, options()).await.unwrap();
            assert!(!client.exists(&from).await.unwrap(), "{left}");
            assert_eq!(read(&client, &to).await.as_deref(), Some("body"), "{left}");
            client.delete(&to, None).await.unwrap();
            if done {
                check_settled(&world, &client).await;
                return;
            }
        }
        panic!("it does not end");
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn everything_at_once_on_a_few_keys() {
    on_every_database("everything", |database| async move {
        let mut world = World::new(3, database);
        world.config = world.config.copies(2, 1).allow_deferred(true);
        let (one, two) = (world.open().await, world.open().await);
        one.versions().enable().await.unwrap();
        let first = put(&one, "k0", "first").await.generation;
        let work = (0..40).map(|n| {
            let client = if n % 2 == 0 { one.clone() } else { two.clone() };
            let first = first.clone();
            tokio::spawn(async move {
                let (key, other) = (format!("k{}", n % 3), format!("k{}", (n + 1) % 3));
                let done = match n % 10 {
                    0 | 1 => client.put(&key, format!("{n}"), PutOptions::default()).await.map(|_| ()),
                    2 => client.delete(&key, None).await.map(|_| ()),
                    3 => client.copy(&key, &other, CopyOptions::default()).await.map(|_| ()),
                    4 => client.versions().restore("k0", &first, None).await.map(|_| ()),
                    5 => client.replicas().trim(&key, Some(1), false).await.map(|_| ()),
                    6 => client.versions().purge(PurgeOptions { keep_last: 1, ..Default::default() }).await.map(|_| ()),
                    7 => client.scrub().verify(&key).await.map(|_| ()),
                    8 => client.replicas().replicate(&key, Some(2)).await.map(|_| ()),
                    _ => client.run_maintenance(MaintenanceOptions::default()).await.map(|_| ()),
                };
                if let Err(error) = done {
                    let expected = [
                        Code::NotFound,
                        Code::Conflict,
                        Code::NoEligibleProvider,
                        Code::RouteUnavailable,
                        Code::InProgress,
                        Code::Unsupported,
                    ];
                    assert!(expected.contains(&error.code()), "{n}: {error:?} {:?}", error.native());
                }
            })
        });
        for done in join_all(work).await {
            done.unwrap();
        }
        check_usage(&one).await;
        check_settled(&world, &one).await;
        one.close().await;
        two.close().await;
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_completion_and_a_cleanup_row_are_taken_once() {
    on_every_database("once", |database| async move {
        let world = World::new(1, database);
        let (one, two) = (world.open().await, world.open().await);
        for round in 0..5 {
            let options = PresignPutOptions { size: 4, ..PresignPutOptions::default() };
            let ticket = one.presign_put("k", options).await.unwrap();
            world.stage(0, &ticket, "body");
            let copies = world.stores[0].count(Op::Copy);
            let results = join_all((0..8).map(|n| {
                let client = if n % 2 == 0 { one.clone() } else { two.clone() };
                let id = ticket.upload_id.clone();
                async move { tokio::spawn(async move { client.complete_upload(&id, None).await }).await.unwrap() }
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
            assert_eq!((generations.len(), world.stores[0].count(Op::Copy) - copies), (1, 1), "{round}");

            crash(&one, "after-delete", one.delete("k", None)).await;
            let deletes = world.stores[0].count(Op::Delete);
            let runs = [&one, &two].map(|client| {
                let client = client.clone();
                tokio::spawn(async move { client.cleanup(MaintenanceOptions::default()).await.unwrap().completed })
            });
            let completed: u64 = join_all(runs).await.into_iter().map(|run| run.unwrap()).sum();
            assert_eq!((completed, world.stores[0].count(Op::Delete) - deletes), (1, 1), "{round}");
            check_usage(&one).await;
        }
        one.close().await;
        two.close().await;
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_first_holds_do_not_turn_versions_off() {
    on_every_database("holds", |database| async move {
        for round in 0..4 {
            let world = World::new(1, database.clone());
            let mut config = world.config.clone();
            config.settings.namespace = format!("n{round}");
            let client = Client::open(config).await.unwrap();
            let mut generations = Vec::new();
            for n in 0..6 {
                generations.push((format!("k{n}"), put(&client, &format!("k{n}"), "x").await.generation));
            }
            let holds = generations.into_iter().map(|(key, generation)| {
                let client = client.clone();
                tokio::spawn(async move {
                    client.versions().set_legal_hold(&key, &generation, true).await.unwrap();
                })
            });
            let enabling = {
                let client = client.clone();
                tokio::spawn(async move { client.versions().enable().await.unwrap() })
            };
            for done in join_all(holds).await {
                done.unwrap();
            }
            enabling.await.unwrap();
            put(&client, "new", "1").await;
            put(&client, "new", "2").await;
            assert_eq!(client.versions().list("new", 9, None).await.unwrap().len(), 2, "{round}");
            client.close().await;
        }
    })
    .await;
}

/// Against the real stores: copies, parts, several clouds and object lock.
#[cfg(feature = "s3")]
mod real {
    use super::super::stores::{open, s3, s3_at};
    use super::*;
    use crate::domain::names::random_id;
    use std::time::Duration;

    const PART: usize = 5 << 20;

    #[tokio::test]
    async fn copy_and_move() {
        for (name, other) in [("A", "B"), ("B", "C"), ("C", "A")] {
            let (Some(here), Some(there)) = (s3("a", name), s3("b", other)) else { return };
            let store = open(vec![here, there], |config| config).await;
            let client = &store.client;
            let body = "body".repeat(1000);
            let options = PutOptions { content_type: Some("text/plain".into()), ..PutOptions::default() };
            client.put("a", body.clone(), options).await.unwrap();
            client.copy("a", "b", CopyOptions::default()).await.unwrap();
            let options = CopyOptions { providers: Some(vec!["b".into()]), allow_transfer: true, ..Default::default() };
            assert!(client.move_object("b", "c", options).await.unwrap().source.deleted, "{name}");
            let info = client.verify("c").await.unwrap();
            assert_eq!((info.provider_id.as_str(), info.content_type.as_str()), ("b", "text/plain"));
            assert_eq!(read(client, "c").await, Some(body), "{name}");
            // An object that somebody else stored has a key that needs escapes.
            let upstream = format!("{}/ä b+%41?#", client.engine().current().snap.targets[0].managed_prefix);
            let live = client.engine().current();
            let writer = live.backend(&live.snap.targets[0]).unwrap().writer.clone().unwrap();
            let object = crate::ports::PutObject {
                key: upstream.clone(),
                size: 5,
                content_type: "text/plain".into(),
                body: futures_util::StreamExt::boxed(futures_util::stream::iter([Ok("theirs"[..5].into())])),
            };
            writer.put(object).await.unwrap();
            client.imports().adopt("a", [(upstream.as_str(), "d")], Ownership::Managed).await.unwrap();
            client.copy("d", "e", CopyOptions::default()).await.unwrap();
            assert_eq!(read(client, "e").await.as_deref(), Some("their"), "{name}");
            for key in ["a", "c", "d", "e"] {
                assert_eq!(client.delete(key, None).await.unwrap().physical, "deleted", "{name}");
            }
            check_usage(client).await;
        }
    }

    #[tokio::test]
    async fn parts() {
        for name in ["A", "B", "C"] {
            let Some(provider) = s3("main", name) else { return };
            let store = open(vec![provider], |config| config).await;
            let client = &store.client;
            let first = vec![b'a'; PART];
            let options = || MultipartOptions {
                size: 2 * PART as u64 + 1000,
                part_size: Some(PART as u64),
                content_type: Some("video/mp4".into()),
                ..MultipartOptions::default()
            };
            let id = client.uploads().begin("k", options()).await.unwrap().upload_id;
            let ticket = client.uploads().sign_part(&id, 1, Default::default(), None).await.unwrap();
            for (body, status) in [(first.clone(), 200), (b"x".to_vec(), 403)] {
                let mut request = reqwest::Client::new().put(&ticket.url).body(body);
                for (header, value) in &ticket.headers {
                    request = request.header(header, value);
                }
                assert_eq!(request.send().await.unwrap().status().as_u16(), status, "{name}");
            }
            client.put("source", vec![b's'; PART], PutOptions::default()).await.unwrap();
            client.uploads().copy_part(&id, 2, "source", None, None).await.unwrap();
            client.uploads().upload_part(&id, 3, vec![b'x'; 1000], None).await.unwrap();
            let last = Body::stream(1000, futures_util::stream::iter([Ok(vec![b'b'; 1000].into())]));
            client.uploads().upload_part(&id, 3, last, None).await.unwrap();
            let parts = client.uploads().list_parts(&id, None).await.unwrap();
            assert_eq!(parts.iter().map(|part| part.size).collect::<Vec<_>>(), [PART as u64, PART as u64, 1000]);
            client.uploads().complete(&id, None).await.unwrap();
            let object = client.get("k", GetOptions::default()).await.unwrap();
            assert_eq!(object.info.content_type, "video/mp4");
            let expected = [first.clone(), vec![b's'; PART], vec![b'b'; 1000]].concat();
            assert!(object.body.bytes().await.unwrap() == expected, "{name}");
            let empty = client.uploads().begin("empty", MultipartOptions::default()).await.unwrap().upload_id;
            client.uploads().upload_part(&empty, 1, "", None).await.unwrap();
            assert_eq!(client.uploads().complete(&empty, None).await.unwrap().size, 0, "{name}");
            // Given up, and lost by a crash before the id was stored.
            let id = client.uploads().begin("other", options()).await.unwrap().upload_id;
            client.uploads().upload_part(&id, 1, first, None).await.unwrap();
            client.uploads().abort(&id, None).await.unwrap();
            assert_eq!(client.transfer_status(&id).await.unwrap().state, "aborted", "{name}");
            crash(client, "after-create", client.uploads().begin("crashed", options())).await;
            let db = &client.engine().db;
            execute(db, "UPDATE bucketweave_transfers SET lease_until = 0, next_at = 0 WHERE logical_key = 'crashed'")
                .await;
            client.run_maintenance(MaintenanceOptions::default()).await.unwrap();
            let live = client.engine().current();
            let backend = live.backend(&live.snap.targets[0]).unwrap();
            for key in texts(db, "SELECT physical_key FROM bucketweave_transfers WHERE kind = 'multipart'").await {
                assert!(backend.multipart.as_ref().unwrap().uploads(&key).await.unwrap().is_empty(), "{name}");
            }
            for key in ["k", "source"] {
                assert_eq!(client.delete(key, None).await.unwrap().physical, "deleted", "{name}");
            }
            check_usage(client).await;
        }
    }

    #[tokio::test]
    async fn two_clouds() {
        let (Some(a), Some(b), Some(c)) = (s3("a", "A"), s3("b", "B"), s3("c", "C")) else { return };
        let store = open(vec![a, b, c], |config| config.copies(2, 2)).await;
        let client = &store.client;
        let content = "0123456789abcdef".repeat(300_000);
        let chunks: Vec<_> = content.as_bytes().chunks(60_000).map(|part| Ok(part.to_vec().into())).collect();
        let body = Body::stream(content.len() as u64, futures_util::stream::iter(chunks));
        let receipt = client.put("k", body, PutOptions::default()).await.unwrap();
        assert_eq!(receipt.copies, 2);
        let live = client.engine().current();
        let target = &live.snap.targets[0];
        let key = format!("{}/g/{}", target.managed_prefix, receipt.generation);
        live.backend(target).unwrap().deleter.as_ref().unwrap().delete(&key, None).await.unwrap();
        assert!(read(client, "k").await == Some(content));
        let states = client.replicas().list("k").await.unwrap();
        assert_eq!(states.iter().map(|copy| copy.state.as_str()).collect::<Vec<_>>(), ["healthy", "missing"]);
        client.replicas().replicate("k", None).await.unwrap();
        let checks = client.scrub().verify("k").await.unwrap();
        assert_eq!(checks.iter().filter(|check| check.outcome == "ok").count(), 2, "{checks:?}");
        assert_eq!(client.delete("k", None).await.unwrap().physical, "deleted");
        assert!(texts(&client.engine().db, "SELECT generation FROM bucketweave_replicas").await.is_empty());
        check_usage(client).await;
    }

    #[tokio::test]
    async fn object_lock() {
        use aws_sdk_s3::config::{BehaviorVersion, Builder, Credentials, Region};
        let get = |name: &str| env(&format!("BW_S3_B_{name}"));
        let Some(endpoint) = get("ENDPOINT") else { return };
        let keys = Credentials::new(get("ACCESS_KEY").unwrap(), get("SECRET_KEY").unwrap(), None, None, "test");
        let http = aws_smithy_http_client::Builder::new().build_http();
        let raw = aws_sdk_s3::Client::from_conf(
            Builder::new()
                .behavior_version(BehaviorVersion::latest())
                .endpoint_url(endpoint)
                .region(Region::new(get("REGION").unwrap()))
                .force_path_style(true)
                .http_client(http)
                .credentials_provider(keys)
                .build(),
        );
        let bucket = format!("bw-lock-{}", random_id());
        raw.create_bucket().bucket(&bucket).object_lock_enabled_for_bucket(true).send().await.unwrap();
        let provider = s3_at("main", "B", None, Some(&bucket)).unwrap();
        let provider = provider.capability("versionedBucket", true).capability("objectLock", true);
        let store = open(vec![provider], |config| config).await;
        let client = &store.client;
        let receipt = client.put("k", "x", PutOptions::default()).await.unwrap();
        let until = std::time::SystemTime::now() + Duration::from_secs(86_400);
        let until = until.duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as i64;
        let lock = Retention { mode: RetentionMode::Governance, until, provider_enforced: true };
        client.versions().set_retention("k", &receipt.generation, lock).await.unwrap();
        let listed = raw.list_object_versions().bucket(&bucket).send().await.unwrap();
        let version = &listed.versions()[0];
        let delete = || {
            let request = raw.delete_object().bucket(&bucket).key(version.key().unwrap());
            request.version_id(version.version_id().unwrap())
        };
        assert!(delete().send().await.is_err(), "the provider refuses");
        delete().bypass_governance_retention(true).send().await.unwrap();
        raw.delete_bucket().bucket(&bucket).send().await.unwrap();
    }
}
