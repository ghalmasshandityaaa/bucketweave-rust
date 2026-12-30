//! Objects that are in a bucket already.

use super::support::*;
use crate::domain::limits::Op;
use crate::*;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

const EXTERNAL: ImportMode = ImportMode::Adopt(Ownership::External);

#[tokio::test]
async fn a_scan_tells_what_the_catalog_knows() {
    let world = World::new(1, memory_db());
    let client = world.open().await;
    let own = put(&client, "k", "x").await;
    for (key, content) in [("old/a", "1"), ("old/b", "22"), ("bw1/g/lost", "333")] {
        world.stores[0].place(key, content);
    }
    let options = ScanOptions { limit: Some(2), ..Default::default() };
    let first = client.imports().scan("a", options.clone()).await.unwrap();
    let rest = client.imports().scan("a", ScanOptions { cursor: first.cursor.clone(), ..options }).await.unwrap();
    assert!(first.cursor.is_some() && rest.cursor.is_none());
    let found: BTreeMap<_, _> =
        first.objects.into_iter().chain(rest.objects).map(|object| (object.key, (object.kind, object.size))).collect();
    let wanted = [
        (format!("bw1/g/{}", own.generation), ("managed", 1)),
        ("bw1/g/lost".into(), ("foreign", 3)),
        ("old/a".into(), ("external", 1)),
        ("old/b".into(), ("external", 2)),
    ];
    assert_eq!(found, BTreeMap::from(wanted));
    assert_eq!(code(client.imports().scan("nobody", ScanOptions::default()).await), Code::InvalidArgument);
}

#[tokio::test]
async fn adopting() {
    on_every_database("adopt", |database| async move {
        for ownership in [Ownership::External, Ownership::Managed] {
            let mut world = World::new(1, database.clone());
            let name = format!("{ownership:?}").to_lowercase();
            world.config = Config::new(name.clone())
                .database(database.clone())
                .clock(world.clock.clone())
                .random(Unit(0.0))
                .provider(provider("a").managed_prefix(name))
                .backend("memory", ABILITIES, {
                    let store = world.stores[0].clone();
                    move |_| Ok(store.backend())
                });
            let client = world.open().await;
            client.outbox().enable().await.unwrap();
            let store = &world.stores[0];
            store.place("old/a", "hello");
            put(&client, "taken", "mine").await;
            let pairs = [("old/a", "docs/a"), ("old/none", "docs/none")];
            let results = client.imports().adopt("a", pairs, ownership).await.unwrap();
            let facts: Vec<_> = results.iter().map(|result| (result.outcome, result.code)).collect();
            assert_eq!(facts, [("adopted", None), ("failed", Some("NOT_FOUND"))]);
            assert_eq!(read(&client, "docs/a").await.as_deref(), Some("hello"));
            assert_eq!(client.head("docs/a").await.unwrap().content_type, "text/plain");
            assert_eq!(store.count(Op::Put), 1);
            check_usage(&client).await;
            // Two keys never share the same bytes, and a key that exists is not replaced.
            store.place("old/b", "b");
            let pairs = [("old/a", "again"), ("old/b", "taken")];
            for result in client.imports().adopt("a", pairs, ownership).await.unwrap() {
                assert_eq!(result.code, Some("CONFLICT"));
            }
            assert_eq!(read(&client, "taken").await.as_deref(), Some("mine"));
            let events = client.outbox().claim(10, Duration::from_secs(60)).await.unwrap();
            let origins: BTreeMap<_, _> =
                events.iter().map(|event| (event.key.as_str(), event.payload["origin"].as_str())).collect();
            assert_eq!(origins, BTreeMap::from([("docs/a", Some("import")), ("taken", None)]));

            let receipt = client.delete("docs/a", None).await.unwrap();
            let external = ownership == Ownership::External;
            assert_eq!(receipt.physical, if external { "retained" } else { "deleted" });
            assert_eq!(store.keys().contains(&"old/a".to_owned()), external);
            check_usage(&client).await;
        }
    })
    .await;
}

#[tokio::test]
async fn the_original_of_an_adopted_object_stays() {
    let world = World::new(1, memory_db());
    let client = world.open().await;
    client.versions().enable().await.unwrap();
    let store = &world.stores[0];
    store.place("old/a", "theirs");
    client.imports().adopt("a", [("old/a", "old/a")], Ownership::External).await.unwrap();
    let adopted = client.head("old/a").await.unwrap().generation;
    put(&client, "old/a", "ours").await;
    let old = client.versions().get("old/a", &adopted, None).await.unwrap();
    assert_eq!(old.body.bytes().await.unwrap(), "theirs");
    client.versions().delete("old/a", &adopted).await.unwrap();
    world.settle(&client).await;
    assert_eq!(read(&client, "old/a").await.as_deref(), Some("ours"));
    assert!(store.keys().contains(&"old/a".to_owned()));
    check_usage(&client).await;
}

#[tokio::test]
async fn bytes_that_wait_for_their_deletion_are_not_adopted() {
    let world = World::new(1, memory_db());
    let client = world.open().await;
    let receipt = put(&client, "k", "x").await;
    world.stores[0].fail(Op::Delete, Fault::Answer(500, None, None));
    assert_eq!(client.delete("k", None).await.unwrap().physical, "pending");
    let upstream = format!("bw1/g/{}", receipt.generation);
    let results = client.imports().adopt("a", [(upstream, "k")], Ownership::Managed).await.unwrap();
    assert_eq!(results[0].code, Some("CONFLICT"));
}

#[tokio::test]
async fn importing_copies() {
    let world = World::new(1, memory_db());
    let client = world.open().await;
    let store = &world.stores[0];
    store.place("old/a", "hello");
    store.place("old/b", "");
    let results = client.imports().import_copy("a", [("old/a", "a"), ("old/b", "old/b")]).await.unwrap();
    assert_eq!(results.iter().map(|result| result.outcome).collect::<Vec<_>>(), ["copied", "copied"]);
    assert_eq!((results[0].target.as_deref(), results[1].target.as_deref()), (Some("a"), None));
    assert_eq!(client.head("a").await.unwrap().content_type, "text/plain");
    client.delete("a", None).await.unwrap();
    assert!(store.keys().contains(&"old/a".to_owned()));
    let again = client.imports().import_copy("a", [("old/b", "old/b")]).await.unwrap();
    assert_eq!(again[0].code, Some("CONFLICT"));

    // Another original at the end than at the beginning.
    let hold = Arc::new(Hold::default());
    for _ in 0..2 {
        store.fail(Op::Head, Fault::Fine);
    }
    store.fail(Op::Put, Fault::Hold(hold.clone()));
    let change = async {
        hold.reached.notified().await;
        store.place("old/a", "HELLO");
        hold.go_on.notify_one();
    };
    let imports = client.imports();
    let (results, ()) = tokio::join!(imports.import_copy("a", [("old/a", "changed")]), change);
    assert_eq!(results.unwrap()[0].code, Some("CONFLICT"));
    assert!(!client.exists("changed").await.unwrap());
    check_usage(&client).await;
}

#[tokio::test]
async fn a_whole_prefix_as_a_job() {
    on_every_database("importjob", |database| async move {
        let world = World::new(1, database);
        let client = world.open().await;
        for number in 0..7 {
            world.stores[0].place(&format!("old/{number}"), &number.to_string());
            world.stores[0].place(&format!("other/{number}"), &number.to_string());
        }
        put(&client, "old/3", "mine").await;
        for (prefix, mode, done, failed) in [("old/", EXTERNAL, 6, 1), ("other/", ImportMode::Copy, 7, 0)] {
            let job = client.imports().start("a", prefix, mode).await.unwrap();
            assert_eq!(client.imports().start("a", prefix, mode).await.unwrap().id, job.id);
            let managed = ImportMode::Adopt(Ownership::Managed);
            assert_eq!(code(client.imports().start("a", prefix, managed).await), Code::Conflict);
            client.jobs().run(&job.id, 3).await.unwrap();
            let job = finish(&client, &job).await;
            assert_eq!((job.state.as_str(), job.done, job.failed), ("done", done, failed));
        }
        assert_eq!(read(&client, "old/3").await.as_deref(), Some("mine"));
        assert_eq!(read(&client, "old/6").await.as_deref(), Some("6"));
        assert_eq!(read(&client, "other/6").await.as_deref(), Some("6"));
        check_usage(&client).await;
    })
    .await;
}

struct NoTheirs;

impl ports::ContentPolicy for NoTheirs {
    fn check<'a>(
        &'a self,
        candidate: &'a ports::ContentCandidate,
    ) -> ports::BoxFuture<'a, std::result::Result<bool, NativeError>> {
        Box::pin(async move { Ok(candidate.read().await?.bytes().await? != "theirs") })
    }
}

#[tokio::test]
async fn the_content_policy_is_asked_about_an_adopted_object() {
    let mut world = World::new(1, memory_db());
    world.config = world.config.content_policy(NoTheirs);
    let client = world.open().await;
    world.stores[0].place("old/bad", "theirs");
    world.stores[0].place("old/good", "ours");
    let pairs = [("old/bad", "bad"), ("old/good", "good")];
    let results = client.imports().adopt("a", pairs, Ownership::External).await.unwrap();
    assert_eq!((results[0].code, results[1].code), (Some("CONTENT_REJECTED"), None));
    assert!(!client.exists("bad").await.unwrap());
    assert_eq!(world.stores[0].keys().len(), 2);
}

#[tokio::test]
async fn an_import_is_refused_before_anything_is_read() {
    let mut world = World::new(1, memory_db());
    world.config = world.config.authorizer(|request: &ports::AccessRequest| request.action != "copy-destination");
    let client = world.open().await.for_principal("p", Default::default());
    world.stores[0].place("old/a", "x");
    let results = client.imports().import_copy("a", [("old/a", "a")]).await.unwrap();
    assert_eq!(results[0].code, Some("ACCESS_DENIED"));
    assert_eq!(code(client.imports().start("a", "old/", ImportMode::Copy).await), Code::AccessDenied);
    assert!(world.stores[0].log.lock().unwrap().is_empty());
}

/// An item that cannot be stored is passed by, one that ran out of time is met again.
#[tokio::test]
async fn a_job_does_not_pass_an_item_that_ran_out_of_time() {
    let mut world = World::new(1, memory_db());
    world.config = world.config.timeouts(Timeouts { operation: Duration::from_millis(300), ..Default::default() });
    let client = world.open().await;
    let store = &world.stores[0];
    for number in 0..4 {
        store.place(&format!("old/{number}"), "x");
    }
    let job = client.imports().start("a", "old/", ImportMode::Copy).await.unwrap();
    store.fail(Op::Head, Fault::Answer(400, None, None));
    // The third object: two heads and a get of its own for each one before.
    store.fail(Op::Put, Fault::Fine).fail(Op::Put, Fault::Hold(Arc::default()));
    let _ = client.jobs().run(&job.id, 100).await;
    store.faults.lock().unwrap().clear();
    world.clock.advance(LEASE + 3_600_000);
    let done = finish(&client, &job).await;
    assert_eq!((done.state.as_str(), done.done, done.failed), ("done", 3, 1));
    assert_eq!(client.list(ListOptions::default()).await.unwrap().objects.len(), 3);
}

/// A client of another namespace, with a managed prefix of its own in the bucket of the world.
async fn tenant(world: &World, database: &Database, name: &str) -> Client {
    let store = world.stores[0].clone();
    let config = Config::new(name)
        .database(database.clone())
        .allow_ephemeral(true)
        .clock(world.clock.clone())
        .random(Unit(0.0))
        .provider(provider("a").managed_prefix(name))
        .backend("memory", ABILITIES, move |_| Ok(store.backend()));
    Client::open(config).await.unwrap()
}

#[tokio::test]
async fn nobody_takes_what_another_prefix_in_the_bucket_has() {
    on_every_database("prefixes", |database| async move {
        let world = World::new(1, database.clone());
        let store = &world.stores[0];
        let owner = tenant(&world, &database, "one").await;
        owner.versions().enable().await.unwrap();
        let kept = put(&owner, "own", "secret").await.generation;
        owner.versions().set_legal_hold("own", &kept, true).await.unwrap();
        store.place("legal/a", "theirs");
        owner.imports().adopt("a", [("legal/a", "a")], Ownership::External).await.unwrap();
        store.place("legal/free", "free");
        let physical = format!("one/g/{kept}");

        // In the same database the rows tell, and in another one only the form of the key.
        let far = memory_db();
        for (database, name) in [(&database, "two"), (&far, "three")] {
            let other = tenant(&world, database, name).await;
            let near = name == "two";
            let page = other.imports().scan("a", ScanOptions::default()).await.unwrap();
            let kinds: BTreeMap<_, _> = page.objects.iter().map(|found| (found.key.as_str(), found.kind)).collect();
            let (own, legal) = if near { ("managed", "managed") } else { ("foreign", "external") };
            assert_eq!(kinds, [(physical.as_str(), own), ("legal/a", legal), ("legal/free", "external")].into());

            let (heads, gets) = (store.count(Op::Head), store.count(Op::Get));
            let mut taken = vec![physical.as_str()];
            taken.extend(near.then_some("legal/a"));
            for upstream in taken {
                let adopted = other.imports().adopt("a", [(upstream, "x")], Ownership::Managed).await.unwrap();
                let copied = other.imports().import_copy("a", [(upstream, "x")]).await.unwrap();
                assert_eq!((adopted[0].code, copied[0].code), (Some("CONFLICT"), Some("CONFLICT")), "{upstream}");
            }
            assert_eq!((store.count(Op::Head), store.count(Op::Get)), (heads, gets), "nothing was asked");
            for mode in [EXTERNAL, ImportMode::Copy] {
                let job = other.imports().start("a", "one/", mode).await.unwrap();
                let done = other.jobs().run(&job.id, 100).await.unwrap();
                assert_eq!((done.state.as_str(), done.done, done.skipped), ("done", 0, 1), "{mode:?}");
            }
            assert!(!other.exists("x").await.unwrap());
            other.close().await;
        }
        assert_eq!(read(&owner, "own").await.as_deref(), Some("secret"));
        // Leaving the provider keeps the row that tells its bucket.
        let place = "SELECT COUNT(*) FROM bucketweave_cursors WHERE name LIKE 'meta:place:%'";
        assert_eq!(ints(&owner.engine().db, place).await, [2]);
        check_usage(&owner).await;
        owner.close().await;
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn of_two_adoptions_under_two_prefixes_one_wins() {
    on_every_database("adoptrace", |database| async move {
        let world = World::new(1, database.clone());
        let one = tenant(&world, &database, "one").await;
        let two = tenant(&world, &database, "two").await;
        for number in 0..15 {
            let upstream = format!("old/{number}");
            world.stores[0].place(&upstream, "x");
            let adopt = |client: &Client| {
                let (client, upstream) = (client.clone(), upstream.clone());
                tokio::spawn(async move {
                    let pairs = [(upstream.as_str(), upstream.as_str())];
                    client.imports().adopt("a", pairs, Ownership::Managed).await.unwrap().remove(0).code
                })
            };
            let (first, second) = tokio::join!(adopt(&one), adopt(&two));
            let mut codes = [first.unwrap(), second.unwrap()];
            codes.sort_unstable();
            assert_eq!(codes, [None, Some("CONFLICT")], "{upstream}");
        }
        one.close().await;
        two.close().await;
    })
    .await;
}

/// The fixtures against real rows, so that the statements are checked with the rules.
#[tokio::test]
async fn whose_key_it_is() {
    use crate::catalog::places::taken_keys;
    use crate::catalog::transact;
    use crate::domain::names::upstream_kind;
    use crate::tests::vectors::{cases, str};
    on_every_database("importkeys", |database| async move {
        let world = World::new(1, database);
        let client = world.open().await;
        client.versions().enable().await.unwrap();
        let engine = client.engine();
        engine.activate(&["replicas"]).await.unwrap();
        for case in cases("import-keys.json") {
            let (input, expected) = (&case["input"], &case["expected"]);
            let places = input["places"].as_object().unwrap();
            let (key, own) = (str(&input["key"]), str(&places[str(&input["targetFp"])]));
            let taken = transact!(&engine.db, tx => {
                for table in ["routes", "transfers", "versions", "replicas"] {
                    tx.run(&format!("DELETE FROM bucketweave_{table}"), &[]).await?;
                }
                tx.run("DELETE FROM bucketweave_cursors WHERE name LIKE 'meta:place:%'", &[]).await?;
                for (fp, place) in places {
                    tx.put_cursor("", &format!("meta:place:{fp}"), str(place), T0).await?;
                }
                for row in input["rows"].as_array().unwrap() {
                    let table = crate::contract::TABLES.iter().find(|table| table.short() == str(&row["table"])).unwrap();
                    let mut document = blank_row(table);
                    let mut set = |column: &str, value: &str| document.insert(column.to_owned(), value.to_owned());
                    set("target_fp", str(&row["targetFp"]));
                    set("physical_key", str(&row["physicalKey"]));
                    if table.short() != "versions" {
                        set("state", row["state"].as_str().unwrap_or("live"));
                    }
                    row["stagingKey"].as_str().map(|staging| set("staging_key", staging));
                    assert!(tx.add_row(table, &document).await?);
                }
                let dialect = tx.dialect();
                taken_keys(&mut tx, dialect, own, &[key]).await
            })
            .unwrap();
            let (kind, refused) = upstream_kind(key, str(&input["managedPrefix"]), taken.contains(key));
            assert_eq!(kind, str(&expected["scan"]), "{}", case["name"]);
            assert_eq!(refused, expected["error"] == "CONFLICT", "{}", case["name"]);
        }
        client.close().await;
    })
    .await;
}

/// Every column that has to have a value, with an empty one.
fn blank_row(table: &crate::contract::Table) -> crate::domain::audit::Document {
    let columns = table.columns.iter().filter(|column| !column.nullable);
    columns
        .map(|column| {
            let value = if column.kind == "int64" { "0" } else { "" };
            (column.name.clone(), value.to_owned())
        })
        .collect()
}
