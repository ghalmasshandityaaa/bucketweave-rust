//! Answers that are not about the object that the catalog knows, and bodies that lie.

use super::support::*;
use crate::domain::limits::Op;
use crate::*;

fn change(store: &Memory, content: &str) {
    for object in store.objects.lock().unwrap().values_mut() {
        object.bytes = content.to_owned().into();
    }
}

#[tokio::test]
async fn an_object_that_was_changed_upstream_is_never_mixed_or_cut() {
    let world = World::new(1, memory_db());
    let client = world.open().await;
    put(&client, "k", "0123456789").await;
    // Other bytes of the same length, more bytes, and fewer.
    for content in ["9876543210", "0123456789+", "01234"] {
        change(&world.stores[0], content);
        for range in [None, Some(ByteRange::Inclusive(0, 2))] {
            let options = GetOptions { range, ..GetOptions::default() };
            assert_eq!(code(client.get("k", options).await), Code::Integrity, "{content} {range:?}");
        }
        assert_eq!(code(client.verify("k").await), Code::Integrity, "{content}");
    }
    world.stores[0].objects.lock().unwrap().clear();
    let error = client.verify("k").await.unwrap_err();
    assert_eq!((error.code(), error.cause()), (Code::RouteUnavailable, Some(Class::Missing)));

    let mut world = World::new(2, memory_db());
    world.config = world.config.copies(2, 2);
    let client = world.open().await;
    put(&client, "k", "0123456789").await;
    change(&world.stores[0], "9876543210");
    assert_eq!(read(&client, "k").await.as_deref(), Some("0123456789"));
}

#[tokio::test]
async fn a_range_of_everything_is_a_whole_read() {
    let mut world = World::new(1, memory_db());
    world.config = world.config.cache(100, 100);
    let client = world.open().await;
    put(&client, "k", "0123456789").await;
    for range in [ByteRange::Inclusive(0, 9), ByteRange::From(0), ByteRange::Suffix(10)] {
        world.stores[0].fail(Op::Get, Fault::Corrupt);
        let options = GetOptions { range: Some(range), ..GetOptions::default() };
        let object = client.get("k", options).await.unwrap();
        assert_eq!(code(object.body.bytes().await), Code::Integrity, "{range:?}");
        assert_eq!(client.cache_stats().unwrap().entries, 0);
    }
    assert_eq!(read(&client, "k").await.as_deref(), Some("0123456789"));
}

#[tokio::test]
async fn one_404_does_not_make_a_copy_missing() {
    let mut world = World::new(2, memory_db());
    world.config = world.config.copies(2, 2);
    let client = world.open().await;
    put(&client, "k", "body").await;
    let healthy = || async { client.replicas().list("k").await.unwrap().iter().all(|copy| copy.state == "healthy") };
    // The object is there; the bucket is not there; nobody can say.
    world.stores[0].fail(Op::Get, Fault::Answer(404, None, None));
    assert_eq!(read(&client, "k").await.as_deref(), Some("body"));
    assert!(healthy().await);
    world.stores[0].fail(Op::Get, Fault::Answer(404, Some("NoSuchBucket"), None));
    let heads = world.stores[0].count(Op::Head);
    assert_eq!(read(&client, "k").await.as_deref(), Some("body"));
    assert!(healthy().await);
    world.stores[0].fail(Op::Get, Fault::Answer(404, Some("NoSuchBucket"), None));
    let checks = client.scrub().verify("k").await.unwrap();
    assert!(checks.iter().any(|check| check.outcome == "unreachable") && healthy().await, "{checks:?}");
    assert_eq!(world.stores[0].count(Op::Head), heads);
    world.stores[0].objects.lock().unwrap().clear();
    for _ in 0..3 {
        world.stores[0].fail(Op::Head, Fault::Refuse);
    }
    assert_eq!(read(&client, "k").await.as_deref(), Some("body"));
    assert!(healthy().await);
    world.clock.advance(60_000);
    assert_eq!(read(&client, "k").await.as_deref(), Some("body"));
    assert!(!healthy().await);
    check_usage(&client).await;
}

/// The provider has all the bytes it was told about, and the source goes on.
#[tokio::test]
async fn a_body_that_is_longer_than_declared_is_not_stored() {
    let world = World::new(1, memory_db());
    let client = world.open().await;
    let long = || {
        let more = futures_util::stream::once(async {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            Ok("more".into())
        });
        Body::stream(4, futures_util::StreamExt::chain(futures_util::stream::iter([Ok("body".into())]), more))
    };
    assert_eq!(code(client.put("k", long(), PutOptions::default()).await), Code::Integrity);
    let options = MultipartOptions { size: 4, ..MultipartOptions::default() };
    let id = client.uploads().begin("k", options).await.unwrap().upload_id;
    assert_eq!(code(client.uploads().upload_part(&id, 1, long(), None).await), Code::Integrity);
    assert!(!client.exists("k").await.unwrap());
    client.uploads().abort(&id, None).await.unwrap();
    world.settle(&client).await;
    assert!(world.stores[0].keys().is_empty());
    check_usage(&client).await;
}

struct No;

impl ports::ContentPolicy for No {
    fn check<'a>(
        &'a self,
        _: &'a ports::ContentCandidate,
    ) -> ports::BoxFuture<'a, std::result::Result<bool, NativeError>> {
        Box::pin(std::future::ready(Ok(false)))
    }
}

/// A PUT without an answer may land after the one that was answered.
#[tokio::test]
async fn a_late_write_to_a_refused_object_is_deleted_as_well() {
    let mut world = World::new(1, memory_db());
    world.config = world.config.content_policy(No);
    let client = world.open().await;
    world.stores[0].fail(Op::Put, Fault::Broken);
    assert_eq!(code(client.put("k", "body", PutOptions::default()).await), Code::ContentRejected);
    client.cleanup(MaintenanceOptions::default()).await.unwrap();
    let key = world.stores[0].log.lock().unwrap()[0].1.clone();
    world.stores[0].place(&key, "body");
    world.settle(&client).await;
    assert!(world.stores[0].keys().is_empty());
    check_usage(&client).await;
}

#[tokio::test]
async fn the_time_of_the_server_is_the_time() {
    on_every_database("time", |database| async move {
        let world = World::new(1, database);
        let client = world.open().await;
        if let Some(server) = client.engine().db.server_time().await.unwrap() {
            let here = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as i64;
            assert!((server - here).abs() < 60_000, "{server} {here}");
        }
        client.close().await;
    })
    .await;
}

#[tokio::test]
async fn copies_of_a_source_that_changes_are_not_mixed() {
    for min_writes in [1, 2] {
        let mut world = World::new(2, memory_db());
        world.config = world.config.copies(2, min_writes).allow_deferred(min_writes == 1);
        let client = world.open().await;
        let count = std::sync::atomic::AtomicU8::new(b'0');
        let body = Body::factory(4, move || {
            let digit = count.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            std::future::ready(Ok(futures_util::stream::iter([Ok(vec![digit; 4].into())])))
        });
        assert_eq!(code(client.put("k", body, PutOptions::default()).await), Code::Integrity);
        assert!(!client.exists("k").await.unwrap());
        world.settle(&client).await;
        assert!(world.stores.iter().all(|store| store.keys().is_empty()));
        check_usage(&client).await;
    }
}

#[tokio::test]
async fn a_missing_bucket_confirms_no_deletion() {
    for versioned in [false, true] {
        let world = World::with(vec![provider("a").capability("versionedBucket", versioned)], memory_db());
        let client = world.open().await;
        put(&client, "k", "body").await;
        let op = if versioned { Op::List } else { Op::Delete };
        world.stores[0].fail(op, Fault::Answer(404, Some("NoSuchBucket"), None));
        assert_eq!(client.delete("k", None).await.unwrap().physical, "pending");
        let bytes = "SELECT committed FROM bucketweave_usage WHERE metric = 'bytes'";
        assert_eq!(ints(&client.engine().db, bytes).await, [4]);
        world.settle(&client).await;
        assert_eq!(ints(&client.engine().db, bytes).await, [0]);
        check_usage(&client).await;
    }
}

#[tokio::test]
async fn a_tombstone_stays_as_long_as_its_bytes() {
    let world = World::new(1, memory_db());
    let client = world.open().await;
    put(&client, "k", "body").await;
    let broken = || {
        for _ in 0..40 {
            world.stores[0].fail(Op::Delete, Fault::Broken);
        }
    };
    broken();
    assert_eq!(client.delete("k", None).await.unwrap().physical, "pending");
    for _ in 0..40 {
        world.clock.advance(DAY);
        broken();
        client.run_maintenance(MaintenanceOptions::default()).await.unwrap();
    }
    assert_eq!(client.locate("k").await.unwrap().revision, 2);
    world.stores[0].faults.lock().unwrap().clear();
    world.clock.advance(31 * DAY);
    world.settle(&client).await;
    world.settle(&client).await;
    assert_eq!(code(client.locate("k").await), Code::NotFound);
    check_usage(&client).await;
}
