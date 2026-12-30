//! Uploads in parts.

use super::support::*;
use crate::domain::json::sha256_hex;
use crate::domain::limits::Op;
use crate::ports::ContentCandidate;
use crate::*;
use std::sync::atomic::{AtomicU32, Ordering};

const PART: usize = 5 << 20;
const SIZE: u64 = PART as u64 + 1000;

fn first() -> Vec<u8> {
    vec![b'a'; PART]
}

fn last() -> Vec<u8> {
    vec![b'b'; 1000]
}

fn both() -> Vec<u8> {
    [first(), last()].concat()
}

fn options() -> MultipartOptions {
    MultipartOptions { size: SIZE, part_size: Some(PART as u64), ..MultipartOptions::default() }
}

async fn filled(client: &Client, key: &str, options: MultipartOptions) -> String {
    let session = client.uploads().begin(key, options).await.unwrap();
    client.uploads().upload_part(&session.upload_id, 1, first(), None).await.unwrap();
    client.uploads().upload_part(&session.upload_id, 2, last(), None).await.unwrap();
    session.upload_id
}

async fn content(client: &Client, key: &str) -> Vec<u8> {
    client.get(key, GetOptions::default()).await.unwrap().body.bytes().await.unwrap().to_vec()
}

fn open_uploads(world: &World) -> usize {
    world.stores.iter().map(|store| store.uploads.lock().unwrap().len()).sum()
}

/// The provider got as many requests as were counted.
async fn check_requests(world: &World, client: &Client) {
    let counted = ints(
        &client.engine().db,
        "SELECT committed FROM bucketweave_usage WHERE metric = 'requests' AND window_id = ''",
    );
    assert_eq!(counted.await, [world.stores[0].log.lock().unwrap().len() as i64]);
}

fn limited(database: Database) -> World {
    World::with(vec![provider("a").limits(vec![Limit::new(Metric::Requests, Window::None, 1 << 40)])], database)
}

#[tokio::test]
async fn from_begin_to_object() {
    on_every_database("multipart", |database| async move {
        let world = limited(database);
        let client = world.open().await;
        put(&client, "k", "old").await;
        let wish = MultipartOptions {
            content_type: Some("video/mp4".into()),
            metadata: [("a".to_owned(), "b".to_owned())].into(),
            ..options()
        };
        let session = client.uploads().begin("k", wish).await.unwrap();
        assert_eq!((session.part_count, client.inspect().await.unwrap().features), (2, vec!["parts".to_owned()]));
        let id = &session.upload_id;
        client.uploads().upload_part(id, 2, last(), None).await.unwrap();
        client.uploads().upload_part(id, 1, vec![b'z'; PART], None).await.unwrap();
        let again = Body::stream(PART as u64, futures_util::stream::iter([Ok(first().into())]));
        let part = client.uploads().upload_part(id, 1, again, None).await.unwrap();
        assert_eq!(part.sha256, Some(sha256_hex(first())));
        assert_eq!(content(&client, "k").await, b"old");
        let parts = client.uploads().list_parts(id, None).await.unwrap();
        assert_eq!(
            parts.iter().map(|part| (part.part_number, part.uploaded)).collect::<Vec<_>>(),
            [(1, true), (2, true)]
        );
        check_usage(&client).await;
        let receipt = client.uploads().complete(id, None).await.unwrap();
        assert_eq!((receipt.revision, receipt.size), (2, SIZE));
        assert!(client.uploads().complete(id, None).await.unwrap().replayed);
        let info = client.head("k").await.unwrap();
        assert_eq!((info.content_type.as_str(), info.metadata["a"].as_str()), ("video/mp4", "b"));
        assert!(content(&client, "k").await == both());
        let gone = filled(&client, "gone", options()).await;
        client.uploads().abort(&gone, None).await.unwrap();
        check_usage(&client).await;
        world.settle(&client).await;
        assert_eq!((world.stores[0].keys().len(), open_uploads(&world)), (1, 0));
        check_usage(&client).await;
        client.close().await;
    })
    .await;
}

#[tokio::test]
async fn every_request_is_counted_once() {
    let world = limited(memory_db());
    let client = world.open().await;
    let id = filled(&client, "k", options()).await;
    client.uploads().upload_part(&id, 1, first(), None).await.unwrap();
    client.uploads().complete(&id, None).await.unwrap();
    check_requests(&world, &client).await;
    let id = filled(&client, "other", options()).await;
    client.uploads().abort(&id, None).await.unwrap();
    check_requests(&world, &client).await;
    world.stores[0].fail(Op::MultipartBegin, Fault::Answer(400, None, None));
    assert_eq!(code(client.uploads().begin("x", options()).await), Code::ProviderRejected);
    check_requests(&world, &client).await;
    check_usage(&client).await;
}

#[tokio::test]
async fn arguments() {
    let world = World::new(1, memory_db());
    let client = world.open().await;
    let begin = |size: u64, part_size: Option<u64>| {
        let client = client.clone();
        async move {
            client
                .uploads()
                .begin("k", MultipartOptions { size, part_size, ..Default::default() })
                .await
                .map_err(|e| e.code())
        }
    };
    let part = PART as u64;
    for (size, part_size) in [(SIZE, Some(part - 1)), (part * 10_001, Some(part))] {
        assert_eq!(begin(size, part_size).await.unwrap_err(), Code::InvalidArgument, "{size}");
    }
    assert_eq!(begin(5 << 40, None).await.unwrap().part_size, 525 << 20);
    // Nothing is one empty part.
    let empty = begin(0, None).await.unwrap();
    assert_eq!(empty.part_count, 1);
    assert_eq!(code(client.uploads().complete(&empty.upload_id, None).await), Code::NotUploaded);
    client.uploads().upload_part(&empty.upload_id, 1, "", None).await.unwrap();
    assert_eq!(client.uploads().complete(&empty.upload_id, None).await.unwrap().size, 0);
    assert_eq!(content(&client, "k").await, b"");
    let id = client.uploads().begin("k", options()).await.unwrap().upload_id;
    for (number, body) in [(0, "x"), (10_001, "x"), (1, "")] {
        assert_eq!(code(client.uploads().upload_part(&id, number, body, None).await), Code::InvalidArgument);
    }
    // The parts are what the session says and nothing else, however they come.
    let source = client.put("source", "x", PutOptions::default()).await.unwrap();
    for (number, size) in [(1, 1000), (1, PART + 1), (2, 999), (2, PART), (3, 1000)] {
        let uploaded = client.uploads().upload_part(&id, number, vec![b'x'; size], None).await;
        assert_eq!(code(uploaded), Code::InvalidArgument, "{number} {size}");
        let sized = SignPartOptions { size: Some(size as u64), ..Default::default() };
        let signed = client.uploads().sign_part(&id, number, sized, None).await;
        assert_eq!(code(signed), Code::InvalidArgument, "{number} {size}");
    }
    let copied = client.uploads().copy_part(&id, 2, &source.key, None, None).await;
    assert_eq!(code(copied), Code::InvalidArgument);
    assert_eq!(client.uploads().list_parts(&id, None).await.unwrap(), []);
    let short = Body::stream(1000, futures_util::stream::iter([Ok("short".into())]));
    assert_eq!(code(client.uploads().upload_part(&id, 2, short, None).await), Code::Integrity);
    assert_eq!(code(client.uploads().sign_part(&id, 3, Default::default(), None).await), Code::InvalidArgument);
    assert_eq!(code(client.uploads().list_parts(&"0".repeat(32), None).await), Code::NotFound);
}

#[tokio::test]
async fn a_part_is_signed_only_where_a_direct_upload_is_safe() {
    let world = World::with(vec![provider("a").capability("presignPut", false)], memory_db());
    let client = world.open().await;
    let id = client.uploads().begin("k", options()).await.unwrap().upload_id;
    let error = client.uploads().sign_part(&id, 1, Default::default(), None).await.unwrap_err();
    assert_eq!((error.code(), error.provider_id()), (Code::Unsupported, Some("a")));
    let hint = error.context().unwrap();
    assert!(hint.contains("presignPut") && hint.contains("upload_part"), "{hint}");
    client.uploads().upload_part(&id, 1, first(), None).await.unwrap();
}

#[tokio::test]
async fn what_complete_refuses() {
    let world = World::new(1, memory_db());
    let client = world.open().await;
    let id = client.uploads().begin("k", options()).await.unwrap().upload_id;
    let refused = || async {
        let error = client.uploads().complete(&id, None).await.unwrap_err();
        (error.code(), error.context().unwrap_or_default().to_owned())
    };
    let part = |number: u32, body: Vec<u8>| {
        let (client, id) = (client.clone(), id.clone());
        async move { client.uploads().upload_part(&id, number, body, None).await.unwrap() }
    };
    assert_eq!(refused().await.0, Code::NotUploaded);
    part(2, last()).await;
    assert_eq!(refused().await.0, Code::NotUploaded);
    client.uploads().sign_part(&id, 1, Default::default(), None).await.unwrap();
    assert_eq!(refused().await, (Code::NotUploaded, "part 1 is missing".to_owned()));
    assert_eq!(client.transfer_status(&id).await.unwrap().last_error, None);
    let stage = |number: u32, body: Vec<u8>| {
        world.stores[0].uploads.lock().unwrap().values_mut().next().unwrap().insert(number, body.into());
    };
    stage(1, b"small".to_vec());
    assert_eq!(refused().await, (Code::Integrity, "part 1 has another size than the session says".to_owned()));
    part(1, first()).await;
    stage(2, vec![b'c'; 1000]);
    assert!(refused().await.1.contains("part 2 was replaced"));
    part(2, last()).await;
    client.uploads().complete(&id, None).await.unwrap();
    assert!(content(&client, "k").await == both());
    check_usage(&client).await;
}

#[tokio::test]
async fn a_declared_hash() {
    let world = World::new(1, memory_db());
    let client = world.open().await;
    let good = sha256_hex(both());
    let id = filled(&client, "k", MultipartOptions { sha256: Some(good.clone()), ..options() }).await;
    client.uploads().complete(&id, None).await.unwrap();
    assert_eq!(client.head("k").await.unwrap().sha256, Some(good));
    let id = filled(&client, "bad", MultipartOptions { sha256: Some("0".repeat(64)), ..options() }).await;
    assert_eq!(code(client.uploads().complete(&id, None).await), Code::Integrity);
    client.uploads().abort(&id, None).await.unwrap();
    world.settle(&client).await;
    assert_eq!(world.stores[0].keys().len(), 1);
    check_usage(&client).await;
}

#[tokio::test]
async fn how_long_a_session_lives_and_its_token() {
    let world = World::new(1, memory_db());
    let client = world.open().await;
    assert_eq!(client.uploads().begin("k", options()).await.unwrap().expires_at, T0 + DAY);
    let long = MultipartOptions { expires_in: Some(std::time::Duration::from_secs(1 << 30)), ..options() };
    assert_eq!(client.uploads().begin("k", long).await.unwrap().expires_at, T0 + 7 * DAY);
    let named = || MultipartOptions { idempotency_token: Some("t".into()), ..options() };
    let session = client.uploads().begin("k", named()).await.unwrap();
    assert_eq!(client.uploads().begin("k", named()).await.unwrap(), session);
    assert_eq!(code(client.uploads().begin("other", named()).await), Code::IdempotencyMismatch);
    client.uploads().upload_part(&session.upload_id, 1, first(), None).await.unwrap();
    let (again, parts) = client.uploads().resume(&session.upload_id, None).await.unwrap();
    assert_eq!((again, parts.len()), (session.clone(), 1));
    client.uploads().upload_part(&session.upload_id, 2, last(), None).await.unwrap();
    client.uploads().complete(&session.upload_id, None).await.unwrap();
    assert_eq!(code(client.uploads().begin("k", named()).await), Code::Conflict);
    // Another caller cannot even see it.
    let mine = MultipartOptions { caller_scope: Some("me".into()), size: 5, ..MultipartOptions::default() };
    let id = client.uploads().begin("m", mine).await.unwrap().upload_id;
    for scope in [None, Some("you")] {
        assert_eq!(code(client.uploads().list_parts(&id, scope).await), Code::NotFound);
        assert_eq!(code(client.uploads().complete(&id, scope).await), Code::NotFound);
        assert_eq!(code(client.uploads().abort(&id, scope).await), Code::NotFound);
    }
    client.uploads().upload_part(&id, 1, "12345", Some("me")).await.unwrap();
    client.uploads().complete(&id, Some("me")).await.unwrap();
    check_usage(&client).await;
}

#[tokio::test]
async fn abort_and_an_abort_without_an_answer() {
    let world = World::new(1, memory_db());
    let client = world.open().await;
    let id = filled(&client, "k", options()).await;
    for _ in 0..2 {
        client.uploads().abort(&id, None).await.unwrap();
    }
    assert_eq!((open_uploads(&world), client.transfer_status(&id).await.unwrap().state), (0, "aborted"));
    assert_eq!(code(client.uploads().complete(&id, None).await), Code::Conflict);
    assert_eq!(code(client.uploads().upload_part(&id, 1, first(), None).await), Code::Conflict);
    let id = filled(&client, "k", options()).await;
    world.stores[0].fail(Op::MultipartAbort, Fault::Refuse);
    client.uploads().abort(&id, None).await.unwrap();
    assert_eq!((open_uploads(&world), code(client.uploads().complete(&id, None).await)), (1, Code::Conflict));
    check_usage(&client).await;
    let bytes = "SELECT committed FROM bucketweave_usage WHERE metric = 'bytes'";
    assert_eq!(ints(&client.engine().db, bytes).await, [SIZE as i64]);
    world.settle(&client).await;
    assert_eq!((open_uploads(&world), ints(&client.engine().db, bytes).await), (0, vec![0]));
    check_usage(&client).await;
}

#[tokio::test]
async fn a_cleanup_row_of_another_engine_ends_the_session() {
    let world = World::new(1, memory_db());
    let client = world.open().await;
    put(&client, "k", "body").await;
    crash(&client, "after-delete", client.delete("k", None)).await;
    let key = world.stores[0].keys().remove(0);
    world.stores[0].uploads.lock().unwrap().insert((key, "theirs".into()), [(1, "part".into())].into());
    execute(&client.engine().db, "UPDATE bucketweave_transfers SET remote_upload_id = 'theirs' WHERE kind = 'cleanup'")
        .await;
    assert_eq!(client.cleanup(MaintenanceOptions::default()).await.unwrap().completed, 1);
    assert_eq!((open_uploads(&world), world.stores[0].keys().len()), (0, 0));
    check_usage(&client).await;
}

#[tokio::test]
async fn crashes() {
    for (point, published) in [
        ("after-admission", false),
        ("after-create", false),
        ("after-upload", true),
        ("after-evidence", true),
        ("after-publication", true),
    ] {
        let early = !published;
        let world = World::new(1, memory_db());
        let client = world.open().await;
        let mut id = String::new();
        if early {
            crash(&client, point, client.uploads().begin("k", options())).await;
        } else {
            id = filled(&client, "k", options()).await;
            crash(&client, point, client.uploads().complete(&id, None)).await;
        }
        check_usage(&client).await;
        world.clock.advance(LEASE);
        client.run_maintenance(MaintenanceOptions::default()).await.unwrap();
        if early {
            assert_eq!(open_uploads(&world), 0, "{point}");
        } else {
            assert_eq!(client.uploads().complete(&id, None).await.unwrap().size, SIZE, "{point}");
            assert!(content(&client, "k").await == both());
        }
        world.settle(&client).await;
        assert_eq!(world.stores[0].keys().len(), usize::from(published), "{point}");
        check_usage(&client).await;
    }
}

#[tokio::test]
async fn a_forgotten_session_ends() {
    for completed in [false, true] {
        let world = World::new(1, memory_db());
        let client = world.open().await;
        let id = filled(&client, "k", options()).await;
        if completed {
            crash(&client, "after-upload", client.uploads().complete(&id, None)).await;
        }
        world.clock.advance(DAY + 60_000);
        client.run_maintenance(MaintenanceOptions::default()).await.unwrap();
        assert_eq!(code(client.uploads().complete(&id, None).await), Code::Expired);
        world.settle(&client).await;
        assert_eq!((open_uploads(&world), world.stores[0].keys().len()), (0, 0));
        check_usage(&client).await;
        world.clock.advance(8 * DAY);
        world.settle(&client).await;
        assert!(ints(&client.engine().db, "SELECT part_number FROM bucketweave_parts").await.is_empty());
    }
}

#[tokio::test]
async fn a_lost_answer_to_complete() {
    let world = World::new(1, memory_db());
    let client = world.open().await;
    let id = filled(&client, "k", options()).await;
    world.stores[0].fail(Op::MultipartComplete, Fault::Lost);
    assert_eq!(client.uploads().complete(&id, None).await.unwrap().size, SIZE);
    let id = filled(&client, "other", options()).await;
    world.stores[0].fail(Op::MultipartComplete, Fault::Broken);
    if let Err(error) = client.uploads().complete(&id, None).await {
        assert_eq!(error.code(), Code::ProviderUnavailable);
        client.uploads().complete(&id, None).await.unwrap();
    }
    assert!(content(&client, "other").await == both());
    world.settle(&client).await;
    world.check_no_orphans_but_open(&client).await;
    check_usage(&client).await;
}

struct Answers(AtomicU32);

impl ports::ContentPolicy for Answers {
    fn check<'a>(
        &'a self,
        candidate: &'a ContentCandidate,
    ) -> ports::BoxFuture<'a, std::result::Result<bool, NativeError>> {
        Box::pin(async move {
            let bytes = candidate.read().await?.bytes().await?;
            assert_eq!(bytes.len() as u64, SIZE);
            match self.0.fetch_add(1, Ordering::Relaxed) {
                0 => Err("away".into()),
                1 => Ok(true),
                _ => Ok(false),
            }
        })
    }
}

#[tokio::test]
async fn the_content_policy() {
    let mut world = World::new(1, memory_db());
    world.config = world.config.content_policy(Answers(AtomicU32::new(0)));
    let client = world.open().await;
    let id = filled(&client, "k", options()).await;
    assert_eq!(code(client.uploads().complete(&id, None).await), Code::ContentCheckFailed);
    assert_eq!(client.uploads().complete(&id, None).await.unwrap().size, SIZE);
    let id = filled(&client, "bad", options()).await;
    assert_eq!(code(client.uploads().complete(&id, None).await), Code::ContentRejected);
    world.settle(&client).await;
    assert_eq!(world.stores[0].keys().len(), 1);
    check_usage(&client).await;
}

#[tokio::test]
async fn a_part_from_another_object() {
    let world = World::new(1, memory_db());
    let client = world.open().await;
    client.put("source", [first(), b"rest".to_vec()].concat(), PutOptions::default()).await.unwrap();
    let id = client.uploads().begin("k", options()).await.unwrap().upload_id;
    let range = Some(ByteRange::Inclusive(0, PART as u64 - 1));
    client.uploads().copy_part(&id, 1, "source", range, None).await.unwrap();
    client.uploads().upload_part(&id, 2, last(), None).await.unwrap();
    client.uploads().complete(&id, None).await.unwrap();
    assert!(content(&client, "k").await == both());
    assert_eq!(code(client.uploads().copy_part(&id, 1, "source", range, None).await), Code::Conflict);
    check_usage(&client).await;
}

#[tokio::test]
async fn with_copies_and_versions() {
    let mut world = World::new(2, memory_db());
    world.config = world.config.copies(2, 2);
    let error = world.open().await.uploads().begin("k", options()).await.unwrap_err();
    assert!(error.code() == Code::Unsupported && error.context().unwrap().contains("deferred"), "{error}");
    let mut world = World::new(2, memory_db());
    world.config = world.config.copies(2, 1).allow_deferred(true);
    let client = world.open().await;
    client.versions().enable().await.unwrap();
    put(&client, "k", "old").await;
    let id = filled(&client, "k", options()).await;
    let receipt = client.uploads().complete(&id, None).await.unwrap();
    assert_eq!((receipt.copies, receipt.deferred), (1, 1));
    assert_eq!(client.versions().list("k", 10, None).await.unwrap().len(), 2);
    client.run_maintenance(MaintenanceOptions::default()).await.unwrap();
    assert_eq!(client.replicas().list("k").await.unwrap().len(), 2);
    world.settle(&client).await;
    world.check_no_orphans_but_open(&client).await;
    check_usage(&client).await;
}
