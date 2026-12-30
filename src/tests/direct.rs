//! Direct uploads: what a ticket allows and what it never can.

use super::support::*;
use crate::domain::limits::Op;
use crate::*;
use std::time::Duration;

fn options(size: u64) -> PresignPutOptions {
    PresignPutOptions { size, content_type: Some("text/plain".into()), ..Default::default() }
}

#[tokio::test]
async fn only_the_announced_upload_is_published() {
    let world = World::new(1, memory_db());
    let client = world.open().await;
    let store = &world.stores[0];
    let ticket = client.presign_put("k", options(6)).await.unwrap();
    assert_eq!((ticket.expires_at, ticket.max_bytes), (T0 + 300_000, 6));
    assert_eq!(ticket.headers["x-amz-copy-source-if-match"], "\"bw-never\"");
    assert!(!client.exists("k").await.unwrap());

    world.stage(0, &ticket, "too long");
    let error = client.complete_upload(&ticket.upload_id, None).await.unwrap_err();
    assert_eq!(error.code(), Code::Integrity);
    let error = client.complete_upload(&ticket.upload_id, None).await.unwrap_err();
    assert_eq!(error.code(), Code::Conflict);
    check_usage(&client).await;

    let ticket = client.presign_put("k", options(6)).await.unwrap();
    world.stage(0, &ticket, "upload");
    let key = ticket.url.strip_prefix("memory://signed/").unwrap().to_owned();
    store.objects.lock().unwrap().get_mut(&key).unwrap().content_type = "text/html".into();
    let error = client.complete_upload(&ticket.upload_id, None).await.unwrap_err();
    assert_eq!(error.code(), Code::Integrity);

    let hash = crate::domain::json::sha256_hex("upload");
    for (content, code) in [("UPLOAD", Some(Code::Integrity)), ("upload", None)] {
        let wanted = PresignPutOptions { sha256: Some(hash.clone()), ..options(6) };
        let ticket = client.presign_put("k", wanted).await.unwrap();
        world.stage(0, &ticket, content);
        let result = client.complete_upload(&ticket.upload_id, None).await;
        // This store keeps no checksum: the copy was read and hashed.
        assert_eq!(result.err().map(|error| error.code()), code);
    }
    assert_eq!(store.count(Op::Get), 2);
    check_usage(&client).await;
    world.settle(&client).await;
    assert_eq!(store.keys().len(), 1, "only the published object is left");
    check_usage(&client).await;
}

#[tokio::test]
async fn an_upload_replaced_before_the_copy_is_checked_again() {
    let world = World::new(1, memory_db());
    let client = world.open().await;
    let store = &world.stores[0];
    // The ticket holder sends other bytes between HEAD and copy: once is fine.
    for rounds in [1, 2] {
        let ticket = client.presign_put("k", options(6)).await.unwrap();
        world.stage(0, &ticket, "first!");
        let holds: Vec<_> = (0..rounds)
            .map(|_| {
                let hold = std::sync::Arc::new(Hold::default());
                store.fail(Op::Copy, Fault::Hold(hold.clone()));
                hold
            })
            .collect();
        let complete = async { client.complete_upload(&ticket.upload_id, None).await };
        let replace = async {
            for (index, hold) in holds.iter().enumerate() {
                hold.reached.notified().await;
                world.stage(0, &ticket, &format!("other{index}"));
                hold.go_on.notify_one();
            }
        };
        let (result, ()) = tokio::join!(complete, replace);
        if rounds == 1 {
            result.unwrap();
            let object = client.get("k", GetOptions::default()).await.unwrap();
            assert_eq!(object.body.bytes().await.unwrap(), "other0");
        } else {
            assert_eq!(result.unwrap_err().code(), Code::Conflict);
            // The ticket is still good.
            client.complete_upload(&ticket.upload_id, None).await.unwrap();
        }
        check_usage(&client).await;
    }
}

#[tokio::test]
async fn a_ticket_ends() {
    let world = World::new(1, memory_db());
    let client = world.open().await;
    let short = PresignPutOptions { expires_in: Some(Duration::from_secs(10)), ..options(6) };
    let ticket = client.presign_put("k", short.clone()).await.unwrap();
    world.stage(0, &ticket, "upload");
    // A minute of grace for an upload that began in time.
    world.clock.advance(70_000);
    client.complete_upload(&ticket.upload_id, None).await.unwrap();
    let ticket = client.presign_put("k2", short.clone()).await.unwrap();
    world.stage(0, &ticket, "upload");
    world.clock.advance(70_001);
    for _ in 0..2 {
        let error = client.complete_upload(&ticket.upload_id, None).await.unwrap_err();
        assert_eq!(error.code(), Code::Expired);
    }
    // One that nobody asks about is ended by maintenance.
    let ticket = client.presign_put("k3", short).await.unwrap();
    world.stage(0, &ticket, "upload");
    world.clock.advance(70_001);
    client.run_maintenance(MaintenanceOptions::default()).await.unwrap();
    let status = client.transfer_status(&ticket.upload_id).await.unwrap();
    assert_eq!((status.state, status.last_error.as_deref()), ("expired", Some("EXPIRED")));
    check_usage(&client).await;
    world.settle(&client).await;
    assert_eq!(world.stores[0].keys().len(), 1);
    check_usage(&client).await;
}

#[tokio::test]
async fn an_upload_belongs_to_its_caller() {
    let world = World::new(1, memory_db());
    let client = world.open().await;
    let mine = PresignPutOptions { caller_scope: Some("user:7".into()), ..options(6) };
    let ticket = client.presign_put("k", mine).await.unwrap();
    world.stage(0, &ticket, "upload");
    let id = ticket.upload_id.as_str();
    for scope in [None, Some("user:8")] {
        assert_eq!(client.complete_upload(id, scope).await.unwrap_err().code(), Code::NotFound);
        assert_eq!(client.abort_upload(id, scope).await.unwrap_err().code(), Code::NotFound);
    }
    client.complete_upload(id, Some("user:7")).await.unwrap();
    let put = client.put("k2", "x", PutOptions::default()).await.unwrap();
    let error = client.complete_upload(&put.operation_id, None).await.unwrap_err();
    assert_eq!(error.code(), Code::NotFound, "not a direct upload");
}

#[tokio::test]
async fn a_target_must_be_able_to_copy_conditionally() {
    let world = World::with(vec![provider("a").capability("copyIfMatch", false)], memory_db());
    let client = world.open().await;
    let error = client.presign_put("k", options(6)).await.unwrap_err();
    assert_eq!(error.code(), Code::NoEligibleProvider);
    assert_eq!(error.reasons()["a"], "UNSUPPORTED_CAPABILITY");
    assert_eq!(error.context(), Some("missing capability copyIfMatch; use a streamed put"));
    client.put("k", "x", PutOptions::default()).await.unwrap();
}

#[tokio::test]
async fn the_same_token_signs_the_same_upload_again() {
    let world = World::new(1, memory_db());
    let client = world.open().await;
    let wanted = || PresignPutOptions { idempotency_token: Some("t".into()), ..options(6) };
    let first = client.presign_put("k", wanted()).await.unwrap();
    world.clock.advance(100_000);
    let again = client.presign_put("k", wanted()).await.unwrap();
    assert_eq!((&again.upload_id, again.expires_at), (&first.upload_id, first.expires_at));
    let other = PresignPutOptions { size: 7, ..wanted() };
    let error = client.presign_put("k", other).await.unwrap_err();
    assert_eq!(error.code(), Code::IdempotencyMismatch);
    world.stage(0, &again, "upload");
    client.complete_upload(&first.upload_id, None).await.unwrap();
    let error = client.presign_put("k", wanted()).await.unwrap_err();
    assert_eq!((error.code(), error.operation_id()), (Code::Conflict, Some(&*first.upload_id)));
    let late = PresignPutOptions { idempotency_token: Some("u".into()), ..options(6) };
    client.presign_put("k", late.clone()).await.unwrap();
    world.clock.advance(300_000);
    assert_eq!(client.presign_put("k", late).await.unwrap_err().code(), Code::Expired);
}

#[tokio::test]
async fn a_lost_copy_is_found_or_made_under_a_new_key() {
    let world = World::new(1, memory_db());
    let client = world.open().await;
    let store = &world.stores[0];
    for (fault, copies) in [(Fault::Lost, 1), (Fault::Broken, 2)] {
        let ticket = client.presign_put("k", options(6)).await.unwrap();
        world.stage(0, &ticket, "upload");
        let before = store.count(Op::Copy);
        store.fail(Op::Copy, fault);
        client.complete_upload(&ticket.upload_id, None).await.unwrap();
        assert_eq!(store.count(Op::Copy) - before, copies);
        check_usage(&client).await;
    }
    // When it stays broken the ticket is still good.
    let ticket = client.presign_put("k", options(6)).await.unwrap();
    world.stage(0, &ticket, "upload");
    store.fail(Op::Copy, Fault::Broken).fail(Op::Copy, Fault::Broken);
    let error = client.complete_upload(&ticket.upload_id, None).await.unwrap_err();
    assert_eq!(error.code(), Code::ProviderUnavailable);
    check_usage(&client).await;
    client.complete_upload(&ticket.upload_id, None).await.unwrap();
    let copies = store.log.lock().unwrap().clone();
    let mut copies: Vec<_> = copies.into_iter().filter(|(op, _)| *op == Op::Copy).collect();
    let count = copies.len();
    copies.sort_by(|a, b| a.1.cmp(&b.1));
    copies.dedup();
    assert_eq!(copies.len(), count, "no final key is written twice");
    world.settle(&client).await;
    assert_eq!(store.keys().len(), 1);
    check_usage(&client).await;
}

#[tokio::test]
async fn a_token_belongs_to_its_caller_and_finishes_what_arrived() {
    let world = World::new(1, memory_db());
    let client = world.open().await;
    let named = |scope: Option<&str>| PresignPutOptions {
        idempotency_token: Some("t".into()),
        caller_scope: scope.map(Into::into),
        ..options(6)
    };
    let ticket = client.presign_put("k", named(Some("me"))).await.unwrap();
    for other in [Some("you"), None] {
        assert_eq!(code(client.presign_put("k", named(other)).await), Code::IdempotencyMismatch);
    }
    assert_eq!(client.presign_put("k", named(Some("me"))).await.unwrap().upload_id, ticket.upload_id);
    world.stage(0, &ticket, "upload");
    crash(&client, "after-evidence", client.complete_upload(&ticket.upload_id, Some("me"))).await;
    world.clock.advance(LEASE);
    let error = client.presign_put("k", named(Some("me"))).await.unwrap_err();
    assert_eq!((error.code(), error.operation_id()), (Code::Conflict, Some(ticket.upload_id.as_str())));
    assert_eq!(read(&client, "k").await.as_deref(), Some("upload"));
    let session = |scope: &str| MultipartOptions {
        size: 5,
        idempotency_token: Some("m".into()),
        caller_scope: Some(scope.into()),
        ..MultipartOptions::default()
    };
    client.uploads().begin("m", session("me")).await.unwrap();
    assert_eq!(code(client.uploads().begin("m", session("you")).await), Code::IdempotencyMismatch);
    check_usage(&client).await;
}

/// Nobody knows how far a completion came that crashed, so all it may have sent is counted.
#[tokio::test]
async fn requests_of_a_crashed_completion_are_counted() {
    let limits = || vec![Limit::new(Metric::Requests, Window::None, 1 << 40)];
    let world = World::with(vec![provider("a").limits(limits())], memory_db());
    let client = world.open().await;
    let requests = "SELECT committed FROM bucketweave_usage WHERE metric = 'requests'";
    let ticket = client.presign_put("k", options(6)).await.unwrap();
    world.stage(0, &ticket, "upload");
    crash(&client, "after-upload", client.complete_upload(&ticket.upload_id, None)).await;
    world.clock.advance(LEASE);
    client.complete_upload(&ticket.upload_id, None).await.unwrap();
    check_usage(&client).await;
    // The upload of the client is one more that the store does not log here.
    let sent = world.stores[0].log.lock().unwrap().len() as i64 + 1;
    let counted = ints(&client.engine().db, requests).await[0];
    assert!(counted >= sent, "{counted} of {sent}");
    let id = client.uploads().begin("m", MultipartOptions { size: 4, ..Default::default() }).await.unwrap().upload_id;
    client.uploads().upload_part(&id, 1, "body", None).await.unwrap();
    crash(&client, "after-upload", client.uploads().complete(&id, None)).await;
    world.clock.advance(LEASE);
    client.uploads().complete(&id, None).await.unwrap();
    check_usage(&client).await;
    let more = world.stores[0].log.lock().unwrap().len() as i64 + 1 - sent;
    let counted = ints(&client.engine().db, requests).await[0] - counted;
    assert!(counted >= more, "{counted} of {more}");
}

#[tokio::test]
async fn a_full_group_ends_a_ticket_that_needs_another_copy() {
    // Room for the upload and one copy, not for a second one.
    let limits = vec![Limit::new(Metric::Bytes, Window::None, 12)];
    let world = World::with(vec![provider("a").limits(limits)], memory_db());
    let client = world.open().await;
    let ticket = client.presign_put("k", options(6)).await.unwrap();
    world.stage(0, &ticket, "upload");
    world.stores[0].fail(Op::Copy, Fault::Broken);
    let error = client.complete_upload(&ticket.upload_id, None).await.unwrap_err();
    assert_eq!(error.code(), Code::NoEligibleProvider);
    assert_eq!(client.transfer_status(&ticket.upload_id).await.unwrap().state, "rejected");
    check_usage(&client).await;
    world.settle(&client).await;
    assert!(world.stores[0].keys().is_empty());
    check_usage(&client).await;
}

#[tokio::test]
async fn preconditions_hold_until_the_end() {
    let world = World::new(1, memory_db());
    let client = world.open().await;
    let new = PresignPutOptions { if_absent: true, ..options(6) };
    let ticket = client.presign_put("k", new.clone()).await.unwrap();
    world.stage(0, &ticket, "upload");
    client.put("k", "faster", PutOptions::default()).await.unwrap();
    let error = client.complete_upload(&ticket.upload_id, None).await.unwrap_err();
    assert_eq!(error.code(), Code::Conflict);
    assert_eq!(client.presign_put("k", new).await.unwrap_err().code(), Code::Conflict);
    let object = client.get("k", GetOptions::default()).await.unwrap();
    assert_eq!(object.body.bytes().await.unwrap(), "faster");
    check_usage(&client).await;
}
