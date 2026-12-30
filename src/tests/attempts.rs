//! Retries, budgets, breakers and suspensions, with exact request counts.

use super::support::*;
use crate::domain::limits::Op;
use crate::ports::Clock;
use crate::*;
use bytes::Bytes;
use futures_util::{StreamExt, stream};
use std::sync::Arc;
use std::time::Duration;

fn answer(status: u16) -> Fault {
    Fault::Answer(status, None, None)
}

fn metered(id: &str) -> Provider {
    // Every request is counted, and PUT is class A.
    provider(id).limits(vec![
        Limit::new(Metric::Bytes, Window::None, 1000),
        Limit::new(Metric::Requests, Window::Day, 1000),
        Limit::new(Metric::Ingress, Window::Month, 1_000_000),
        Limit::new(Metric::Egress, Window::Rolling(7), 1_000_000),
    ])
}

async fn counted(client: &Client, group: &str, metric: &str) -> i64 {
    let report = client.usage().await.unwrap();
    let metric = report.groups.iter().find(|g| g.billing_group == group && g.metric == metric).unwrap();
    assert_eq!(metric.reserved, 0);
    metric.committed
}

#[tokio::test]
async fn requests_are_counted_as_they_were_sent() {
    let world = World::with(vec![metered("a"), metered("b")], memory_db());
    let client = world.open().await;
    // PUT, HEAD, PUT, HEAD at a, then one PUT at b.
    world.stores[0].fail(Op::Put, Fault::Broken).fail(Op::Put, Fault::Broken);
    let receipt = client.put("k", "12345", PutOptions::default()).await.unwrap();
    assert_eq!(receipt.provider_id, "b");
    assert_eq!(counted(&client, "a", "requests").await, 4);
    assert_eq!(counted(&client, "a", "ingress").await, 10);
    assert_eq!(counted(&client, "b", "requests").await, 1);
    assert_eq!(counted(&client, "b", "ingress").await, 5);
    // The PUTs at a may still arrive, so their space stays counted for an hour.
    assert_eq!(counted(&client, "a", "bytes").await, 5);
    check_usage(&client).await;
    client.get("k", GetOptions::default()).await.unwrap().body.bytes().await.unwrap();
    let part = GetOptions { range: Some(ByteRange::From(3)), ..Default::default() };
    client.get("k", part).await.unwrap().body.bytes().await.unwrap();
    assert_eq!(counted(&client, "b", "requests").await, 3);
    assert_eq!(counted(&client, "b", "egress").await, 7);
    client.cleanup(MaintenanceOptions::default()).await.unwrap();
    assert_eq!(counted(&client, "a", "bytes").await, 5, "a late write is possible");
    world.settle(&client).await;
    assert_eq!(counted(&client, "a", "bytes").await, 0);
    check_usage(&client).await;
}

#[tokio::test]
async fn the_budget_is_three_attempts_and_two_per_target() {
    let world = World::new(2, memory_db());
    let client = world.open().await;
    for store in &world.stores {
        for _ in 0..3 {
            store.fail(Op::Put, answer(500));
        }
    }
    let error = client.put("k", "x", PutOptions::default()).await.unwrap_err();
    assert_eq!((error.code(), error.cause()), (Code::ProviderUnavailable, Some(Class::Transient)));
    assert_eq!((world.stores[0].count(Op::Put), world.stores[1].count(Op::Put)), (2, 1));
    let status = client.transfer_status(error.operation_id().unwrap()).await.unwrap();
    assert_eq!((status.state, status.attempt), ("aborted", 2));
    assert_eq!(status.last_error.as_deref(), Some("PROVIDER_UNAVAILABLE"));
    check_usage(&client).await;
}

#[tokio::test]
async fn a_stream_is_not_read_twice() {
    let world = World::new(2, memory_db());
    let client = world.open().await;
    let once = || Body::stream(3, stream::iter([Ok(Bytes::from("abc"))]));
    world.stores[0].fail(Op::Put, answer(500));
    let error = client.put("k", once(), PutOptions::default()).await.unwrap_err();
    assert_eq!((error.code(), error.cause()), (Code::ReplayRequired, Some(Class::Transient)));
    assert_eq!(world.stores[1].count(Op::Put), 0);
    // A lost answer needs no second attempt.
    world.stores[0].fail(Op::Put, Fault::Lost);
    client.put("k", once(), PutOptions::default()).await.unwrap();
    let unknown = Body::stream(None, stream::iter([Ok(Bytes::from("abc"))]));
    let error = client.put("k", unknown, PutOptions::default()).await.unwrap_err();
    assert_eq!(error.code(), Code::LengthRequired);
    check_usage(&client).await;
}

#[tokio::test]
async fn a_broken_body_ends_the_operation() {
    let world = World::new(2, memory_db());
    let client = world.open().await;
    let parts = |parts: Vec<std::result::Result<Bytes, NativeError>>| stream::iter(parts);
    let ok = |text: &'static str| Ok(Bytes::from(text));
    for (size, body, code) in [
        (5, parts(vec![ok("abc")]), Code::Integrity),
        (2, parts(vec![ok("abc")]), Code::Integrity),
        (3, parts(vec![ok("abc"), ok("d")]), Code::Integrity),
        (0, parts(vec![ok("a")]), Code::Integrity),
        (9, parts(vec![ok("abc"), Err("disk failed".into())]), Code::ReplayRequired),
    ] {
        let error = client.put("k", Body::stream(size, body), PutOptions::default()).await;
        let error = error.unwrap_err();
        assert_eq!(error.code(), code, "{size}");
        if code == Code::ReplayRequired {
            assert_eq!(error.native().unwrap().to_string(), "disk failed");
            assert!(!format!("{error:?} {error}").contains("disk"));
        }
        check_usage(&client).await;
    }
    assert!(world.stores[0].keys().is_empty() && world.stores[1].keys().is_empty());
    let token = PutOptions { idempotency_token: Some("t".into()), ..Default::default() };
    let short = Body::stream(5, parts(vec![ok("abc")]));
    let error = client.put("k", short, token.clone()).await.unwrap_err();
    let status = client.transfer_status(error.operation_id().unwrap()).await.unwrap();
    assert_eq!(status.state, "retryable");
    let receipt = client.put("k", "abcde", token).await.unwrap();
    assert_eq!(receipt.operation_id, status.operation_id);
    check_usage(&client).await;
}

#[tokio::test]
async fn checksums_decide() {
    let world = World::new(1, memory_db());
    let client = world.open().await;
    let store = &world.stores[0];
    let with = |hash: &str| PutOptions { sha256: Some(hash.into()), ..Default::default() };
    let wrong = "0".repeat(64);
    let error = client.put("k", "abc", with(&wrong)).await.unwrap_err();
    assert_eq!(error.code(), Code::Integrity);
    assert_eq!(store.count(Op::Put), 1, "sending the same bytes again cannot help");
    let right = crate::domain::json::sha256_hex("abc");
    client.put("k", "abc", with(&right.to_uppercase())).await.unwrap();
    // Damaged on the way: the key is given up and the bytes are sent again.
    store.fail(Op::Put, Fault::Corrupt);
    let receipt = client.put("k2", "abc", with(&right)).await.unwrap();
    let status = client.transfer_status(&receipt.operation_id).await.unwrap();
    assert_eq!(status.attempt, 2);
    check_usage(&client).await;
    world.settle(&client).await;
    assert_eq!(store.keys().len(), 2);
    let bad = client.put("k", "abc", with("xyz")).await.unwrap_err();
    assert_eq!((bad.code(), bad.context()), (Code::InvalidArgument, Some("sha256")));
}

#[tokio::test]
async fn a_long_wait_fails_with_the_time() {
    let world = World::new(1, memory_db());
    let client = world.open().await;
    world.stores[0].fail(Op::Put, Fault::Answer(429, None, Some(3_600_000)));
    let error = client.put("k", "x", PutOptions::default()).await.unwrap_err();
    assert_eq!((error.code(), error.retry_after_ms()), (Code::Throttled, Some(3_600_000)));
    // The time is kept: nobody asks the provider before it is over.
    let error = client.put("k", "x", PutOptions::default()).await.unwrap_err();
    assert_eq!(error.reasons()["a"], "THROTTLED");
    world.clock.advance(3_600_001);
    client.put("k", "x", PutOptions::default()).await.unwrap();
    // A short one is waited for.
    world.stores[0].fail(Op::Put, Fault::Answer(429, None, Some(5000)));
    let before = world.clock.now_ms();
    client.put("k", "x", PutOptions::default()).await.unwrap();
    assert_eq!(world.clock.now_ms() - before, 5000);
    check_usage(&client).await;
}

#[tokio::test]
async fn a_quota_failure_stops_the_whole_group_everywhere() {
    let world = World::with(
        vec![provider("a").billing_group("acct"), provider("b").billing_group("acct"), provider("c")],
        memory_db(),
    );
    let client = world.open().await;
    world.stores[0].fail(Op::Put, answer(507));
    let receipt = client.put("k", "x", PutOptions::default()).await.unwrap();
    assert_eq!(receipt.provider_id, "c");
    assert_eq!(world.stores[1].count(Op::Put), 0);
    let rows = texts(
        &client.engine().db,
        "SELECT value FROM bucketweave_cursors WHERE namespace = '' AND name LIKE 'breaker:%'",
    )
    .await;
    assert_eq!(rows, [(T0 + 3_600_000).to_string(), (T0 + 3_600_000).to_string()]);
    let explained = client.explain_write("k2", ExplainOptions::default()).await.unwrap();
    let reasons: Vec<_> = explained.candidates.iter().map(|c| c.reason).collect();
    assert_eq!(reasons, ["SUSPENDED", "SUSPENDED", "FIRST_ELIGIBLE"]);
    let health = client.health(false).await.unwrap();
    assert_eq!(health[1].suspended_until, Some(T0 + 3_600_000));
    world.clock.advance(3_600_000);
    assert_eq!(client.put("k2", "x", PutOptions::default()).await.unwrap().provider_id, "a");
}

#[tokio::test]
async fn an_auth_failure_suspends_nothing() {
    let world = World::new(2, memory_db());
    let client = world.open().await;
    world.stores[0].fail(Op::Put, answer(403));
    let error = client.put("k", "x", PutOptions::default()).await.unwrap_err();
    assert_eq!((error.code(), error.provider_id()), (Code::ProviderAuth, Some("a")));
    assert_eq!(world.stores[1].count(Op::Put), 0);
    assert_eq!(client.put("k", "x", PutOptions::default()).await.unwrap().provider_id, "a");
}

#[tokio::test]
async fn a_breaker_opens_probes_and_closes() {
    let mut world = World::new(2, memory_db());
    world.config = world.config.retry(Retry { write_attempts: 1, ..Default::default() });
    let client = world.open().await;
    let store = &world.stores[0];
    for _ in 0..4 {
        store.fail(Op::Put, Fault::Refuse);
    }
    for _ in 0..3 {
        client.put("k", "x", PutOptions::default()).await.unwrap_err();
    }
    assert_eq!(client.health(false).await.unwrap()[0].breakers["write"], "open");
    assert_eq!(client.put("k1", "x", PutOptions::default()).await.unwrap().provider_id, "b");
    world.clock.advance(30_000);
    // One probe fails, and the others stay away for another period.
    client.put("k2", "x", PutOptions::default()).await.unwrap_err();
    assert_eq!(client.put("k3", "x", PutOptions::default()).await.unwrap().provider_id, "b");
    world.clock.advance(30_000);
    assert_eq!(client.put("k4", "x", PutOptions::default()).await.unwrap().provider_id, "a");
    assert_eq!(client.health(false).await.unwrap()[0].breakers["write"], "closed");
    assert_eq!(store.count(Op::Put), 5);
}

/// Bodies that cannot be stored, whatever the provider does.
fn wrong_bodies(size: u64) -> Vec<Body> {
    let body = |parts: Vec<std::result::Result<Bytes, NativeError>>| Body::stream(size, stream::iter(parts));
    vec![
        body(vec![Ok("a".into())]),
        body(vec![Ok(vec![b'x'; size as usize + 1].into())]),
        body(vec![Ok("a".into()), Err("disk failed".into())]),
        Body::stream(size, stream::pending()),
        Body::stream(size, stream::iter([Ok("a".into())]).chain(stream::pending())),
    ]
}

/// Whoever sends a wrong body, or none at all, does not close a provider for everybody else.
#[tokio::test]
async fn the_fault_of_a_caller_does_not_open_a_breaker() {
    const PART: u64 = 5 << 20;
    let idle = Timeouts { attempt_idle: Duration::from_millis(20), ..Default::default() };
    for copies in [1, 2] {
        for kind in 0..wrong_bodies(9).len() {
            let mut world = World::new(2, memory_db());
            world.config = world.config.timeouts(idle).copies(copies, copies);
            let client = world.open().await;
            let writes = async || client.health(false).await.unwrap()[0].breakers["write"];
            for _ in 0..3 {
                client.put("k", wrong_bodies(9).remove(kind), PutOptions::default()).await.unwrap_err();
            }
            assert_eq!(writes().await, "closed", "body {kind}, {copies} copies");
            if copies == 2 {
                continue;
            }
            let options = MultipartOptions { size: PART + 9, part_size: Some(PART), ..Default::default() };
            let id = client.uploads().begin("m", options).await.unwrap().upload_id;
            for _ in 0..3 {
                client.uploads().upload_part(&id, 2, wrong_bodies(9).remove(kind), None).await.unwrap_err();
            }
            assert_eq!(writes().await, "closed", "part {kind}");
        }
    }
}

/// The one request that an open breaker lets through is not used up by it either.
#[tokio::test]
async fn the_fault_of_a_caller_does_not_use_up_the_probe() {
    let mut world = World::new(1, memory_db());
    world.config = world.config.retry(Retry { write_attempts: 1, ..Default::default() });
    let client = world.open().await;
    let store = &world.stores[0];
    for _ in 0..3 {
        store.fail(Op::Put, Fault::Refuse);
        client.put("k", "x", PutOptions::default()).await.unwrap_err();
    }
    world.clock.advance(30_000);
    client.put("k", wrong_bodies(9).remove(0), PutOptions::default()).await.unwrap_err();
    let hold = Arc::new(Hold::default());
    store.fail(Op::Put, Fault::Hold(hold.clone()));
    tokio::select! {
        _ = client.put("k", "x", PutOptions::default()) => panic!("it did not wait"),
        () = hold.reached.notified() => {}
    }
    client.put("k", "x", PutOptions::default()).await.unwrap();
    assert_eq!(client.health(false).await.unwrap()[0].breakers["write"], "closed");
}

#[tokio::test]
async fn an_unknown_outcome_is_told_and_then_cleaned_up() {
    let world = World::new(2, memory_db());
    let client = world.open().await;
    let store = &world.stores[0];
    store.fail(Op::Put, Fault::Lost);
    for _ in 0..3 {
        store.fail(Op::Head, Fault::Refuse);
    }
    let token = PutOptions { idempotency_token: Some("t".into()), ..Default::default() };
    let error = client.put("k", "x", token.clone()).await.unwrap_err();
    assert!(error.uncertain() && error.code() == Code::Uncertain);
    let status = client.transfer_status(error.operation_id().unwrap()).await.unwrap();
    assert_eq!(status.state, "uncertain");
    check_usage(&client).await;
    // The same token may be used at once: the lease was given back.
    let receipt = client.put("k", "x", token).await.unwrap();
    assert_eq!(receipt.operation_id, status.operation_id);
    check_usage(&client).await;
    world.settle(&client).await;
    assert_eq!(store.keys().len(), 1);
}

#[tokio::test]
async fn the_deadline_ends_an_operation() {
    let mut world = World::new(1, memory_db());
    world.config = world.config.timeouts(Timeouts { operation: Duration::from_millis(60), ..Default::default() });
    let client = world.open().await;
    let hold = std::sync::Arc::new(Hold::default());
    world.stores[0].fail(Op::Put, Fault::Hold(hold));
    let error = client.put("k", "x", PutOptions::default()).await.unwrap_err();
    assert_eq!(error.code(), Code::Timeout);
    let status = client.transfer_status(error.operation_id().unwrap()).await.unwrap();
    assert_eq!((status.state, status.status), ("aborted", "cleanup-pending"));
    check_usage(&client).await;
}

#[tokio::test]
async fn reads_have_three_attempts_and_go_on_where_they_stopped() {
    let world = World::new(1, memory_db());
    let client = world.open().await;
    let store = &world.stores[0];
    client.put("k", "0123456789", PutOptions::default()).await.unwrap();
    let read = || async { client.get("k", GetOptions::default()).await?.body.bytes().await };
    store.fail(Op::Get, Fault::Lost).fail(Op::Get, Fault::Refuse);
    assert_eq!(read().await.unwrap(), "0123456789");
    assert_eq!(store.count(Op::Get), 3);
    for _ in 0..3 {
        store.fail(Op::Get, Fault::Lost);
    }
    let error = read().await.unwrap_err();
    assert_eq!(error.code(), Code::PartialRead);
    assert_eq!(error.bytes_delivered(), Some(5 + 2 + 1));
    store.fail(Op::Get, Fault::Corrupt);
    assert_eq!(read().await.unwrap_err().code(), Code::Integrity);
    store.fail(Op::Get, answer(403));
    assert_eq!(read().await.unwrap_err().code(), Code::ProviderAuth);
    store.objects.lock().unwrap().clear();
    let error = read().await.unwrap_err();
    assert_eq!((error.code(), error.cause()), (Code::RouteUnavailable, Some(Class::Missing)));
    assert!(client.exists("k").await.unwrap(), "the catalog decides");
    assert_eq!(client.verify("k").await.unwrap_err().code(), Code::RouteUnavailable);
}

#[tokio::test]
async fn a_failed_deletion_waits_longer_each_time() {
    let world = World::new(1, memory_db());
    let client = world.open().await;
    let store = &world.stores[0];
    client.put("k", "content", PutOptions::default()).await.unwrap();
    for _ in 0..3 {
        store.fail(Op::Delete, answer(403));
    }
    let receipt = client.delete("k", None).await.unwrap();
    assert_eq!(receipt.physical, "pending");
    let id = receipt.operation_id.unwrap();
    assert_eq!(client.transfer_status(&id).await.unwrap().last_error.unwrap(), "PROVIDER_AUTH");
    for wait in [30_000, 60_000] {
        world.clock.advance(wait - 1);
        let report = client.cleanup(MaintenanceOptions::default()).await.unwrap();
        assert_eq!((report.examined, report.due_later), (0, 1));
        world.clock.advance(1);
        let report = client.cleanup(MaintenanceOptions::default()).await.unwrap();
        assert_eq!((report.examined, report.failed), (1, 1));
        check_usage(&client).await;
    }
    world.clock.advance(120_000);
    let report = client.cleanup(MaintenanceOptions::default()).await.unwrap();
    assert_eq!((report.completed, report.bytes_freed), (1, 7));
    // A lost answer to DELETE is no success, but the object is gone the next time.
    client.put("k", "content", PutOptions::default()).await.unwrap();
    store.fail(Op::Delete, Fault::Lost);
    assert_eq!(client.delete("k", None).await.unwrap().physical, "pending");
    world.settle(&client).await;
    check_usage(&client).await;
}

#[tokio::test]
async fn a_slow_reader_is_not_cut_off() {
    let mut world = World::new(1, memory_db());
    world.config = world.config.timeouts(Timeouts { operation: Duration::from_millis(200), ..Default::default() });
    let client = world.open().await;
    client.put("k", "0123456789", PutOptions::default()).await.unwrap();
    world.stores[0].fail(Op::Get, Fault::Lost);
    let mut body = client.get("k", GetOptions::default()).await.unwrap().body;
    let first = body.next().await.unwrap().unwrap();
    // Longer than an operation may last; then the connection turns out to be broken.
    tokio::time::sleep(Duration::from_millis(250)).await;
    let rest = body.bytes().await.unwrap();
    assert_eq!([first, rest].concat(), b"0123456789");
}
