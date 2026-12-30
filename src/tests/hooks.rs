//! Authorizer, content policy, events, and secrets that must not leak through any of them.

use super::support::*;
use crate::domain::limits::Op;
use crate::ports::{AccessRequest, ContentCandidate, ContentPolicy};
use crate::*;
use futures_util::future::BoxFuture;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

fn direct() -> PresignPutOptions {
    PresignPutOptions { size: 6, ..Default::default() }
}

#[tokio::test]
async fn an_authorizer_sees_every_call_and_its_denial_tells_nothing() {
    let mut world = World::new(1, memory_db());
    let seen: Arc<Mutex<Vec<AccessRequest>>> = Arc::default();
    let log = seen.clone();
    world.config = world.config.authorizer(move |request: &AccessRequest| {
        log.lock().unwrap().push(request.clone());
        match request.principal.as_str() {
            "panic" => panic!("authorizer failed"),
            "reader" => request.action == "read",
            principal => principal == "admin",
        }
    });
    let nobody = world.open().await;
    let who = |name: &str| nobody.for_principal(name, BTreeMap::from([("ip".into(), "::1".into())]));
    let admin = who("admin");
    admin.put("k", "content", PutOptions::default()).await.unwrap();
    let ticket = admin.presign_put("up", direct()).await.unwrap();
    let denied = |error: Error| assert_eq!(error.code(), Code::AccessDenied);
    for client in [nobody.clone(), who("stranger"), who("panic")] {
        for key in ["k", "missing"] {
            denied(client.head(key).await.unwrap_err());
            denied(client.exists(key).await.unwrap_err());
            denied(client.get(key, GetOptions::default()).await.unwrap_err());
            denied(client.put(key, "x", PutOptions::default()).await.unwrap_err());
            denied(client.delete(key, None).await.unwrap_err());
            denied(client.presign_get(key, PresignGetOptions::default()).await.unwrap_err());
            denied(client.presign_put(key, direct()).await.unwrap_err());
            denied(client.locate(key).await.unwrap_err());
            denied(client.explain_read(key).await.unwrap_err());
            denied(client.explain_write(key, ExplainOptions::default()).await.unwrap_err());
        }
        for id in [ticket.upload_id.as_str(), "unknown"] {
            denied(client.complete_upload(id, None).await.unwrap_err());
            denied(client.abort_upload(id, None).await.unwrap_err());
            denied(client.transfer_status(id).await.unwrap_err());
        }
        denied(client.list(ListOptions::default()).await.unwrap_err());
        denied(client.usage().await.unwrap_err());
        denied(client.health(true).await.unwrap_err());
        denied(client.inspect().await.unwrap_err());
        denied(client.run_maintenance(MaintenanceOptions::default()).await.unwrap_err());
    }
    let reader = who("reader");
    assert_eq!(reader.head("missing").await.unwrap_err().code(), Code::NotFound);
    assert_eq!(reader.transfer_status("unknown").await.unwrap_err().code(), Code::NotFound);
    reader.head("k").await.unwrap();
    let seen = seen.lock().unwrap();
    let last = seen.last().unwrap();
    assert_eq!((last.action, last.key.as_deref()), ("read", Some("k")));
    assert_eq!(last.attributes["ip"], "::1");
    let complete = seen.iter().find(|r| r.action == "complete").unwrap();
    assert_eq!(complete.key.as_deref(), Some("up"), "asked with the key of the row");
}

#[tokio::test]
async fn permission_is_asked_again_before_publication() {
    let mut world = World::new(1, memory_db());
    let asked = Mutex::new(0);
    world.config = world.config.authorizer(move |_: &AccessRequest| {
        let mut asked = asked.lock().unwrap();
        *asked += 1;
        *asked == 1
    });
    let client = world.open().await.for_principal("p", BTreeMap::new());
    let error = client.put("k", "x", PutOptions::default()).await.unwrap_err();
    assert_eq!(error.code(), Code::AccessDenied);
    let db = &client.engine().db;
    assert_eq!(texts(db, "SELECT state FROM bucketweave_transfers WHERE kind = 'put'").await, ["rejected"]);
    assert!(ints(db, "SELECT revision FROM bucketweave_routes").await.is_empty());
    check_usage(&client).await;
}

/// Rejects content with a word in it, and fails for another word.
struct Scanner;

impl ContentPolicy for Scanner {
    fn check<'a>(&'a self, candidate: &'a ContentCandidate) -> BoxFuture<'a, std::result::Result<bool, NativeError>> {
        Box::pin(async move {
            let content = candidate.read().await?.bytes().await?;
            assert_eq!(content.len() as u64, candidate.size);
            assert_ne!(&content[..], b"panic!");
            if &content[..] == b"broken" {
                return Err("scanner is away".into());
            }
            Ok(&content[..] != b"virus!")
        })
    }
}

#[tokio::test]
async fn content_is_checked_before_it_is_visible() {
    let mut world = World::new(1, memory_db());
    world.config = world.config.content_policy(Scanner);
    let client = world.open().await;
    for (content, code) in
        [("virus!", Code::ContentRejected), ("broken", Code::ContentCheckFailed), ("panic!", Code::ContentCheckFailed)]
    {
        let error = client.put("k", content, PutOptions::default()).await.unwrap_err();
        assert_eq!(error.code(), code, "{content}");
        assert_eq!(error.retryable(), code == Code::ContentCheckFailed);
        let status = client.transfer_status(error.operation_id().unwrap()).await.unwrap();
        assert_eq!(status.state, "rejected");
        assert_eq!(status.last_error.as_deref(), Some(code.as_str()));

        let ticket = client.presign_put("k", direct()).await.unwrap();
        world.stage(0, &ticket, content);
        let error = client.complete_upload(&ticket.upload_id, None).await.unwrap_err();
        assert_eq!(error.code(), code, "{content}");
        let status = client.transfer_status(&ticket.upload_id).await.unwrap();
        let expected = if code == Code::ContentRejected { "rejected" } else { "issued" };
        assert_eq!(status.state, expected, "{content}");
        check_usage(&client).await;
        assert!(!client.exists("k").await.unwrap());
        if expected == "issued" {
            // The holder of the ticket can send something else.
            world.stage(0, &ticket, "clean.");
            client.complete_upload(&ticket.upload_id, None).await.unwrap();
            client.delete("k", None).await.unwrap();
            check_usage(&client).await;
        }
    }
    client.put("k", "clean.", PutOptions::default()).await.unwrap();
    world.settle(&client).await;
    assert_eq!(world.stores[0].keys().len(), 1);
    check_usage(&client).await;
}

#[tokio::test]
async fn events_tell_the_story_without_keys() {
    let mut world = World::with(
        vec![provider("a").limits(vec![Limit::new(Metric::Bytes, Window::None, 10).warn_percent(50)])],
        memory_db(),
    );
    let events: Arc<Mutex<Vec<Event>>> = Arc::default();
    let log = events.clone();
    world.config = world.config.on_event(move |event| {
        log.lock().unwrap().push(event.clone());
        panic!("a callback must not matter");
    });
    let client = world.open().await;
    client.put("secret/name", "12345", PutOptions::default()).await.unwrap();
    client.put("secret/name", "1", PutOptions::default()).await.unwrap();
    client.delete("secret/name", None).await.unwrap();
    client.run_maintenance(MaintenanceOptions::default()).await.unwrap();
    let events = events.lock().unwrap();
    let kinds: Vec<_> = events.iter().map(|e| e.kind).filter(|k| *k != "provider.attempt").collect();
    assert_eq!(
        kinds,
        ["quota.warning", "object.created", "object.replaced", "object.deleted", "maintenance.completed",]
    );
    assert_eq!(events.iter().find(|e| e.kind == "quota.warning").unwrap().outcome, "bytes");
    let created = events.iter().find(|e| e.kind == "object.created").unwrap();
    let json = serde_json::to_value(created).unwrap();
    assert_eq!((&json["v"], &json["bytes"], &json["revision"]), (&1.into(), &"5".into(), &"1".into()));
    assert_eq!(json["keyHash"], crate::domain::event::key_hash("test", "secret/name").as_str());
    assert!(!serde_json::to_string(&*events).unwrap().contains("secret"));
}

#[cfg(feature = "s3")]
#[tokio::test]
async fn secrets_stay_inside() {
    const CANARIES: [&str; 7] = [
        "CANARYACCESS",
        "canary-secret",
        "canary-token",
        "X-Amz-Signature",
        "X-Amz-Credential",
        "canary-password",
        "canary-content",
    ];
    let dir = TempDir::new("secrets");
    let events: Arc<Mutex<Vec<String>>> = Arc::default();
    let log = events.clone();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    // Answers everything with an error that repeats what it got.
    std::thread::spawn(move || {
        use std::io::{Read, Write};
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { return };
            let mut request = vec![0; 8192];
            let count = stream.read(&mut request).unwrap_or(0);
            let echo = String::from_utf8_lossy(&request[..count]).replace(['<', '&'], "_");
            let body = format!("<Error><Code>AccessDenied</Code><Message>{echo}</Message></Error>");
            let _ = write!(
                stream,
                "HTTP/1.1 403 Forbidden\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
        }
    });
    let credentials = Credentials::new("CANARYACCESS", "canary-secret").session_token("canary-token");
    let config = Config::new("test")
        .database(Database::Path(dir.0.join("routes.sqlite3")))
        .on_event(move |event| {
            log.lock().unwrap().push(format!("{event:?} {}", serde_json::to_string(event).unwrap()));
        })
        .provider(
            Provider::preset("a", "minio").endpoint(endpoint).bucket("b").credentials(credentials).allow_insecure(true),
        );
    let client = Client::open(config.clone()).await.unwrap();
    let mut shown = vec![
        format!("{config:?} {client:?}"),
        config.effective().unwrap().to_string(),
        format!("{:?}", Database::Url("postgres://u:canary-password@h/d".into())),
    ];
    let mut errors = vec![client.put("k", "canary-content", PutOptions::default()).await.unwrap_err()];
    let bad = Config::new("test")
        .database(Database::Url("postgres://u:canary-password@127.0.0.1:1/d".into()))
        .provider(Provider::disabled("a"));
    errors.push(Client::open(bad).await.unwrap_err());
    let ticket = client.presign_put("up", direct()).await.unwrap();
    assert!(ticket.url.contains("X-Amz-Signature"));
    shown.push(format!("{ticket:?}"));
    errors.push(client.complete_upload(&ticket.upload_id, None).await.unwrap_err());
    // A route to read from, made by hand.
    execute(
        &client.engine().db,
        "INSERT INTO bucketweave_routes SELECT 'test', 'k', 'live', 1, 'g', 'a', value, 'bw1/g/x', \
         NULL, 'managed', 1, 1, NULL, NULL, 't/t', '{}', '{}', NULL, 1, 'p', 0, 0 \
         FROM bucketweave_cursors WHERE name = 'meta:target:a'",
    )
    .await;
    errors.push(client.get("k", GetOptions::default()).await.unwrap_err());
    errors.push(client.verify("k").await.unwrap_err());
    let signed = client.presign_get("k", PresignGetOptions::default()).await.unwrap();
    assert!(signed.url.contains("X-Amz-Signature"));
    shown.push(format!("{signed:?}"));
    client.delete("k", None).await.unwrap();
    shown.push(format!("{:?}", client.health(true).await.unwrap()));
    for error in &errors {
        shown.push(format!("{error} {error:?} {error:#?} {}", serde_json::to_string(error).unwrap()));
        assert!(std::error::Error::source(error).is_none());
    }
    let native = format!("{:?}", errors[0].native().unwrap());
    assert!(native.contains("CANARYACCESS"), "the server repeats the request in its error");
    shown.extend(events.lock().unwrap().clone());
    for table in ["routes", "transfers", "usage", "cursors", "migrations"] {
        let db = &client.engine().db;
        let columns = format!("SELECT name FROM pragma_table_info('bucketweave_{table}')");
        for column in texts(db, &columns).await {
            let sql = format!("SELECT COALESCE(CAST({column} AS TEXT), '') FROM bucketweave_{table}");
            shown.extend(texts(db, &sql).await);
        }
    }
    for text in shown {
        for canary in CANARIES {
            assert!(!text.contains(canary), "{canary} in {text}");
        }
    }
}

#[tokio::test]
async fn an_object_can_be_read_by_its_conditions() {
    let world = World::new(1, memory_db());
    let client = world.open().await;
    let receipt = client.put("k", "x", PutOptions::default()).await.unwrap();
    let get = |options: GetOptions| {
        let client = client.clone();
        async move { client.get("k", options).await.map(|_| ()).map_err(|e| e.code()) }
    };
    let same = Some(receipt.generation.clone());
    let other = Some("0".repeat(32));
    let with = GetOptions::default;
    get(GetOptions { if_generation: same.clone(), ..with() }).await.unwrap();
    assert_eq!(get(GetOptions { if_generation: other.clone(), ..with() }).await, Err(Code::Conflict));
    assert_eq!(get(GetOptions { if_revision: Some(2), ..with() }).await, Err(Code::Conflict));
    assert_eq!(get(GetOptions { if_none_match_generation: same, ..with() }).await, Err(Code::NotModified));
    get(GetOptions { if_none_match_generation: other, ..with() }).await.unwrap();
    let range = Some(ByteRange::From(1));
    assert_eq!(get(GetOptions { range, ..with() }).await, Err(Code::InvalidRange));
    assert_eq!(world.stores[0].count(Op::Get), 2, "the rest was answered by the catalog");
    let bad =
        PresignGetOptions { response_content_disposition: Some("a\r\nSet-Cookie: x".into()), ..Default::default() };
    let error = client.presign_get("k", bad).await.unwrap_err();
    assert_eq!(error.context(), Some("responseContentDisposition"));
}

#[cfg(feature = "sqlite")]
struct Answer(&'static str);

#[cfg(feature = "sqlite")]
impl ContentPolicy for Answer {
    fn check<'a>(&'a self, _: &'a ContentCandidate) -> BoxFuture<'a, std::result::Result<bool, NativeError>> {
        let answer = if self.0 == "fail" { Err("away".into()) } else { Ok(self.0 == "allow") };
        Box::pin(std::future::ready(answer))
    }
}

/// Every case of the contract with a completion that stopped after its evidence.
#[cfg(feature = "sqlite")]
#[tokio::test]
async fn content_checks() {
    use super::vectors::{cases, str};
    for case in cases("content-checks.json") {
        let (name, input, expected) = (&case["name"], &case["input"], &case["expected"]);
        let world = World::new(1, memory_db());
        // A database in memory is shared by handing its pool on.
        let pool = sqlx::SqlitePool::connect_with("sqlite::memory:".parse().unwrap()).await.unwrap();
        let config = world.config.clone().database(Database::Sqlite(pool));
        let with = |policy: &'static str| config.clone().content_policy(Answer(policy));
        let first = if input["marked"] == true { with("allow") } else { config.clone() };
        let first = Client::open(first).await.unwrap();
        let kind = str(&input["kind"]);
        put(&first, "source", "source").await;
        let mut upload = String::new();
        if kind == "direct" {
            let ticket = first.presign_put("k", direct()).await.unwrap();
            world.stage(0, &ticket, "clean.");
            upload = ticket.upload_id;
        } else if kind == "multipart" {
            let options = MultipartOptions { size: 4, ..MultipartOptions::default() };
            upload = first.uploads().begin("k", options).await.unwrap().upload_id;
            first.uploads().upload_part(&upload, 1, "body", None).await.unwrap();
        }
        let run = |client: Client| {
            let upload = upload.clone();
            async move {
                let token = Some("t".to_owned());
                match kind {
                    "put" => {
                        let options = PutOptions { idempotency_token: token, ..PutOptions::default() };
                        client.put("k", "body", options).await
                    }
                    "copy" => {
                        let options = CopyOptions { idempotency_token: token, ..CopyOptions::default() };
                        client.copy("source", "k", options).await
                    }
                    "direct" => client.complete_upload(&upload, None).await,
                    _ => client.uploads().complete(&upload, None).await,
                }
            }
        };
        let is_open = input["state"] == "issued";
        if !is_open {
            crash(&first, "after-evidence", run(first.clone())).await;
            world.clock.advance(LEASE);
        }
        let second = match str(&input["policy"]) {
            "none" => config.clone(),
            "allow" => with("allow"),
            "deny" => with("deny"),
            _ => with("fail"),
        };
        let second = Client::open(second).await.unwrap();
        let sent = || world.stores[0].log.lock().unwrap().len();
        let before = sent();
        let done = run(second.clone()).await;
        assert!(expected["action"] != "refuse" || sent() == before, "{name}");
        assert_eq!(done.as_ref().err().map(|error| error.code().as_str()), expected["code"].as_str(), "{name}");
        let db = &second.engine().db;
        let row = "FROM bucketweave_transfers WHERE logical_key = 'k' AND kind <> 'cleanup'";
        let state = expected["state"].as_str().unwrap_or("committed");
        assert_eq!(texts(db, &format!("SELECT state {row}")).await, [state], "{name}");
        if let Some(next) = expected["nextInMs"].as_i64() {
            let now = second.engine().now();
            assert_eq!(ints(db, &format!("SELECT next_at {row}")).await, [now + next], "{name}");
            assert_eq!(ints(db, &format!("SELECT lease_until {row}")).await, [0], "{name}");
        }
        check_usage(&second).await;
    }
}

/// Whatever fails in between, the mark of the check stays.
#[tokio::test]
async fn the_mark_of_a_content_check_is_never_overwritten() {
    let dir = TempDir::new("mark");
    let world = World::new(1, Database::Path(dir.0.join("routes.sqlite3")));
    let plain = world.open().await;
    let checking = Client::open(world.config.clone().content_policy(Scanner)).await.unwrap();
    let ticket = checking.presign_put("k", direct()).await.unwrap().upload_id;
    let options = MultipartOptions { size: 4, ..MultipartOptions::default() };
    let session = checking.uploads().begin("m", options).await.unwrap().upload_id;
    let store = &world.stores[0];
    for (op, expected) in [(Op::List, Code::NotUploaded), (Op::List, Code::ProviderUnavailable)] {
        assert_eq!(code(checking.complete_upload(&ticket, None).await), Code::NotUploaded);
        assert_eq!(code(checking.uploads().complete(&session, None).await), expected);
        let sent = store.log.lock().unwrap().len();
        assert_eq!(code(plain.complete_upload(&ticket, None).await), Code::ContentCheckFailed);
        assert_eq!(code(plain.uploads().complete(&session, None).await), Code::ContentCheckFailed);
        assert_eq!(store.log.lock().unwrap().len(), sent, "refused before any request");
        checking.uploads().upload_part(&session, 1, "body", None).await.unwrap();
        for _ in 0..3 {
            store.fail(op, Fault::Broken);
        }
    }
    store.faults.lock().unwrap().clear();
    checking.uploads().complete(&session, None).await.unwrap();
    assert!(plain.uploads().complete(&session, None).await.unwrap().replayed);
    world.clock.advance(2 * DAY);
    assert_eq!(code(plain.complete_upload(&ticket, None).await), Code::Expired);
    check_usage(&plain).await;
}

/// What one process must check, another one without the policy does not publish.
#[tokio::test]
async fn content_that_must_be_checked_waits_for_a_client_that_can() {
    on_every_database("policy", |database| async move {
        let world = World::new(1, database);
        let plain = world.open().await;
        let checking = Client::open(world.config.clone().content_policy(Scanner)).await.unwrap();
        let token = || PutOptions { idempotency_token: Some("t".into()), ..PutOptions::default() };
        crash(&checking, "after-evidence", checking.put("virus", "virus!", token())).await;
        crash(&checking, "after-evidence", checking.put("clean", "clean", PutOptions::default())).await;
        let ticket = checking.presign_put("ticket", direct()).await.unwrap();
        world.stage(0, &ticket, "virus!");
        crash(&checking, "after-evidence", checking.complete_upload(&ticket.upload_id, None)).await;
        world.clock.advance(LEASE);
        for _ in 0..2 {
            let report = plain.run_maintenance(MaintenanceOptions::default()).await.unwrap();
            assert_eq!((report.remaining, report.completed, report.failed), (3, 0, 0));
            world.clock.advance(600_000);
        }
        assert_eq!(code(plain.put("virus", "virus!", token()).await), Code::ContentCheckFailed);
        assert_eq!(code(plain.complete_upload(&ticket.upload_id, None).await), Code::ContentCheckFailed);
        assert_eq!(code(plain.presign_get("clean", Default::default()).await), Code::NotFound);
        check_usage(&plain).await;
        // An upload that did not arrive yet is known from its ticket.
        let later = checking.presign_put("later", direct()).await.unwrap();
        world.stage(0, &later, "virus!");
        let id = checking.uploads().begin("parts", MultipartOptions { size: 4, ..Default::default() }).await.unwrap();
        plain.uploads().upload_part(&id.upload_id, 1, "body", None).await.unwrap();
        assert_eq!(code(plain.complete_upload(&later.upload_id, None).await), Code::ContentCheckFailed);
        assert_eq!(code(plain.uploads().complete(&id.upload_id, None).await), Code::ContentCheckFailed);
        for upload in [&later.upload_id, &id.upload_id] {
            assert_eq!(plain.transfer_status(upload).await.unwrap().state, "issued");
        }
        assert_eq!(code(checking.complete_upload(&later.upload_id, None).await), Code::ContentRejected);
        checking.uploads().complete(&id.upload_id, None).await.unwrap();
        plain.delete("parts", None).await.unwrap();
        world.clock.advance(600_000);
        checking.run_maintenance(MaintenanceOptions::default()).await.unwrap();
        for (key, there) in [("virus", false), ("ticket", false), ("clean", true)] {
            assert_eq!(plain.exists(key).await.unwrap(), there, "{key}");
        }
        let marks = "SELECT COUNT(*) FROM bucketweave_transfers WHERE state = 'committed' AND last_error IS NOT NULL";
        assert_eq!(ints(&plain.engine().db, marks).await, [0]);
        // Its own writes are not held up.
        put(&plain, "own", "virus!").await;
        world.settle(&checking).await;
        check_usage(&plain).await;
        assert_eq!(world.stores[0].keys().len(), 2);
        plain.close().await;
        checking.close().await;
    })
    .await;
}

/// Fails so many times, and never answers after that.
struct Moody(std::sync::atomic::AtomicU32);

impl ContentPolicy for Moody {
    fn check<'a>(&'a self, _: &'a ContentCandidate) -> BoxFuture<'a, std::result::Result<bool, NativeError>> {
        Box::pin(async move {
            match self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed) {
                0 => Err("away".into()),
                1 => Ok(true),
                _ => std::future::pending().await,
            }
        })
    }
}

#[tokio::test]
async fn a_scanner_that_fails_does_not_cost_the_upload() {
    let mut world = World::new(1, memory_db());
    let timeouts = Timeouts { operation: std::time::Duration::from_millis(400), ..Timeouts::default() };
    world.config = world.config.content_policy(Moody(Default::default())).timeouts(timeouts);
    let client = world.open().await;
    let ticket = client.presign_put("k", direct()).await.unwrap();
    world.stage(0, &ticket, "clean.");
    // The completion that goes on after a crash asks once, and the ticket stays good.
    crash(&client, "after-evidence", client.complete_upload(&ticket.upload_id, None)).await;
    world.clock.advance(31_000);
    assert_eq!(code(client.complete_upload(&ticket.upload_id, None).await), Code::ContentCheckFailed);
    assert_eq!(client.transfer_status(&ticket.upload_id).await.unwrap().state, "issued");
    client.complete_upload(&ticket.upload_id, None).await.unwrap();
    check_usage(&client).await;
    // One that never answers is bounded by the time of the operation.
    assert_eq!(code(client.put("k", "x", PutOptions::default()).await), Code::ContentCheckFailed);
    let ticket = client.presign_put("k", direct()).await.unwrap();
    world.stage(0, &ticket, "clean.");
    assert_eq!(code(client.complete_upload(&ticket.upload_id, None).await), Code::ContentCheckFailed);
    assert_eq!(client.transfer_status(&ticket.upload_id).await.unwrap().state, "issued");
    check_usage(&client).await;
}
