//! Against real S3 stores: SeaweedFS (A), RustFS (B) and MinIO (C).

use super::proxy::Proxy;
use super::support::*;
use crate::domain::names::random_id;
use crate::*;
use bytes::Bytes;
use futures_util::stream;
use serde_json::{Value, json};
use std::time::Duration;

/// An S3 store the environment names, with a prefix of its own.
pub(super) fn s3(id: &str, store: &str) -> Option<Provider> {
    s3_at(id, store, None, None)
}

pub(super) fn s3_at(id: &str, store: &str, endpoint: Option<&str>, bucket: Option<&str>) -> Option<Provider> {
    let get = |name: &str| env(&format!("BW_S3_{store}_{name}"));
    let preset = match store {
        "A" => "seaweedfs",
        "B" => "rustfs",
        _ => "minio",
    };
    let own = (get("ENDPOINT")?, get("BUCKET")?);
    Some(
        Provider::preset(id, preset)
            .endpoint(endpoint.unwrap_or(&own.0))
            .region(get("REGION")?)
            .bucket(bucket.unwrap_or(&own.1))
            .credentials(Credentials::new(get("ACCESS_KEY")?, get("SECRET_KEY")?))
            .managed_prefix(format!("rust/{}", random_id()))
            .allow_insecure(true),
    )
}

pub(super) struct Store {
    pub(super) client: Client,
    _dir: TempDir,
}

pub(super) async fn open(providers: Vec<Provider>, change: impl Fn(Config) -> Config) -> Store {
    let dir = TempDir::new("stores");
    let mut config = Config::new("test").database(Database::Path(dir.0.join("routes.sqlite3"))).random(Unit(0.0));
    for provider in providers {
        config = config.provider(provider);
    }
    Store { client: Client::open(change(config)).await.unwrap(), _dir: dir }
}

fn typed(content_type: &str) -> PutOptions {
    PutOptions { content_type: Some(content_type.into()), ..Default::default() }
}

/// A body in chunks of odd sizes that can be opened again.
fn chunks(content: &'static [u8], size: usize) -> Body {
    Body::factory(content.len() as u64, move || async move {
        let parts = content.chunks(size).map(|part| Ok(Bytes::from_static(part)));
        Ok(stream::iter(parts))
    })
}

#[tokio::test]
async fn round_trip_on_every_store() {
    for name in ["A", "B", "C"] {
        let Some(provider) = s3("main", name) else { return };
        let store = open(vec![provider], |config| config).await;
        let client = &store.client;
        let content: &'static [u8] =
            Box::leak((0..700_001_u32).map(|n| (n % 251) as u8).collect::<Vec<_>>().into_boxed_slice());
        let receipt = client.put("photos/cat é.bin", chunks(content, 100_003), typed("image/x-cat")).await.unwrap();
        let hash = crate::domain::json::sha256_hex(content);
        assert_eq!(receipt.sha256.as_deref(), Some(hash.as_str()), "{name}");
        let row = texts(&client.engine().db, "SELECT physical_key FROM bucketweave_routes").await;
        assert!(row[0].ends_with(&format!("/g/{}", receipt.generation)));
        check_usage(client).await;

        // The object as somebody without this library sees it.
        let options = PresignGetOptions {
            response_content_disposition: Some("attachment; filename=\"a b.bin\"".into()),
            ..Default::default()
        };
        let signed = client.presign_get("photos/cat é.bin", options).await.unwrap();
        let answer = reqwest::get(&signed.url).await.unwrap();
        assert_eq!(answer.status(), 200, "{name}");
        assert_eq!(answer.headers()["content-type"], "image/x-cat");
        assert_eq!(answer.headers()["content-disposition"], "attachment; filename=\"a b.bin\"");
        assert_eq!(answer.bytes().await.unwrap(), content);

        client.verify("photos/cat é.bin").await.unwrap();
        let object = client.get("photos/cat é.bin", GetOptions::default()).await.unwrap();
        assert_eq!(object.body.bytes().await.unwrap(), content);
        let range = GetOptions { range: Some(ByteRange::Inclusive(5, 9)), ..Default::default() };
        let object = client.get("photos/cat é.bin", range).await.unwrap();
        assert_eq!(object.body.bytes().await.unwrap(), content[5..10]);

        let empty = client.put("photos/cat é.bin", "", PutOptions::default()).await.unwrap();
        assert_eq!((empty.revision, empty.size), (2, 0));
        assert_eq!(reqwest::get(&signed.url).await.unwrap().status(), 404, "{name}: old copy");
        let gone = client.delete("photos/cat é.bin", None).await.unwrap();
        assert_eq!(gone.physical, "deleted", "{name}");
        check_usage(client).await;
    }
}

#[tokio::test]
async fn a_versioned_bucket_is_really_emptied() {
    for name in ["A", "B", "C"] {
        let Some(provider) = s3_at("main", name, None, Some("bw-versioned")) else { return };
        let provider = provider.capability("versionedBucket", true);
        let store = open(vec![provider], |config| config).await;
        let client = &store.client;
        let receipt = client.put("k", "one", PutOptions::default()).await.unwrap();
        let live = client.engine().current();
        let backend = live.backend(&live.snap.targets[0]).unwrap();
        let key = format!("{}/g/{}", live.snap.targets[0].managed_prefix, receipt.generation);
        let deleter = backend.deleter.as_ref().unwrap();
        assert_eq!(deleter.versions(&key).await.unwrap().len(), 1, "{name}");
        // A plain delete leaves a marker and the bytes; both have to go.
        deleter.delete(&key, None).await.unwrap();
        assert_eq!(deleter.versions(&key).await.unwrap().len(), 2, "{name}");
        assert_eq!(client.delete("k", None).await.unwrap().physical, "deleted");
        assert!(deleter.versions(&key).await.unwrap().is_empty(), "{name}");
        check_usage(client).await;
    }
}

fn header_names(url: &str) -> String {
    let start = url.find("X-Amz-SignedHeaders=").unwrap() + 20;
    let end = url[start..].find('&').map_or(url.len(), |at| start + at);
    url[start..end].replace("%3B", ";")
}

async fn send(ticket: &UploadTicket, body: &'static str, extra: &[(&str, &str)]) -> u16 {
    let mut request = reqwest::Client::new().put(&ticket.url).body(body);
    for (name, value) in &ticket.headers {
        request = request.header(name, value);
    }
    for (name, value) in extra {
        request = request.header(*name, *value);
    }
    request.send().await.unwrap().status().as_u16()
}

#[tokio::test]
async fn direct_upload_on_every_store() {
    for name in ["A", "B", "C"] {
        let Some(provider) = s3("main", name) else { return };
        let store = open(vec![provider], |config| config).await;
        let client = &store.client;
        let victim = client.put("secret", "hidden", PutOptions::default()).await.unwrap();
        let options = |sha256: Option<&str>| PresignPutOptions {
            size: 6,
            content_type: Some("text/plain".into()),
            sha256: sha256.map(Into::into),
            caller_scope: Some("user:7".into()),
            ..Default::default()
        };
        let hash = crate::domain::json::sha256_hex("upload");
        for sha256 in [None, Some(hash.as_str())] {
            let ticket = client.presign_put("up", options(sha256)).await.unwrap();
            let mut expected = vec!["content-length", "content-type", "host"];
            if sha256.is_some() {
                expected.push("x-amz-checksum-sha256");
            }
            if name == "C" {
                expected.push("x-amz-copy-source-if-match");
            }
            assert_eq!(header_names(&ticket.url), expected.join(";"), "{name}");
            for moved in ["x-amz-checksum", "x-amz-copy"] {
                assert!(!ticket.url.to_lowercase().contains(&format!("&{moved}")), "{name}");
            }

            let early = client.complete_upload(&ticket.upload_id, Some("user:7")).await;
            assert_eq!(early.unwrap_err().code(), Code::NotUploaded, "{name}");
            assert_eq!(send(&ticket, "longer than", &[]).await, 403, "{name}");
            // A copy of an object the key can read, instead of an upload.
            let source =
                format!("bw-a/{}/g/{}", client.engine().current().snap.targets[0].managed_prefix, victim.generation);
            let status = send(&ticket, "upload", &[("x-amz-copy-source", &source)]).await;
            assert!(status == 403 || status == 412, "{name}: {status}");
            assert_eq!(send(&ticket, "upload", &[]).await, 200, "{name}");
            let other = client.complete_upload(&ticket.upload_id, None).await;
            assert_eq!(other.unwrap_err().code(), Code::NotFound, "{name}");
            let done = client.complete_upload(&ticket.upload_id, Some("user:7")).await.unwrap();
            assert!(!done.replayed);
            if sha256.is_some() {
                assert_eq!(done.sha256.as_deref(), sha256, "{name}");
            }

            // The URL still works, but no longer for the published object.
            let status = send(&ticket, if sha256.is_some() { "upload" } else { "OTHER!" }, &[]);
            assert_eq!(status.await, 200, "{name}");
            let again = client.complete_upload(&ticket.upload_id, Some("user:7")).await.unwrap();
            assert!(again.replayed);
            assert_eq!(again.generation, done.generation);
            let object = client.get("up", GetOptions::default()).await.unwrap();
            assert_eq!(object.info.content_type, "text/plain");
            assert_eq!(object.body.bytes().await.unwrap(), "upload", "{name}");
            check_usage(client).await;
        }
    }
}

/// A fault proxy in front of a store.
async fn proxy(store: &str, rules: Value) -> Option<Proxy> {
    Some(Proxy::new(&env(&format!("BW_S3_{store}_ENDPOINT"))?, rules).await)
}

fn answer(method: &str, status: u16, code: &str, headers: Value) -> Value {
    let mut all = json!({ "Content-Type": "application/xml" });
    for (name, value) in headers.as_object().unwrap() {
        all[name] = value.clone();
    }
    json!({
        "method": method, "action": "respond", "status": status, "headers": all,
        "body": format!("<?xml version=\"1.0\"?><Error><Code>{code}</Code><Message>no</Message></Error>"),
    })
}

fn nth(mut rule: Value, nth: u32) -> Value {
    rule["nth"] = nth.into();
    rule
}

struct Expect {
    name: &'static str,
    rules: Vec<Value>,
    /// `None` when the write works in the end.
    code: Option<Code>,
    class: Option<Class>,
    /// PUT and HEAD requests at the first store.
    puts: usize,
    heads: usize,
    /// Whether the second store took the object.
    moved: bool,
}

/// Every row of the table in SPEC section 9, with the exact number of requests.
#[tokio::test]
async fn faults_of_a_store() {
    let none = || json!({});
    let drop = |method: &str| json!({ "method": method, "action": "drop" });
    let lost = json!({ "method": "PUT", "action": "drop-response" });
    let case = |name, rules, code, class, puts, heads, moved| Expect { name, rules, code, class, puts, heads, moved };
    use Code::*;
    let cases = vec![
        case("one lost answer is found by HEAD", vec![nth(lost, 1)], None, None, 1, 1, false),
        case("dropped before the store, then fine", vec![nth(drop("PUT"), 1)], None, None, 2, 1, false),
        case("dropped twice, then another store", vec![drop("PUT")], None, None, 2, 2, true),
        case(
            "no answer to PUT and HEAD",
            vec![drop("PUT"), drop("HEAD")],
            Some(Uncertain),
            Some(Class::Transient),
            1,
            3,
            false,
        ),
        case("503 once", vec![nth(answer("PUT", 503, "ServiceUnavailable", none()), 1)], None, None, 2, 1, false),
        case("500 always", vec![answer("PUT", 500, "InternalError", none())], None, None, 2, 2, true),
        case("slow down without a time", vec![nth(answer("PUT", 503, "SlowDown", none()), 1)], None, None, 2, 0, false),
        case(
            "429 with a time goes elsewhere",
            vec![nth(answer("PUT", 429, "TooManyRequests", json!({ "Retry-After": "7" })), 1)],
            None,
            None,
            1,
            0,
            true,
        ),
        case("error document in a 200", vec![nth(answer("PUT", 200, "SlowDown", none()), 1)], None, None, 2, 0, false),
        case(
            "quota goes to another billing group",
            vec![answer("PUT", 507, "XMinioStorageFull", none())],
            None,
            None,
            1,
            0,
            true,
        ),
        case(
            "access denied stops",
            vec![answer("PUT", 403, "AccessDenied", none())],
            Some(ProviderAuth),
            Some(Class::Auth),
            1,
            0,
            false,
        ),
        case(
            "a bad request stops",
            vec![answer("PUT", 400, "InvalidArgument", none())],
            Some(ProviderRejected),
            Some(Class::Invalid),
            1,
            0,
            false,
        ),
        case(
            "not implemented stops",
            vec![answer("PUT", 501, "NotImplemented", none())],
            Some(Unsupported),
            Some(Class::Invalid),
            1,
            0,
            false,
        ),
        case(
            "bad digest is sent again",
            vec![nth(answer("PUT", 400, "BadDigest", none()), 1)],
            None,
            None,
            2,
            0,
            false,
        ),
    ];
    for case in cases {
        for name in ["A", "B"] {
            let label = format!("{} on {name}", case.name);
            let Some(faults) = proxy(name, json!(case.rules)).await else { return };
            let first = s3_at("first", name, Some(&faults.url), None).unwrap();
            let second = s3("second", if name == "A" { "B" } else { "A" }).unwrap();
            let store = open(vec![first, second], |config| config).await;
            let client = &store.client;
            let result = client.put("k", "content", PutOptions::default()).await;
            match (&result, case.code) {
                (Ok(receipt), None) => {
                    let expected = if case.moved { "second" } else { "first" };
                    assert_eq!(receipt.provider_id, expected, "{label}");
                    let object = client.get("k", GetOptions::default()).await.unwrap();
                    assert_eq!(object.body.bytes().await.unwrap(), "content", "{label}");
                }
                (Err(error), Some(code)) => {
                    assert_eq!(error.code(), code, "{label}: {error:?}");
                    assert_eq!(error.cause(), case.class, "{label}");
                    assert!(error.operation_id().is_some(), "{label}");
                    assert!(!client.exists("k").await.unwrap(), "{label}");
                }
                (result, _) => panic!("{label}: {result:?}"),
            }
            let count = faults.count();
            let get = |method: &str| count.get(method).copied().unwrap_or(0);
            assert_eq!((get("PUT"), get("HEAD")), (case.puts, case.heads), "{label}: {count:?}");
            check_usage(client).await;
        }
    }
}

#[tokio::test]
async fn a_store_that_cannot_be_reached() {
    let Some(second) = s3("second", "B") else { return };
    // A port that was free a moment ago refuses connections.
    let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let dead = format!("http://127.0.0.1:{port}");
    let first = s3_at("first", "A", Some(&dead), None).unwrap();
    let store = open(vec![first, second], |config| config).await;
    let once = Body::stream(7, stream::iter([Ok(Bytes::from("content"))]));
    let receipt = store.client.put("k", once, PutOptions::default()).await.unwrap();
    // Nothing was read from the stream, so even that could go to the other store.
    assert_eq!(receipt.provider_id, "second");
    check_usage(&store.client).await;
}

#[allow(deprecated)] // The provider without post-quantum algorithms is enough here.
/// An HTTPS server with its own certificate that acknowledges every PUT of `x`.
async fn https_server() -> (String, Vec<u8>) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio_rustls::rustls;
    let made = rcgen::generate_simple_self_signed(["localhost".to_owned()]).unwrap();
    let key = rustls::pki_types::PrivateKeyDer::try_from(made.signing_key.serialize_der()).unwrap();
    let provider = std::sync::Arc::new(rustls::crypto::ring::default_provider());
    let config = rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![made.cert.der().clone()], key)
        .unwrap();
    let acceptor = tokio_rustls::TlsAcceptor::from(std::sync::Arc::new(config));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let Ok(mut stream) = acceptor.accept(stream).await else { continue };
            let mut seen = Vec::new();
            while !seen.ends_with(b"\r\n\r\nx") {
                let mut part = [0; 4096];
                match stream.read(&mut part).await {
                    Ok(0) | Err(_) => break,
                    Ok(count) => seen.extend_from_slice(&part[..count]),
                }
            }
            let answer = "HTTP/1.1 200 OK\r\nETag: \"9dd4e461268c8034f5c8564e155c67a6\"\r\n\
                          Content-Length: 0\r\nConnection: close\r\n\r\n";
            let _ = stream.write_all(answer.as_bytes()).await;
            let _ = stream.shutdown().await;
        }
    });
    (format!("https://localhost:{port}"), made.cert.pem().into_bytes())
}

#[tokio::test]
async fn an_untrusted_certificate_is_an_auth_failure() {
    let (endpoint, pem) = https_server().await;
    let provider = |pem: Option<Vec<u8>>| {
        let mut provider = Provider::preset("main", "seaweedfs")
            .endpoint(endpoint.as_str())
            .bucket("b")
            .credentials(Credentials::new("id", "secret"));
        provider.ca_certificate_pem = pem;
        provider
    };
    let store = open(vec![provider(None)], |config| config).await;
    let error = store.client.put("k", "x", PutOptions::default()).await.unwrap_err();
    assert_eq!((error.code(), error.cause()), (Code::ProviderAuth, Some(Class::Auth)));
    let store = open(vec![provider(Some(pem))], |config| config).await;
    store.client.put("k", "x", PutOptions::default()).await.unwrap();
}

#[tokio::test]
async fn faults_while_reading() {
    for name in ["A", "B"] {
        let content = "0123456789".repeat(20_000);
        let cut = json!({ "method": "GET", "nth": 1, "action": "truncate", "bytes": 1000 });
        let always = json!({ "method": "GET", "action": "truncate", "bytes": 1000 });
        let flip = json!({ "method": "GET", "action": "corrupt", "offset": 5 });
        let missing = answer("GET", 404, "NoSuchKey", json!({}));
        let busy = nth(answer("GET", 503, "SlowDown", json!({})), 1);
        for (rule, expected, gets) in [
            (cut, None, 2),
            (busy, None, 2),
            (always, Some((Code::PartialRead, Class::Transient)), 3),
            (flip, Some((Code::Integrity, Class::Integrity)), 1),
            (missing, Some((Code::RouteUnavailable, Class::Missing)), 1),
        ] {
            let Some(faults) = proxy(name, json!([rule])).await else { return };
            let provider = s3_at("main", name, Some(&faults.url), None).unwrap();
            let store = open(vec![provider], |config| config).await;
            let client = &store.client;
            client.put("k", content.clone(), PutOptions::default()).await.unwrap();
            let read = async { client.get("k", GetOptions::default()).await?.body.bytes().await };
            let result = read.await;
            match expected {
                None => assert_eq!(result.unwrap(), content, "{name} {rule}"),
                Some((code, class)) => {
                    let error = result.unwrap_err();
                    assert_eq!((error.code(), error.cause()), (code, Some(class)), "{rule}");
                    if code == Code::PartialRead {
                        assert_eq!(error.bytes_delivered(), Some(3000), "{name}");
                    }
                }
            }
            assert_eq!(faults.count()["GET"], gets, "{name} {rule}");
        }
    }
}

#[tokio::test]
async fn faults_while_completing_an_upload() {
    let upload = || PresignPutOptions { size: 6, content_type: Some("text/plain".into()), ..Default::default() };
    for name in ["A", "B"] {
        // The copy request is the only PUT that names a source, and goes to /g/.
        let copy = |action: Value| {
            let mut rule = action;
            rule["method"] = "PUT".into();
            rule["path"] = "/g/".into();
            rule
        };
        let lost = copy(json!({ "nth": 1, "action": "drop-response" }));
        let gone = copy(json!({ "nth": 1, "action": "drop" }));
        let hidden = copy(nth(answer("PUT", 200, "InternalError", json!({})), 1));
        for (label, rule, copies) in [("lost", lost, 1), ("gone", gone, 2), ("in 200", hidden, 2)] {
            let Some(faults) = proxy(name, json!([rule])).await else { return };
            let provider = s3_at("main", name, Some(&faults.url), None).unwrap();
            let store = open(vec![provider], |config| config).await;
            let client = &store.client;
            let ticket = client.presign_put("up", upload()).await.unwrap();
            assert_eq!(send(&ticket, "upload", &[]).await, 200);
            let done = client.complete_upload(&ticket.upload_id, None).await.unwrap();
            assert_eq!(done.size, 6);
            // One PUT is the upload itself.
            assert_eq!(faults.count()["PUT"], copies + 1, "{label} on {name}");
            let object = client.get("up", GetOptions::default()).await.unwrap();
            assert_eq!(object.body.bytes().await.unwrap(), "upload");
            check_usage(client).await;
        }
    }
}

#[tokio::test]
async fn memory_stays_bounded_while_streaming() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    /// Counts how much of the body exists at the same time.
    struct Tracked(Vec<u8>, Arc<AtomicUsize>);
    impl AsRef<[u8]> for Tracked {
        fn as_ref(&self) -> &[u8] {
            &self.0
        }
    }
    impl Drop for Tracked {
        fn drop(&mut self) {
            self.1.fetch_sub(self.0.len(), Ordering::SeqCst);
        }
    }
    let Some(provider) = s3("main", "A") else { return };
    let store = open(vec![provider], |config| config).await;
    let (now, most) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    const CHUNK: usize = 1 << 20;
    const COUNT: usize = 192;
    let body = {
        let (now, most) = (now.clone(), most.clone());
        Body::factory((CHUNK * COUNT) as u64, move || {
            let (now, most) = (now.clone(), most.clone());
            async move {
                Ok(stream::iter((0..COUNT).map(move |index| {
                    let held = now.fetch_add(CHUNK, Ordering::SeqCst) + CHUNK;
                    most.fetch_max(held, Ordering::SeqCst);
                    Ok(Bytes::from_owner(Tracked(vec![index as u8; CHUNK], now.clone())))
                })))
            }
        })
    };
    let receipt = store.client.put("big", body, PutOptions::default()).await.unwrap();
    assert_eq!(receipt.size, (CHUNK * COUNT) as u64);
    let most = most.load(Ordering::SeqCst);
    assert!(most <= 8 * CHUNK, "{most} bytes of the body were in memory");

    let mut object = store.client.get("big", GetOptions::default()).await.unwrap().body;
    let mut total = 0;
    let mut largest = 0;
    while let Some(chunk) = futures_util::StreamExt::next(&mut object).await {
        let chunk = chunk.unwrap();
        total += chunk.len();
        largest = largest.max(chunk.len());
    }
    assert_eq!(total, CHUNK * COUNT);
    assert!(largest <= 4 * CHUNK, "a chunk of {largest} bytes");
    store.client.delete("big", None).await.unwrap();
}

#[tokio::test]
async fn an_attempt_without_progress_ends() {
    let slow = json!({ "method": "PUT", "action": "delay", "delayMs": 20_000 });
    let Some(faults) = proxy("A", json!([slow])).await else { return };
    let provider = s3_at("main", "A", Some(&faults.url), None).unwrap();
    let store = open(vec![provider], |config| {
        config
            .timeouts(Timeouts { attempt_idle: Duration::from_millis(300), ..Default::default() })
            .retry(Retry { write_attempts: 1, ..Default::default() })
    })
    .await;
    let error = store.client.put("k", "x", PutOptions::default()).await.unwrap_err();
    assert_eq!(error.code(), Code::ProviderUnavailable, "{error:?}");
    check_usage(&store.client).await;
}
