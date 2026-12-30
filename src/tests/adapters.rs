//! Every built-in backend against a real store or an emulator: the same behavior behind the same ports.

use super::proxy::Proxy;
use super::stores::{Store, open, s3_at};
use super::support::*;
use crate::domain::names::random_id;
use crate::ports::*;
use crate::*;
use bytes::Bytes;
use futures_util::{StreamExt, stream};
use serde_json::json;
use std::result::Result;
use std::sync::Arc;

const KINDS: [&str; 6] = ["fs", "azblob", "gcs", "A", "B", "C"];

/// A provider of its own, in a bucket that exists or in the named one.
fn provider(kind: &str, folder: &TempDir, endpoint: Option<&str>, bucket: Option<&str>) -> Option<Provider> {
    let web = |id: &str, url: &str, own: &str, keys: Credentials| {
        Some(
            Provider::driver(id, id)
                .endpoint(endpoint.map_or_else(|| env(url), |given| Some(given.to_owned()))?)
                .bucket(bucket.map_or_else(|| env(own), |given| Some(given.to_owned()))?)
                .credentials(keys)
                .allow_insecure(true)
                .managed_prefix(format!("rust/{}", random_id())),
        )
    };
    match kind {
        "fs" => Some(Provider::driver("fs", "fs").endpoint(format!("file://{}/store", folder.0.display()))),
        "azblob" => {
            let keys = Credentials::new(env("BW_AZURE_ACCOUNT")?, env("BW_AZURE_KEY")?);
            web("azblob", "BW_AZURE_ENDPOINT", "BW_AZURE_CONTAINER", keys)
        }
        "gcs" => {
            // Made for these tests; the emulator accepts every key.
            let keys = Credentials::new("tester@bw.iam.gserviceaccount.com", include_str!("google-test-key.pem"));
            web("gcs", "BW_GCS_URL", "BW_GCS_BUCKET", keys)
        }
        store => s3_at("s3", store, endpoint, bucket),
    }
}

async fn backend(provider: Provider) -> (Store, Arc<Backend>, String) {
    let store = open(vec![provider], |config| config).await;
    let live = store.client.engine().current();
    let target = &live.snap.targets[0];
    let backend = live.backend(target).unwrap();
    let prefix = target.managed_prefix.clone();
    #[cfg(all(feature = "fs", unix))]
    if target.driver == "fs" {
        crate::fs::make_root(target).await;
    }
    (store, backend, prefix)
}

async fn put(backend: &Backend, key: &str, data: &[u8], content_type: &str) -> Result<Stored, ProviderError> {
    let chunks: Vec<_> = data.chunks(70_001).map(|chunk| Ok(Bytes::copy_from_slice(chunk))).collect();
    let body = stream::iter(chunks).boxed();
    let object = PutObject { key: key.into(), size: data.len() as u64, content_type: content_type.into(), body };
    backend.writer.as_ref().unwrap().put(object).await
}

async fn read(
    backend: &Backend,
    key: &str,
    version: Option<&str>,
    range: Option<(u64, u64)>,
) -> Result<Vec<u8>, ProviderError> {
    let mut opened = backend.reader.as_ref().unwrap().get(key, version, range).await?;
    let mut all = Vec::new();
    while let Some(chunk) = opened.body.next().await {
        all.extend_from_slice(&chunk?);
    }
    assert_eq!(all.len() as u64, opened.size);
    Ok(all)
}

async fn head(backend: &Backend, key: &str, version: Option<&str>) -> Option<ObjectHead> {
    backend.inspector.as_ref().unwrap().head(key, version).await.unwrap()
}

async fn delete(backend: &Backend, key: &str, version: Option<&str>) {
    backend.deleter.as_ref().unwrap().delete(key, version).await.unwrap();
}

async fn copy(backend: &Backend, from: &str, to: &str, if_match: &str, content_type: &str) -> Copied {
    let copy = CopyObject {
        from: from.into(),
        to: to.into(),
        if_match: if_match.into(),
        content_type: content_type.into(),
        replace_tags: false,
    };
    backend.copier.as_ref().unwrap().copy(copy).await.unwrap()
}

#[tokio::test]
async fn write_read_copy_delete() {
    for kind in KINDS {
        let folder = TempDir::new("adapters");
        let Some(provider) = provider(kind, &folder, None, None) else { continue };
        let (_store, backend, prefix) = backend(provider).await;
        let typed = |content_type: &str| (kind != "fs").then(|| content_type.to_owned());
        let data: Vec<u8> = (0..307_200_u32).map(|n| (n % 251) as u8).collect();
        let (one, two, empty) = (format!("{prefix}/g/one"), format!("{prefix}/g/two"), format!("{prefix}/g/empty"));
        let stored = put(&backend, &one, &data, "text/x-test").await.unwrap();
        let version = stored.version.as_deref();
        let found = head(&backend, &one, version).await.unwrap();
        assert_eq!((found.size, &found.etag), (data.len() as u64, &stored.etag), "{kind}");
        assert_eq!(found.content_type, typed("text/x-test"), "{kind}");
        assert_eq!(read(&backend, &one, version, None).await.unwrap(), data, "{kind}");
        assert_eq!(read(&backend, &one, version, Some((3, 300))).await.unwrap(), data[3..301], "{kind}");
        assert!(put(&backend, &empty, b"", "text/x-test").await.unwrap().etag.is_some());
        assert_eq!(head(&backend, &empty, None).await.unwrap().size, 0, "{kind}");

        let etag = stored.etag.as_deref().unwrap();
        let Copied::Done(copied) = copy(&backend, &one, &two, etag, "image/x-test").await else {
            panic!("{kind}: not copied")
        };
        let found = head(&backend, &two, copied.version.as_deref()).await.unwrap();
        assert_eq!((found.size, &found.etag), (data.len() as u64, &copied.etag), "{kind}");
        assert_eq!(found.content_type, typed("image/x-test"), "{kind}");
        assert_eq!(read(&backend, &two, None, None).await.unwrap(), data, "{kind}");
        let none = format!("{prefix}/g/none");
        // The Google emulator ignores ifSourceGenerationMatch.
        if kind != "gcs" {
            assert!(matches!(copy(&backend, &one, &none, "\"0\"", "a/b").await, Copied::SourceChanged), "{kind}");
        }
        assert!(matches!(copy(&backend, &none, &none, etag, "a/b").await, Copied::SourceChanged), "{kind}");
        assert!(head(&backend, &none, None).await.is_none(), "{kind}");

        for _ in 0..2 {
            delete(&backend, &one, version).await;
        }
        assert!(head(&backend, &one, version).await.is_none(), "{kind}");
        let gone = read(&backend, &one, None, None).await.unwrap_err();
        assert_eq!(gone.class(), Class::Missing, "{kind}");
        for key in [&two, &empty] {
            delete(&backend, key, None).await;
        }
    }
}

#[tokio::test]
async fn a_listing_goes_on_after_a_key() {
    for kind in KINDS {
        let folder = TempDir::new("adapters");
        let Some(provider) = provider(kind, &folder, None, None) else { continue };
        let (_store, backend, prefix) = backend(provider).await;
        let lister = backend.lister.as_ref().unwrap();
        let mut keys: Vec<_> =
            ["a/a", "a-b", "a/b", "a.b", "b", "Z", "c/d/e"].iter().map(|name| format!("{prefix}/l/{name}")).collect();
        keys.sort();
        let other = format!("{prefix}/other");
        for key in keys.iter().chain([&other]) {
            put(&backend, key, b"xy", "a/b").await.unwrap();
        }
        let below = format!("{prefix}/l/");
        for size in [1, 2, 100] {
            let mut found: Vec<String> = Vec::new();
            loop {
                let after = found.last().cloned().unwrap_or_default();
                let page = lister.list(&below, &after, size).await.unwrap();
                assert!(page.items.len() <= size as usize && page.items.iter().all(|item| item.size == 2), "{kind}");
                found.extend(page.items.into_iter().map(|item| item.key));
                if !page.more {
                    break;
                }
            }
            assert_eq!(found, keys, "{kind} by {size}");
        }
        // As a scan does that began in another process.
        let rest = lister.list(&below, &keys[2], 100).await.unwrap().items;
        assert_eq!(rest.iter().map(|item| &item.key).collect::<Vec<_>>(), keys[3..].iter().collect::<Vec<_>>());
        let first = lister.list(&below, "", 1).await.unwrap().items.remove(0);
        assert_eq!(first.etag, head(&backend, &first.key, None).await.unwrap().etag, "{kind}");
        assert!(lister.list(&format!("{prefix}/nothing"), "", 10).await.unwrap().items.is_empty());
        for key in keys.iter().chain([&other]) {
            delete(&backend, key, None).await;
        }
    }
}

#[tokio::test]
async fn through_the_client() {
    for kind in KINDS {
        let folder = TempDir::new("adapters");
        let Some(provider) = provider(kind, &folder, None, None) else { continue };
        let store = open(vec![provider], |config| config).await;
        let client = &store.client;
        let typed = || PutOptions { content_type: Some("text/plain".into()), ..Default::default() };
        let body = Body::factory(7, || async { Ok(stream::iter(["one ", "two"].map(|part| Ok(Bytes::from(part))))) });
        client.put("ä/ b", body, typed()).await.unwrap();
        client.put("ä/ b", "other", typed()).await.unwrap();
        let object = client.get("ä/ b", GetOptions::default()).await.unwrap();
        assert_eq!(object.body.bytes().await.unwrap(), "other", "{kind}");
        let range = GetOptions { range: Some(ByteRange::Inclusive(1, 2)), ..Default::default() };
        assert_eq!(client.get("ä/ b", range).await.unwrap().body.bytes().await.unwrap(), "th", "{kind}");
        assert_eq!(client.verify("ä/ b").await.unwrap().content_type, "text/plain");
        let options = PresignGetOptions {
            response_content_disposition: Some("attachment; filename=\"a b\"".into()),
            ..Default::default()
        };
        let link = client.presign_get("ä/ b", options).await;
        if kind == "fs" {
            assert_eq!(link.unwrap_err().code(), Code::Unsupported);
        } else {
            let answer = reqwest::get(link.unwrap().url).await.unwrap();
            assert_eq!(answer.status(), 200, "{kind}");
            if kind != "gcs" {
                assert_eq!(answer.headers()["content-disposition"], "attachment; filename=\"a b\"", "{kind}");
            }
            assert_eq!(answer.bytes().await.unwrap(), "other", "{kind}");
        }
        assert_eq!(client.delete("ä/ b", None).await.unwrap().physical, "deleted", "{kind}");
        let live = client.engine().current();
        let backend = live.backend(&live.snap.targets[0]).unwrap();
        let below = format!("{}/", live.snap.targets[0].managed_prefix);
        assert!(backend.lister.as_ref().unwrap().list(&below, "", 10).await.unwrap().items.is_empty(), "{kind}");
        check_usage(client).await;
    }
}

#[tokio::test]
async fn no_ticket_where_the_store_cannot_bind_it() {
    for (kind, missing) in [
        ("fs", "missing capability presignPut; use a streamed put"),
        ("azblob", "missing capability presignPut; use a streamed put"),
        ("gcs", "missing capability signedHeadersEnforced; use a streamed put"),
    ] {
        let folder = TempDir::new("adapters");
        let Some(provider) = provider(kind, &folder, None, None) else { continue };
        let store = open(vec![provider], |config| config).await;
        let options = PresignPutOptions { size: 3, ..Default::default() };
        let error = store.client.presign_put("k", options).await.unwrap_err();
        assert_eq!((error.code(), error.context()), (Code::NoEligibleProvider, Some(missing)));
        assert_eq!(error.reasons()[kind], "UNSUPPORTED_CAPABILITY");
    }
}

#[tokio::test]
async fn a_google_ticket_for_a_caller_who_tested_it() {
    let folder = TempDir::new("adapters");
    let Some(provider) = provider("gcs", &folder, None, None) else { return };
    let store = open(vec![provider.capability("signedHeadersEnforced", true)], |config| config).await;
    let client = &store.client;
    let options = PresignPutOptions { size: 5, content_type: Some("text/plain".into()), ..Default::default() };
    let ticket = client.presign_put("k", options).await.unwrap();
    let wanted = [("content-type", "text/plain"), ("x-goog-content-length-range", "5,5")];
    assert_eq!(ticket.headers, wanted.map(|(name, value)| (name.to_owned(), value.to_owned())).into());
    assert!(ticket.url.contains("X-Goog-SignedHeaders=content-type%3Bhost%3Bx-goog-content-length-range&"));
    let mut request = reqwest::Client::new().put(&ticket.url).body("hello");
    for (name, value) in &ticket.headers {
        request = request.header(name, value);
    }
    assert_eq!(request.send().await.unwrap().status(), 200);
    client.complete_upload(&ticket.upload_id, None).await.unwrap();
    let object = client.get("k", GetOptions::default()).await.unwrap();
    assert_eq!(object.body.bytes().await.unwrap(), "hello");
    client.delete("k", None).await.unwrap();
    check_usage(client).await;
}

#[tokio::test]
async fn a_failure_has_the_class_of_the_answer() {
    let google = |reason: &str| format!("{{\"error\":{{\"errors\":[{{\"reason\":\"{reason}\"}}]}}}}");
    for kind in ["azblob", "gcs"] {
        let azure = kind == "azblob";
        let Some(target) = env(if azure { "BW_AZURE_ENDPOINT" } else { "BW_GCS_URL" }) else { continue };
        let pick = |azure_class, google_class| if azure { azure_class } else { google_class };
        let busy = if azure {
            json!({ "x-ms-error-code": "ServerBusy", "retry-after": "2" })
        } else {
            json!({ "retry-after": "2" })
        };
        let answers = [
            (503, busy, String::new(), pick(Class::Throttled, Class::Transient)),
            (500, json!({}), String::new(), Class::Transient),
            (401, json!({}), String::new(), Class::Auth),
            (403, json!({}), google("quotaExceeded"), pick(Class::Auth, Class::Quota)),
            (403, json!({}), google("rateLimitExceeded"), pick(Class::Auth, Class::Throttled)),
            (400, json!({}), String::new(), Class::Invalid),
            (302, json!({ "location": "http://127.0.0.1:1/" }), String::new(), Class::Invalid),
        ];
        let mut rules: Vec<_> = answers
            .iter()
            .enumerate()
            .map(|(index, (status, headers, body, _))| {
                json!({ "nth": index + 1, "action": "respond", "status": status, "headers": headers, "body": body })
            })
            .collect();
        rules.push(json!({ "nth": answers.len() + 1, "action": "drop-response" }));
        let faults = Proxy::new(&target, json!(rules)).await;
        let path = if azure { "/devstoreaccount1" } else { "" };
        let folder = TempDir::new("adapters");
        let at = |url: &str| provider(kind, &folder, Some(&format!("{url}{path}")), None).unwrap();
        let (_store, through, prefix) = backend(at(&faults.url)).await;
        let key = format!("{prefix}/k");
        for (status, _, _, class) in &answers {
            let error = put(&through, &key, b"x", "a/b").await.unwrap_err();
            assert_eq!(error.class(), *class, "{kind} {status}");
            assert_eq!(error.retry_after_ms, (*status == 503).then_some(2000), "{kind} {status}");
        }
        assert_eq!(put(&through, &key, b"x", "a/b").await.unwrap_err().class(), Class::Transient, "{kind}");
        // One request each: nothing was repeated or redirected behind the engine's back.
        assert_eq!(faults.count().values().sum::<usize>(), answers.len() + 1, "{kind}");
        let (_store, dead, _) = backend(at("http://127.0.0.1:1")).await;
        assert_eq!(put(&dead, &key, b"x", "a/b").await.unwrap_err().class(), Class::Connect, "{kind}");
        delete(&through, &key, None).await;
    }
}

#[tokio::test]
async fn an_empty_page_is_not_the_last_one() {
    let folder = TempDir::new("adapters");
    let xml = |more: &str| format!("<?xml version=\"1.0\"?><ListBucketResult>{more}</ListBucketResult>");
    let item = "<Contents><Key>old/a</Key><Size>5</Size><ETag>&quot;e&quot;</ETag></Contents>";
    let s3 = [
        xml("<IsTruncated>true</IsTruncated><NextContinuationToken>t</NextContinuationToken>"),
        xml(&format!("<IsTruncated>false</IsTruncated>{item}")),
    ];
    let google = [
        json!({ "nextPageToken": "t" }).to_string(),
        json!({ "items": [{ "name": "old/a", "size": "5", "generation": "1" }] }).to_string(),
    ];
    for (kind, pages) in [("gcs", google), ("A", s3)] {
        let answer = |(index, body): (usize, &String)| json!({ "method": "GET", "nth": index + 1, "action": "respond", "status": 200, "body": body });
        let rules: Vec<_> = pages.iter().enumerate().map(answer).collect();
        let faults = Proxy::new("http://127.0.0.1:1", json!(rules)).await;
        let Some(provider) = provider(kind, &folder, Some(&faults.url), Some("b")) else { continue };
        let store = open(vec![provider], |config| config).await;
        let id = store.client.engine().current().snap.targets[0].id.clone();
        let page = store
            .client
            .imports()
            .scan(&id, ScanOptions { prefix: "old/".into(), ..Default::default() })
            .await
            .unwrap();
        let found: Vec<_> = page.objects.iter().map(|object| (object.key.as_str(), object.size)).collect();
        assert_eq!((found, page.cursor), (vec![("old/a", 5)], None), "{kind}");
        assert_eq!(faults.count()["GET"], 2, "{kind}");
    }
}

/// Many requests at once ask the vault once, and later ones only when it is time.
#[tokio::test]
async fn credentials_are_asked_for_once() {
    use std::sync::atomic::{AtomicU32, Ordering};
    let folder = TempDir::new("adapters");
    for lasting in [None, Some(3_600_000), Some(30_000)] {
        let asked = Arc::new(AtomicU32::new(0));
        let count = asked.clone();
        let source = CredentialsSource::callback(move || {
            count.fetch_add(1, Ordering::Relaxed);
            async move {
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                let mut keys = Credentials::new("id", "secret");
                keys.expires_at_ms = lasting.map(|ms| SystemClock.now_ms() + ms);
                Ok(keys)
            }
        });
        let mut provider = Provider::driver("s3", "s3").endpoint("https://a.example").bucket("b");
        provider.credentials = Some(source);
        let store = open(vec![provider], |config| config).await;
        let keys = crate::net::Keys::new(&store.client.engine().current().snap.targets[0]).unwrap();
        tokio::time::pause();
        futures_util::future::join_all((0..20).map(|_| keys.current())).await;
        // One that ends within a minute is good for its own request only.
        assert_eq!(asked.load(Ordering::Relaxed), if lasting == Some(30_000) { 20 } else { 1 }, "{lasting:?}");
        tokio::time::advance(std::time::Duration::from_secs(301)).await;
        keys.current().await.unwrap();
        let again = [None, Some(30_000)].contains(&lasting);
        assert_eq!(asked.load(Ordering::Relaxed) > 1, again, "{lasting:?}");
        tokio::time::resume();
    }
    drop(folder);
}

#[tokio::test]
async fn a_missing_container_is_not_a_missing_blob() {
    let folder = TempDir::new("adapters");
    let Some(provider) = provider("azblob", &folder, None, Some("bw-rust-missing")) else { return };
    let (_store, backend, _) = backend(provider).await;
    let error = backend.inspector.as_ref().unwrap().head("k", None).await.unwrap_err();
    assert_eq!(error.class(), Class::Invalid);
    assert!(!backend.admin.as_ref().unwrap().inspect().await.unwrap().exists);
}

#[tokio::test]
async fn a_bucket_from_creation_to_deletion() {
    for kind in ["azblob", "gcs", "A", "B", "C"] {
        let folder = TempDir::new("adapters");
        let name = format!("bw-rust-{}", &random_id()[..12]);
        let Some(provider) = provider(kind, &folder, None, Some(&name)) else { continue };
        let (_store, backend, prefix) = backend(provider).await;
        let admin = backend.admin.as_ref().unwrap();
        let state = || async { admin.inspect().await.unwrap() };
        assert!(!state().await.exists, "{kind}");
        admin.create().await.unwrap();
        assert!(state().await.exists, "{kind}");
        let rule = CorsRule {
            origins: vec!["https://app.example".into()],
            methods: vec!["GET".into(), "PUT".into()],
            headers: vec!["content-type".into()],
            max_age_seconds: 60,
        };
        let rules = [rule];
        let staging = format!("{prefix}/s/");
        match kind {
            "azblob" => {
                assert!(admin.set_cors(&rules).await.unwrap_err().unsupported);
                assert!(admin.expire(&staging, 1).await.unwrap_err().unsupported);
                assert!(admin.set_versioning(true).await.unwrap_err().unsupported);
            }
            "C" => assert!(admin.set_cors(&rules).await.unwrap_err().unsupported),
            // The emulator does not keep CORS and lifecycle rules.
            "gcs" => {}
            _ => {
                admin.set_cors(&rules).await.unwrap();
                assert_eq!(state().await.cors.as_deref(), Some(&rules[..]), "{kind}");
                admin.set_cors(&[]).await.unwrap();
                assert_eq!(state().await.cors.as_deref(), Some(&[][..]), "{kind}");
            }
        }
        if matches!(kind, "A" | "B" | "C") {
            assert_eq!(state().await.staging_expiry_days, None, "{kind}");
            for days in [2, 3] {
                admin.expire(&staging, days).await.unwrap();
                assert_eq!(state().await.staging_expiry_days, Some(days), "{kind}");
            }
        }
        put(&backend, "k", b"x", "a/b").await.unwrap();
        admin.delete_empty().await.unwrap_err();
        assert_eq!(head(&backend, "k", None).await.unwrap().size, 1, "{kind}");
        if kind != "azblob" {
            admin.set_versioning(true).await.unwrap();
            assert_eq!(state().await.versioning, Some(true), "{kind}");
        }
        delete(&backend, "k", None).await;
        let deleter = backend.deleter.as_ref().unwrap();
        for version in deleter.versions("k").await.unwrap() {
            delete(&backend, "k", Some(&version)).await;
        }
        admin.delete_empty().await.unwrap();
        assert!(!state().await.exists, "{kind}");
    }
}

#[tokio::test]
#[ignore = "makes the container and the bucket that the other tests expect"]
async fn make_buckets() {
    let folder = TempDir::new("buckets");
    for kind in ["azblob", "gcs"] {
        let (_store, backend, _) = backend(provider(kind, &folder, None, None).unwrap()).await;
        let admin = backend.admin.as_ref().unwrap();
        if !admin.inspect().await.unwrap().exists {
            admin.create().await.unwrap();
        }
    }
}

#[cfg(all(feature = "fs", unix))]
mod folder {
    use super::*;
    use std::os::unix::fs::{MetadataExt, symlink};

    async fn local() -> (TempDir, Store, Arc<Backend>) {
        let folder = TempDir::new("folder");
        let (store, made, _) = backend(provider("fs", &folder, None, None).unwrap()).await;
        (folder, store, made)
    }

    #[tokio::test]
    async fn never_replaces_a_file_and_leaves_nothing_half_written() {
        let (folder, _store, backend) = local().await;
        put(&backend, "bw1/g/k", b"first", "a/b").await.unwrap();
        assert_eq!(put(&backend, "bw1/g/k", b"other", "a/b").await.unwrap_err().class(), Class::Invalid);
        assert_eq!(read(&backend, "bw1/g/k", None, None).await.unwrap(), b"first");
        let broken = |parts: Vec<Result<Bytes, NativeError>>| PutObject {
            key: "bw1/g/broken".into(),
            size: 5,
            content_type: "a/b".into(),
            body: stream::iter(parts).boxed(),
        };
        let writer = backend.writer.as_ref().unwrap();
        writer.put(broken(vec![Ok("ab".into()), Err("source".into())])).await.unwrap_err();
        writer.put(broken(vec![Ok("ab".into())])).await.unwrap_err();
        writer.put(broken(vec![Ok("abcdef".into())])).await.unwrap_err();
        let root = folder.0.join("store");
        let names = |at: &str| {
            let entries = std::fs::read_dir(root.join(at)).unwrap();
            entries.map(|entry| entry.unwrap().file_name().into_string().unwrap()).collect::<Vec<_>>()
        };
        assert_eq!((names(""), names("bw1/g")), (vec!["bw1".to_owned()], vec!["k".to_owned()]));
        assert_eq!(std::fs::metadata(&root).unwrap().mode() & 0o777, 0o700);
        assert_eq!(std::fs::metadata(root.join("bw1/g/k")).unwrap().mode() & 0o777, 0o600);
    }

    #[tokio::test]
    async fn deleting_a_key_removes_what_a_killed_process_left() {
        let (folder, _store, backend) = local().await;
        put(&backend, "a/k", b"x", "a/b").await.unwrap();
        let root = folder.0.join("store");
        let left = |key: &str| root.join(format!(".bw-tmp-{}", crate::domain::json::sha256_hex(key)));
        for key in ["a/k", "a/never"] {
            std::fs::write(left(key), "half").unwrap();
            // Nobody knows whether the other one still writes.
            assert_eq!(put(&backend, key, b"y", "a/b").await.unwrap_err().class(), Class::Connect);
            assert!(left(key).exists());
            backend.deleter.as_ref().unwrap().delete(key, None).await.unwrap();
            assert!(!left(key).exists());
        }
        put(&backend, "a/never", b"y", "a/b").await.unwrap();
    }

    #[tokio::test]
    async fn an_old_leftover_does_not_stop_a_key() {
        let (folder, _store, backend) = local().await;
        let left = folder.0.join("store").join(format!(".bw-tmp-{}", crate::domain::json::sha256_hex("k")));
        std::fs::write(&left, "half").unwrap();
        let at = |minutes: u64| std::time::SystemTime::now() - std::time::Duration::from_secs(minutes * 60);
        let file = std::fs::File::options().write(true).open(&left).unwrap();
        file.set_modified(at(55)).unwrap();
        assert_eq!(put(&backend, "k", b"new", "a/b").await.unwrap_err().class(), Class::Connect);
        file.set_modified(at(65)).unwrap();
        put(&backend, "k", b"new", "a/b").await.unwrap();
        assert_eq!(read(&backend, "k", None, None).await.unwrap(), b"new");
        assert!(!left.exists());
    }

    /// Other tools give the files other times and numbers, and so other ETags.
    #[tokio::test]
    async fn a_directory_restored_from_a_backup_is_read_again_after_a_scrub() {
        for history in [false, true] {
            let folder = TempDir::new("folder");
            let store = open(vec![provider("fs", &folder, None, None).unwrap()], |config| config).await;
            let client = &store.client;
            if history {
                client.versions().enable().await.unwrap();
                client.put("k", "older", PutOptions::default()).await.unwrap();
            }
            for key in ["k", "changed"] {
                client.put(key, key, PutOptions::default()).await.unwrap();
            }
            // Nothing to stream, but the provider is asked and compared all the same.
            client.put("empty", "", PutOptions::default()).await.unwrap();
            let before = client.head("k").await.unwrap();
            let changed = client.head("changed").await.unwrap().generation;
            let (root, away) = (folder.0.join("store"), folder.0.join("away"));
            std::fs::rename(&root, &away).unwrap();
            let copied = std::process::Command::new("cp").arg("-r").arg(&away).arg(&root).status().unwrap();
            assert!(copied.success());
            std::fs::write(root.join("bw1/g").join(changed), "CHANGED").unwrap();
            for key in ["k", "changed", "empty"] {
                assert_eq!(code(client.get(key, GetOptions::default()).await), Code::Integrity, "{key}");
            }
            let report = client.scrub().run(ScrubOptions::default()).await.unwrap();
            assert_eq!((report.ok, report.quarantined), (if history { 3 } else { 2 }, 1));
            assert_eq!(super::super::support::read(client, "empty").await.as_deref(), Some(""));
            assert_eq!(super::super::support::read(client, "k").await.as_deref(), Some("k"));
            let after = client.head("k").await.unwrap();
            assert_eq!((after.revision, &after.generation), (before.revision, &before.generation));
            assert_ne!(after.etag, before.etag);
            client.verify("k").await.unwrap();
            for version in client.versions().list("k", 10, None).await.unwrap() {
                client.versions().get("k", &version.generation, None).await.unwrap().body.bytes().await.unwrap();
            }
            assert_eq!(code(client.get("changed", GetOptions::default()).await), Code::Integrity);
            check_usage(client).await;
        }
    }

    /// The disk is not mounted: nothing may be written to the place where it belongs, and no deletion
    /// may be taken for done.
    #[tokio::test]
    async fn the_root_is_made_only_while_nothing_is_stored_there() {
        let folder = TempDir::new("folder");
        let clock = TestClock::new();
        let store =
            open(vec![provider("fs", &folder, None, None).unwrap()], |config| config.clock(clock.clone())).await;
        let client = &store.client;
        let (root, away) = (folder.0.join("store"), folder.0.join("away"));
        assert!(!root.exists());
        let put = |key: &'static str| client.put(key, "x", PutOptions::default());
        put("a").await.unwrap();
        std::fs::rename(&root, &away).unwrap();
        assert_eq!(code(put("b").await), Code::ProviderUnavailable);
        assert!(!root.exists());
        assert_eq!(client.delete("a", None).await.unwrap().physical, "pending");
        // The provider counts as healthy again.
        clock.advance(3_600_000);
        // The bytes are still there, so the deletion that waits counts too.
        assert_eq!(code(put("b").await), Code::ProviderUnavailable);
        check_usage(client).await;
        std::fs::rename(&away, &root).unwrap();
        clock.advance(3_600_000);
        client.run_maintenance(MaintenanceOptions::default()).await.unwrap();
        // Empty for sure now.
        std::fs::remove_dir_all(&root).unwrap();
        put("b").await.unwrap();
        check_usage(client).await;
    }

    #[tokio::test]
    async fn a_missing_root_is_not_an_absent_file() {
        let (folder, _store, backend) = local().await;
        put(&backend, "k", b"x", "a/b").await.unwrap();
        let root = folder.0.join("store");
        std::fs::rename(&root, folder.0.join("away")).unwrap();
        let connect = |error: ProviderError| assert_eq!(error.class(), Class::Connect);
        connect(backend.inspector.as_ref().unwrap().head("k", None).await.map(|_| ()).unwrap_err());
        connect(read(&backend, "k", None, None).await.map(|_| ()).unwrap_err());
        connect(backend.deleter.as_ref().unwrap().delete("k", None).await.unwrap_err());
        connect(backend.lister.as_ref().unwrap().list("", "", 10).await.map(|_| ()).unwrap_err());
    }

    #[tokio::test]
    async fn refuses_keys_and_links_that_leave_it() {
        let (folder, _store, backend) = local().await;
        put(&backend, "a/k", b"x", "a/b").await.unwrap();
        let deleter = backend.deleter.as_ref().unwrap();
        for key in ["../out", "a/../../out", "/etc/passwd", "a//b", "a/./b", "a b", "a\nb", "ä", ""] {
            assert_eq!(put(&backend, key, b"x", "a/b").await.unwrap_err().class(), Class::Invalid, "{key:?}");
            assert_eq!(read(&backend, key, None, None).await.unwrap_err().class(), Class::Invalid, "{key:?}");
            assert_eq!(deleter.delete(key, None).await.unwrap_err().class(), Class::Invalid, "{key:?}");
        }
        let (root, outside) = (folder.0.join("store"), folder.0.join("outside"));
        std::fs::create_dir(&outside).unwrap();
        std::fs::write(outside.join("secret"), "secret").unwrap();
        symlink(&outside, root.join("link")).unwrap();
        symlink(outside.join("secret"), root.join("a/file")).unwrap();
        for key in ["link/secret", "a/file"] {
            read(&backend, key, None, None).await.unwrap_err();
        }
        put(&backend, "link/new", b"x", "a/b").await.unwrap_err();
        let _ = deleter.delete("link/secret", None).await;
        let listed = backend.lister.as_ref().unwrap().list("", "", 10).await.unwrap().items;
        assert_eq!(listed.iter().map(|item| item.key.as_str()).collect::<Vec<_>>(), ["a/k"]);
        assert_eq!(std::fs::read_dir(&outside).unwrap().count(), 1);
        assert!(!folder.0.join("out").exists());
    }

    #[tokio::test]
    async fn only_one_of_many_writers_of_a_name_wins() {
        let (_folder, _store, backend) = local().await;
        let writes = (0..8_u8).map(|n| {
            let backend = &backend;
            async move { put(backend, "g/k", &[n], "a/b").await.is_ok().then_some(n) }
        });
        let won: Vec<u8> = futures_util::future::join_all(writes).await.into_iter().flatten().collect();
        assert_eq!(read(&backend, "g/k", None, None).await.unwrap(), won);
        assert_eq!(won.len(), 1);
    }
}

#[test]
fn fields_of_the_built_in_drivers() {
    let key = || Credentials::new("id", "secret");
    let web = |driver: &str| Provider::driver("x", driver).endpoint("https://a.example").bucket("b").credentials(key());
    let folder = |url: &str| Provider::driver("x", "fs").endpoint(url);
    let cases = [
        (Provider::driver("x", "fs"), "endpoint"),
        (folder("file://relative/x"), "endpoint"),
        (folder("file:///a/../b"), "endpoint"),
        (folder("https://x"), "endpoint"),
        (folder("file:///a").bucket("b"), "bucket"),
        (folder("file:///a").credentials(key()), "credentials"),
        (Provider::driver("x", "azblob").bucket("b").credentials(key()), "endpoint"),
        (Provider::driver("x", "azblob").endpoint("https://a.example").credentials(key()), "bucket"),
        (Provider::driver("x", "gcs").endpoint("https://a.example").bucket("b"), "credentials"),
        (web("gcs").endpoint("http://a.example"), "allowInsecure"),
        (web("gcs").endpoint("file:///a"), "endpoint"),
    ];
    for (provider, field) in cases {
        let error = Config::new("test").provider(provider).validate().unwrap_err();
        assert_eq!(error.context(), Some(format!("providers[0].{field}").as_str()));
    }
    for provider in [web("azblob"), web("gcs"), folder("file:///srv/objects")] {
        Config::new("test").provider(provider).validate().unwrap();
    }
}
