//! Encryption, rewrap, and the cache with it.

use super::support::*;
use super::vectors::{cases, int, str};
use crate::domain::json::{hex, sha256_hex};
use crate::domain::limits::Op;
use crate::domain::transform::*;
use crate::ports::{BoxFuture, KeyProvider, LocalKeys, WrappedKey};
use crate::usecases::sealing::unwrap_key;
use crate::*;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use serde_json::{Value, json};
use std::ops::Range;
use std::time::Duration;

const OLD: [u8; 32] = [1; 32];
const NEW: [u8; 32] = [2; 32];

fn sealing(codec: Codec) -> Transforms {
    Transforms::new(LocalKeys::new("k1", OLD)).chunk_bytes(1 << 16).codec(codec)
}

fn key32(text: &str) -> [u8; 32] {
    crate::domain::json::unhex32(text).unwrap()
}

/// What `GET` gives, which the requests that were sent for it.
async fn unseal(input: &Value) -> Result<(Vec<u8>, Vec<Range<i64>>)> {
    let object = STANDARD.decode(str(&input["objectBase64"])).unwrap();
    let mut keys = LocalKeys::new("none", [0; 32]);
    for (kid, key) in input["keys"].as_object().unwrap() {
        keys = keys.with_old(kid.clone(), key32(str(key)));
    }
    let generation = str(&input["generation"]);
    let size = int(&input["size"]);
    let descriptor = Descriptor::parse(&input["transform"].to_string())?;
    let settings = Transforms::new(keys);
    let range = match &input["range"] {
        Value::Null => None,
        range if !range["suffix"].is_null() => Some(ByteRange::Suffix(int(&range["suffix"]) as u64)),
        range if range["end"].is_null() => Some(ByteRange::From(int(&range["start"]) as u64)),
        range => Some(ByteRange::Inclusive(int(&range["start"]) as u64, int(&range["end"]) as u64)),
    };
    let span = match range {
        Some(range) => range.resolve(size as u64).map(|(first, last)| first as i64..last as i64 + 1)?,
        None => 0..size,
    };
    let dek = unwrap_key(Some(&settings), &descriptor, str(&input["namespace"]), generation).await?;
    let mut opener = Opener::new(&dek, generation, descriptor, Some(size), object.len() as i64)?;
    let cut = |span: &Range<i64>| object[span.start as usize..span.end as usize].to_vec();
    let mut asked = vec![opener.footer_span()];
    opener.read_footer(&cut(&asked[0]))?;
    let records = opener.records_for(&span);
    asked.push(opener.stored_span(&records));
    let from = opener.offset(records.start);
    let mut content = Vec::new();
    for index in records {
        content.extend(opener.open_record(index, cut(&opener.stored_span(&(index..index + 1))))?);
    }
    Ok((content[(span.start - from) as usize..(span.end - from) as usize].to_vec(), asked))
}

#[tokio::test]
async fn vectors() {
    for case in cases("transform.json") {
        let (name, input, expected) = (str(&case["name"]), &case["input"], &case["expected"]);
        match str(&input["kind"]) {
            "upper-bound" => {
                assert_eq!(
                    upper_bound(int(&input["size"]), int(&input["chunk"])),
                    int(&expected["storedSize"]),
                    "{name}"
                );
            }
            "seal" => {
                let (length, repeat) = (int(&input["plaintext"]["length"]), int(&input["plaintext"]["repeat"]));
                let plain: Vec<u8> = (0..length).map(|i| (i * 7 + i / repeat) as u8).collect();
                let (chunk, dek) = (int(&input["chunk"]), key32(str(&input["dek"])));
                let (namespace, generation) = (str(&input["namespace"]), str(&input["generation"]));
                let own = STANDARD.encode((0..12).collect::<Vec<u8>>());
                assert_eq!(str(&input["wrapNonce"]), hex(&STANDARD.decode(own).unwrap()), "{name}");
                let nonce = std::array::from_fn(|index| index as u8);
                let chunks = chunk_count(length, chunk);
                let descriptor = Descriptor {
                    chunk,
                    chunks,
                    codec: Codec::None,
                    kid: str(&input["kid"]).to_owned(),
                    wdek: wrap(&key32(str(&input["kek"])), nonce, &dek, &wrap_aad(namespace, generation)),
                };
                assert_eq!(descriptor.text(), str(&expected["transformText"]), "{name}");
                assert_eq!(Descriptor::parse(&descriptor.text()).unwrap(), descriptor, "{name}");
                let mut sealer = Sealer::new(&dek, generation, Codec::None);
                let mut object = Vec::new();
                for index in 0..chunks {
                    let end = length.min((index + 1) * chunk);
                    object.extend(sealer.record(&plain[(index * chunk) as usize..end as usize], index == chunks - 1));
                }
                object.extend(sealer.finish());
                assert_eq!(object.len() as i64, int(&expected["storedSize"]), "{name}");
                assert_eq!(object.len() as i64, upper_bound(length, chunk), "{name}");
                assert_eq!(sha256_hex(&object), str(&expected["sha256"]), "{name}");
                if let Some(text) = expected["objectBase64"].as_str() {
                    assert_eq!(STANDARD.encode(&object), text, "{name}");
                }
            }
            _ => match unseal(input).await {
                Ok((content, asked)) => {
                    assert_eq!(content.len() as i64, int(&expected["length"]), "{name}: {expected}");
                    assert_eq!(sha256_hex(&content), str(&expected["sha256"]), "{name}");
                    let shown = |span: &Range<i64>| json!({ "start": span.start.to_string(), "end": (span.end - 1).to_string() });
                    if let Some(fetch) = expected["fetch"].as_array() {
                        assert_eq!(&asked.iter().map(shown).collect::<Vec<_>>(), fetch, "{name}");
                    }
                }
                Err(error) => assert_eq!(expected["error"], error.code().as_str(), "{name}"),
            },
        }
    }
}

fn text(length: usize) -> Vec<u8> {
    b"secret text ".iter().copied().cycle().take(length).collect()
}

/// Bytes that no codec makes shorter.
fn noise(length: usize) -> Vec<u8> {
    let blocks = (0_u32..).flat_map(|index| key32(&sha256_hex(index.to_be_bytes())));
    blocks.take(length).collect()
}

fn stream(content: &[u8]) -> Body {
    let parts: Vec<_> = content.chunks(70_000).map(|part| Ok(part.to_vec().into())).collect();
    Body::stream(content.len() as u64, futures_util::stream::iter(parts))
}

async fn content(client: &Client, key: &str, range: Option<ByteRange>) -> Vec<u8> {
    let options = GetOptions { range, ..GetOptions::default() };
    client.get(key, options).await.unwrap().body.bytes().await.unwrap().to_vec()
}

#[tokio::test]
async fn put_and_get() {
    for codec in [Codec::None, Codec::Zstd] {
        for streamed in [false, true] {
            let mut world = World::new(1, memory_db());
            world.config = world.config.transforms(sealing(codec));
            let client = world.open().await;
            assert_eq!(client.inspect().await.unwrap().features, ["transforms"]);
            let data = text(240_000);
            let body = if streamed { stream(&data) } else { Body::bytes(data.clone()) };
            let options = PutOptions { sha256: Some(sha256_hex(&data)), ..PutOptions::default() };
            let receipt = client.put("k", body, options).await.unwrap();
            let stored = world.stores[0].objects.lock().unwrap().values().next().unwrap().bytes.clone();
            assert_eq!((receipt.size, receipt.stored_size), (data.len() as u64, stored.len() as u64));
            assert!(!stored.windows(6).any(|part| part == b"secret"));
            assert_eq!(stored.len() < data.len(), codec == Codec::Zstd);
            check_usage(&client).await;
            assert!(content(&client, "k", None).await == data);
            assert_eq!(content(&client, "k", Some(ByteRange::Inclusive(65_000, 66_000))).await, data[65_000..=66_000]);
            assert_eq!(content(&client, "k", Some(ByteRange::Suffix(5))).await, data[data.len() - 5..]);
            put(&client, "empty", "").await;
            assert!(content(&client, "empty", None).await.is_empty());
            // The provider cannot decrypt, so nothing goes straight to or from it.
            assert_eq!(code(client.presign_get("k", Default::default()).await), Code::Unsupported);
            let options = PresignPutOptions { size: 5, ..PresignPutOptions::default() };
            assert_eq!(code(client.presign_put("k", options).await), Code::Unsupported);
            let options = MultipartOptions { size: 5, ..MultipartOptions::default() };
            let error = client.uploads().begin("k", options).await.unwrap_err();
            assert!(error.code() == Code::Unsupported && error.context().unwrap().contains("put"), "{error}");
            let short = Body::stream(6, futures_util::stream::iter([Ok("short".into())]));
            assert_eq!(code(client.put("k", short, PutOptions::default()).await), Code::Integrity);
            world.settle(&client).await;
            world.check_no_orphans_but_open(&client).await;
            check_usage(&client).await;
        }
    }
}

#[tokio::test]
async fn a_retry_elsewhere_has_a_new_key() {
    for codec in [Codec::None, Codec::Zstd] {
        let mut world = World::new(2, memory_db());
        world.config = world.config.transforms(sealing(codec));
        let client = world.open().await;
        world.stores[0].fail(Op::Put, Fault::Refuse).fail(Op::Put, Fault::Refuse);
        let receipt = client.put("k", text(150_000), PutOptions::default()).await.unwrap();
        assert_eq!(receipt.provider_id, "b");
        assert!(content(&client, "k", None).await == text(150_000));
        // Stored, but the answer is lost.
        world.stores[1].fail(Op::Put, Fault::Lost);
        client.put("k", text(150_001), PutOptions::default()).await.unwrap();
        assert!(content(&client, "k", None).await == text(150_001));
        assert_eq!(world.stores[1].count(Op::Put), 2);
        world.settle(&client).await;
        check_usage(&client).await;
    }
}

#[tokio::test]
async fn with_replicas() {
    for codec in [Codec::None, Codec::Zstd] {
        let mut world = World::new(3, memory_db());
        world.config = world.config.copies(2, 2).transforms(sealing(codec));
        let client = world.open().await;
        let data = text(150_000);
        client.put("k", stream(&data), PutOptions::default()).await.unwrap();
        client.replicas().replicate("k", Some(3)).await.unwrap();
        let bytes = |store: usize| world.stores[store].objects.lock().unwrap().values().next().unwrap().bytes.clone();
        assert!(bytes(0) == bytes(1) && bytes(1) == bytes(2));
        for store in &world.stores[..2] {
            for _ in 0..9 {
                store.fail(Op::Get, Fault::Refuse);
            }
        }
        assert!(content(&client, "k", None).await == data);
        assert_eq!(client.scrub().verify("k").await.unwrap().len(), 3);
        world.settle(&client).await;
        check_usage(&client).await;
    }
}

#[tokio::test]
async fn versions_copies_and_moves_get_keys_of_their_own() {
    let mut world = World::new(1, memory_db());
    world.config = world.config.transforms(sealing(Codec::None));
    let client = world.open().await;
    client.versions().enable().await.unwrap();
    let first = put(&client, "k", "one").await;
    put(&client, "k", "two").await;
    client.versions().restore("k", &first.generation, None).await.unwrap();
    assert_eq!(read(&client, "k").await.as_deref(), Some("one"));
    let error = client.copy("k", "copy", CopyOptions::default()).await.unwrap_err();
    assert!(error.code() == Code::Unsupported && error.context().unwrap().contains("allow_transfer"));
    let through = CopyOptions { allow_transfer: true, ..CopyOptions::default() };
    client.copy("k", "copy", through).await.unwrap();
    assert_eq!(read(&client, "copy").await.as_deref(), Some("one"));
    assert_eq!(world.stores[0].count(Op::Copy), 0);
    let bytes: Vec<_> = world.stores[0].objects.lock().unwrap().values().map(|object| object.bytes.clone()).collect();
    let distinct: std::collections::HashSet<_> = bytes.iter().collect();
    assert_eq!(distinct.len(), 4);
    check_usage(&client).await;
}

#[tokio::test]
async fn rewrap() {
    on_every_database("rewrap", |database| async move {
        let world = World::new(1, database);
        let client = Client::open(world.config.clone().transforms(sealing(Codec::None))).await.unwrap();
        client.versions().enable().await.unwrap();
        let old = put(&client, "a", "old").await;
        for key in ["a", "b", "c"] {
            put(&client, key, "new").await;
        }
        client.delete("c", None).await.unwrap();
        client.close().await;
        let stored = world.stores[0].keys();
        let with = |keys: LocalKeys| world.config.clone().transforms(Transforms::new(keys).chunk_bytes(1 << 16));
        let client = Client::open(with(LocalKeys::new("k2", NEW).with_old("k1", OLD))).await.unwrap();
        let options =
            |cursor| RewrapOptions { from_kid: Some("k1".into()), max_items: 1, cursor, ..Default::default() };
        let report = client.encryption().rewrap(options(None)).await.unwrap();
        assert_eq!((report.examined, report.rewrapped, report.failed), (1, 2, 0));
        assert_eq!(client.head("a").await.unwrap().revision, 3);
        let next = RewrapOptions { max_items: 100, ..options(report.cursor) };
        let report = client.encryption().rewrap(next).await.unwrap();
        assert_eq!((report.rewrapped, report.cursor), (2, None));
        client.close().await;
        let client = Client::open(with(LocalKeys::new("k2", NEW))).await.unwrap();
        assert_eq!(client.encryption().rewrap(RewrapOptions::default()).await.unwrap().rewrapped, 0);
        let current = RewrapOptions { from_kid: Some("k2".into()), ..Default::default() };
        assert_eq!(code(client.encryption().rewrap(current).await), Code::InvalidArgument);
        let object = client.versions().get("a", &old.generation, None).await.unwrap();
        assert_eq!(object.body.bytes().await.unwrap(), "old");
        assert_eq!(read(&client, "b").await.as_deref(), Some("new"));
        // Not one byte was written.
        assert_eq!((world.stores[0].keys(), world.stores[0].count(Op::Put)), (stored, 4));
        client.close().await;
        let client = Client::open(with(LocalKeys::new("k3", OLD))).await.unwrap();
        assert_eq!(code(client.get("b", GetOptions::default()).await), Code::KeyUnavailable);
        assert_eq!(client.encryption().rewrap(RewrapOptions::default()).await.unwrap().failed, 4);
        assert_eq!(client.scrub().verify("b").await.unwrap()[0].outcome, "skipped");
        client.close().await;
        // Without any key the objects can still be looked at and deleted.
        client_without_keys(&world).await;
    })
    .await;
}

async fn client_without_keys(world: &World) {
    let client = world.open().await;
    let gets = world.stores[0].count(Op::Get);
    assert_eq!(code(client.get("b", GetOptions::default()).await), Code::KeyUnavailable);
    assert_eq!((world.stores[0].count(Op::Get), client.head("b").await.unwrap().size), (gets, 3));
    put(&client, "plain", "x").await;
    assert_eq!(read(&client, "plain").await.as_deref(), Some("x"));
    assert!(client.delete("b", None).await.unwrap().deleted);
    client.close().await;
}

struct Service;

impl KeyProvider for Service {
    fn wrap<'a>(&'a self, _: &'a [u8; 32], _: &'a [u8]) -> BoxFuture<'a, std::result::Result<WrappedKey, NativeError>> {
        Box::pin(async { Err("CANARY".into()) })
    }

    fn unwrap<'a>(
        &'a self,
        _: &'a WrappedKey,
        _: &'a [u8],
    ) -> BoxFuture<'a, std::result::Result<[u8; 32], NativeError>> {
        Box::pin(async { Err("CANARY".into()) })
    }
}

#[tokio::test]
async fn a_key_service_that_fails_stores_nothing() {
    let mut world = World::new(1, memory_db());
    world.config = world.config.transforms(Transforms::new(Service));
    let client = world.open().await;
    let error = client.put("k", "x", PutOptions::default()).await.unwrap_err();
    assert_eq!(error.code(), Code::KeyUnavailable);
    assert!(!format!("{error} {error:?}").contains("CANARY"));
    assert_eq!(world.stores[0].count(Op::Put), 0);
    world.settle(&client).await;
    check_usage(&client).await;
}

#[tokio::test]
async fn damage_is_found_before_anything_comes_out() {
    let mut world = World::new(1, memory_db());
    world.config = world.config.transforms(sealing(Codec::None));
    let client = world.open().await;
    client.put("k", text(200_000), PutOptions::default()).await.unwrap();
    let key = world.stores[0].keys().remove(0);
    let good = world.stores[0].objects.lock().unwrap()[&key].bytes.to_vec();
    for position in [10, good.len() - 40, good.len() - 1] {
        let mut bad = good.clone();
        bad[position] ^= 1;
        world.stores[0].objects.lock().unwrap().get_mut(&key).unwrap().bytes = bad.into();
        assert_eq!(code(client.get("k", GetOptions::default()).await), Code::Integrity, "{position}");
    }
}

#[tokio::test]
async fn a_crash_after_the_evidence() {
    let mut world = World::new(1, memory_db());
    world.config = world.config.transforms(sealing(Codec::Zstd));
    let client = world.open().await;
    crash(&client, "after-evidence", client.put("k", text(5000), PutOptions::default())).await;
    world.clock.advance(LEASE);
    client.run_maintenance(MaintenanceOptions::default()).await.unwrap();
    assert!(content(&client, "k", None).await == text(5000));
    check_usage(&client).await;
}

#[tokio::test]
async fn the_spool_leaves_nothing_and_has_a_limit() {
    let dir = TempDir::new("spool");
    std::fs::create_dir_all(&dir.0).unwrap();
    let files = || std::fs::read_dir(&dir.0).unwrap().count();
    let mut world = World::new(1, memory_db());
    world.config = world.config.transforms(sealing(Codec::Zstd).spool_dir(&dir.0).max_spool_bytes(200_000));
    let client = world.open().await;
    let error = client.put("k", noise(300_000), PutOptions::default()).await.unwrap_err();
    assert_eq!((error.code(), error.reasons()["a"].to_owned()), (Code::NoEligibleProvider, "OBJECT_TOO_LARGE".into()));
    assert!(error.context().unwrap().contains("max_spool_bytes"), "{error}");
    assert_eq!((world.stores[0].count(Op::Put), files()), (0, 0));
    // What counts is the size on the disk.
    client.put("k", text(1_000_000), PutOptions::default()).await.unwrap();
    let broken = futures_util::stream::iter([Ok(noise(100_000).into()), Err("disk of the caller".into())]);
    assert!(client.put("k", Body::stream(200_000, broken), PutOptions::default()).await.is_err());
    crash(&client, "after-upload", client.put("k", noise(100_000), PutOptions::default())).await;
    assert_eq!(files(), 0);
    world.settle(&client).await;
    check_usage(&client).await;
}

#[tokio::test]
async fn configuration() {
    let world = World::new(1, memory_db());
    let error = Client::open(world.config.clone().transforms(sealing(Codec::None).chunk_bytes(1))).await.unwrap_err();
    assert_eq!((error.code(), error.context()), (Code::InvalidConfig, Some("transforms.chunkBytes")));
    assert!(!format!("{:?} {:?}", LocalKeys::new("k", OLD), sealing(Codec::None)).contains("1, 1"));
}

#[tokio::test]
async fn encrypted_versions_with_copies_are_drained() {
    let mut world = World::new(3, memory_db());
    world.config = world.config.copies(2, 2).transforms(sealing(Codec::None));
    let client = world.open().await;
    client.versions().enable().await.unwrap();
    let first = put(&client, "k", "first").await;
    put(&client, "k", "second").await;
    client.versions().set_legal_hold("k", &first.generation, true).await.unwrap();
    let cordoned = World::set_mode(world.config.clone(), 0, ProviderMode::Cordoned);
    client.reload(cordoned).await.unwrap();
    let options = || DrainOptions { link_grace: Duration::ZERO, ..DrainOptions::default() };
    let job = client.drain().step("a", options()).await.unwrap();
    assert_eq!((job.state.as_str(), job.failed), ("done", 0), "{job:?}");
    world.settle(&client).await;
    assert!(world.stores[0].keys().is_empty());
    let object = client.versions().get("k", &first.generation, None).await.unwrap();
    assert_eq!(object.body.bytes().await.unwrap(), "first");
    assert_eq!(read(&client, "k").await.as_deref(), Some("second"));
    client.drain().detach("a").await.unwrap();
    check_usage(&client).await;
}

#[tokio::test]
async fn the_cache_holds_plaintext() {
    let mut world = World::new(1, memory_db());
    world.config = world.config.transforms(sealing(Codec::None)).cache(1000, 1000);
    let client = world.open().await;
    put(&client, "k", "body").await;
    for _ in 0..3 {
        assert_eq!(read(&client, "k").await.as_deref(), Some("body"));
    }
    // The footer and the records, once.
    assert_eq!(world.stores[0].count(Op::Get), 2);
}

/// A source that is opened again may give other bytes. They get another key.
#[tokio::test]
async fn a_key_never_seals_two_contents() {
    for copies in [1, 2] {
        let mut world = World::new(copies, memory_db());
        world.config = world.config.copies(copies, copies).transforms(sealing(Codec::None));
        let client = world.open().await;
        let opened = std::sync::Arc::new(std::sync::atomic::AtomicU8::new(b'0'));
        let source = opened.clone();
        let body = Body::factory(4, move || {
            let digit = source.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            std::future::ready(Ok(futures_util::stream::iter([Ok(vec![digit; 4].into())])))
        });
        world.stores[0].fail(Op::Put, Fault::Broken);
        let receipt = client.put("k", body, PutOptions::default()).await.unwrap();
        assert_eq!(receipt.copies as usize, copies);
        assert_eq!(read(&client, "k").await.as_deref(), Some("1111"));
        let mut sent: Vec<_> = world.stores.iter().flat_map(|store| store.log.lock().unwrap().clone()).collect();
        sent.retain(|(op, _)| *op == Op::Put);
        let generations: std::collections::BTreeSet<_> = sent.iter().map(|(_, key)| key).collect();
        // One reading for all copies, and a generation for each reading.
        assert_eq!((generations.len(), opened.load(std::sync::atomic::Ordering::Relaxed)), (2, b'2'));
        // Bytes in memory cannot change: they are sent again in place.
        world.stores[0].fail(Op::Put, Fault::Broken);
        client.put("k", "same", PutOptions::default()).await.unwrap();
        let after: usize = world.stores.iter().map(|store| store.count(Op::Put)).sum();
        assert_eq!(after - sent.len(), copies + 1);
        world.settle(&client).await;
        world.check_no_orphans_but_open(&client).await;
        check_usage(&client).await;
    }
}
