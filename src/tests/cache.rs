//! The cache of content.

use super::support::*;
use crate::domain::limits::Op;
use crate::ports::AccessRequest;
use crate::*;
use std::collections::BTreeMap;

fn cached(max: u64, largest: u64) -> World {
    let mut world = World::new(1, memory_db());
    world.config = world.config.cache(max, largest);
    world
}

#[tokio::test]
async fn what_is_kept() {
    let world = cached(100, 40);
    let client = world.open().await;
    put(&client, "k", "0123456789").await;
    for _ in 0..3 {
        assert_eq!(read(&client, "k").await.as_deref(), Some("0123456789"));
        let options = GetOptions { range: Some(ByteRange::Inclusive(2, 4)), ..GetOptions::default() };
        assert_eq!(client.get("k", options).await.unwrap().body.bytes().await.unwrap(), "234");
    }
    assert_eq!(world.stores[0].count(Op::Get), 2);
    let stats = client.cache_stats().unwrap();
    assert_eq!((stats.entries, stats.bytes, stats.hits, stats.misses), (2, 13, 4, 2));
    put(&client, "k", "new").await;
    assert_eq!(read(&client, "k").await.as_deref(), Some("new"));
    client.delete("k", None).await.unwrap();
    assert_eq!(read(&client, "k").await, None);
    put(&client, "large", &"x".repeat(41)).await;
    for _ in 0..2 {
        read(&client, "large").await;
    }
    assert_eq!(world.stores[0].count(Op::Get), 5);
    client.clear_cache();
    assert_eq!(client.cache_stats().unwrap().bytes, 0);
}

#[tokio::test]
async fn it_stays_within_its_size() {
    let world = cached(100, 40);
    let client = world.open().await;
    for number in 0..5 {
        put(&client, &number.to_string(), &"x".repeat(40)).await;
        read(&client, &number.to_string()).await;
        read(&client, "0").await;
    }
    assert_eq!(client.cache_stats().unwrap().bytes, 80);
    let gets = world.stores[0].count(Op::Get);
    read(&client, "0").await;
    assert_eq!(world.stores[0].count(Op::Get), gets);
    read(&client, "1").await;
    assert_eq!(world.stores[0].count(Op::Get), gets + 1);
}

#[tokio::test]
async fn only_complete_and_verified_bytes() {
    let world = cached(1000, 1000);
    let client = world.open().await;
    put(&client, "k", "body").await;
    drop(client.get("k", GetOptions::default()).await.unwrap());
    assert_eq!(client.cache_stats().unwrap().entries, 0);
    world.stores[0].fail(Op::Get, Fault::Corrupt);
    let object = client.get("k", GetOptions::default()).await.unwrap();
    assert_eq!(code(object.body.bytes().await), Code::Integrity);
    assert_eq!(client.cache_stats().unwrap().entries, 0);
    assert_eq!(read(&client, "k").await.as_deref(), Some("body"));
}

#[tokio::test]
async fn the_authorizer_is_asked_first() {
    let mut world = cached(1000, 1000);
    world.config = world.config.authorizer(|request: &AccessRequest| request.principal == "me");
    let client = world.open().await;
    let [me, you] = ["me", "you"].map(|name| client.for_principal(name, BTreeMap::new()));
    put(&me, "k", "body").await;
    read(&me, "k").await;
    assert_eq!(code(you.get("k", GetOptions::default()).await), Code::AccessDenied);
}
