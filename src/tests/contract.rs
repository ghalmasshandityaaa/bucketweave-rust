//! Vectors that need a client or a database: actions, attempts and the taking of a lease.

use super::support::*;
use super::vectors::{cases, int, str};
use crate::catalog::{Transfer, transact};
use crate::domain::limits::Op;
use crate::domain::state::{Kind, State, take_lease};
use crate::ports::AccessRequest;
use crate::*;
use serde_json::{Value, json};
use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex};

#[tokio::test]
async fn every_call_asks_for_its_action() {
    let mut world = World::new(1, memory_db());
    let asked: Arc<Mutex<Vec<&'static str>>> = Arc::default();
    let log = asked.clone();
    world.config = world.config.authorizer(move |request: &AccessRequest| {
        log.lock().unwrap().push(request.action);
        true
    });
    let client = world.open().await.for_principal("p", BTreeMap::new());
    let upload = || PresignPutOptions { size: 6, ..Default::default() };
    for case in cases("actions.json") {
        let call = str(&case["input"]["call"]);
        client.put("k", "x", PutOptions::default()).await.unwrap();
        let ticket = client.presign_put("up", upload()).await.unwrap();
        world.stage(0, &ticket, "upload");
        let id = ticket.upload_id.as_str();
        asked.lock().unwrap().clear();
        match call {
            "get" => drop(client.get("k", Default::default()).await.unwrap()),
            "head" => drop(client.head("k").await.unwrap()),
            "exists" => assert!(client.exists("k").await.unwrap()),
            "transferStatus" => drop(client.transfer_status(id).await.unwrap()),
            "locate" => drop(client.locate("k").await.unwrap()),
            "explainRead" => drop(client.explain_read("k").await.unwrap()),
            "put" => drop(client.put("k", "y", Default::default()).await.unwrap()),
            "explainWrite" => drop(client.explain_write("k", Default::default()).await.unwrap()),
            "delete" => drop(client.delete("k", None).await.unwrap()),
            "list" => drop(client.list(Default::default()).await.unwrap()),
            "presignGet" => drop(client.presign_get("k", Default::default()).await.unwrap()),
            "presignPut" => drop(client.presign_put("k", upload()).await.unwrap()),
            "completeUpload" => drop(client.complete_upload(id, None).await.unwrap()),
            "abortUpload" => client.abort_upload(id, None).await.unwrap(),
            "usage" => drop(client.usage().await.unwrap()),
            "health" => drop(client.health(false).await.unwrap()),
            "inspect" => drop(client.inspect().await.unwrap()),
            "runMaintenance" => drop(client.run_maintenance(Default::default()).await.unwrap()),
            "cleanup" => drop(client.cleanup(Default::default()).await.unwrap()),
            "reload" => client.reload(world.config.clone()).await.unwrap(),
            "migrate" => {
                let denied = Client::migrate(&world.config, None).await.unwrap_err();
                assert_eq!(denied.code(), Code::AccessDenied);
                Client::migrate(&world.config, Some("p")).await.unwrap();
            }
            other => panic!("{other}"),
        }
        let asked = asked.lock().unwrap();
        assert!(!asked.is_empty(), "{call}");
        assert!(asked.iter().all(|action| case["expected"]["action"] == *action), "{call}: {asked:?}");
    }
}

fn fault(result: &Value, seen_by_head: &str) -> Fault {
    let wait = result["retryAfterMs"].as_u64();
    match str(&result["result"]) {
        "ok" => Fault::Fine,
        "connect" => Fault::Refuse,
        "transient" => match seen_by_head {
            "ok" => Fault::Lost,
            "different" => Fault::Garbled,
            _ => Fault::Broken,
        },
        "throttled" => Fault::Answer(429, None, wait),
        "quota" => Fault::Answer(507, None, None),
        "auth" => Fault::Answer(403, None, None),
        "invalid" => Fault::Answer(400, None, None),
        other => panic!("{other}"),
    }
}

#[tokio::test]
async fn attempts() {
    for case in cases("attempts.json") {
        let (name, input, expected) = (&case["name"], &case["input"], &case["expected"]);
        let targets = input["targets"].as_array().unwrap();
        let providers = targets.iter().map(|t| provider(str(&t["id"])).billing_group(str(&t["billingGroup"])));
        let mut world = World::with(providers.collect(), memory_db());
        world.config = world.config.random(Unit(0.9));
        // The scripts are one list over all stores, so every store takes from the same ones.
        let script = |list: &str| -> VecDeque<Value> { input[list].as_array().unwrap().iter().cloned().collect() };
        let (mut puts, mut heads) = (script("puts"), script("heads"));
        let requests = expected["requests"].as_array().unwrap();
        for request in requests {
            let at = targets.iter().position(|t| t["id"] == request["target"]).unwrap();
            if request["op"] == "put" {
                let failed = ["transient", "connect"];
                let answer = heads.iter().map(|h| str(&h["result"])).find(|r| !failed.contains(r));
                let next = puts.pop_front().unwrap();
                world.stores[at].fail(Op::Put, fault(&next, answer.unwrap_or("absent")));
            } else {
                let next = heads.pop_front().unwrap();
                let next = match str(&next["result"]) {
                    "ok" | "absent" | "different" => Fault::Fine,
                    "connect" => Fault::Refuse,
                    _ => Fault::Broken,
                };
                world.stores[at].fail(Op::Head, next);
            }
        }
        let client = world.open().await;
        let body = match input["replayable"].as_bool().unwrap() {
            true => Body::bytes("content"),
            false => Body::stream(7, futures_util::stream::iter([Ok("content".into())])),
        };
        let result = client.put("k", body, PutOptions::default()).await;
        check_usage(&client).await;

        let mut sent = Vec::new();
        for (store, target) in world.stores.iter().zip(targets) {
            let times = store.times.lock().unwrap();
            let log = store.log.lock().unwrap();
            sent.extend(log.iter().zip(times.iter()).map(|((op, key), at)| (*at, *op, key.clone(), target)));
        }
        // In the order of time; at the same time, the order of the targets is the order of use.
        sent.sort_by_key(|(at, ..)| *at);
        let mut keys: Vec<String> = Vec::new();
        let mut last = T0;
        let mut found = Vec::new();
        for (at, op, key, target) in sent {
            if !keys.contains(&key) {
                keys.push(key.clone());
            }
            let wait = match at - last {
                0 => "none",
                1000 => "retry-after",
                _ => "backoff",
            };
            let identity = keys.iter().position(|known| *known == key).unwrap() + 1;
            let waited = at - last;
            last = at;
            let mut request = json!({
                "op": op.as_str(), "target": target["id"], "identity": identity, "wait": wait,
            });
            if wait == "backoff" {
                // The random number is 0.9 of the cap, rounded down.
                request["capMs"] = ((waited as f64 / 0.9).ceil() as i64).into();
            }
            found.push(request);
        }
        assert_eq!(json!(found), expected["requests"], "{name}");
        match result {
            Ok(_) => assert_eq!(expected["result"], "verifying", "{name}"),
            Err(error) => assert_eq!(expected["error"], error.code().as_str(), "{name}"),
        }
        let db = &client.engine().db;
        let cleanups = keys.iter().enumerate().map(|(index, key)| {
            let sql = format!(
                "SELECT CASE WHEN final_after IS NULL THEN 0 ELSE final_after - created_at END \
                 FROM bucketweave_transfers WHERE state = 'pending' AND physical_key = '{key}'"
            );
            async move { (index + 1, ints(db, &sql).await) }
        });
        let mut found = Vec::new();
        for (identity, late) in futures_util::future::join_all(cleanups).await {
            for late in late {
                assert!(late == 0 || late == 3_600_000);
                found.push(json!({ "identity": identity, "late": late > 0 }));
            }
        }
        assert_eq!(json!(found), expected["cleanup"], "{name}");
    }
}

#[tokio::test]
async fn a_lease_is_taken_by_whoever_read_the_row_as_it_is() {
    on_every_database("take", |database| async move {
        let world = World::new(1, database);
        let client = world.open().await;
        let db = &client.engine().db;
        client.put("k", "x", PutOptions::default()).await.unwrap();
        let id = texts(db, "SELECT id FROM bucketweave_transfers").await.remove(0);
        let template = db.read_transfer("test", &id).await.unwrap().unwrap();
        for case in cases("transitions.json") {
            let input = &case["input"];
            if input["kind"] != "take" {
                continue;
            }
            let row = |value: &Value| Transfer {
                id: crate::domain::names::random_id(),
                kind: if value["state"] == "pending" { Kind::Cleanup } else { Kind::Direct },
                state: State::parse(str(&value["state"])).unwrap(),
                lease_owner: value["leaseOwner"].as_str().map(Into::into),
                lease_until: int(&value["leaseUntil"]),
                fence: int(&value["fence"]),
                ..template.clone()
            };
            let current = row(&input["current"]);
            let read = Transfer { id: current.id.clone(), ..row(&input["read"]) };
            let now = int(&input["now"]);
            let fence = take_lease(read.lease_owner.is_some(), read.lease_until, read.fence, now);
            let mut next = read.clone();
            next.lease_owner = Some("me".into());
            next.lease_until = now + 60_000;
            next.fence = fence.unwrap_or(read.fence);
            let taken = transact!(db, tx => {
                tx.insert_transfer(&current).await?;
                Ok(fence.is_some() && tx.take_transfer(&next, &read, now).await?)
            })
            .unwrap();
            assert_eq!(taken, case["expected"]["taken"], "{}", case["name"]);
            let stored = db.read_transfer("test", &current.id).await.unwrap().unwrap();
            if taken {
                assert_eq!(stored.fence, int(&case["expected"]["fence"]), "{}", case["name"]);
                assert_eq!(stored.lease_owner.as_deref(), Some("me"));
            } else {
                assert_eq!(stored.lease_owner, current.lease_owner, "{}", case["name"]);
            }
        }
        client.close().await;
    })
    .await;
}
