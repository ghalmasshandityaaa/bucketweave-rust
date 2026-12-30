//! Lifecycle rules.

use super::support::*;
use crate::domain::lifecycle::common_prefix;
use crate::*;
use serde_json::json;
use std::collections::BTreeMap;
use std::time::Duration;

const ONE_DAY: Duration = Duration::from_millis(DAY as u64);

fn tagged(name: &str, value: &str) -> PutOptions {
    PutOptions { tags: BTreeMap::from([(name.to_owned(), value.to_owned())]), ..Default::default() }
}

fn rule(id: &str) -> LifecycleRule {
    LifecycleRule { id: id.into(), ..Default::default() }
}

fn old(id: &str, prefix: &str, noncurrent: Noncurrent) -> LifecycleRule {
    LifecycleRule { prefix: Some(prefix.into()), noncurrent: Some(noncurrent), ..rule(id) }
}

async fn plan(client: &Client, rules: &[LifecycleRule]) -> LifecyclePlan {
    client.lifecycle().plan(rules, LifecyclePlanOptions::default()).await.unwrap()
}

async fn planned(client: &Client, rule: LifecycleRule) -> Vec<(String, i64)> {
    plan(client, &[rule]).await.actions.into_iter().map(|action| (action.key, action.revision)).collect()
}

async fn outcomes(client: &Client, plan: &LifecyclePlan) -> Vec<(String, &'static str)> {
    let results = client.lifecycle().apply(plan, LifecycleBounds::default()).await.unwrap();
    results.into_iter().map(|result| (result.action.key, result.outcome)).collect()
}

async fn keys(client: &Client) -> Vec<String> {
    client.list(ListOptions::default()).await.unwrap().objects.into_iter().map(|object| object.key).collect()
}

#[tokio::test]
async fn every_condition_has_to_hold() {
    let world = World::new(1, memory_db());
    let client = world.open().await;
    let ten = "x".repeat(10);
    client.put("log/old", ten.clone(), tagged("keep", "no")).await.unwrap();
    client.put("log/tagged", ten.clone(), tagged("keep", "yes")).await.unwrap();
    client.put("log/small", "x", tagged("keep", "no")).await.unwrap();
    client.put("doc/old", ten.clone(), tagged("keep", "no")).await.unwrap();
    world.clock.advance(DAY);
    client.put("log/new", ten.clone(), tagged("keep", "no")).await.unwrap();
    world.clock.advance(1);
    let whole = LifecycleRule {
        prefix: Some("log/".into()),
        tags: tagged("keep", "no").tags,
        older_than: Some(ONE_DAY),
        min_size: Some(10),
        max_size: Some(10),
        ..rule("r")
    };
    assert_eq!(planned(&client, whole.clone()).await, [("log/old".to_owned(), 1)]);
    let small = LifecycleRule { max_size: Some(1), ..rule("s") };
    assert_eq!(planned(&client, small).await, [("log/small".to_owned(), 1)]);
    assert_eq!(planned(&client, LifecycleRule { prefix: Some(String::new()), ..rule("all") }).await.len(), 5);
    // Overwriting makes an object young again, however long its key exists.
    client.put("log/old", ten, tagged("keep", "no")).await.unwrap();
    assert!(planned(&client, whole).await.is_empty());

    let mistakes = [
        vec![],
        vec![rule("empty")],
        vec![LifecycleRule { prefix: Some("x".into()), ..rule("Bad id") }],
        vec![LifecycleRule { max_size: Some(1), ..rule("r") }, LifecycleRule { min_size: Some(1), ..rule("r") }],
        vec![LifecycleRule { noncurrent: Some(Noncurrent::default()), ..rule("r") }],
    ];
    for rules in mistakes {
        let error = client.lifecycle().plan(&rules, LifecyclePlanOptions::default()).await.unwrap_err();
        assert_eq!(error.code(), Code::InvalidArgument, "{rules:?}");
        assert_eq!(client.lifecycle().start("n", &rules).await.unwrap_err().code(), Code::InvalidArgument);
    }
}

#[test]
fn a_rule_keeps_its_stored_form() {
    let whole = LifecycleRule {
        id: "r".into(),
        prefix: Some("log/".into()),
        tags: tagged("a", "b").tags,
        older_than: Some(Duration::from_millis(5)),
        min_size: Some(1),
        max_size: Some(2),
        noncurrent: Some(Noncurrent { keep_last: Some(3), older_than: Some(Duration::from_millis(4)) }),
    };
    let stored = json!({
        "id": "r",
        "match": {"prefix": "log/", "tags": {"a": "b"}, "olderThanMs": "5", "minSize": "1", "maxSize": "2"},
        "noncurrent": {"keepLast": "3", "olderThanMs": "4"},
    });
    assert_eq!(whole.document(), stored);
    let everything = LifecycleRule { prefix: Some(String::new()), ..rule("r") };
    let last = old("r", "", Noncurrent { keep_last: Some(0), ..Default::default() });
    for rule in [whole, everything, last] {
        assert_eq!(LifecycleRule::parse(&rule.document()), Some(rule));
    }
    // A condition of a newer version must not be left out.
    assert_eq!(LifecycleRule::parse(&json!({"id": "r", "match": {"prefix": "a", "newer": "1"}})), None);
    let with = |prefix: &str| LifecycleRule { prefix: Some(prefix.into()), ..rule("r") };
    assert_eq!(common_prefix(&[with("log/ä"), with("log/ö"), with("log/äb")]), "log/");
    assert_eq!(common_prefix(&[with("log/"), rule("r")]), "");
}

#[tokio::test]
async fn a_plan_changes_nothing_and_applying_checks_again() {
    on_every_database("rules", |database| async move {
        let world = World::new(1, database);
        let client = world.open().await;
        for number in 0..4 {
            client.put(&format!("k{number}"), "xy", PutOptions::default()).await.unwrap();
        }
        world.clock.advance(DAY);
        let rules = [LifecycleRule { older_than: Some(Duration::from_millis(1)), ..rule("r") }];
        let first = LifecyclePlanOptions { max_actions: 3, ..Default::default() };
        let first = client.lifecycle().plan(&rules, first).await.unwrap();
        assert_eq!((first.actions.len(), keys(&client).await.len()), (3, 4));
        let rest = LifecyclePlanOptions { cursor: first.cursor.clone(), ..Default::default() };
        let rest = client.lifecycle().plan(&rules, rest).await.unwrap();
        assert_eq!((rest.actions.len(), rest.actions[0].key.as_str(), rest.cursor.as_deref()), (1, "k3", None));
        client.put("k1", "new", PutOptions::default()).await.unwrap();
        let done = |key: &str, outcome| (key.to_owned(), outcome);
        let wanted = [done("k0", "deleted"), done("k1", "changed"), done("k2", "deleted")];
        assert_eq!(outcomes(&client, &first).await, wanted);
        assert_eq!(keys(&client).await, ["k1", "k3"]);
        let bounds = LifecycleBounds { max_bytes: Some(1), ..Default::default() };
        assert!(client.lifecycle().apply(&rest, bounds).await.unwrap().is_empty());
        check_usage(&client).await;
    })
    .await;
}

#[tokio::test]
async fn rules_as_a_job() {
    on_every_database("rulesjob", |database| async move {
        let world = World::new(1, database);
        let client = world.open().await;
        client.outbox().enable().await.unwrap();
        for number in 0..9 {
            let options = tagged("old", if number % 2 == 0 { "yes" } else { "no" });
            client.put(&format!("k{number}"), "x", options).await.unwrap();
        }
        let held = client.put("k9", "x", tagged("old", "yes")).await.unwrap().generation;
        client.versions().set_legal_hold("k9", &held, true).await.unwrap();
        world.clock.advance(DAY);
        let rules = [LifecycleRule {
            tags: tagged("old", "yes").tags,
            older_than: Some(Duration::from_millis(1)),
            ..rule("r")
        }];
        let job = client.lifecycle().start("nightly", &rules).await.unwrap();
        assert_eq!(client.lifecycle().start("nightly", &rules).await.unwrap().id, job.id);
        let others = [LifecycleRule { max_size: Some(9), ..rule("r") }];
        assert_eq!(client.lifecycle().start("nightly", &others).await.unwrap_err().code(), Code::Conflict);
        client.jobs().run(&job.id, 3).await.unwrap();
        let other = world.open().await;
        while other.jobs().get(&job.id).await.unwrap().state != "done" {
            other.run_maintenance(MaintenanceOptions::default()).await.unwrap();
        }
        assert_eq!(keys(&client).await, ["k1", "k3", "k5", "k7", "k9"]);
        assert_eq!(other.jobs().get(&job.id).await.unwrap().done, 5);
        let sql = "SELECT payload FROM bucketweave_outbox WHERE event_type = 'object.deleted'";
        let payloads = texts(&client.engine().db, sql).await;
        assert_eq!(payloads.len(), 5);
        // Only what maintenance did says so, and not the steps that the caller ran.
        let by_maintenance = payloads.iter().filter(|payload| payload.contains(r#""origin":"maintenance""#)).count();
        assert!((1..5).contains(&by_maintenance), "{payloads:?}");
        // What a hold keeps is all that is skipped.
        assert_eq!(other.jobs().get(&job.id).await.unwrap().skipped, 1);
        check_usage(&client).await;
    })
    .await;
}

/// Asked once, with what the rules have in common and without a key.
#[tokio::test]
async fn an_allowance_covers_a_prefix() {
    let mut world = World::new(1, memory_db());
    type Asked = Vec<(&'static str, Option<String>)>;
    let seen: std::sync::Arc<std::sync::Mutex<Asked>> = Default::default();
    let log = seen.clone();
    world.config = world.config.authorizer(move |request: &crate::ports::AccessRequest| {
        if request.key.is_none() {
            log.lock().unwrap().push((request.action, request.prefix.clone()));
        }
        request.principal == "all" || request.action == "maintain"
    });
    let client = world.open().await;
    let all = client.for_principal("all", BTreeMap::new());
    put(&all, "log/a", "x").await;
    put(&all, "log/b", "x").await;
    let rules = [LifecycleRule { prefix: Some("log/".into()), ..rule("r") }];
    let some = client.for_principal("some", BTreeMap::new());
    let made = plan(&some, &rules).await;
    assert_eq!(code(some.lifecycle().apply(&made, LifecycleBounds::default()).await), Code::AccessDenied);
    assert_eq!(code(some.lifecycle().start("n", &rules).await), Code::AccessDenied);
    seen.lock().unwrap().clear();
    assert_eq!(outcomes(&all, &made).await.len(), 2);
    let prefix = Some("log/".to_owned());
    assert_eq!(*seen.lock().unwrap(), [("maintain", prefix.clone()), ("delete", prefix)]);
}
