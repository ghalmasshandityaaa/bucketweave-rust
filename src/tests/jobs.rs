//! Long work: leases, fences, retries, steering, and maintenance.

use super::support::*;
use super::vectors::{cases, str};
use crate::domain::jobs::JobKey;
use crate::domain::limits::Op;
use crate::engine::Engine;
use crate::usecases::jobs::{Bounds, Handler, NewJob, Step, Turn};
use crate::*;
use futures_util::future::BoxFuture;
use serde_json::json;
use std::sync::{Arc, Mutex};
use tokio::time::Instant;

#[test]
fn dedupe_keys() {
    for case in cases("job-keys.json") {
        let input = &case["input"];
        let get = |name: &str| str(&input[name]);
        let about = match get("kind") {
            "repair" => JobKey::Repair(get("generation")),
            "backfill" => JobKey::Backfill,
            "drain" => JobKey::Drain(get("targetFp")),
            "move-prefix" => JobKey::MovePrefix { from: get("from"), to: get("to") },
            "sync" => JobKey::Sync(get("name")),
            "lifecycle" => JobKey::Lifecycle(get("name")),
            "scrub" => JobKey::Scrub,
            "import" => JobKey::Import { target_fp: get("targetFp"), prefix: get("prefix") },
            other => panic!("{other}"),
        };
        assert_eq!(about.dedupe_key(), str(&case["expected"]["dedupeKey"]), "{}", case["name"]);
        assert_eq!(about.kind(), get("kind"));
    }
}

/// Counts to a number, 10 bytes each.
struct Count(i64);

impl Handler for Count {
    fn step<'a>(&'a self, _: &'a Arc<Engine>, turn: &'a mut Turn) -> BoxFuture<'a, Result<Step>> {
        Box::pin(async move {
            let at = turn.job.position.as_deref().map_or(0, |text| text.parse().unwrap()) + 1;
            Ok(Step { position: Some(at.to_string()), done: 1, bytes: 10, finished: at == self.0, ..Step::default() })
        })
    }
}

struct Bad;

impl Handler for Bad {
    fn step<'a>(&'a self, _: &'a Arc<Engine>, _: &'a mut Turn) -> BoxFuture<'a, Result<Step>> {
        Box::pin(async { Err(Error::new(Code::ProviderUnavailable)) })
    }
}

struct Later;

impl Handler for Later {
    fn step<'a>(&'a self, _: &'a Arc<Engine>, _: &'a mut Turn) -> BoxFuture<'a, Result<Step>> {
        Box::pin(async { Ok(Step { wait_ms: 5000, ..Step::default() }) })
    }
}

/// Lets something happen while its step runs.
struct During<F>(F);

impl<F> Handler for During<F>
where
    F: Fn(String) -> BoxFuture<'static, ()> + Send + Sync,
{
    fn step<'a>(&'a self, _: &'a Arc<Engine>, turn: &'a mut Turn) -> BoxFuture<'a, Result<Step>> {
        let other = (self.0)(turn.job.id.clone());
        Box::pin(async move {
            other.await;
            Ok(Step { position: Some("77".into()), done: 1, ..Step::default() })
        })
    }
}

async fn start(client: &Client, name: &str) -> String {
    let engine = client.engine();
    let call = engine.begin(&None).unwrap();
    engine.start_job(&call, &NewJob::new(JobKey::Sync(name), json!({}))).await.unwrap().id
}

async fn work(client: &Client, id: &str, handler: &dyn Handler, items: i64, bytes: Option<i64>) -> Result<Turn> {
    let engine = client.engine();
    let call = engine.begin(&None).unwrap();
    let job = engine.job(&call, id).await?;
    let until = Instant::now() + std::time::Duration::from_secs(60);
    engine.run_job(&call, &job, handler, &Bounds { items, bytes, until }).await
}

#[tokio::test]
async fn a_job_goes_on_where_it_stopped() {
    on_every_database("jobs", |database| async move {
        let world = World::new(1, database);
        let client = world.open().await;
        let id = start(&client, "x").await;
        assert_eq!(start(&client, "x").await, id);
        let turn = work(&client, &id, &Count(5), 2, None).await.unwrap();
        assert_eq!((turn.job.position.as_deref(), turn.job.lease_owner, turn.job.fence), (Some("2"), None, 0));
        let turn = work(&client, &id, &Count(5), 100, Some(10)).await.unwrap();
        assert_eq!(turn.job.position.as_deref(), Some("3"));
        let info = client.jobs().get(&id).await.unwrap();
        assert_eq!((info.state.as_str(), info.done, info.bytes), ("pending", 3, 30));
        let other = world.open().await;
        work(&other, &id, &Count(5), 100, None).await.unwrap();
        let info = client.jobs().get(&id).await.unwrap();
        assert_eq!((info.state.as_str(), info.done), ("done", 5));
        // The name is free again.
        assert_ne!(start(&client, "x").await, id);
        assert_eq!(
            client.jobs().list(JobFilter { state: Some("done".into()), ..Default::default() }).await.unwrap().len(),
            1
        );
        other.close().await;
        client.close().await;
    })
    .await;
}

#[tokio::test]
async fn a_lease_is_for_one() {
    let world = World::new(1, memory_db());
    let client = world.open().await;
    let id = start(&client, "x").await;
    let (other, clock) = (client.clone(), world.clock.clone());
    let handler = During(move |id: String| {
        let (client, clock) = (other.clone(), clock.clone());
        Box::pin(async move {
            assert_eq!(code(work(&client, &id, &Count(9), 1, None).await.map(|_| ())), Code::InProgress);
            clock.advance(60_000);
            // The lease has ended: somebody else goes on, and this result does not count.
            work(&client, &id, &Count(9), 1, None).await.unwrap();
        }) as BoxFuture<'static, ()>
    });
    let turn = work(&client, &id, &handler, 100, None).await.unwrap();
    assert_eq!((turn.job.position.as_deref(), turn.job.fence, turn.job.lease_owner), (Some("1"), 1, None));
}

#[tokio::test]
async fn failures_wait_longer_each_time_and_then_give_up() {
    let events: Arc<Mutex<Vec<String>>> = Arc::default();
    let log = events.clone();
    let mut world = World::new(1, memory_db());
    world.config = world.config.on_event(move |event| log.lock().unwrap().push(event.kind.to_owned()));
    let client = world.open().await;
    let id = start(&client, "x").await;
    for round in 0..10 {
        let before = world.clock.0.load(std::sync::atomic::Ordering::SeqCst);
        let job = work(&client, &id, &Bad, 100, None).await.unwrap().job;
        assert_eq!(job.next_at - before, 3_600_000.min(30_000 << round), "{round}");
        world.clock.advance(3_600_000);
    }
    let info = client.jobs().get(&id).await.unwrap();
    assert_eq!(
        (info.state.as_str(), info.attempt, info.last_error.as_deref()),
        ("failed", 10, Some("PROVIDER_UNAVAILABLE"))
    );
    assert_eq!(*events.lock().unwrap(), ["job.failed"]);
    assert_eq!(code(work(&client, &id, &Bad, 1, None).await.map(|_| ())), Code::Conflict);
    assert_eq!(client.jobs().retry(&id).await.unwrap().state, "pending");
    work(&client, &id, &Count(3), 1, None).await.unwrap();
    assert_eq!(client.jobs().get(&id).await.unwrap().attempt, 0);
}

#[tokio::test]
async fn pause_and_cancel_reach_a_running_job() {
    let world = World::new(1, memory_db());
    let client = world.open().await;
    let id = start(&client, "x").await;
    let other = client.clone();
    let handler = During(move |id: String| {
        let client = other.clone();
        Box::pin(async move {
            assert_eq!(client.jobs().get(&id).await.unwrap().state, "running");
            client.jobs().pause(&id).await.unwrap();
        }) as BoxFuture<'static, ()>
    });
    let turn = work(&client, &id, &handler, 100, None).await.unwrap();
    assert_eq!((turn.job.state.as_str(), turn.job.position), ("paused", None));
    assert_eq!(code(work(&client, &id, &Count(2), 1, None).await.map(|_| ())), Code::Conflict);
    client.jobs().resume(&id).await.unwrap();
    for _ in 0..2 {
        assert_eq!(client.jobs().cancel(&id).await.unwrap().state, "cancelled");
    }
    assert_eq!(code(client.jobs().resume(&id).await), Code::Conflict);
    assert_eq!(code(client.jobs().pause(&id).await), Code::Conflict);
    assert_eq!(code(client.jobs().get(&"0".repeat(32)).await), Code::NotFound);
}

#[tokio::test]
async fn a_step_that_has_to_wait() {
    let world = World::new(1, memory_db());
    let client = world.open().await;
    let id = start(&client, "x").await;
    let job = work(&client, &id, &Later, 100, None).await.unwrap().job;
    assert_eq!((job.next_at, job.lease_owner, job.attempt), (T0 + 5000, None, 0));
}

#[tokio::test]
async fn maintenance_runs_what_is_due_and_prunes_what_is_over() {
    let world = World::new(1, memory_db());
    let client = world.open().await;
    assert!(client.jobs().list(JobFilter::default()).await.unwrap().is_empty());
    assert!(client.inspect().await.unwrap().features.is_empty());
    put(&client, "k", "body").await;
    let scrub = client.scrub().start("").await.unwrap();
    let sync = start(&client, "x").await;
    client.run_maintenance(MaintenanceOptions::default()).await.unwrap();
    let done = client.jobs().get(&scrub.id).await.unwrap();
    assert_eq!((done.state.as_str(), done.done), ("done", 1));
    // Its source comes with the caller.
    assert_eq!(client.jobs().get(&sync).await.unwrap().state, "pending");
    world.clock.advance(8 * DAY);
    client.run_maintenance(MaintenanceOptions::default()).await.unwrap();
    let kinds: Vec<_> =
        client.jobs().list(JobFilter::default()).await.unwrap().into_iter().map(|job| job.kind).collect();
    assert_eq!(kinds, ["sync"]);
}

/// Time that runs out is not the fault of an object.
#[tokio::test]
async fn an_item_that_ran_out_of_time_is_met_again() {
    let mut world = World::new(1, memory_db());
    let timeouts = Timeouts { operation: std::time::Duration::from_millis(300), ..Timeouts::default() };
    world.config = world.config.timeouts(timeouts);
    let client = world.open().await;
    put(&client, "a/1", "body").await;
    let moving = client.move_prefix("a/", "b/", false).await.unwrap();
    let scrub = client.scrub().start("").await.unwrap();
    for (job, op) in [(moving, Op::Copy), (scrub, Op::Get)] {
        world.stores[0].fail(op, Fault::Hold(Arc::default()));
        let stopped = client.jobs().run(&job.id, 10).await.unwrap();
        assert_eq!((stopped.position, stopped.failed, stopped.attempt), (None, 0, 1), "{}", job.kind);
        assert_eq!(stopped.last_error.as_deref(), Some("TIMEOUT"));
        world.clock.advance(3_700_000);
        let done = finish(&client, &job).await;
        assert_eq!((done.state.as_str(), done.done), ("done", 1), "{}", job.kind);
    }
    check_usage(&client).await;
}

#[tokio::test]
async fn open_work_with_other_options_is_not_continued_silently() {
    let world = World::new(1, memory_db());
    let client = world.open().await;
    let first = client.scrub().start("a/").await.unwrap();
    assert_eq!(client.scrub().start("a/").await.unwrap().id, first.id);
    let error = client.scrub().start("b/").await.unwrap_err();
    assert_eq!((error.code(), error.operation_id()), (Code::Conflict, Some(first.id.as_str())));
    client.replicas().backfill("", Some(2)).await.unwrap();
    assert_eq!(code(client.replicas().backfill("", Some(3)).await), Code::Conflict);
    client.move_prefix("a/", "b/", false).await.unwrap();
    assert_eq!(code(client.move_prefix("a/", "b/", true).await), Code::Conflict);
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn manual_migrations_name_the_missing_table() {
    let dir = TempDir::new("manual");
    let world = World::new(1, Database::Path(dir.0.join("routes.sqlite3")));
    let manual = world.config.clone().migrations(Migrations::Manual);
    Client::migrate(&manual, None).await.unwrap();
    let client = Client::open(manual.clone()).await.unwrap();
    let error = client.scrub().start("").await.unwrap_err();
    assert_eq!(error.code(), Code::Schema);
    assert!(error.context().unwrap().contains("0005_jobs"), "{error}");
    Client::migrate(&manual.clone().feature("jobs"), None).await.unwrap();
    client.scrub().start("").await.unwrap();
}
