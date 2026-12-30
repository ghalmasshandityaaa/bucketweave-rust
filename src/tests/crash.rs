//! Operations that stop half way: at named points, and at every await.

use super::support::*;
use crate::domain::limits::Op;
use crate::*;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

#[tokio::test]
async fn a_new_client_finishes_or_cleans_up_a_put() {
    on_every_database("crash", |database| async move {
        for (point, published) in
            [("after-admission", false), ("after-upload", false), ("after-evidence", true), ("after-publication", true)]
        {
            let world = World::new(1, database.clone());
            let client = world.open().await;
            let key = format!("key/{point}");
            client.put(&key, "old", PutOptions::default()).await.unwrap();
            crash(&client, point, client.put(&key, "new", PutOptions::default())).await;
            check_usage(&client).await;
            drop(client);

            let client = world.open().await;
            let at_once = if point == "after-publication" { "new" } else { "old" };
            assert_eq!(read(&client, &key).await.as_deref(), Some(at_once), "{point}");
            // The lease still runs: nobody may touch the operation yet.
            client.run_maintenance(MaintenanceOptions::default()).await.unwrap();
            assert_eq!(read(&client, &key).await.as_deref(), Some(at_once), "{point}");
            world.clock.advance(LEASE);
            client.run_maintenance(MaintenanceOptions::default()).await.unwrap();
            let expected = if published { "new" } else { "old" };
            assert_eq!(read(&client, &key).await.as_deref(), Some(expected), "{point}");
            check_usage(&client).await;
            world.settle(&client).await;
            check_usage(&client).await;
            assert_eq!(world.stores[0].keys().len(), 1, "{point}");
            client.delete(&key, None).await.unwrap();
            assert!(world.stores[0].keys().is_empty());
            client.close().await;
        }
    })
    .await;
}

#[tokio::test]
async fn the_same_token_goes_on_after_a_crash() {
    let options = || PutOptions { idempotency_token: Some("order-1".into()), ..Default::default() };
    for (point, puts, attempt) in
        [("after-admission", 1, 2), ("after-upload", 2, 2), ("after-evidence", 1, 1), ("after-publication", 1, 1)]
    {
        let dir = TempDir::new("token");
        let world = World::new(1, Database::Path(dir.0.join("routes.sqlite3")));
        let client = world.open().await;
        crash(&client, point, client.put("k", "content", options())).await;
        drop(client);
        let client = world.open().await;
        let busy = client.put("k", "content", options()).await;
        if point == "after-publication" {
            assert!(busy.unwrap().replayed);
        } else {
            let busy = busy.unwrap_err();
            assert_eq!(busy.code(), Code::InProgress, "{point}");
            assert!(busy.operation_id().is_some());
        }
        world.clock.advance(LEASE);
        let receipt = client.put("k", "content", options()).await.unwrap();
        assert_eq!(world.stores[0].count(Op::Put), puts, "{point}");
        let status = client.transfer_status(&receipt.operation_id).await.unwrap();
        assert_eq!((status.attempt, status.state), (attempt, "committed"), "{point}");
        let again = client.put("k", "content", options()).await.unwrap();
        assert!(again.replayed);
        assert_eq!(again.generation, receipt.generation);
        let other = client.put("k", "other!!", options()).await;
        assert!(other.is_ok(), "size and key are the same, no hash was declared");
        let other = client.put("k", "longer content", options()).await.unwrap_err();
        assert_eq!(other.code(), Code::IdempotencyMismatch);
        world.settle(&client).await;
        assert_eq!(world.stores[0].keys().len(), 1, "{point}");
        check_usage(&client).await;
    }
}

#[tokio::test]
async fn a_delete_that_stopped_is_finished_later() {
    on_every_database("crash_delete", |database| async move {
        let world = World::new(1, database);
        let client = world.open().await;
        client.put("k", "content", PutOptions::default()).await.unwrap();
        crash(&client, "after-delete", client.delete("k", None)).await;
        assert!(!client.exists("k").await.unwrap());
        assert_eq!(world.stores[0].keys().len(), 1);
        check_usage(&client).await;
        let report = client.cleanup(MaintenanceOptions::default()).await.unwrap();
        assert_eq!((report.completed, report.bytes_freed), (1, 7));
        assert!(world.stores[0].keys().is_empty());
        check_usage(&client).await;
        client.close().await;
    })
    .await;
}

#[tokio::test]
async fn completing_an_upload_can_be_repeated_after_a_crash() {
    for (point, copies) in [("after-lease", 1), ("after-upload", 2), ("after-evidence", 1)] {
        let dir = TempDir::new("complete");
        let world = World::new(1, Database::Path(dir.0.join("routes.sqlite3")));
        let client = world.open().await;
        let options =
            PresignPutOptions { size: 6, expires_in: Some(std::time::Duration::from_secs(3600)), ..Default::default() };
        let ticket = client.presign_put("up", options).await.unwrap();
        world.stage(0, &ticket, "upload");
        crash(&client, point, client.complete_upload(&ticket.upload_id, None)).await;
        check_usage(&client).await;
        let busy = client.complete_upload(&ticket.upload_id, None).await.unwrap_err();
        assert_eq!(busy.code(), Code::InProgress, "{point}");
        world.clock.advance(LEASE);
        client.complete_upload(&ticket.upload_id, None).await.unwrap();
        assert_eq!(world.stores[0].count(Op::Copy), copies, "{point}");
        let finals = world.stores[0].log.lock().unwrap().clone();
        let mut finals: Vec<_> = finals.iter().filter(|(op, _)| *op == Op::Copy).collect();
        finals.dedup();
        assert_eq!(finals.len(), copies, "{point}: a final key was written twice");
        check_usage(&client).await;
        world.settle(&client).await;
        check_usage(&client).await;
        assert_eq!(world.stores[0].keys().len(), 1, "{point}");
    }
}

/// Drops the future when it asks for another poll after `left` of them.
struct Limited<F> {
    future: Pin<Box<F>>,
    left: usize,
}

impl<F: Future> Future for Limited<F> {
    type Output = Option<F::Output>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if self.left == 0 {
            return Poll::Ready(None);
        }
        self.left -= 1;
        self.future.as_mut().poll(cx).map(Some)
    }
}

fn limited<F: Future>(future: F, left: usize) -> Limited<F> {
    Limited { future: Box::pin(future), left }
}

#[tokio::test]
async fn a_future_can_be_dropped_at_every_await() {
    on_every_database("cancel", |database| async move {
        let world = World::new(1, database);
        let client = world.open().await;
        let store = &world.stores[0];

        // How often a future is polled depends on how soon the thread of SQLite answers, so one that
        // ends early is no reason to stop.
        let mut puts = 0;
        loop {
            let key = format!("put/{puts:03}");
            let done = limited(client.put(&key, "new", PutOptions::default()), puts).await;
            check_usage(&client).await;
            world.check_no_orphans_but_open(&client).await;
            puts += 1;
            if let Some(done) = done.filter(|_| puts > 20) {
                done.unwrap();
                break;
            }
        }
        let mut overwrites = 0;
        client.put("over", "0", PutOptions::default()).await.unwrap();
        loop {
            let put = client.put("over", overwrites.to_string(), PutOptions::default());
            let done = limited(put, overwrites).await;
            check_usage(&client).await;
            overwrites += 1;
            if done.is_some() && overwrites > 20 {
                break;
            }
        }
        let mut deletes = 0;
        loop {
            let key = format!("delete/{deletes:03}");
            client.put(&key, "gone", PutOptions::default()).await.unwrap();
            let done = limited(client.delete(&key, None), deletes).await;
            check_usage(&client).await;
            deletes += 1;
            if done.is_some() && deletes > 20 {
                break;
            }
        }
        let mut completes = 0;
        loop {
            let options = PresignPutOptions { size: 6, ..Default::default() };
            let key = format!("direct/{completes:03}");
            let ticket = client.presign_put(&key, options).await.unwrap();
            world.stage(0, &ticket, "upload");
            let complete = client.complete_upload(&ticket.upload_id, None);
            let done = limited(complete, completes).await;
            check_usage(&client).await;
            completes += 1;
            if let Some(done) = done.filter(|_| completes > 20) {
                done.unwrap();
                break;
            }
        }
        let mut tickets = 0;
        loop {
            let options = PresignPutOptions { size: 6, ..Default::default() };
            let done = limited(client.presign_put("ticket", options), tickets).await;
            check_usage(&client).await;
            tickets += 1;
            if done.is_some() && tickets > 20 {
                break;
            }
        }

        // Maintenance is dropped half way as well, again and again.
        world.clock.advance(LEASE);
        for polls in 0..60 {
            let run = client.run_maintenance(MaintenanceOptions::default());
            limited(run, polls * 3).await;
            check_usage(&client).await;
            world.clock.advance(61_000);
        }
        world.settle(&client).await;
        check_usage(&client).await;
        let live = texts(
            &client.engine().db,
            "SELECT physical_key FROM bucketweave_routes WHERE state = 'live' ORDER BY physical_key",
        )
        .await;
        assert_eq!(store.keys(), live, "exactly the published objects are left");
        let open = ints(
            &client.engine().db,
            "SELECT COUNT(*) FROM bucketweave_transfers WHERE state NOT IN \
         ('committed', 'superseded', 'rejected', 'expired', 'aborted', 'done')",
        )
        .await;
        assert_eq!(open, [0]);
        // Every connection of the pool is still good for something.
        for number in 0..20 {
            client.put(&format!("after/{number}"), "x", PutOptions::default()).await.unwrap();
        }
    })
    .await;
}

/// The application works with the same pool. What it writes there after a dropped call is committed.
#[cfg(any(feature = "postgres", feature = "mysql"))]
#[tokio::test]
async fn a_dropped_call_leaves_the_pool_of_the_application_alone() {
    on_every_database("sharedpool", |database| async move {
        let Database::Url(url) = &database else { return };
        macro_rules! shared {
            ($pool:ty, $options:ty, $kind:ident) => {{
                let pool = <$options>::new().max_connections(1).connect(url).await.unwrap();
                let other = <$pool>::connect(url).await.unwrap();
                let world = World::new(1, Database::$kind(pool.clone()));
                let client = world.open().await;
                sqlx::raw_sql("CREATE TABLE theirs (id BIGINT PRIMARY KEY)").execute(&pool).await.unwrap();
                for left in 0..60 {
                    limited(client.put("k", "x", PutOptions::default()), left).await;
                    let insert = format!("INSERT INTO theirs VALUES ({left})");
                    sqlx::raw_sql(sqlx::AssertSqlSafe(insert)).execute(&pool).await.unwrap();
                    let count = "SELECT COUNT(*) FROM theirs";
                    let count: i64 = sqlx::query_scalar(count).fetch_one(&other).await.unwrap();
                    assert_eq!(count, left as i64 + 1);
                }
                other.close().await;
                client.close().await;
                pool.close().await;
            }};
        }
        match url.split(':').next().unwrap() {
            #[cfg(feature = "mysql")]
            "mysql" => shared!(sqlx::MySqlPool, sqlx::mysql::MySqlPoolOptions, MySql),
            #[cfg(feature = "postgres")]
            _ => shared!(sqlx::PgPool, sqlx::postgres::PgPoolOptions, Postgres),
            #[cfg(not(feature = "postgres"))]
            _ => {}
        }
    })
    .await;
}

/// It is told like any other, and what it replaced is deleted at once.
#[tokio::test]
async fn a_publication_whose_commit_got_no_answer_is_a_whole_one() {
    let told: Arc<Mutex<Vec<String>>> = Arc::default();
    let log = told.clone();
    let mut world = World::new(1, memory_db());
    world.config = world.config.on_event(move |event| log.lock().unwrap().push(event.kind.to_string()));
    let client = world.open().await;
    client.put("k", "old", PutOptions::default()).await.unwrap();
    let (mut seen, mut left_over) = (0, 0);
    for left in 0.. {
        told.lock().unwrap().clear();
        *client.engine().db.lose_commit.lock().unwrap() = Some((left, true));
        let put = client.put("k", left.to_string(), PutOptions::default()).await;
        if client.engine().db.lose_commit.lock().unwrap().take().is_some() {
            break;
        }
        if put.is_ok() {
            seen += 1;
            assert!(told.lock().unwrap().contains(&"object.replaced".to_owned()), "{left}: {:?}", told.lock());
            left_over += world.stores[0].keys().len() - 1;
        }
        world.settle(&client).await;
    }
    assert!(seen > 0);
    // Only the deletion itself can have been the one without an answer.
    assert!(left_over <= 1, "{left_over}");
    check_usage(&client).await;
}

#[tokio::test]
async fn a_commit_without_an_answer_is_looked_up() {
    let dir = TempDir::new("commit");
    let world = World::new(1, Database::Path(dir.0.join("routes.sqlite3")));
    let client = world.open().await;
    let lose = |left, carried_out| *client.engine().db.lose_commit.lock().unwrap() = Some((left, carried_out));
    let spent = || client.engine().db.lose_commit.lock().unwrap().take().is_none();
    let (mut told, mut unknown) = (0, 0);
    for carried_out in [true, false] {
        for left in 0.. {
            let key = format!("put/{carried_out}/{left}");
            lose(left, carried_out);
            let put = client.put(&key, "x", PutOptions::default()).await;
            if !spent() {
                put.unwrap();
                break;
            }
            check_usage(&client).await;
            match put {
                Ok(receipt) => {
                    assert_eq!(client.head(&key).await.unwrap().generation, receipt.generation);
                    told += 1;
                }
                Err(error) => {
                    // It is not there now, and only an uncertain one may still appear.
                    assert!(!client.exists(&key).await.unwrap(), "{key}");
                    unknown += u32::from(error.uncertain());
                    world.clock.advance(LEASE);
                    client.run_maintenance(MaintenanceOptions::default()).await.unwrap();
                    assert!(error.uncertain() || !client.exists(&key).await.unwrap(), "{key}");
                }
            }
        }
        for left in 0.. {
            let key = format!("delete/{carried_out}/{left}");
            client.put(&key, "x", PutOptions::default()).await.unwrap();
            lose(left, carried_out);
            let delete = client.delete(&key, None).await;
            if !spent() {
                break;
            }
            assert_eq!(client.exists(&key).await.unwrap(), delete.is_err(), "{key}");
            check_usage(&client).await;
        }
        for left in 0.. {
            let key = format!("direct/{carried_out}/{left}");
            let options = PresignPutOptions { size: 6, ..Default::default() };
            let ticket = client.presign_put(&key, options).await.unwrap();
            world.stage(0, &ticket, "upload");
            lose(left, carried_out);
            let done = client.complete_upload(&ticket.upload_id, None).await;
            let was_spent = spent();
            assert_eq!(client.exists(&key).await.unwrap(), done.is_ok(), "{key}");
            check_usage(&client).await;
            if !was_spent {
                break;
            }
        }
    }
    assert!(told > 1 && unknown > 1, "{told} {unknown}");
    world.settle(&client).await;
    check_usage(&client).await;
    let live = "SELECT physical_key FROM bucketweave_routes WHERE state = 'live' ORDER BY physical_key";
    assert_eq!(world.stores[0].keys(), texts(&client.engine().db, live).await);
}
