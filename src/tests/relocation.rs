//! Moving the catalog to another database.

use super::support::*;
use crate::catalog::transact;
use crate::*;
use std::time::Duration;

const WAIT: Duration = Duration::from_secs(60);

/// All rows, without what reading changes and the audit, which has a row for every move.
async fn dumped(client: &Client) -> Vec<Vec<u8>> {
    transact!(&client.engine().db, tx => {
        let mut out = Vec::new();
        for table in tx.present_tables().await? {
            if !["usage", "cursors", "audit"].contains(&table.short()) {
                let rows = tx.page(table, None, None, 10_000).await?;
                out.extend(rows.iter().map(|row| crate::domain::snapshot::row_line(table.short(), row)));
            }
        }
        Ok(out)
    })
    .unwrap()
}

/// What the administrators did here, of a chain that is whole.
async fn changes(client: &Client) -> Vec<String> {
    assert!(client.audit().verify_chain().await.unwrap().valid);
    let rows = client.audit().list(AuditFilter::default()).await.unwrap();
    rows.iter().filter_map(|row| row.details["change"].as_str().map(str::to_owned)).collect()
}

async fn fill(world: &World) -> Client {
    let client = world.open().await;
    client.outbox().enable().await.unwrap();
    client.audit().enable().await.unwrap();
    for number in 0..4 {
        put(&client, &format!("ä/{number}"), &"x".repeat(number)).await;
    }
    put(&client, "ä/1", "again").await;
    client.delete("ä/2", None).await.unwrap();
    client
}

fn moved(world: &World, database: &Database) -> World {
    let config = world.config.clone().database(database.clone());
    World { stores: world.stores.clone(), clock: world.clock.clone(), config }
}

async fn refuses_writes(client: &Client) {
    let written = client.put("k", "x", PutOptions::default()).await;
    assert_eq!(code(written), Code::CatalogUnavailable);
    assert_eq!(code(client.delete("ä/1", None).await), Code::CatalogUnavailable);
}

#[tokio::test]
async fn there_and_back_on_every_database() {
    on_every_database("move", |database| async move {
        let dir = TempDir::new("move");
        let world = World::new(1, Database::Path(dir.0.join("old.sqlite3")));
        let old = fill(&world).await;
        let report = old.relocation().transfer(&database, WAIT).await.unwrap();
        assert_eq!((report.tables["routes"], report.resumed), (4, false));
        refuses_writes(&old).await;
        assert_eq!(read(&old, "ä/1").await.as_deref(), Some("again"));
        let new = moved(&world, &database).open().await;
        assert_eq!(dumped(&new).await, dumped(&old).await);
        check_usage(&new).await;
        assert_eq!(code(old.relocation().transfer(&database, WAIT).await), Code::Conflict);

        // The move is in the chain that goes on, and only there.
        assert_eq!((changes(&old).await, changes(&new).await), (vec![], vec!["transfer-database".to_owned()]));

        // What was written there comes back.
        put(&new, "since", "since").await;
        new.delete("ä/0", None).await.unwrap();
        let report = old.relocation().rollback(&database, WAIT).await.unwrap().unwrap();
        assert_eq!(report.tables["routes"], 5);
        assert_eq!(dumped(&old).await, dumped(&new).await);
        refuses_writes(&new).await;
        put(&old, "more", "1").await;
        assert_eq!(read(&old, "since").await.as_deref(), Some("since"));
        assert_eq!(changes(&old).await, ["transfer-database", "rollback-transfer"]);
        check_usage(&old).await;
        assert_eq!(code(old.relocation().rollback(&database, WAIT).await), Code::Conflict);
    })
    .await;
}

#[tokio::test]
async fn going_back_when_nothing_was_written() {
    let dir = TempDir::new("move");
    let to = Database::Path(dir.0.join("new.sqlite3"));
    let world = World::new(1, Database::Path(dir.0.join("old.sqlite3")));
    let old = fill(&world).await;
    old.relocation().transfer(&to, WAIT).await.unwrap();
    let new = moved(&world, &to).open().await;
    assert_eq!(old.relocation().rollback(&to, WAIT).await.unwrap(), None);
    put(&old, "after", "1").await;
    refuses_writes(&new).await;
    assert_eq!((changes(&old).await, changes(&new).await.len()), (vec!["rollback-transfer".to_owned()], 1));
}

/// A change that only the audit shows is a change too.
#[tokio::test]
async fn going_back_with_nothing_but_audit_rows() {
    let dir = TempDir::new("move");
    let to = Database::Path(dir.0.join("new.sqlite3"));
    let world = World::new(1, Database::Path(dir.0.join("old.sqlite3")));
    let old = fill(&world).await;
    old.relocation().transfer(&to, WAIT).await.unwrap();
    let new = moved(&world, &to).open().await;
    let mut folder = ExportFolder::new(dir.0.join("export"));
    new.portability().export_objects(&mut folder, ExportOptions::default()).await.unwrap();
    assert!(old.relocation().rollback(&to, WAIT).await.unwrap().is_some());
    let rows = old.audit().list(AuditFilter::default()).await.unwrap();
    let rows: Vec<_> = rows.iter().rev().take(3).map(|row| (row.action.as_str(), row.details.to_string())).collect();
    let admin = |change: &str| ("admin", format!("{{\"change\":\"{change}\"}}"));
    assert_eq!(rows, [admin("rollback-transfer"), ("export", "{}".into()), admin("transfer-database")]);
    assert!(old.audit().verify_chain().await.unwrap().valid);
}

#[tokio::test]
async fn an_interrupted_move_goes_on() {
    let dir = TempDir::new("move");
    let to = Database::Path(dir.0.join("new.sqlite3"));
    let world = World::new(1, Database::Path(dir.0.join("old.sqlite3")));
    let old = fill(&world).await;
    // Stops after every page once, and before the last mark.
    for page in 0..9 {
        crash(&old, "copied-page", old.relocation().transfer(&to, WAIT)).await;
        assert_eq!(code(old.put("k", "x", PutOptions::default()).await), Code::CatalogUnavailable, "{page}");
    }
    crash(&old, "moved", old.relocation().transfer(&to, WAIT)).await;
    assert!(old.relocation().transfer(&to, WAIT).await.unwrap().resumed);
    let new = moved(&world, &to).open().await;
    assert_eq!(changes(&new).await, ["transfer-database"]);
    assert_eq!(dumped(&new).await, dumped(&old).await);
    put(&new, "k", "x").await;
    check_usage(&new).await;
}

#[tokio::test]
async fn giving_up_an_interrupted_move() {
    let dir = TempDir::new("move");
    let to = Database::Path(dir.0.join("new.sqlite3"));
    let world = World::new(1, Database::Path(dir.0.join("old.sqlite3")));
    let old = fill(&world).await;
    crash(&old, "copied-page", old.relocation().transfer(&to, WAIT)).await;
    assert_eq!(old.relocation().rollback(&to, WAIT).await.unwrap(), None);
    put(&old, "k", "x").await;
    assert!(!old.relocation().transfer(&to, WAIT).await.unwrap().resumed);
    assert_eq!(dumped(&moved(&world, &to).open().await).await, dumped(&old).await);
}

#[tokio::test]
async fn a_move_waits_for_leases_and_refuses_a_database_in_use() {
    let dir = TempDir::new("move");
    let to = Database::Path(dir.0.join("new.sqlite3"));
    let world = World::new(1, Database::Path(dir.0.join("old.sqlite3")));
    let old = fill(&world).await;
    old.outbox().claim(1, WAIT).await.unwrap();
    let short = old.relocation().transfer(&to, Duration::from_millis(500)).await;
    assert_eq!(code(short), Code::InProgress);
    // Writes go on.
    put(&old, "k", "x").await;
    let used = moved(&world, &Database::Path(dir.0.join("used.sqlite3")));
    let theirs = used.open().await;
    put(&theirs, "mine", "x").await;
    let refused = old.relocation().transfer(&Database::Path(dir.0.join("used.sqlite3")), WAIT).await;
    assert_eq!(code(refused), Code::Conflict);
    put(&old, "k", "y").await;
    assert!(theirs.exists("mine").await.unwrap());
    // The clock of the test moves on with every wait.
    let wait = Duration::from_secs(120);
    old.relocation().transfer(&to, wait).await.unwrap();
}

/// Whoever holds a lease may do so for longer than an operation of the client that moves.
#[tokio::test]
async fn a_move_waits_longer_than_an_operation_may_take() {
    let dir = TempDir::new("move");
    let from = Database::Path(dir.0.join("old.sqlite3"));
    let world = World::new(1, from.clone());
    fill(&world).await.outbox().claim(1, WAIT).await.unwrap();
    let mut hasty = moved(&world, &from);
    hasty.config = hasty.config.timeouts(Timeouts { operation: Duration::from_millis(1), ..Default::default() });
    let to = Database::Path(dir.0.join("new.sqlite3"));
    hasty.open().await.relocation().transfer(&to, Duration::from_secs(120)).await.unwrap();
}

#[tokio::test]
async fn reads_do_not_change_a_paused_database() {
    on_every_database("paused", |database| async move {
        let dir = TempDir::new("move");
        let mut world = World::new(1, database);
        let limits = [Metric::Requests, Metric::Egress].map(|metric| Limit::new(metric, Window::Month, 1000));
        world.config = world.config.edit_providers(|providers| providers[0].limits = Some(limits.into()));
        let old = world.open().await;
        put(&old, "k", "x").await;
        let db = &old.engine().db;
        let counted = "SELECT committed FROM bucketweave_usage ORDER BY scope, metric, window_id";
        let before = ints(db, counted).await;
        read(&old, "k").await;
        let after = ints(db, counted).await;
        assert_ne!(after, before);
        old.relocation().transfer(&Database::Path(dir.0.join("new.sqlite3")), WAIT).await.unwrap();
        assert_eq!(read(&old, "k").await.as_deref(), Some("x"));
        assert_eq!(ints(db, counted).await, after);
    })
    .await;
}

#[tokio::test]
async fn a_move_waits_for_open_transactions() {
    for reads_only in [false, true] {
        on_every_database("movewriters", |database| async move {
            let dir = TempDir::new("move");
            let to = Database::Path(dir.0.join("new.sqlite3"));
            let world = World::new(1, database);
            let old = fill(&world).await;
            let db = &old.engine().db;
            if db.dialect().name() == "sqlite" {
                // Nobody else can write while the mark is made.
                return;
            }
            // It began before the pause, so it does not know of it.
            let mut tx = db.begin().await.map_err(Error::from).unwrap();
            if reads_only {
                // It would go on to write, because there is no pause yet.
                assert!(tx.cursors("", &["meta:fence".to_owned()]).await.unwrap().is_empty());
            } else {
                let update = "UPDATE bucketweave_routes SET updated_at = updated_at + 1 WHERE state = 'live'";
                tx.run(update, &[]).await.unwrap();
            }
            let relocation = old.relocation();
            let looked = async {
                tokio::time::sleep(Duration::from_millis(500)).await;
                let asked = std::time::Instant::now();
                texts(db, "SELECT name FROM bucketweave_cursors").await;
                asked.elapsed()
            };
            let (short, looked) = tokio::join!(relocation.transfer(&to, Duration::from_secs(5)), looked);
            assert_eq!(code(short), Code::InProgress);
            // Whoever comes stands behind the lock that waits, but not until the end of the wait.
            assert!(looked < Duration::from_millis(2500), "a read waited for {looked:?}");
            if reads_only {
                let asked = std::time::Instant::now();
                put(&old, "after", "x").await;
                assert!(asked.elapsed() < Duration::from_secs(2), "a write waited for {:?}", asked.elapsed());
            }
            assert!(texts(db, "SELECT name FROM bucketweave_cursors WHERE name = 'meta:fence'").await.is_empty());
            let ended = async {
                tokio::time::sleep(Duration::from_millis(500)).await;
                db.finish(tx, Ok(())).await.map_err(Error::from).unwrap();
            };
            let (report, ()) = tokio::join!(relocation.transfer(&to, WAIT), ended);
            report.unwrap();
            assert_eq!(dumped(&moved(&world, &to).open().await).await, dumped(&old).await);
        })
        .await;
    }
}

/// Somebody gives a move up while its last step is still missing.
#[tokio::test]
async fn a_move_that_was_given_up_does_not_cut_over() {
    let dir = TempDir::new("move");
    let to = Database::Path(dir.0.join("new.sqlite3"));
    let world = World::new(1, Database::Path(dir.0.join("old.sqlite3")));
    let old = fill(&world).await;
    let db = &old.engine().db;
    let reached = std::sync::Arc::new(tokio::sync::Notify::new());
    *old.engine().stop_at.lock().unwrap() = Some(("moved", reached.clone()));
    let relocation = old.relocation();
    tokio::select! {
        _ = relocation.transfer(&to, WAIT) => panic!("it did not stop"),
        () = reached.notified() => {}
    }
    *old.engine().stop_at.lock().unwrap() = None;
    execute(db, "UPDATE bucketweave_cursors SET value = 'another' WHERE name = 'meta:fence'").await;
    assert_eq!(code(relocation.transfer(&to, WAIT).await), Code::Conflict);
    execute(db, "DELETE FROM bucketweave_cursors WHERE name = 'meta:fence'").await;
    put(&old, "k", "x").await;
    assert!(texts(db, "SELECT name FROM bucketweave_cursors WHERE name = 'meta:cutover'").await.is_empty());
}
