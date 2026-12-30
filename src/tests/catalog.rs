//! The repository, migrations, configuration records and maintenance.

use super::support::*;
use crate::catalog::Db;
use crate::domain::config::Snapshot;
use crate::*;
use std::sync::Arc;
use std::time::Duration;

async fn raw(database: &Database) -> Db {
    Db::open(database, true, Arc::new(Unit(0.0))).await.unwrap()
}

/// Another process that closes the last connection removes the WAL file under an open.
#[cfg(feature = "sqlite")]
#[test]
fn what_an_open_repeats() {
    #[derive(Debug)]
    struct Told(&'static str);
    impl std::fmt::Display for Told {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str(self.0)
        }
    }
    impl std::error::Error for Told {}
    impl sqlx::error::DatabaseError for Told {
        fn message(&self) -> &str {
            self.0
        }
        fn code(&self) -> Option<std::borrow::Cow<'_, str>> {
            Some(self.0.into())
        }
        fn as_error(&self) -> &(dyn std::error::Error + Send + Sync + 'static) {
            self
        }
        fn as_error_mut(&mut self) -> &mut (dyn std::error::Error + Send + Sync + 'static) {
            self
        }
        fn into_error(self: Box<Self>) -> Box<dyn std::error::Error + Send + Sync + 'static> {
            self
        }
        fn kind(&self) -> sqlx::error::ErrorKind {
            sqlx::error::ErrorKind::Other
        }
    }
    let repeated = |code| crate::catalog::is_busy(&sqlx::Error::Database(Box::new(Told(code))));
    assert!(["5", "6", "261", "517", "262", "2314", "5898"].into_iter().all(repeated));
    // Also not a disk that is full or broken.
    assert!(!["1", "10", "13", "266", "778", "42P01"].into_iter().any(repeated));
}

#[tokio::test]
async fn migrations_run_once_and_leave_other_tables_alone() {
    on_every_database("migrations", |database| async move {
        let db = raw(&database).await;
        execute(&db, "CREATE TABLE unrelated (id BIGINT PRIMARY KEY)").await;
        execute(&db, "INSERT INTO unrelated VALUES (7)").await;
        let world = World::new(1, database.clone());
        let validate = world.config.clone().migrations(Migrations::Validate);
        let error = Client::open(validate.clone()).await.unwrap_err();
        assert_eq!(error.code(), Code::Schema);
        assert_eq!(error.context(), Some("migration 0001_core is missing"));
        let manual = world.config.clone().migrations(Migrations::Manual);
        assert_eq!(Client::open(manual.clone()).await.unwrap_err().code(), Code::Schema);
        for _ in 0..2 {
            Client::migrate(&manual, None).await.unwrap();
            Client::open(manual.clone()).await.unwrap().close().await;
            Client::open(validate.clone()).await.unwrap().close().await;
        }
        assert_eq!(ints(&db, "SELECT id FROM unrelated").await, [7]);
        assert_eq!(ints(&db, "SELECT COUNT(*) FROM bucketweave_migrations").await, [1]);

        // A migration of a newer engine that this one may read but not write.
        execute(&db, "INSERT INTO bucketweave_migrations VALUES ('0099_x', 'c', 0, 1, 2)").await;
        let client = world.open().await;
        assert_eq!(client.head("k").await.unwrap_err().code(), Code::NotFound);
        let error = client.put("k", "x", PutOptions::default()).await.unwrap_err();
        assert_eq!(error.code(), Code::Schema);
        client.close().await;
        execute(&db, "UPDATE bucketweave_migrations SET min_reader = 2 WHERE id = '0099_x'").await;
        let error = Client::open(world.config.clone()).await.unwrap_err();
        assert_eq!(error.code(), Code::Schema);
        execute(&db, "DELETE FROM bucketweave_migrations WHERE id = '0099_x'").await;
        execute(&db, "UPDATE bucketweave_migrations SET checksum = 'other'").await;
        let error = Client::open(world.config.clone()).await.unwrap_err();
        assert_eq!(error.context(), Some("checksum drift in migration 0001_core"));
        db.close().await;
    })
    .await;
}

#[tokio::test]
async fn an_unknown_feature_or_the_fence_stops_writes() {
    on_every_database("features", |database| async move {
        let world = World::new(1, database);
        let client = world.open().await;
        client.put("k", "x", PutOptions::default()).await.unwrap();
        let db = &client.engine().db;
        let blocked = |code: Code| {
            let client = client.clone();
            async move {
                let codes = [
                    client.put("k", "y", PutOptions::default()).await.unwrap_err().code(),
                    client.delete("k", None).await.unwrap_err().code(),
                    client.run_maintenance(Default::default()).await.unwrap_err().code(),
                ];
                assert_eq!(codes, [code; 3]);
                client.get("k", GetOptions::default()).await.unwrap();
            }
        };
        execute(db, "INSERT INTO bucketweave_cursors VALUES ('test', 'meta:features', 'holograms', 1, 0)").await;
        blocked(Code::Unsupported).await;
        assert_eq!(client.inspect().await.unwrap().features, ["holograms"]);
        execute(db, "DELETE FROM bucketweave_cursors WHERE name = 'meta:features'").await;
        execute(db, "INSERT INTO bucketweave_cursors VALUES ('', 'meta:fence', '1', 1, 0)").await;
        blocked(Code::CatalogUnavailable).await;
        execute(db, "DELETE FROM bucketweave_cursors WHERE name = 'meta:fence'").await;
        // A restored catalog may be older than the stores: nothing is deleted for now.
        for namespace in ["", "test"] {
            let restored =
                format!("INSERT INTO bucketweave_cursors VALUES ('{namespace}', 'meta:restored', '1', 1, 0)");
            execute(db, &restored).await;
            client.put("r", "x", PutOptions::default()).await.unwrap();
            assert_eq!(client.delete("r", None).await.unwrap().physical, "pending");
            execute(db, "DELETE FROM bucketweave_cursors WHERE name = 'meta:restored'").await;
        }
        execute(db, "UPDATE bucketweave_routes SET transform = '{}'").await;
        let error = client.get("k", GetOptions::default()).await.unwrap_err();
        assert_eq!(error.code(), Code::Unsupported);
        client.close().await;
    })
    .await;
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn a_pool_of_the_application_stays_open() {
    let pool = sqlx::SqlitePool::connect("sqlite::memory:").await.unwrap();
    let world = World::new(1, Database::Sqlite(pool.clone()));
    let client = world.open().await;
    client.put("k", "x", PutOptions::default()).await.unwrap();
    client.close().await;
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM bucketweave_routes").fetch_one(&pool).await.unwrap();
    assert_eq!(count, 1);
}

#[cfg(all(feature = "postgres", feature = "mysql"))]
#[tokio::test]
async fn server_pools_of_the_application_stay_open() {
    on_every_database("pools", |database| async move {
        let Database::Url(url) = &database else { return };
        let database = if url.starts_with("mysql") {
            Database::MySql(sqlx::MySqlPool::connect(url).await.unwrap())
        } else {
            Database::Postgres(sqlx::PgPool::connect(url).await.unwrap())
        };
        let world = World::new(1, database.clone());
        let client = world.open().await;
        client.put("k", "x", PutOptions::default()).await.unwrap();
        client.close().await;
        let db = raw(&database).await;
        assert_eq!(ints(&db, "SELECT revision FROM bucketweave_routes").await, [1]);
        match database {
            Database::MySql(pool) => pool.close().await,
            Database::Postgres(pool) => pool.close().await,
            _ => {}
        }
    })
    .await;
}

#[tokio::test]
async fn keys_are_listed_by_their_bytes() {
    on_every_database("listing", |database| async move {
        let world = World::new(1, database);
        let client = world.open().await;
        // Upper and lower case, accents, spaces at the end and emoji are different keys.
        let mut keys = vec!["a", "A", "a ", "á", "a\u{301}", "b/1", "b/2", "b/ß", "z", "😀", "～", "b", "b/"];
        for key in &keys {
            client.put(key, *key, PutOptions::default()).await.unwrap();
        }
        keys.sort_unstable();
        let mut found = Vec::new();
        let mut cursor = None;
        loop {
            let options = ListOptions { limit: Some(4), cursor, ..Default::default() };
            let page = client.list(options).await.unwrap();
            found.extend(page.objects.into_iter().map(|object| object.key));
            cursor = page.cursor;
            if cursor.is_none() {
                break;
            }
        }
        assert_eq!(found, keys);
        for key in &keys {
            let object = client.get(key, GetOptions::default()).await.unwrap();
            assert_eq!(object.body.bytes().await.unwrap(), *key);
        }
        let folded = ListOptions { delimiter: "/".into(), limit: Some(3), ..Default::default() };
        let page = client.list(folded.clone()).await.unwrap();
        let names: Vec<_> = page.objects.iter().map(|o| o.key.as_str()).collect();
        assert_eq!((names, page.prefixes), (vec!["A", "a", "a "], vec![]));
        let page = client.list(ListOptions { cursor: page.cursor, ..folded }).await.unwrap();
        let names: Vec<_> = page.objects.iter().map(|o| o.key.as_str()).collect();
        assert_eq!((names, page.prefixes), (vec!["a\u{301}", "b"], vec!["b/".to_owned()]));
        client.close().await;
    })
    .await;
}

#[tokio::test]
async fn a_provider_id_and_a_group_keep_their_meaning() {
    on_every_database("records", |database| async move {
        let limit = |max: u64| vec![Limit::new(Metric::Bytes, Window::None, max)];
        let with = |provider: Provider| World::with(vec![provider], database.clone()).config;
        let config = with(provider("a").limits(limit(10)));
        Client::open(config.clone()).await.unwrap().close().await;
        let moved = with(provider("a").endpoint("memory://elsewhere").limits(limit(10)));
        let error = Client::open(moved).await.unwrap_err();
        assert_eq!((error.code(), error.context()), (Code::ConfigConflict, Some("providers[0].id")));
        let changed = with(provider("a").limits(limit(11)));
        let error = Client::open(changed.clone()).await.unwrap_err();
        assert_eq!(error.code(), Code::PolicyConflict);
        Client::open(changed.clone().adopt_policy(true)).await.unwrap().close().await;
        Client::open(changed).await.unwrap().close().await;
        assert_eq!(Client::open(config).await.unwrap_err().code(), Code::PolicyConflict);
    })
    .await;
}

#[tokio::test]
async fn strategies_keep_their_place_in_the_catalog() {
    on_every_database("cursors", |database| async move {
        let mut world = World::new(3, database);
        world.config = world.config.strategy(Strategy::RoundRobin).pool("media");
        let mut providers = Vec::new();
        for n in 0..5 {
            // A new client each time: the place is not in memory.
            let client = world.open().await;
            client.explain_write("x", ExplainOptions::default()).await.unwrap();
            let receipt = client.put(&format!("k{n}"), "x", PutOptions::default()).await.unwrap();
            providers.push(receipt.provider_id);
            // A pinned overwrite does not move it.
            client.put("k0", "y", PutOptions::default()).await.unwrap();
            client.close().await;
        }
        assert_eq!(providers, ["a", "b", "c", "a", "b"]);
        let mut weighted = World::new(2, Database::Path(":memory:".into()));
        weighted.config = weighted.config.strategy(Strategy::Weighted);
        weighted.config = weighted.config.overwrite(Overwrite::Relocate);
        let client = weighted.open().await;
        for expected in ["a", "b", "a"] {
            let receipt = client.put("k", "x", PutOptions::default()).await.unwrap();
            assert_eq!(receipt.provider_id, expected);
            check_usage(&client).await;
        }
        assert_eq!(weighted.stores[1].keys().len(), 0, "the old copy was deleted");
    })
    .await;
}

#[tokio::test]
async fn a_new_configuration_is_taken_whole_or_not_at_all() {
    let world = World::new(2, memory_db());
    let client = world.open().await;
    client.put("k", "x", PutOptions::default()).await.unwrap();
    let base = |ids: &[&str]| {
        let mut config = world.config.clone();
        config = World::rename(config, ids);
        config
    };
    let bad = [
        (base(&["a", "a"]), Code::InvalidConfig),
        (base(&["b", "a"]), Code::ConfigConflict),
        (base(&["a", "b"]).database(Database::Default), Code::ConfigConflict),
    ];
    for (config, code) in bad {
        assert_eq!(client.reload(config).await.unwrap_err().code(), code);
        assert_eq!(client.explain_write("n", Default::default()).await.unwrap().selected, ["a"]);
    }
    let mut other = Config::new("elsewhere").database(memory_db());
    other = other.provider(Provider::disabled("a"));
    let error = client.reload(other).await.unwrap_err();
    assert_eq!(error.context(), Some("namespace"));

    // A write that began before keeps its snapshot, but not the right to publish.
    let hold = Arc::new(Hold::default());
    world.stores[0].fail(crate::domain::limits::Op::Put, Fault::Hold(hold.clone()));
    let cordoned = World::set_mode(world.config.clone(), 0, ProviderMode::Cordoned);
    let put = async { client.put("k", "late", PutOptions::default()).await };
    let reload = async {
        hold.reached.notified().await;
        client.reload(cordoned).await.unwrap();
        hold.go_on.notify_one();
    };
    let (put, ()) = tokio::join!(put, reload);
    let error = put.unwrap_err();
    assert_eq!((error.code(), &*error.reasons()["a"]), (Code::NoEligibleProvider, "CORDONED"));
    let object = client.get("k", GetOptions::default()).await.unwrap();
    assert_eq!(object.body.bytes().await.unwrap(), "x");
    check_usage(&client).await;

    let read_only = World::set_mode(world.config.clone(), 0, ProviderMode::ReadOnly);
    client.reload(read_only).await.unwrap();
    assert_eq!(client.delete("k", None).await.unwrap().physical, "pending");
    client.reload(world.config.clone()).await.unwrap();
    world.settle(&client).await;
    assert!(world.stores[0].keys().is_empty());
    let disabled = World::set_mode(world.config.clone(), 1, ProviderMode::Disabled);
    client.reload(disabled).await.unwrap();
    let changes = world.config.diff(&World::set_mode(world.config.clone(), 1, ProviderMode::Cordoned));
    let paths: Vec<_> = changes.unwrap().into_iter().map(|change| change.path).collect();
    assert_eq!(paths, ["policyRevision", "providers[1].mode"]);
}

#[tokio::test]
async fn maintenance_keeps_its_bounds_and_prunes() {
    on_every_database("maintenance", |database| async move {
        let world = World::new(1, database);
        let client = world.open().await;
        let store = &world.stores[0];
        for n in 0..5 {
            client.put(&format!("k{n}"), "12345", PutOptions::default()).await.unwrap();
            store.fail(crate::domain::limits::Op::Delete, Fault::Refuse);
            // Every third failure opens the breaker, which is as good as a failure.
            client.delete(&format!("k{n}"), None).await.unwrap();
        }
        store.faults.lock().unwrap().clear();
        world.clock.advance(60_000);
        let dry = MaintenanceOptions { dry_run: true, ..Default::default() };
        let report = client.run_maintenance(dry).await.unwrap();
        assert_eq!((report.examined, report.remaining), (0, 5));
        assert_eq!(store.keys().len(), 5);
        let two = MaintenanceOptions { max_items: 2, ..Default::default() };
        let report = client.run_maintenance(two).await.unwrap();
        assert_eq!((report.examined, report.completed, report.remaining), (2, 2, 3));
        assert!(report.truncated);
        let few = MaintenanceOptions { max_bytes: Some(1), concurrency: 1, ..Default::default() };
        let report = client.run_maintenance(few).await.unwrap();
        assert!(report.bytes_freed >= 5 && report.truncated || report.remaining == 0);
        world.settle(&client).await;
        assert!(store.keys().is_empty());
        check_usage(&client).await;

        client.put("kept", "x", PutOptions::default()).await.unwrap();
        let db = &client.engine().db;
        let rows = |table: &str| format!("SELECT COUNT(*) FROM bucketweave_{table}");
        world.clock.advance(8 * DAY);
        client.run_maintenance(Default::default()).await.unwrap();
        assert_eq!(ints(db, &rows("transfers")).await, [0]);
        assert_eq!(ints(db, &rows("routes")).await, [6]);
        world.clock.advance(30 * DAY);
        client.run_maintenance(Default::default()).await.unwrap();
        assert_eq!(ints(db, &rows("routes")).await, [1]);
        client.close().await;
    })
    .await;
}

#[tokio::test]
async fn no_size_can_stop_a_billing_group() {
    on_every_database("sizes", |database| async move {
        let world = World::new(1, database);
        let client = world.open().await;
        put(&client, "k", "content").await;
        for size in [(1 << 50) + 1, i64::MAX as u64, u64::MAX] {
            let ticket = PresignPutOptions { size, ..Default::default() };
            assert_eq!(code(client.presign_put("big", ticket).await), Code::InvalidArgument);
            let body = Body::stream(size, futures_util::stream::iter([Ok("x".into())]));
            assert_eq!(code(client.put("big", body, PutOptions::default()).await), Code::InvalidArgument);
            let parts = MultipartOptions { size, part_size: Some(5 << 30), ..Default::default() };
            assert_eq!(code(client.uploads().begin("big", parts).await), Code::InvalidArgument);
            for range in [ByteRange::Inclusive(0, size), ByteRange::From(size), ByteRange::Suffix(size)] {
                let options = GetOptions { range: Some(range), ..Default::default() };
                assert_eq!(code(client.get("k", options).await), Code::InvalidArgument, "{range:?}");
            }
        }
        client.presign_put("big", PresignPutOptions { size: 1 << 50, ..Default::default() }).await.unwrap();
        // Many of them would do together what one may not.
        let db = &client.engine().db;
        for column in ["reserved", "committed"] {
            let full = (1i64 << 62) - (1 << 51) - 100;
            let bytes = "UPDATE bucketweave_usage SET";
            execute(db, &format!("{bytes} {column} = {column} + {full} WHERE metric = 'bytes'")).await;
            let error = client.put("k", "x".repeat(200), PutOptions::default()).await.unwrap_err();
            assert_eq!(error.code(), Code::NoEligibleProvider);
            assert_eq!(error.reasons()["a"], "INSUFFICIENT_STORAGE");
            let explained =
                client.explain_write("k", ExplainOptions { size: 200, ..Default::default() }).await.unwrap();
            assert_eq!((explained.selected.len(), explained.candidates[0].reason), (0, "INSUFFICIENT_STORAGE"));
            let (upstream, large) = (format!("old/{column}"), "x".repeat(200));
            world.stores[0].place(&upstream, &large);
            let pairs = [(upstream.as_str(), upstream.as_str())];
            let adopted = client.imports().adopt("a", pairs, Ownership::External).await.unwrap();
            assert_eq!(adopted[0].code, Some("NO_ELIGIBLE_PROVIDER"));
            put(&client, "small", "x").await;
            client.run_maintenance(MaintenanceOptions::default()).await.unwrap();
            client.usage().await.unwrap();
            execute(db, &format!("{bytes} {column} = {column} - {full} WHERE metric = 'bytes'")).await;
            check_usage(&client).await;
        }
    })
    .await;
}

#[tokio::test]
async fn bounds_without_a_bound() {
    let world = World::new(1, memory_db());
    let client = world.open().await;
    for number in 0..3 {
        put(&client, &format!("k{number}"), "x").await;
    }
    let everything =
        [LifecycleRule { id: "all".into(), older_than: Some(Duration::from_millis(1)), ..Default::default() }];
    client.lifecycle().start("all", &everything).await.unwrap();
    world.clock.advance(1000);
    let options = MaintenanceOptions { max_time: Duration::MAX, max_bytes: Some(u64::MAX), ..Default::default() };
    client.run_maintenance(options).await.unwrap();
    assert_eq!(client.list(ListOptions::default()).await.unwrap().objects, []);
    let dir = TempDir::new("bounds");
    let to = Database::Path(dir.0.join("new.sqlite3"));
    client.relocation().transfer(&to, Duration::MAX).await.unwrap();
}

/// A folder costs a few rows, whatever is in it.
#[tokio::test]
async fn a_listing_reads_little_of_a_folder() {
    let world = World::new(1, memory_db());
    let client = world.open().await;
    let db = &client.engine().db;
    put(&client, "a/0", "x").await;
    for number in 1..300 {
        let columns = crate::contract::TABLES.iter().find(|table| table.short() == "routes").unwrap().column_list();
        let values = columns.replace("logical_key", &format!("'{}/{number}'", ["a", "b", "c"][number % 3]));
        let copy =
            format!("INSERT INTO bucketweave_routes ({columns}) SELECT {values} FROM bucketweave_routes LIMIT 1");
        execute(db, &copy).await;
    }
    let options = || ListOptions { delimiter: "/".into(), limit: Some(1000), ..Default::default() };
    crate::catalog::ROWS.set(0);
    let page = client.list(options()).await.unwrap();
    assert_eq!((page.prefixes.join(" "), page.objects.len(), page.cursor), ("a/ b/ c/".to_owned(), 0, None));
    assert!(crate::catalog::ROWS.get() < 40, "{} rows", crate::catalog::ROWS.get());
    // Many keys and no folder take few statements.
    let before = crate::catalog::STATEMENTS.get();
    let flat = ListOptions { prefix: "a/".into(), ..options() };
    assert_eq!(client.list(flat).await.unwrap().objects.len(), 100);
    assert!(crate::catalog::STATEMENTS.get() - before < 6);
}

#[tokio::test]
async fn old_counters_are_dropped_after_400_days() {
    let limits = vec![
        Limit::new(Metric::Requests, Window::Day, 9),
        Limit::new(Metric::Requests, Window::Month, 9),
        Limit::new(Metric::Requests, Window::Cycle(5), 9),
    ];
    let world = World::with(vec![provider("a").limits(limits)], memory_db());
    let client = world.open().await;
    client.put("k", "x", PutOptions::default()).await.unwrap();
    let windows = "SELECT window_id FROM bucketweave_usage ORDER BY window_id";
    let db = &client.engine().db;
    assert_eq!(texts(db, windows).await, ["", "", "c:2026-12-05", "d:2026-12-27", "m:2026-12"]);
    world.clock.advance(399 * DAY);
    client.run_maintenance(Default::default()).await.unwrap();
    assert_eq!(texts(db, windows).await, ["", "", "d:2026-12-27", "m:2026-12"]);
    world.clock.advance(40 * DAY);
    client.run_maintenance(Default::default()).await.unwrap();
    assert_eq!(texts(db, windows).await, ["", ""]);
}

#[tokio::test]
async fn an_abandoned_token_ends_after_a_day() {
    let world = World::new(1, memory_db());
    let client = world.open().await;
    world.stores[0].fail(crate::domain::limits::Op::Put, Fault::Answer(400, None, None));
    let options = PutOptions { idempotency_token: Some("t".into()), ..Default::default() };
    let error = client.put("k", "x", options).await.unwrap_err();
    let id = error.operation_id().unwrap();
    world.clock.advance(DAY - 1);
    client.run_maintenance(Default::default()).await.unwrap();
    assert_eq!(client.transfer_status(id).await.unwrap().state, "retryable");
    world.clock.advance(1);
    client.run_maintenance(Default::default()).await.unwrap();
    assert_eq!(client.transfer_status(id).await.unwrap().state, "aborted");
}

#[tokio::test]
async fn a_lost_database_is_an_error_and_no_guess() {
    let dir = TempDir::new("lost");
    let world = World::new(1, Database::Path(dir.0.join("routes.sqlite3")));
    let client = world.open().await;
    client.put("k", "x", PutOptions::default()).await.unwrap();
    execute(&client.engine().db, "ALTER TABLE bucketweave_routes RENAME TO gone").await;
    assert_eq!(client.head("k").await.unwrap_err().code(), Code::CatalogUnavailable);
    assert_eq!(client.exists("k").await.unwrap_err().code(), Code::CatalogUnavailable);
    execute(&client.engine().db, "ALTER TABLE gone RENAME TO bucketweave_routes").await;
    // Gone after the evidence was stored: recovery will publish, so the outcome is open.
    let hold = Arc::new(Hold::default());
    world.stores[0].fail(crate::domain::limits::Op::Put, Fault::Hold(hold.clone()));
    let put = async { client.put("k", "y", PutOptions::default()).await };
    let lose = async {
        hold.reached.notified().await;
        execute(&client.engine().db, "ALTER TABLE bucketweave_routes RENAME TO gone").await;
        hold.go_on.notify_one();
    };
    let (put, ()) = tokio::join!(put, lose);
    let error = put.unwrap_err();
    assert_eq!(error.code(), Code::Uncertain);
    execute(&client.engine().db, "ALTER TABLE gone RENAME TO bucketweave_routes").await;
    world.clock.advance(331_000);
    client.run_maintenance(Default::default()).await.unwrap();
    let object = client.get("k", GetOptions::default()).await.unwrap();
    assert_eq!(object.body.bytes().await.unwrap(), "y");
    check_usage(&client).await;
}

#[cfg(feature = "s3")] // The presets need its driver.
#[test]
fn a_configuration_error_names_the_field_and_no_value() {
    let good = || {
        Provider::preset("a", "r2-standard")
            .account_id("acct")
            .bucket("media")
            .credentials(Credentials::new("id", "secret"))
    };
    let one = |provider: Provider| Config::new("app").provider(provider);
    let b2 = Provider::preset("b", "b2-payg").bucket("x").credentials(Credentials::new("i", "s"));
    let cases = vec![
        (Config::new("App").provider(good()), "namespace"),
        (Config::new("app"), "providers"),
        (one(Provider::preset("A", "r2-standard")), "providers[0].id"),
        (one(Provider::preset("a", "r3-VALUE")), "providers[0].preset"),
        (one(Provider::driver("a", "VALUE")), "providers[0].driver"),
        (one(Provider::preset("a", "r2-standard").bucket("b")), "providers[0].accountId"),
        (one(good().account_id("x.evil.VALUE/")), "providers[0].accountId"),
        (one(good().region("VALUE")), "providers[0].region"),
        (one(b2.clone()), "providers[0].region"),
        (one(good().bucket("")), "providers[0].bucket"),
        (one(good().endpoint("http://VALUE")), "providers[0].allowInsecure"),
        (one(good().endpoint("https://user:VALUE@host")), "providers[0].endpoint"),
        (one(good().managed_prefix("/VALUE")), "providers[0].managedPrefix"),
        (one(good().weight(0_u32)), "providers[0].weight"),
        (one(good().capability("VALUE", true)), "providers[0].capabilities"),
        (one(good().limits(vec![Limit::new(Metric::Bytes, Window::Day, 1)])), "providers[0].limits[0].window"),
        (one(good().limits(vec![Limit::new(Metric::ClassA, Window::Cycle(29), 1)])), "providers[0].limits[0].window"),
        (one(good()).provider(good()), "providers[1].id"),
        (one(good()).provider(Provider { id: "b".into(), ..good() }), "providers[1].bucket"),
        (
            one(good()).provider(Provider { id: "b".into(), ..good() }.managed_prefix("bw1/x")),
            "providers[1].managedPrefix",
        ),
        (
            one(good().billing_group("g")).provider(b2.region("eu").billing_group("g").limits(vec![])),
            "providers[1].limits",
        ),
        (one(good()).copies(2, 1), "copies"),
        (one(good()).ticket_ttl(std::time::Duration::ZERO), "ticketTtl"),
        (one(good()).policy_revision("é"), "policyRevision"),
        (one(good()).rule(Rule::default()), "rules[0].require"),
    ];
    for (config, path) in cases {
        let error = config.validate().unwrap_err();
        assert_eq!((error.code(), error.context()), (Code::InvalidConfig, Some(path)));
        assert!(!format!("{error} {error:?}").contains("VALUE"));
    }
    one(good()).validate().unwrap();
    // A disabled entry is not looked at.
    one(good()).provider(Provider::disabled("b")).validate().unwrap();
}

#[tokio::test]
async fn what_this_build_cannot_do_is_refused() {
    let error = Client::open(World::new(1, memory_db()).config.feature("holograms")).await.unwrap_err();
    assert_eq!((error.code(), error.context()), (Code::InvalidConfig, Some("features")));
    let config = World::new(1, memory_db()).config.allow_ephemeral(false);
    let error = Client::open(config).await.unwrap_err();
    assert_eq!(error.context(), Some("allowEphemeral"));
}

#[cfg(all(unix, feature = "sqlite"))]
#[tokio::test]
async fn the_sqlite_file_is_private() {
    use std::os::unix::fs::PermissionsExt;
    let dir = TempDir::new("private");
    let folder = dir.0.join("deep/down");
    let world = World::new(1, Database::Path(folder.join("routes.sqlite3")));
    let client = world.open().await;
    let mode = |path: &std::path::Path| path.metadata().unwrap().permissions().mode() & 0o777;
    assert_eq!(mode(&folder), 0o700);
    assert_eq!(mode(&folder.join("routes.sqlite3")), 0o600);
    assert_eq!(mode(&folder.join("routes.sqlite3-wal")), 0o600);
    client.close().await;
}

/// Another process that sees no lock switches a new file to WAL under this one, which then waits for
/// itself until the busy timeout is over.
#[cfg(all(target_os = "linux", feature = "sqlite"))]
#[tokio::test]
async fn a_second_client_keeps_the_lock_of_the_first() {
    use std::os::unix::fs::MetadataExt;
    let dir = TempDir::new("locks");
    let path = dir.0.join("routes.sqlite3");
    let world = World::new(1, Database::Path(path.clone()));
    let is_locked = || {
        let (inode, process) = (format!(":{} ", path.metadata().unwrap().ino()), format!(" {} ", std::process::id()));
        let locks = std::fs::read_to_string("/proc/locks").unwrap_or_default();
        locks.lines().any(|line| line.contains(&inode) && line.contains(&process))
    };
    let first = world.open().await;
    if !is_locked() {
        return; // This system does not show its locks.
    }
    let second = world.open().await;
    assert!(is_locked(), "the second client ended the lock");
    first.close().await;
    second.close().await;
}

#[test]
fn the_domain_knows_no_outside_world() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src/domain");
    for entry in std::fs::read_dir(root).unwrap() {
        let path = entry.unwrap().path();
        let text = std::fs::read_to_string(&path).unwrap();
        for word in [
            "sqlx",
            "aws_",
            "tokio",
            "http",
            "std::env",
            "std::fs",
            "std::net",
            "crate::catalog",
            "crate::engine",
            "crate::usecases",
            "crate::ports",
            "SystemTime",
        ] {
            for line in text.lines().filter(|line| line.trim_start().starts_with("use ")) {
                assert!(!line.contains(word), "{word} in {}", path.display());
            }
        }
        assert!(!text.contains("sqlx::") && !text.contains("tokio::") && !text.contains("std::env"));
    }
}

#[test]
fn a_snapshot_is_plain_data() {
    fn plain<T: Send + Sync + Clone>() {}
    plain::<Snapshot>();
    plain::<Client>();
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn where_the_file_is() {
    use crate::catalog::{EPHEMERAL, NETWORK, file_system_in};
    for case in super::vectors::cases("sqlite-filesystems.json") {
        let input = &case["input"];
        let kind = file_system_in(input["mountinfo"].as_str().unwrap(), input["path"].as_str().unwrap().as_ref());
        let verdict = match kind {
            Some(kind) if NETWORK.contains(&kind) => "refused",
            Some(kind) if EPHEMERAL.contains(&kind) => "ephemeral",
            _ => "ok",
        };
        let mut found = serde_json::json!({ "verdict": verdict });
        if let Some(kind) = kind {
            found["type"] = kind.into();
        }
        assert_eq!(found, case["expected"], "{}", case["name"]);
    }
    if std::path::Path::new("/dev/shm").is_dir() {
        let path = std::path::PathBuf::from(format!("/dev/shm/bw-{}", crate::domain::names::random_id()));
        let client = World::new(1, Database::Path(path.join("routes.sqlite3"))).open().await;
        assert_eq!(client.inspect().await.unwrap().warnings, ["EPHEMERAL_STORAGE"]);
        client.close().await;
        std::fs::remove_dir_all(path).unwrap();
    }
}
