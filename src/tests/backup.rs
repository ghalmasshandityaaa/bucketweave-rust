//! Backup, restore and reading from a backup.

// The options have more fields with the feature `transforms`.
#![cfg_attr(not(feature = "transforms"), allow(clippy::needless_update))]

use super::support::*;
use crate::domain::limits::Op;
use crate::*;
use std::time::Duration;

async fn backup(client: &Client, options: BackupOptions) -> (Vec<u8>, BackupReport) {
    let mut out = Vec::new();
    let report = client.backups().create(&mut out, options).await.unwrap();
    (out, report)
}

async fn plain(client: &Client) -> Vec<u8> {
    backup(client, BackupOptions::default()).await.0
}

async fn restore(client: &Client, data: &[u8]) -> Result<RestoreReport> {
    client.backups().restore(data, RestoreOptions::default()).await
}

fn accept_loss() -> RestoreOptions {
    RestoreOptions { accept_loss: true, ..Default::default() }
}

/// A new catalog for the same stores.
async fn fresh(world: &World) -> Client {
    Client::open(world.config.clone().database(memory_db())).await.unwrap()
}

fn is_there(world: &World, generation: &str) -> bool {
    world.stores[0].keys().contains(&format!("bw1/g/{generation}"))
}

#[tokio::test]
async fn a_backup_restores() {
    on_every_database("backup", |database| async move {
        let world = World::new(1, database.clone());
        let source = world.open().await;
        source.outbox().enable().await.unwrap();
        source.audit().enable().await.unwrap();
        for number in 0..4 {
            put(&source, &format!("ä/{number}"), &"x".repeat(number)).await;
        }
        put(&source, "ä/1", "again").await;
        source.delete("ä/2", None).await.unwrap();
        let ticket = PresignPutOptions { size: 3, ..Default::default() };
        let ticket = source.presign_put("up", ticket).await.unwrap();
        for whole_database in [false, true] {
            let options = BackupOptions { whole_database, ..Default::default() };
            let (file, report) = backup(&source, options).await;
            assert_eq!((report.bytes, report.namespace.is_none()), (file.len() as u64, whole_database));
            assert_eq!(report.tables.contains_key("usage"), whole_database);
            assert_eq!(report.sha256, crate::domain::json::sha256_hex(&file));

            let target = fresh(&world).await;
            let restored = restore(&target, &file).await.unwrap();
            assert_eq!((&restored.tables, restored.deletions_paused), (&report.tables, true));
            assert_eq!(read(&target, "ä/1").await.as_deref(), Some("again"));
            assert_eq!(target.head("ä/3").await.unwrap(), source.head("ä/3").await.unwrap());
            // The chain goes on with a row for the restore, as that of the source with one for the backup.
            let rows = |report: AuditReport| (report.valid, report.rows);
            let before = rows(source.audit().verify_chain().await.unwrap());
            assert_eq!(rows(target.audit().verify_chain().await.unwrap()), before);
            check_usage(&target).await;
            world.stage(0, &ticket, "abc");
            target.complete_upload(&ticket.upload_id, None).await.unwrap();
            assert_eq!(read(&target, "up").await.as_deref(), Some("abc"));
            assert_eq!(put(&target, "new", "1").await.revision, 1);
            check_usage(&target).await;
        }

        // Back into a database of the same kind.
        let (file, _) = backup(&source, BackupOptions { whole_database: true, ..Default::default() }).await;
        assert_eq!(code(restore(&source, &file).await), Code::Conflict);
        let db = &source.engine().db;
        for table in ["routes", "transfers", "outbox", "audit", "usage", "cursors"] {
            execute(db, &format!("DELETE FROM bucketweave_{table}")).await;
        }
        restore(&source, &file).await.unwrap();
        assert_eq!(read(&source, "ä/1").await.as_deref(), Some("again"));
        assert!(source.audit().verify_chain().await.unwrap().valid);
        check_usage(&source).await;
    })
    .await;
}

#[tokio::test]
async fn nothing_is_deleted_before_the_restore_is_verified() {
    let world = World::new(1, memory_db());
    let source = world.open().await;
    let kept = put(&source, "kept", "kept").await;
    let lost = put(&source, "lost", "lost").await;
    let changed = put(&source, "changed", "changed").await;
    let file = plain(&source).await;
    let target = fresh(&world).await;
    restore(&target, &file).await.unwrap();
    world.stores[0].objects.lock().unwrap().remove(&format!("bw1/g/{}", lost.generation));
    world.stores[0].place(&format!("bw1/g/{}", changed.generation), "other");
    assert_eq!(target.delete("kept", None).await.unwrap().physical, "pending");
    world.settle(&target).await;
    assert!(is_there(&world, &kept.generation));

    for _ in 0..6 {
        world.stores[0].fail(Op::Head, Fault::Refuse);
    }
    let report = target.backups().verify(VerifyOptions::default()).await.unwrap();
    assert_eq!((report.unreachable, report.deletions_resumed), (2, false));
    world.stores[0].faults.lock().unwrap().clear();
    world.clock.advance(60_000);
    let report = target.backups().verify(VerifyOptions::default()).await.unwrap();
    let counts = (report.recoverable, report.missing, report.mismatched, report.deletions_resumed);
    assert_eq!(counts, (0, 1, 1, true));
    let mut problems: Vec<_> = report.problems.iter().map(|found| (found.key.as_str(), found.outcome)).collect();
    problems.sort_unstable();
    assert_eq!(problems, [("changed", "mismatched"), ("lost", "missing")]);
    world.settle(&target).await;
    assert!(!is_there(&world, &kept.generation));
}

#[tokio::test]
async fn a_large_restore_is_verified_in_steps() {
    let world = World::new(1, memory_db());
    let source = world.open().await;
    for number in 0..9 {
        put(&source, &format!("k{number}"), "x").await;
    }
    let file = plain(&source).await;
    let target = fresh(&world).await;
    restore(&target, &file).await.unwrap();
    assert_eq!(target.delete("k8", None).await.unwrap().physical, "pending");
    let steps = |fail: usize| {
        let (target, store, clock) = (&target, &world.stores[0], &world.clock);
        async move {
            let (mut looked, mut calls, mut cursor) = (0, 0, None);
            loop {
                if calls == fail {
                    for _ in 0..9 {
                        store.fail(Op::Head, Fault::Refuse);
                    }
                }
                let options = VerifyOptions { max_items: 3, cursor: cursor.take(), ..Default::default() };
                let report = target.backups().verify(options).await.unwrap();
                store.faults.lock().unwrap().clear();
                clock.advance(60_000);
                calls += 1;
                looked += report.recoverable + report.unreachable;
                cursor = report.cursor;
                if cursor.is_none() {
                    return (looked, calls, report.deletions_resumed);
                }
                assert!(!report.deletions_resumed);
            }
        }
    };
    // What could not be asked for in the first step is not forgotten in the last one.
    assert_eq!(steps(0).await, (8, 4, false));
    assert_eq!(steps(99).await, (8, 4, true));
    let odd = VerifyOptions { cursor: Some("x".into()), ..Default::default() };
    assert_eq!(code(target.backups().verify(odd).await), Code::InvalidCursor);

    // Whoever accepts the loss does not wait for any provider.
    let target = fresh(&world).await;
    restore(&target, &file).await.unwrap();
    let heads = world.stores[0].count(Op::Head);
    let options = VerifyOptions { accept_loss: true, ..Default::default() };
    assert!(target.backups().verify(options).await.unwrap().deletions_resumed);
    assert_eq!(world.stores[0].count(Op::Head), heads);
}

/// A file that somebody made cannot push the counters out of their bound.
#[tokio::test]
async fn a_restore_checks_every_size_and_their_sum() {
    on_every_database("restoresizes", |database| async move {
        let world = World::new(1, memory_db());
        let source = world.open().await;
        put(&source, "a", "x").await;
        put(&source, "b", "x").await;
        let target = Client::open(world.config.clone().database(database)).await.unwrap();
        put(&target, "other", "x").await;
        target.delete("other", None).await.unwrap();
        world.settle(&target).await;
        for (size, fits) in [((1i64 << 50) + 1, false), (-1, false), (1 << 50, true)] {
            let sizes = format!("size = {size}, stored_size = {size}");
            execute(&source.engine().db, &format!("UPDATE bucketweave_routes SET {sizes}")).await;
            let file = plain(&source).await;
            let empty = fresh(&world).await;
            let restored = restore(&empty, &file).await.map(|_| ());
            assert_eq!(
                restored.map_err(|error| error.code()),
                if fits { Ok(()) } else { Err(Code::Integrity) },
                "{size}"
            );
        }
        // Each is possible, and what the group has already is what makes it too much.
        let file = plain(&source).await;
        let bytes = "UPDATE bucketweave_usage SET committed = 4609434218613702657 WHERE metric = 'bytes'";
        execute(&target.engine().db, bytes).await;
        execute(&target.engine().db, "DELETE FROM bucketweave_routes").await;
        execute(&target.engine().db, "DELETE FROM bucketweave_transfers").await;
        assert_eq!(code(restore(&target, &file).await), Code::Integrity);
        assert_eq!(target.list(ListOptions::default()).await.unwrap().objects, []);
    })
    .await;
}

#[tokio::test]
async fn what_a_restore_refuses() {
    let world = World::new(1, memory_db());
    let client = world.open().await;
    put(&client, "k", "x").await;
    let file = plain(&client).await;
    assert_eq!(code(restore(&client, &file).await), Code::Conflict);
    let target = fresh(&world).await;
    let changed = String::from_utf8(file.clone()).unwrap().replace(r#""size":"1""#, r#""size":"2""#);
    let more = [file.as_slice(), b"\n"].concat();
    for wrong in [&file[..file.len() - 20], changed.as_bytes(), &more, b""] {
        assert_eq!(code(restore(&target, wrong).await), Code::Integrity);
    }
    assert!(!target.exists("k").await.unwrap());
    let elsewhere = world.config.clone().database(memory_db());
    let elsewhere = elsewhere.edit_providers(|providers| providers[0].bucket = Some("elsewhere".into()));
    let elsewhere = Client::open(elsewhere).await.unwrap();
    assert_eq!(code(restore(&elsewhere, &file).await), Code::ConfigConflict);
    assert!(!elsewhere.exists("k").await.unwrap());
    // With the loss accepted, deletions begin at once.
    target.backups().restore(file.as_slice(), accept_loss()).await.unwrap();
    assert_eq!(target.delete("k", None).await.unwrap().physical, "deleted");
}

#[tokio::test]
async fn operations_that_were_under_way_become_recoverable() {
    let world = World::new(1, memory_db());
    let client = world.open().await;
    let options = || PutOptions { idempotency_token: Some("t".into()), ..Default::default() };
    crash(&client, "after-upload", client.put("k", "x", options())).await;
    let file = plain(&client).await;
    let target = fresh(&world).await;
    target.backups().restore(file.as_slice(), accept_loss()).await.unwrap();
    let db = &target.engine().db;
    assert_eq!(ints(db, "SELECT lease_until FROM bucketweave_transfers").await, [0]);
    assert_eq!(ints(db, "SELECT COUNT(*) FROM bucketweave_transfers WHERE lease_owner IS NULL").await, [1]);
    // No lease to wait for.
    assert!(target.run_maintenance(MaintenanceOptions::default()).await.unwrap().completed >= 1);
    target.put("k", "x", options()).await.unwrap();
    assert_eq!(read(&target, "k").await.as_deref(), Some("x"));
    check_usage(&target).await;
}

#[tokio::test]
async fn a_ticket_that_was_being_completed_gets_a_new_final_key() {
    for whole_database in [false, true] {
        let world = World::new(1, memory_db());
        let client = world.open().await;
        let ticket = PresignPutOptions { size: 3, ..Default::default() };
        let ticket = client.presign_put("up", ticket).await.unwrap();
        world.stage(0, &ticket, "abc");
        crash(&client, "after-upload", client.complete_upload(&ticket.upload_id, None)).await;
        let keys = "SELECT physical_key FROM bucketweave_transfers WHERE kind = 'direct'";
        let before = texts(&client.engine().db, keys).await.remove(0);
        let (file, _) = backup(&client, BackupOptions { whole_database, ..Default::default() }).await;
        let target = fresh(&world).await;
        target.backups().restore(file.as_slice(), accept_loss()).await.unwrap();
        let db = &target.engine().db;
        let after = texts(db, keys).await.remove(0);
        assert_ne!(after, before);
        let old = "SELECT physical_key || charges || state FROM bucketweave_transfers WHERE kind = 'cleanup'";
        assert_eq!(texts(db, old).await, [format!("{before}[]pending")]);
        let receipt = target.complete_upload(&ticket.upload_id, None).await.unwrap();
        assert_eq!(after, format!("bw1/g/{}", receipt.generation));
        world.settle(&target).await;
        assert!(!world.stores[0].keys().contains(&before));
        assert_eq!(read(&target, "up").await.as_deref(), Some("abc"));
        check_usage(&target).await;
    }
}

#[tokio::test]
async fn protection_survives_a_restore() {
    let world = World::new(1, memory_db());
    let client = world.open().await;
    client.versions().enable().await.unwrap();
    let (held, kept) = (put(&client, "held", "1").await, put(&client, "kept", "1").await);
    put(&client, "held", "2").await;
    put(&client, "kept", "2").await;
    client.versions().set_legal_hold("held", &held.generation, true).await.unwrap();
    let retention = Retention { mode: RetentionMode::Compliance, until: T0 + 1000, provider_enforced: false };
    client.versions().set_retention("kept", &kept.generation, retention).await.unwrap();
    let file = plain(&client).await;
    let after = fresh(&world).await;
    restore(&after, &file).await.unwrap();
    assert_eq!(after.backups().verify(VerifyOptions::default()).await.unwrap().recoverable, 4);
    let rules = [LifecycleRule {
        id: "old".into(),
        noncurrent: Some(Noncurrent { keep_last: Some(0), older_than: None }),
        ..Default::default()
    }];
    let outcomes = || async {
        let plan = after.lifecycle().plan(&rules, LifecyclePlanOptions::default()).await.unwrap();
        let done = after.lifecycle().apply(&plan, LifecycleBounds::default()).await.unwrap();
        done.into_iter().map(|result| (result.action.key, result.outcome)).collect::<Vec<_>>()
    };
    let retained = |key: &str| (key.to_owned(), "retained");
    assert_eq!(outcomes().await, [retained("held"), retained("kept")]);
    for (key, generation) in [("held", &held.generation), ("kept", &kept.generation)] {
        assert_eq!(code(after.versions().delete(key, generation).await), Code::Retention);
        assert!(is_there(&world, generation));
    }
    check_usage(&after).await;
    world.clock.advance(1001);
    assert_eq!(outcomes().await, [retained("held"), ("kept".to_owned(), "deleted")]);
    check_usage(&after).await;
}

#[tokio::test]
async fn reading_without_the_database() {
    let world = World::new(1, memory_db());
    let client = world.open().await;
    put(&client, "a/1", "one").await;
    let file = plain(&client).await;
    let config = world.config.clone().database(Database::Path("/proc/never/x".into()));
    let open = |age| Recovery::open(config.clone(), file.as_slice(), age, RestoreOptions::default());
    let reader = open(None).await.unwrap();
    let object = reader.get("a/1", GetOptions::default()).await.unwrap();
    assert_eq!(object.body.bytes().await.unwrap(), "one");
    assert_eq!(reader.head("a/1").await.unwrap().size, 3);
    assert_eq!(reader.list(ListOptions::default()).await.unwrap().objects.len(), 1);
    assert_eq!(reader.created_at(), T0);
    reader.close().await;
    world.clock.advance(5001);
    assert_eq!(code(open(Some(Duration::from_millis(5000))).await.map(|_| ())), Code::Conflict);
    open(Some(Duration::from_millis(5001))).await.unwrap().close().await;
}

#[tokio::test]
async fn an_authorizer_is_asked_for_what_is_read_from_a_backup() {
    let mut world = World::new(1, memory_db());
    world.config = world.config.authorizer(|request: &crate::ports::AccessRequest| {
        request.principal == "ops" || (request.principal == "app" && request.key.as_deref() == Some("a"))
    });
    let ops = world.open().await.for_principal("ops", Default::default());
    put(&ops, "a", "one").await;
    put(&ops, "b", "two").await;
    let file = plain(&ops).await;
    let reader = Recovery::open(world.config.clone(), file.as_slice(), None, RestoreOptions::default()).await.unwrap();
    assert_eq!(code(reader.head("a").await), Code::AccessDenied);
    let app = reader.for_principal("app", Default::default());
    reader.close().await;
    assert_eq!(code(app.head("a").await), Code::Closed);
    let reader = Recovery::open(world.config.clone(), file.as_slice(), None, RestoreOptions::default()).await.unwrap();
    let app = reader.for_principal("app", Default::default());
    drop(reader);
    assert_eq!(app.head("a").await.unwrap().size, 3);
    assert_eq!(code(app.get("b", GetOptions::default()).await), Code::AccessDenied);
    assert_eq!(code(app.list(ListOptions::default()).await), Code::AccessDenied);
}

/// What every operation of this kind does with content that only its owner can read.
#[cfg(feature = "transforms")]
#[tokio::test]
async fn encrypted_objects_and_backups() {
    use crate::ports::LocalKeys;
    use std::sync::Arc;
    let keys = LocalKeys::new("k1", [7; 32]);
    let secret = "plain text that must not be stored ".repeat(50);
    let mut world = World::new(3, memory_db());
    world.config = world.config.transforms(Transforms::new(keys.clone())).copies(2, 2);
    let client = world.open().await;
    client.versions().enable().await.unwrap();
    let first = put(&client, "k", &secret).await;
    put(&client, "k", "second").await;
    client.versions().set_legal_hold("k", &first.generation, true).await.unwrap();

    let options = BackupOptions { keys: Some(Arc::new(keys.clone())), ..Default::default() };
    let (file, report) = backup(&client, options).await;
    assert!(report.encrypted && !file.windows(6).any(|part| part == b"bw1/g/"));
    let other = fresh(&world).await;
    assert_eq!(code(restore(&other, &file).await), Code::KeyUnavailable);
    let wrong = RestoreOptions { keys: Some(Arc::new(LocalKeys::new("k1", [8; 32]))), ..Default::default() };
    assert_eq!(code(other.backups().restore(file.as_slice(), wrong).await), Code::KeyUnavailable);
    let right = RestoreOptions { keys: Some(Arc::new(keys)), ..Default::default() };
    other.backups().restore(file.as_slice(), right).await.unwrap();
    assert_eq!(read(&other, "k").await.as_deref(), Some("second"));
    other.close().await;

    // Drained with its copies and its held version.
    client.reload(World::set_mode(world.config.clone(), 0, ProviderMode::Cordoned)).await.unwrap();
    let options = DrainOptions { link_grace: Duration::ZERO, ..Default::default() };
    assert_eq!(client.drain().step("a", options).await.unwrap().state, "done");
    client.run_maintenance(MaintenanceOptions::default()).await.unwrap();
    assert!(world.stores[0].keys().is_empty());
    let old = client.versions().get("k", &first.generation, None).await.unwrap();
    assert_eq!(old.body.bytes().await.unwrap(), secret);
    assert_eq!(code(client.versions().delete("k", &first.generation).await), Code::Retention);
    client.drain().detach("a").await.unwrap();
    check_usage(&client).await;

    // They leave as plain ones.
    let dir = TempDir::new("export");
    let mut folder = ExportFolder::new(&dir.0);
    client.portability().export_objects(&mut folder, ExportOptions::default()).await.unwrap();
    let (entry, _) = folder.items().unwrap().remove(0);
    assert_eq!(std::fs::read(dir.0.join("objects").join(entry.generation)).unwrap(), b"second");
}

/// A file as somebody could have written it, with a hash that is right.
fn forged(header: &str, rows: &[&str]) -> Vec<u8> {
    let mut out: String = std::iter::once(&header).chain(rows).map(|line| format!("{line}\n")).collect();
    let hash = crate::domain::json::sha256_hex(&out);
    out += &format!(r#"{{"end":true,"rows":"{}","sha256":"{hash}"}}"#, rows.len());
    (out + "\n").into()
}

#[tokio::test]
async fn a_snapshot_of_one_namespace_brings_nothing_else() {
    let world = World::new(1, memory_db());
    let target = fresh(&world).await;
    let header =
        r#"{"bwSnapshot":"1","createdAt":1,"encrypted":false,"features":[],"namespace":"test","schemaVersion":"1"}"#;
    let cursor = |namespace: &str, name: &str| {
        format!(
            r#"{{"r":{{"name":"{name}","namespace":"{namespace}","revision":"1","updated_at":"1","value":"v"}},"t":"cursors"}}"#
        )
    };
    let usage = r#"{"r":{"committed":"5","metric":"bytes","reserved":"0","scope":"a","updated_at":"1","window_id":""},"t":"usage"}"#;
    let wrong =
        [cursor("other", "rr:default"), cursor("", "meta:fence"), cursor("test", "meta:restored"), usage.into()];
    for row in wrong {
        assert_eq!(code(restore(&target, &forged(header, &[&row])).await), Code::Integrity, "{row}");
    }
    let whole = header.replace(r#""namespace":"test","#, "");
    let fence = cursor("", "meta:fence");
    assert_eq!(code(restore(&target, &forged(&whole, &[&fence])).await), Code::Integrity);
    put(&target, "k", "x").await;
    let fresh = fresh(&world).await;
    restore(&fresh, &forged(header, &[&cursor("test", "rr:default")])).await.unwrap();
}

#[tokio::test]
async fn the_whole_database_needs_an_administrator() {
    let mut world = World::new(1, memory_db());
    world.config = world.config.authorizer(|request: &crate::ports::AccessRequest| request.action == "export");
    let client = world.open().await.for_principal("p", Default::default());
    plain(&client).await;
    let whole = BackupOptions { whole_database: true, ..Default::default() };
    assert_eq!(code(client.backups().create(Vec::new(), whole).await), Code::AccessDenied);
}

#[tokio::test]
async fn a_restore_never_turns_a_feature_off() {
    let world = World::new(1, memory_db());
    let client = world.open().await;
    client.outbox().enable().await.unwrap();
    put(&client, "k", "x").await;
    let file = plain(&client).await;
    let target = fresh(&world).await;
    target.audit().enable().await.unwrap();
    restore(&target, &file).await.unwrap();
    assert_eq!(target.inspect().await.unwrap().features, ["audit", "outbox"]);
    put(&target, "k", "y").await;
    // The restore and the write.
    assert_eq!(target.audit().verify_chain().await.unwrap().rows, 2);
}
