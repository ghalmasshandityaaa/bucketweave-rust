# Reference

Every public item of the crate `bucketweave`, first by area with its errors and an example, then [item by item](#every-public-item) with signatures, fields and variants. `python3 scripts/docs.py` checks in CI that no public item or member is missing, and `cargo test --all-features` compiles the examples. The names of the calls in the other languages are in [portability](portability.md).

- [Every call](#every-call)
- [Configuration](#configuration), [objects](#objects), [direct upload and links](#direct-upload-and-links), [insight](#insight), [maintenance and jobs](#maintenance-and-jobs)
- Extensions: [copy and move](#copy-and-move), [versions and retention](#versions-and-retention), [replicas and scrub](#replicas-and-scrub), [multipart](#multipart), [transforms](#transforms), [lifecycle and drain](#lifecycle-and-drain), [imports and portability](#imports-and-portability), [outbox, audit, metrics, admin](#outbox-audit-metrics-admin), [backup and relocation](#backup-and-relocation)
- [Callbacks and your own store](#callbacks-and-your-own-store), [webhooks](#webhooks)
- [Errors](#errors)

## Every call

Calls are `async` and need a tokio runtime; the library makes none. They return `bucketweave::Result<T>`. Times are `i64` milliseconds since the Unix epoch, sizes are `u64` bytes, revisions are `i64`.

A `Client` is cheap to clone and safe to share. With an `authorizer`, make the calls through `client.for_principal(who, attributes)`. Dropping a future stops the operation where it is; [maintenance](#maintenance-and-jobs) finishes or cleans up what was left.

Any call can fail with `INVALID_ARGUMENT`, `ACCESS_DENIED`, `CATALOG_UNAVAILABLE`, `CLOSED`, `TIMEOUT` and, when a commit got no answer, `UNCERTAIN`. The lists below name what comes on top. The first use of an extension adds its tables; with `Migrations::Manual` or `Validate` that is `SCHEMA` until you have migrated them (`Config::feature`, `Client::migrate`).

## Configuration

`Config` is a builder: nothing is read from the environment. `validate`, `effective` and `diff` need neither a database nor a provider.

| Call | Errors |
|---|---|
| `Client::open` | `INVALID_CONFIG`, `CONFIG_CONFLICT`, `POLICY_CONFLICT`, `SCHEMA` |
| `Client::migrate` | `INVALID_CONFIG`, `SCHEMA` |
| `Client::reload` | as `open`; the old configuration stays |
| `Client::close` | none |

```rust,no_run
use bucketweave::{Client, Config, Credentials, Database, Provider, Strategy};

async fn open(key: String, secret: String) -> bucketweave::Result<Client> {
    let provider = Provider::preset("main", "aws-s3")
        .region("eu-central-1")
        .bucket("files")
        .credentials(Credentials::new(key, secret));
    let config = Config::new("my-app")
        .database(Database::Url("postgres://app@db/app".into()))
        .strategy(Strategy::RoundRobin)
        .provider(provider);
    config.validate()?;
    Client::open(config).await
}
```

## Objects

| Call | Result | Errors |
|---|---|---|
| `put(key, body, PutOptions)` | `Receipt` | `NO_ELIGIBLE_PROVIDER`, `CONFLICT`, `IDEMPOTENCY_MISMATCH`, `IN_PROGRESS`, `INTEGRITY`, `LENGTH_REQUIRED`, `REPLAY_REQUIRED`, `CONTENT_REJECTED`, `CONTENT_CHECK_FAILED`, provider errors |
| `get(key, GetOptions)` | `Object` | `NOT_FOUND`, `NOT_MODIFIED`, `CONFLICT`, `INVALID_RANGE`, `INTEGRITY`, `PARTIAL_READ`, `ROUTE_UNAVAILABLE`, `KEY_UNAVAILABLE`, provider errors |
| `head(key)`, `exists(key)` | `ObjectInfo`, `bool` | `NOT_FOUND` (`head`) |
| `verify(key)` | `ObjectInfo` | `NOT_FOUND`, `INTEGRITY`, `ROUTE_UNAVAILABLE`, provider errors |
| `list(ListOptions)` | `ListPage` | `INVALID_CURSOR` |
| `delete(key, if_revision)` | `DeleteReceipt` | `NOT_FOUND`, `CONFLICT` |

Provider errors are `PROVIDER_AUTH`, `PROVIDER_QUOTA`, `PROVIDER_REJECTED`, `PROVIDER_UNAVAILABLE` and `THROTTLED`. `get` compares size and ETag of the provider's answer with the catalog before the first byte, and the SHA-256 at the end of a full read: use the content only when the stream ended without an error.

```rust,no_run
use bucketweave::{ByteRange, Client, GetOptions, ListOptions, PutOptions};

async fn objects(client: &Client) -> bucketweave::Result<()> {
    client.put("notes/1", "hello", PutOptions { if_absent: true, ..Default::default() }).await?;
    let options = GetOptions { range: Some(ByteRange::Inclusive(0, 1)), ..Default::default() };
    let first = client.get("notes/1", options).await?.body.bytes().await?;
    assert_eq!(&first[..], b"he");
    let page = client.list(ListOptions { prefix: "notes/".into(), ..Default::default() }).await?;
    for object in page.objects {
        println!("{} {}", object.key, object.size);
    }
    client.delete("notes/1", None).await?;
    Ok(())
}
```

A body is anything that converts into `Body` (`Vec<u8>`, `Bytes`, `String`, `&'static str`), `Body::factory` for a large source that can be opened again, or `Body::stream` for one that can be read once: a failure after it was read is `REPLAY_REQUIRED`.

## Direct upload and links

| Call | Result | Errors |
|---|---|---|
| `presign_get(key, PresignGetOptions)` | `SignedDownload` | `NOT_FOUND`, `UNSUPPORTED`, `ROUTE_UNAVAILABLE` |
| `presign_put(key, PresignPutOptions)` | `UploadTicket` | `NO_ELIGIBLE_PROVIDER`, `CONFLICT`, `IDEMPOTENCY_MISMATCH`, `UNSUPPORTED` |
| `complete_upload(upload_id, caller_scope)` | `Receipt` | `NOT_FOUND`, `NOT_UPLOADED`, `EXPIRED`, `IN_PROGRESS`, `CONFLICT`, `INTEGRITY`, `CONTENT_REJECTED`, `CONTENT_CHECK_FAILED` |
| `abort_upload(upload_id, caller_scope)` | `()` | `NOT_FOUND`, `CONFLICT`, `IN_PROGRESS` |
| `transfer_status(operation_id)` | `TransferStatus` | `NOT_FOUND` |

There is no POST policy form: the upload is one signed `PUT` ([why](adr/0003-direct-upload.md)).

```rust,no_run
use bucketweave::{Client, PresignPutOptions};

async fn upload(client: &Client, size: u64) -> bucketweave::Result<()> {
    let options = PresignPutOptions { size, caller_scope: Some("user:7".into()), ..Default::default() };
    let ticket = client.presign_put("photos/7.jpg", options).await?;
    // The browser sends `ticket.method` to `ticket.url` with `ticket.headers` and the file.
    let receipt = client.complete_upload(&ticket.upload_id, Some("user:7")).await?;
    println!("{}", receipt.generation);
    Ok(())
}
```

## Insight

| Call | Result | Errors |
|---|---|---|
| `explain_write(key, ExplainOptions)` | `Decision`; nothing is reserved | none |
| `explain_read(key)` | `ReadDecision` | `NOT_FOUND` |
| `locate(key)` | `Location` | `NOT_FOUND` |
| `usage()` | `UsageReport` | none |
| `health(probe)` | `Vec<ProviderHealth>` | none |
| `inspect()` | `Inspection` | none |
| `cache_stats()`, `clear_cache()` | `Option<CacheStats>` | none |

```rust,no_run
use bucketweave::{Client, ExplainOptions};

async fn look(client: &Client) -> bucketweave::Result<()> {
    let decision = client.explain_write("a.bin", ExplainOptions { size: 1 << 20, ..Default::default() }).await?;
    println!("{:?}", decision.selected);
    for group in client.usage().await?.groups {
        println!("{group:?}");
    }
    println!("{:?}", client.health(true).await?);
    Ok(())
}
```

## Maintenance and jobs

Nothing runs by itself. Call `run_maintenance` from a scheduler; `cleanup` does the deletions only.

| Call | Result | Errors |
|---|---|---|
| `run_maintenance(MaintenanceOptions)`, `cleanup(…)` | `MaintenanceReport` | provider errors are counted, not returned |
| `jobs().list`, `get`, `run`, `pause`, `resume`, `retry`, `cancel` | `JobInfo` | `NOT_FOUND`, `CONFLICT`, `IN_PROGRESS` |

```rust,no_run
use bucketweave::{Client, JobFilter, MaintenanceOptions};
use std::time::Duration;

async fn tick(client: &Client) -> bucketweave::Result<()> {
    let options = MaintenanceOptions { max_time: Duration::from_secs(30), ..Default::default() };
    let report = client.run_maintenance(options).await?;
    println!("{} left", report.remaining);
    for job in client.jobs().list(JobFilter::default()).await? {
        println!("{} {} {}", job.id, job.kind, job.state);
    }
    Ok(())
}
```

## Copy and move

| Call | Result | Errors |
|---|---|---|
| `copy(from, to, CopyOptions)` | `Receipt` | those of `get` and `put`; `UNSUPPORTED` when bytes would pass through the process and `allow_transfer` is off |
| `move_object(from, to, CopyOptions)` | `MoveReceipt` | as `copy`; the old key is deleted only if it is still what was copied |
| `move_prefix(from, to, allow_transfer)` | `JobInfo` | `CONFLICT` for the same job with other options |

A move is a copy, a check and a delete. A prefix move is not atomic.

```rust,no_run
use bucketweave::{Client, CopyOptions};

async fn archive(client: &Client) -> bucketweave::Result<()> {
    client.copy("a.pdf", "copy/a.pdf", CopyOptions::default()).await?;
    let options = CopyOptions { allow_transfer: true, ..Default::default() };
    client.move_object("a.pdf", "archive/a.pdf", options).await?;
    client.move_prefix("inbox/", "done/", false).await?;
    Ok(())
}
```

## Versions and retention

`client.versions()`. Errors: `NOT_FOUND`, `CONFLICT`, `RETENTION` (deleting what is retained, or shortening compliance), `UNSUPPORTED` (`provider_enforced` without the capability `objectLock`). Permanent deletion needs the action `permanent-delete`, shortening governance `bypass-retention`.

```rust,no_run
use bucketweave::{Client, Retention, RetentionMode};

async fn history(client: &Client, until: i64) -> bucketweave::Result<()> {
    client.versions().enable().await?;
    let versions = client.versions().list("report.pdf", 10, None).await?;
    if let Some(old) = versions.iter().find(|version| !version.current) {
        let keep = Retention { mode: RetentionMode::Governance, until, provider_enforced: false };
        client.versions().set_retention("report.pdf", &old.generation, keep).await?;
        client.versions().restore("report.pdf", &old.generation, None).await?;
    }
    Ok(())
}
```

## Replicas and scrub

With `Config::copies(n, w)` a write goes to `n` providers of different `domain`. `client.replicas()` lists, adds, repairs and trims copies; `client.scrub()` reads stored bytes and compares their SHA-256.

Errors: `NOT_FOUND`, `NO_ELIGIBLE_PROVIDER` (`replicate`), `CONFLICT` for the same job with other options. A copy that does not match is not an error of `scrub`: it is in the result and is not read any more.

```rust,no_run
use bucketweave::{Client, ScrubOptions};

async fn check(client: &Client) -> bucketweave::Result<()> {
    client.replicas().backfill("", None).await?;
    client.replicas().repair(100).await?;
    for copy in client.replicas().list("report.pdf").await? {
        println!("{} {}", copy.provider_id, copy.state);
    }
    let report = client.scrub().run(ScrubOptions::default()).await?;
    println!("{} ok, {} quarantined", report.ok, report.quarantined);
    Ok(())
}
```

## Multipart

`client.uploads()`, S3 stores only. Errors: `NOT_FOUND`, `UNSUPPORTED`, `NO_ELIGIBLE_PROVIDER`, `EXPIRED`, `NOT_UPLOADED` (a part is missing), `INTEGRITY` (a part is not the one that was recorded), `IN_PROGRESS`, `CONFLICT`, `CONTENT_REJECTED`, `CONTENT_CHECK_FAILED`.

```rust,no_run
use bucketweave::{Client, MultipartOptions};

async fn large(client: &Client, first: Vec<u8>, last: Vec<u8>) -> bucketweave::Result<()> {
    let size = (first.len() + last.len()) as u64;
    let options = MultipartOptions { size, part_size: Some(first.len() as u64), ..Default::default() };
    let session = client.uploads().begin("film.mp4", options).await?;
    client.uploads().upload_part(&session.upload_id, 1, first, None).await?;
    client.uploads().upload_part(&session.upload_id, 2, last, None).await?;
    client.uploads().complete(&session.upload_id, None).await?;
    Ok(())
}
```

## Transforms

Feature `transforms`. `Config::transforms` turns encryption on for every new object. Signed downloads, direct uploads and multipart are then `UNSUPPORTED`. A missing key is `KEY_UNAVAILABLE`, damaged data `INTEGRITY`. `client.encryption().rewrap` wraps the data keys with the current key; no object is read or written.

```rust,no_run
use bucketweave::{Client, Codec, Config, LocalKeys, RewrapOptions, Transforms};

fn encrypted(config: Config, key: [u8; 32]) -> Config {
    config.transforms(Transforms::new(LocalKeys::new("2026-01", key)).codec(Codec::Zstd))
}

async fn rotate(client: &Client) -> bucketweave::Result<()> {
    let report = client.encryption().rewrap(RewrapOptions { max_items: 100, ..Default::default() }).await?;
    println!("{}", report.rewrapped);
    Ok(())
}
```

## Lifecycle and drain

`client.lifecycle()` deletes by prefix, tag, age, size and number of versions; `plan` changes nothing. There is no rule by last access, because reads are not recorded, and no archive or storage class. `client.drain()` moves everything away from a provider; set its mode to `Cordoned` or `ReadOnly` first.

Errors: `CONFLICT` (a job with other rules is open, or `detach` while something is left), `UNSUPPORTED`; per object results say `RETENTION` where a hold wins.

```rust,no_run
use bucketweave::{Client, DrainOptions, LifecycleRule};
use std::time::Duration;

async fn tidy(client: &Client) -> bucketweave::Result<()> {
    let rules = [LifecycleRule {
        id: "logs".into(),
        prefix: Some("logs/".into()),
        older_than: Some(Duration::from_secs(90 * 86_400)),
        ..Default::default()
    }];
    let plan = client.lifecycle().plan(&rules, Default::default()).await?;
    println!("{} deletions", plan.actions.len());
    client.lifecycle().apply(&plan, Default::default()).await?;
    let job = client.drain().step("old", DrainOptions::default()).await?;
    println!("{}", job.state);
    Ok(())
}
```

## Imports and portability

`client.imports()` records or copies objects that are in a bucket already. A key that is taken is `CONFLICT`. `client.portability()` exports objects, imports them and copies another namespace into this one; an existing key is never overwritten by an import.

```rust,no_run
use bucketweave::{Client, ExportFolder, ExportOptions, Ownership, ScanOptions, SyncOptions};

async fn bring(client: &Client, other: &Client) -> Result<(), Box<dyn std::error::Error>> {
    let page = client.imports().scan("main", ScanOptions::default()).await?;
    let keys = page.objects.iter().map(|object| (object.key.clone(), object.key.clone()));
    client.imports().adopt("main", keys, Ownership::External).await?;
    let mut folder = ExportFolder::new("export");
    client.portability().export_objects(&mut folder, ExportOptions::default()).await?;
    client.portability().import_objects(folder.items()?).await?;
    let options = SyncOptions { name: "nightly".into(), ..Default::default() };
    client.portability().sync_one_way(other, options).await?;
    Ok(())
}
```

## Outbox, audit, metrics, admin

- `client.outbox()`: every change as an event, delivered at least once and in order for each key. `ack` and `reschedule` with an old fence are `CONFLICT`.
- `client.audit()`: who changed what, in a chain of hashes. The actor is the attribute `actor`.
- `client.metrics()`: counts and durations of requests of this process, in fixed buckets.
- `client.admin()`: changes to a bucket itself; needs the action `admin`. `UNSUPPORTED` where the store cannot. The library creates no bucket unless you call `create_bucket`.

```rust,no_run
use bucketweave::Client;
use std::time::Duration;

async fn operate(client: &Client) -> bucketweave::Result<()> {
    client.outbox().enable().await?;
    for event in client.outbox().claim(100, Duration::from_secs(60)).await? {
        println!("{}", event.body);
        client.outbox().ack(&event.id, event.fence).await?;
    }
    client.audit().enable().await?;
    println!("{}", client.audit().verify_chain().await?.valid);
    client.metrics().start();
    println!("{:?}", client.metrics().snapshot(Duration::from_secs(300))?);
    println!("{:?}", client.admin().inspect_bucket("main").await?);
    Ok(())
}
```

## Backup and relocation

Feature `backup`. `client.backups()` writes and restores a snapshot of the catalog, `Recovery` reads by a snapshot while the database is away, and `client.relocation()` moves the catalog to another database. All need the action `admin`. See [recovery](recovery.md).

Errors: `INTEGRITY` (a damaged snapshot), `CONFLICT` (restore into a catalog that is not empty, a snapshot older than allowed), `KEY_UNAVAILABLE`, `SCHEMA`. Writes are `CATALOG_UNAVAILABLE` while a move pauses them.

```rust,no_run
use bucketweave::{BackupOptions, Client, Database, RestoreOptions, VerifyOptions};
use std::time::Duration;

async fn keep(client: &Client, empty: &Client) -> Result<(), Box<dyn std::error::Error>> {
    client.backups().create(tokio::fs::File::create("catalog.snapshot").await?, BackupOptions::default()).await?;
    let file = tokio::fs::File::open("catalog.snapshot").await?;
    empty.backups().restore(file, RestoreOptions::default()).await?;
    empty.backups().verify(VerifyOptions::default()).await?;
    let to = Database::Url("postgres://app@db/app".into());
    client.relocation().transfer(&to, Duration::from_secs(360)).await?;
    Ok(())
}
```

## Callbacks and your own store

- `ports::Authorizer`, also a closure `Fn(&AccessRequest) -> bool`: asked before anything happens. A panic denies. Calls about many keys ask once with a `prefix`, and a yes covers everything below it ([security](security.md#calls-about-many-keys)).
- `ports::ContentPolicy`: sees uploaded bytes before anybody can read them. `Ok(false)` is `CONTENT_REJECTED`, an error or no answer in time `CONTENT_CHECK_FAILED`. Set the same one in every process.
- `Config::on_event`: called after the outcome is decided. A panic is ignored.
- `Config::backend`: your own store. Give the traits of `ports` it has; a missing one is a missing capability, and a call that needs it is `UNSUPPORTED`.

```rust,no_run
use bucketweave::Config;
use bucketweave::ports::AccessRequest;

fn guard(config: Config) -> Config {
    config
        .authorizer(|request: &AccessRequest| request.principal == "service")
        .on_event(|event| println!("{} {}", event.kind, event.outcome))
}
```

## Webhooks

Feature `webhook`: `webhook::sign` and `webhook::verify` for the header `bw-signature`. No errors: `verify` answers `false`. Remember event ids, because a request can be sent again within `TOLERANCE`.

```rust,no_run
use bucketweave::webhook;

fn signed(secret: &str, body: &[u8], now_ms: i64) -> bool {
    let header = webhook::sign(secret, body, now_ms);
    webhook::verify(secret, body, &header, now_ms)
}
```

## Errors

Every failure is an `Error`. `code()` is stable and the same in all engines, `as_str()` is its text. Printing and serialising show the code, a fixed message and safe context only; `native()` has the error of the SDK or driver, which can hold signed URLs.

| Code | |
|---|---|
| `ACCESS_DENIED` | The authorizer said no |
| `CATALOG_UNAVAILABLE`, `SCHEMA` | The database cannot be used, or its tables do not fit this version |
| `CLOSED` | The client is closed |
| `CONFIG_CONFLICT`, `INVALID_CONFIG`, `POLICY_CONFLICT` | The configuration is wrong, or contradicts what the database records |
| `CONFLICT`, `IDEMPOTENCY_MISMATCH`, `IN_PROGRESS` | A condition did not hold, the token belongs to other arguments, or the work runs elsewhere |
| `CONTENT_CHECK_FAILED`, `CONTENT_REJECTED` | The content policy |
| `EXPIRED`, `NOT_UPLOADED` | The ticket or session is over, or nothing arrived |
| `INTEGRITY` | The bytes are not the recorded ones |
| `INVALID_ARGUMENT`, `INVALID_CURSOR`, `INVALID_RANGE`, `LENGTH_REQUIRED` | The call is wrong |
| `KEY_UNAVAILABLE` | A key of `transforms` is missing |
| `NOT_FOUND`, `NOT_MODIFIED` | |
| `NO_ELIGIBLE_PROVIDER` | No provider may take the write; see `reasons()` |
| `PARTIAL_READ` | A download broke and could not go on |
| `PROVIDER_AUTH`, `PROVIDER_QUOTA`, `PROVIDER_REJECTED`, `PROVIDER_UNAVAILABLE`, `THROTTLED`, `ROUTE_UNAVAILABLE` | What the provider of the object answered |
| `REPLAY_REQUIRED` | The body was read once and cannot be sent again |
| `RETENTION` | The object is retained |
| `TIMEOUT`, `UNCERTAIN` | The deadline passed, or nobody can tell whether it happened |
| `UNSUPPORTED` | This provider or configuration cannot do it |


## Every public item

Traits that a type implements (`Clone`, `Debug`, `Default`, `Stream`, `AsyncRead`, …) are not listed: `cargo doc` has them.

### struct `Admin`

Changes to a bucket. Each call needs the action admin, and credentials that may administrate the bucket. Keep such credentials out of the process that serves users: a client for this can be opened, used and closed.

- `inspect_bucket(&self, provider: &str) -> Result<BucketState>`: What the bucket is like. A missing one is no error.
- `create_bucket(&self, provider: &str) -> Result<()>`: Makes the bucket.
- `delete_empty_bucket(&self, provider: &str) -> Result<()>`: Deletes the bucket. PROVIDER_REJECTED while anything is in it.
- `set_cors(&self, provider: &str, rules: &[CorsRule]) -> Result<()>`: Replaces all CORS rules of the bucket. For direct upload allow PUT and the headers of the ticket.
- `set_versioning(&self, provider: &str, enabled: bool) -> Result<()>`: Versions kept by the provider, which the versions of this library do not need. Set the capability versionedBucket of this provider before you turn it on: without it deleted bytes would stay in the bucket.
- `expire_staging(&self, provider: &str, days: u32) -> Result<()>`: Lets the provider delete abandoned direct uploads by itself after some days, which must be more than a ticket can last. Published objects are never below this prefix.

### struct `Audit`

A row is written in the transaction of each change, and for each call that the authorizer denied. The actor is the attribute actor of Client::for_principal. The principal itself is never stored, because it may be a credential.

- `enable(&self) -> Result<()>`: Records from now on, in every process and engine that uses the namespace. It cannot be undone. All writers of the namespace then wait for each other for a moment at the end of their transaction.
- `list(&self, filter: AuditFilter) -> Result<Vec<AuditEntry>>`: Links in the order of the chain.
- `verify_chain(&self) -> Result<AuditReport>`: Finds the first row that was changed or is missing. Whoever can write to the database can also write a whole new chain. Keep head somewhere else and compare it.

### struct `AuditEntry`

One link of the chain.

- `seq: i64`: Position, from 1 without gaps.
- `occurred_at: i64`: Time, ms since the epoch.
- `actor: Option<String>`: The attribute actor of the caller.
- `action: String`: For example write.
- `key: Option<String>`: Logical key.
- `generation: Option<String>`: Generation concerned.
- `revision: Option<i64>`: Route revision after the change.
- `provider_id: Option<String>`: Provider concerned.
- `operation_id: Option<String>`: Transfer or job.
- `outcome: String`: ok, denied or failed.
- `code: Option<String>`: Error code when it is not ok.
- `details: Value`: More facts.
- `prev_hash: String`: Hash of the row before.
- `hash: String`: Hash of this row.

### struct `AuditFilter`

Which links to list.

- `key: Option<String>`: Only those about this key.
- `after: i64`: Only those after this position.
- `limit: Option<u32>`: 1 to 1000. Default 100.

### struct `AuditReport`

Result of Audit::verify_chain.

- `valid: bool`: Whether every link is what it was.
- `rows: i64`: Links that are right, from the first on.
- `head: Option<String>`: Position and hash of the last of them, for a comparison with one that you kept elsewhere.
- `first_bad_seq: Option<i64>`: The first position that was changed or is missing.

### struct `BackupOptions`

What a backup takes.

- `whole_database: bool`: All namespaces of the database instead of that of the client.
- `keys: Option<Arc<dyn KeyProvider>>`: Encrypts the file.

### struct `BackupReport`

Result of a backup.

- `namespace: Option<String>`: None for the whole database.
- `created_at: i64`: The moment it shows, ms since the epoch.
- `tables: BTreeMap<String, u64>`: Rows by table.
- `bytes: u64`: Length of the file.
- `sha256: String`: SHA-256 of the file.
- `encrypted: bool`: Whether it is encrypted.

### struct `Backups`

Backups of the catalog. Without its catalog nobody knows which bytes belong to which key.

- `create(&self, sink: impl AsyncWrite + Unpin, options: BackupOptions) -> Result<BackupReport>`: Writes the catalog as it is at one moment. The sink gets it after all of it was read, so the database does not wait for a slow one. The file holds keys, metadata and tags. An error while it is written leaves a part of it in the sink, which no restore accepts.
- `restore(&self, source: impl AsyncRead + Unpin, options: RestoreOptions) -> Result<RestoreReport>`: Puts a backup into an empty catalog, or that of one namespace into a catalog without it. CONFLICT when something is there. Nothing is written before all of the file was checked. Uploads that were open go on with their tokens and tickets.
- `verify(&self, options: VerifyOptions) -> Result<VerifyReport>`: Asks the providers for the recorded copies after a restore, some at a time: call it with the cursor of the report until there is none. Deletions go on when all of them could be asked, or at once with accept_loss.

### struct `Body`

The content of an upload. Bytes and factories can be sent again when an attempt fails. A plain stream can be read only once.

- `bytes(bytes: impl Into<Bytes>) -> Self`: Content in memory.
- `factory<F, Fut, S>(size: u64, open: F) -> Self where  F: Fn() -> Fut + Send + Sync + 'static, Fut: Future<Output = Result<S, NativeError>> + Send + 'static, S: Stream<Item = Result<Bytes, NativeError>> + Send + 'static,`: A function that opens the content from its start, each time it is called.
- `stream<S>(size: impl Into<Option<u64>>, stream: S) -> Self where  S: Stream<Item = Result<Bytes, NativeError>> + Send + 'static,`: A stream that can be read once. A size must be known: None fails with LENGTH_REQUIRED.

### struct `CacheStats`

What the cache holds and did.

- `entries: u64`: Objects and ranges in it.
- `bytes: u64`: Their bytes.
- `max_bytes: u64`: The bound.
- `hits: u64`: Reads that it answered.
- `misses: u64`: Reads that it could not answer.

### struct `CandidateReport`

Why a provider was or was not picked.

- `id: String`: Provider id.
- `eligible: bool`: Whether it could take the object.
- `reason: &'static str`: Reason from the contract, for example INSUFFICIENT_STORAGE.
- `available_bytes: Option<i64>`: Free bytes before this object, when a limit is known.

### struct `Client`

Stores, reads, signs and deletes objects by a stable key. Make one and share it: a clone is cheap and is the same client. Nothing runs in the background. Dropping a future stops the operation where it is; what it left is recorded and cleaned up by Client::run_maintenance.

- `open(config: Config) -> Result<Client>`: Opens the catalog and checks the configuration against it. No provider is contacted.
- `migrate(config: &Config, principal: Option<&str>) -> Result<()>`: Makes the missing tables. For Migrations::Manual, before the client opens. With an authorizer in the configuration, principal has to be somebody it allows.
- `for_principal(&self, principal: impl Into<String>, attributes: BTreeMap<String, String>) -> Client`: The same client, acting for someone. The authorizer sees both values.
- `put(&self, key: &str, body: impl Into<Body>, options: PutOptions) -> Result<Receipt>`: Stores an object. It becomes visible when it is complete and checked, never before.
- `get(&self, key: &str, options: GetOptions) -> Result<Object>`: Opens an object. The checks of length and SHA-256 come at the end of the stream.
- `head(&self, key: &str) -> Result<ObjectInfo>`: Facts from the catalog. No provider is asked.
- `verify(&self, key: &str) -> Result<ObjectInfo>`: Like Client::head, and asks the provider whether the copy is still there.
- `exists(&self, key: &str) -> Result<bool>`: Whether the key exists. An error stays an error.
- `presign_get(&self, key: &str, options: PresignGetOptions) -> Result<SignedDownload>`: Signs a URL that delivers the current generation without credentials.
- `presign_put(&self, key: &str, options: PresignPutOptions) -> Result<UploadTicket>`: Makes a ticket for an upload that goes straight to the provider. The key does not change before Client::complete_upload.
- `complete_upload(&self, upload_id: &str, caller_scope: Option<&str>) -> Result<Receipt>`: Checks a direct upload and publishes it. Repeating it returns the same receipt.
- `abort_upload(&self, upload_id: &str, caller_scope: Option<&str>) -> Result<()>`: Gives up a direct upload. Nothing can be published afterwards. Can be repeated.
- `transfer_status(&self, operation_id: &str) -> Result<TransferStatus>`: What became of an operation, by the id of a receipt, ticket or error.
- `delete(&self, key: &str, if_revision: Option<i64>) -> Result<DeleteReceipt>`: Deletes an object. The key is gone at once; the receipt says whether the bytes are. With if_revision another revision is a CONFLICT.
- `copy(&self, from: &str, to: &str, options: CopyOptions) -> Result<Receipt>`: Copies an object. The new one has a life of its own.
- `move_object(&self, from: &str, to: &str, options: CopyOptions) -> Result<MoveReceipt>`: Copies an object, then deletes the old key, but only if it is still what was copied.
- `move_prefix(&self, from: &str, to: &str, allow_transfer: bool) -> Result<JobInfo>`: Starts a job that moves every object below one prefix to another. Existing keys are not replaced. Follow it with Client::jobs.
- `list(&self, options: ListOptions) -> Result<ListPage>`: Lists live objects in the byte order of their keys.
- `locate(&self, key: &str) -> Result<Location>`: Where an object is, also when it was deleted.
- `usage(&self) -> Result<UsageReport>`: What is counted per billing group. Estimates: the invoice of the provider decides.
- `health(&self, probe: bool) -> Result<Vec<ProviderHealth>>`: What this process knows about its providers. With probe it asks each of them.
- `explain_write(&self, key: &str, options: ExplainOptions) -> Result<Decision>`: Where a write would go, and why. Nothing is reserved.
- `explain_read(&self, key: &str) -> Result<ReadDecision>`: Where a read would go, and why.
- `inspect(&self) -> Result<Inspection>`: Versions, features and the state of the connection pool.
- `run_maintenance(&self, options: MaintenanceOptions) -> Result<MaintenanceReport>`: Finishes or cleans up what crashed operations left, deletes bytes that nobody refers to and removes old rows. Nothing calls it for you.
- `cleanup(&self, options: MaintenanceOptions) -> Result<MaintenanceReport>`: Client::run_maintenance for pending deletions only.
- `jobs(&self) -> Jobs<'_>`: Long work: repairs, backfills and the like.
- `versions(&self) -> Versions<'_>`: Old versions of objects, retention and legal hold.
- `replicas(&self) -> Replicas<'_>`: Copies of objects at more than one provider.
- `scrub(&self) -> Scrub<'_>`: Checks of the stored bytes.
- `uploads(&self) -> Uploads<'_>`: Uploads in parts that can go on after a crash.
- `encryption(&self) -> Encryption<'_>`: Keys of encrypted objects.
- `cache_stats(&self) -> Option<CacheStats>`: What the cache holds. None without one.
- `clear_cache(&self)`: Empties the cache.
- `admin(&self) -> Admin<'_>`: Changes to a bucket.
- `audit(&self) -> Audit<'_>`: Who changed what.
- `metrics(&self) -> Metrics<'_>`: Counts and durations of requests in this process.
- `outbox(&self) -> Outbox<'_>`: Changes as events that are delivered at least once.
- `lifecycle(&self) -> Lifecycle<'_>`: Rules that delete objects and old versions.
- `drain(&self) -> Drain<'_>`: Leaving a provider.
- `imports(&self) -> Imports<'_>`: Objects that are in a bucket already.
- `portability(&self) -> Portability<'_>`: Objects out of this namespace, into it, and from another one.
- `backups(&self) -> Backups<'_>`: Backup and restore of the catalog.
- `relocation(&self) -> Relocation<'_>`: Moving the catalog to another database.
- `reload(&self, config: Config) -> Result<()>`: Switches to a new configuration at once, or keeps the old one and fails. Namespace, database and the place behind a provider id cannot change. Providers, policy, limits, retries and times are taken from config.
- `close(&self)`: Refuses new calls and closes the database pool, if the client opened it.

### struct `Config`

Configuration of a Client. The library reads no environment variables and no files of its own: the application maps its configuration once, with its own names.

- `new(namespace: impl Into<String>) -> Self`: A configuration for one namespace, for example the name of the application.
- `provider(self, provider: Provider) -> Self`: Adds a provider. The order matters: it is the default priority.
- `strategy(self, strategy: Strategy) -> Self`: How a provider is picked. Default: the first one that can take the object.
- `pool(self, pool: impl Into<String>) -> Self`: Name of the state that round-robin, weighted and adaptive share. Default default.
- `overwrite(self, overwrite: Overwrite) -> Self`: Where a new version of an existing object goes. Default: where it is.
- `copies(self, copies: usize, min_writes: usize) -> Self`: Copies of every object, on providers of different domains, and how many of them have to be written before an object becomes visible. With fewer than copies only if Config::allow_deferred is set.
- `allow_deferred(self, allow: bool) -> Self`: Lets a write succeed with fewer copies and make the others later.
- `rule(self, rule: Rule) -> Self`: Adds a placement rule.
- `quota_mode(self, mode: QuotaMode) -> Self`: Whether providers without a bytes limit can be used. Default: they can.
- `policy_revision(self, revision: impl Into<String>) -> Self`: Your own name for this policy, instead of a hash of it.
- `database(self, database: Database) -> Self`: Where the catalog is. Default: the SQLite file ./.bucketweave/routes.sqlite3.
- `migrations(self, migrations: Migrations) -> Self`: When the tables are made. Default: while the client opens.
- `retry(self, retry: Retry) -> Self`: Request budget.
- `timeouts(self, timeouts: Timeouts) -> Self`: Time limits.
- `ticket_ttl(self, ttl: Duration) -> Self`: Default validity of tickets and signed downloads. Default 300 s.
- `max_ttl(self, ttl: Duration) -> Self`: Longest validity of tickets and signed downloads. Default 7 days.
- `authorizer(self, authorizer: impl Authorizer + 'static) -> Self`: Decides who may do what. With one, every call needs Client::for_principal.
- `content_policy(self, policy: impl ContentPolicy + 'static) -> Self`: Looks at every object before it is published.
- `on_event(self, on_event: impl Fn(&Event) + Send + Sync + 'static) -> Self`: Hears of everything that happens. It runs inside the operation, so it must be quick; a panic is ignored.
- `log_keys(self, log_keys: bool) -> Self`: Puts logical keys into events. Default: only a hash.
- `clock(self, clock: impl Clock + 'static) -> Self`: Another clock, for tests.
- `random(self, random: impl Random + 'static) -> Self`: Other jitter for retry delays, for tests.
- `hedge_after(self, time: Duration) -> Self`: Asks a second copy when the first one has not answered after this time, and takes the answer that comes first. Both requests count. Default: never.
- `cache(self, max_bytes: u64, max_object_bytes: u64) -> Self`: Keeps content that was read in the memory of this client, up to max_bytes, and nothing larger than max_object_bytes at once. The catalog is still asked for every read.
- `transforms(self, transforms: Transforms) -> Self`: Encrypts every new object before it leaves the process. Objects from before stay readable.
- `feature(self, name: impl Into<String>) -> Self`: Turns an extension on when the client opens, instead of when it is first used: versions, replicas, parts or jobs. An extension is never turned off again. With Migrations::Manual this is how Client::migrate knows which tables to make.
- `adopt_policy(self, adopt: bool) -> Self`: Accepts limits that differ from the recorded ones of a billing group.
- `allow_ephemeral(self, allow: bool) -> Self`: Allows an SQLite database in memory. It is lost with the client, and with it the knowledge of where every object is.
- `backend<F>(self, driver: impl Into<String>, capabilities: impl IntoIterator<Item = (&'static str, bool)>, make: F) -> Self where  F: Fn(&Target) -> Result<Backend, NativeError> + Send + Sync + 'static,`: Registers a storage backend under a driver name, for Provider::driver. make is called when a provider with this driver is first used.
- `validate(&self) -> Result<()>`: Checks everything that can be checked without a database or a provider.
- `effective(&self) -> Result<Value>`: The configuration with every default and preset filled in, without secrets.
- `diff(&self, newer: &Config) -> Result<Vec<ConfigChange>>`: Paths that differ between the effective forms of two configurations, with the value before and after.

### struct `ConfigChange`

One difference between two configurations.

- `path: String`: For example providers[1].mode.
- `before: Option<Value>`: None when it was added.
- `after: Option<Value>`: None when it was removed.

### struct `CopyCheck`

Result of the check of one copy.

- `provider_id: String`: Provider that has it.
- `outcome: &'static str`: ok; quarantined or missing, and a repair is ordered; skipped without the key of an encrypted object; unreachable; unknown when copies differ and nobody knows which is right.
- `code: Option<&'static str>`: Why it is not ok.

### struct `CopyInfo`

One physical copy of an object.

- `provider_id: String`: Provider that has it.
- `state: String`: healthy, writing, missing or quarantined.
- `stored_size: i64`: Physical size.
- `etag: Option<String>`: ETag of the provider.
- `verified_at: Option<i64>`: When its bytes were last read and matched, ms since the epoch.
- `last_error: Option<String>`: Code of the last failed check.

### struct `CopyOptions`

Options of a copy or a move. What is not given comes from the source.

- `if_source_generation: Option<String>`: Fails with CONFLICT when the source has another generation.
- `content_type: Option<String>`: Another content type.
- `metadata: Option<BTreeMap<String, String>>`: Replaces the metadata.
- `tags: Option<BTreeMap<String, String>>`: Replaces the tags.
- `allow_transfer: bool`: Lets the bytes pass through this process where the provider cannot copy them itself: to another provider, and always for encrypted objects.
- `if_absent: bool`: Fails with CONFLICT when the new key exists.
- `if_revision: Option<i64>`: Fails with CONFLICT when the new key has another revision.
- `idempotency_token: Option<String>`: The same token and request give the same receipt, also when the source is gone.
- `providers: Option<Vec<String>>`: Only these providers.
- `labels: BTreeMap<String, String>`: Only providers with these labels.

### struct `Costs`

Prices in nano-USD, for the cost and free-first strategies.

- `storage_gb_month: Option<u64>`: One GB (10^9 bytes) for one month.
- `per_put: Option<u64>`: One upload request.
- `per_copy: Option<u64>`: One copy request.
- `per_head: Option<u64>`: One head request.
- `egress_gb: Option<u64>`: One GB read. Not part of a write estimate.
- `horizon_months: Option<u32>`: How long an object is expected to stay. Default 1.

### struct `Credentials`

Access key of a provider. Debug never shows it.

- `new(access_key: impl Into<String>, secret_key: impl Into<String>) -> Self`: A permanent key.
- `session_token(self, token: impl Into<String>) -> Self`: Token of a temporary key.
- `expires_at_ms(self, at: i64) -> Self`: End of a temporary key, in ms since the epoch. Signed URLs do not outlive it.
- `access_key(&self) -> &str`: The access key id.
- `secret_key(&self) -> &str`: The secret key.

### struct `Decision`

A placement decision, explained.

- `operation: &'static str`: put, direct, multipart or copy.
- `policy: &'static str`: Name of the strategy.
- `policy_revision: String`: Revision of the policy.
- `scope: &'static str`: new-object or existing-object.
- `required_copies: usize`: Copies the policy asks for.
- `selected: Vec<String>`: Selected providers, best first.
- `deferred: Option<usize>`: Copies left for later.
- `candidates: Vec<CandidateReport>`: Every provider, in base order.
- `reservation_created: bool`: Whether capacity was reserved.

### struct `DeleteReceipt`

Result of a delete.

- `key: String`: Logical key.
- `deleted: bool`: Whether an object was there.
- `revision: i64`: Route revision after the delete, 0 for an unknown key.
- `physical: &'static str`: deleted, pending, retained or none: what happened to the bytes.
- `operation_id: Option<String>`: Id of the deletion of the bytes, when they are deleted.

### struct `Download`

The content of an object, as a stream of chunks or an AsyncRead. Length and SHA-256 are checked at the end of a full read: use the content only when the stream ended without an error.

- `size(&self) -> u64`: Bytes that will be delivered.
- `bytes(self) -> Result<Bytes>`: Collects the content in memory.

### struct `Drain`

Leaving a provider: set its mode to cordoned, move everything away, then detach it. Objects can be read, and signed links go on working, while they are moved.

- `plan(&self, provider: &str, destinations: Option<&[String]>) -> Result<DrainPlan>`: What has to be moved, and what that costs by the configured prices. Changes nothing.
- `step(&self, provider: &str, options: DrainOptions) -> Result<JobInfo>`: Moves the next copies. Call it until the state is done, or leave it to Client::run_maintenance.
- `pause(&self, provider: &str) -> Result<JobInfo>`: Stops the drain until Drain::resume.
- `resume(&self, provider: &str) -> Result<JobInfo>`: Lets it go on.
- `verify(&self, provider: &str) -> Result<DrainState>`: What still refers to the provider, in all namespaces of the database.
- `detach(&self, provider: &str) -> Result<()>`: Forgets the provider, so that its id can be used for another target. CONFLICT while anything refers to it. Take it out of the configuration afterwards, or the next client records it again.

### struct `DrainOptions`

Options of Drain::step.

- `destinations: Option<Vec<String>>`: Only to these providers. Default: wherever the placement policy puts them.
- `max_items: u32`: Copies per call. Default 100.
- `max_bytes: Option<u64>`: Begins no new copy after this many bytes.
- `link_grace: Duration`: How long the old bytes stay, because signed links may still lead to them. Default 7 days; 0 when you gave none out.

### struct `DrainPlan`

What leaving a provider means.

- `state: DrainState`: What has to be moved, in the namespace of the client.
- `estimated_cost: Option<i64>`: Nano-USD by the configured prices, for reading everything and writing it to the cheapest destination. None when a price is missing.

### struct `DrainState`

What refers to a provider.

- `provider_id: String`: Provider id.
- `routes: i64`: Current objects whose first copy is there.
- `versions: i64`: Old versions whose first copy is there.
- `replicas: i64`: Further copies.
- `transfers: i64`: Open uploads and copies.
- `cleanups: i64`: Deletions that are not confirmed.
- `bytes: i64`: Bytes to move.
- `cleanup_bytes: i64`: Bytes that wait for their deletion.
- `blocked: i64`: Versions that the provider itself holds back, so that they cannot be moved.
- `objects(&self) -> i64`: Copies to move.
- `is_empty(&self) -> bool`: Whether nothing refers to the provider.

### struct `Encryption`

The keys of encrypted objects. Encryption itself is turned on with Config::transforms.

- `rewrap(&self, options: RewrapOptions) -> Result<RewrapReport>`: Protects objects of old keys with the current one, old versions too. No content is read or written. The old key can go when a run from the beginning ends without a cursor and with nothing rewrapped or failed.

### struct `Error`

What went wrong, with a stable Code. Display, Debug and Serialize show only the code, a fixed message and safe context. The error of the SDK or driver can hold signed URLs and headers, so it is reachable only through Error::native.

- `code(&self) -> Code`: The stable code.
- `retryable(&self) -> bool`: Whether the same call may succeed later.
- `uncertain(&self) -> bool`: Whether the outcome is unknown. Look it up with the operation id.
- `context(&self) -> Option<&str>`: Field path, argument name, capability or hint. Never a value.
- `retry_after_ms(&self) -> Option<u64>`: How long the provider asked to wait.
- `operation_id(&self) -> Option<&str>`: Id to use with transfer_status.
- `provider_id(&self) -> Option<&str>`: The provider that failed.
- `reasons(&self) -> &BTreeMap<String, String>`: Provider id to exclusion reason, with NO_ELIGIBLE_PROVIDER.
- `bytes_delivered(&self) -> Option<u64>`: Bytes handed out before a PARTIAL_READ.
- `cause(&self) -> Option<Class>`: Failure class of the provider, for example transient.
- `native(&self) -> Option<&(dyn Error + Send + Sync + 'static)>`: The error of the SDK or driver. It can hold signed URLs and headers: do not log it.

### struct `Event`

Something that happened. Never holds credentials, URLs or, unless log_keys is on, the logical key.

- `v: u8`: Version of this structure.
- `id: String`: Unique id.
- `kind: &'static str`: For example object.created.
- `at: i64`: Time in ms since the epoch.
- `namespace: String`: Namespace of the client.
- `operation_id: Option<String>`: Transfer the event belongs to.
- `key_hash: Option<String>`: Short hash of the logical key.
- `key: Option<String>`: The logical key, only with log_keys.
- `generation: Option<String>`: Generation concerned.
- `revision: Option<i64>`: Route revision after the change.
- `provider_id: Option<String>`: Provider concerned.
- `duration_ms: Option<u64>`: How long it took.
- `bytes: Option<u64>`: Bytes concerned.
- `outcome: &'static str`: ok, failed or denied. For quota.* the metric, for provider.opened and provider.closed the kind of request: read, write or delete.
- `code: Option<&'static str>`: Error code or failure class.

### struct `ExplainOptions`

What a write would be, for explain_write.

- `size: u64`: Size.
- `direct: bool`: Whether it is a direct upload.
- `content_type: Option<String>`: Content type.
- `tags: BTreeMap<String, String>`: Tags.
- `providers: Option<Vec<String>>`: Only these providers.
- `labels: BTreeMap<String, String>`: Only providers with these labels.

### struct `ExportFolder`

A directory as the sink of an export and the source of an import: manifest.ndjson and one file per object.

- `new(path: impl Into<PathBuf>) -> Self`: The directory is made when the first object comes.
- `items(&self) -> Result<Vec<(ExportedObject, Body)>>`: What was exported, for Portability::import_objects.

### struct `ExportOptions`

Which objects to export.

- `prefix: String`: Beginning of the keys.
- `after: Option<String>`: next of the report before.
- `max_objects: Option<u64>`: Stops after this many objects.

### struct `ExportReport`

Result of an export.

- `objects: u64`: Objects that went to the sink.
- `bytes: u64`: Their bytes.
- `next: Option<String>`: Where to go on. None when nothing is left.

### struct `ExportedObject`

One line of the manifest of an export.

- `key: String`: Logical key.
- `generation: String`: Generation.
- `revision: i64`: Route revision.
- `size: u64`: Length in bytes.
- `sha256: Option<String>`: SHA-256 of the content, when known.
- `content_type: String`: Content type.
- `metadata: BTreeMap<String, String>`: User metadata.
- `tags: BTreeMap<String, String>`: Tags.
- `created_at: i64`: First publication, ms since the epoch.

### struct `GetOptions`

Conditions of a read.

- `range: Option<ByteRange>`: Only these bytes.
- `if_generation: Option<String>`: Fails with CONFLICT for another generation.
- `if_revision: Option<i64>`: Fails with CONFLICT for another revision.
- `if_none_match_generation: Option<String>`: Fails with NOT_MODIFIED for this generation.

### struct `GroupUsage`

Use of one allowance of a billing group.

- `billing_group: String`: Billing group.
- `metric: &'static str`: Metric.
- `window: String`: Window, for example month.
- `committed: i64`: Settled.
- `reserved: i64`: Held for open operations.
- `external: i64`: Declared in the configuration.
- `max: Option<i64>`: The limit.
- `available: Option<i64>`: What is left of it.

### struct `ImportReport`

Result of an import.

- `imported: u64`: Objects written.
- `unchanged: u64`: Objects that were there already, with the same content and metadata.
- `failed: Vec<KeyResult>`: Objects that could not be written.

### struct `Imports`

Objects that are in a bucket already.

- `scan(&self, provider: &str, options: ScanOptions) -> Result<UpstreamPage>`: What is in the bucket, and which of it the catalog knows. Changes nothing.
- `adopt<K: AsRef<str>, L: AsRef<str>>(&self, provider: &str, keys: impl IntoIterator<Item = (K, L)>, ownership: Ownership) -> Result<Vec<KeyResult>>`: Records upstream objects where they are, without copying: pairs of the upstream key and the key it gets here. A key that exists is not replaced: its result has the code CONFLICT.
- `import_copy<K: AsRef<str>, L: AsRef<str>>(&self, provider: &str, keys: impl IntoIterator<Item = (K, L)>) -> Result<Vec<KeyResult>>`: Copies upstream objects into new ones: pairs of the upstream key and the key it gets here. The originals stay as they are.
- `start(&self, provider: &str, prefix: &str, mode: ImportMode) -> Result<JobInfo>`: Brings in everything below a prefix, under the same keys, as a job for Client::run_maintenance or Jobs::run. The authorizer is asked with the prefix and without a key: an allowance covers everything below it.

### struct `Inspection`

Versions and state of a client.

- `engine_version: &'static str`: Version of this library.
- `contract_version: u32`: Version of the behavior contract.
- `schema_version: i64`: Version of the SQL schema.
- `catalog_version: &'static str`: Version of the provider catalog.
- `database: &'static str`: sqlite, postgres or mysql.
- `migrations: Vec<String>`: Migrations in the database.
- `features: Vec<String>`: Features that are on in this namespace.
- `pool_size: u32`: Open connections.
- `pool_idle: u32`: Open connections that nobody uses.
- `policy_revision: String`: Revision of the placement policy.
- `warnings: Vec<&'static str>`: EPHEMERAL_STORAGE when the SQLite file is on a file system that does not outlive the machine or the container.

### struct `JobFilter`

Options of Jobs::list.

- `kind: Option<String>`: Only this kind.
- `state: Option<String>`: Only this stored state.
- `limit: Option<u32>`: 1 to 1000. Default 100.

### struct `JobInfo`

A job as it is now.

- `id: String`: Job id.
- `kind: String`: repair, backfill, drain, move-prefix, sync, lifecycle, scrub or import.
- `state: String`: pending, running, paused, done, failed or cancelled.
- `params: Value`: What it was started with.
- `position: Option<String>`: Where it goes on, for people who look at it.
- `done: i64`: Objects that are done.
- `failed: i64`: Objects that failed.
- `skipped: i64`: Objects that needed nothing.
- `bytes: i64`: Bytes that were moved or read.
- `attempt: i64`: Failures since the last progress.
- `last_error: Option<String>`: Code of the last failure.
- `key: Option<String>`: Object it is about.
- `generation: Option<String>`: Generation it is about.
- `provider_id: Option<String>`: Provider it works on.
- `next_at: i64`: Earliest time of the next step, ms since the epoch.
- `created_at: i64`: Start, ms since the epoch.
- `updated_at: i64`: Last change, ms since the epoch.

### struct `Jobs`

Looks at long work and steers it. Client::run_maintenance runs what is due.

- `list(&self, filter: JobFilter) -> Result<Vec<JobInfo>>`: Newest first.
- `get(&self, id: &str) -> Result<JobInfo>`: One job.
- `run(&self, id: &str, max_items: u32) -> Result<JobInfo>`: Does the next steps now, at most for this many items. What failed is in the job.
- `pause(&self, id: &str) -> Result<JobInfo>`: Stops a job until Jobs::resume. A step that runs elsewhere ends within seconds.
- `resume(&self, id: &str) -> Result<JobInfo>`: Lets a paused job go on.
- `retry(&self, id: &str) -> Result<JobInfo>`: Lets a failed job go on where it stopped, and one that waits after a failure at once.
- `cancel(&self, id: &str) -> Result<JobInfo>`: Ends a job. What was done stays done. A repair cannot be cancelled.

### struct `KeyResult`

What became of one object of a job.

- `key: String`: Logical key.
- `target: Option<String>`: The key it got, when that is another one.
- `outcome: &'static str`: For example moved or failed.
- `code: Option<&'static str>`: Why it failed.

### struct `Lifecycle`

Deletes by age, size, tags and number of versions. It runs when you call it. The authorizer is asked with the prefix that all rules share and without a key: an allowance covers everything below it, and no single object is asked for later.

- `plan(&self, rules: &[LifecycleRule], options: LifecyclePlanOptions) -> Result<LifecyclePlan>`: What the rules would delete now. Changes nothing.
- `apply(&self, plan: &LifecyclePlan, bounds: LifecycleBounds) -> Result<Vec<LifecycleResult>>`: Does what was planned, as far as the rules still say so. Retention and legal hold always win.
- `start(&self, name: &str, rules: &[LifecycleRule]) -> Result<JobInfo>`: Goes once through the whole namespace as a job, with Client::run_maintenance or Jobs::run. CONFLICT while a run of this name with other rules is not finished.

### struct `LifecycleAction`

One deletion that a rule asks for.

- `rule: String`: Id of the rule.
- `kind: &'static str`: delete for an object, delete-version for an old version.
- `key: String`: Logical key.
- `generation: String`: Generation.
- `revision: i64`: Revision of the route, or of the version.
- `size: i64`: Logical size.
- `protected: bool`: Under retention or legal hold: applying will not delete it.

### struct `LifecycleBounds`

Bounds of Lifecycle::apply.

- `max_items: Option<usize>`: Only the first actions of the plan.
- `max_bytes: Option<u64>`: Begins no deletion that would go over this many bytes.

### struct `LifecyclePlan`

What the rules would delete now.

- `rules: Vec<LifecycleRule>`: The rules it was made from.
- `actions: Vec<LifecycleAction>`: In the order of the keys.
- `examined: u64`: Keys looked at.
- `cursor: Option<String>`: Present when something follows, for the next plan.

### struct `LifecyclePlanOptions`

Bounds of Lifecycle::plan.

- `cursor: Option<String>`: Cursor of the plan before.
- `max_actions: u32`: 1 to 100000. Default 1000. The last key can bring some more.

### struct `LifecycleResult`

What became of an action.

- `action: LifecycleAction`: The action.
- `outcome: &'static str`: deleted, retained, changed when the rules do not say so any more, or failed.
- `code: Option<&'static str>`: Why it was not deleted.

### struct `LifecycleRule`

Deletes the objects for which every given condition holds; with noncurrent, old versions instead.

- `id: String`: Name of the rule: lower case letters, digits, _ and -.
- `prefix: Option<String>`: Beginning of the key. Some("") is every key.
- `tags: BTreeMap<String, String>`: Tags the object has.
- `older_than: Option<Duration>`: Since the last write or move of the object.
- `min_size: Option<u64>`: Inclusive.
- `max_size: Option<u64>`: Inclusive.
- `noncurrent: Option<Noncurrent>`: Old versions instead of objects.

### struct `Limit`

The most a billing group may use of a metric in a window.

- `new(metric: Metric, window: Window, max: u64) -> Self`: At most max of metric in each window.
- `warn_percent(self, percent: u8) -> Self`: Emit quota.warning when this share of the limit is used.

### struct `ListOptions`

Options of a listing.

- `prefix: String`: Only keys that begin with this.
- `delimiter: String`: Folds keys that share a part up to this text.
- `limit: Option<u32>`: Keys and prefixes per page, 1 to 1000. Default 100.
- `cursor: Option<String>`: Cursor of the page before.

### struct `ListPage`

One page of a listing.

- `objects: Vec<ObjectInfo>`: Objects in the byte order of their keys.
- `prefixes: Vec<String>`: Common prefixes.
- `cursor: Option<String>`: Present when something follows.

### struct `Location`

Where an object is.

- `provider_id: String`: Provider id.
- `generation: String`: Generation.
- `revision: i64`: Route revision.
- `state: &'static str`: live or deleted.

### struct `MaintenanceOptions`

Bounds of one run.

- `max_time: Duration`: Starts no new item after this time. Default 10 s.
- `max_items: u32`: Items per run. Default 100.
- `max_bytes: Option<u64>`: Starts nothing new after this many bytes were freed, moved or read.
- `concurrency: usize`: Items at the same time. Default 4.
- `dry_run: bool`: Only counts what is due.

### struct `MaintenanceReport`

Result of one run.

- `examined: u64`: Items looked at.
- `completed: u64`: Items that are finished or moved on.
- `failed: u64`: Items that will be tried again later.
- `remaining: u64`: Items that are still due.
- `bytes_freed: u64`: Bytes whose deletion is confirmed.
- `due_later: u64`: Items that are not due yet.
- `next_due_at: Option<i64>`: When the next of them is due, ms since the epoch.
- `truncated: bool`: Whether a bound ended the run.

### struct `Metrics`

Nothing is recorded before Metrics::start. Memory stays the same however many requests there are.

- `start(&self)`: Begins to count. Does nothing when it has begun.
- `stop(&self)`: Stops, and forgets what was counted.
- `snapshot(&self, window: Duration) -> Result<Vec<RequestMetrics>>`: The requests of the last window, up to an hour, per provider and operation, in whole minutes.

### struct `MoveReceipt`

Result of a move.

- `receipt: Receipt`: The new object.
- `source: DeleteReceipt`: What became of the old one. deleted is false when it changed since it was copied, or when that cannot be ruled out, so it is still there; or it was gone already.

### struct `MultipartOptions`

Options of Uploads::begin.

- `size: u64`: Exact size of the whole object, at least 1.
- `part_size: Option<u64>`: Size of every part but the last, 5 MiB to 5 GiB. Default 8 MiB, or more for very large objects.
- `content_type: Option<String>`: Default application/octet-stream.
- `sha256: Option<String>`: SHA-256 the content must have, as hex. It is read back when it is complete.
- `expires_in: Option<Duration>`: How long the session is open. Default 24 hours, at most 7 days.
- `caller_scope: Option<String>`: Who the session is for. Every later call needs the same value.
- `metadata: BTreeMap<String, String>`: Kept in the catalog.
- `tags: BTreeMap<String, String>`: Kept in the catalog, and used by placement rules.
- `if_absent: bool`: Fails with CONFLICT when the key exists.
- `if_revision: Option<i64>`: Fails with CONFLICT when the route has another revision.
- `idempotency_token: Option<String>`: The same token and request give the same session.
- `providers: Option<Vec<String>>`: Only these providers.
- `labels: BTreeMap<String, String>`: Only providers with these labels.

### struct `MultipartSession`

An open upload in parts.

- `upload_id: String`: Id for every later call.
- `key: String`: Logical key.
- `size: u64`: Size of the whole object.
- `part_size: u64`: Size of every part but the last.
- `part_count: u64`: How many parts that makes.
- `expires_at: i64`: End of the session, ms since the epoch.

### struct `Noncurrent`

Old versions: those that are not the object any more. Every given condition has to hold.

- `keep_last: Option<u32>`: This many of the newest stay.
- `older_than: Option<Duration>`: Since they were replaced or deleted.

### struct `Object`

An opened object.

- `info: ObjectInfo`: Facts from the catalog.
- `range: Option<(u64, u64)>`: First and last byte that will be delivered. None for the whole object.
- `body: Download`: The content.

### struct `ObjectInfo`

What the catalog knows about a live object.

- `key: String`: Logical key.
- `generation: String`: Id of this content version.
- `revision: i64`: Route revision.
- `provider_id: String`: Provider that has it.
- `size: u64`: Logical size.
- `sha256: Option<String>`: SHA-256 of the content, when known.
- `etag: Option<String>`: ETag of the provider.
- `content_type: String`: Content type.
- `metadata: BTreeMap<String, String>`: User metadata.
- `tags: BTreeMap<String, String>`: Tags.
- `created_at: i64`: First publication, ms since the epoch.
- `updated_at: i64`: Last change, ms since the epoch.

### struct `OrderRequest`

What a custom strategy may look at.

- `namespace: &'a str`: Namespace of the client.
- `key: &'a str`: Logical key.
- `size: u64`: Physical size.
- `eligible: &'a [&'a str]`: The providers that can take the object, in base order.

### struct `Outbox`

Every change to an object as an event that is delivered at least once. The event is stored in the transaction of the change, so there is none without the other. Deliver with Outbox::claim, then Outbox::ack; an event that is not acked comes back with the same id. Of one key the next event is only given out when the one before it is acked.

- `enable(&self) -> Result<()>`: Records events from now on, in every process and engine that uses the namespace. It cannot be undone.
- `claim(&self, limit: u32, lease: Duration) -> Result<Vec<OutboxEvent>>`: Takes up to limit events (1 to 1000) for the time of lease, at most an hour.
- `ack(&self, id: &str, fence: i64) -> Result<()>`: The event is delivered. CONFLICT when the lease ended and somebody else has it.
- `reschedule(&self, id: &str, fence: i64, delay: Duration, code: &str) -> Result<()>`: Gives an event back after a failure, for another try after delay. code is kept with it: a short name, no message.
- `dead_letters(&self, limit: u32) -> Result<Vec<OutboxEvent>>`: Events that were claimed 20 times. They are still delivered, and hold back the later ones of their key.
- `replay(&self, since_ms: i64, types: &[&str]) -> Result<u64>`: Delivers acked events again that are not older than since_ms, only these types unless the list is empty. They are kept for 7 days. Returns how many.

### struct `OutboxEvent`

An event to deliver.

- `id: String`: The same for every delivery.
- `kind: String`: For example object.created.
- `key: String`: Logical key.
- `sequence: i64`: Route revision after the change.
- `payload: Value`: The event.
- `body: String`: The event as the text to send. A signature is made over exactly this.
- `attempt: i64`: Number of this delivery.
- `fence: i64`: To be given back with Outbox::ack or Outbox::reschedule.
- `lease_until: i64`: End of the lease, ms since the epoch.
- `created_at: i64`: Time of the change, ms since the epoch.
- `last_error: Option<String>`: Code of the last Outbox::reschedule.

### struct `PartInfo`

One part.

- `part_number: u32`: 1 to 10000.
- `size: u64`: Size.
- `uploaded: bool`: Whether the provider has it. Else it was only signed.
- `etag: Option<String>`: ETag of the provider.
- `sha256: Option<String>`: SHA-256, when known.

### struct `PartTicket`

Permission to upload one part, for a browser. Debug does not show the URL.

- `number: u32`: Number of the part, 1 to 10000.
- `method: &'static str`: Always PUT.
- `url: String`: Where to send the bytes.
- `headers: BTreeMap<String, String>`: Headers the client must send exactly like this.
- `signed_constraints: SignedConstraints`: What the signature enforces besides the headers.
- `expires_at: i64`: End of the ticket, ms since the epoch.

### struct `Portability`

Objects out of a namespace and into it.

- `export_objects(&self, sink: &mut dyn ExportSink, options: ExportOptions) -> Result<ExportReport>`: Gives the current objects to the sink, in the order of their keys. The authorizer is asked for export with the prefix and without a key: an allowance covers everything below it. Each object is as it was at some moment of the export.
- `import_objects(&self, items: impl IntoIterator<Item = (ExportedObject, Body)>) -> Result<ImportReport>`: Writes exported objects into this namespace: each manifest line with its content. A key that exists is not replaced.
- `sync_one_way(&self, source: &Client, options: SyncOptions) -> Result<SyncReport>`: Copies what is new in another namespace into this one. Nothing is ever deleted here. Both clients ask their own authorizer, this one for maintain and write and the source for export, with the empty prefix: an allowance covers every object.

### struct `PresignGetOptions`

Options of a signed download.

- `expires_in: Option<Duration>`: Validity. Default: the ticket time of the client, 300 s.
- `response_content_disposition: Option<String>`: Content-Disposition of the answer.
- `response_content_type: Option<String>`: Content-Type of the answer.

### struct `PresignPutOptions`

Options of Client::presign_put.

- `size: u64`: Exact size of the upload.
- `content_type: Option<String>`: Default application/octet-stream. The client has to send the same.
- `sha256: Option<String>`: SHA-256 the content must have, as hex.
- `expires_in: Option<Duration>`: Validity. Default: the ticket time of the client, 300 s.
- `caller_scope: Option<String>`: Who the ticket is for, for example a user id. Completing needs the same value.
- `metadata: BTreeMap<String, String>`: Kept in the catalog.
- `tags: BTreeMap<String, String>`: Kept in the catalog, and used by placement rules.
- `if_absent: bool`: Fails with CONFLICT when the key exists.
- `if_revision: Option<i64>`: Fails with CONFLICT when the route has another revision.
- `idempotency_token: Option<String>`: The same token and request give the same upload.
- `providers: Option<Vec<String>>`: Only these providers.
- `labels: BTreeMap<String, String>`: Only providers with these labels.

### struct `Provider`

One bucket at one provider.

- `preset(id: impl Into<String>, preset: impl Into<String>) -> Self`: A provider from the catalog, for example r2-standard or s3-compatible.
- `driver(id: impl Into<String>, driver: impl Into<String>) -> Self`: A provider that uses a backend registered with Config::backend.
- `disabled(id: impl Into<String>) -> Self`: An entry that is kept in the configuration but never used.
- `endpoint(self, value: impl Into<String>) -> Self`: Base URL of the service. Needed when the preset has none.
- `region(self, value: impl Into<String>) -> Self`: Region of the bucket.
- `account_id(self, value: impl Into<String>) -> Self`: Account id in the endpoint of the preset.
- `bucket(self, value: impl Into<String>) -> Self`: Name of the bucket.
- `credentials(self, value: impl Into<CredentialsSource>) -> Self`: Access key, or a function that returns it.
- `managed_prefix(self, value: impl Into<String>) -> Self`: Prefix that belongs to this library alone. Default bw1.
- `path_style(self, value: impl Into<bool>) -> Self`: Bucket in the path (true) or in the host name.
- `priority(self, value: impl Into<i64>) -> Self`: Lower goes first. Default: the position in the configuration.
- `weight(self, value: impl Into<u32>) -> Self`: Share for weighted and rendezvous, 1 to 100.
- `billing_group(self, value: impl Into<String>) -> Self`: Providers that share one allowance have the same group. Default: the id.
- `domain(self, value: impl Into<String>) -> Self`: Providers that fail together have the same domain. Default: the id.
- `limits(self, value: impl Into<Vec<Limit>>) -> Self`: Replaces the limits of the preset.
- `max_object_bytes(self, value: impl Into<u64>) -> Self`: Largest object.
- `max_put_bytes(self, value: impl Into<u64>) -> Self`: Largest object in one request.
- `ca_certificate_pem(self, value: impl Into<Vec<u8>>) -> Self`: Certificate authority to trust besides the public ones, as PEM.
- `mode(self, mode: ProviderMode) -> Self`: Whether it takes new objects.
- `external_usage(self, metric: Metric, amount: u64) -> Self`: Use of the allowance outside this library, added to what is counted.
- `capability(self, name: impl Into<String>, value: bool) -> Self`: Overrides what the catalog says, after you tested it.
- `label(self, name: impl Into<String>, value: impl Into<String>) -> Self`: A label for placement rules.
- `costs(self, costs: Costs) -> Self`: Prices for the cost strategy.
- `allow_insecure(self, allow: bool) -> Self`: Allows an http: endpoint.

### struct `ProviderHealth`

State of one provider as this process sees it.

- `id: String`: Provider id.
- `mode: &'static str`: Mode in the configuration.
- `breakers: BTreeMap<&'static str, &'static str>`: read, write and delete to closed, open or half-open.
- `throttled_until: Option<i64>`: The provider asked to wait until then, ms since the epoch.
- `suspended_until: Option<i64>`: Writes are suspended until then because the allowance is used up.
- `p50_ms: Option<i64>`: Median duration of recent requests in ms.
- `fail_ppm: Option<i64>`: Failures per million recent requests.
- `probe: Option<&'static str>`: Result of a probe: ok or a failure class. Only when a probe was asked for.

### struct `PurgeOptions`

Bounds of Versions::purge.

- `older_than: Duration`: Only versions that stopped being current at least this long ago.
- `keep_last: u32`: The newest old versions of a key that stay.
- `prefix: String`: Only keys that begin with this.
- `max_items: u32`: Versions to remove at most. Default 100.
- `cursor: Option<String>`: Cursor of the call before.

### struct `PurgeReport`

Result of Versions::purge.

- `examined: u64`: Keys looked at.
- `removed: u64`: Versions removed, markers included.
- `protected: u64`: Versions that retention or a legal hold keeps.
- `bytes_released: u64`: Bytes of the removed versions.
- `cursor: Option<String>`: Where to go on. Absent when every key was looked at.

### struct `PutOptions`

Options of Client::put.

- `content_type: Option<String>`: Default application/octet-stream.
- `metadata: BTreeMap<String, String>`: Kept in the catalog, not sent to the provider.
- `tags: BTreeMap<String, String>`: Kept in the catalog, and used by placement rules.
- `sha256: Option<String>`: SHA-256 the content must have, as hex.
- `if_absent: bool`: Fails with CONFLICT when the key exists.
- `if_revision: Option<i64>`: Fails with CONFLICT when the route has another revision. 0 means that it does not exist.
- `idempotency_token: Option<String>`: The same token and request give the same receipt, for at least 24 hours.
- `providers: Option<Vec<String>>`: Only these providers.
- `labels: BTreeMap<String, String>`: Only providers with these labels.

### struct `ReadCandidate`

Whether a recorded copy can be read.

- `id: String`: Provider id.
- `eligible: bool`: Whether a read would use it.
- `reason: &'static str`: SELECTED, RANKED_LOWER, NOT_CONFIGURED, DISABLED, UNHEALTHY, MISSING, QUARANTINED or WRITING.

### struct `ReadDecision`

Where a read would go.

- `generation: String`: Generation.
- `revision: i64`: Route revision.
- `selected: Option<String>`: Provider that would be asked.
- `candidates: Vec<ReadCandidate>`: Every copy.

### struct `Receipt`

What a finished write returns. Any engine can return it again.

- `key: String`: Logical key.
- `generation: String`: Id of this content version.
- `revision: i64`: Route revision.
- `provider_id: String`: Provider that has the primary copy.
- `operation_id: String`: Id of the transfer.
- `size: u64`: Logical size.
- `stored_size: u64`: Physical size.
- `content_type: String`: Content type.
- `etag: Option<String>`: ETag of the provider.
- `sha256: Option<String>`: SHA-256 of the content, when known.
- `copies: u32`: Copies written now.
- `deferred: u32`: Copies left for later.
- `replayed: bool`: Set when an earlier receipt is returned again.

### struct `Recovery`

What a client over a backup can do: read. The backup is in a private SQLite file that is deleted with it. Objects that were deleted or replaced for good after the backup are not found.

- `open(config: Config, source: impl AsyncRead + Unpin, max_age: Option<Duration>, options: RestoreOptions) -> Result<Recovery>`: Opens a backup while the database is away. config is that of the client; its database is not used. CONFLICT when the backup is older than max_age. The authorizer is not asked here: whoever has the backup can read it anyway.
- `for_principal(&self, principal: impl Into<String>, attributes: BTreeMap<String, String>) -> Recovery`: The same backup for one caller, like Client::for_principal.
- `created_at(&self) -> i64`: The moment the backup shows, ms since the epoch.
- `get(&self, key: &str, options: GetOptions) -> Result<Object>`: Like Client::get.
- `head(&self, key: &str) -> Result<ObjectInfo>`: Like Client::head.
- `list(&self, options: ListOptions) -> Result<ListPage>`: Like Client::list.
- `close(self)`: Closes it, also for the callers of Recovery::for_principal, and deletes the private file with the last of them.

### struct `Relocated`

Result of a move.

- `tables: BTreeMap<String, u64>`: Rows copied by this call, by table.
- `resumed: bool`: Whether an earlier call had begun it.

### struct `Relocation`

Moving the catalog to another database, for example from SQLite to Postgres. The objects stay where they are.

- `transfer(&self, to: &Database, wait: Duration) -> Result<Relocated>`: Copies everything to an empty database and closes this one for writes, for good. Then open your clients on the new one. Writes to this database, of all its clients, fail with CATALOG_UNAVAILABLE from the beginning; reads go on.
- `rollback(&self, from: &Database, wait: Duration) -> Result<Option<Relocated>>`: Goes back to this database after Relocation::transfer, with what was written to the other one since. The other one is closed for writes. None when nothing was written there.

### struct `Replicas`

Several copies of an object on providers of different domains. New objects get as many as Config::copies says; this is for objects that have fewer or too many.

- `list(&self, key: &str) -> Result<Vec<CopyInfo>>`: The copies of the current object, in the order in which they are read.
- `replicate(&self, key: &str, copies: Option<usize>) -> Result<Vec<CopyInfo>>`: Makes the missing copies of an object now. Without copies as many as configured.
- `repair(&self, max_items: u32) -> Result<Vec<JobInfo>>`: Works on the stored repairs now, whether they are due or not. Maintenance does the same when they are due.
- `backfill(&self, prefix: &str, copies: Option<usize>) -> Result<JobInfo>`: Starts a job that gives every object with the prefix its copies.
- `trim(&self, key: &str, copies: Option<usize>, include_bad: bool) -> Result<Vec<CopyInfo>>`: Deletes the copies beyond copies, those that are read last first. The last healthy one always stays. include_bad also removes the missing and quarantined ones, if enough healthy ones are left.

### struct `RequestMetrics`

Counts and durations of one kind of request to one provider.

- `provider_id: String`: Provider id.
- `operation: &'static str`: For example put.
- `count: u64`: Requests.
- `failed: u64`: Those without a good answer.
- `outcomes: BTreeMap<&'static str, u64>`: ok or a failure class to their number.
- `p50_ms: Option<i64>`: Half of the requests took at most this long. None: longer than the last bound.
- `p95_ms: Option<i64>`: The same for 95 percent.
- `p99_ms: Option<i64>`: The same for 99 percent.
- `bounds_ms: &'static [i64]`: Upper ends of the buckets, inclusive.
- `buckets: Vec<u64>`: Requests per bucket; the last one is for what took longer than every bound.

### struct `RestoreOptions`

How a backup is restored.

- `accept_loss: bool`: Deletions begin at once, also of objects that were written after the backup and that this catalog knows nothing about. Without it they wait for Backups::verify.
- `keys: Option<Arc<dyn KeyProvider>>`: For an encrypted file.

### struct `RestoreProblem`

A recorded copy that is not as recorded.

- `namespace: String`: Namespace.
- `key: String`: Logical key.
- `generation: String`: Generation.
- `provider_id: String`: Provider that should have it.
- `outcome: &'static str`: missing, mismatched or unreachable.

### struct `RestoreReport`

Result of a restore.

- `namespace: Option<String>`: None for a whole database.
- `created_at: i64`: The moment the backup shows, ms since the epoch.
- `tables: BTreeMap<String, u64>`: Rows by table.
- `deletions_paused: bool`: Whether deletions wait for Backups::verify.

### struct `Retention`

How long a version has to stay.

- `mode: RetentionMode`: Who may end it early.
- `until: i64`: End, ms since the epoch.
- `provider_enforced: bool`: Also lets the provider keep the bytes. Needs the capability objectLock.

### struct `Retry`

Request budget (SPEC section 9).

- `write_attempts: u32`: Upload attempts per operation. Default 3.
- `write_attempts_per_target: u32`: Upload attempts per provider within an operation. Default 2.
- `read_attempts: u32`: Read attempts per operation. Default 3.

### struct `RewrapOptions`

Bounds of Encryption::rewrap.

- `from_kid: Option<String>`: Only objects of this key. Default: of every key but the current one.
- `prefix: String`: Only keys that begin with this.
- `max_items: u32`: Keys to look at. Default 100.
- `cursor: Option<String>`: Cursor of the call before.

### struct `RewrapReport`

Result of Encryption::rewrap.

- `examined: u64`: Keys looked at.
- `rewrapped: u64`: Objects and old versions that the current key protects now.
- `failed: u64`: Those whose old key is not available.
- `cursor: Option<String>`: Where to go on. Absent when every key was looked at.

### struct `Rule`

A placement rule: objects that match may only go to providers that fit.

- `key_prefix: Option<String>`: Key begins with this.
- `min_size: Option<u64>`: Smallest logical size, inclusive.
- `max_size: Option<u64>`: Largest logical size, inclusive.
- `content_type: Option<String>`: Exact content type.
- `tags: BTreeMap<String, String>`: Tags the object has.
- `operation: Option<String>`: put, direct, multipart or copy.
- `require_providers: Option<Vec<String>>`: Only these providers.
- `require_labels: BTreeMap<String, String>`: Only providers with these labels.

### struct `ScanOptions`

Which part of a bucket to scan.

- `prefix: String`: Beginning of the upstream keys.
- `cursor: Option<String>`: Cursor of the page before.
- `limit: Option<u32>`: 1 to 1000. Default 1000.

### struct `Scrub`

Reads copies completely, which costs requests and traffic at the provider. A bad copy is set aside as evidence and replaced from a healthy one.

- `verify(&self, key: &str) -> Result<Vec<CopyCheck>>`: Checks every copy of one object.
- `sample(&self, count: u32) -> Result<ScrubReport>`: Checks so many objects, picked by chance.
- `run(&self, options: ScrubOptions) -> Result<ScrubReport>`: Checks the next keys with all their versions.
- `start(&self, prefix: &str) -> Result<JobInfo>`: Starts a job that checks everything with the prefix once.

### struct `ScrubOptions`

Bounds of Scrub::run.

- `prefix: String`: Only keys that begin with this.
- `max_items: u32`: Keys to check at most, with all their versions. Default 100.
- `max_bytes: Option<u64>`: Starts no new key after so many bytes were read.
- `cursor: Option<String>`: Cursor of the run before.

### struct `ScrubReport`

Result of a run.

- `examined: u64`: Copies looked at.
- `ok: u64`: Good copies.
- `quarantined: u64`: Copies with other bytes, which are not read any more.
- `missing: u64`: Copies that are gone.
- `failed: u64`: Copies that could not be checked.
- `skipped: u64`: Encrypted copies without their key.
- `bytes: u64`: Bytes read.
- `cursor: Option<String>`: Where to go on. Absent when every key was looked at.

### struct `SignPartOptions`

Options of Uploads::sign_part.

- `size: Option<u64>`: The size, to have it checked: only the one that the session says is accepted.
- `sha256: Option<String>`: SHA-256 the part must have, as hex.
- `expires_in: Option<Duration>`: Validity. Default: the ticket time of the client.

### struct `SignedConstraints`

What the signature of a ticket enforces.

- `content_length: u64`: The exact length. A browser sets this header itself.

### struct `SignedDownload`

A download that works without credentials until it expires. Debug hides the URL.

- `url: String`: Where to get the bytes.
- `method: &'static str`: Always GET.
- `headers: BTreeMap<String, String>`: Headers to send; none.
- `expires_at: i64`: End of the URL, ms since the epoch.
- `generation: String`: Generation it delivers. A later overwrite does not change it.

### struct `SyncOptions`

Options of Portability::sync_one_way.

- `name: String`: Name of the sync: it goes on where the last call of this name stopped.
- `conflict: SyncConflict`: What wins.
- `max_objects: u32`: Objects per call. Default 100.
- `max_bytes: Option<u64>`: Begins no new copy after this many bytes.

### struct `SyncReport`

Result of a call of Portability::sync_one_way.

- `job: JobInfo`: The job. Its state is done when the source was gone through once.
- `results: Vec<KeyResult>`: What was copied, skipped or failed. An object that is the same is not in it.

### struct `Target`

Where a provider is, after the preset was applied.

- `id: String`: Provider id.
- `driver: String`: Name of the backend.
- `endpoint: String`: Normalised endpoint.
- `region: String`: Region, may be empty.
- `bucket: String`: Bucket, may be empty.
- `managed_prefix: String`: Prefix of every key of this library.
- `path_style: bool`: Bucket in the path.
- `credentials: Option<CredentialsSource>`: Where credentials come from.
- `ca_certificate_pem: Option<Vec<u8>>`: Additional certificate authority.
- `has(&self, capability: &str) -> bool`: Whether the capability is known to be there.

### struct `Timeouts`

Time limits.

- `operation: Duration`: A whole operation. Default 300 s.
- `attempt_idle: Duration`: An attempt without progress. Default 60 s.
- `connect: Duration`: Opening a connection. Default 10 s.

### struct `TransferStatus`

What is known about an operation.

- `operation_id: String`: Id of the operation.
- `kind: &'static str`: put, direct, multipart, copy or cleanup.
- `status: &'static str`: Stored state, or cleanup-pending when it is over but bytes wait for deletion.
- `state: &'static str`: Stored state.
- `key: String`: Logical key.
- `provider_id: String`: Provider of the last attempt.
- `size: u64`: Size.
- `attempt: i64`: Number of the attempt.
- `last_error: Option<String>`: Stable code of the last failure.
- `receipt: Option<Receipt>`: Receipt of a committed operation.
- `expires_at: Option<i64>`: End of the ticket.
- `pending_bytes: Option<i64>`: Bytes freed when the pending deletion is done.
- `created_at: i64`: Start of the operation.
- `updated_at: i64`: Last change.

### struct `Transforms`

Encryption of every new object. Reads, copies and listings work as before; signed downloads and direct uploads do not, because the provider has no key.

- `new(keys: impl KeyProvider + 'static) -> Self`: With the keys of a LocalKeys or of your own key service.
- `codec(self, codec: Codec) -> Self`: Compresses the content before it is encrypted. Default: not.
- `chunk_bytes(self, bytes: u32) -> Self`: Bytes that are encrypted together, 64 KiB to 16 MiB. A range read fetches whole chunks. Default 1 MiB.
- `spool_dir(self, dir: impl Into<PathBuf>) -> Self`: Where Codec::Zstd keeps an encrypted object until its size is known. Default: the temporary directory of the system.
- `max_spool_bytes(self, bytes: u64) -> Self`: Largest temporary file. Default 1 GiB.

### struct `UploadTicket`

Permission to upload one object, for a browser. The URL works without credentials until expires_at: hand it only to the client that may upload. Debug does not show it.

- `upload_id: String`: Id for complete_upload and abort_upload.
- `method: &'static str`: Always PUT.
- `url: String`: Where to send the bytes.
- `headers: BTreeMap<String, String>`: Headers the client must send exactly like this.
- `signed_constraints: SignedConstraints`: What the signature enforces besides the headers.
- `expires_at: i64`: End of the ticket, ms since the epoch.
- `max_bytes: u64`: Size of the upload.

### struct `Uploads`

Uploads in parts, for large objects and for uploads that go on after a restart. Nothing is visible before Uploads::complete. caller_scope has to be the value that the session was begun with.

- `begin(&self, key: &str, options: MultipartOptions) -> Result<MultipartSession>`: Opens a session.
- `sign_part(&self, upload_id: &str, part_number: u32, options: SignPartOptions, caller_scope: Option<&str>) -> Result<PartTicket>`: Signs the upload of one part, for a browser. Needs the capability presignPut.
- `upload_part(&self, upload_id: &str, part_number: u32, body: impl Into<Body>, caller_scope: Option<&str>) -> Result<PartInfo>`: Uploads one part. The same number again replaces it.
- `copy_part(&self, upload_id: &str, part_number: u32, source: &str, range: Option<ByteRange>, caller_scope: Option<&str>) -> Result<PartInfo>`: Makes a part from an object, or a range of it, that has a copy on the same provider.
- `list_parts(&self, upload_id: &str, caller_scope: Option<&str>) -> Result<Vec<PartInfo>>`: The parts, as the provider has them.
- `resume(&self, upload_id: &str, caller_scope: Option<&str>) -> Result<(MultipartSession, Vec<PartInfo>)>`: An open session with its parts, to go on after a restart.
- `complete(&self, upload_id: &str, caller_scope: Option<&str>) -> Result<Receipt>`: Checks the parts, makes the object and publishes it. Repeating it returns the same receipt.
- `abort(&self, upload_id: &str, caller_scope: Option<&str>) -> Result<()>`: Gives a session up. Nothing can be published afterwards. Can be repeated.

### struct `UpstreamObject`

An object of the bucket.

- `key: String`: Its key at the provider.
- `size: u64`: Length in bytes.
- `etag: Option<String>`: ETag of the provider.
- `kind: &'static str`: managed when the catalog knows it, foreign when it is below the prefix of this library without being known, else external.

### struct `UpstreamPage`

Part of a scan.

- `objects: Vec<UpstreamObject>`: In the byte order of their keys.
- `cursor: Option<String>`: Present when something follows.

### struct `UsageReport`

Counters of the catalog. They are estimates: the invoice of the provider decides.

- `confidence: &'static str`: Always estimated.
- `scope: &'static str`: Always catalog: requests outside this library are not in it.
- `measured_at: i64`: Time of the report, ms since the epoch.
- `groups: Vec<GroupUsage>`: One entry per limit, and one for bytes and objects also without a limit.
- `logical_bytes: i64`: Logical bytes of the live objects of this namespace.
- `live_objects: i64`: Live objects of this namespace.
- `pending_cleanup_bytes: i64`: Bytes that wait for deletion.
- `oldest_pending_at: Option<i64>`: Start of the oldest work that is not finished.
- `policy_revision: String`: Revision of the placement policy.

### struct `VerifyOptions`

How Backups::verify works.

- `accept_loss: bool`: Lets deletions go on at once, without looking at any copy.
- `max_items: u32`: Rows to look at in this call. Default 1000.
- `cursor: Option<String>`: Of the report before.

### struct `VerifyReport`

What the providers say about the recorded copies.

- `recoverable: u64`: Copies that are as recorded.
- `missing: u64`: Copies that are gone.
- `unreachable: u64`: Copies whose provider did not answer, or is not configured.
- `mismatched: u64`: Copies with another size or ETag.
- `problems: Vec<RestoreProblem>`: The first 1000 that are not recoverable.
- `deletions_resumed: bool`: Whether deletions go on. They do not while a copy is unreachable.
- `cursor: Option<String>`: Where to go on. Absent when every copy was looked at.

### struct `VersionInfo`

One version of a key.

- `key: String`: Logical key.
- `generation: String`: Generation. A marker has an id of its own here.
- `revision: i64`: Route revision at which it was published.
- `kind: String`: object, or marker for a delete.
- `current: bool`: Whether the key delivers it now.
- `size: u64`: Logical size.
- `sha256: Option<String>`: SHA-256 of the content, when known.
- `content_type: String`: Content type.
- `metadata: BTreeMap<String, String>`: User metadata.
- `tags: BTreeMap<String, String>`: Tags.
- `created_at: i64`: Creation, ms since the epoch.
- `noncurrent_at: Option<i64>`: When it stopped being current, ms since the epoch.
- `retention_mode: Option<String>`: governance or compliance.
- `retain_until: Option<i64>`: End of the retention, ms since the epoch.
- `legal_hold: bool`: Whether it is under legal hold.

### struct `Versions`

Old versions of objects. Once turned on, an overwrite or a delete keeps what was there.

- `enable(&self) -> Result<()>`: Keeps versions from now on, for the whole namespace.
- `suspend(&self) -> Result<()>`: Makes no new versions. Those that exist stay.
- `list(&self, key: &str, limit: u32, before_revision: Option<i64>) -> Result<Vec<VersionInfo>>`: Versions and delete markers of a key, newest first. For the next page give the revision of the last one.
- `head(&self, key: &str, generation: &str) -> Result<ObjectInfo>`: Facts about one version, from the catalog.
- `get(&self, key: &str, generation: &str, range: Option<ByteRange>) -> Result<Object>`: Opens one version, or a part of it.
- `restore(&self, key: &str, generation: &str, idempotency_token: Option<&str>) -> Result<Receipt>`: Makes an old version current again, as a new generation. The old one stays.
- `delete(&self, key: &str, generation: &str) -> Result<DeleteReceipt>`: Deletes one old version, or a marker, for good. The current version is a CONFLICT: delete the key first.
- `purge(&self, options: PurgeOptions) -> Result<PurgeReport>`: Deletes old versions for good, key by key.
- `set_retention(&self, key: &str, generation: &str, retention: Retention) -> Result<VersionInfo>`: Keeps a version until a time. Until then nothing in this library deletes its bytes. Longer is always possible; shorter only for governance, with the right bypass-retention.
- `set_legal_hold(&self, key: &str, generation: &str, on: bool) -> Result<VersionInfo>`: Keeps a version until the hold is taken away, which needs bypass-retention.

### struct `ports::AccessRequest`

What someone wants to do.

- `principal: String`: Who. Set with Client::for_principal.
- `action: &'static str`: For example read, write, delete or presign-write.
- `namespace: String`: Namespace of the client.
- `key: Option<String>`: Logical key, when there is one.
- `target_key: Option<String>`: The new key of a copy, when key is the old one.
- `prefix: Option<String>`: Prefix of a listing.
- `generation: Option<String>`: Generation, when one was named.
- `attributes: BTreeMap<String, String>`: What the application said about the principal.

### struct `ports::Backend`

The parts of a storage backend. Leave out what it cannot do.

- `writer: Option<Arc<dyn Writer>>`: Uploads.
- `reader: Option<Arc<dyn Reader>>`: Downloads.
- `inspector: Option<Arc<dyn Inspector>>`: Facts.
- `deleter: Option<Arc<dyn Deleter>>`: Deletions.
- `copier: Option<Arc<dyn Copier>>`: Copies.
- `signer: Option<Arc<dyn Signer>>`: Signed URLs.
- `lister: Option<Arc<dyn Lister>>`: Listings.
- `admin: Option<Arc<dyn Admin>>`: Changes to the bucket.
- `multipart: Option<Arc<dyn Multipart>>`: Uploads in parts.
- `locker: Option<Arc<dyn Locker>>`: Retention at the provider.

### struct `ports::BucketState`

What a provider says about a bucket.

- `exists: bool`: Whether it is there.
- `versioning: Option<bool>`: Whether the provider keeps versions. None when it does not tell.
- `cors: Option<Vec<CorsRule>>`: None when the provider does not tell.
- `staging_expiry_days: Option<u32>`: Days after which the provider deletes abandoned direct uploads by itself.

### struct `ports::ContentCandidate`

An uploaded object that is not published yet. Its bytes cannot change any more.

- `key: String`: Logical key.
- `size: u64`: Logical size.
- `content_type: String`: Declared content type.
- `sha256: Option<String>`: SHA-256 of the content, when known.
- `metadata: BTreeMap<String, String>`: User metadata.
- `tags: BTreeMap<String, String>`: Tags.
- `read(&self) -> Result<Download>`: Reads the content.

### struct `ports::CopyObject`

A copy within one bucket.

- `from: String`: Physical key to read.
- `to: String`: Physical key to write.
- `if_match: String`: ETag the source must still have.
- `content_type: String`: Content type of the copy. Metadata of the source is not kept.
- `replace_tags: bool`: Whether tags have to be removed.

### struct `ports::CopyPart`

A part that is copied from an object in the same bucket.

- `key: String`: Physical key of the object that is made.
- `upload_id: String`: Id of the upload at the provider.
- `number: u32`: 1 to 10000.
- `from: String`: Physical key to read.
- `range: (u64, u64)`: First and last byte to read.
- `if_match: String`: ETag the source must still have.

### struct `ports::CorsRule`

Which web pages may use the bucket from a browser.

- `origins: Vec<String>`: For example https://app.example.
- `methods: Vec<String>`: For example PUT.
- `headers: Vec<String>`: Request headers the page may send.
- `max_age_seconds: u32`: How long a browser keeps the answer.

### struct `ports::Listed`

An object of the bucket, whoever made it.

- `key: String`: Its key at the provider.
- `size: u64`: Length in bytes.
- `etag: Option<String>`: ETag as Inspector::head gives it.

### struct `ports::ListedPage`

Part of a listing.

- `items: Vec<Listed>`: In the byte order of the keys.
- `more: bool`: Whether something follows.

### struct `ports::LocalKeys`

Keys that the application holds itself, 32 bytes each.

- `new(kid: impl Into<String>, key: [u8; 32]) -> Self`: New objects use this key.
- `with_old(self, kid: impl Into<String>, key: [u8; 32]) -> Self`: An older key, for as long as an object needs it.

### struct `ports::ObjectHead`

Facts about a stored object.

- `size: u64`: Length in bytes.
- `etag: Option<String>`: ETag as sent.
- `version: Option<String>`: Version id.
- `content_type: Option<String>`: Content type.
- `sha256: Option<String>`: SHA-256 of the whole object, lowercase hex, when the provider keeps one.

### struct `ports::Opened`

An opened download.

- `size: u64`: Bytes this answer will deliver.
- `total: Option<u64>`: Bytes of the whole object, when the answer says so.
- `etag: Option<String>`: ETag as sent.
- `body: DownloadStream`: The bytes.

### struct `ports::ProviderError`

A failed request, classified.

- `new(class: Class) -> Self`: A failure of a known class.
- `from_answer(answer: &Answer<'_>) -> Self`: Classifies an answer by the rules of the contract.
- `retry_after_ms(self, ms: Option<u64>) -> Self`: The wait the provider asked for.
- `native(self, error: impl Into<NativeError>) -> Self`: The original error. It is never printed.
- `class(&self) -> Class`: The failure class.

### struct `ports::PutObject`

An upload.

- `key: String`: Physical key.
- `size: u64`: Exact length of the body.
- `content_type: String`: Content type to store.
- `body: UploadStream`: The bytes. A backend must not collect them.

### struct `ports::PutPart`

A part of a multipart upload.

- `key: String`: Physical key of the object.
- `upload_id: String`: Id of the upload at the provider.
- `number: u32`: 1 to 10000.
- `size: u64`: Exact length of the body.
- `body: UploadStream`: The bytes.

### struct `ports::SignGet`

A download to sign.

- `key: String`: Physical key.
- `version: Option<String>`: Version id.
- `now: i64`: Time of signing, ms since the epoch.
- `expires_in: u32`: Validity in seconds.
- `content_disposition: Option<String>`: Content-Disposition of the answer.
- `content_type: Option<String>`: Content-Type of the answer.

### struct `ports::SignPart`

A part to sign.

- `key: String`: Physical key of the object.
- `upload_id: String`: Id of the upload at the provider.
- `number: u32`: 1 to 10000.
- `size: u64`: Exact length, to be signed.
- `headers: BTreeMap<String, String>`: Headers to be signed as headers, not as query parameters.
- `now: i64`: Time of signing, ms since the epoch.
- `expires_in: u32`: Validity in seconds.

### struct `ports::SignPut`

An upload to sign.

- `key: String`: Physical key.
- `size: u64`: Exact length, to be signed.
- `headers: BTreeMap<String, String>`: Headers to be signed as headers, not as query parameters.
- `now: i64`: Time of signing, ms since the epoch.
- `expires_in: u32`: Validity in seconds.

### struct `ports::Stored`

What a provider said about a stored object.

- `etag: Option<String>`: ETag as sent, with its quotes.
- `version: Option<String>`: Version id of a versioned bucket.

### struct `ports::StoredPart`

One stored part of a multipart upload.

- `number: u32`: 1 to 10000.
- `size: u64`: Size in bytes.
- `etag: String`: ETag as sent.

### struct `ports::SystemClock`

The clock of the operating system.

### struct `ports::SystemRandom`

Random numbers of the operating system.

### struct `ports::WrappedKey`

A data key that a key provider has encrypted.

- `kid: String`: Id of the key it was encrypted with.
- `wdek: Vec<u8>`: The encrypted key.

### struct `failure::Answer`

What came back from a provider.

- `network: Option<Network>`: Set when there was no answer.
- `bytes_sent: bool`: Whether the request, or part of it, may have reached the provider.
- `status: u16`: HTTP status, 0 when unknown.
- `code: Option<&'a str>`: Error code of the document.
- `message: Option<&'a str>`: Message of the document. Read for the quota wording only, never kept.
- `recorded_copy: bool`: Whether the request was about a copy the catalog records.

### enum `ByteRange`

Part of an object.

- `Inclusive(u64, u64)`: From start to end, both included.
- `From(u64)`: From start to the end of the object.
- `Suffix(u64)`: The last bytes.

### enum `Class`

Class of a provider failure.

- `Connect`: Nothing was sent.
- `Throttled`: The provider asks to slow down.
- `Transient`: It may work again, and may have worked.
- `Quota`: The allowance is used up.
- `Auth`: Credentials, clock or certificate.
- `Invalid`: The request itself is wrong.
- `Missing`: A recorded copy is gone.
- `Integrity`: Bytes differ.
- `as_str(self) -> &'static str`: The name used in the contract.

### enum `Code`

Stable error code. The same strings are used by every BucketWeave engine.

- `AccessDenied`
- `CatalogUnavailable`
- `Closed`
- `ConfigConflict`
- `Conflict`
- `ContentCheckFailed`
- `ContentRejected`
- `Expired`
- `IdempotencyMismatch`
- `Integrity`
- `InvalidArgument`
- `InvalidConfig`
- `InvalidCursor`
- `InvalidRange`
- `InProgress`
- `KeyUnavailable`
- `LengthRequired`
- `NotFound`
- `NotModified`
- `NotUploaded`
- `NoEligibleProvider`
- `PartialRead`
- `PolicyConflict`
- `ProviderAuth`
- `ProviderQuota`
- `ProviderRejected`
- `ProviderUnavailable`
- `ReplayRequired`
- `Retention`
- `RouteUnavailable`
- `Schema`
- `Throttled`
- `Timeout`
- `Uncertain`
- `Unsupported`
- `as_str(self) -> &'static str`: The code as text, for example NOT_FOUND.
- `message(self) -> &'static str`: The fixed message of the code.
- `retryable(self) -> bool`: Whether the same call may succeed later.
- `uncertain(self) -> bool`: Whether the outcome is unknown.

### enum `Codec`

How the chunks of an object are compressed before they are encrypted.

- `None`: Not at all.
- `Zstd`: With zstd. The size is known only afterwards, so the encrypted object goes through a temporary file.
- `as_str(self) -> &'static str`: The name used in the contract.

### enum `CredentialsSource`

Fixed credentials, or a function that returns them.

- `Fixed(Credentials)`: The same for the life of the client.
- `Callback(Arc<dyn Fn() -> BoxFuture<'static, Result<Credentials, NativeError>> + Send + Sync>)`: Asked before a request when the last ones are about to end.
- `callback<F, Fut>(get: F) -> Self where  F: Fn() -> Fut + Send + Sync + 'static, Fut: Future<Output = Result<Credentials, NativeError>> + Send + 'static,`: Credentials from an async function, for example one that asks a vault.
- `resolve(&self) -> Result<Credentials, NativeError>`: The credentials to use now.

### enum `Database`

Where the catalog is. A pool that the application made is used as it is and never closed.

- `Default`: The SQLite file ./.bucketweave/routes.sqlite3.
- `Path(PathBuf)`: An SQLite file. The directory is created when it is missing.
- `Url(String)`: sqlite:, postgres: or mysql:.
- `Sqlite(SqlitePool)`: A pool of the application.
- `Postgres(PgPool)`: A pool of the application.
- `MySql(MySqlPool)`: A pool of the application.

### enum `ImportMode`

How objects are brought in.

- `Adopt(Ownership)`: Recorded where they are.
- `Copy`: Copied into new objects. The originals stay as they are.

### enum `Metric`

What a limit counts. The variants are in the order of their names, as charges are sorted.

- `Bytes`: Stored bytes.
- `ClassA`: Requests of class A.
- `ClassB`: Requests of class B.
- `ClassC`: Requests of class C.
- `ClassD`: Requests of class D.
- `Egress`: Bytes read from the provider.
- `Ingress`: Bytes sent to the provider.
- `Objects`: Stored objects.
- `Requests`: Requests of any kind.
- `as_str(self) -> &'static str`: The name used in the contract.

### enum `Migrations`

When the tables are made.

- `Auto`: While the client opens.
- `Validate`: Never: opening fails when something is missing.
- `Manual`: Only by Client::migrate. Opening fails when something is missing.

### enum `Overwrite`

Where a new version of an existing object goes.

- `Pinned`: To the provider that has it now.
- `Relocate`: To the provider the strategy picks.
- `as_str(self) -> &'static str`: The name used in the contract.

### enum `Ownership`

Who the bytes of an adopted object belong to.

- `External`: Somebody else: this library never deletes them.
- `Managed`: This library, from now on.

### enum `ProviderMode`

Whether a provider takes new objects.

- `Active`: Reads, writes and deletes.
- `ReadOnly`: Reads only. Nothing is deleted either.
- `Cordoned`: Reads and deletes, no new objects.
- `Disabled`: Never contacted.
- `as_str(self) -> &'static str`: The name used in the contract.

### enum `QuotaMode`

What happens with a provider without a bytes limit.

- `Conservative`: It can be used; its free space is unknown.
- `Strict`: It is excluded.
- `as_str(self) -> &'static str`: The name used in the contract.

### enum `RetentionMode`

Who may end a retention early.

- `Governance`: Whoever is allowed bypass-retention.
- `Compliance`: Nobody.

### enum `Strategy`

How a provider is picked among those that can take the object.

- `Priority`: By priority, then in the order of the configuration.
- `RoundRobin`
- `Weighted`
- `Spread`: Least used share of the bytes limit.
- `MostRemaining`: Most free bytes.
- `LeastActive`
- `Latency`
- `Cost`
- `FreeFirst`: Providers with a known allowance first.
- `Rendezvous`: The same key goes to the same provider while the set does not change.
- `Adaptive`
- `Custom(OrderFn)`
- `as_str(&self) -> &'static str`: The name used in the contract.

### enum `SyncConflict`

What a sync does with an object that the target has changed itself.

- `Skip`: Leaves it as it is.
- `Fail`: Ends with CONFLICT. The next call meets the object again.

### enum `Window`

Period after which a limit starts again. All windows are in UTC.

- `None`: Never starts again.
- `Month`: Calendar month.
- `Day`: Calendar day.
- `Cycle(u8)`: Month that begins on this day, 1 to 28.
- `Rolling(u8)`: The last days including today, 1 to 90.

### enum `ports::Copied`

Outcome of a copy that the provider answered.

- `Done(Stored)`: It is there.
- `SourceChanged`: The source no longer has the ETag, or is gone.

### enum `failure::Class`

Class of a provider failure.

- `Connect`: Nothing was sent.
- `Throttled`: The provider asks to slow down.
- `Transient`: It may work again, and may have worked.
- `Quota`: The allowance is used up.
- `Auth`: Credentials, clock or certificate.
- `Invalid`: The request itself is wrong.
- `Missing`: A recorded copy is gone.
- `Integrity`: Bytes differ.
- `as_str(self) -> &'static str`: The name used in the contract.

### enum `failure::Network`

Why there was no answer.

- `Broken`: Broken or timed out.
- `TlsVerify`: The certificate is not trusted.

### trait `ExportSink`

Where an export goes.

- `store<'a>(&'a mut self, object: &'a ExportedObject, body: &'a mut Download) -> BoxFuture<'a, Result<(), NativeError>>`: Stores one object. The content has to be read to its end, where it is checked.

### trait `ports::Admin`

Changes the bucket itself.

- `inspect(&self) -> Answered<'_, BucketState>`: What it is like. A missing bucket is no error.
- `create(&self) -> Answered<'_, ()>`: Makes it.
- `delete_empty(&self) -> Answered<'_, ()>`: Deletes it, if it is empty.
- `set_cors<'a>(&'a self, _rules: &'a [CorsRule]) -> Answered<'a, ()>`: Replaces its CORS rules.
- `set_versioning(&self, _enabled: bool) -> Answered<'_, ()>`: Makes the provider keep versions, or stop with that.
- `expire<'a>(&'a self, _prefix: &'a str, _days: u32) -> Answered<'a, ()>`: Lets the provider delete what lies below a prefix after some days.

### trait `ports::Authorizer`

Decides who may do what. A panic denies.

- `allow<'a>(&'a self, request: &'a AccessRequest) -> BoxFuture<'a, bool>`: true allows.

### trait `ports::Clock`

The time.

- `now_ms(&self) -> i64`: Milliseconds since the Unix epoch, UTC.
- `sleep(&self, time: Duration) -> BoxFuture<'static, ()>`: Waits before a retry.

### trait `ports::ContentPolicy`

Looks at every object before it is published.

- `check<'a>(&'a self, candidate: &'a ContentCandidate) -> BoxFuture<'a, Result<bool, NativeError>>`: Ok(false) rejects the object. An error or a panic does not publish it either.

### trait `ports::Copier`

Copies within the bucket.

- `copy(&self, copy: CopyObject) -> Answered<'_, Copied>`: Copies if the source still has the ETag.

### trait `ports::Deleter`

Deletes objects.

- `delete<'a>(&'a self, key: &'a str, version: Option<&'a str>) -> Answered<'a, ()>`: Deletes the object. A missing one is not an error.
- `versions<'a>(&'a self, key: &'a str) -> Answered<'a, Vec<String>>`: Version ids of exactly this key, delete markers included.

### trait `ports::Inspector`

Looks at objects.

- `head<'a>(&'a self, key: &'a str, version: Option<&'a str>) -> Answered<'a, Option<ObjectHead>>`: Facts about the object, or None when it is not there.

### trait `ports::KeyProvider`

Encrypts data keys, for example with a key service. aad binds a key to one object.

- `wrap<'a>(&'a self, dek: &'a [u8; 32], aad: &'a [u8]) -> BoxFuture<'a, Result<WrappedKey, NativeError>>`: Encrypts a data key with the current key.
- `unwrap<'a>(&'a self, key: &'a WrappedKey, aad: &'a [u8]) -> BoxFuture<'a, Result<[u8; 32], NativeError>>`: Decrypts a data key. An unknown kid is an error.

### trait `ports::Lister`

Lists what is in the bucket.

- `list<'a>(&'a self, prefix: &'a str, after: &'a str, limit: u32) -> Answered<'a, ListedPage>`: At most limit objects with the prefix whose keys come after after, in byte order.

### trait `ports::Locker`

Lets the provider itself keep an object.

- `lock_until<'a>(&'a self, key: &'a str, version: Option<&'a str>, compliance: bool, until: i64) -> Answered<'a, ()>`: Keeps the version until this time, ms since the epoch. compliance cannot be undone.

### trait `ports::Multipart`

Uploads in parts.

- `begin<'a>(&'a self, key: &'a str, content_type: &'a str) -> Answered<'a, String>`: Opens an upload and returns its id.
- `put_part(&self, part: PutPart) -> Answered<'_, String>`: Stores a part, or replaces the one with the same number. Returns its ETag.
- `copy_part(&self, part: CopyPart) -> Answered<'_, Option<String>>`: Makes a part from an object. None when the source changed.
- `sign_part(&self, part: SignPart) -> Answered<'_, String>`: Signs the upload of a part.
- `parts<'a>(&'a self, key: &'a str, upload_id: &'a str) -> Answered<'a, Option<Vec<StoredPart>>>`: All parts in the order of their numbers, or None when there is no such upload.
- `complete<'a>(&'a self, key: &'a str, upload_id: &'a str, parts: &'a [(u32, String)]) -> Answered<'a, Stored>`: Makes the object from numbers and ETags. An error inside a good answer is an error.
- `abort<'a>(&'a self, key: &'a str, upload_id: &'a str) -> Answered<'a, ()>`: Gives an upload up. A missing one is not an error.
- `uploads<'a>(&'a self, key: &'a str) -> Answered<'a, Vec<String>>`: Ids of the open uploads for exactly this key.

### trait `ports::Random`

Chance, for the jitter of retry delays. Ids always come from the operating system.

- `unit(&self) -> f64`: A number from 0 (inclusive) to 1 (exclusive).

### trait `ports::Reader`

Downloads objects.

- `get<'a>(&'a self, key: &'a str, version: Option<&'a str>, range: Option<(u64, u64)>) -> Answered<'a, Opened>`: Opens the object, or the bytes from first to last inclusive.

### trait `ports::Signer`

Makes URLs that work without credentials.

- `credentials_end(&self) -> Answered<'_, Option<i64>>`: Milliseconds since the epoch at which the credentials end.
- `sign_get(&self, get: SignGet) -> Answered<'_, String>`: Signs a download.
- `sign_put(&self, put: SignPut) -> Answered<'_, String>`: Signs an upload.
- `ticket_headers(&self, _size: u64) -> BTreeMap<String, String>`: What the holder of a ticket has to send besides the usual headers.

### trait `ports::Writer`

Uploads whole objects.

- `put(&self, object: PutObject) -> Answered<'_, Stored>`: Stores the body under the key.

### fn `failure::classify`

The class of an answer. An error code decides before the status.

```text
pub fn classify(answer: &Answer<'_>) -> Class
```

### fn `webhook::sign`

The value of the header for exactly this body, signed at now_ms, ms since the epoch.

```text
pub fn sign(secret: &str, body: &[u8], now_ms: i64) -> String
```

### fn `webhook::verify`

Whether the holder of the secret sent exactly this body, not long ago. Within TOLERANCE a request can be sent again, so also remember the id of the event.

```text
pub fn verify(secret: &str, body: &[u8], header: &str, now_ms: i64) -> bool
```

### type `NativeError`

The source error of an SDK or a database driver.

```text
pub type NativeError = Box<dyn Error + Send + Sync + 'static>;
```

### type `OrderFn`

Returns eligible provider ids, best first. Missing ones follow in base order.

```text
pub type OrderFn = Arc<dyn Fn(&OrderRequest<'_>) -> Vec<String> + Send + Sync>;
```

### type `Result`

Result with Error.

```text
pub type Result<T> = Result<T, Error>;
```

- `Ok(T)`: Contains the success value
- `Err(Error)`: Contains the error value

### type `ports::Answered`

Answer of a backend.

```text
pub type Answered<'a, T> = BoxFuture<'a, Result<T, ProviderError>>;
```

### type `ports::BackendFactory`

Makes the backend of a target, when it is first used.

```text
pub type BackendFactory = Arc<dyn Fn(&Target, Duration) -> Result<Backend, NativeError> + Send + Sync>;
```

### type `ports::BoxFuture`

An owned dynamically typed Future for use in cases where you can’t statically type your result or need to add some indirection. This type is often created by the boxed method on FutureExt. See its documentation for more.

```text
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;
```

### type `ports::DownloadStream`

Bytes on their way from a provider.

```text
pub type DownloadStream = BoxStream<'static, Result<Bytes, ProviderError>>;
```

### type `ports::UploadStream`

Bytes on their way to a provider.

```text
pub type UploadStream = BoxStream<'static, Result<Bytes, NativeError>>;
```

### constant `CONTRACT_VERSION`

Version of the behavior contract this engine implements.

```text
pub const CONTRACT_VERSION: u32 = 1;
```

### constant `SCHEMA_VERSION`

Version of the SQL schema this engine reads and writes.

```text
pub const SCHEMA_VERSION: i64 = 1;
```

### constant `webhook::HEADER`

Name of the header.

```text
pub const HEADER: &str = "bw-signature";
```

### constant `webhook::TOLERANCE`

How old, or how far ahead, a signature may be.

```text
pub const TOLERANCE: Duration;
```
