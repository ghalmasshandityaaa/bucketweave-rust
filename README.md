# bucketweave

[Website](https://ghalmasshandityaaa.github.io/bucketweave/) · [Rust guide](https://ghalmasshandityaaa.github.io/bucketweave/docs/languages/rust/) · [API reference](https://ghalmasshandityaaa.github.io/bucketweave/docs/reference/rust/)

Store objects in several cloud buckets from Rust, by one stable key. Your application maps its configuration once; the library picks a provider that has room, remembers in SQL where every object is, and signs, reads and deletes by the same key.

- **No server.** It runs inside your application. Nothing runs in the background.
- **Limits hold** across processes, restarts and crashes: space is reserved in the database before a byte is sent.
- **Nothing is lost or published twice.** An object becomes visible in one transaction, after it was checked. When an answer is lost, the library looks before it sends again, and tells you when it cannot know.

> Tested against SeaweedFS, RustFS, MinIO, Azurite and fake-gcs-server, not yet against the live services. Counters are estimates; the invoice of the provider decides.

## Install

Needs Rust 1.94.1 or newer and tokio. Not on crates.io yet.

```toml
[dependencies]
bucketweave = { git = "https://github.com/ghalmasshandityaaa/bucketweave-rust" }
```

| Feature | |
|---|---|
| `sqlite` (default) | Catalog in an SQLite file |
| `postgres`, `mysql` | Catalog on a server, shared by several processes |
| `s3` (default) | S3 and compatible stores |
| `azblob`, `gcs` | Azure Blob Storage and Google Cloud Storage |
| `fs` | A directory, on Unix |
| `transforms` | Encryption with AES-256-GCM, and compression with zstd |
| `backup` | Backup, restore, and reading while the database is lost |
| `webhook` | Signing and checking webhooks |

## Use

```rust,no_run
use bucketweave::{Client, Config, Credentials, Database, Provider, PutOptions};

// Your own configuration, with your own names.
struct Storage {
    r2_account: String,
    r2_bucket: String,
    r2_key: String,
    r2_secret: String,
    b2_region: String,
    b2_bucket: String,
    b2_key: String,
    b2_secret: String,
}

async fn open(storage: Storage) -> bucketweave::Result<Client> {
    Client::open(
        Config::new("my-app")
            .database(Database::Path("data/routes.sqlite3".into()))
            .provider(
                Provider::preset("r2", "r2-standard")
                    .account_id(storage.r2_account)
                    .bucket(storage.r2_bucket)
                    .credentials(Credentials::new(storage.r2_key, storage.r2_secret)),
            )
            .provider(
                Provider::preset("b2", "b2-payg")
                    .region(storage.b2_region)
                    .bucket(storage.b2_bucket)
                    .credentials(Credentials::new(storage.b2_key, storage.b2_secret)),
            ),
    )
    .await
}

async fn avatar(client: &Client, png: Vec<u8>) -> bucketweave::Result<String> {
    let options = PutOptions {
        content_type: Some("image/png".into()),
        ..Default::default()
    };
    let receipt = client.put("avatars/7.png", png, options).await?;
    println!("{} bytes at {}", receipt.size, receipt.provider_id);

    let info = client.head("avatars/7.png").await?; // from the catalog, no request
    println!("revision {}", info.revision);

    let link = client.presign_get("avatars/7.png", Default::default()).await?;
    Ok(link.url) // works for 5 minutes, without credentials
}

async fn forget(client: &Client) -> bucketweave::Result<()> {
    let receipt = client.delete("avatars/7.png", None).await?;
    // The key is gone. "pending" means that the bytes will be deleted by maintenance.
    println!("{}", receipt.physical);
    Ok(())
}
```

Make one `Client` and share it. A clone is cheap and is the same one.

The library never reads environment variables or files for its configuration. A missing, malformed or unknown value is `INVALID_CONFIG` when the client opens, and names the field, never the value.

The SQLite file has to be on a local disk. On a network file system its locks do not hold between hosts, so the client refuses it where it can tell, which is on Linux. `inspect().warnings` says `EPHEMERAL_STORAGE` when the file would not outlive the machine or the container.

### Azure, Google and a directory

They have no preset, so give the endpoint. The credentials go into the two fields of `Credentials`:

```rust,no_run
use bucketweave::{Credentials, Provider};

fn others(azure_key: String, google_email: String, google_key: String) -> [Provider; 3] {
    [
        // Name and key of the storage account; the bucket is the container.
        Provider::driver("azure", "azblob")
            .endpoint("https://account.blob.core.windows.net")
            .bucket("files")
            .credentials(Credentials::new("account", azure_key)),
        // `client_email` and `private_key` of a service account.
        Provider::driver("google", "gcs")
            .endpoint("https://storage.googleapis.com")
            .bucket("files")
            .credentials(Credentials::new(google_email, google_key)),
        Provider::driver("disk", "fs").endpoint("file:///var/lib/my-app/objects"),
    ]
}
```

- **Azure** signs downloads, but takes no direct uploads: a signature cannot fix the length there.
- **Google** takes direct uploads only after you set the capability `signedHeadersEnforced` to `true`. Its documentation does not say that a header which was not signed is refused, and one of them would let the holder of a ticket copy any object that the key can read. Try it with your bucket first.
- **A directory** signs nothing. If it is a mounted disk, a missing mount is a failure, never an empty store.

### Uploads from a browser

The bytes go straight to the provider. Your server hands out a ticket and publishes the result:

```rust,no_run
use bucketweave::{Client, PresignPutOptions, Receipt, UploadTicket};

// 1. Your server. Only here is decided who may upload what.
async fn begin(client: &Client, user: &str, size: u64) -> bucketweave::Result<UploadTicket> {
    client
        .presign_put(
            &format!("photos/{user}/profile.jpg"),
            PresignPutOptions {
                size,
                content_type: Some("image/jpeg".into()),
                caller_scope: Some(user.into()),
                ..Default::default()
            },
        )
        .await
}

// 2. The browser: fetch(ticket.url, { method: "PUT", headers: ticket.headers, body: file })

// 3. Your server again, when the browser says that it is done.
async fn finish(client: &Client, user: &str, upload_id: &str) -> bucketweave::Result<Receipt> {
    client.complete_upload(upload_id, Some(user)).await
}
```

Three things that you can and cannot trust:

1. **The ticket is a secret of its holder.** Anyone with the URL can upload until it expires. The signature fixes key, length and content type, so decide them on the server, after you know who is asking.
2. **What the browser says is only a hint.** `complete_upload` looks at the stored bytes itself, copies them to a key that no ticket can write, and checks the copy. Using the URL again later changes nothing that is published.
3. **The upload id is not a permission.** Pass the user of the session as `caller_scope`, not one that the browser names. Another user gets `NOT_FOUND`.

**Check the size before you sign it**, or set `max_object_bytes` on the provider. A ticket reserves the space that it asks for, also of a billing group that has no limit, so a stranger who asks for many large ones fills the group until they expire.

The bucket needs a CORS rule for your site that allows `PUT` and the headers of the ticket. The content is what the user sent: serve it from another origin or as a download, and set a `content_policy` if somebody has to look at it before it is visible.

## Crashes, dropped futures and maintenance

Dropping a future stops the operation where it is. Nothing is published half way, and the space stays reserved until the lease of the operation ends: 30 s after its deadline, which is 5 minutes unless you change it. Call maintenance from a cron job or a timer of your own; it finishes or cleans up what was left, and deletes bytes that nobody refers to:

```rust,no_run
# async fn run(client: &bucketweave::Client) -> bucketweave::Result<()> {
let report = client.run_maintenance(Default::default()).await?;
println!("{} left, next at {:?}", report.remaining, report.next_due_at);
# Ok(())
# }
```

A `put` with an `idempotency_token` can be repeated with the same token: it returns the first receipt, or goes on where the first call failed.

With a `content_policy`, configure the same one in every process that completes uploads or runs maintenance. A process without it leaves such uploads alone, and calls that need them fail with `CONTENT_CHECK_FAILED`.

## Copies, versions and large objects

These parts cost nothing until you use them. The first use adds a table; with `Migrations::Manual` name them with `Config::feature` before `Client::migrate`.

```rust,no_run
use bucketweave::{ByteRange, Client, Config, CopyOptions, MultipartOptions, Retention, RetentionMode};

fn two_copies(config: Config) -> Config {
    // Every object at two providers of different domains. `put` succeeds with one of them
    // stored, and maintenance makes the other one later.
    config.copies(2, 1).allow_deferred(true)
}

async fn history(client: &Client, until: i64) -> bucketweave::Result<()> {
    client.versions().enable().await?; // from now on an overwrite or a delete keeps what was there
    let versions = client.versions().list("report.pdf", 10, None).await?;
    if let Some(old) = versions.iter().find(|version| !version.current) {
        let keep = Retention { mode: RetentionMode::Compliance, until, provider_enforced: false };
        client.versions().set_retention("report.pdf", &old.generation, keep).await?;
        client.versions().restore("report.pdf", &old.generation, None).await?;
    }
    Ok(())
}

async fn move_it(client: &Client) -> bucketweave::Result<()> {
    // Between two providers the bytes pass through this process, and only if you allow that.
    let options = CopyOptions { allow_transfer: true, ..Default::default() };
    let moved = client.move_object("inbox/a.pdf", "archive/a.pdf", options).await?;
    println!("old key deleted: {}", moved.source.deleted);
    Ok(())
}

async fn large(client: &Client, first: Vec<u8>, last: Vec<u8>) -> bucketweave::Result<()> {
    let size = (first.len() + last.len()) as u64;
    let options = MultipartOptions { size, part_size: Some(first.len() as u64), ..Default::default() };
    let session = client.uploads().begin("film.mp4", options).await?;
    // Store the id: another process can go on with `uploads().resume`.
    client.uploads().upload_part(&session.upload_id, 1, first, None).await?;
    client.uploads().upload_part(&session.upload_id, 2, last, None).await?;
    client.uploads().complete(&session.upload_id, None).await?;
    let options = bucketweave::GetOptions { range: Some(ByteRange::Suffix(1024)), ..Default::default() };
    client.get("film.mp4", options).await?;
    Ok(())
}
```

- **Retention and legal hold** are kept by this library, against every deletion it makes. Somebody with access to the bucket can still delete the bytes; `provider_enforced` also sets the lock of the provider, where it has one.
- **Reads** go to the next copy when one fails, also in the middle of a stream. `Config::hedge_after` asks a second copy when the first is slow, which costs a request.
- **`client.replicas()`** adds, repairs and removes copies, and **`client.scrub()`** reads them completely and compares the hash. A bad copy is not read any more and is replaced from a good one. After you copied a bucket or a directory with another tool, reads answer `INTEGRITY` because the ETags changed: a scrub compares the hash and accepts the copy again.
- **`Config::cache`** keeps small objects in memory. The catalog and the authorizer are still asked every time.
- **Long work is a job**: `move_prefix`, `replicas().backfill`, `scrub().start`. `run_maintenance` goes on with it, and `client.jobs()` shows and steers it. Starting the same work with other options while it is open is a `CONFLICT`.
- **An authorizer** that allows a call for a prefix allows it for everything below. No single object is asked for later.
- **Before you change the billing group of a provider**, stop the processes with the old configuration. They would go on to count for the old group.

### Encryption

With the feature `transforms`, objects are encrypted before they leave the process, each with a key of its own that your key wraps:

```rust,no_run
# #[cfg(feature = "transforms")]
fn encrypted(config: bucketweave::Config, key: [u8; 32]) -> bucketweave::Config {
    use bucketweave::{Codec, LocalKeys, Transforms};
    config.transforms(Transforms::new(LocalKeys::new("2026-01", key)).codec(Codec::Zstd))
}
```

A key service can take the place of `LocalKeys`: implement `ports::KeyProvider`. To change the key, make the new one current, add the old one with `with_old`, and call `client.encryption().rewrap`; no content is read or written. Size, content type, metadata and the logical key in the catalog are not encrypted.

The provider cannot decrypt, so a signed download, a direct upload and an upload in parts are `UNSUPPORTED`: use `get` and `put`. A copy always passes through this process. `Codec::Zstd` needs a temporary file as large as the encrypted object, which has no name and is gone when it is closed; `Codec::None` needs none. Compression can tell something about the content by the size.

## Operations

```rust,no_run
use bucketweave::{Client, DrainOptions, LifecycleRule, Noncurrent};
use std::time::Duration;

const DAY: Duration = Duration::from_secs(86_400);

async fn deliver(client: &Client) -> bucketweave::Result<()> {
    // Once: from now on every change stores its event in the same transaction.
    client.outbox().enable().await?;
    for event in client.outbox().claim(100, Duration::from_secs(60)).await? {
        println!("{} {} {}", event.kind, event.key, event.body); // send it, then
        client.outbox().ack(&event.id, event.fence).await?;
    }
    Ok(())
}

async fn expire(client: &Client) -> bucketweave::Result<()> {
    let old = Noncurrent { keep_last: Some(3), older_than: Some(30 * DAY) };
    let rules = [
        LifecycleRule { id: "logs".into(), prefix: Some("logs/".into()), older_than: Some(90 * DAY), ..Default::default() },
        LifecycleRule { id: "versions".into(), noncurrent: Some(old), ..Default::default() },
    ];
    let plan = client.lifecycle().plan(&rules, Default::default()).await?; // changes nothing
    println!("{} deletions", plan.actions.len());
    client.lifecycle().start("nightly", &rules).await?; // run_maintenance goes on with it
    Ok(())
}

/// First set the mode of the provider to `Cordoned` and `reload`.
async fn leave(client: &Client) -> bucketweave::Result<()> {
    while client.drain().step("r2", DrainOptions::default()).await?.state != "done" {
        tokio::time::sleep(Duration::from_secs(60)).await;
    }
    // After the old bytes are deleted, 7 days later, because signed links may still lead to them.
    client.drain().detach("r2").await
}
```

- **`client.outbox()`** delivers at least once and in order for each key. A receiver remembers the id. After 20 failures an event is in `dead_letters`, and is still tried.
- **`client.audit()`** chains a row to every change and every denied call. Whoever can write to the database can also write a new chain, so keep the `head` that `verify_chain` returns somewhere else. The `actor` is the attribute of that name; the principal is never stored.
- **`client.imports()`** scans a bucket, records objects where they are, or copies them. An adopted object stays the property of whoever wrote it unless you say otherwise: this library does not delete it.
- **`client.portability()`** exports to a folder or a sink of yours, imports it, and copies one namespace to another (`sync_one_way`), which never deletes.
- **`client.metrics()`** counts requests and their durations in memory, **`client.admin()`** creates a bucket and sets CORS, versioning and the expiry of abandoned uploads.

### Backup, and moving the database

Without its catalog nobody knows which bytes belong to which key, so back it up. With the feature `backup`:

```rust,no_run
# #[cfg(all(feature = "backup", feature = "sqlite"))]
# mod example {
use bucketweave::{BackupOptions, Client, Config, Recovery, RestoreOptions, VerifyOptions};
use tokio::fs::File;

async fn backup(client: &Client) -> Result<(), Box<dyn std::error::Error>> {
    client.backups().create(File::create("catalog.snapshot").await?, BackupOptions::default()).await?;
    Ok(())
}

/// Into an empty catalog.
async fn restore(client: &Client) -> Result<(), Box<dyn std::error::Error>> {
    client.backups().restore(File::open("catalog.snapshot").await?, RestoreOptions::default()).await?;
    // Asks the providers for every object, 1000 with each call. Until then nothing is deleted.
    let mut options = VerifyOptions::default();
    loop {
        let report = client.backups().verify(options.clone()).await?;
        println!("{report:?}");
        options.cursor = report.cursor;
        if options.cursor.is_none() {
            return Ok(());
        }
    }
}

/// Reads while the database is away.
async fn read(config: Config) -> Result<(), Box<dyn std::error::Error>> {
    let file = File::open("catalog.snapshot").await?;
    let reader = Recovery::open(config, file, None, RestoreOptions::default()).await?;
    println!("{}", reader.head("report.pdf").await?.size);
    Ok(())
}
# }
```

If a provider did not answer for some object, deletions stay paused: verify again from the beginning. `accept_loss` ends the pause at once, without asking. With an authorizer, `Recovery` needs `for_principal` like a client.

The file holds keys, metadata and tags in plain text unless you pass `keys`. `client.relocation().transfer` moves the catalog to another database, for example from SQLite to Postgres, and `rollback` brings it back. Writes fail meanwhile and reads go on. On MySQL it needs the privilege `LOCK TABLES`.

## Examples

[`examples`](https://github.com/ghalmasshandityaaa/bucketweave-rust/tree/main/examples) is a package of its own, so its clients of message brokers never reach your application. Each folder is meant to be copied: `http-upload` with its page, `share-link`, `authorization`, `content-scan` with ClamAV, `ingress` (webhook, database table, RabbitMQ, Kafka, NATS, JetStream, Redis Streams, SQS, MQTT), `notifications`, `serverless` and `infrastructure`.

## Errors

Every error has a stable `code()`, the same in all BucketWeave engines, and prints no secrets. The error of the SDK can hold signed URLs, so it is only behind `native()`.

```rust,no_run
use bucketweave::{Client, Code, PutOptions};

# async fn run(client: &Client) {
match client.put("report.pdf", "...", PutOptions::default()).await {
    Ok(receipt) => println!("revision {}", receipt.revision),
    Err(error) => match error.code() {
        // Why each provider could not take it, for example INSUFFICIENT_STORAGE.
        Code::NoEligibleProvider => println!("{:?}", error.reasons()),
        // It may or may not be stored. Do not repeat it blindly.
        Code::Uncertain => println!("look up {:?}", error.operation_id()),
        code => println!("{code}: {error}, again later: {}", error.retryable()),
    },
}
# }
```

## Documents

[Reference](docs/reference.md), [providers](docs/providers.md), [schema](docs/schema.md), [recovery](docs/recovery.md), [security](docs/security.md), [portability](docs/portability.md), [decisions](docs/adr), [benchmarks](docs/benchmarks.md), [releases](docs/release.md) and [evidence](docs/evidence.md): what was verified, and what is not there.

## The same catalog from other languages

The Rust, Go, Python and Node engines share the tables and one behavior contract, `contract/v1/SPEC.md`. They can use one database at the same time.

## Tests

`cargo test --all-features` runs without any service; tests that need one say so and are skipped. With `BW_REQUIRE_INTEGRATION=1` a missing service is a failure. `.github/workflows/ci.yml` shows the services and the variables.

## License

MIT
