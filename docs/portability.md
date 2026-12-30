# The same calls in five languages

All engines do the same and store the same. The names follow the habits of each language. The other documents use the names of Node.

`client` is the client. In NestJS it is the injected `BucketWeaveService`, which has all calls of Node except `close`: see [NestJS](#nestjs). Python has `AsyncClient` with the same names, to be used with `await`.

## Open and configure

| | Rust | Go | Python | Node, NestJS |
|---|---|---|---|---|
| Package | crate `bucketweave` | `github.com/ghalmasshandityaaa/bucketweave-go` | `bucketweave` | `bucketweave`, `bucketweave-nestjs` |
| Open | `Client::open` | `Open` | `Client`, `AsyncClient` | `BucketWeave.open` |
| Check a configuration | `config.validate` | `ValidateConfig` | `validate_config` | `validateConfig` |
| Show it without secrets | `config.effective` | `EffectiveConfig` | `effective_config` | `effectiveConfig` |
| Compare two | `config.diff` | `DiffConfig` | `diff_config` | `diffConfig` |
| Replace it while running | `client.reload` | `client.Reload` | `client.reload` | `client.reload` |
| Create the tables | `Client::migrate` | `client.Migrate` | `client.migrate` | `client.migrate` |
| Close | `client.close` | `client.Close` | `client.close` | `client.close` |
| Say who asks | `client.for_principal` | `WithPrincipal`, `WithAttributes` | option `principal` | option `principal` |
| Local encryption keys | `LocalKeys::new` | `LocalKeys` | `LocalKeys` | `localKeys` |

## Objects

| | Rust | Go | Python | Node, NestJS |
|---|---|---|---|---|
| Store | `client.put` | `client.Put` | `client.put` | `client.put` |
| Read | `client.get` | `client.Get` | `client.get` | `client.get` |
| Describe, from the catalog | `client.head` | `client.Head` | `client.head` | `client.head` |
| Describe, and ask the provider | `client.verify` | `client.Head` with `Verify` | `client.head` with `verify` | `client.head` with `verify` |
| Exists | `client.exists` | `client.Exists` | `client.exists` | `client.exists` |
| Delete | `client.delete` | `client.Delete` | `client.delete` | `client.delete` |
| List | `client.list` | `client.List` | `client.list` | `client.list` |
| Where it lies | `client.locate` | `client.Locate` | `client.locate` | `client.locate` |
| Copy | `client.copy` | `client.Copy` | `client.copies.copy` | `client.copy` |
| Move | `client.move_object` | `client.Move` | `client.copies.move` | `client.move` |
| Move a prefix | `client.move_prefix` | `client.MovePrefix` | `client.copies.move_prefix` | `client.movePrefix` |

## Links and direct upload

| | Rust | Go | Python | Node, NestJS |
|---|---|---|---|---|
| Download link | `client.presign_get` | `client.PresignGet` | `client.presign_get` | `client.presignGet` |
| Upload ticket | `client.presign_put` | `client.PresignPut` | `client.presign_put` | `client.presignPut` |
| Publish an upload | `client.complete_upload` | `client.CompleteUpload` | `client.complete_upload` | `client.completeUpload` |
| Give an upload up | `client.abort_upload` | `client.AbortUpload` | `client.abort_upload` | `client.abortUpload` |
| What became of a write | `client.transfer_status` | `client.TransferStatus` | `client.transfer_status` | `client.transferStatus` |

## Insight and upkeep

| | Rust | Go | Python | Node, NestJS |
|---|---|---|---|---|
| Counters | `client.usage` | `client.Usage` | `client.usage` | `client.usage` |
| State of the providers | `client.health` | `client.Health` | `client.health` | `client.health` |
| Where a write would go | `client.explain_write` | `client.ExplainWrite` | `client.explain_write` | `client.explainWrite` |
| Where a read would go | `client.explain_read` | `client.ExplainRead` | `client.explain_read` | `client.explainRead` |
| Versions and features | `client.inspect` | `client.Inspect` | `client.inspect` | `client.inspect` |
| Maintenance | `client.run_maintenance` | `client.RunMaintenance` | `client.run_maintenance` | `client.runMaintenance` |
| Only delete what is due | `client.cleanup` | `client.Cleanup` | `client.cleanup` | `client.cleanup` |
| Code of an error | `error.code` | `errors.Is` with `ErrNotFound` and others | `error.code` | `error.code` |
| Original error, may hold secrets | `error.native` | `err.Native` | `error.native_error` | `error.nativeError` |

## Extensions

| | Rust | Go | Python | Node, NestJS |
|---|---|---|---|---|
| **Versions** | `client.versions()` | `client.Versions()` | `client.versions` | `client.versions` |
| Turn on, suspend | `enable`, `suspend` | `Enable`, `Suspend` | `enable`, `suspend` | `enable`, `suspend` |
| List, describe, read | `list`, `head`, `get` | `List`, `Head`, `Get` | `list`, `head`, `get` | `list`, `get` |
| Restore, delete, purge | `restore`, `delete`, `purge` | `Restore`, `Delete`, `Purge` | `restore`, `delete`, `purge` | `restore`, `delete`, `purge` |
| **Retention** | `client.versions()` | `client.Retention()` | `client.retention` | `client.retention` |
| Set, hold | `set_retention`, `set_legal_hold` | `Set`, `SetLegalHold` | `set`, `set_legal_hold` | `set`, `setLegalHold` |
| **Copies at several providers** | `client.replicas()` | `client.Replicas()` | `client.replicas` | `client.replicas` |
| List, make missing ones now | `list`, `replicate` | `List`, `Replicate` | `list`, `replicate` | `list`, `replicate` |
| Repair, see below | `repair` | `Repair` | `repair` | `repair` |
| For all objects, remove extra ones | `backfill`, `trim` | `Backfill`, `Trim` | `backfill`, `trim` | `backfill`, `trim` |
| **Check stored bytes** | `client.scrub()` | `client.Scrub()` | `client.scrub` | `client.scrub` |
| One object, some at random | `verify`, `sample` | `Verify`, `Sample` | `verify`, `sample` | `verify`, `sample` |
| The next ones now, all as a job | `run`, `start` | `Run`, `Start` | `run`, `start` | `scrub`, a job that also does its first steps |
| **Multipart** | `client.uploads()` | `client.Multipart()` | `client.multipart` | `client.multipart` |
| Begin, resume | `begin`, `resume` | `Begin`, `Resume` | `begin`, `resume` | `begin`, `resume` |
| Sign, send, copy a part | `sign_part`, `upload_part`, `copy_part` | `SignPart`, `UploadPart`, `CopyPart` | `sign_part`, `upload_part`, `copy_part` | `signPart`, `uploadPart`, `copyPart` |
| List, complete, abort | `list_parts`, `complete`, `abort` | `ListParts`, `Complete`, `Abort` | `list_parts`, `complete`, `abort` | `listParts`, `complete`, `abort` |
| **Encryption** | `client.encryption()` | `client.Transforms()` | `client.transforms` | `client.transforms` |
| Wrap with the current key | `rewrap` | `Rewrap` | `rewrap` | `rewrap` |
| **Cache** | `config.cache`, `client.cache_stats`, `client.clear_cache` | `NewCache` | `client.cache`, `stats`, `clear` | field `cache` of the configuration |
| **Lifecycle** | `client.lifecycle()` | `client.Lifecycle()` | `client.lifecycle` | `client.lifecycle` |
| Plan, apply | `plan`, `apply` | `Plan`, `Apply` | `plan`, `apply` | `plan`, `apply` |
| As a job | `start` | `Start` | `start` | `apply` |
| **Empty a provider** | `client.drain()` | `client.Drain()` | `client.drain` | `client.drain` |
| Plan, step, verify, detach | `plan`, `step`, `verify`, `detach` | `Plan`, `Step`, `Verify`, `Detach` | `plan`, `step`, `verify`, `detach` | `plan`, `step`, `verify`, `detach` |
| Pause, resume | `pause`, `resume` | `Pause`, `Resume` | `pause`, `resume` | `pause`, `resume` |
| **Import from a bucket** | `client.imports()` | `client.Imports()` | `client.imports` | `client.imports` |
| Look, record, copy | `scan`, `adopt`, `import_copy` | `Scan`, `Adopt`, `Copy` | `scan`, `adopt`, `import_copy` | `scan`, `adopt`, `importCopy` |
| A prefix as a job | `start` | `Start` | `start` | `importPrefix` |
| **Export and sync** | `client.portability()` | `client.Portability()` | `client.portability` | `client.portability` |
| Export, import | `export_objects`, `import_objects` | `Export`, `Import` | `export_objects`, `import_objects` | `exportObjects`, `importObjects` |
| Sync from another client | `sync_one_way` | `SyncFrom` | `sync_one_way` | `syncOneWay` |
| **Backup** | `client.backups()` | `client.Catalog()` | `client.catalog` | `client.catalog` |
| Make, restore, verify | `create`, `restore`, `verify` | `Backup`, `Restore`, `VerifyRestore` | `backup`, `restore`, `verify_restore` | `backup`, `restore`, `verifyRestore` |
| Read without the database | `Recovery::open` | `OpenRecovery` | `open_recovery` | `openRecovery` |
| **Move the database** | `client.relocation()` | `client.Catalog()` | `client.catalog` | functions of the package |
| There, back | `transfer`, `rollback` | `TransferDatabase`, `RollbackTransfer` | `transfer_database`, `rollback_transfer` | `transferDatabase`, `rollbackTransfer` |
| **Events** | `client.outbox()` | `client.Outbox()` | `client.outbox` | `client.outbox` |
| Turn on, take, confirm | `enable`, `claim`, `ack` | `Enable`, `Claim`, `Ack` | `enable`, `claim`, `ack` | `enable`, `claim`, `ack` |
| Later, stuck ones, again | `reschedule`, `dead_letters`, `replay` | `Reschedule`, `DeadLetters`, `Replay` | `reschedule`, `dead_letters`, `replay` | `reschedule`, `deadLetters`, `replay` |
| **Audit** | `client.audit()` | `client.Audit()` | `client.audit` | `client.audit` |
| Turn on, list, verify | `enable`, `list`, `verify_chain` | `Enable`, `List`, `VerifyChain` | `enable`, `list`, `verify_chain` | `enable`, `list`, `verifyChain` |
| **Metrics** | `client.metrics()` | `client.Metrics()` | `client.metrics` | `client.metrics` |
| Start, stop, read | `start`, `stop`, `snapshot` | `Start`, `Stop`, `Snapshot` | `start`, `stop`, `snapshot` | `start`, `stop`, `snapshot` |
| **Jobs** | `client.jobs()` | `client.Jobs()` | `client.jobs` | `client.jobs` |
| Look, run now | `list`, `get`, `run` | `List`, `Get`, `Run` | `list`, `get`, `run` | `list`, `get`, `run` |
| Steer | `pause`, `resume`, `retry`, `cancel` | `Pause`, `Resume`, `Retry`, `Cancel` | `pause`, `resume`, `retry`, `cancel` | `pause`, `resume`, `retry`, `cancel` |
| **Settings of a bucket** | `client.admin()` | `client.Admin()` | `client.admin` | `client.admin` |
| Look, create, delete | `inspect_bucket`, `create_bucket`, `delete_empty_bucket` | `InspectBucket`, `CreateBucket`, `DeleteEmptyBucket` | `inspect_bucket`, `create_bucket`, `delete_empty_bucket` | `inspectBucket`, `createBucket`, `deleteEmptyBucket` |
| CORS, versions, expiry | `set_cors`, `set_versioning`, `expire_staging` | `SetCORS`, `SetVersioning`, `ExpireStaging` | `set_cors`, `set_versioning`, `expire_staging` | `setCors`, `setVersioning`, `expireStaging` |
| **Signed webhooks** | `webhook::sign`, `webhook::verify` | `webhook.Sign`, `webhook.Verify` | `bucketweave.webhook`: `sign`, `verify` | `signWebhook`, `verifyWebhook` |

## NestJS

`bucketweave-nestjs` adds no behavior of its own. It exports everything of `bucketweave`, and:

| | |
|---|---|
| `BucketWeaveModule.forRoot`, `BucketWeaveModule.forRootAsync` | Open the client when the application starts, and close it at the end |
| `BucketWeaveService` | The client without a name, for injection |
| `InjectBucketWeave`, `getBucketWeaveToken` | Clients with names |
| `BucketWeaveExceptionFilter` | HTTP status and code for an error |

## Where the languages differ

What is stored and which error code you get is the same. The following is not:

| | |
|---|---|
| Repair | In Rust, Go and Python `repair` works on the repair jobs that are stored already. In Node `repair(key)` makes and runs the job of one object |
| Bodies that can be sent again | Rust: `Bytes`, `Body::factory`. Go: `Bytes`, `File`, `Reopen`. Python: `bytes`, or a function. Node: `Uint8Array`, `Blob`, or a function. Streams that can be read once are accepted everywhere, and are not repeated |
| Cancelling | Rust: drop the future. Go: the context. Python: `timeout_ms`, and with `AsyncClient` the task. Node: `signal` |
| `migrate` with names of extensions | Go and Node also turn them on for the namespace. Python only creates the tables. Rust takes them from `Config::feature` and turns them on when a client opens |
| Verifying a restore | How many copies one call looks at by default, and the form of the `cursor`. Finish a walk in the language that began it |
| Question about many keys | The `authorizer` gets `prefix`, also when it is empty. In Go an empty string cannot be told from an absent one, so `Access.Bulk` is true |
| Principal of a recovery reader | As for a client: `for_principal` in Rust, the context in Go, the option `principal` in Python and Node |
| `reload` in Rust | Takes providers, policy, limits, retries and times. The callbacks, the clock and the authorizer stay those of `Client::open` |
| Numbers | Rust, Go and Python have 64-bit integers. Node uses `number` for sizes, and `bigint` for counters |
| Results as JSON | Tickets, links, receipts, decisions, usage and events have one form in all languages, the one below. Rust: `serde`. Go: `encoding/json`. Python: `to_dict()`. Node: `JSON.stringify`. The fields in the language itself keep their native types, such as `time.Time` in Go |
| Optional parts | Rust: features of the crate. Go: packages `bwpostgres`, `bwmysql`, `bwazblob`, `bwgcs`, `bwfs`, `bwzstd`. Python: extras. Node: peer dependencies |

## Data in files

The JSON schemas in `schema/` describe what engines exchange or hand to other programs: a ticket, a receipt, a decision, the answer of `usage`, an event, an error, the lines of a snapshot, and a configuration file of your own. Counts of bytes, revisions and money are decimal strings there, because not every JSON reader has 64-bit integers. Times are numbers of milliseconds. There are no other members than those of the schema.
