# BucketWeave contract v1 (normative)

Four native engines (Rust, Go, Python, Node) share one database and must behave identically. Where this file states an algorithm, table, string or number, implement exactly that. Fixtures in this folder are the executable form; if prose and fixture disagree, stop and report it, do not pick one.

`contractVersion = 1`. `schemaVersion = 1`.

## 1. Vocabulary

| Term | Meaning |
|---|---|
| Logical key | The application's name for an object, scoped by namespace |
| Generation | One immutable content version. 128 random bits, 32 lowercase hex |
| Copy | One physical object holding a generation on one target |
| Target | One provider entry: driver + endpoint + region + bucket + managed prefix |
| Transfer | A durable intent for bytes that may exist upstream: write, ticket, multipart, cleanup |
| Reservation | Usage rows held for a transfer until it settles |
| Billing group | A set of targets sharing one vendor allowance. Spans namespaces |
| Domain | An independent failure domain label. Default: the provider id |
| Policy revision | Identifier of the placement policy a decision was made under |

## 2. Identifiers and encodings

- Namespace: `^[a-z0-9][a-z0-9._-]{0,62}$`. Provider id, pool, billing group, domain: `^[a-z0-9][a-z0-9_-]{0,62}$`. Bucket: 1 to 255 bytes of UTF-8 without U+0000 to U+0020, U+007F and `/`, and not `.` or `..`, which a URL would resolve; everything else is the provider's to decide.
- Logical key: 1 to 1024 bytes of valid UTF-8; no U+0000, no U+10FFFF, no lone surrogates. Anything else (case, spaces, `..`, `//`, leading `/`, unnormalised Unicode) is kept exactly. No normalisation. Never used in a file path or an upstream name.
- Ordering of keys is by UTF-8 bytes, always done by the database.
- Ids (generation, transfer, job, event): 16 bytes from the OS CSPRNG as 32 lowercase hex.
- Physical key: published `{managedPrefix}/g/{generation}`, staging `{managedPrefix}/s/{transferId}`. `managedPrefix` defaults to `bw1`, pattern `^[A-Za-z0-9][A-Za-z0-9._/-]{0,127}$`, no `//`, no trailing `/`, no `.` or `..` segment.
  A write that is retried on another target, or restarted, gets a NEW generation. No physical key is ever written by two attempts, except in-place retries of the same bytes within one attempt.
- Timestamps: integer milliseconds since the Unix epoch, UTC. In portable JSON they are JSON numbers.
- In portable JSON every byte count, revision, usage counter and money amount is a decimal string. Small item counts (`requiredCopies`, `deferred` of a decision, `attempt`, `limit`, counts of a listing or a maintenance run) are JSON numbers. Stored forms (receipt, charges, policy document, transform, job fields, snapshot) keep what is said where they are defined. Money is integer nano-USD. Everything a client of the application may be handed as JSON (ticket, part ticket, signed download, receipt, decision, usage, event) serialises in this form, with the names of this contract, times as numbers of milliseconds, and no other members; the native types of a language may differ. Fixtures: `vectors/portable-forms.json`.
- Canonical JSON: keys sorted by UTF-8 bytes, no whitespace, `"` `\` and U+0000 to U+001F escaped (`\b \f \n \r \t`, else `\u00xx` lowercase), everything else literal UTF-8 (also U+007F, U+2028, `<`), array order kept, integers as plain digits, no floats, absent fields omitted rather than null. `/` is not escaped.
- Hashes are lowercase hex SHA-256 unless stated.
- Target fingerprint: `sha256("bwfp1\n" + driver + "\n" + endpoint + "\n" + region + "\n" + bucket + "\n" + managedPrefix)`. `driver` is `s3`, `azblob`, `gcs` or `fs`. `endpoint` is normalised: scheme and host lowercase, default port (80/443) removed, trailing slashes removed, path kept. This works on the text: nothing is decoded or re-encoded. An endpoint without a scheme, or with a query, fragment or user info, is `INVALID_CONFIG`. For `fs` it is `file://` plus the absolute root directory. Endpoint and region are the effective ones, after the preset's template and default; an absent region or bucket is the empty string. Credentials, addressing style, id and preset are not part of it.
- Place: the bucket of a target without its managed prefix, `sha256("bwpl1\n" + driver + "\n" + endpoint + "\n" + bucket)`, each value as in the fingerprint. The region is left out as in the rule on nested prefixes (§3): many stores ignore it, and two spellings must not make two places. Fixtures: `vectors/fingerprints.json`.
- Policy revision: the caller's `policyRevision` (1 to 128 printable ASCII characters) if given, else `"p" + first 12 hex of sha256(canonicalJson(policy))` with `policy = {"strategy","pool","overwrite","copies","minWrites","quotaMode","rules"?,"providers":[{"id","fp","mode","priority","weight","group","domain","limits","labels"?,"costs"?}]}`; `providers` and `rules` (§8.1) in config order; `rules`, `labels` and `costs` left out when absent or empty; numbers as decimal strings, `limits` as in §4 sorted by (metric, window). A `disabled` entry is only `{"id","mode"}`. A custom strategy is named `custom`.

## 3. Configuration

Client: `namespace` (required), `providers` (required, at least 1), `strategy` = `priority`, `pool` = `default`, `overwrite` = `pinned` | `relocate`, `copies` = 1, `minWrites` = 1, `allowDeferred` = false, `rules` = none (§8.1), `quotaMode` = `conservative` | `strict`, `policyRevision`, `database` (nothing: SQLite file `./.bucketweave/routes.sqlite3`; `path`; `url`; or a caller-owned handle), `migrations` = `auto` | `validate` | `manual`, `retry`, `timeouts`, `ticketTtl` = 300 s, `maxTtl` = 604800 s, `authorizer`, `contentPolicy`, `onEvent`, `clock`, `random`, `adoptPolicy` = false, `allowEphemeral` = false (needed for `:memory:`).

Provider: `id`, `preset` (required unless `driver` is given), `endpoint`, `region`, `accountId`, `bucket`, credentials (static, with session token and expiry, or a callback returning them), `managedPrefix`, `pathStyle`, `mode` = `active` | `read-only` | `cordoned` | `disabled`, `priority` (default: config ordinal), `weight` = 1 (1 to 100), `billingGroup` (default: provider id), `domain`, `limits` (replaces the preset's limits), `externalUsage` (map metric to amount added to what is counted), `maxObjectBytes`, `maxPutBytes` (largest single PUT or CopyObject), `capabilities` (overrides), `labels` (string map, for policy rules), `costs`, `allowInsecure` = false (required for `http:`), `tls`.

Rules:
- A missing, empty, unknown or malformed field is `INVALID_CONFIG` naming the field path and never its value.
- The drivers `fs`, `azblob` and `gcs` have no preset: `driver` and `endpoint` are required. `bucket` is the container or bucket, and absent for `fs`. The two S3 credential fields hold account and key for `azblob`, service account e-mail and PEM key for `gcs`; `fs` has none.
- A preset whose `region.rule` is `fixed` accepts only its default region; another one is `INVALID_CONFIG` for `region`.
- An entry whose `mode` is `disabled` is not validated beyond `id`, and is never contacted. It keeps its place in the base order (§8.2): its `priority` counts when it is an integer, else its ordinal; everything else beyond `id` is ignored.
- A credentials callback is asked by one caller at a time per provider entry; whoever comes meanwhile waits for that answer. The answer is used until 60 s before its expiry, without an expiry for 5 min.
- One limit per (metric, window) in a `limits` list. All enabled providers of one billing group have the same `limits` and `externalUsage`: they describe the group.
- Ids unique. Two targets with the same fingerprint are `INVALID_CONFIG` (aliases). Two targets on the same driver+endpoint+bucket whose managed prefixes are equal or nested are `INVALID_CONFIG`.
- `1 <= minWrites <= copies <= 5` and, when `copies` > 1, at least `copies` distinct domains among `active` providers, else `INVALID_CONFIG`.
- Opening with only read-only providers succeeds; writes then fail with `NO_ELIGIBLE_PROVIDER`.
- Calls on a closed client fail with `CLOSED`.
- Open does no provider I/O. It opens the database, migrates or validates, checks §5.4.
- `reload(config)` builds and validates the whole new snapshot, then swaps. On error the old one stays. Changing `namespace` or `database`, or an id whose fingerprint differs from the running or recorded one, is `CONFIG_CONFLICT`. Every operation keeps the snapshot it started with, but `mode` and limits are read again at publication.

## 4. Limits, metrics, windows

`limits`: list of `{metric, window, max, warnPercent?}`; `max` integer.

Metrics: `bytes`, `objects` (occupancy, only window `none`); `class_a`, `class_b`, `class_c`, `class_d`, `requests`, `ingress`, `egress`.

Windows and their stored id at UTC instant t:

| Window | Stored window id |
|---|---|
| `none` | `` (empty string). Never resets |
| `month` | `m:YYYY-MM` |
| `day` | `d:YYYY-MM-DD` |
| `cycle:N` (1 to 28) | `c:YYYY-MM-DD`, the date the current cycle began on day N |
| `rolling:N` (1 to 90) | rows `d:YYYY-MM-DD`; used = sum of the last N days including today |

A provider's catalog entry maps each adapter operation (`put`, `get`, `head`, `delete`, `copy`, `list`, `multipart_begin`, `multipart_part`, `multipart_complete`, `multipart_abort`) to a request metric, or to nothing when free. When a limit on `requests` exists every operation also counts there.

`bytes` and `objects` are always recorded. Other metrics are recorded only when the target's group has a limit on them; a read then costs one SQL update, otherwise none.

A window ends at the start of the next month, day or cycle; `rolling:N` at the next UTC midnight.

used = committed + reserved + externalUsage. available = max − used, floored at 0. Several limits on one metric: the smallest available counts. No limit on `bytes`: available is unknown (absent in JSON), and never treated as infinite when ranking. `strict` quota mode excludes a target with unknown `bytes` availability (`UNKNOWN_LIMIT`).

Rows of windows that ended are kept for 400 days and then pruned.

### Bounds

A usage counter is a signed 64-bit column that all tenants of a billing group share. It must never overflow: Postgres and MySQL then fail every write of the group, and SQLite silently goes on in floating point.

1. A size of an object or part that is declared, or that a provider reports for an object to adopt or import, and each bound of a range, is at most 2^50 (1 PiB). More is `INVALID_ARGUMENT`, for a declared value before any SQL.
2. `max`, `externalUsage`, `maxObjectBytes` and `maxPutBytes` are 0 to 2^62, else `INVALID_CONFIG`.
3. The first rule is not enough: without a `bytes` limit, 4096 open tickets of 2^50 reserve 2^63. So `committed + reserved` of `bytes` never goes over 2^62, with or without a limit. Everything that reserves or charges a declared or reported size (admission, a new final key, adoption, jobs, restoring a snapshot) compares, with the gate held, the counter plus all the operation adds to that group. A target over it is excluded with `INSUFFICIENT_STORAGE`. Any other metric is reserved only under a limit, whose `max` bounds it in the same way.
4. What is added without that comparison is what was really sent, and settlement only moves amounts from one column to the other. The 2^62 that are left cannot be used up by real traffic.
5. A sum over several values (the rows of `rolling:N`, both columns, `externalUsage`, the charge) can still pass 2^63. It is computed in the engine, not in SQL, in wider integers or stopping at 2^63 - 1; as no `max` is over 2^62 both give the same verdict. Products (§8.2, §8.4, `warnPercent`) need wider integers.

This excludes overflow, not a full group: 2048 open tickets of 2^50 fill a group without a limit, as a few smaller ones fill a group with one, until they expired and maintenance settled them. An application that passes on sizes it was told by strangers sets `maxObjectBytes` or checks them. Fixtures: `vectors/bounds.json`.

### Charges reserved per target

S = physical size (after transforms; upper bound if not yet known).

| Mode | bytes | objects | operations |
|---|---|---|---|
| stream put | S | 1 | 2 × put, 1 × head |
| direct ticket | 2S | 2 | 1 × put, 2 × head, 1 × copy |
| multipart | S | 1 | begin, max(1, ceil(S/partSize)) × part, complete, 1 × head |
| native copy | S | 1 | 1 × copy, 1 × head |
| streamed copy | S | 1 | as stream put; source: 1 × get and S egress |

`ingress` S for modes that upload. One charge row per (scope, metric, stored window id): limits that share a stored id, such as `day` and `rolling:7`, are charged once. Rows with amount 0 are left out. Settlement moves bytes and objects from reserved to committed exactly, and commits the operations actually sent (never fewer than were sent, even on timeout). Every request sent beyond the reservation is added when settling. Signing records nothing, because nothing was sent; the operations reserved for a ticket settle at completion, abort or expiry, and its PUT then counts as sent, since nobody can tell. Bytes of failed, uncertain, staged, superseded and deleted copies stay committed until their physical deletion is confirmed.

## 5. Persistence

### 5.1 Dialect rules

DDL is in `schema/{sqlite,postgres,mysql}/*.sql`. Same tables and columns in all dialects. Integers are 64-bit. Namespace and key columns compare as raw bytes: SQLite `TEXT` (BINARY), Postgres `TEXT COLLATE "C"`, MySQL `VARBINARY`. MySQL tables are InnoDB, `utf8mb4` with `utf8mb4_0900_bin`. MySQL returns `VARBINARY` as bytes: decode as UTF-8.

SQLite: `journal_mode=WAL`, `synchronous=FULL`, `busy_timeout=5000`, `foreign_keys=ON`; write transactions use `BEGIN IMMEDIATE`. Several first opens at once can fail while the file is switched to WAL, because `busy_timeout` does not cover that lock: retry the switch within the same 5 s. While opening, busy, locked, 2314 (IOERR_RDLOCK) and 5898 (IOERR_DELETE_NOENT) are retried within that time too: another process that closes the last connection removes the WAL file. The directory is created with mode 0700 and the file with 0600. Never apply pragmas other than `busy_timeout` to a caller-owned handle. A file on a network file system is refused, `INVALID_CONFIG` for `database.path`, because its locks do not hold between hosts. On Linux: resolve symbolic links in the path (in its nearest existing parent), take from `/proc/self/mountinfo` the longest mount point that is the path or a parent of it by whole segments (the last line among equal ones; `\040` and the other octal escapes decoded), and refuse the types `nfs nfs4 cifs smb3 smbfs ceph lustre gpfs beegfs afs glusterfs fuse.glusterfs fuse.sshfs fuse.s3fs fuse.rclone fuse.gcsfuse`. On `tmpfs`, `ramfs` and `overlay`, `inspect()` lists `EPHEMERAL_STORAGE` in `warnings`. Other systems, an unreadable mountinfo and a caller-owned handle are not checked; the docs say so. Fixtures: `vectors/sqlite-filesystems.json`. Postgres and MySQL write transactions use READ COMMITTED. Deadlock, serialization failure and lock timeout: repeat the whole transaction, at most 5 attempts in total, with full jitter from 10 ms, cap 200 ms. After that `CATALOG_UNAVAILABLE`. All waits are bounded.

If `COMMIT` itself fails with a lost connection the outcome is unknown: read the transfer row again on a new connection and decide from its state. If the database stays away after the evidence was stored (`verifying`), nobody knows whether the publication happened or will be finished by recovery: `UNCERTAIN` with the operation id, not `CATALOG_UNAVAILABLE`. The same holds for every other refusal by the catalog after that point, such as `meta:fence` or a feature this build cannot handle, because recovery may still publish. A publication that is found published after a lost answer does everything a normal one does afterwards: events and inline cleanup.

A call that is cancelled, at whatever point, never gives a connection back to its pool with an open transaction or an unread answer: the transaction is rolled back or the connection is closed. This matters most for a pool that belongs to the caller.

### 5.2 Tables

Core (`0001_core`): `bucketweave_migrations`, `bucketweave_routes`, `bucketweave_transfers`, `bucketweave_usage`, `bucketweave_cursors`.
Feature migrations, applied when a feature is first activated: `0002_versions`, `0003_replicas`, `0004_parts`, `0005_jobs`, `0006_outbox`, `0007_audit`. Their columns, and the meaning of every column, are in `schema/tables.json`. (Transforms, lifecycle, retention need no table of their own: transforms use `routes.transform`; retention lives in `versions`.) They may be applied in any order.

`bucketweave_migrations`: `id` PK, `checksum`, `applied_at`, `min_reader`, `min_writer`.

`bucketweave_routes` PK (`namespace`, `logical_key`):
`state` `live`|`deleted`; `revision` (starts at 1, +1 on every publish, delete, metadata or location change); `generation`; `provider_id`; `target_fp`; `physical_key`; `provider_version`?; `ownership` `managed`|`external` (adopted, §16: bytes never deleted); `size` (logical); `stored_size`; `sha256`? (logical bytes); `etag`?; `content_type`; `metadata` (canonical JSON of user metadata, `{}`); `tags` (canonical JSON, `{}`); `transform`? (§12); `copies` (healthy copies, 1 without the replicas feature); `policy_revision`; `created_at` (when the key became live: an overwrite keeps it, a put after a tombstone sets it anew); `updated_at` (changes with every revision). A SHA-256 learned later by scrub is stored without a new revision. A tombstone keeps the row with its last placement columns, `policy_revision` among them, emptied (`''`/0) and state `deleted`. Indexes on (`target_fp`,`physical_key`), (`state`,`updated_at`).

`bucketweave_transfers` PK `id`:
`namespace`, `logical_key`, `kind` `put`|`direct`|`multipart`|`copy`|`cleanup`, `state` (§6), `generation`, `base_revision` (0 when no route existed), `provider_id`, `target_fp`, `physical_key`, `staging_key`?, `provider_version`?, `remote_upload_id`?, `part_size`? (multipart), `size`, `stored_size`, `sha256`?, `etag`?, `content_type` (empty in a cleanup row), `metadata`, `tags`, `transform`?, `caller_scope`? (SHA-256 of the UTF-8 bytes of the `callerScope` string), `idem_key`?, `idem_fp`?, `charges` (canonical JSON `[{"amount","metric","scope","window"}]`, sorted by scope, metric, window), `attempt`, `lease_owner`?, `lease_until`, `fence`, `expires_at`?, `next_at`, `final_after`?, `last_error`? (a stable code, never a message), `result`? (receipt, below), `policy_revision`, `created_at`, `updated_at`.
`charges` is what the row itself still holds. A terminal or `retryable` row has `[]`: the route, the versions and replicas rows or a cleanup row describe what became of it.
Receipt: canonical JSON `{"contentType","copies","deferred","etag"?,"generation","key","operationId","providerId","revision","sha256"?,"size","storedSize"}`. `copies` (written now), `deferred`, `revision` and the sizes are decimal strings; without replicas `copies` is `"1"` and `deferred` `"0"`. `replayed` is added when a receipt is returned again, never stored.
Unique (`namespace`, `idem_key`). Indexes on (`state`,`next_at`), (`namespace`,`logical_key`), (`target_fp`,`state`).

`bucketweave_usage` PK (`scope`, `metric`, `window_id`): `reserved`, `committed`, `updated_at`. `scope` is the billing group. The row (`scope`, `gate`, ``) is the group's admission lock.

`bucketweave_cursors` PK (`namespace`, `name`): `value`, `revision`, `updated_at`. Names: `rr:{pool}`, `wrr:{pool}`, `adaptive:{pool}`, `meta:features`, `meta:target:{providerId}` (value = fingerprint), `meta:scope:{target_fp}` (value = billing group), `meta:audit` (`{seq}:{hash}` of the last audit row), `meta:versions` (`enabled`|`suspended`). Namespace `` (empty) holds `breaker:{fp}:write`, `meta:group:{billingGroup}`, `meta:place:{target_fp}` (value = place, §2) and `meta:fence` (present while writes are paused, §16; they fail with `CATALOG_UNAVAILABLE`), `meta:cutover`, `meta:copy`. `meta:restored` lies in the restored namespace, or in namespace `` when the whole database was restored (`EXTENSIONS.md`); physical deletion does not run while either exists.

### 5.3 Migrations

`schema/manifest.json` lists for each migration: id, per-dialect file and SHA-256 (of the exact file bytes), `minReader`, `minWriter`. Statements are separated by a line holding only `--;;`. All DDL is `IF NOT EXISTS` (indexes on MySQL are declared inside `CREATE TABLE`), so an interrupted nontransactional DDL run is safe to repeat; the migration row is inserted last.

Serialize initialisers: SQLite `BEGIN IMMEDIATE`; Postgres `pg_advisory_xact_lock(4850183309572137)`; MySQL `GET_LOCK('bucketweave_migrate', 30)` on one connection, released afterwards. Re-read the applied rows after taking the lock. On Postgres look for the migrations table in `pg_class`, in a new statement after the lock is held: `to_regclass` may still answer from before the wait. Two processes that open an empty database at once must both succeed.

The recorded checksum must equal the manifest checksum for the same dialect, else `SCHEMA` ("checksum drift"). An applied id unknown to this engine with `min_writer` > 1 blocks writes; with `min_reader` > 1 blocks reads. `validate` runs no DDL and fails with `SCHEMA` when a needed migration is absent. `manual` is `validate` plus an explicit `migrate()`.

### 5.4 Checks at open

Lock order: the cursor rows of steps 1 to 3 are inserted or locked one at a time, sorted by the bytes of the namespace, then of the name; never several in one statement, whose order the database chooses. So namespace `` comes first, and there `meta:group:*`, then `meta:place:*`; then `meta:features` when a feature is added, `meta:scope:*`, `meta:target:*`. Whoever locks several of these rows for another reason, as `detach` does, keeps the same order. Fixtures: `vectors/open-locks.json`.

1. For each non-disabled provider: insert or compare `meta:target:{id}`; a different fingerprint is `CONFIG_CONFLICT`. This stops silent remapping across restarts. Also insert or compare `meta:scope:{target_fp}` = billing group. A different group is taken over only while nothing in this namespace refers to the target (live route, version, replica, open transfer, `pending` cleanup row); otherwise `CONFIG_CONFLICT`, also with `adoptPolicy`. Also insert `meta:place:{target_fp}` in namespace `` if it is absent. Nothing removes that row, `detach` neither: import needs it (`EXTENSIONS.md` section 11).
2. For each billing group: `meta:group:{group}` = `sha256(canonicalJson(limits))`, in the form and order of the policy document (§2). Different and `adoptPolicy` false: `POLICY_CONFLICT`. With `adoptPolicy`: overwrite.
3. `meta:features` is a comma-separated sorted list. A feature this build cannot handle blocks writes; `transforms` blocks reads of transformed objects too (`UNSUPPORTED`). Enabling a feature runs its migration and adds its name in one step. Features are read at open, so that denials and `admin` calls are audited from the first call on. Admission reads this row and `meta:fence` again in its transaction, after its locks are held.
4. Measure the clock offset to a server database (one query; on MySQL `TIMESTAMPDIFF(MICROSECOND, '1970-01-01', UTC_TIMESTAMP(6)) DIV 1000`, nothing that depends on the time zone of the session): `now = local clock + offset`, refreshed at each maintenance run. An injected clock is used as it is.

## 6. Transfer states

`planned` exists in memory only. Stored states:

| State | Meaning | Next |
|---|---|---|
| `reserved` | Admitted, no byte sent | `transmitting`, `issued`, `aborted`, `retryable` |
| `transmitting` | Bytes may be upstream | `verifying`, `uncertain`, `retryable`, `aborted` |
| `issued` | A ticket or multipart session is out | `verifying`, `expired`, `aborted`, `rejected` |
| `verifying` | Upstream acknowledged, evidence stored (etag, version, sha256, size) | `committed`, `superseded`, `rejected`, `uncertain`, `aborted`, `issued` (direct only, §11.5) |
| `uncertain` | Outcome upstream unknown | `verifying`, `retryable`, `aborted` |
| `retryable` | Attempt failed cleanly, operation may go on | `reserved`, `aborted` |
| `committed` | Published. Terminal | |
| `superseded` | Revision guard failed. Terminal | |
| `rejected` | Validation or policy refused. Terminal | |
| `expired`, `aborted` | Terminal | |
| `pending` | `cleanup` rows only: bytes to delete | `done` |
| `done` | Deletion confirmed. Terminal | |

Every change is `UPDATE ... WHERE id = ? AND state = ? AND fence = ?`; 0 rows changed means someone else moved it: read again. Only the lease owner may move a row in `reserved`, `transmitting`, `verifying`, `uncertain`, `retryable`; whoever takes over an expired lease adds 1 to `fence`. `issued`, `retryable` and `pending` rows at rest have no lease: `complete`, `abort`, a retry or maintenance takes one.

The fence alone does not guard the taking, because a first lease does not raise it. Every statement that takes a lease, on any table, therefore also compares the owner: `... WHERE id = ? AND state = ? AND fence = ? AND COALESCE(lease_owner, '') = <owner as read, '' for null>`, and when that owner is not empty `AND lease_until <= now`. It sets `lease_owner`, `lease_until`, and `fence + 1` when that owner was not empty. 0 rows changed: someone else has it. A lease owner is a new random id for every operation and every maintenance item, never one per client or process. Giving a lease back sets `lease_owner` null and `lease_until` 0 and leaves the fence. A public status `cleanup-pending` is derived: terminal and a `pending` cleanup row exists for the same generation or staging key.

An operation is one transfer row. When a physical identity (generation and target) is abandoned, in one transaction: the operations it sent are committed, the bytes and objects it may have left upstream move from reserved to committed, the rest of its reservation is released, and a new `cleanup` row takes over that identity. The operation row then gets a new generation, target, physical key, charges and `attempt + 1`, or ends. The charges of a `cleanup` row are only bytes and objects that are already in committed; `done` releases exactly those. `retryable` to `reserved` passes admission again.

Terminal rows are kept 7 days (`idem_key` rows 24 hours at least) and then pruned, tombstones 30 days and never while a non-terminal transfer, a `pending` cleanup row or a `versions` row for the key exists, because its revisions would start again and collide. `pending` rows are never pruned.

## 7. Write path

1. Validate; authorise (§13); normalise the request. Idempotency: `idem_key = sha256(op + "\n" + token)` with `op` the transfer kind (`put`, `direct`, `multipart`, `copy`), `idem_fp = sha256(canonicalJson({"contentType","key","metadata","op","sha256"?,"size","tags"}))` with the defaults filled in (`application/octet-stream`, `{}`, `{}`) and `size` a decimal string. Copy, move and restore look the token up before they read the source. `op` in `idem_key` is `copy` for a copy and a restore, so one token used for both is `IDEMPOTENCY_MISMATCH`, and `move` for a move. Their fingerprint holds only what the caller passed: `{"contentType"?,"key","metadata"?,"metadataDirective","op","source","sourceGeneration"?,"tags"?}` with `op` `copy` or `move`, `key` the destination, `source` the source key, `metadataDirective` `preserve` or `replace`; for a restore `{"key","op":"restore","sourceGeneration"}`. So a repeat replays its receipt after the source changed or, for a move, is gone. Found: other fingerprint, or another caller scope than the row has, `IDEMPOTENCY_MISMATCH`; `committed` return the stored receipt with `replayed: true`; any other terminal state fails again with its `last_error`; live lease `IN_PROGRESS`; expired lease take over as in §9. `presignPut` differs: `issued` without a live lease and not expired returns the same `uploadId`, signed again for the time left (`expires_at` does not move), past `expires_at` it is `EXPIRED`, and `committed` is `CONFLICT` with the operation id. A `verifying` row without a live lease is an upload that has arrived: finish it first (§9), then answer in the same way. Every terminal row but `committed` and `done` has a `last_error`: `EXPIRED` when expired, `CONFLICT` when aborted by the caller.
2. Admission transaction. Lock order, always: `cursors` row of the strategy, then `usage` gate rows by scope, then the route, then transfers. Lock with `SELECT ... FOR UPDATE` (insert-if-absent first); SQLite already holds the write lock. Read usage after the gates are held. Run the pure planner (§8) on what was read. Insert the transfer (`reserved`), add reservations, store the cursor. The lease of a put, `completeUpload` and multipart `complete` is `lease_until = next_at` = operation deadline + 30 s. The operation stops at its deadline, so it cannot publish after a takeover; the fence is checked all the same.
   A route that is `live` with overwrite `pinned`: the only candidate is its current target (with copies > 1: its current targets; if they are fewer than `copies` all targets are candidates, the current ones rank first, and a set without every current one is not accepted). `relocate`: all targets.
   Preconditions `ifAbsent` and `ifRevision` are checked here and again at publication.
3. `transmitting`, then stream with no transaction open, hashing SHA-256 (and MD5 where the capability `etagMd5` holds). Never buffer the whole body. A body that raises, or is shorter or longer than declared, ends the attempt for good: `aborted` (`retryable` with an `idem_key`), a cleanup row if bytes may exist, `last_error` `INTEGRITY` for a wrong length and `REPLAY_REQUIRED` when the body raised; its own exception reaches the caller. A write, or a part, counts as acknowledged only after the source has ended too: a body longer than declared is `INTEGRITY` even when the provider answered before the next chunk came.
4. Verify: byte count equals the declared size; caller's SHA-256 if given; `etagMd5` targets: ETag equals the MD5; other targets: `HEAD` size. Then store evidence, state `verifying`. Run the content policy on the immutable candidate if one is configured. It says no: `rejected`, `CONTENT_REJECTED`. It throws or times out: also not published, `rejected`, `CONTENT_CHECK_FAILED` (retryable, with a new token). The candidate gets a cleanup row. The operation deadline ends the wait for the policy even when the policy ignores its signal; that is `CONTENT_CHECK_FAILED` too.
   A client with a content policy writes the mark `last_error` = `CONTENT_CHECK_FAILED` in the statement that makes a ticket or multipart session `issued`, and for every kind in the statement that stores the evidence; only publication clears it. While a marked row is `issued` or `verifying` no other code is written over the mark: a failure that leaves it there, such as `NOT_UPLOADED`, is only returned. In such a row the mark means that the check is outstanding, not that the operation failed. Only a client that has a policy, and whose policy allowed the candidate, publishes a marked row. A client without one leaves it: it gives the lease back, sets `next_at = now + 10 min`, counts it as `remaining` in a maintenance report, and a call that needs the row fails with `CONTENT_CHECK_FAILED`. The docs say: configure the same policy in every process that completes uploads or runs maintenance. Fixtures: `vectors/content-checks.json`.
5. Publication transaction: lock the route; it must still have `revision = base_revision` (absent counts as 0) or the transfer becomes `superseded` and the call fails with `CONFLICT`. Read the target's `mode` and its group's `bytes` and `objects` limits from the newest snapshot, for a pinned overwrite too: a mode other than `active`, or used over the maximum, makes it `aborted` with a cleanup row, and the call fails with `NO_ELIGIBLE_PROVIDER` and the reason. Write the route, settle charges, insert a `cleanup` row for the previous generation (or keep it, with versions), insert outbox and audit rows if enabled, transfer `committed` with its receipt.
6. After commit: try the physical cleanup once, inline, within the remaining deadline; failure only leaves the row `pending`. Emit events.

A failed or losing writer inserts a cleanup row for its own physical key only.

Stream bodies: known size needed (`LENGTH_REQUIRED` otherwise). A body is replayable when it is bytes, or a factory that reopens it. A consumed one-shot stream cannot be retried: `REPLAY_REQUIRED` with the underlying cause.

## 8. Planner (pure)

`plan(snapshot, request) -> decision`. No I/O, clock or randomness: everything is in the input. Fixtures: `vectors/placement.json`.

### 8.1 Exclusions, in this order; the first that applies is the reason

1. `DISABLED`, `READ_ONLY`, `CORDONED` by mode
2. `NOT_ALLOWED`: excluded by the request's `providers` list, required `labels`, or a policy rule
3. `UNSUPPORTED_CAPABILITY`: lacks one needed by the mode (stream: `put`; direct: `presignPut`, `copyIfMatch`, `head`, and with the driver `gcs` also `signedHeadersEnforced`; multipart: `multipart`)
4. `OBJECT_TOO_LARGE`: S over `maxObjectBytes`, and in every mode but multipart also S over `maxPutBytes`; an unknown maximum excludes nothing
5. `UNHEALTHY`: breaker open for the write class; `THROTTLED`: a retry-after time lies ahead; `SUSPENDED`: upstream quota suspension (an auth failure never suspends)
6. `UNKNOWN_LIMIT`: strict mode only
7. `INSUFFICIENT_STORAGE`: `bytes` or `objects` charge over available
8. `BUDGET_EXHAUSTED`: any other metric over available

Policy rules are `{match:{keyPrefix?, minSize?, maxSize?, contentType?, tags?, operation?}, require:{providers?, labels?}}`. Every matching rule must hold. Sizes are inclusive and logical, the other conditions are equality.

### 8.2 Ranking

Base order everywhere, also the last tie-break: `priority` ascending, config ordinal ascending, id by bytes.

| Strategy | Order of the eligible targets | Reason of the selected |
|---|---|---|
| `priority` | base order | `FIRST_ELIGIBLE` |
| `round-robin` | ring = all non-disabled members in base order; start after the member stored in `rr:{pool}`; skip ineligible; wrap once. Stored member no longer in the ring: start at the first | `ROUND_ROBIN` |
| `weighted` | smooth weighted: for every eligible member `cw += weight`; pick the highest `cw` (ties by base order); `cw -= sum of eligible weights`. State in `wrr:{pool}` as canonical JSON id to decimal string. Members absent from the state start at 0, members gone or disabled are dropped, ineligible members keep theirs unchanged; every member is written. With several copies the subtraction applies to the first selected target. Rest of the ranking: by `cw` after adding | `WEIGHTED` |
| `spread` | ascending `floor((used + charge) * 1000000 / max)` of the `bytes` limit (max 0: 1000000); unknown last | `LEAST_USED` |
| `most-remaining` | descending `available - charge`; unknown last | `MOST_REMAINING` |
| `least-active` | ascending count of leased transfers on the target | `LEAST_ACTIVE` |
| `latency` | ascending `floor(p50Ms * (1000000 + 4 * failPpm) / 1000000)`. A sample is `{p50Ms, failPpm, count, ageMs}` with `ageMs` the age of its tenth newest observation; it is warm with at least 10 observations no older than 300 s. Cold targets take the smallest warm score. All cold: base order | `FASTEST` |
| `cost` | ascending estimated nano-USD (§8.4); unknown last | `CHEAPEST` |
| `free-first` | targets with a known `bytes` limit first (being eligible, the object fits in it), then the others; both groups ordered as `cost` | `FREE_FIRST` |
| `rendezvous` | descending score = max over i in 0..weight-1 of the first 8 bytes, big endian unsigned, of `sha256("bwrh1\n" + namespace + "\n" + key + "\n" + id + "\n" + i)` | `AFFINITY` |
| `adaptive` | descending total = `3C + 3L + 3H + P`; all integers 0 to 1000, floored. C = `(available - charge) * 1000 / max`, unknown 500, max 0: 0. L = warm: `1000 * max(minWarmP50,1) / max(p50,1)`; cold: 500. H = warm: `(1000000 - failPpm) / 1000`; cold: 900. P = `1000 * (n - baseIndex) / n` over the n eligible, `baseIndex` from 0 among them. `minWarmP50` is over the eligible. The target in `adaptive:{pool}` stays first while its total is at least best − 300 | `ADAPTIVE` |

A custom strategy is a function that returns an ordering of the eligible ids; ids that are not eligible are `INVALID_CONFIG`, missing ones are appended in base order. Its reason is `CUSTOM`.

Eligible targets that were not selected have the reason `RANKED_LOWER`. The cursor stored is the first selected target. Cursors (`rr`, `wrr`, `adaptive`) are read for ranking always, but stored only for a new object or with overwrite `relocate`; a pinned overwrite leaves them alone.

### 8.3 Several copies

Search the ranked list depth first for the first set (lexicographic by rank) of `copies` targets with distinct domains whose combined charges fit every shared group. None: with `allowDeferred`, the same search for the largest n with `minWrites <= n < copies`, provided `copies` distinct domains are configured `active`; the missing copies become repair jobs and the decision lists `deferred: copies - n`. Otherwise no selection, and targets that were eligible alone get `NO_INDEPENDENT_SET`.

### 8.4 Cost

`costs`: nano-USD for `storageGbMonth`, `perPut`, `perCopy`, `perHead`, `egressGb`, over `horizonMonths` (default 1). Estimate = `S * storageGbMonth * horizonMonths / 10^9 + operations`, integer division at the end only. `operations` are the counts of the charge table in §4; every upload request (`put`, multipart begin, part, complete) costs `perPut`. `egressGb` takes no part in a write estimate. Bytes inside a free allowance are not discounted. A missing price that the mode needs makes the estimate unknown.

### 8.5 Decision

`{operation, policy, policyRevision, scope: "new-object"|"existing-object", requiredCopies, selected:[ids], deferred?, candidates:[{id, eligible, reason, availableBytes?}], reservationCreated:false}`; `operation` is the transfer kind. `candidates` in base order; `availableBytes` is before the charge, present whenever known. No endpoint, bucket, account or key.

## 9. Failures, retry, recovery

Classes and actions:

| Class | From | Same target | Other target |
|---|---|---|---|
| `connect` | DNS, refused, TLS not at fault, nothing sent | retry | yes |
| `throttled` | 429, 503 SlowDown | after Retry-After | yes if replayable |
| `transient` | other 5xx except 501, 408, `RequestTimeout`, reset or timeout after bytes were sent | reconcile, then retry | after reconciling |
| `quota` | explicit quota codes, 507 | suspend writes | yes, other billing group only |
| `auth` | 401, 403, signature or clock skew, TLS verification | stop | no |
| `invalid` | other 3xx and 4xx; 501 or `NotImplemented` (code `UNSUPPORTED`) | stop | no |
| `missing` | 404 for a recorded copy | flag drift | verified copy only |
| `integrity` | checksum or size mismatch | cleanup, retry if replayable; caller-supplied checksum wrong: stop | verified copy only |

An error code decides before the status, also inside a 200 answer; the code lists are `upstreamCodes` in `errors.json`. `AccessDenied` with `cap exceeded` in its message is `quota` (B2). When the budget is spent the call fails with the `code` of the class in `errors.json` `failureClasses` (exceptions: `failureCodeOverrides`); when the deadline ends and it is known that nothing was published, with `TIMEOUT`.

Budget: 3 upstream write attempts per operation, 2 per target. Order: the same target first, up to its 2 attempts, then the next ranked eligible one (A, A, B). Exception: `throttled` with a Retry-After goes to another eligible target first if the body is replayable, and waits only when there is none. SDK and transport retries are off. Reads: 3 attempts over all copies; the `HEAD` of a reconciliation has 3 of its own. There is a delay only before a retry on the same target, none when changing to another. Delay = random in [0, cap] ms with cap = min(2000, 100 × 2^retryIndex) and retryIndex counting the retries of the whole operation from 0 over all targets, separately for each budget (writes, reads, the `HEAD` of a reconciliation), computed as floor(u × (cap + 1)) with u in [0, 1) from `random`, or Retry-After when longer. If Retry-After exceeds the remaining deadline fail with `THROTTLED` and `retryAfterMs`. Default deadlines: operation 300 s, attempt 60 s without progress, connect 10 s. `CopyObject`, `UploadPartCopy` and `CompleteMultipartUpload` show no progress while they run: only the operation deadline limits them.

Reconcile an unknown PUT: `HEAD` the attempt's own physical key. Size matches, and the MD5 when known: treat as acknowledged. Absent: the attempt failed; a second one on the same target is made in place, with the same generation, key and row, since it writes the same bytes. Different: the identity is abandoned. A transformed body is sent again in place only from memory or a finished temporary file; when its source has to be opened again it gets a new generation and a new data key, because a key and nonce must never seal two contents. Whenever an identity is abandoned to which any PUT had an unknown outcome (class `transient`: no answer, or a 5xx), its cleanup row has `final_after = now + 1 h`, because a late write may still land, also when a later request to it was answered. Until then the operation row keeps that time in `final_after`. `HEAD` fails too, after its 3 attempts: state `uncertain`, call fails with `UNCERTAIN` and the operation id.

Recovery of an expired lease (maintenance, or a retry with the same token): `reserved`, `transmitting` or `uncertain` without evidence: cleanup row, then `retryable` when the row has an `idem_key` (`aborted` after 24 h), else `aborted`. An operation with an `idem_key` whose attempts failed also ends `retryable`. A row that crashed in `reserved` sent nothing: its whole reservation is released and its cleanup row has charges `[]`; a `direct` one needs no cleanup row, since no ticket left the process. `verifying`: evidence is stored, so ask the content policy by the rules of §7.4, since nothing records that it was passed, and finish step 5 of §7. Whoever takes over a crashed completion commits all operations that were reserved for the dead attempt, since nobody can tell which were sent. A retry with the same token then uploads again under `attempt + 1` and the same row.

Breaker per target and class (`read`, `write`, `delete`): opens after 3 consecutive `connect`/`transient` results, 30 s, then one probe. Process-local. The read breaker never blocks the `HEAD` that settles a write or a deletion. Throttling and quota suspensions are separate. Quota suspension is shared through `breaker:{fp}:write` in namespace `` (value = until, ms), one row for each configured target of the billing group. A refusal does not say which metric ran out, and most mean storage, which has no window. So the window counts only when our own counter for a limit of the group has reached its max (used >= max, §4): until the latest end among the windows of those limits. Otherwise, also when only limits without a window are reached, 1 h. The exhausted metric is that of the limit which decides, the first by (metric, window) among equal ones, and `unknown` when no limit is reached. Fixtures: `vectors/quota-suspensions.json`.

## 10. Reads, listing, deletes

- `get`, `head`, `presignGet`, `exists` read the route. No route or tombstone: `NOT_FOUND` (`exists` false). Database failure: `CATALOG_UNAVAILABLE`; never probe providers. Provider id not configured, or disabled: `ROUTE_UNAVAILABLE`. Upstream 404 for a recorded copy: another healthy copy, else `ROUTE_UNAVAILABLE` with cause `missing`. Where `replicas` is active and one `HEAD` confirms the 404 of a `GET`, the copy is marked `missing`; `NoSuchBucket` never marks a copy. A copy that was marked gets a repair job only where `jobs` is active too, because a read never activates a feature. `exists` never turns an error into false.
- `head` answers from the catalog. `verify: true` also asks the provider: the size must be `stored_size`, and the ETag the recorded one if there is one, else `INTEGRITY`; absent is `ROUTE_UNAVAILABLE` with cause `missing`. It marks nothing.
- Before the first byte is released every `GET` answer is compared: the total size (`Content-Length`, or the total in `Content-Range`) with `stored_size`, and the ETag with the recorded one when both exist. Different: another healthy copy, else `INTEGRITY`; so an adopted object that was changed upstream is never cut or mixed.
- `get` checks length and SHA-256 at the end of a full read: `INTEGRITY`. A range that covers the whole object is a full read. A failed stream resumes with a range on the same generation, at most within the read budget, else `PARTIAL_READ` with `bytesDelivered`. Ranges: `start,end` inclusive, or suffix; unsatisfiable `INVALID_RANGE`.
- The operation deadline of `get` covers the call until the provider answers. Each resume of the download gets a fresh operation timeout. While the caller reads, only the 60 s limit without progress applies.
- Conditions: `ifGeneration`, `ifRevision` (`CONFLICT` when they fail, as everywhere), `ifNoneMatchGeneration` (`NOT_MODIFIED`).
- `list({prefix, delimiter, limit = 100, max 1000, cursor})` returns `{objects, prefixes, cursor?}`: live routes with key > after, ordered by bytes. Read from `max(prefix, after)` and stop at the first key without the prefix. With a delimiter, keys sharing `prefix..delimiter` collapse into `prefixes`; continue after `commonPrefix + U+10FFFF`. Keys and prefixes both count to `limit`; a limit outside 1 to 1000 is `INVALID_ARGUMENT`. A page has a cursor only if something follows it; `after` is its last key, or its last prefix + U+10FFFF. Cursor = base64url without padding of canonical JSON `{"a":after,"d":delimiter,"n":namespace,"p":prefix,"v":1}`. Absent prefix or delimiter: empty string. A cursor is valid only if encoding its `a` for the present request gives the same text, else `INVALID_CURSOR`.
- `delete(key, {ifRevision?})`: transaction: tombstone with revision + 1, cleanup rows for every copy. Then one inline physical attempt. Receipt `{key, deleted, revision, physical: "deleted"|"pending"|"retained"|"none", operationId?}`; `operationId` names the cleanup row and is absent when there is none, as when versions keep the bytes. Unknown key: `deleted` `false`, `revision` 0, `physical` `none`, no error.
- Physical deletion: check that no route, version or replica refers to the physical key on that target and that no version holds or retains it, in ALL namespaces and in each of these tables that exists by its applied migration, whatever features the calling namespace has; provider DELETE (with version id if recorded); confirm with HEAD 404; only then `done` and release committed bytes and objects. `NoSuchBucket` in answer to the DELETE, or to the listing of versions, is a failure and confirms nothing. Before `final_after`, a successful delete leaves the row `pending` with `next_at = final_after`. Retry delay `min(1 h, 30 s × 2^attempt)`, `attempt` 0 at the first failure. Published bytes without charges of their own (a route or version without a replicas row) are released from the configured group; for a target that is not configured or is disabled, from the group in `meta:scope:{target_fp}`, else from the provider id. A `read-only` target is never deleted from: stays `pending`. `cordoned` allows it.
- Capability `versionedBucket` (B2 always; any bucket with versioning on): a plain DELETE only hides bytes. Physical deletion there lists the versions of exactly that key and deletes each by id, delete markers included; confirmed when the list is empty. If the credentials cannot do that the row stays `pending` with `last_error` = `PROVIDER_AUTH`, and the bytes keep counting.

## 11. Direct upload

`presignPut(key, {size, contentType, sha256?, expiresIn, callerScope?, metadata?, tags?, ifAbsent?, ifRevision?})`. Admission as §7 with the direct charges; presign a PUT for the staging key with `content-length` and `content-type` signed, and `x-amz-checksum-sha256` when a hash is given and the capability `checksumSha256` holds. State `issued`. The route is untouched.

Ticket holders can add headers. A store that accepts unsigned `x-amz-*` headers (observed on MinIO) would let them turn the PUT into a copy of any object the key can read. So unless the target has `signedHeadersEnforced` = `true`, the ticket also signs `x-amz-copy-source-if-match: "bw-never"` and returns it in `headers`; an injected copy source then fails its precondition. This holds for presigned multipart parts too. All signed `x-amz-*` values must be signed headers, never moved into the query. Bucket CORS has to allow the headers of the ticket. The `gcs` driver has no known guard header and `signedHeadersEnforced` is `unverified` there: it is not eligible for direct mode until the caller sets that capability.

Ticket (JSON): `{uploadId, method:"PUT", url, headers, signedConstraints:{contentLength}, expiresAt, maxBytes}`. The ticket of a part is `{number, method:"PUT", url, headers, signedConstraints, expiresAt}`. `contentLength` and `maxBytes` are decimal strings. `headers` holds only what a browser may set; the length is set by the browser and enforced by the signature.

`completeUpload(uploadId, {callerScope?})`:
1. Load. `committed`: return the stored receipt. Other caller scope: `NOT_FOUND`. `aborted`/`rejected`: `CONFLICT`. Later than `expires_at` + 60 s: `expired`, `EXPIRED`. Marked by §7.4, and this client has no content policy: `CONTENT_CHECK_FAILED` before any request is sent; the row stays `issued`.
2. Take the lease. `HEAD` staging: absent `NOT_UPLOADED` (retryable, stays `issued`). Size or content type differ: `rejected`, `INTEGRITY`.
3. `CopyObject` staging to the final key with `x-amz-copy-source-if-match: <etag seen>` and the metadata directive REPLACE, and the tagging directive REPLACE where `tagging` holds, so nothing a ticket holder attached survives. 412: someone replaced the object; go to 2 once more, then `CONFLICT`.
4. `HEAD` the final copy: size and content type again. A declared SHA-256: use the provider's checksum if it returned one, else read the final copy and hash it.
5. Content policy on the final copy. It says no: `rejected`, `CONTENT_REJECTED`. It throws or times out: `CONTENT_CHECK_FAILED` (retryable), and the row goes back to `issued`, also when a completion was resumed. Within one completion the policy is asked once. Otherwise publish as §7.5. Cleanup row for the staging key: due now, `final_after = expires_at + 15 min`.

No final key is ever written twice. Once a `CopyObject` was sent, every failure that leaves or returns the row to `issued`, and every takeover before evidence is stored, gives the row a new generation and final key, and the old final key a cleanup row; the final copy is reserved again under the gate (no room: `rejected`, `NO_ELIGIBLE_PROVIDER`).

A target without `copyIfMatch` is not eligible for direct mode; with no other, `NO_ELIGIBLE_PROVIDER` whose hint says to use a streamed `put`. `abortUpload` is idempotent: `aborted`, staging cleanup row as above. After abort nothing can publish. After commit it is `CONFLICT`.

`presignGet`: a healthy copy of the current generation, `expiresIn` clamped to `min(requested, maxTtl, provider maximum, credential lifetime)`, returns `{url, method:"GET", headers:{}, expiresAt, generation}`. Transformed objects: `UNSUPPORTED`, hint to stream. `responseContentDisposition` and `responseContentType` may be set; CR, LF and other control characters are `INVALID_ARGUMENT`.

## 12. Transform format `bwt1`

Plaintext is cut into chunks of `chunk` bytes (default 1048576, 65536 to 16777216). Each chunk is compressed alone with zstd when `codec` = `zstd`, then sealed with AES-256-GCM under a random per-generation 32-byte data key.

- Record: `flag (1 byte: 0 stored, 1 zstd) || payload`, sealed as a whole. If zstd does not shrink the chunk, flag 0 and raw bytes.
- Nonce: 12 bytes = 4 zero bytes + chunk index as 8 bytes big endian. AAD: `"bwt1\n" + generation + "\n" + index + "\n" + (last ? "1" : "0")`, decimal index. Empty objects have one empty chunk.
- Object: sealed records one after the other, then the sealed footer, then footer length as 4 bytes big endian, then `BWT1END\n`. Footer plaintext: each sealed record's length as 4 bytes big endian; nonce index `2^64 - 1`; AAD `"bwt1\n" + generation + "\nfooter\n" + chunkCount`.
- `routes.transform`: canonical JSON `{"chunk":"1048576","chunks":"3","codec":"zstd"|"none","enc":"A256GCM","footer":"<sealed footer length>","kid","v":"1","wdek":"<base64>"}`.
- Key provider: `wrap(dek, aad) -> {kid, wdek}`, `unwrap(kid, wdek, aad) -> dek`; AAD `"bwk1\n" + namespace + "\n" + generation`. Built-in local provider: map of kid to 32-byte key and a current kid; `wdek = nonce(12) || AES-256-GCM(kek, nonce, dek, aad)`.
- Upper bound for the reservation: `size + chunks * 17 + chunks * 4 + 16 + 12`.
- Codec `none` is the default and needs no temporary file: its sealed size is exactly the upper bound. With `zstd` the size is not known in advance, so the sealed object first goes to a private temporary file (mode 0600, in the system's temporary directory or `transforms.spoolDir`), removed on success, error and cancellation. A file that would grow over `transforms.maxSpoolBytes` (default 1073741824) is refused before anything is uploaded: `NO_ELIGIBLE_PROVIDER` with the reason `OBJECT_TOO_LARGE` for every target. The generation is part of the seal, so whatever gets a new generation is sealed again.
- A range read fetches the footer, then exactly the covering records. Nothing is released before its record authenticated. Missing kid, or a `wdek` that does not authenticate: `KEY_UNAVAILABLE`. Failed authentication, an unknown flag, a bad zstd frame, or lengths that do not add up to the stored size: `INTEGRITY`. So is a stored `chunk` that is 0 or over 16777216, in a snapshot too, before memory is taken for it; in the configuration a `transforms.chunk` outside its bounds is `INVALID_CONFIG`. Decompressed output over `chunk` bytes: `INTEGRITY`.
- `size` and `sha256` of the route are those of the plaintext. Rewrapping changes `transform` only, with revision + 1.

Fixtures: `vectors/transform.json` with fixed keys.

## 13. Authorisation, events, redaction

`authorizer({principal, action, namespace, key?, targetKey?, prefix?, generation?, attributes}) -> allow|deny`. Without one the client is a trusted single-tenant client. With one, every operation takes a `principal`; a missing one is `ACCESS_DENIED` before any lookup, and denial never reveals existence. Actions: `read write delete list presign-read presign-write complete abort copy-source copy-destination version-read version-delete permanent-delete bypass-retention maintain admin export audit`. Calls without an action of their own name: `get`, `head`, `exists`, `transferStatus`, `locate`, `explainRead` are `read`; `put`, `explainWrite` are `write`; `usage`, `health`, `inspect`, `runMaintenance`, `cleanup`, `reload`, `migrate` are `maintain`; `versions.enable` and `versions.suspend` are `admin`. A new or longer retention and setting a legal hold are `write`; shortening governance retention and lifting a legal hold are `bypass-retention`. Backup of one namespace is `export`; backup of the whole database, every restore, `transferDatabase` and its rollback are `admin`. Checked again at `completeUpload` and before publication. For calls by id (`completeUpload`, `abortUpload`, `transferStatus`) it is asked after the row was loaded, with its key; for an unknown id without a key. Denied is `ACCESS_DENIED` in both cases, allowed but unknown is `NOT_FOUND`. An authorizer that throws denies.

Bulk calls (`list`, `movePrefix`, export, import of an upstream prefix, sync, lifecycle, backfill, scrub) ask with `prefix` (the empty string for the whole namespace, never left out) and without `key`: an allowance covers everything below the prefix, no single object is asked for later, and the docs say so. `movePrefix` asks `copy-source` and `delete` with the source prefix and `copy-destination` with the destination prefix. Sync and import also ask `write` in the namespace they write to. Calls whose keys come from the caller or from the input (`adopt`, `importCopy`, `importObjects`) are not bulk calls: they ask for every `key`, `importObjects` asks `write` like `put`; a refused key is reported as failed with `ACCESS_DENIED`, the others go on.

Where the question depended on what was read before the lock (retention, legal hold, ownership), that is compared again under the lock: `CONFLICT` when it changed. A second look never runs as trusted.

Events: `{v:1, id, type, at, namespace, operationId?, keyHash?, key?, generation?, revision?, providerId?, durationMs?, bytes?, outcome, code?, origin?}`; `operationId` and `keyHash` are absent where there is no operation or key, `origin` is defined in `EXTENSIONS.md`. `outcome` is the metric in `quota.warning` and `quota.exhausted` (`unknown` when it is not known, §9), the request class (`read`, `write`, `delete`) in `provider.opened` and `provider.closed`, and `ok`, `failed` or `denied` in all others. In `object.deleted`, `bytes` is the logical size of what was deleted, and `operationId` is there only when a cleanup row is. Types: `object.created object.replaced object.deleted object.restored upload.issued upload.completed upload.aborted upload.rejected copy.verified copy.quarantined copy.repaired transfer.uncertain provider.attempt provider.opened provider.closed quota.warning quota.exhausted maintenance.completed job.failed content.quarantined`. `keyHash = first 16 hex of sha256("bwkh1\n" + namespace + "\n" + key)`. The raw key is included only with `logKeys: true`. An event callback that throws or is slow never changes an outcome.

Never in errors, events, logs, debug output, serialised config or database rows: credentials, tokens, authorization headers, signed URLs, query strings, DSNs, object contents.

## 14. Errors

`errors.json` is the list. Fields: `code`, `message` (fixed text, safe context), `retryable`, `uncertain`, `retryAfterMs?`, `operationId?`, `providerId?`, `reasons?` (id to exclusion reason), `cause` (redacted class from §9 only; the native error is reachable only through an accessor that is not printed or serialised).

## 15. Maintenance

`runMaintenance({maxMs = 10000, maxItems = 100, maxBytes, concurrency = 4, dryRun = false}) -> {examined, completed, failed, remaining, bytesFreed, dueLater, nextDueAt?, truncated}`. Order: expired leases, expired tickets, cleanup rows, repair jobs, other jobs, pruning. Each item is leased (60 s) and fenced. Never started by the library itself. Requests of `health({probe})` are counted like any other. Pruning of usage never locks rows of windows that are still running. `dryRun` changes nothing. A bound on time, bytes or items, here and for jobs, that is too large to calculate with counts as the largest one that is not.

`usage()` returns `{groups:[{billingGroup, metric, window, committed, reserved, external, max?, available?}], logicalBytes, liveObjects, pendingCleanupBytes, oldestPendingAt?, policyRevision, confidence:"estimated", scope:"catalog", measuredAt}`: one entry per limit, and one for `bytes` and `objects` also without a limit. All counts are decimal strings.

## 16. Extensions

Same names and semantics everywhere, each opt-in. What they store is defined in `EXTENSIONS.md`.

| Extension | Operations and rules |
|---|---|
| versions | `enable`, `suspend`, `listVersions`, `getVersion`, `restore` (new generation by native or streamed copy), `deleteVersion` (action `permanent-delete`), `purge({olderThanMs, keepLast})`. One `versions` row per generation including the current. Delete adds a marker row |
| retention | `setRetention(key, generation, {mode: governance|compliance, until})`, `setLegalHold`. Checked by every path that deletes bytes: `RETENTION`. Compliance cannot be shortened; governance needs action `bypass-retention`. Local policy; `providerEnforced: true` needs capability `objectLock` or fails with `UNSUPPORTED` |
| replicas | `copies`/`minWrites`; `replicate`, `repair`, `backfill`, `trim`. One row per copy including the primary. Writes go to all targets of the plan; fewer than `minWrites` acknowledged: the write fails and its copies are cleaned up. Acknowledged at least `minWrites` but fewer than `copies`: only with `allowDeferred`, and a repair job is stored in the publication transaction. Never trims the last healthy copy |
| scrub | `verify`, `sample`, `scrub({maxItems,maxBytes,cursor})`. A copy whose hash differs becomes `quarantined`, stays as evidence and is not read; repair copies from a healthy one |
| multipart | `begin`, `signPart`, `uploadPart`, `listParts`, `resume`, `complete`, `abort`, `copyPart`. `signPart` needs the capability `presignPut` as a direct upload does; without it `UNSUPPORTED`, naming the capability and `uploadPart`. `partSize` is 5 MiB to 5 GiB and binding, 1 to 10000 parts: part n has exactly `partSize`, the last one the rest. Same number again replaces. A session lives 24 h by default, at most 7 days. An error document inside a 200 answer is a failure. Uploads to the final key, which nobody can read before publication |
| copy | `copy(from, to, {ifSourceGeneration, metadata: preserve|replace})`, `move` = copy, publish, then delete the source with its revision. A repeated move whose copy was already published deletes a live source only when that is provably what was copied: it has the generation given as `ifSourceGeneration`; or, when none was given, `sha256` is known, `sha256` and size are those of the copy, and its `updated_at` is not later than the `created_at` of the transfer row. Otherwise the source stays. The returned receipt has `source`, the whole receipt of the delete (§10); when nothing was deleted, `deleted` is `false`, `physical` `none` and `revision` that of the route as it is, 0 when there is no route. The stored one is that of the copy. Never delete on a guess. `movePrefix` resumable with per-key results. Same target: native copy with if-match. Otherwise, and always for a transformed object, a streamed copy, only with `allowTransfer: true` |
| lifecycle | `plan(rules)` pure, `apply(plan, bounds)`. Rules by prefix, tags, age, size, version count, noncurrent age. The caller runs it |
| drain | `planDrain(providerId)`, `stepDrain(bounds)`, `pause`, `resume`, `verifyDrain`, `detach`. Moves by copy, verify, guarded route swap. `detach` is refused while any route, version, replica, transfer or cleanup row refers to the target |
| import | `scan(providerId, {prefix, cursor})` read-only; `adopt(keys, {ownership})` records an existing upstream key without copying (never deleted unless `ownership: "managed"`); `importCopy`. Collision with a live route: reported, never overwritten |
| portability | `exportObjects` (NDJSON manifest and bytes to a sink), `importObjects`, `syncOneWay` resumable, loop guard through `bw-origin` metadata |
| catalog | `backup(sink, keyProvider?)`, `restore(source)`, `openRecovery(snapshot)` read-only; `transferDatabase(from, to)`: validate, pause writes (`meta:fence` in the source), copy, compare counts and row hashes, cut over, rollback |
| transforms | §12, `rewrap({fromKid?, maxItems, cursor})`: wraps the data keys again under the current kid of the key provider, those of `versions` rows too; with `fromKid` only the ones wrapped by that kid |
| cache | bounded in-memory, keyed by namespace, generation, transform and range; an object is cached as whole only after its hash was checked; authorisation runs before the lookup |
| outbox | `claim({limit, leaseMs})`, `ack`, `reschedule`, `replay`; event id stable; sequence per key = route revision |
| audit | row in the business transaction, for what `EXTENSIONS.md` section 12 lists; `hash = sha256(prev + "\n" + canonicalJson(row without hash))`, the row as column name to value with every integer a decimal string and null columns left out, `prev` empty for the first row; one chain per namespace, its end in `meta:audit`; `actor` is `attributes.actor` when that is a string, the principal itself is never stored; `verifyChain` |
| metrics | in-process rolling statistics with fixed buckets; never used for admission |
| provider admin | `inspectBucket`, `createBucket`, `deleteEmptyBucket`, CORS, versioning, lifecycle of the staging prefix; each needs action `admin`. `inspectBucket` returns `{exists, versioning?, cors?, stagingExpiryDays?}`; the last is read from the lifecycle rule with the id `bucketweave {managedPrefix}/s/`, and is absent when there is no such rule or the store does not tell. A plan compares with it, so applying it a second time changes nothing |
| adapters | `azblob`, `gcs`, `fs`, each loaded only when used |

`azblob` adapter: `presignPut` is `false`, because a shared access signature binds neither length nor type; direct upload ends in `NO_ELIGIBLE_PROVIDER` with the hint to use `put`.

`gcs` adapter: the object generation is stored as `etag` and `provider_version`, and copies are conditional on it. Tickets also sign and return `x-goog-content-length-range: S,S`. The usual emulator enforces neither preconditions nor signatures, so the evidence of these capabilities is `documented`, and the docs say so. `signedHeadersEnforced` is `unverified`: Google does not say that an unsigned `x-goog-*` header is refused, `x-goog-copy-source` would let a ticket holder copy any object the key can read, and no guard header is known. So `gcs` takes direct uploads only after the caller sets that capability; the error names it and the alternative `put`, and the docs give the reason.

`fs` adapter: root directory with mode 0700; physical keys must match `^[A-Za-z0-9._/-]+$` with no `.` or `..` segment; writes go to a temporary file in the root named `.bw-tmp-` + SHA-256 of the physical key, fsync, then link without replacing. A killed process may leave that file: deleting the key removes it, and a write to the same key replaces it when it was last modified more than 1 h ago; a younger one may belong to a live writer and is a `connect` failure. A missing root directory is a `connect` failure for every request, never "absent", so nothing is released. Only a write creates it, and only while no route, version, replica or `pending` cleanup row of any namespace refers to the target: otherwise a disk is not mounted, and the write would land on the wrong one; symlinks are not followed. No presigning.

## 17. Presets

`providers.json`. Capabilities are three-valued: `true` (documented or tested by us), `false`, `unverified`. `unverified` acts as `false` until the caller overrides it in `capabilities`; the error names the capability. In `s3-compatible` the five basic operations are `true` with evidence `none`: the caller asserts them. Each has `evidence`: `documented`, `local-test` or `none`. Capability names: `put get head delete list copy copyIfMatch putIfNoneMatch signedHeadersEnforced presignGet presignPut presignPost checksumSha256 etagMd5 versioning versionedBucket objectLock tagging multipart uploadPartCopy lifecycle cors`.
Values are local policy derived from published allowances, dated, with source URLs. `usage()` and the docs must say that counters are estimates and that the provider's invoice decides.
