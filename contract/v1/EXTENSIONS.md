# Extensions, stored form (normative, completes SPEC section 16)

What one engine stores another must be able to continue. Columns are described in `schema/tables.json`.

## 1. Features

Feature names in `meta:features` and the migration each needs: `versions` 0002, `replicas` 0003, `parts` 0004, `jobs` 0005, `outbox` 0006, `audit` 0007, `transforms` none. Retention needs `versions`. Replicas with `allowDeferred`, scrub, drain, `movePrefix`, sync, import by job and lifecycle by job need `jobs`.

A feature is activated by the first call or configuration that needs it, under the migration lock, never by a read. It is never removed. Once a feature is listed, every engine applies its rules to that namespace even if its own configuration does not mention it: with `versions` publication keeps history, with `replicas` deletion removes every copy, with `outbox` and `audit` the rows are written. A configured transform with a missing key provider is refused at open.

Activating `versions` or `replicas` on a namespace that has live routes: rows for a route are created when that route is next changed, or by `backfill`. A route without rows is treated as one generation with one healthy copy described by the route itself. `setRetention` or `setLegalHold` in a namespace that never enabled versioning creates the row and sets `meta:versions` to `suspended`, only when there is no value yet: it never replaces `enabled`. Whoever may write `meta:versions` (`enable`, `suspend`, a first hold or retention) reads it with its cursor row locked, inserted empty if absent; in the lock order of SPEC §7.2 it stands with the strategy cursor, before the gates. Publications and deletes read it without a lock, after they have locked the route; otherwise all writes of a namespace would wait for one another.

Refused with `UNSUPPORTED`, naming the alternative:

- direct upload or multipart with a configured transform (use `put`);
- direct upload or multipart with `copies` > 1, unless `allowDeferred` is set and `minWrites` is 1. It is then planned for one target; the decision has `requiredCopies` as configured and `deferred: copies - 1`, and the other copies follow by a repair job;
- `presignGet` of a transformed object (stream it);
- `copyPart` from another target, or from a transformed object (read it and use `uploadPart`).

A copy, move or restore of a transformed object is always encoded again, because the generation is part of the seal.

## 2. Publication with extensions

One transaction, in this order after the route is locked and its revision checked:

1. `versions`: if enabled, insert the row of the new generation (`noncurrent_at` null), set `noncurrent_at = now` on the previous one (insert it first if it has no row). If suspended, the new generation gets no row; a previous generation that has a row (created while enabled, held or retained) keeps it and gets `noncurrent_at = now`, one without a row goes to cleanup.
2. `replicas`: copies written get state `healthy` and, the primary included, `charges` = their committed bytes and objects, which a later cleanup row takes over; the first in plan order is the primary in the route. `routes.copies` = number of healthy rows.
3. route, usage settlement, cleanup rows for what is no longer referred to.
4. repair job for missing copies.
5. `outbox` row, then `audit` row. The audit chain row is locked last.

Deleting: a `versions` marker row (kind `marker`, new random id), the live generation becomes noncurrent and its bytes stay (`physical: "retained"`). While suspended: no marker, and the live generation as in step 1. Without versions: cleanup rows for every copy. A live generation under retention or legal hold: `delete` fails with `RETENTION` when versions are not enabled, and is allowed when they are, because the bytes stay.

`deleteVersion` of the generation a live route points to is `CONFLICT`: delete the key first. Deleting a marker removes only its row; the key stays deleted until `restore` or a new write.

A generation is *removable* when no route and no versions row of any namespace refers to it or to its physical key on the target, or an explicit permanent delete names it, and it has no legal hold and no retention later than now. Every path that inserts a cleanup row for published bytes goes through that one check; physical deletion checks it again. `ownership = external`: the row is `done` at once, no bytes are deleted, what was charged is released, and the receipt says `retained`.

`restore(key, generation)`: a new generation with a new physical key, made by native copy on the same target, else, and always for a transformed object, streamed; the old row stays. A marker cannot be restored.

## 3. Replicas

Charges per target as SPEC §4, stored in `replicas.charges`; the transfer's `charges` hold the primary only, and the primary's row in state `writing` has `[]`. The transfer row is one per operation; copies in state `writing` carry `transfer_id`. Copies are written one after the other from a replayable body, or at the same time from one stream (bounded: the slowest target sets the pace). All copies of one write have the same SHA-256 of the logical bytes: one that differs from the first, because a file changed while it was read again, is not acknowledged; it is `INTEGRITY` and gets a cleanup row. With one stream to several targets the answer of each is recorded before the write is given up, so that bytes that were stored have a cleanup row that holds their charges. A one-shot stream that fails on a target leaves that copy missing; whether the write succeeds is decided by `minWrites` and `allowDeferred`.

Reads: healthy copies in the order primary first, then provider base order; targets with an open read breaker last. Switching happens before the first byte, or by a range on the same generation.

Repair job: kind `repair`, dedupe key `repair:{generation}`, `logical_key`, `generation`, params `{"copies":"N"}`. A step: read the current rows; stop as `done` if the generation is gone or complete; choose a target with the planner (domains of the healthy copies excluded); reserve; copy from a healthy one while hashing; compare with `sha256` if it is known and the object is not transformed, else the size; set `healthy`; `routes.copies` + 1 with revision + 1. `trim` removes extra copies, last in read order first, never below `copies`, never the last healthy one, quarantined ones only when enough healthy ones exist and `includeQuarantined` is set. A generation under legal hold or retention: `RETENTION`.

Copies made by jobs (repair, backfill, drain) keep the generation. Each has its own transfer row, kind `copy`, holding the reservation, and where `replicas` is active a row in state `writing`, so SPEC §9 recovers a crash. A target with a `pending` cleanup row or a replicas row for that generation is not a candidate, except that repair may write a `missing` copy again at its own key when no cleanup row for that key is pending: the bytes are the same, its charges are still held, and only the operations are reserved. The reason: the physical key would be the same, and a deletion under way could hit the new copy.

Hedged reads: off by default; at most one extra request, started after `hedgeAfterMs`; the loser is cancelled and counted.

## 4. Scrub

Reads a copy completely, compares the logical SHA-256 (transformed objects: by authenticating and hashing the plaintext when keys are available, else `KEY_UNAVAILABLE` is counted as `skipped`). No known hash: the hash of the first read is stored only if every healthy copy agrees, without a new revision. Mismatch: copy `quarantined` with `last_error = INTEGRITY`, event, repair job. Upstream 404: `missing`, under the conditions of SPEC §10. Scrub also reads `missing` and `quarantined` copies, and one whose complete read matches the recorded hash becomes `healthy` again. When the SHA-256 is known, scrub does not compare the ETag or version of the answer with the recorded ones: if the hash matches and they differ, it records the new ones in the route, version and replica rows of that copy, without a new revision, under the route lock. This is how a bucket or an `fs` directory that was copied or restored with other tools becomes readable again; every other read answers `INTEGRITY` until then. The primary quarantined: the route moves to the next healthy copy in the same transaction; none left: the route stays and reads give `INTEGRITY`. Without the replicas feature, scrub activates it before the first quarantine.

## 5. Multipart

Transfer kind `multipart`, state `issued`, `physical_key` final, `remote_upload_id`, `part_size`. Order when creating: insert `reserved` row, create the upstream upload, store its id with state `issued`, and with the mark of SPEC §7.4 when this client has a content policy. `begin` with the token of an open session returns that session, like `presignPut` in SPEC §7.1. A session expires after 24 h by default, at most 7 days. A crash between: maintenance lists upstream uploads for that physical key and aborts them where the capability allows.
Parts: a row per number; replacing overwrites etag, size and hash. `complete` of a marked session by a client without a content policy fails with `CONTENT_CHECK_FAILED` before any request is sent, and the row stays `issued`. Otherwise it takes the lease as SPEC §6 says, reads upstream `ListParts`, takes size and ETag from it for parts that were only signed, and checks: every part from 1 to n = max(1, ceil(size / partSize)) is there, else `NOT_UPLOADED`, the lease is given back and the session stays open; each has exactly the size of its number and the stored ETag, else `INTEGRITY` (this catches a stale part that some stores accept silently). Then it completes, treats an error document in a 200 as failure, on a lost answer HEADs the final key, verifies the size, and publishes as SPEC §7.5. When the content policy throws or times out, the row stays `verifying` with its mark, the lease is given back and `next_at = now + 60 s`: the parts are gone but the object is complete, so only the check is repeated, by the next `complete` or by maintenance. A session that is aborted, expired or abandoned gets a cleanup row with its `remote_upload_id` and its charges. Cleaning a row that has a `remote_upload_id`: `AbortMultipartUpload`; `ListParts` must answer `NoSuchUpload`; then the physical key is deleted and confirmed as in SPEC §10, since the upload may have been completed; then `done`. Every engine does this, also for a row that another one wrote.
`signPart`, `uploadPart` and `copyPart` refuse a number outside 1 to n, or another size than that number has, with `INVALID_ARGUMENT` before any request. Fixtures: `vectors/multipart-parts.json`.
Signed parts never carry the final key into any client-visible field other than the URL.

## 6. Jobs

| Kind | dedupe key | position | params |
|---|---|---|---|
| `repair` | `repair:{generation}` | none | `{"copies"}` |
| `backfill` | `backfill` | last key | `{"copies","prefix"}` |
| `drain` | `drain:{target_fp}` | `{table}:{physical_key}`, table `routes`, `versions` or `replicas` | `{"destinations"?:[ids]}` |
| `move-prefix` | `move:{sha256(from + "\n" + to)}` | last source key | `{"allowTransfer":bool,"from","to"}` |
| `sync` | `sync:{name}` | last source key | `{"conflict","name","source"}`, source = namespace |
| `lifecycle` | `lifecycle:{name}` | last key | `{"rules"}` canonical |
| `scrub` | `scrub` | last key | `{"prefix"}` |
| `import` | `import:{sha256(target_fp + "\n" + prefix)}` | last upstream key | `{"prefix","ownership","mode"}` |

`{name}` has the pattern of a provider id. Import `mode` is `adopt` or `copy`. A scrub step handles every copy of every generation of a key, so routes without replicas rows are covered. A sync source is a client the caller passes to every step; nothing but its namespace is stored. `progress` is `{"bytes","done","failed","skipped"}`, decimal strings; `skipped` of a lifecycle job counts what retention or a legal hold kept.

Lifecycle rule: `{"id","match":{"prefix"?,"tags"?,"olderThanMs"?,"minSize"?,"maxSize"?},"noncurrent"?:{"keepLast"?,"olderThanMs"?}}`, numbers as decimal strings. With `noncurrent` it removes noncurrent versions, and `match` (tags, size, age) applies to the old version itself; without it, it deletes matching live objects. All conditions must hold; sizes are inclusive. `olderThanMs` counts from `updated_at` for live objects, never from `created_at`, because an overwritten key is as young as its last write; `match.olderThanMs` of a version counts from the `created_at` of its row, `noncurrent.olderThanMs` from `noncurrent_at`.

Taking a job follows the rule of SPEC §6: `UPDATE ... SET fence = fence + CASE WHEN lease_owner IS NULL THEN 0 ELSE 1 END, lease_owner = ?, lease_until = now + 60 s WHERE id = ? AND state = 'pending' AND fence = ? AND COALESCE(lease_owner, '') = ? AND lease_until <= now` with fence and owner as read (`fence` is set first: MySQL evaluates assignments from left to right; a free row has `lease_until` 0). The owner is a new random id each time a job is taken. Giving a lease back sets `lease_owner` null and `lease_until` 0. Every progress write checks the fence, also the one that gives the lease back. An item that fails for good is counted in `failed` and the position moves on. An item that ended by the deadline, a cancellation or `CATALOG_UNAVAILABLE` is not passed: the position stays before it. A failed step: `next_at = now + min(1 h, 30 s * 2^attempt)`, then `attempt + 1`; 10 failures without progress: `failed`, event `job.failed`; `retry` sets it back to pending. A `done` or `cancelled` job gives up its dedupe key (null), a `failed` one keeps it. Adding a job whose key exists returns that job when the canonical params are equal, and a `failed` one goes back to `pending`; with other params it is `CONFLICT`, never the old job silently. `repair` is excepted: it always returns the existing job. `cancel` ends (state `cancelled`) optimisation jobs (drain, move-prefix, sync, lifecycle, scrub, import, backfill); `repair` jobs and cleanup rows cannot be cancelled (`CONFLICT`).

## 7. Drain

`planDrain` counts routes, versions, replicas, open transfers and cleanup rows per target, bytes, and an estimated cost. `stepDrain` works in the order: current generations, noncurrent versions, then waits for transfers. A destination where any namespace already refers to the physical key is `CONFLICT` for that object. Each move: reserve at the destination, copy, verify, then in one transaction check that the generation still sits on the source, swap route, versions and replica rows, revision + 1 if the route changed, cleanup row for the source with `next_at = now + linkGraceMs` (default 7 days, the longest a signed link can live; 0 when none are out). Not `final_after`, which deletes at once and again later. Retained or held bytes with `provider_enforced` cannot be moved: reported as blocked. A pass that leaves something behind starts again after 60 s, or 1 h when only retention with `provider_enforced` is left; a drain never becomes `failed`. The target must be `cordoned` or `read-only`; nothing is deleted from a `read-only` one, so `detach` needs `cordoned` in the end. A drain covers the namespace of the client; `detach` looks at every namespace, then deletes `meta:target:{providerId}` and `meta:scope:{target_fp}`.

## 8. Snapshot file

NDJSON, each line canonical JSON and `\n`. First line `{"bwSnapshot":"1","schemaVersion":"1","namespace"? (absent for the whole database),"createdAt":ms,"features":[...],"encrypted":bool}`; one line per row `{"t":table,"r":{column:value}}` ordered by primary key, integers as decimal strings, key columns as strings, null columns left out, table names without `bucketweave_`; last line `{"end":true,"rows":"n","sha256":hash of all bytes before this line}`. Table order: routes, versions, replicas, transfers, parts, jobs, usage, cursors, outbox, audit. Never in it: the migrations table and the cursors `meta:fence`, `meta:cutover`, `meta:copy`, `meta:restored`. A snapshot of one namespace also leaves out usage and the cursors of namespace ``; restoring it charges the bytes and objects of its rows. Encrypted: the plaintext header line with `"encrypted":true` and `"transform"`, `"generation"` (random), followed by the rest as one `bwt1` object. That `transform` has no `chunks` and `footer`, which are not known yet when the header is written: the footer length is at the end of the file, and `chunks = (footer - 16) / 4`. The wrap AAD uses the namespace, empty for the whole database. The hash in the last line covers the header line and the plaintext lines. A wrong hash or a missing last line is `INTEGRITY`. Read in one consistent read transaction. In a one-namespace snapshot, rows of another namespace are `INTEGRITY` at restore, and so are, in every snapshot, the cursors that it leaves out. Restore needs an empty target namespace, or an empty catalog for a whole database. `meta:features` becomes the union of the snapshot's and the one that is there, with the migrations it needs; a restore never removes a feature. It keeps ids and revisions, clears every lease, adds 1 to every fence, and turns transfers that were in flight into recoverable ones by SPEC §9. An `issued` row of kind `direct` that had a lease may already have been copied to its final key. It gets a new generation and physical key at once, and the old key a cleanup row with charges `[]`, because the reservation stays with the upload, and `final_after = now + 1 h`. A multipart row keeps its key: it belongs to the upload id.

A restored catalog is older than the stores: until `verifyRestore` has checked the recorded copies (HEAD) or the caller says `acceptLoss`, physical deletion does not run, because a key that a lost later write reused could be hit. (`meta:restored` in `bucketweave_cursors`, under the restored namespace or `` for the whole database, value = time; removed by `verifyRestore`. Physical deletion looks in both places.) It reports recoverable, missing, unreachable and mismatched objects.

`verifyRestore({maxItems, cursor, acceptLoss})` checks at most `maxItems` copies and returns a `cursor` while some are left. The pause ends with the last page, and only if no copy of any page was unreachable, which the cursor carries along; else begin again. With `acceptLoss` it ends at once and nothing is asked. The cursor is private to the engine; one it cannot read is `INVALID_CURSOR`.

Restoring charges under the rules of SPEC §4: a row whose size is over 2^50, or a `bytes` counter that would pass 2^62, is `INTEGRITY`, and nothing is restored.

`openRecovery` reads a snapshot into memory or a private temporary SQLite file, checks its hash and age (older than `maxAgeMs`: `CONFLICT`), and offers `get`, `head`, `list` only. Filling its private copy asks no `authorizer`: the caller holds the file. After that every `get`, `head` and `list` is asked as in a client, and the reader takes a principal in the same way.

## 9. Database transfer

`transferDatabase(from, to)`: target schema migrated and empty; set `meta:fence` (value = random token) in the source, then wait for every write transaction that is still open and may not have seen it: Postgres, for each table in a transaction of its own, `LOCK TABLE <table> IN EXCLUSIVE MODE` and commit, for `bucketweave_cursors` `ACCESS EXCLUSIVE` (a transaction may have read the fence and locked nothing yet; `SHARE` does not wait for a writer that so far holds only `SELECT ... FOR UPDATE` locks; one table at a time cannot deadlock with a writer); MySQL `LOCK TABLES bucketweave_cursors WRITE, <all others> READ`, then `UNLOCK TABLES` (`READ` does not wait for a transaction that has only read) (needs the privilege `LOCK TABLES`); SQLite `BEGIN IMMEDIATE` and commit. Then wait until no lease is live. Both waits are bounded; on a timeout, and whenever the transfer fails for good, remove the fence and fail; copy tables in snapshot order in pages; compare row counts and, per table, the SHA-256 over its rows as snapshot lines, reading the source again; write `meta:cutover` (value = same token) in both. The source stays fenced for good, so old writers fail with `CATALOG_UNAVAILABLE`. The mark in the target is written first, the one in the source last, in a transaction that locks `meta:fence` and finds its own token there; if the token is gone, the transfer was given up: remove the mark from the target and fail with `CONFLICT`. A transfer is cut over when the source has `meta:cutover`.

`rollback` before that gives the transfer up: one transaction in the source locks `meta:fence`, finds no `meta:cutover`, and removes the fence. `rollback` after it goes back at once only while the target has had no write at all: routes, versions, replicas, transfers, jobs, usage and the `meta:` cursors (without the four that snapshots leave out) are equal in both; only `meta:audit` of the namespace of the client may be one row ahead in the target when that row is the one of the transfer (section 12). Otherwise it runs the same procedure backwards into the emptied source. `rollback` removes the fence where writes go on and sets it on the other side. Resumable: position kept in the target under `meta:copy`, `{"after":[primary key values],"table"}` in canonical JSON. These cursors are in namespace ``. Every write transaction, deletes included, reads `meta:fence` after its first lock, admission after its gates are held. Writes that only count the requests of reads or `admin` calls are skipped while the fence exists.

## 10. Outbox

`claim` returns events with a lease; the first per key only while an earlier one is not acked (per-key order; by `sequence`, `created_at`, `id`). Each event is taken by the statement for jobs in section 6, the owner as read included, with `attempt + 1`; an event whose update changes no row is not returned. Only events about a key are stored. `ack(id, fence)`. `reschedule(id, fence, {delayMs, code})`. After 20 attempts it stays pending but is listed by `deadLetters()`. `replay({sinceMs, types})` sets acked rows back to pending with `attempt` 0; the event id does not change. Acked rows are kept 7 days. Events of what `runMaintenance` did carry `"origin":"maintenance"`, imports `"origin":"import"`, all others no `origin`, also a job step that the caller runs himself: the loop guard for consumers.

Signed webhook (host example): header `bw-signature: t=<ms>,v1=<hex HMAC-SHA256(secret, t + "." + body)>`, tolerance 300 s, constant-time comparison. The secret is used as UTF-8 bytes, the body exactly as sent.

## 11. Import and portability

`scan` lists upstream pages and marks each key `managed` (has a row), `foreign` (it looks managed, but has no row) or `external`, by the rules below. Only complete pages count. A page without items but with a continuation is not the end: go on inside the adapter, or return the cursor. `adopt` HEADs, stores a route with the upstream key as `physical_key`, `ownership`, and usage charged under the gate; a key that is taken by the rules below is `CONFLICT`. The content policy is asked before anything is stored; refused: `CONTENT_REJECTED`, not adopted, and the upstream object stays as it is. `importCopy` asks for `copy-destination` before anything is read.

Whose key it is. The rows of a target do not show what another namespace keeps in the same bucket under another managed prefix, so `scan`, `adopt`, `importCopy` and the import job look in the whole place (SPEC §2):

1. A key is taken when a route, version, replica, open transfer or `pending` cleanup row of any namespace has it as `physical_key` or `staging_key`, and the `target_fp` of that row has the same place, or no `meta:place` row (unknown counts as the same).
2. A key of the form `{prefix}/g/{32 lowercase hex}` or `{prefix}/s/{32 lowercase hex}` whose whole `{prefix}` is not the managed prefix of this target is taken too, with or without a row: it belongs to another prefix, perhaps to another database. This also holds when that prefix lies below the own one. To take over the objects of a lost catalog, configure its managed prefix.
3. `scan` says `managed` for rule 1, `foreign` for every other key of that form or below the own managed prefix, else `external`. The others fail with `CONFLICT` before anything is asked of the provider for that key.
4. `adopt` looks again in its transaction, after it locked the `meta:place` rows with its place, one at a time in the order of SPEC §5.4 and before the gates. The row of its own target is always among them, so two adoptions of one key under two prefixes wait for each other and the second one is `CONFLICT`.

Two names of one bucket (another host name, another driver, an `fs` root inside another) are two places and cannot be recognised. Tenants that do not trust each other need buckets or credentials of their own; the docs say so. Fixtures: `vectors/import-keys.json`.

Export manifest line: `{"key","generation","revision","size","sha256"?,"contentType","metadata","tags","createdAt"}`; a sink receives `(manifest line, byte stream)`. `syncOneWay(source, {name, conflict: "skip"|"fail"})` copies objects whose source generation differs from the last one recorded in the target's metadata `bw-origin` (`{namespace}:{generation}`). An object whose `bw-origin` names the target's own namespace is never copied back. A key at the target without a `bw-origin` of this source was changed there or never synced: a conflict, never overwritten silently.

## 12. Audit rows

A row is written for: every change that raises the revision of a route (publication, delete, metadata, location); adoption; permanent delete; setting and lifting retention and legal hold; enabling and suspending versions; changes of a bucket; backup, restore, export and database transfer; every denial. `revision` is the revision of the route after the change, absent when there is no route or no key.

`details` is `{}` except:

| Row | `details` |
|---|---|
| retention | `{"mode","until"}`, `until` a decimal string of milliseconds |
| legal hold | `{"legalHold":true}` or `false` |
| action `admin` | `{"change"}`: `enable-versions`, `suspend-versions`, `create-bucket`, `delete-bucket`, `set-cors`, `set-versioning`, `expire-staging`, `backup` (whole database), `restore`, `verify-restore`, `transfer-database`, `rollback-transfer`, `detach` |
| adoption | `{"ownership"}` |
| rewrap | `{"kid"}`, the new one |

Where section 10 gives the event an `origin`, `details` has it too. Fixtures: `vectors/audit-details.json`.

Backup of one namespace and object export are action `export`.

A database transfer is recorded in the chain of the target, in the transaction that writes `meta:cutover` there, and not again when only the mark in the source was missing. A rollback is recorded in the chain of the source, in the transaction that removes its fence. Both rows are in the namespace of the client. A row in the source before the end of the copy would make the comparison of section 9 fail.
