# Recovery

What to do when something is broken. Names of calls are those of Node; [portability](portability.md) has the others. None of this was tried against a live provider: practise it with your own.

| What you see | Go to |
|---|---|
| The database is gone, or an old one is back | [The route database is lost](#the-route-database-is-lost), [Restoring a snapshot](#restoring-a-snapshot) |
| `PROVIDER_UNAVAILABLE`, `TIMEOUT` from one provider | [A provider is down](#a-provider-is-down) |
| `PROVIDER_AUTH` | [Credentials were rotated](#credentials-were-rotated), [Credentials leaked](#credentials-leaked) |
| `UNCERTAIN` | [Uncertain writes](#uncertain-writes) |
| `pendingCleanupBytes` grows | [Cleanup debt](#cleanup-debt) |
| `NO_ELIGIBLE_PROVIDER`, `PROVIDER_QUOTA` | [A quota is used up](#a-quota-is-used-up) |
| `INTEGRITY`, or `ROUTE_UNAVAILABLE` with the cause `missing` | [A copy is damaged or missing](#a-copy-is-damaged-or-missing) |
| All writes fail with `CATALOG_UNAVAILABLE`, reads work | [Moving the database](#moving-the-database) |
| `CONTENT_CHECK_FAILED`, or `remaining` that never gets to 0 | [Uploads wait for a content check](#uploads-wait-for-a-content-check) |
| Everything on the driver `fs` fails with `PROVIDER_UNAVAILABLE` | [The directory of `fs` is missing](#the-directory-of-fs-is-missing) |
| Reads fail with `INTEGRITY` after files or a bucket were restored | [A bucket or directory was copied with other tools](#a-bucket-or-directory-was-copied-with-other-tools) |
| `CONFIG_CONFLICT` after a change of `billingGroup` | [Changing a billing group](#changing-a-billing-group) |

Three rules for every incident:

1. **Do not start with an empty database.** It opens without an error, every key is `NOT_FOUND`, and the counters begin at zero although the buckets are full.
2. **Do not delete anything by hand** in the tables or below `<managedPrefix>/g/` in a bucket.
3. **Do not remove a provider from the configuration** because it fails. Its objects would become `ROUTE_UNAVAILABLE`, and its cleanup would stand still.

## Prepare

- Take a snapshot regularly: `catalog.backup(file, { keys, wholeDatabase: true })`. With an `authorizer` this needs `admin`, and the backup of one namespace `export`. Everything written after the last one is lost if you ever need it, so the interval is the loss you accept. The backups of your database server serve as well, and usually lose less.
- Keep the snapshot with another provider and another account than the objects. Keep the key somewhere else than the snapshot.
- Keep the configuration of the client, with ids, buckets and managed prefixes. A snapshot has no credentials and no endpoints.
- Restore one on a clean machine now and then and measure how long it takes. Verifying it sends one request for every copy.
- Copies at several providers (`copies`) are not a backup. A mistaken delete reaches all of them.

## The route database is lost

1. Stop everything that writes, maintenance included. Stop the application if it would open a new, empty database.
2. If reading must go on, open the last snapshot. The database is not needed for this:

   ```ts
   const reader = await openRecovery(config, 'catalog.snapshot', { keys, maxAgeMs: 24 * 3_600_000 });
   const { body } = await reader.get('invoices/7.pdf');
   ```

   It has `get`, `head` and `list`, and cannot write. Objects that were replaced or deleted after the snapshot are missing or old. Signed links that are out go on working until they expire.

   Opening it asks no `authorizer`: whoever has the file, and the key if it is encrypted, may open it. After that every `get`, `head` and `list` asks the `authorizer` of `config` as usual, so pass the `principal` with each call. Its own user directory must not be in the lost database, or every answer is no.
3. Get the database back, the newest way first:
   - a backup or point-in-time recovery of the database server. Then follow [An old copy of the database](#an-old-copy-of-the-database);
   - the last snapshot. Then follow [Restoring a snapshot](#restoring-a-snapshot).
4. Start the application again and run maintenance.

Without any backup the names, metadata, tags and versions are lost for good. The bytes are still there: `imports.scan(provider)` lists them as `foreign`, with size and ETag, and `imports.adopt` puts one under a key that you choose, if your `contentPolicy` allows it. **Configure the managed prefix that the lost catalog had**: objects under another one are refused with `CONFLICT`, because they could belong to another database. **Encrypted objects are lost even if you have the key**, because the data key of each object, wrapped by yours, is only in the catalog.

## Restoring a snapshot

1. Make an empty database, or an empty namespace in an existing one. Anything else is refused with `CONFLICT`. A snapshot of the whole database needs an empty catalog. With an `authorizer` every restore needs `admin`.
2. Open a client on it with the same namespace, provider ids, buckets and managed prefixes. An id that means another bucket is refused with `CONFIG_CONFLICT`.
3. `await client.catalog.restore('catalog.snapshot', { keys })`. A file that is damaged or cut off, or a snapshot of one namespace with rows of another one, is refused with `INTEGRITY`, a wrong key with `KEY_UNAVAILABLE`, and no row is restored. The extensions of the snapshot are turned on in addition to those that the namespace has.
4. Verify it. `verifyRestore` asks the providers for the recorded copies, one request each, and compares size and ETag. It reads no content. One call looks at a bounded number (`maxItems`) and returns a `cursor` while some are left:

   ```ts
   let cursor;
   do {
     const report = await client.catalog.verifyRestore({ maxItems: 1000, ...(cursor ? { cursor } : {}) });
     for (const one of report.problems) console.log(one.problem, one.providerId, one.generation);
     cursor = report.cursor;
   } while (cursor);
   ```

   Counts and problems are those of one call: add them up. Store the cursor if the work may be interrupted. It belongs to the language that made it, and another one answers `INVALID_CURSOR`.

   | Problem | Meaning |
   |---|---|
   | `missing` | The bytes are gone: replaced or deleted after the snapshot. Restore the object from elsewhere, or delete the key |
   | `mismatched` | Size or ETag differ, so something else lies there, or the same bytes were [copied back with other tools](#a-bucket-or-directory-was-copied-with-other-tools). Run a scrub before you delete the key |
   | `unreachable` | The provider did not answer or is not configured. Repair that and verify again from the start |

   If everything at one provider is `missing`, look at bucket and managed prefix in the configuration before you believe it.

5. Until every provider has answered, **no bytes are deleted**, neither by `delete` nor by maintenance. Keys can be deleted, and their bytes go later. This holds for the restored namespace, or for all after a whole database. Deletions begin again with the last page, also if some copies are `missing`, but only if no copy on **any** page was `unreachable`. `deletionsResumed` in the last report tells. If it is false, repair the provider and begin again without a cursor.

   `verifyRestore({ acceptLoss: true })` ends the pause at once **and looks at nothing**. A key that was used again after the snapshot could then be deleted by an old row. Use it only when a provider is gone for good, after a walk that has shown you the rest.
6. Run maintenance, with the `contentPolicy` if you have one. Then scrub: only that reads the bytes and compares the SHA-256.

### What is lost

- **Objects written after the snapshot.** Their bytes are still in the bucket, are billed, and have no name. `imports.scan` shows them as `foreign`. They do not count against your limits: add them to `externalUsage` until they are gone.
- **Overwrites after the snapshot.** The old content is back in the catalog, but its bytes may be deleted already: `missing`.
- **Deletions after the snapshot.** The key is back. If its bytes were not deleted yet, **so is the content**. Delete again what had to be deleted, for example on a legal request: keep a list of those outside the database.
- **Retention and legal holds** that were set after the snapshot. Set them again before anything is purged.
- **Tickets and multipart sessions** that were begun later: `NOT_FOUND` when they are completed. The user uploads again.
- **Idempotency tokens** that were used later. A message that is delivered again is then stored again.
- **Revisions** go back and are given out a second time. An `ifRevision` that somebody has remembered can match another content, and a consumer of events that ignores old sequence numbers ignores new events. Reset such consumers.
- **Events and audit rows** after the snapshot. The chain of the audit goes on from its old end: compare it with the `head` that you have stored elsewhere.
- **Counters.** A snapshot of one namespace has no usage rows. Its bytes and objects are counted anew, its requests of the month are not. A snapshot of the whole database has the counters as they were.

What was under way when the snapshot was made is finished or cleaned up by maintenance.

### An old copy of the database

A backup of the database server knows nothing of `verifyRestore`, and nothing holds back the deletions. The safe way is to turn it into a snapshot first:

1. Start the server with the backup, reachable for nobody else.
2. Open a client on it, take `catalog.backup(file, { wholeDatabase: true })`, and close it. Run no maintenance.
3. Restore the file into an empty database as above, and verify.

If the backup is only seconds old and nobody has written since, you can use it directly.

## A provider is down

What happens without you:

- After three failures in a row the breaker opens for 30 seconds, for reads, writes and deletions separately, and in each process by itself.
- A new object goes to the next provider that has room, if its body can be sent again. A one-shot stream fails with `REPLAY_REQUIRED`.
- New content of an **existing** key stays with its provider and fails (`overwrite: 'pinned'`).
- An object with one copy cannot be read. With several copies, the next healthy one is read.
- Deletions of keys work. The bytes stay `pending` and are tried again, at most an hour apart.

What to do:

1. `health({ probe: true })` asks every provider once. Look at the status page of the provider.
2. For a longer outage set `mode: 'read-only'` for it with `reload`, in all processes. New writes then skip it at once instead of trying it first.
3. If existing keys must be written meanwhile, reload with `overwrite: 'relocate'`. The old bytes are deleted when the provider is back.
4. When it is back, set the mode to `active` and run maintenance until `remaining` is 0. Look at [uncertain writes](#uncertain-writes).

If it never comes back: an object whose only copy was there is lost. With several copies set the provider to `cordoned` and use `drain.step`: it makes the missing copies from the healthy ones elsewhere. What only the dead provider had stays in the report as failed. The provider cannot be detached while its deletions cannot be confirmed. Leave it in the configuration as `cordoned`.

If copies were marked `missing` while it was away and they are back, `scrub.scrub()` finds them: it also reads copies that are out of use, and takes one back when all its bytes match the recorded SHA-256.

If the **bucket** is gone (`NoSuchBucket`), nothing is marked and nothing counts as deleted, because a wrong name in the configuration looks the same. Reads go to another copy or fail with `ROUTE_UNAVAILABLE`, and deletions stay `pending`. If it was deleted on purpose, an empty bucket with the same name lets the deletions end.

## The directory of `fs` is missing

If the root directory of a provider with the driver `fs` is not there, every request fails with `PROVIDER_UNAVAILABLE`. That is meant: the usual reason is a disk that is not mounted. Nothing is reported as missing, nothing is released, and **the directory is not created again** while anything in the database, in any namespace, refers to it. Otherwise new files would land on the wrong disk and disappear below the mount.

1. Mount the disk. Then everything works again, without a further step.
2. If the disk is lost, restore its files into the same path from a backup and [run a scrub](#a-bucket-or-directory-was-copied-with-other-tools), because the ETags of restored files differ. Where there are other copies, an empty directory with the mode 0700 is enough: scrub marks what is gone, and repairs write it again. Objects without another copy are lost.
3. Do not make an empty directory to silence the error. Pending deletions would then be confirmed as done.

If a process is killed while it writes, a file `.bw-tmp-…` stays in the directory. A new write of the same object replaces it when it is older than an hour. Until then that write fails with `PROVIDER_UNAVAILABLE` and can be repeated.

## A bucket or directory was copied with other tools

You restored a bucket or an `fs` directory from a backup, or filled it again with `rsync`, `rclone` or a tool of the provider. The bytes are right, but ETags and versions are new. Every read of such an object fails with `INTEGRITY`, because a read cannot know whether something was exchanged.

1. Put the bytes where they were: the same bucket or path, and the same physical keys. For another bucket use a new provider id and `drain`. An id that means another bucket is refused with `CONFIG_CONFLICT`.
2. Start `scrub.scrub()` and run maintenance until the job is done, in every namespace that uses the bucket. For a single key `scrub.verify(key)` is enough. It reads each copy completely. If the content matches the recorded SHA-256, it records the new ETag and version, and reads work again. The revision stays the same.
3. What does not match becomes `quarantined`: go on with [a copy is damaged or missing](#a-copy-is-damaged-or-missing).

This needs a recorded SHA-256, and for encrypted objects the key. Without a hash nobody can tell whether the bytes are the right ones: compare them with a source that you trust and store the object again.

A scrub costs one full read of every object. Look at the prices for requests and traffic first.

## Credentials were rotated

The id of a provider stays the same. Only the credentials change.

1. Make the new key at the provider while the old one still works.
2. Give it to every process: with `reload(config)`, or with nothing at all if `credentials` is a function that reads your secret store. Its last answer is used until 60 seconds before `expiresAt`, or for 5 minutes without one, so keep the old key that long.
3. Check with `health({ probe: true })`.
4. Links and tickets were signed with the old key. As a rule they stop working when it is deleted. Wait as long as your longest `expiresIn` (300 seconds by default, never more than `maxTtl`), then delete the old key.

If the old key is dead already, calls fail with `PROVIDER_AUTH`. They are not repeated and do not go to another provider, because a wrong key is a mistake and not an outage. Nothing is blocked afterwards: the next call with the right key works.

## Credentials leaked

**The key of a bucket.**

1. Delete the key at the provider **now**. This also ends every link and every ticket that it has signed.
2. Give the new one to all processes. It should reach this bucket only ([security](security.md#permissions-of-the-bucket-key)).
3. Read the access log of the provider, if it has one.
4. Look for objects that were changed: `scrub.scrub()`, then maintenance until the job is done. It reads every object and compares the SHA-256. **An object without a recorded SHA-256 is protected less.** Its size and ETag are compared, which finds an ordinary replacement and not a careful one. If it has only one copy, the scrub then believes what it reads. These are direct and multipart uploads without a declared hash at providers that report none, and adopted objects. Replace them if you have doubts.
5. `imports.scan` shows what lies in the bucket and is not in the catalog (`foreign`, `external`).
6. Everything that was in the bucket may have been read. Encrypted objects are still secret if the encryption key did not leak.

**The user of the database.** Change it. The names, metadata and tags of all objects may have been read, and rows may have been changed. `audit.verifyChain()` finds changes in the audit, but whoever could write could also write a new chain: compare its `head` with the one you have kept elsewhere. If you doubt the rows, go back to a snapshot from before.

**The encryption key.** `transforms.rewrap` puts the data keys of all objects under a new key. This helps if the old key is to be retired. **It does not help against somebody who already had the old key and a copy of the database**: they may have unwrapped the data keys, and those stay the same. Such objects have to be encrypted again: copy each to a new key, or read and `put` it, which always makes a new data key. Then delete the old ones.

**A signed link.** Delete the object, or give it a new content, and run maintenance until the old bytes are gone. A link names one generation, not the key. Changing permissions in your application does nothing to a link that is out.

## Uncertain writes

`UNCERTAIN` means: the bytes may be stored, and nobody could find out whether they were or whether they were published. The error has an `operationId`.

1. Ask `transferStatus(operationId)`:

   | `state` | What happened |
   |---|---|
   | `committed` | It was published. The receipt is in the answer |
   | `verifying` | The bytes are there, and size and hash are right. Maintenance will publish them, unless another write was faster. With a `contentPolicy` it asks that first ([more](#uploads-wait-for-a-content-check)) |
   | `issued` | A direct or multipart upload that can be completed again |
   | `transmitting`, `uncertain` | Not known yet. Maintenance decides when the lease has ended |
   | `aborted`, `rejected`, `superseded`, `retryable` | It was not published. It can be written again |

2. Or repeat the call with the same `idempotencyToken`. It returns the receipt of the first call, or goes on where that one stopped, or answers `IN_PROGRESS`. A token belongs to its `callerScope`: with another one it is `IDEMPOTENCY_MISMATCH`.
3. Never repeat it without a token. Both can be published, one after the other, and the later one need not be the newer content.

The lease ends 30 seconds after the deadline of the operation, so 5 and a half minutes after its start by default. Then `runMaintenance` publishes what has proof, and gives up the rest. What may still arrive late is deleted at once and once more after an hour.

**A known limit.** A provider does not answer the first `PUT` of an object, the library finds the bytes there and publishes them, and the object is replaced within the hour. Its old bytes are then deleted once and not a second time. If the unanswered request still lands after that, bytes stay in the bucket that nothing refers to and no counter knows. They are never served. `imports.scan` shows them as `foreign`: compare now and then.

If the database is away for longer, `transferStatus` fails too. Bring it back first. The row is in it.

## Uploads wait for a content check

`CONTENT_CHECK_FAILED` has two reasons:

- **The `contentPolicy` threw or took too long.** The scanner is down or slow. Repair it. A `put` is repeated with a new token, a direct upload is completed again until its ticket expires, and a multipart upload is checked again by itself.
- **This process has no `contentPolicy`, and the upload was begun by one that has.** It is not published here, on purpose. Configure the same policy in **every** process that completes uploads or runs maintenance, in every language.

Uploads that wait after a crash:

```sql
SELECT namespace, kind, state, COUNT(*) AS waiting, MIN(created_at) AS oldest FROM bucketweave_transfers
WHERE last_error = 'CONTENT_CHECK_FAILED' AND state = 'verifying' GROUP BY namespace, kind, state;
```

Maintenance without a policy looks at them every 10 minutes, leaves them, and reports them as `remaining`. Their room stays reserved. One run of maintenance with the policy finishes them. Do not clear `last_error` by hand: that would publish content that nobody has checked. If you have given up your policy, run maintenance once more with the old one.

## Cleanup debt

Deleted, replaced and abandoned bytes count until the provider confirms that they are gone. `usage()` has `pendingCleanupBytes` and the age of the oldest open work. Some debt is normal: for an hour after an upload with an unknown end, for the time of a ticket and 15 minutes, for 7 days after a drain.

If it grows, look at the reasons. This only reads:

```sql
SELECT provider_id, last_error, COUNT(*) AS waiting, SUM(stored_size) AS bytes, MIN(created_at) AS oldest
FROM bucketweave_transfers WHERE state = 'pending' GROUP BY provider_id, last_error;
```

| `last_error` | Reason and remedy |
|---|---|
| none | Not due yet, or nobody runs [maintenance](#applications-without-traffic), or the provider is `read-only`: from such a one nothing is deleted. `cordoned` allows it. Or a restored catalog was not [verified](#restoring-a-snapshot) |
| `PROVIDER_AUTH` | The key may not delete. In a bucket with versions it must also be allowed to list and delete versions |
| `ROUTE_UNAVAILABLE` | The provider is `disabled` or not in the configuration any more: put it back, as `cordoned`. Or the bucket does not exist: see [a provider is down](#a-provider-is-down) |
| `PROVIDER_UNAVAILABLE`, `THROTTLED`, `TIMEOUT` | It is tried again, 30 seconds later at first and at most an hour |
| `PROVIDER_REJECTED` | The provider said yes, but the object is still there. Look for an object lock, or for versions that are on without the capability `versionedBucket` |
| `CONFLICT` | A route, a version or a copy still refers to the bytes, perhaps in another namespace or because of a retention or legal hold, or a restored catalog was not verified |

Then run `cleanup({ maxItems: 1000 })` until `remaining` is 0. These rows are never pruned and cannot be cancelled. Do not delete them: the bytes would stay at the provider, and nobody would know.

## A quota is used up

`NO_ELIGIBLE_PROVIDER` has a reason for each provider, and `explainWrite(key, { size })` tells it beforehand.

| Reason | Meaning | What helps |
|---|---|---|
| `INSUFFICIENT_STORAGE` | The object does not fit under the limit for `bytes` or `objects`. An overwrite needs room for both contents, a direct upload for twice the size | [Clean up](#cleanup-debt), delete, `lifecycle`, `versions.purge`, or another provider |
| `BUDGET_EXHAUSTED` | A limit for requests or traffic is reached | Wait for the next window, or add a provider |
| `SUSPENDED` | The provider itself said that a quota is used up. All providers of the billing group are left alone, in every process | Ends by itself after an hour. If one of your own limits with a window is reached too, at the end of that window. The event `quota.exhausted` names the metric in `outcome`, or `unknown` |
| `OBJECT_TOO_LARGE` | Too large for one request | `multipart` |
| `UNKNOWN_LIMIT` | `quotaMode: 'strict'` and no limit on bytes | Add one |

If the provider says "full" and `usage()` does not, somebody else uses the account, or the provider keeps deleted bytes. See [why the counters are not the invoice](providers.md#why-the-counters-are-not-the-invoice). Enter the difference as `externalUsage`.

To raise a limit, change `limits` for all providers of the group and open or reload with `adoptPolicy: true`. Without that it is refused with `POLICY_CONFLICT`, so that an old process does not bring back old limits. Remove `adoptPolicy` when all processes have the new ones.

Reading goes on when a quota is used up. The library counts reads and does not refuse them.

## A copy is damaged or missing

Size and ETag are compared before the first byte. A wrong copy found so is skipped for another one, or the call fails with `INTEGRITY`. The SHA-256 is known only at the end of a full `get`. By then the bytes have been handed out: do not use them before the stream has ended without an error. A range is not checked against the SHA-256, unless it covers the whole object.

`head(key, { verify: true })` asks the provider for size and ETag and reads nothing. It marks nothing either.

1. `scrub.verify(key)` reads every copy completely and says what it found. A copy with wrong bytes becomes `quarantined` and one that is gone becomes `missing`. Neither is used for reading any more.
2. With another healthy copy, reads go there at once. Maintenance, or `replicas.replicate(key)`, makes a new copy. It may write a missing one again at the same provider.
3. **A copy can come back.** A bucket that was restored, or a provider that lost objects for an hour, leaves copies marked that are good again. Scrub reads `missing` and `quarantined` copies too, and one whose complete content matches the recorded SHA-256 becomes `healthy`. Without a recorded SHA-256 it stays out of use.
4. Without a healthy copy the key fails with `INTEGRITY` or `ROUTE_UNAVAILABLE`. The library cannot make the bytes again. Look for an older version with `versions.list`, for the object lock or versions of the provider, or store the object again.
5. A quarantined copy stays as evidence and counts against the limits. When there are enough healthy ones, `replicas.trim(key, { includeQuarantined: true })` removes it.
6. One damaged object is seldom alone. Start `scrub.scrub()` for all.

An adopted object that somebody has changed in the bucket fails with `INTEGRITY` as well. The new content is never mixed with the old description. Delete the key, which leaves the bytes of an `external` object alone, and adopt it again.

`KEY_UNAVAILABLE` is not damage. The key that wrapped the object is not configured. Put it back.

## Moving the database

For example from SQLite to Postgres. The objects stay where they are.

1. Take a backup.
2. Make an empty database. Do not open a client on it. The user needs the right to create tables there. In a **MySQL** database that is being moved, or gone back from, the user also needs `LOCK TABLES` ([permissions](schema.md#permissions)). On Postgres the usual rights are enough. With an `authorizer` the calls that belong to a client need `admin`.
3. Run it once, from one place:

   ```ts
   await transferDatabase({ path: 'routes.sqlite3' }, { url: process.env.NEW_DATABASE_URL });
   ```

   Writes in the old database fail with `CATALOG_UNAVAILABLE` from now on, in all processes. Reads go on, and are not counted meanwhile. It first waits for every transaction that is open, by locking each table for a moment (`bucketweave_cursors` against readers too, so opening a client can wait briefly), and then for operations that have begun, up to 6 minutes by default. If they do not end, it fails with `IN_PROGRESS` and writes go on. Then it copies all rows, compares every table by count and hash, and cuts over.
4. Open the application with the new database and stop the old processes.

| Situation | What to do |
|---|---|
| It failed with an error that is final | Nothing. Writes go on in the old database. Repair the reason and begin again |
| It was interrupted: a crash, a timeout, a lost connection | The old database takes no writes. Call it again with the same arguments, and it goes on where it was |
| You want to give an unfinished move up | `rollbackTransfer` with the same arguments. Writes go on in the old database. A call that is still copying then ends with `CONFLICT` |
| It is done and you want to go back | Close the clients of the new database and call `rollbackTransfer`. If nothing at all was written there, the old one goes on as it was. Otherwise everything is copied back first, with the same waiting and comparing |

If you do not go back, the old database stays closed for writes for good. That is meant: a forgotten process cannot write to it. Do not remove `meta:fence` by hand. After the cutover that would give you two databases that both believe they are the right one.

## Applications without traffic

The library starts nothing by itself. Without maintenance, crashed writes, tickets that nobody used and undeleted bytes stay, and count against your limits.

- Call `runMaintenance` every few minutes from cron, a scheduled function or your job system, in one place or in many. An hourly call is enough where little is written.
- It works for **one namespace**, that of the client. Call it for each, also for a namespace that no application uses any more: its bytes count for the shared billing group.
- It needs the same `contentPolicy` as the processes that take uploads ([why](#uploads-wait-for-a-content-check)).
- One run does at most 100 items in 10 seconds. Repeat it while `truncated` is true. `nextDueAt` says when there is work again.
- Alert when it has not run, when `failed` does not go down, and when the oldest open work in `usage()` is older than a day (or 8 days after a drain).
- A paused or deleted project of a provider cannot be helped by this. Supabase pauses a free project after a week without activity.

An application that is to be switched off: delete its objects or move them (`drain`, `portability`), run maintenance until `remaining` and `dueLater` are 0, and only then remove its schedule and its configuration.

## Changing a billing group

The billing group says for whose allowance the bytes of a bucket count. **Stop all old processes before you change it.** A process with the old configuration would go on charging the old group, for example during a rolling deployment, and both groups would then be wrong.

The change is refused with `CONFIG_CONFLICT` while anything in the namespace refers to the bucket: an object, a version, a copy, an open upload or a deletion that is due. `adoptPolicy` does not help. So:

1. Add a second provider entry with a **new id** and the new group: another bucket, or the same one with another `managedPrefix` that is not inside the old one.
2. Set the old entry to `cordoned` and `drain.step` it into the new one, until the job is `done`. The source is deleted after 7 days, so that links stay good. If there are none, pass `linkGraceMs: 0`.
3. Do this in every namespace that uses the bucket. When `drain.verify` says that nothing is left in any of them, call `drain.detach` in each and remove the old entry.

Changing the **limits** of a group is something else: see [a quota is used up](#a-quota-is-used-up).
