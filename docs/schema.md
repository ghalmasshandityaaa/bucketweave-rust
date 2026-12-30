# The catalog

The catalog is a set of tables in SQLite, Postgres or MySQL that says which object lies where, what is under way, and what has been used of every limit. All engines (Rust, Go, Python, Node, and NestJS through Node) use the same tables. The normative text is `contract/v1` in the repository of each engine: the SQL files, and `schema/tables.json` with the meaning of every column.

**Back this database up.** Without it the objects are bytes without names. See [recovery](recovery.md).

**A bucket together with a managed prefix belongs to one database.** Two databases that use the same prefix in one bucket do not see each other's objects, and the default is `bw1` for all. Nothing warns you. To the one, the objects of the other are `foreign`: it can adopt them, and then delete them. So for a second database, also for tests or a copy of production, use another bucket or set another `managedPrefix`. Any number of applications may share one database.

Names of calls on this page are those of Node. [Portability](portability.md) has the others.

## Tables

All names begin with `bucketweave_`. The tables may lie next to those of your application, and other tables are never touched.

| Table | Migration | One row per | Grows with |
|---|---|---|---|
| `migrations` | `0001_core` | Migration that was applied | |
| `routes` | `0001_core` | Key, live or deleted | Keys. A deleted key stays for 30 days |
| `transfers` | `0001_core` | Write, ticket, multipart session, copy, or deletion that is due | Writes. Finished rows stay for 7 days |
| `usage` | `0001_core` | Billing group, metric and window | Little. Old windows stay for 400 days |
| `cursors` | `0001_core` | Small value, see below | Little |
| `versions` | `0002_versions` | Version of a key, or mark of a deletion | Versions you keep |
| `replicas` | `0003_replicas` | Copy of a version, the first one included | Versions times copies |
| `parts` | `0004_parts` | Part of a multipart session | Sessions |
| `jobs` | `0005_jobs` | Long work, such as a repair or a drain | Jobs. Finished ones are pruned |
| `outbox` | `0006_outbox` | Event | Changes. Acknowledged ones stay for 7 days |
| `audit` | `0007_audit` | Change, or call that was refused | Changes. **Never pruned**, because the rows are a chain |

Old rows are removed by `runMaintenance` only. Times are milliseconds since 1970 in UTC. Counters are 64-bit integers.

What is in it in plain text: keys, metadata, tags, content types, sizes, hashes, provider ids, physical keys. What is never in it: credentials, signed URLs, contents. Encryption keys of objects are stored only wrapped by your own key.

### Values in `cursors`

| Name | Meaning |
|---|---|
| `meta:target:<provider id>` | Which bucket this id means. Another one is refused with `CONFIG_CONFLICT` |
| `meta:scope:<fingerprint>` | For which billing group the bytes of a bucket count |
| `meta:place:<fingerprint>` | Which bucket a target is in, whatever its managed prefix: a hash of driver, endpoint and bucket name. Written when a client opens and never removed, not even by `drain.detach`. Scans and imports need it to find what other namespaces keep in the same bucket. Without the row, a target counts as being in the same one |
| `meta:group:<group>` | Hash of the limits of a group. Other limits are refused with `POLICY_CONFLICT` unless you set `adoptPolicy` |
| `meta:features` | Extensions the namespace uses |
| `meta:versions` | `enabled` or `suspended`: whether the namespace keeps old versions. A first retention or legal hold writes `suspended` and never replaces `enabled` |
| `meta:audit` | Number and hash of the last row of the audit |
| `meta:fence` | Writes are paused, because the database is being moved or was moved away. Every write reads it |
| `meta:cutover` | The move is done. In both databases, with the same value |
| `meta:copy` | How far an unfinished move has come. In the new database |
| `meta:restored` | A backup was restored and not verified yet: no bytes are deleted |
| `rr:…`, `wrr:…`, `adaptive:…` | Where the strategies stand |
| `breaker:<fingerprint>:write` | A provider said that its quota is used up: no writes until then |

The rows about places, groups, quotas, moves and the restore of a whole database have the empty namespace.

### Bounds

All tenants of a billing group share its counters, and a 64-bit counter must never overflow.

| Value | At most | Over it |
|---|---|---|
| Size of an object or part, bound of a range | 2^50 bytes (1 PiB) | `INVALID_ARGUMENT` |
| `max` of a limit, `externalUsage`, `maxObjectBytes`, `maxPutBytes` | 2^62 | `INVALID_CONFIG` |
| `committed` and `reserved` bytes of a group together, also without a limit | 2^62 | The providers of the group are excluded with `INSUFFICIENT_STORAGE` |
| Sizes and counters of a snapshot | The same | `INTEGRITY`. Nothing is restored |

A full group is still possible, by many open tickets for large sizes: see [security](security.md#sizes-that-a-browser-declares). If you add up `usage` yourself, do it in a decimal type: several rows together can pass 2^63.

### Audit rows

A row is written for every change that raises the revision of a key (also one by drain, repair or scrub), for permanent deletes, adoption, retention and legal hold, turning versions on and off, changes of a bucket, backup, restore, export and moves of the database, and for every call that was refused. `revision` is the one after the change. `details` is `{}` except:

| Row | `details` |
|---|---|
| Retention | `mode`, `until` (milliseconds as text) |
| Legal hold | `legalHold`: `true` or `false` |
| Adoption | `ownership` |
| New wrapping of a data key | `kid`, the new one |
| Action `admin` | `change`: `enable-versions`, `suspend-versions`, `create-bucket`, `delete-bucket`, `set-cors`, `set-versioning`, `expire-staging`, `backup` (whole database), `restore`, `verify-restore`, `transfer-database`, `rollback-transfer`, `detach` |

`origin` is added when `runMaintenance` (`maintenance`) or an import (`import`) did it. A job that your code runs itself has none. A backup of one namespace and an export of objects are rows of the action `export`. A move of the database is in the chain of the new database, and going back in that of the old one.

### A mark in `last_error`

`last_error` in `transfers` is the code of the last failure, with one exception. `CONTENT_CHECK_FAILED` in a row whose state is `issued` or `verifying` is **not** a failure: it says that a content check is required and has not been passed yet. Only a client with a `contentPolicy` publishes such a row ([security](security.md#content-checks-in-every-process), [why](adr/0008-content-checks.md)). Leave it out when you count errors:

```sql
SELECT state, last_error, COUNT(*) FROM bucketweave_transfers
WHERE last_error IS NOT NULL AND NOT (last_error = 'CONTENT_CHECK_FAILED' AND state IN ('issued', 'verifying'))
GROUP BY state, last_error;
```

### Do not edit

Do not edit rows by hand. Usage, transfers and routes belong together, and a changed row can release bytes that are still stored. `usage()`, `transferStatus` and `inspect` show what is there. Reading with SQL is fine.

## Creating and updating

| `migrations` | At open | First use of an extension |
|---|---|---|
| `auto` (default) | Creates what is missing | Creates its table |
| `validate` | Runs no DDL. `SCHEMA` when something is missing | `SCHEMA` when its table is missing |
| `manual` | As `validate`, but the client can be made, so that you can call `migrate()` | As `validate` |

- Any number of processes, in any language, may open a database at once, also an empty one. They wait for each other. Each locks the rows in `cursors` one at a time and in the same order, by the bytes of namespace and name, so that they cannot block each other for good. If you lock rows of these tables in a transaction of your own, you can break that.
- An interrupted migration can be repeated. All statements are `IF NOT EXISTS`, and the row in `migrations` comes last.
- The checksum of every applied file is compared at open. `SCHEMA` with "checksum drift" means that somebody applied a changed file. Do not change the checksum: find out which file it was.
- There is no down migration. Take a backup before an update.

### Extensions

| Feature | Turned on by | Migration |
|---|---|---|
| `versions` | `versions.enable`, `retention.set`, `retention.setLegalHold` | `0002_versions` |
| `replicas` | `copies` above 1, `replicas.*`, a scrub that finds a bad copy | `0003_replicas` |
| `parts` | `multipart.begin` | `0004_parts` |
| `jobs` | Every job: drain, scrub, backfill, sync, prefix moves, lifecycle and import by job, `allowDeferred` | `0005_jobs` |
| `outbox` | `outbox.enable` | `0006_outbox` |
| `audit` | `audit.enable` | `0007_audit` |
| `transforms` | `transforms` in the configuration | none |

A feature is turned on for a **namespace**, by the first call or configuration that needs it, and never by a read. It cannot be turned off again. From then on every engine follows its rules in that namespace, also one whose configuration does not mention it: versions are kept, every copy is deleted, events and audit rows are written. Versioning can be suspended.

A feature that nobody uses has no table and costs no query.

## Compatibility

Each migration records the lowest schema version that may still read (`min_reader`) and write (`min_writer`).

| An engine finds | It |
|---|---|
| A migration it does not know, which still allows it | Works |
| One that needs a newer writer | Reads. Writes fail with `SCHEMA` |
| One that needs a newer reader | Fails with `SCHEMA` |
| A feature it does not know in its namespace | Reads. Writes fail with `UNSUPPORTED` |
| An encrypted object, without support for `transforms` | Fails with `UNSUPPORTED` for that object |

So update all applications that share a namespace **before** one of them turns on a new extension. SQL files, test cases and error codes of a published contract version are never changed. A change is a new file.

## Several languages on one database

- Use the same contract version everywhere. `inspect()` returns `contractVersion`, `schemaVersion` and `catalogVersion` for a health check at start.
- Give the same id to the same bucket everywhere. If two applications mean different buckets by `r2`, the second one is refused.
- Give the same `limits`, `externalUsage` and `billingGroup` to providers of one group everywhere. `externalUsage` is not recorded, so nobody notices a difference.
- Limits are per billing group and count over **all** namespaces. Keys, versions, jobs, events and maintenance are per namespace. Before bytes are deleted, the references and holds of all namespaces are looked at.
- Rows left by a crashed process of one language are finished by maintenance in any other.
- `strategy`, `rules` and `overwrite` may differ between applications. `policyRevision` in a route tells which policy placed the object.
- Configure the same `contentPolicy` in every application that completes uploads or runs maintenance ([security](security.md#content-checks-in-every-process)).
- An encrypted object needs the same keys, under the same names, in every application that reads it.

## Permissions

The library needs no more than this. The user of your application does not need to create tables if a deployment step does.

Postgres:

```sql
-- The deployment step. It calls migrate() and becomes the owner of the tables.
GRANT CREATE, USAGE ON SCHEMA public TO app_migrate;

-- The application, with migrations: 'validate'. Run this after migrate().
GRANT USAGE ON SCHEMA public TO app_runtime;
GRANT SELECT, INSERT, UPDATE, DELETE ON
  bucketweave_migrations, bucketweave_routes, bucketweave_transfers, bucketweave_usage, bucketweave_cursors
  TO app_runtime;
-- And the same for the tables of the extensions you use, such as bucketweave_versions and bucketweave_jobs.
```

MySQL, for a database `app`:

```sql
GRANT CREATE, SELECT, INSERT, UPDATE, DELETE ON app.* TO 'app_migrate'@'%';
GRANT SELECT, INSERT, UPDATE, DELETE ON app.* TO 'app_runtime'@'%';

-- Only for moving the database, for the user that does it. Take it back afterwards.
GRANT LOCK TABLES ON app.* TO 'app_migrate'@'%';
```

- Name the extensions in that step, for example `migrate({ features: ['versions', 'jobs'] })`, because with `validate` their first use creates no table. In Node and Go this also turns the extension on for the namespace. In Python it only creates the tables. In Rust name them with `Config::feature`, which turns them on when a client opens.
- [Moving the database](recovery.md#moving-the-database) locks every table for a moment. On Postgres the rights above are enough. On MySQL it needs `LOCK TABLES`, in the old database, and for going back in the new one too.
- Whoever may write to these tables can change limits, routes and the audit. Do not share the user with other programs.
- SQLite has no users. The library creates the folder with mode 0700 and the file with 0600.

## Which database

| Where the application runs | Use |
|---|---|
| One machine, with a disk that stays | SQLite, the default |
| Several machines or containers | Postgres or MySQL |
| Serverless functions | Postgres or MySQL |
| Tests | SQLite in a temporary folder |

**File systems that do not last.** In a serverless function, or in a container without a volume, `./.bucketweave/routes.sqlite3` is gone with the instance, and with it the names of all objects. The next instance starts with an empty catalog and reports no error, because an empty catalog is a valid one. The library cannot know what you intend, so it goes on. On Linux `inspect()` has `EPHEMERAL_STORAGE` in `warnings` when the file lies on `tmpfs`, `ramfs` or `overlay`, the file system of a container: check that at start in production. Other systems, and folders that something else empties, are not noticed. `:memory:` is refused unless you set `allowEphemeral`.

**SQLite is for one machine.** Several processes on it are fine. Do not put the file on a network file system: locks do not hold between hosts there, and limits and routes would break. On Linux such a path is refused with `INVALID_CONFIG` for `database.path`. It is found by the type of the mount, after symbolic links: NFS, SMB/CIFS, Ceph, Lustre, GPFS, BeeGFS, AFS, GlusterFS, and SSHFS, s3fs, rclone and gcsfuse. **Not detected**: macOS and Windows, a type that is not in this list, a share that a virtual machine or a container shows as a local folder, a system without a readable `/proc/self/mountinfo`, and a connection that you open yourself and pass in.

- For the file it opens, the library uses WAL with `synchronous=FULL`. Next to the file there are `-wal` and `-shm`. Copying only the main file while a process runs gives a broken backup: use `catalog.backup`.
- Of a connection that you pass in, only `busy_timeout` is set. Turn on WAL yourself if several processes use it.
- With a server database, times come from the clock of the server. Machines with wrong clocks do not disturb each other.
- Transactions are short, and none is open while a provider is contacted. A small pool is enough. A pooler in transaction mode was not tested.
