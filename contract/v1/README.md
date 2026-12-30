# BucketWeave contract v1

The same files, byte for byte, are in every BucketWeave engine. `SPEC.md` is the text; the rest is its data and its executable form. If the text and a vector disagree, report it and do not pick one.

| File | What it is | How an engine uses it |
|---|---|---|
| `SPEC.md` | Behavior | Implement it |
| `EXTENSIONS.md` | What the extensions of section 16 store, so that engines can continue each other's work | Implement the part of each extension the engine has |
| `schema/{sqlite,postgres,mysql}/*.sql` | DDL. Statements are separated by a line holding only `--;;` | Embed, split at `\n--;;\n`, run one statement at a time |
| `schema/manifest.json` | Migrations in order, with the path (below `schema/`) and SHA-256 of each file | Embed. Compare with `bucketweave_migrations` |
| `schema/tables.json` | Columns with logical type, nullability, size and meaning, keys and indexes | For tests, tools and documentation; no need to parse SQL |
| `providers.json` | Presets, templates, local test profiles, and the numeric defaults of the specification | Embed |
| `errors.json` | Error codes with their fixed messages, planner reasons, failure classes, upstream code lists | Embed |
| `vectors/*.json` | Test cases with expected results | Run every case of every file in the test suite |

## Versions

- `contractVersion` changes when behavior changes. Vectors, SQL files and error codes of a published version are never edited.
- `schemaVersion` changes with the tables. A new migration is a new file; `minReader` and `minWriter` say which older engines may go on.
- `catalogVersion` (`date.number`) of `providers.json` changes whenever a provider's published terms were read again. It can change inside one contract version.

## providers.json

`endpoint` placeholders are `{accountId}` and `{region}`; `null` means the caller gives the endpoint. `region.rule` is `fixed` (always the default), `default` (used when the caller gives none) or `required`. `operations` maps every adapter operation to its metric; `null` is an operation that is free or has no class. A `requests` limit counts every operation, mapped or not. `maxPutBytes` is the largest single PUT or CopyObject, `maxObjectBytes` the largest object by any means. They and `maxPresignSeconds` are `null` when the provider documents none; without a documented maximum, 604800 seconds (the SigV4 limit) applies. `kind` is `preset`, `template` (no limits, the caller adds them) or `local-test`. `units` says how the provider defines GB. Byte counts are decimal strings.

## schema/tables.json

Types: `int64`; `text`; `bytes-key` (compared and ordered as raw UTF-8 bytes; MySQL returns bytes); `json` (canonical JSON kept as text). `maxBytes` is the column size in MySQL. No column has a default: every insert names every column that is not nullable.

With several copies, each target gets a `bucketweave_replicas` row in state `writing`, holding its own charges, in the admission transaction. That row makes an interrupted copy recoverable.

## Vectors

Every file is `{contractVersion, name, description, cases:[{name, input, expected}]}`. Integers that can pass 2^53 are decimal strings. An absent field means absent, not null. `expected.error` is the error code. Where a file has several `kind`s, the description names them.

### placement.json and adaptive.json

`input`:

- `now`: ms.
- `policy`: `strategy`, `pool`, `overwrite`, `copies`, `minWrites`, `allowDeferred`, `quotaMode`, `policyRevision`, `rules`.
- `request`: `namespace`, `key`, `mode` (`stream`, `direct`, `multipart`, `streamed-copy`), `size` (logical), `storedSize` (S of the charge table, when it differs), `partSize`, `contentType`, `tags`, and the filters `providers` and `labels`. An empty `providers` list allows none.
- `providers`, in config order: `id`, `mode`, `priority`, `weight`, `billingGroup`, `domain`, `labels`, `maxObjectBytes`, `maxPutBytes`, `capabilities`, `operations`, `limits`, `externalUsage`, `costs`; and what the engine observed: `leased`, `breakerOpen` (class write), `throttledUntil`, `suspendedUntil` (ms), `sample`.
- `usage`: one row per group, metric and limit window, already summed over the stored window ids. A missing row is zero.
- `cursor`: stored value of the strategy, absent when there is none.
- `current`: provider ids holding the live object; absent for a new object.
- `customOrder`: what the caller's function returned.

`expected`: `decision` as in section 8.5, `ranking` (all eligible targets in order), `cursor` (value to store; absent when nothing is stored, as after a pinned overwrite).

The first case of `adaptive.json`, worked out for a 1000 byte object:

| | a | b | c |
|---|---|---|---|
| Limit, used | 10000, 3000 | 10000, 8000 | none |
| Sample | 200 ms, 10500 ppm failures | 100 ms, 0 ppm | cold |
| C | (7000 - 1000) * 1000 / 10000 = 600 | (2000 - 1000) * 1000 / 10000 = 100 | 500 |
| L | 1000 * 100 / 200 = 500 | 1000 * 100 / 100 = 1000 | 500 |
| H | floor((1000000 - 10500) / 1000) = 989 | 1000 | 900 |
| P | 1000 * 3 / 3 = 1000 | floor(1000 * 2 / 3) = 666 | floor(1000 * 1 / 3) = 333 |
| 3C + 3L + 3H + P | 1800 + 1500 + 2967 + 1000 = 7267 | 300 + 3000 + 3000 + 666 = 6966 | 1500 + 1500 + 2700 + 333 = 6033 |

`a` is first. Had `b` been chosen last time, it would need at least 7267 - 300 = 6967 to stay first, and misses it by one.

### transform.json

The keys and nonces are fixed test values and protect nothing. Byte `i` of a plaintext is `(i * 7 + floor(i / repeat)) mod 256`. Compare sealed bytes for codec `none` only: zstd compressors give different valid output, so test zstd by decoding the fixtures and by a round trip.

### retry-delays.json

`u` is what the injected `random` returns. Kind `catalog` is the transaction retry of section 5.1: the same formula with 10 ms and a cap of 200 ms.

### attempts.json

One operation against scripted answers. `targets` are the eligible ones in rank order. `puts` are the results of the upload requests in the order they are sent, `heads` those of the reconciling `HEAD` requests. A result is `ok` (`HEAD`: size and MD5 fit), `absent`, `different` (both `HEAD` only) or a failure class; `retryAfterMs` may accompany `throttled`. `expected.requests` lists every request: `identity` counts the physical identities (generation and key) from 1; `wait` is what precedes the request, `none`, `backoff` (section 9 formula) or `retry-after`. A request after `backoff` has `capMs`, the upper bound of the random delay. `result` is `verifying` or `error`; `cleanup` lists every abandoned identity, each of which gets a cleanup row (SPEC section 6); `late` is true where a PUT of unknown outcome sets `final_after = now + 1 h`.

### portable-forms.json

`value` is the form a client sees. Build your native type from it, serialise that, and write the result as canonical JSON: it must be `text`. So extra members, `null`, a number instead of a string or a time as text all fail.

### sqlite-filesystems.json

`mountinfo` is the text of `/proc/self/mountinfo`, `path` an absolute path without symbolic links. `verdict` is `refused`, `ephemeral` (allowed, with the warning) or `ok`; `type` is the file system type that was found, absent when no mount point holds the path.

### quota-suspensions.json

`limits`, `usage` and `externalUsage` are those of the billing group, in the form of `placement.json`, at the time `now` of a refusal of class `quota`. `until` is the value to store, `metric` the `outcome` of the event.

### content-checks.json

`state` `verifying`: what becomes of such a row, in the first run as in a recovery. `state` `issued`: may this client complete the upload; `action` is `complete` or `refuse`, decided before any request, and only whether there is a policy counts. `marked`: the row has `last_error` = `CONTENT_CHECK_FAILED`. `policy`: `none` when this client has no content policy, else what it answers: `allow`, `deny` or `fail` (it threw or timed out). `action` is `publish`, `reject`, `reissue` (back to `issued`, SPEC section 11) or `leave` (the row stays `verifying` without a lease, `nextInMs` from now). `code` is what a call gets.

### bounds.json

Kind `size`: a declared size. Kind `range`: a range on an object of `size` bytes. Kind `config`: one configuration field and its value; `limits.max` is the `max` of a limit on `bytes`. Kind `counter`: `rows` are the usage rows that count for one limit (one for each day of a `rolling` window), `charge` is what the operation adds to the group, `max` and `externalUsage` are absent when not configured. `fits` false gives the `reason`; `available` is before the charge.

### open-locks.json

`providers` as in the configuration, `addsFeature` true when this open activates a feature. `locks` is the order of the rows as `[namespace, name]`.

### import-keys.json

`key` is an upstream key that a target with `managedPrefix` and `targetFp` is to scan or adopt. `rows` are what the catalog has, of any namespace: `table`, `targetFp`, `physicalKey`, and for `transfers` `state` and perhaps `stagingKey`. `places` maps the `target_fp` of each `meta:place` row to its value; short names stand for the hashes. `scan` is the mark; `error` is what `adopt` and `importCopy` give, absent when they go on.

### multipart-parts.json

Kind `part`: may part `number` with `partSizeGiven` bytes be signed, uploaded or copied. Kind `complete`: `present` are the numbers found upstream, each with the right size.

### audit-details.json

What was done to the exact text of the column `details`, and the value of `action` where the contract fixes it.

### snapshot.json

Kind `write` gives header and rows and the exact file. Kind `read` gives a file and what comes out: the table and row count, or an error. The encrypted example uses codec `none`, so it must also come out byte for byte.

### tickets.json

`signedHeaders` is the exact set the signature covers. `headers` is `ticket.headers`: `content-length` and `host` are left out because a browser does not let a script set them.

### list-pages.json

`keys` of an expected page are the keys of its `objects`.

## Points in EXTENSIONS.md that are easy to get wrong

- A dedupe key is at most 128 bytes, so `import` hashes target and prefix together.
- `final_after` does not delay a deletion, it repeats it. To keep the source of a drain alive for signed links, use `next_at`.
- A copy made by a job keeps the generation and so has the same physical key on a target. Never choose a target where a cleanup row for that generation is pending.
- In an encrypted snapshot `chunks` and `footer` are read from the end of the file, not from the header.
- MySQL evaluates `SET` from left to right: change `fence` before `lease_owner`.
- A statement that takes a lease compares the owner as it was read. The fence does not change with a first lease, so two callers that read the same free row would both succeed.
- Cancel a call at every `await` and every statement, on Postgres and MySQL too, and use the pool afterwards. A driver may forget a `BEGIN` that was cancelled, and the next user of that connection works inside a transaction that nobody commits.
