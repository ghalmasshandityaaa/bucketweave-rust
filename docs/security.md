# Security

What the library protects, what stays with your application, and where each of them ends. To report a vulnerability see `SECURITY.md` at the top of the repository. Names of calls are those of Node; [portability](portability.md) has the others.

Nothing here was tested against a live provider. Behavior of hosted providers comes from their documentation ([providers](providers.md)).

## Trust boundaries

| Party | Trusted with | Not trusted with |
|---|---|---|
| Your application | Everything. It passes the configuration, the credentials and the identity of the caller. Whoever can call the client without an `authorizer` can do everything | |
| The caller, named by `principal` | What your `authorizer` allows, asked for each call | Naming itself. Take `principal`, `callerScope` and `attributes` from the session, never from the request |
| The holder of a ticket | Sending bytes of the declared length and type to one staging key until the ticket expires, as often as it likes | The content, and what it says about the upload |
| The holder of a link | Reading one generation of one object until the link expires | Keeping the link to itself |
| A provider | Storing bytes, and telling size, type and ETag | Returning the right bytes: every read compares size and ETag before the first byte, and a full read the SHA-256, where they are recorded. Keeping them secret, unless you use `transforms` |
| The database | Which object exists, where it lies, limits, permissions of versions | Keeping credentials: it gets none |
| Other processes on the same tables | The same as your application | |

## Threats

The numbers refer to the [OWASP Top 10:2025](https://owasp.org/Top10/2025/) (A) and the [OWASP API Security Top 10:2023](https://owasp.org/API-Security/editions/2023/en/0x11-t10/) (API).

| Threat | OWASP | What the library does | What you have to do |
|---|---|---|---|
| A user reads or changes the object of another one | A01, API1 | Asks the `authorizer` before every lookup, again when an upload is completed and before anything is published. Source and destination of a copy are asked separately. If it throws, the answer is no | Write the `authorizer`, also for [calls about many keys](#calls-about-many-keys). Put keys below a prefix of the user or tenant that your server chooses |
| Somebody learns that a key exists | A01, API1 | `ACCESS_DENIED` does not say whether the key exists. An upload of another `callerScope` is `NOT_FOUND`, and its idempotency token is `IDEMPOTENCY_MISMATCH` | Give the same answer for "denied" and "not found" if keys can be guessed |
| A user calls an administrative function | A01, API5 | Separate actions for `admin`, `maintain`, `export`, `audit`, `permanent-delete`, `bypass-retention` | Map them to roles ([table](#who-may-do-what)). Ask for a second factor for what cannot be undone |
| Internal fields leak, or are set by the caller | API3 | Tickets and receipts have a fixed form. Errors hold codes, ids and fixed texts | Pass on only what the browser needs. Do not send `providerId` or error messages to it. Read only the fields you expect |
| Weak or stolen sessions | A07, API2 | Refuses calls without a `principal` when there is an `authorizer` | Login, sessions, expiry, second factor |
| Forged requests from other sites | A01 | Nothing: it has no HTTP handlers | See [CSRF](#csrf) |
| Credentials in logs, errors or dumps | A02, A04, A09 | They are in no message, event, row, debug output or serialised form. The error of the SDK is only behind a separate accessor | Do not log that accessor, the debug output of an SDK, or whole requests and answers |
| Unencrypted transport | A02, A04 | Refuses `http:` endpoints without `allowInsecure`. Certificates are checked, and a wrong one is not retried | Never set `allowInsecure` outside a test. Use TLS to the database too |
| Public buckets | A02, API8 | Never sets a public ACL or policy, and creates no bucket unless you call `admin.createBucket` | Block public access in the settings of the bucket |
| SQL injection | A05 | Values are always parameters. Names of tables and columns are constants | |
| Path traversal | A05 | A key is never part of a path or an upstream name. Those are random. The `fs` driver checks every segment and follows no links | Do not use a key as a file name when you save a download |
| Header injection in links | A05 | Control characters in `responseContentDisposition` and `responseContentType` are `INVALID_ARGUMENT` | Quote or encode file names in `Content-Disposition` |
| Requests to internal addresses | A01, API7 | Fetches no URL that a caller gives. Endpoints come from the configuration only, and redirects are not followed | Do not let tenants enter an `endpoint`. The library does not block private addresses |
| A ticket is used to copy another object | A01, A08 | See [the copy guard](#the-copy-guard) | Test a provider before you override a capability |
| The file is replaced after the check | A06, A08 | Copies what it has seen, on the condition of its ETag, to a key that no ticket can write. Checks and publishes the copy | |
| Harmful files | A08, API10 | Compares length, type and a given hash. `contentPolicy` sees the content before anybody can read it, and fails closed | See [untrusted uploads](#untrusted-uploads). Configure it [in every process](#content-checks-in-every-process) |
| Costs and exhausted quotas | A06, API4, API6 | Reserves room before it hands out a ticket. Limits per billing group hold over all processes. Bounded lists, buffers, retries and deadlines | Limit tickets per user, and requests per address: the library has no limit per user. Check every size that a stranger declares ([more](#sizes-that-a-browser-declares)) and cap [ranges](#ranges-over-http) |
| Bytes are deleted that somebody still needs | A01, A08 | Looks for routes, versions, copies, retention and legal holds of **all** namespaces before it deletes ([more](#several-namespaces-in-one-bucket)) | Do not delete below the managed prefix by other means |
| Damaged or exchanged objects | A08, API10 | Size and ETag before the first byte, SHA-256 at the end of a full read, `scrub`, authenticated encryption with `transforms` | Do not use bytes before the stream has ended. Declare a `sha256` where you can |
| Two writers, crashes, repeated messages | A10 | One guarded publication, leases, fences, idempotency tokens, `UNCERTAIN` instead of a guess | Use tokens for messages. Never repeat `UNCERTAIN` blindly |
| Forged webhooks | A08, API10 | `signWebhook` and `verifyWebhook` | See [webhooks](#webhooks) |
| Somebody hides what they did | A09 | Events, and `audit`: a chain of hashes, written in the transaction of the change | Keep its `head` outside of the database. Alert on failures. The library keeps no log by itself |
| A compromised package | A03 | Few dependencies, loaded on use | Pin versions and hashes, and scan them |
| Forgotten buckets, namespaces and versions | API9 | `inspect`, `usage`, `effectiveConfig`, `imports.scan` | Keep a list. Run maintenance for every namespace |

## Who may do what

The `authorizer` gets an action with each call. These are the ones that are easy to give away by mistake:

| Action | Also covers |
|---|---|
| `write` | Setting a retention or making it longer, and setting a legal hold. Whoever may write can so keep bytes that cost money |
| `bypass-retention` | Shortening a governance retention, lifting a legal hold. A compliance retention cannot be shortened by anybody |
| `permanent-delete` | Deleting one version for good, or purging old ones |
| `export` | A backup of **one** namespace: all its keys, metadata and tags |
| `admin` | A backup of the **whole database**, because it holds every namespace. Every restore, moving the database and going back, bucket settings, `versions.enable` and `versions.suspend` |
| `maintain` | `usage`, `health`, `inspect`, `reload`, `runMaintenance` |

**Moving a database without a client asks nobody.** In Node, `transferDatabase` and `rollbackTransfer` are functions of their own that take two databases and no `authorizer`. Whoever has the credentials of both databases is the administrator. Do not call them from code that a user can reach. In the other languages they belong to a client and ask `admin`.

If a retention or a legal hold changes between the question and the lock, the call fails with `CONFLICT` and is not decided on old facts. Repeat it.

### Calls about many keys

`list`, `movePrefix`, export, the import of a prefix, sync, lifecycle, backfill and scrub ask **once, with `prefix` and without `key`**. A yes covers everything below the prefix, now and while the job runs. No single object is asked for later, also not one that is under another rule of yours.

- Handle a request that has a `prefix` and no `key`. If your `authorizer` looks at `key` only, it must say no here. If you deny single keys, deny every prefix that could contain such a key too: nobody asks about the key later.
- An empty prefix means the whole namespace. Compare with `startsWith` on a prefix that ends in your separator: `users/7/` and not `users/7`, which also covers `users/70/`.
- Work that maintenance goes on with also asks `maintain`, which can come with neither `key` nor `prefix`. That is a question for operators, not for users of one tenant.
- `movePrefix` asks `copy-source` and `delete` for the source prefix and `copy-destination` for the destination prefix. Sync and import also ask `write` in the namespace they write to.
- `imports.adopt`, `imports.importCopy` and `portability.importObjects` are not such calls: their keys come from you or from the input, so they ask for each `key`. `importObjects` asks `write`, like `put`. A key that you refuse is reported as failed with `ACCESS_DENIED`, and the others go on.
- A job goes on in `runMaintenance`, under the permission of whoever runs that. Taking a permission away does not stop a job that has begun: use `jobs.cancel`.

### Several namespaces in one bucket

**A bucket together with a managed prefix belongs to one database.** Two databases with the same prefix in one bucket, by default `bw1` for both, do not see each other's objects, retentions and legal holds. Either can adopt an object of the other and delete it. Give each database its own bucket or its own `managedPrefix`.

A namespace separates names. It is **not** a wall between tenants who do not trust each other: whoever can open a client can choose the namespace, and limits, the database and usually the bucket key are shared.

What the library does hold across namespaces: before bytes are deleted it looks at the routes, versions and copies of all namespaces, and at their retentions and legal holds, whichever extensions the calling namespace uses. An object that another namespace refers to is not deleted, and cannot be adopted, imported or drained onto (`CONFLICT`). So a purge in one namespace cannot take away what is held in another one. This works only within one database.

**The same bucket under different managed prefixes** is recognised too, by driver, endpoint and bucket name. `imports.scan`, `imports.adopt`, `imports.importCopy` and the import of a prefix look at what all namespaces keep in the whole bucket. A key that is in use is `managed` in a scan, and `CONFLICT` for the others. So is a key that has the form of an object or an upload of this library under another managed prefix, with or without a row, because it may belong to another database.

**Different names of one bucket cannot be recognised.** A custom domain, an IP address or a second host name of the same store is another bucket to the library, and somebody could adopt an object there and then delete it. Use the same endpoint and bucket name everywhere. **Tenants who do not trust each other need separate buckets, or bucket keys that reach only their own prefix.**

## Permissions of the bucket key

Make one key per application and bucket, for the prefix `<managedPrefix>/*` where the provider can limit it. On AWS the application needs:

| For | Actions |
|---|---|
| Everything | `s3:GetObject`, `s3:PutObject`, `s3:DeleteObject`, `s3:ListBucket` |
| Multipart | `s3:AbortMultipartUpload`, `s3:ListMultipartUploadParts`, `s3:ListBucketMultipartUploads` |
| Buckets with versions | `s3:GetObjectVersion`, `s3:DeleteObjectVersion`, `s3:ListBucketVersions` |
| `providerEnforced` retention | `s3:PutObjectRetention`, and `s3:BypassGovernanceRetention` to shorten a governance one. A legal hold is kept by the library only |

`s3:ListBucket` is needed although the library does not list in normal operation: without it AWS answers 403 instead of 404 for an object that is not there. Then no deletion can be confirmed and no lost answer can be cleared up.

Bucket settings (`admin.*`) need more. Give those rights to a key of its own that only your deployment uses. This list comes from the documentation of AWS and was not tried there.

A Supabase S3 key ignores row level security. Keep it on the server.

## Direct upload from a browser

Three steps, and each trusts only what it can check:

1. **Your server gives out a ticket.** It knows the user from the session, chooses the key itself, and checks the wanted size and type against what it allows. `callerScope` binds the upload to the user.
2. **The browser sends the file to the provider.** Nobody can read it yet.
3. **Your server completes it**, with the `callerScope` from the session again. What the browser says about its upload is not used.

`openapi/uploads.yaml` describes the two requests in the form that the example `http-upload` of the engines has.

A ticket limits length and type because both are signed. It does **not** limit how often it is used. Each use replaces the staging object, never a published one. Without a `sha256` the holder can also send another file of the same length. That is why everything is checked again in step 3.

### Sizes that a browser declares

**A ticket reserves room for the size that was asked for, twice, before a single byte is sent.** Whoever may ask for tickets can fill a billing group with a few large numbers. After that the group takes no more bytes, in all namespaces: writes go to a provider of another group, or fail with `NO_ELIGIBLE_PROVIDER` and the reason `INSUFFICIENT_STORAGE`. That lasts until the tickets have expired **and** maintenance has settled them. Multipart sessions do the same once, for 24 hours by default.

This also happens **without a limit on `bytes`**. The counters are 64-bit numbers that all tenants of a group share, so one size is at most 2^50 bytes (1 PiB) and a group at most 2^62. About 2000 open tickets of the largest size fill it. The library prevents that the counter overflows. It cannot prevent that the group is full.

What helps, in this order:

1. Compare the size with what you allow for this type of file **before** you call `presignPut` or `multipart.begin`. The example `http-upload` does.
2. Set `maxObjectBytes` for every provider, as a second net that also holds where a check was forgotten. What a preset sets is the largest object the provider can store, up to terabytes. `s3-compatible` and several templates have none.
3. Allow each user only a few open uploads at a time, and count them yourself.
4. Keep `expiresIn` short, call `abortUpload` when the user gives up, and run maintenance every few minutes: an expired ticket gives its room back only then.
5. Put uploads of strangers into a billing group of their own, with its own account. Then they cannot stop the writes that matter.

### CORS for direct upload

The page is on your site and the file goes to the provider, so the bucket has to allow it. The preflight request of the browser names every header of the ticket, and one that is missing in the rule stops the upload.

| Header in `ticket.headers` | When |
|---|---|
| `content-type` | Always |
| `x-amz-copy-source-if-match` | Unless `signedHeadersEnforced` is `true` for the provider |
| `x-amz-checksum-sha256` | You gave a `sha256` and the provider has `checksumSha256` |
| `x-goog-content-length-range` | Driver `gcs` |

The rule, as the S3 API and most consoles take it:

```json
[
  {
    "AllowedOrigins": ["https://app.example"],
    "AllowedMethods": ["PUT"],
    "AllowedHeaders": ["content-type", "x-amz-copy-source-if-match", "x-amz-checksum-sha256"],
    "MaxAgeSeconds": 3600
  }
]
```

Or once from a deployment script, with a key that may administrate the bucket. This replaces all CORS rules of the bucket:

```ts
await client.admin.setCors('r2', [
  {
    origins: ['https://app.example'],
    methods: ['PUT'],
    headers: ['content-type', 'x-amz-copy-source-if-match', 'x-amz-checksum-sha256'],
    maxAgeSeconds: 3600,
  },
]);
```

In the page:

```js
const answer = await fetch(ticket.url, { method: ticket.method, headers: ticket.headers, body: file });
if (!answer.ok) throw new Error('the provider refused the file');
```

- Name your own origins, never `*`. CORS does not protect the ticket, which works without a browser too. It only keeps other sites from using it in one.
- Do not set `content-length` or `host`. The browser does, and does not let a script do it.
- `file.type` can be empty. Decide the type on the server and send the file with the header from the ticket.
- If your page has a content security policy, add the host of the provider to `connect-src`.
- For downloads in scripts (`fetch` on a link) allow `GET` as well. A plain link or an `<img>` needs no CORS.
- This rule was tested with SeaweedFS and RustFS. MinIO has no CORS settings per bucket and allows every origin.

### The copy guard

S3 has a header that turns an upload into a copy: `x-amz-copy-source`. A signed URL names the headers that were signed, and a store should refuse a request with other `x-amz-*` headers. **MinIO does not.** With such a store the holder of a ticket can add the header and copy any object that your key can read into the staging key. If size and type happen to fit, `completeUpload` would publish it as the holder's own file. We have seen this with the MinIO version named in [providers](providers.md#minio); SeaweedFS and RustFS refused it.

The guard: the ticket also signs `x-amz-copy-source-if-match: "bw-never"`. No object has this ETag, so an added copy source fails with 412, and leaving the header out breaks the signature. A normal upload ignores it. This was tested with all three stores, and for parts of multipart uploads.

- **Signed parts** of a multipart upload have the same risk and the same guard. `multipart.signPart` needs the capability `presignPut`, like a ticket. Without it, it fails with `UNSUPPORTED`, and `multipart.uploadPart` sends the part through your server.
- It is on for every S3 provider until you set `signedHeadersEnforced: true`. No preset of a hosted provider does, because no documentation says clearly that other headers are refused.
- Unsigned tags that a store accepts do not survive: the copy that is published has its own metadata and tags.
- Use a key of its own for each bucket. Then there is little to copy if a guard fails.

### Google Cloud Storage

With the driver `gcs`, direct upload is off. The reason is the same header under another name, `x-goog-copy-source`. The documentation of Google does not say that a request with an unsigned `x-goog-*` header is refused, the local emulator checks no signatures, and no guard header is known. The library therefore cannot promise that a ticket is good for an upload only.

- Use `put` with a stream. The bytes then pass through your server.
- Or test it: sign a PUT, add `x-goog-copy-source` with the name of another object in the bucket, and look at what is stored. If the request is refused, set `capabilities: { signedHeadersEnforced: true }` for this provider.

The preset `gcs-us-free` uses the S3 interface of Google. Direct upload and signed parts are off there as well, through `presignPut`, which is not verified: the guard above names the header of S3, and nobody knows whether it stops `x-goog-copy-source`. Test both headers, then set `capabilities: { presignPut: true }` ([what to test](providers.md#what-to-test-before-you-override)).

Azure tickets do not exist at all: a signed Azure link binds neither length nor type.

## CSRF

The library has no HTTP handlers, so this is up to you. If the browser logs in with a cookie, another site can make it send requests to yours. Asking for a ticket reserves room, and completing one publishes a file.

- Set the session cookie `HttpOnly`, `Secure` and `SameSite=Lax` or `Strict`.
- Demand a token in a header, such as `X-CSRF-Token`, that is made with the session, and compare it in constant time. The example `http-upload` does this.
- Accept only `POST` for both steps, and never allow foreign origins with credentials in the CORS settings **of your own API**.
- An API that takes a bearer token from a header and no cookies does not have this problem.
- The upload to the provider carries no cookie. The ticket is its permission.

## Ranges over HTTP

If your server streams objects and passes on the `Range` header of a request, read it as a stranger's input. In HTTP an end behind the last byte is allowed and means "to the end", and it can be any number. The library takes range bounds up to 2^50 and answers `INVALID_ARGUMENT` for more.

- Get the size with `head`, and cap the end at `size - 1` and a suffix at `size` before you call `get`. Answer 416 when the start is not below the size.
- Parse with a limit on the number of digits. JavaScript rounds large numbers without telling, and other languages fail or wrap around.
- `get` takes one range. For a header with several, send the whole object, which HTTP allows. Do not open one download for each.
- Pass `ifGeneration` from that `head`, so that size and bytes belong to the same content.

## Untrusted uploads

The declared type is what the browser said. It says nothing about the content.

- Allow a short list of types with a largest size for each, on the server.
- Use `contentPolicy` to look at the content: a virus scanner, the first bytes, the real dimensions of an image. It sees the immutable copy that would be published, for `put`, direct and multipart uploads, copies and imports. `imports.adopt` asks it too: after a "no" the object is not adopted and stays as it is in the bucket. See [below](#content-checks-in-every-process).
- Serve files of users from a domain without your cookies, or with `responseContentDisposition: 'attachment'`. HTML and SVG can run scripts. Send `X-Content-Type-Options: nosniff` when your server streams them.
- Do not build keys from file names. If you keep the name, put it into `metadata` and encode it when you show it.
- Unpack archives with limits for size and number of files.
- Metadata and tags of an upload are set by your server in step 1, not by the browser.

### Content checks in every process

**Configure the same `contentPolicy` in every process that completes uploads or runs maintenance**, in every language. A cron job that only runs maintenance needs it as well, with access to the scanner.

The reason: an upload can be finished by another process than the one that began it, for example after a crash. A client with a policy therefore marks its uploads as "check outstanding". Only a client that has a policy, and whose policy says yes, publishes a marked upload.

| What happens | `put`, copy | Direct upload | Multipart |
|---|---|---|---|
| The policy says no: `CONTENT_REJECTED` | Over. The bytes are deleted | The same | The same |
| It throws or takes longer than the operation may: `CONTENT_CHECK_FAILED` | Over. Repeat with a new token | Complete it again, until the ticket expires | The object waits. Complete it again, or maintenance checks it after a minute |
| The process has no policy, the upload is marked: `CONTENT_CHECK_FAILED` | Waits for a process that has one. Maintenance without a policy leaves it and counts it as `remaining` | Refused before anything is sent. The ticket stays good | The same |

- The mark does not say which policy is meant. If two processes have different ones, either can publish. Nobody notices.
- When you introduce a policy, tickets that are out have no mark. A process that does not have the policy yet publishes them unchecked. Give it to all processes, then wait as long as a ticket or a multipart session lives.
- When you remove a policy, marked uploads wait for ever. Run maintenance with the policy until nothing is left, then remove it.
- The policy may be asked twice for the same content after a crash. It must have no side effects that count, and must end by itself: its answer is not waited for after the deadline of the operation, but the library cannot stop your code.
- It sees new content only. What is stored already is not checked again when your scanner learns something new.

## Keys and secrets

**Credentials of providers** are passed by your application, as values or as a function. It is asked by one caller at a time, and its answer is used until 60 seconds before `expiresAt`, or for 5 minutes if it has none. Links are never signed for longer than the credentials are valid. They are kept in memory only.

**Encryption keys** (`transforms`, and `keys` of a backup):

- Every object has its own random data key. It is stored in the catalog, wrapped by a key of yours, and bound to namespace and generation. The provider sees only sealed bytes. It does see the size, the declared content type and when an object is used.
- Give the keys with `localKeys`, or implement the two functions `wrap` and `unwrap` in front of a key management service. Then the main key never leaves it.
- **A lost key cannot be replaced.** The library never makes a new one in its place: reading fails with `KEY_UNAVAILABLE`. Keep every key as long as an object or a snapshot needs it, in two places, and not next to the database backup.
- To change a key: add the new one, make it the current one, run `transforms.rewrap` until nothing uses the old one, and also keep it for old snapshots. Rewrapping does not help against somebody who had the old key and the database ([recovery](recovery.md#credentials-leaked)).
- Encryption hides nothing from your application, and names and metadata in the catalog stay readable.

### Webhooks

The library sends nothing by itself. If you send events on over HTTP, sign them: the header is `bw-signature: t=<milliseconds>,v1=<hex>`, an HMAC-SHA256 with your secret over the time, a dot and the body. All engines make and check the same one.

- Check with `verifyWebhook`, over the body **as it arrived**. A body that was parsed and written again has other bytes. The function compares in constant time and refuses a signature that is more than 5 minutes off, so both clocks have to be right.
- Within these 5 minutes a request can be sent again by somebody who has seen it. Remember the `id` of every event you have handled. It is the same on every delivery, so this also covers repeats by the sender.
- The signature does not cover the URL or other headers. Use one secret for each receiver, or a message for one can be shown to another.
- Take a random secret of 32 bytes or more. The library does not refuse a short or an empty one.
- To change it, the receiver accepts the old and the new one for a while: call the function twice.
- The body names no key unless `logKeys` is set, but namespace, provider id, sizes and times. Send it over HTTPS only, and only to addresses from your configuration.

## Logs, events and personal data

- Events have the hash of a key, not the key, unless you set `logKeys`. The hash is short and not secret: who can guess a key can check the guess.
- Keys, metadata and tags often hold personal data. They are in the database, in snapshots, in the audit and, on request, in results. A deleted key stays in the catalog for 30 days, and in the audit for good.
- The principal is never stored. `attributes.actor`, if it is a text, is stored in the audit. Use an id and never an address or a token.
- The audit chain shows that rows were changed. It does not stop somebody who may write to the database from writing a new chain.

## What can never be called back

- **A link or ticket that is out.** It works until it expires, also after the user has lost the permission, was logged out or was deleted. What ends it earlier: deleting the key it was signed with, or deleting the bytes. Keep `expiresIn` short. If you need to revoke, stream through your server, as the example `share-link` does.
- **Bytes that somebody has downloaded**, in full or in part. A failed integrity check comes at the end of the stream.
- **An event or webhook** that was delivered.
- **A deletion** whose bytes are gone at the provider, unless versions or a retention kept them. And the other way round: a deletion is not complete while its bytes are `pending`, or while the provider keeps them for some days.
- **What is in a snapshot.** A key that was deleted later is still in it. Delete old snapshots by a plan.
- **A data key** that somebody has unwrapped.
- **A compliance retention.** Nobody can shorten it.
- **An extension** that was turned on in a namespace ([schema](schema.md#extensions)).
