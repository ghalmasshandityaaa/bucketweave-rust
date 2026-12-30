# Providers

**Nothing on this page was tested against a live provider.** The limits and abilities of the hosted providers come from their public pages, read on 2026-12-27. The local stores were tested on one machine, in the versions named below. Read the page of your provider before you rely on a number, and test with your own bucket what matters to you.

This page is generated from `providers.json` of the contract, version 2026-12-27.1. The version goes up whenever the pages of the providers were read again.

## Free allowances

A preset turns a published free allowance into limits of the library. Give your own `limits` to replace them, for example when you pay.

| Preset | Limits it sets | Holds for |
|---|---|---|
| `r2-standard` | `bytes` 10,000,000,000 held at any time<br>`class_a` 1,000,000 per calendar month, UTC<br>`class_b` 10,000,000 per calendar month, UTC | Standard storage class only; the allowance does not cover Infrequent Access. |
| `b2-payg` | `bytes` 10,000,000,000 held at any time | Pay-as-you-go account. Committed contracts may still bill calls by the older rules. |
| `oci-always-free` | `bytes` 20,000,000,000 held at any time<br>`requests` 50,000 per calendar month, UTC<br>`egress` 10,000,000,000,000 per calendar month, UTC | Always Free account without paid subscription or trial credits. Home region of the tenancy only. |
| `oci-free-allowance` | `bytes` 10,000,000,000 held at any time<br>`requests` 50,000 per calendar month, UTC<br>`egress` 10,000,000,000,000 per calendar month, UTC | Paid account, or Free Trial with credits. Home region of the tenancy only. When a trial ends with more than 20 GB stored, Oracle deletes all objects. |
| `gcs-us-free` | `bytes` 5,368,709,120 held at any time<br>`class_a` 5,000 per calendar month, UTC<br>`class_b` 50,000 per calendar month, UTC<br>`egress` 107,374,182,400 per calendar month, UTC | Billing account attached. Bucket in one of the allowed regions; usage is combined across them. |
| `supabase-free` | `bytes` 1,000,000,000 held at any time<br>`egress` 5,000,000,000 per calendar month, UTC | Free plan. The project is paused after one week without activity. The egress allowance is shared with Database, Auth and the other products of the organisation. |

- `bytes` limits what is stored at any time. Providers bill an average over the month, so this is stricter than the bill.
- Where a provider does not say whether its GB has 10^9 or 2^30 bytes, the smaller one is used.
- An allowance belongs to an account, not to a bucket. Give all providers of one account the same `billingGroup`; they then need the same `limits` too.
- The templates (`aws-s3`, `wasabi`, `do-spaces`, `hetzner`, `scaleway`, `idrive-e2`, `ceph-rgw`), `s3-compatible` and the local stores have no limits. Without a limit on `bytes` the free space is unknown, and `quotaMode: strict` does not use the provider.

### Which request counts for what

| Preset | `class_a` | `class_b` | `class_c` | No class |
|---|---|---|---|---|
| `r2-standard` | `put`, `copy`, `list`, `multipart_begin`, `multipart_part`, `multipart_complete` | `get`, `head` | - | `delete`, `multipart_abort` |
| `b2-payg` | `put`, `delete`, `multipart_begin`, `multipart_part`, `multipart_complete`, `multipart_abort` | `get`, `head` | `copy`, `list` | - |
| `gcs-us-free` | `put`, `copy`, `list`, `multipart_begin`, `multipart_part`, `multipart_complete` | `get`, `head` | - | `delete`, `multipart_abort` |

The Supabase and Oracle presets have no classes. Oracle counts all requests together, as `requests`. A request that failed counts as well, because nobody can tell whether the provider billed it.

### Why the counters are not the invoice

`usage()` adds up what this library did, and nothing else. It does not see

- requests that only read, while the database is being moved;
- downloads and other requests with signed links, neither as requests nor as egress. A ticket for an upload is the exception: its requests are reserved, and count when it is completed, aborted or expired;
- other programs, consoles and lifecycle rules that use the same account. Add what you know of them with `externalUsage`;
- averages, minimum sizes, minimum storage times, rounding and taxes of the provider;
- deleted bytes that the provider keeps, for example with soft delete or with versions that this library was not told about.

It counts too much rather than too little where it cannot know: bytes count until their deletion is confirmed, and a request without an answer counts as sent. So the counters can keep you below an allowance most of the time. They cannot promise it. Set a budget alarm or a spending cap at the provider too.

### Allowances that others use up

- **Supabase**: the egress allowance is shared by Storage, Database, Auth and the other products of the organisation. The preset assumes that all of it is free for this bucket. Enter what the others use as `externalUsage: {egress: ...}`, or set a lower limit.
- **Oracle**: the egress allowance is that of the whole tenancy.
- **Google**: usage is added up over the three free regions, not counted for each bucket.
- **Backblaze**: free egress depends on how much you store on average, so the preset has no limit for it.

## Capabilities

`yes` and `no` are what the preset assumes. `?` is not verified and counts as `no` until you say otherwise in `capabilities`. The error `NO_ELIGIBLE_PROVIDER` or `UNSUPPORTED` then names what is missing.

| Mark | Evidence |
|---|---|
| D | The provider documents it. Not tried by us |
| L | Tried by us on a local store, in the version named below. Not a promise of its makers |
| none | Neither. For `s3-compatible` you assert the five basic operations by choosing the preset |

`presignPost` is listed for information. The library does not use it.

### Presets

| Capability | `r2-standard` | `b2-payg` | `oci-always-free` | `oci-free-allowance` | `gcs-us-free` | `supabase-free` | `s3-compatible` |
|---|---|---|---|---|---|---|---|
| `put` | yes D | yes D | yes D | yes D | yes D | yes D | yes |
| `get` | yes D | yes D | yes D | yes D | yes D | yes D | yes |
| `head` | yes D | yes D | yes D | yes D | yes D | yes D | yes |
| `delete` | yes D | yes D | yes D | yes D | yes D | yes D | yes |
| `list` | yes D | yes D | yes D | yes D | yes D | yes D | yes |
| `copy` | yes D | yes D | yes D | yes D | yes D | yes D | ? |
| `copyIfMatch` | yes D | ? | ? | ? | yes D | yes D | ? |
| `putIfNoneMatch` | yes D | ? | ? | ? | no D | ? | ? |
| `signedHeadersEnforced` | ? | ? | ? | ? | ? | ? | ? |
| `presignGet` | yes D | yes D | yes D | yes D | yes D | yes D | ? |
| `presignPut` | yes D | yes D | yes D | yes D | ? | yes D | ? |
| `presignPost` | no D | no D | yes D | yes D | yes D | ? | ? |
| `checksumSha256` | yes D | ? | yes D | yes D | ? | ? | ? |
| `etagMd5` | ? | ? | ? | ? | ? | ? | ? |
| `versioning` | no D | yes D | ? | ? | yes D | no D | ? |
| `versionedBucket` | no D | yes D | ? | ? | ? | no D | ? |
| `objectLock` | no D | yes D | no D | no D | yes D | no D | ? |
| `tagging` | no D | no D | no D | no D | ? | no D | ? |
| `multipart` | yes D | yes D | yes D | yes D | yes D | yes D | ? |
| `uploadPartCopy` | yes D | yes D | yes D | yes D | ? | yes D | ? |
| `lifecycle` | yes D | ? | no D | no D | yes D | ? | ? |
| `cors` | yes D | yes D | no D | no D | yes D | no D | ? |

### Templates

| Capability | `aws-s3` | `wasabi` | `do-spaces` | `hetzner` | `scaleway` | `idrive-e2` | `ceph-rgw` |
|---|---|---|---|---|---|---|---|
| `put` | yes D | yes D | yes D | yes D | yes D | yes D | yes D |
| `get` | yes D | yes D | yes D | yes D | yes D | yes D | yes D |
| `head` | yes D | yes D | yes D | yes D | yes D | yes D | yes D |
| `delete` | yes D | yes D | yes D | yes D | yes D | yes D | yes D |
| `list` | yes D | yes D | yes D | yes D | yes D | yes D | yes D |
| `copy` | yes D | yes D | yes D | yes D | yes D | yes D | yes D |
| `copyIfMatch` | yes D | ? | ? | ? | ? | ? | ? |
| `putIfNoneMatch` | yes D | ? | ? | ? | yes D | yes D | ? |
| `signedHeadersEnforced` | ? | ? | ? | ? | ? | ? | ? |
| `presignGet` | yes D | yes D | yes D | yes D | yes D | ? | yes D |
| `presignPut` | yes D | yes D | yes D | yes D | yes D | ? | yes D |
| `presignPost` | yes D | ? | ? | ? | yes D | ? | yes D |
| `checksumSha256` | yes D | yes D | ? | ? | ? | ? | ? |
| `etagMd5` | ? | ? | ? | ? | ? | ? | ? |
| `versioning` | yes D | yes D | yes D | yes D | yes D | yes D | yes D |
| `versionedBucket` | ? | ? | ? | ? | ? | ? | ? |
| `objectLock` | yes D | yes D | ? | yes D | yes D | yes D | ? |
| `tagging` | yes D | ? | ? | ? | yes D | yes D | yes D |
| `multipart` | yes D | yes D | yes D | yes D | yes D | yes D | yes D |
| `uploadPartCopy` | yes D | ? | yes D | ? | yes D | yes D | ? |
| `lifecycle` | yes D | yes D | yes D | yes D | yes D | yes D | yes D |
| `cors` | yes D | ? | yes D | yes D | yes D | yes D | ? |

### Local stores, for tests

| Capability | `seaweedfs` | `rustfs` | `minio` |
|---|---|---|---|
| `put` | yes L | yes L | yes L |
| `get` | yes L | yes L | yes L |
| `head` | yes L | yes L | yes L |
| `delete` | yes L | yes L | yes L |
| `list` | yes L | yes L | yes L |
| `copy` | yes L | yes L | yes L |
| `copyIfMatch` | yes L | yes L | yes L |
| `putIfNoneMatch` | yes L | yes L | yes L |
| `signedHeadersEnforced` | yes L | yes L | no L |
| `presignGet` | yes L | yes L | yes L |
| `presignPut` | yes L | yes L | yes L |
| `presignPost` | yes D | ? | ? |
| `checksumSha256` | yes L | yes L | yes L |
| `etagMd5` | yes L | yes L | yes L |
| `versioning` | yes L | yes L | yes L |
| `versionedBucket` | ? | ? | ? |
| `objectLock` | yes L | yes L | yes L |
| `tagging` | yes L | yes L | yes L |
| `multipart` | yes L | yes L | yes L |
| `uploadPartCopy` | yes L | yes L | yes L |
| `lifecycle` | yes L | yes L | yes L |
| `cors` | yes L | yes L | no L |

### Other drivers

| Driver | Can | Cannot | Evidence |
|---|---|---|---|
| `azblob` | put, get, head, delete, list, conditional copy, signed downloads | Direct upload: a signed Azure link binds neither the length nor the type | Tested against Azurite, which checks signatures |
| `gcs` | The same, and signed uploads, versioning, lifecycle, CORS | Direct upload, until you set `signedHeadersEnforced`. See [security](security.md#google-cloud-storage) | Google's documentation. fake-gcs-server enforces neither preconditions nor signatures, so those two were not tested |
| `fs` | put, get, head, delete, list, conditional copy. A directory on a POSIX system | Signed links of any kind | Tested on a local disk |

None of them has the extension `multipart`. They have no preset and therefore no limits: add them. Azure and Google may keep deleted objects for some days (soft delete) and bill them. The library does not see that.

## Direct upload

A direct upload needs `presignPut`, `copyIfMatch` and `head`. The conditional copy is what makes it safe: the library checks what arrived and then copies exactly that, and not what the holder of the ticket has put there a moment later.

- Possible with the preset as it is: `r2-standard`, `supabase-free`, `aws-s3`, and locally `seaweedfs`, `rustfs`, `minio`.
- Not possible until you have tested the rest and set it in `capabilities`:

| Preset | Not verified |
|---|---|
| `b2-payg` | `copyIfMatch` |
| `oci-always-free` | `copyIfMatch` |
| `oci-free-allowance` | `copyIfMatch` |
| `gcs-us-free` | `presignPut` |
| `s3-compatible` | `presignPut`, `copyIfMatch` |
| `wasabi` | `copyIfMatch` |
| `do-spaces` | `copyIfMatch` |
| `hetzner` | `copyIfMatch` |
| `scaleway` | `copyIfMatch` |
| `idrive-e2` | `presignPut`, `copyIfMatch` |
| `ceph-rgw` | `copyIfMatch` |

Use `put` with a stream instead if you cannot test. It needs none of this.

`multipart.signPart` needs `presignPut` as well, for the same reason. `multipart.uploadPart` does not.

A browser also needs CORS on the bucket. Oracle and Supabase offer no CORS settings over S3, so test there first whether your site may send the headers of a ticket. [Security](security.md#cors-for-direct-upload) has a rule that works.

### What to test before you override

Use a bucket for tests, with the same provider, region and kind of key as the real one.

1. `copyIfMatch`: store an object and note its ETag. Replace the object. `CopyObject` with `x-amz-copy-source-if-match` and the **old** ETag must answer 412 and must not write the destination. With the new ETag it must succeed. A store that ignores the header answers 200 both times: do not override then.
2. `presignPut`: sign a PUT with `content-length` and `content-type` as signed headers. A body of another length and another content type must both be refused. A URL that has expired must be refused.
3. The copy guard: take a ticket of the library and send it with one more header, `x-amz-copy-source: /<bucket>/<some other key>`. Nothing may be stored. The other object must not appear under the key of the ticket.
4. The guard again without that header: a normal upload with the ticket must succeed.
5. `checksumSha256`, only if you pass a `sha256`: other bytes of the same length must be refused.
6. Then set `capabilities: {copyIfMatch: true}` and run one upload through `presignPut` and `completeUpload`.

Leave `signedHeadersEnforced` alone with S3 stores. It only removes the guard of step 3 from the tickets, and gains nothing but one header less. Set it to `true` only if step 3, done with a URL that you signed **without** the guard header, was refused.

**Google, `gcs-us-free`.** `presignPut` is `?` here although Google documents signed uploads. Its interface may accept `x-goog-copy-source`, its own name for the header of step 3, on a URL that did not sign it, and the guard of the library names the other one. The holder of a ticket could then copy any object that your key can read. Do step 3 twice, once with `x-amz-copy-source` and once with `x-goog-copy-source`. Only if nothing is stored either time, set `presignPut: true`.

## Buckets that keep versions

If a bucket keeps versions, a plain DELETE only hides the bytes. They are still there and are still billed. With the capability `versionedBucket` the library deletes every version of a key by its id, and the bytes count until the list of versions is empty.

- **Backblaze B2 buckets always keep versions.** The preset knows this. The key of the application needs the rights to list and to delete file versions. Without them the cleanup row stays `pending` with `PROVIDER_AUTH`, the bytes keep counting, and the bucket fills up.
- For every other provider set `versionedBucket: true` if versioning is on, **or was on at any time**: old versions stay after it was suspended.
- The versions of a provider are not the history of this library. That is the extension `versions`, which needs none of this.

## Expiry of abandoned uploads

The staging object of a direct upload is deleted when the upload is completed or aborted, and by maintenance when it was neither. A lifecycle rule at the provider is a second net, for the time when no maintenance runs.

- The prefix is `<managedPrefix>/s/`, by default `bw1/s/`. **Never** put a rule on `<managedPrefix>/g/`: these are your objects.
- `admin.expireStaging(provider, days)` sets the rule and leaves the other rules of the bucket alone. It takes at least one day more than `maxTtl`, so 8 days by default, because a shorter rule could delete a file before its upload is completed.
- It is refused where `lifecycle` is not `yes`: `b2-payg`, `oci-always-free`, `oci-free-allowance`, `supabase-free`. Set the rule in the console of the provider there, if it has one, or rely on maintenance.
- In a bucket with versions such a rule may only hide the bytes. Expire noncurrent versions of the same prefix as well.
- The rule does not change the counters. Maintenance does, when it confirms that the bytes are gone.
- Parts of unfinished multipart uploads are no objects and are not covered. Maintenance aborts them. Many providers have a separate rule for them.

## Each entry

### r2-standard

- Endpoint: `https://{accountId}.r2.cloudflarestorage.com`. Region: always `auto`.
- Sizes: largest single upload 5,363,466,240 bytes, largest object 5,492,189,429,760 bytes.
- Condition: Standard storage class only; the allowance does not cover Infrequent Access.
- The provider does not say whether GB is decimal or binary; the decimal reading is used because it is smaller.
- The allowance is 10 GB-month, billed on the average of daily peaks; the limit here is occupancy, which is stricter.
- The allowance belongs to the account: give all its buckets one billingGroup.
- Requests refused with 412 or 400 are billed as well.
- checksumSha256: the checksum table lists SHA-256, the PutObject row does not repeat it.
- Read on 2026-12-27: [1](https://developers.cloudflare.com/r2/pricing/), [2](https://developers.cloudflare.com/r2/platform/limits/), [3](https://developers.cloudflare.com/r2/api/s3/api/), [4](https://developers.cloudflare.com/r2/api/s3/presigned-urls/).

### b2-payg

- Endpoint: `https://s3.{region}.backblazeb2.com`. Region: you give it.
- Sizes: largest single upload 5,000,000,000 bytes, largest object 10,000,000,000,000 bytes.
- Condition: Pay-as-you-go account. Committed contracts may still bill calls by the older rules.
- The provider does not say whether GB is decimal or binary; the decimal reading is used because it is smaller.
- Class A, B and C calls are free on pay-as-you-go; no S3 operation is class D.
- Egress is free up to 3 times the average monthly storage, which is not a fixed number, so there is no egress limit here.
- Buckets always keep versions: a plain DELETE frees nothing.
- copyIfMatch is not documented, so direct uploads need a caller's override after testing.
- The single PUT limit is written as 5 GB; the decimal reading is used because it is smaller.
- Read on 2026-12-27: [1](https://www.backblaze.com/cloud-storage/pricing), [2](https://www.backblaze.com/cloud-storage/transaction-pricing), [3](https://www.backblaze.com/docs/cloud-storage-s3-compatible-api), [4](https://www.backblaze.com/apidocs/introduction-to-the-s3-compatible-api), [5](https://www.backblaze.com/docs/cloud-storage-large-files).

### oci-always-free

- Endpoint: `https://{accountId}.compat.objectstorage.{region}.oci.customer-oci.com`. Region: you give it.
- Sizes: largest single upload 53,687,091,200 bytes, largest object 10,995,116,277,760 bytes.
- Condition: Always Free account without paid subscription or trial credits.
- Condition: Home region of the tenancy only.
- 20 GB is the combined allowance of the Standard, Infrequent Access and Archive tiers.
- The provider does not say whether GB is decimal or binary; the decimal reading is used because it is smaller.
- accountId is the Object Storage namespace of the tenancy.
- Requests are one flat count, so no operation has a class; the requests limit counts them all.
- The allowance belongs to the tenancy: give all its buckets one billingGroup.
- Read on 2026-12-27: [1](https://docs.oracle.com/en-us/iaas/Content/FreeTier/freetier_topic-Always_Free_Resources.htm), [2](https://docs.oracle.com/en-us/iaas/Content/Object/Tasks/s3compatibleapi.htm), [3](https://docs.oracle.com/en-us/iaas/Content/Object/Tasks/s3compatibleapi_topic-Amazon_S3_Compatibility_API_Support.htm), [4](https://docs.oracle.com/en-us/iaas/Content/Object/s3-post-upload.htm), [5](https://blogs.oracle.com/cloud-infrastructure/how-to-use-aws-s3-presigned-urls-with-oci-object-storage), [6](https://docs.oracle.com/en-us/iaas/Content/Object/Concepts/objectstorageoverview.htm).

### oci-free-allowance

- Endpoint: `https://{accountId}.compat.objectstorage.{region}.oci.customer-oci.com`. Region: you give it.
- Sizes: largest single upload 53,687,091,200 bytes, largest object 10,995,116,277,760 bytes.
- Condition: Paid account, or Free Trial with credits.
- Condition: Home region of the tenancy only.
- Condition: When a trial ends with more than 20 GB stored, Oracle deletes all objects.
- 10 GB is the Standard tier alone; Infrequent Access and Archive have their own 10 GB each.
- The provider does not say whether GB is decimal or binary; the decimal reading is used because it is smaller.
- accountId is the Object Storage namespace of the tenancy.
- Requests are one flat count, so no operation has a class; the requests limit counts them all.
- The allowance belongs to the tenancy: give all its buckets one billingGroup.
- Read on 2026-12-27: [1](https://docs.oracle.com/en-us/iaas/Content/FreeTier/freetier_topic-Always_Free_Resources.htm), [2](https://docs.oracle.com/en-us/iaas/Content/Object/Tasks/s3compatibleapi.htm), [3](https://docs.oracle.com/en-us/iaas/Content/Object/Tasks/s3compatibleapi_topic-Amazon_S3_Compatibility_API_Support.htm), [4](https://docs.oracle.com/en-us/iaas/Content/Object/s3-post-upload.htm), [5](https://blogs.oracle.com/cloud-infrastructure/how-to-use-aws-s3-presigned-urls-with-oci-object-storage), [6](https://docs.oracle.com/en-us/iaas/Content/Object/Concepts/objectstorageoverview.htm).

### gcs-us-free

- Endpoint: `https://storage.googleapis.com`. Region: you give it, one of `us-central1`, `us-east1`, `us-west1`.
- Sizes: largest single upload 5,497,558,138,880 bytes, largest object 5,497,558,138,880 bytes.
- Condition: Billing account attached.
- Condition: Bucket in one of the allowed regions; usage is combined across them.
- Google states that its GB are 2^30 bytes.
- presignPut works, but stays unverified: the XML API may accept an unsigned x-goog-copy-source on a signed URL, which would copy any object the key can read, and no guard header is known. Direct uploads need the caller's override.
- Uses the XML API with HMAC keys. The region value expected in the signature is not documented; the bucket location is the default choice.
- copyIfMatch: Google maps x-amz-copy-source-if-match to x-goog-copy-source-if-match.
- Free egress leaves North America for all regions except China and Australia.
- Set versionedBucket to true when versioning is, or ever was, enabled on the bucket.
- Read on 2026-12-27: [1](https://docs.cloud.google.com/free/docs/free-cloud-features), [2](https://cloud.google.com/storage/pricing), [3](https://docs.cloud.google.com/storage/docs/request-endpoints), [4](https://docs.cloud.google.com/storage/docs/xml-api/reference-headers), [5](https://docs.cloud.google.com/storage/docs/access-control/signed-urls), [6](https://docs.cloud.google.com/storage/quotas).

### supabase-free

- Endpoint: `https://{accountId}.storage.supabase.co/storage/v1/s3`. Region: you give it.
- Sizes: largest single upload 50,000,000 bytes, largest object 50,000,000 bytes.
- Condition: Free plan. The project is paused after one week without activity.
- Condition: The egress allowance is shared with Database, Auth and the other products of the organisation.
- The provider does not say whether GB is decimal or binary; the decimal reading is used because it is smaller.
- accountId is the project reference.
- S3 access keys bypass row level security: keep them on the server.
- The per-file limit is a project setting; 50 MB is the highest value of the Free plan.
- Incomplete multipart uploads are aborted after 24 hours.
- Lifecycle rules cover noncurrent versions only, so lifecycle stays unverified.
- Turning on object versioning through Supabase's own client makes a plain DELETE keep the bytes.
- Read on 2026-12-27: [1](https://supabase.com/pricing), [2](https://supabase.com/docs/guides/platform/manage-your-usage/egress), [3](https://supabase.com/docs/guides/storage/uploads/file-limits), [4](https://supabase.com/docs/guides/storage/s3/compatibility), [5](https://supabase.com/docs/guides/storage/s3/authentication).

### s3-compatible

- Endpoint: you give it. Region: `us-east-1` unless you give one.
- Sizes: largest single upload not documented, largest object not documented.
- Condition: Any store with the basic S3 operations. By choosing this preset the caller asserts those five.
- No limits: declare your own, otherwise available bytes stay unknown.
- Everything beyond put, get, head, delete and list has to be confirmed through capabilities.
- Set versionedBucket to true when versioning is, or ever was, enabled on the bucket.

### aws-s3

- Endpoint: `https://s3.{region}.amazonaws.com`. Region: you give it.
- Sizes: largest single upload 5,368,709,120 bytes, largest object 53,687,091,200,000 bytes.
- etagMd5 stays unverified because it depends on the bucket's default encryption.
- signedHeadersEnforced: the documentation tells clients to sign every x-amz-* header but does not state that others are refused.
- Set versionedBucket to true when versioning is, or ever was, enabled on the bucket.
- Read on 2026-12-27: [1](https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutObject.html), [2](https://docs.aws.amazon.com/AmazonS3/latest/API/API_CopyObject.html), [3](https://docs.aws.amazon.com/AmazonS3/latest/userguide/using-presigned-url.html), [4](https://docs.aws.amazon.com/AmazonS3/latest/userguide/qfacts.html).

### wasabi

- Endpoint: `https://s3.{region}.wasabisys.com`. Region: you give it.
- Sizes: largest single upload not documented, largest object not documented.
- Path-style addressing is assumed, not confirmed.
- Set versionedBucket to true when versioning is, or ever was, enabled on the bucket.
- Read on 2026-12-27: [1](https://docs.wasabi.com/docs/what-are-the-service-urls-for-wasabis-different-storage-regions), [2](https://docs.wasabi.com/apidocs/operations-on-objects), [3](https://docs.wasabi.com/docs/how-do-i-generate-pre-signed-urls-for-temporary-access-with-wasabi), [4](https://docs.wasabi.com/docs/additional-checksums).

### do-spaces

- Endpoint: `https://{region}.digitaloceanspaces.com`. Region: you give it.
- Sizes: largest single upload 5,000,000,000 bytes, largest object 5,000,000,000,000 bytes.
- Copies work inside one region and cluster only.
- The object limit is written as 5 TB; the decimal reading is used because it is smaller.
- The single PUT limit is written as 5 GB; the decimal reading is used because it is smaller.
- Set versionedBucket to true when versioning is, or ever was, enabled on the bucket.
- Read on 2026-12-27: [1](https://docs.digitalocean.com/products/spaces/reference/s3-compatibility/), [2](https://docs.digitalocean.com/products/spaces/details/limits/).

### hetzner

- Endpoint: `https://{region}.your-objectstorage.com`. Region: you give it, one of `fsn1`, `hel1`, `nbg1`.
- Sizes: largest single upload 5,000,000,000 bytes, largest object 5,000,000,000,000 bytes.
- CopyObject works inside one bucket only.
- Conditional PUT and DELETE are not supported on versioned buckets.
- Set versionedBucket to true when versioning is, or ever was, enabled on the bucket.
- Read on 2026-12-27: [1](https://docs.hetzner.com/storage/object-storage/overview), [2](https://docs.hetzner.com/storage/object-storage/supported-actions).

### scaleway

- Endpoint: `https://s3.{region}.scw.cloud`. Region: you give it, one of `fr-par`, `it-mil`, `nl-ams`, `pl-waw`.
- Sizes: largest single upload 5,000,000,000 bytes, largest object 5,000,000,000,000 bytes.
- The object limit is written as 5 TB; the decimal reading is used because it is smaller.
- The single PUT limit is written as 5 GB; the decimal reading is used because it is smaller.
- Set versionedBucket to true when versioning is, or ever was, enabled on the bucket.
- Read on 2026-12-27: [1](https://www.scaleway.com/en/docs/object-storage/concepts/), [2](https://www.scaleway.com/en/docs/object-storage/api-cli/using-api-call-list/), [3](https://www.scaleway.com/en/docs/object-storage/api-cli/using-conditional-writes/), [4](https://www.scaleway.com/en/docs/object-storage/faq/).

### idrive-e2

- Endpoint: you give it. Region: you give it.
- Sizes: largest single upload not documented, largest object not documented.
- The endpoint is specific to the account: copy it from the dashboard, never derive it.
- Set versionedBucket to true when versioning is, or ever was, enabled on the bucket.
- Read on 2026-12-27: [1](https://www.idrive.com/s3-storage-e2/s3-compatible-api), [2](https://www.idrive.com/s3-storage-e2/developer-guide).

### ceph-rgw

- Endpoint: you give it. Region: `us-east-1` unless you give one.
- Sizes: largest single upload not documented, largest object not documented.
- The documentation names the copy condition x-amz-copy-if-match, not x-amz-copy-source-if-match: test copyIfMatch before overriding it.
- Set versionedBucket to true when versioning is, or ever was, enabled on the bucket.
- Read on 2026-12-27: [1](https://docs.ceph.com/en/latest/radosgw/s3/), [2](https://docs.ceph.com/en/latest/radosgw/s3/objectops/), [3](https://docs.ceph.com/en/latest/radosgw/s3/authentication/).

### seaweedfs

- Endpoint: you give it. Region: `us-east-1` unless you give one.
- Sizes: largest single upload not documented, largest object not documented.
- Condition: For tests on the local machine. Needs allowInsecure for http endpoints.
- Tested with chrislusf/seaweedfs:4.59.
- A PUT to a missing bucket creates the bucket.
- CompleteMultipartUpload accepts the ETag of a part that was replaced and uses the new bytes.
- Set versionedBucket to true when versioning is, or ever was, enabled on the bucket.
- Read on 2026-12-27: [1](https://github.com/seaweedfs/seaweedfs/wiki/Amazon-S3-API), [2](https://github.com/seaweedfs/seaweedfs/wiki/S3-Conditional-Operations).

### rustfs

- Endpoint: you give it. Region: `us-east-1` unless you give one.
- Sizes: largest single upload not documented, largest object not documented.
- Condition: For tests on the local machine. Needs allowInsecure for http endpoints.
- Tested with rustfs/rustfs:1.1.0.
- Keys with empty, . or .. segments are refused.
- Set versionedBucket to true when versioning is, or ever was, enabled on the bucket.
- Read on 2026-12-27: [1](https://docs.rustfs.com/en/administration/protocols/s3), [2](https://github.com/rustfs/rustfs/blob/main/docs/architecture/s3-compatibility-matrix.md).

### minio

- Endpoint: you give it. Region: `us-east-1` unless you give one.
- Sizes: largest single upload not documented, largest object not documented.
- Condition: For tests on the local machine. Needs allowInsecure for http endpoints.
- Tested with bitnamilegacy/minio:2025.7.23-debian-12-r3, a build of the archived community server.
- Accepts unsigned x-amz-* headers on presigned URLs; see SPEC section 11.
- Bucket CORS cannot be set; the server allows every origin.
- The AbortIncompleteMultipartUpload lifecycle action is refused.
- Set versionedBucket to true when versioning is, or ever was, enabled on the bucket.
- Read on 2026-12-27: [1](https://raw.githubusercontent.com/minio/minio/master/README.md).
