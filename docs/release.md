# Release

Version 0.1.0 is not published anywhere. This page says what the version numbers promise, what the crate needs, what was run where, how to install it today, and what a release still needs.

## Versions

The crate follows [SemVer](https://semver.org).

- **Public** is what `bucketweave` exports, as in the [reference](reference.md): names, options, results, error codes, and the JSON form of tickets, receipts, decisions, usage and events. `examples`, `bench` and `scripts` are not.
- **Before 1.0.0** a change that breaks callers raises the minor version, and everything else the patch version. The [changelog](../CHANGELOG.md) names what breaks.
- **From 1.0.0 on** it raises the major version.
- **A newer Rust version** (MSRV, now 1.94.1) comes with a minor version at least.
- **New error codes, event types and fields** can come in a minor version. Handle what you do not know.
- **Preset data** (limits, abilities) can change in a patch version when a provider changes its published terms. `inspect()` has the version of that catalog. Give your own limits if yours must not change.

**Stored data** has versions of its own. SQL files, test cases and error codes of a published contract version never change, and a new migration is a new file that says which older versions may still read and write. Update all applications that share a namespace before one of them turns on a new extension: see [compatibility](schema.md#compatibility).

There is no migration back. Take a backup before an update.

## Where it runs

Rust 1.94.1 or newer, edition 2024, with a tokio runtime.

| System | Rust | What was run |
|---|---|---|
| Linux x64 (WSL 2) | 1.100.0 | All tests with all local stores and databases, clippy with each feature set, the examples with the brokers and Chromium, the benchmarks |
| Linux x64 | 1.94.1 | `cargo check --all-features`. Tests were not run |
| macOS, Windows | | **Nothing was built or run.** The workflow runs `cargo test` without servers on macOS 15 and Windows 2025. The driver `fs` exists on Unix only |

The workflow in `.github/workflows/ci.yml` has not run yet, because the repository is not on GitHub.

Databases: SQLite (built in), PostgreSQL 18, MySQL 8.4. Older ones were not tried. No hosted provider was tried, see [providers](providers.md).

## Features and what they need

| Feature | For | Adds |
|---|---|---|
| `sqlite` (default) | Catalog in an SQLite file | `sqlx` with the bundled SQLite; a C compiler |
| `s3` (default) | S3 and compatible stores | `aws-sdk-s3`, `rustls` with `ring` |
| `postgres`, `mysql` | Catalog on a server | The driver in `sqlx` |
| `azblob`, `gcs` | Azure Blob Storage, Google Cloud Storage | `hyper`, `rustls`; `quick-xml` or `ring` |
| `fs` | A directory, on Unix | `rustix` |
| `transforms` | Encryption and compression | `ring`, `zstd` (C), `tempfile` |
| `backup` | Backup, restore, recovery reader | `tempfile` |
| `webhook` | Signed webhooks | `hmac` |

[Benchmarks](benchmarks.md#size) has the number and size of the dependencies.

`examples` and `bench` are packages of their own with their own lock files. Neither is part of the crate.

## Install

**From a clone**, in the `Cargo.toml` of your application:

```sh
git clone https://github.com/ghalmasshandityaaa/bucketweave-rust
```

```toml
[dependencies]
bucketweave = { path = "../bucketweave-rust" }
```

**From the packed crate**:

```sh
cargo package                # makes target/package/bucketweave-0.1.0.crate
tar -xzf target/package/bucketweave-0.1.0.crate -C ../vendor
```

```toml
bucketweave = { path = "../vendor/bucketweave-0.1.0" }
```

Both were tried with a new package outside the repository. `scripts/consumer.sh` does the second one and then stores, reads and deletes an object with SQLite and, with `BW_PG_URL`, with PostgreSQL. It fails when the default install holds a driver that is optional.

**From GitHub**, once the repository is there; not tried:

```toml
bucketweave = { git = "https://github.com/ghalmasshandityaaa/bucketweave-rust" }
```

**Not possible yet**, because nothing is published:

```sh
cargo add bucketweave
```

## Supply chain

| | How | Result on 2026-12-30 |
|---|---|---|
| Bill of materials | syft on `Cargo.lock`, CycloneDX. An artifact of CI, not a file in the repository | 290 packages: everything the lock file names, development dependencies included |
| Checksums | `sha256sum` of the crate and the bill of materials, kept with them as an artifact of CI | |
| Known vulnerabilities | `cargo audit` on the three lock files | None in the crate, `examples` and `bench` |
| Licences | `cargo deny check licenses` with the list in `deny.toml` | Passes: Apache-2.0 (also with the LLVM exception), MIT, BSD-2-Clause, BSD-3-Clause, ISC, Unicode-3.0, Zlib, and CDLA-Permissive-2.0 for the root certificates of `webpki-roots`. Crates with a choice of licences use one of these |
| Secrets | gitleaks over the files | None. `.gitleaks.toml` names the made-up keys of the tests |
| Actions and images in CI | Pinned by SHA and digest. The token may only read | |

The MQTT example uses the TLS of the system (`native-tls`), because the `rustls` that its client would bring has open advisories.

## Publishing

Registry publication is off: no workflow has a token for it. `cargo publish --dry-run --locked` runs in CI and passed on 2026-12-30. `cargo search` found no crate named `bucketweave` on that day.

A first release still needs:

1. A green run of CI, on all systems.
2. A test with a real bucket of at least one provider that the release wants to name as tested.
3. A decision about the gaps in the [evidence](evidence.md).
4. An account on crates.io and an API token or trusted publishing, set up by the owner.
5. The date in the changelog, a tag `v0.1.0`, and the crate, its checksums and the bill of materials at the release on GitHub.

If a published version is broken: publish a new patch version and yank the broken one. A version on crates.io cannot be deleted or replaced.
