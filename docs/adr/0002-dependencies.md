# 2. A library with few dependencies

Status: accepted

## Context

The library runs inside other people's applications, also in serverless functions. Every dependency adds size, start-up time and security updates. On the other hand, request signing, database protocols and cryptography must not be written by us.

## Decision

- No server, no background thread or timer, no Redis, no telemetry. The application calls `runMaintenance`.
- The default installation has what S3 stores and a SQLite catalog need. Everything else is optional: other databases, Azure, Google, encryption. It is an extra, a feature, a peer dependency or a package of its own, as is usual in the language.
- In Python and Node the SDK of a cloud is loaded when a provider with that driver is used, not on import. In Go and Rust the other clouds are packages or features that you add.
- For S3 the maintained SDK of the language signs and sends. Its retries and its default checksum trailers are turned off, because the library counts every request, and some stores refuse those trailers.
- Encryption uses the maintained library of the language. Only the framing around it is ours, and it is specified with fixtures.
- Pools and handles of the application are accepted and never closed.

## Consequences

- Importing does no I/O, and an extension that is not used costs no query and loads no dependency.
- Nothing happens by itself. An application that never calls `runMaintenance` keeps what crashed calls left behind.
- Four engines have to be kept alike. The contract and its test cases do that ([6](0006-shared-storage.md)).

## Rejected

- **A service with an API.** One more thing to run, to secure and to keep available, and all bytes would pass through it.
- **Signing written by us for S3.** Small, but every provider has its own corner cases, and mistakes are security problems.
- **An ORM.** A dozen tables and a few statements that have to be exact in three databases do not need one.
- **Redis for locks and counters.** Reservations have to be in the same transaction as the route, or they drift apart in a crash.
