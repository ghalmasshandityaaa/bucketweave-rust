# 6. Four engines share the tables and one contract

Status: accepted

## Context

Teams use several languages on one database. A file stored by a Go service should be read by a Python job and deleted by a Node application. If each language had its own rules, they would destroy each other's work.

## Decision

- Rust, Go, Python and Node have native engines. NestJS uses the one of Node.
- What they share is written down in `contract/v1`: the text, the SQL files, the provider data, the error codes, and test cases with expected results. The folder is the same, byte for byte, in every engine, and every engine runs all cases. What a client may be given as JSON has one form there too.
- Everything that is stored has one form: canonical JSON, decimal strings for 64-bit numbers, hashes over defined bytes, keys ordered by their UTF-8 bytes by the database.
- An engine that finds a row written by another one can go on with it, also after a crash of the other.
- An extension that a namespace uses is listed in the database. Every engine applies its rules to that namespace, whether or not its own configuration mentions it. An engine that does not know the extension may read but not write, and cannot read encrypted objects if it has no encryption.
- Migrations carry a checksum and the lowest version that may still read and write.

## Consequences

- The language of a service can change without moving the data.
- A change of behavior is a change of the contract first, then of four engines.
- The names of the calls follow each language ([portability](../portability.md)). What is stored does not.
- Errors have the same codes everywhere, so a handler can be written once per language and mean the same.

## Rejected

- **One core with bindings.** Prebuilt binaries for every platform and runtime, a second runtime next to that of Node or Go, and streams, cancellation and connection pools that do not fit. Serverless packages would get larger too.
- **Only one language with a service in front.** See [2](0002-dependencies.md).
- **Generated clients.** The work is in the state rules, not in the calls.
- **Tables per language.** Limits could not be shared.
