# Benchmarks

```sh
cd bench
cargo run --release              # all of it, under a minute once built
cargo run --release -- speed     # only one part: cold, speed, memory or requests
```

It needs Linux, a local S3 store in the `BW_S3_A_*` variables, and for the retry row the fault proxy of `BW_FAULT_URL` (the row is left out without it).

**One run, 2026-12-30, on a machine that did other work at the same time** (load average about 5 on 14 CPUs). Read the times as an order of magnitude, and compare the rows of one table with each other rather than with your own machine. The store is on the same machine, so there is almost no network: nothing here says anything about a hosted provider.

| | |
|---|---|
| CPU | Intel Core Ultra 5 225H, 14 CPUs, 11 GiB of memory |
| System | Linux under WSL 2, x64 |
| Rust | 1.100.0, release profile |
| S3 client | `aws-sdk-s3` 1.167.0 |
| Store | SeaweedFS 4.59 |
| Catalog | SQLite only; no server database was timed |

## Start

15 processes of each kind, taking turns.

| A new process | Median | p95 |
|---|---|---|
| `Client::open`, new SQLite file, ms | 14.1 | 18.2 |
| `Client::open`, existing file, ms | 3.2 | 4.0 |
| First `put` of 1 byte, ms | 15.6 | 20.3 |
| Whole process: start, open, put, delete, maintenance, ms | 36.2 | 44.2 |
| RSS after open, MiB | 12.4 | 12.5 |
| RSS of the same program doing nothing, MiB | 5.7 | 5.8 |

## Time against the S3 client alone

The plain client has the options that the library gives its own: no retries, no checksum trailers, an unsigned payload, no stalled-stream protection. The three ways take turns, and a first round that warms up does not count: 400 calls of 4 KiB and 24 of 16 MiB for each row, one after the other. No concurrent load was measured. CPU time is that of the client process, counted by the kernel in steps of 10 ms.

| | Way | p50, ms | p95, ms | Throughput at p50 | CPU per object, ms |
|---|---|---|---|---|---|
| put 4 KiB | S3 client alone | 2.2 | 3.0 | 451 objects/s | 0.6 |
| put 4 KiB | library, SQLite file | 10.8 | 14.4 | 93 objects/s | 3.1 |
| put 4 KiB | library, SQLite in memory | 5.1 | 6.5 | 196 objects/s | 2.2 |
| get 4 KiB | S3 client alone | 1.4 | 2.0 | 732 objects/s | 0.3 |
| get 4 KiB | library, SQLite file | 1.7 | 2.5 | 596 objects/s | 0.8 |
| get 4 KiB | library, SQLite in memory | 1.8 | 2.7 | 548 objects/s | 0.7 |
| put 16 MiB | S3 client alone | 52.7 | 63.9 | 303 MiB/s | 4.2 |
| put 16 MiB | library, SQLite file | 77.8 | 97.7 | 206 MiB/s | 48.3 |
| put 16 MiB | library, SQLite in memory | 72.3 | 85.6 | 221 MiB/s | 49.2 |
| get 16 MiB | S3 client alone | 14.3 | 20.2 | 1121 MiB/s | 11.2 |
| get 16 MiB | library, SQLite file | 14.7 | 18.3 | 1086 MiB/s | 15.4 |
| get 16 MiB | library, SQLite in memory | 13.6 | 20.9 | 1180 MiB/s | 15.8 |

A small `put` is dominated by the two transactions that come before the object is visible; the difference between the file and the memory rows is the disk. A large `put` costs more CPU, mostly because the library computes the SHA-256 of what it stores (not profiled).

## SQL statements

The numbers that `without_extensions_the_calls_send_as_many_statements_as_the_core_alone` (`src/tests/costs.rs`) holds fixed, with two providers without limits. No extension in use.

| Call | SQLite | PostgreSQL and MySQL |
|---|---|---|
| `put`, a new key | 17 | 21 |
| `put`, an existing key | 26 | 31 |
| `get` | 1 | 1 |
| `head` | 1 | 1 |
| `presign_get` | 1 | 1 |
| `delete` | 13 | 14 |

## Memory

Peak resident memory of a process that stores one body in pieces of 64 KiB and reads it back, median of 5.

| Object | Peak RSS, MiB | CPU, ms |
|---|---|---|
| 1 MiB | 19 | 10 |
| 256 MiB | 21 | 890 |

## Amplification

One object of 64 KiB. Room is what the limit on bytes counts, as a multiple of the size. The upload of the browser is not a request of the library.

| Operation | Requests of the library | Room at most | Room afterwards |
|---|---|---|---|
| `put` | 1 put | 1 x | 1 x |
| Direct upload and `complete_upload` | 3 head, 1 copy, 1 delete | 2 x | 2 x |
| `put` with two copies | 2 put | 2 x | 2 x |
| `put`, the first request answered 503 | 2 put | 1 x | 1 x |

After `complete_upload` the room of the staging object stays taken until the ticket has expired, because its link could write it again.

## Size

The crate is 335 KiB packed, 1.3 MiB unpacked (`cargo package`). Below, the crates that are built for Linux x64 besides this one, and the size of their packed sources. It is what has to be downloaded and compiled, not what ends up in a program.

| Features | Crates | Packed sources, MiB |
|---|---|---|
| `sqlite` only, no store built in | 112 | 12.5 |
| default: `sqlite`, `s3` | 180 | 19.5 |
| default and `postgres` | 194 | 20.4 |
| default and `mysql` | 198 | 20.8 |
| all features | 213 | 25.9 |

## Budgets

These fail the build:

| What | Budget | Why |
|---|---|---|
| SQL statements of a call | The table above | With a database over the network each one is a round trip |
| Bytes of a body in memory while 192 MiB are stored and read (`memory_stays_bounded_while_streaming`) | 8 MiB while writing, 4 MiB for one chunk while reading | A body must not be held in memory |
| What the default install links (`scripts/consumer.sh`) | No driver of PostgreSQL or MySQL, no zstd, no broker client | An application pays only for what it turns on |

Times are not a gate: machines differ, and one run on a busy machine gives no figure for the noise. Before a change to the path of `put` or `get`, run `cargo run --release -- speed` before and after on the same quiet machine.
