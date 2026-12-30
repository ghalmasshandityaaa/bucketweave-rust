# 5. Leases and fences instead of long locks

Status: accepted

## Context

An upload can take minutes. A database lock must not be held that long, and a process can die in the middle. Another process has to be able to take over, without both of them finishing the same work.

## Decision

- No transaction and no lock is open while a provider is contacted.
- Every operation is a row with a state, a lease and a fence. Each change says which state and which fence it expects. If no row changes, somebody else was faster, and the row is read again.
- The lease of a write ends 30 seconds after the deadline of the operation. The operation stops at its deadline, so a slow writer cannot publish after a takeover.
- Whoever takes over an expired lease adds 1 to the fence.
- The first lease on a free row does not change the fence. The statement that takes a lease therefore also compares the **owner** it has read, and every operation has a random owner id of its own. A race test found this: without it two callers could both take a free row.
- All transactions lock in the same order: strategy cursor (and the state of versioning, for who changes it), gates by name, route, transfers. Opening a client locks its rows in `cursors` one by one, in the order of their bytes.
- A deadlock or a serialization failure repeats the whole transaction, up to 5 attempts, with random delays.
- With a server database the clock is that of the server.

## Consequences

- A crash leaves a row that says how far the work came. Maintenance finishes or undoes it when the lease has ended, by default up to 5 and a half minutes later.
- Any number of processes may run maintenance at the same time.
- An overwrite against an overwrite has one winner. The other one gets `CONFLICT` and does not wait.
- Long operations need a longer `operationMs`, and a crash of one of them then takes longer to be noticed.

## Rejected

- **`SELECT ... FOR UPDATE` during the upload.** It holds connections for minutes and blocks every other writer of the key.
- **Heartbeats.** They need a thread or a timer, and a paused process believes that it still holds the lease.
- **Advisory locks for operations.** They end with the connection and say nothing about how far the work came. One is used for migrations, which are short.
- **A coordinator such as etcd.** The database is there already.
