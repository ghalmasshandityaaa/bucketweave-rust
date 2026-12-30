# 4. Room is reserved before the first byte

Status: accepted

## Context

Free allowances are small and shared by many processes, and going over them costs money. Counting after the upload is too late: ten uploads that run at once would all see the same free space.

## Decision

- A write first reserves everything it may use, in one transaction: bytes, objects, and every request it may send, with the second attempt and the staging copy included. The same transaction chooses the provider and moves the round robin on.
- Providers that share one allowance are one **billing group**. Each group has a gate row that is locked before its usage is read, so that writers for the last place wait for each other.
- When the operation ends, the reservation becomes what was used. What may have been sent counts as sent. Bytes count until their deletion is confirmed.
- The choice itself is a pure function of a snapshot. `explainWrite` runs the same function and stores nothing.
- Limits are recorded in the database. A process with other limits for the same group is refused (`POLICY_CONFLICT`) until it says that the change is meant.

## Consequences

- A limit holds with any number of processes, at any moment, for everything that goes through the library.
- It errs on the careful side. An overwrite of a large file needs room for both, and an upload can be refused although it would have fitted after a cleanup.
- Writers of one group take turns for the length of a short transaction.
- The counters are estimates of what the provider counts. They see nothing that goes around the library ([providers](../providers.md#why-the-counters-are-not-the-invoice)).
- Reading is not reserved. It is counted after the fact, and only where the group has a limit for it.

## Rejected

- **Counters in memory or in Redis.** They are lost, or drift from the routes, when a process dies.
- **Asking the provider how full it is.** Few can tell, the numbers are hours old, and listing a bucket costs requests.
- **Giving the reservation back after a timeout.** The bytes may be there. Only a look at the provider can tell.
- **One global lock.** Groups have nothing to do with each other.
