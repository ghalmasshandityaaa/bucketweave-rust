# 7. Recovery is explicit, and deletes nothing on a guess

Status: accepted

## Context

After a crash there may be bytes that no row knows, and rows whose bytes never arrived. After a restored backup the catalog is older than the buckets. Cleaning up too eagerly destroys files, and cleaning up never costs money.

## Decision

- What an operation is about to do is stored before it does it. So there is a row for everything that may exist at a provider.
- Maintenance is a call of the application with bounds for time, items and bytes. It finishes what has proof (size and hash are stored), after the content policy if one is required ([8](0008-content-checks.md)), and gives up what has none.
- Deleting is a row of its own that stays until the provider confirms that the bytes are gone. It is retried with growing delays, never dropped, and counts against the limits until then.
- A key whose upload has an unknown end is deleted twice: at once, and again after an hour, because a late write may still land. For tickets it is 15 minutes after they expire.
- Every path that deletes published bytes asks one check first: does any route, version or copy refer to them, in any namespace, and is there a retention or a legal hold.
- A restored catalog does not delete anything until `verifyRestore` has asked the providers for every copy, or somebody accepts the loss.
- While the database is lost, `openRecovery` reads from a snapshot. It cannot write, so there is never a second truth.
- What was found in a bucket and is not known is reported, not deleted.

## Consequences

- The worst case of a crash is space that is counted for too long, not a lost file.
- An application without scheduled maintenance slowly fills its allowance.
- A snapshot older than the last write has lost that write. The library says which objects are missing, but cannot name objects that it never knew ([recovery](../recovery.md)).

## Rejected

- **A garbage collector that lists buckets and deletes what is unknown.** With an old catalog, a wrong prefix or a second application it deletes real files.
- **Names and metadata stored with the objects, to rebuild the catalog from the buckets.** They would tell the provider what the files are, could not say which copy is the current one, and a rebuild costs a request per object.
- **A thread that cleans up by itself.** It does not run in serverless functions, and surprises everywhere else.
- **Lifecycle rules of the providers for everything.** They do not know which file is in use. One is useful for the staging prefix only.
