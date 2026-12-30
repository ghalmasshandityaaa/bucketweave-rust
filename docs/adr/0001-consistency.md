# 1. The catalog decides what exists

Status: accepted

## Context

An object can lie at one of several providers, and an upload can fail at any point: before the first byte, after the last one, or with the answer lost. Providers differ in what they promise about reading after writing, listing and conditional writes. An application needs one answer to "does this key exist, and what is in it".

## Decision

- One SQL row, the route, says which generation a key has and where it is. A key exists when its route is live, whatever a provider lists.
- Content is immutable. Every write gets a new random generation and a new physical key, `<prefix>/g/<generation>`. Two attempts never write the same key, except for repeats of the same bytes within one attempt.
- The steps are always: reserve, upload, check, publish in one transaction, then delete what was replaced. Publishing compares the revision of the route with the one seen at the beginning. The loser gets `CONFLICT` and cleans up after itself.
- After a lost answer the library looks with `HEAD` before it sends again. When nobody can tell, the call fails with `UNCERTAIN` and an operation id.
- When the database cannot be read, calls fail with `CATALOG_UNAVAILABLE`. Providers are never searched instead.

## Consequences

- A read after a write sees the write, in every process, whatever the provider promises.
- Nobody ever reads half an upload.
- Without the database the objects are bytes without names. It has to be backed up ([recovery](../recovery.md)).
- Every write costs database transactions, and an overwrite needs room for the old and the new content at once.
- Listing follows the catalog: `list` across pages is not one moment in time, but no key is reported twice.

## Rejected

- **Readable upstream names.** Overwriting in place cannot be undone or guarded with every provider, and two writers could mix.
- **Asking the providers when the database is away.** An old copy could come back to life, and a deleted key could be found again.
- **Conditional writes of the providers as the lock.** Not all of them have it, and it cannot span two providers.
- **Repeating a write after a timeout without looking.** It can publish twice, or replace a newer content.
