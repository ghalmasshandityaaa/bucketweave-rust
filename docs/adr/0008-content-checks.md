# 8. A required content check is recorded with the upload

Status: accepted

## Context

A `contentPolicy` is a function of one process. An upload can be finished by another one: a second service completes the ticket, maintenance takes over after a crash, an engine in another language does either. A process without the policy would publish content that nobody has looked at. The check has to fail closed for all of them, not only where it is configured.

## Decision

- A client with a policy leaves a **mark** in the row: `last_error` = `CONTENT_CHECK_FAILED`. It is written by the statement that issues a ticket or a multipart session, and for every kind of write by the one that stores the evidence.
- In a row that is `issued` or `verifying` this means: a check is outstanding. It does not mean that something went wrong. No other code is written over it meanwhile.
- Only a client that has a policy, and whose policy said yes, publishes a marked row. Publication clears the mark.
- A client without a policy does not touch it. Completing it fails with `CONTENT_CHECK_FAILED` before any request is sent. Maintenance gives the lease back, looks again after 10 minutes, and counts the row as `remaining`.
- A client with a policy also checks rows without the mark.
- When the policy throws or takes too long, a `put` or a copy is rejected, and a direct upload can be completed again. A multipart upload stays `verifying` and only the check is repeated, because its parts are gone and the object is complete.

## Consequences

- The policy has to be configured in **every** process that completes uploads or runs maintenance ([security](../security.md#content-checks-in-every-process)). If it is missing somewhere, uploads wait there. They are not let through.
- The policy can be asked again for the same bytes after a crash. It must give the same answer.
- No table, column or migration was added, and no statement: the mark travels in writes that happen anyway.
- One column has two meanings, depending on the state. Whoever reads the table with SQL has to know that ([schema](../schema.md#a-mark-in-last_error)).
- The mark says that some policy is required, not which one. Two processes with different policies are not noticed.

## Rejected

- **A new column.** Clearer to read. But the tables of version 1 are fixed, it would need a migration in every database, and a value that has room in an existing column does not justify that.
- **A feature in `meta:features`.** It holds for a whole namespace and for good, and an upload that was begun before it would be treated wrongly.
- **Trusting the configuration.** One forgotten process is enough, and nobody would notice.
- **Recording that the check was passed.** Between that and the publication another statement would be needed for every write, and a crash before it leads to a second check all the same.
