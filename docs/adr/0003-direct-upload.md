# 3. Direct uploads go through a staging key

Status: accepted

## Context

A browser should send a file straight to the provider, so that the bytes do not pass through the application. The signed URL for that is a credential: whoever has it can use it until it expires, more than once, and also after the application has looked at the file.

## Decision

- A ticket is good for a **staging** key only, `<prefix>/s/<upload id>`. Nothing ever reads from there but the library.
- Length and content type are signed headers, and so is the SHA-256 when the caller gives one and the provider can check it.
- `completeUpload` looks at the staging object, copies it to a new final key **on the condition that its ETag is still the one just seen**, checks the copy, asks the content policy about the copy, and publishes the copy.
- A final key is never written twice. After a copy whose outcome is unknown the upload gets a new one.
- The ticket also signs a copy condition that can never hold (`x-amz-copy-source-if-match: "bw-never"`). A store that accepts headers that were not signed then refuses to turn the upload into a copy of another object.
- A provider without a conditional copy, or whose protection nobody has verified, is not used for direct uploads. The error says so and names `put` as the alternative.

## Consequences

- Using a ticket again after publication changes nothing that anybody can read.
- The reservation is twice the size of the file until the staging object is deleted.
- Each upload costs one copy request and a few `HEAD` requests more than a plain one.
- Several providers need a test and an override first ([providers](../providers.md#direct-upload)). Azure cannot do it at all: its signed links bind neither length nor type. Google needs one through either interface ([security](../security.md#google-cloud-storage)).

## Rejected

- **Signing the final key.** The holder of the URL could replace the object after it was checked.
- **Trusting what the browser reports.** It can report anything.
- **`If-None-Match: *` on the upload instead of a copy.** Not every provider has it, and the file would be visible at its final key before it was checked.
- **POST policies.** They can limit the size, but several providers have none, and the replay problem stays.
- **A proxy in the library.** The bytes would pass through the application after all. For that there is `put` with a stream.
