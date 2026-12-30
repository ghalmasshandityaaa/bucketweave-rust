# Security

Please report a vulnerability privately, through [Report a vulnerability](https://github.com/ghalmasshandityaaa/bucketweave-rust/security/advisories/new) on GitHub, and not in an issue. Use made-up keys and data in the report. Only the latest version gets fixes.

What the library does, and what stays with your application:

- **Who may do what** is decided by the `authorizer` that you pass. Without one, whoever can call the client can do everything. Take the principal, its attributes and the `caller_scope` from your session, never from the request.
- **Signed links and upload tickets are credentials.** Whoever has one can use it until it expires, also when the right to it was taken away since. Keep them out of logs, and `expires_in` short.
- **Uploaded content is not trusted.** The size, the type and, if you pass a `sha256`, the content are checked, but not what is in the file. Use a `content_policy` for that, and serve files of users from another domain or as a download.
- **Credentials and signed URLs** are in no message, event or database row. `Error::native()` returns the original error, which can hold them.
- **The catalog** has the names, metadata and tags of all files in plain text. Protect the database like the files. A backup has the same content unless you pass `keys`.
- **Encryption** (`transforms`) hides the content from the provider, not its size or when it is used. When the key is lost, so are the files.
- **Retention** is kept by the library. Somebody with the credentials of the bucket or of the database can go around it, unless the provider enforces it, too.
- **The audit chain** shows that rows were changed, removed or cut off. Somebody who can write to the database can also write a new chain: keep the `head` that `verify_chain` returns somewhere else, and compare.
