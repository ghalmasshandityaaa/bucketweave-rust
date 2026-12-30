# Changelog

## 0.1.0 (not released)

First version, on contract version 1:

- `Client`: `put`, `get`, `head`, `verify`, `exists`, `list`, `delete`, `copy`, `move_object`, `move_prefix`, `presign_get`, `presign_put`, `complete_upload`, `abort_upload`, `transfer_status`, `locate`, `usage`, `health`, `explain_write`, `explain_read`, `inspect`, `reload`, `migrate`, `run_maintenance` and `cleanup`
- S3 and compatible stores, Azure Blob Storage, Google Cloud Storage, a directory, or a backend of your own
- Extensions, each off until it is used: `versions`, `replicas`, `scrub`, `uploads`, `encryption`, `lifecycle`, `drain`, `imports`, `portability`, `outbox`, `audit`, `backups`, `relocation`, `jobs`, `metrics` and `admin`
- `Recovery` reads objects by a backup while the database is lost
- `webhook` signs and checks webhooks
- SQLite, Postgres and MySQL as the catalog
