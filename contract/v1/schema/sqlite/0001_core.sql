CREATE TABLE IF NOT EXISTS bucketweave_migrations (
    id         TEXT NOT NULL,
    checksum   TEXT NOT NULL,
    applied_at INTEGER NOT NULL,
    min_reader INTEGER NOT NULL,
    min_writer INTEGER NOT NULL,
    PRIMARY KEY (id)
);
--;;
CREATE TABLE IF NOT EXISTS bucketweave_routes (
    namespace        TEXT NOT NULL,
    logical_key      TEXT NOT NULL,
    state            TEXT NOT NULL,
    revision         INTEGER NOT NULL,
    generation       TEXT NOT NULL,
    provider_id      TEXT NOT NULL,
    target_fp        TEXT NOT NULL,
    physical_key     TEXT NOT NULL,
    provider_version TEXT,
    ownership        TEXT NOT NULL,
    size             INTEGER NOT NULL,
    stored_size      INTEGER NOT NULL,
    sha256           TEXT,
    etag             TEXT,
    content_type     TEXT NOT NULL,
    metadata         TEXT NOT NULL,
    tags             TEXT NOT NULL,
    transform        TEXT,
    copies           INTEGER NOT NULL,
    policy_revision  TEXT NOT NULL,
    created_at       INTEGER NOT NULL,
    updated_at       INTEGER NOT NULL,
    PRIMARY KEY (namespace, logical_key)
);
--;;
CREATE INDEX IF NOT EXISTS bucketweave_routes_target ON bucketweave_routes (target_fp, physical_key);
--;;
CREATE INDEX IF NOT EXISTS bucketweave_routes_state ON bucketweave_routes (state, updated_at);
--;;
CREATE TABLE IF NOT EXISTS bucketweave_transfers (
    id               TEXT NOT NULL,
    namespace        TEXT NOT NULL,
    logical_key      TEXT NOT NULL,
    kind             TEXT NOT NULL,
    state            TEXT NOT NULL,
    generation       TEXT NOT NULL,
    base_revision    INTEGER NOT NULL,
    provider_id      TEXT NOT NULL,
    target_fp        TEXT NOT NULL,
    physical_key     TEXT NOT NULL,
    staging_key      TEXT,
    provider_version TEXT,
    remote_upload_id TEXT,
    part_size        INTEGER,
    size             INTEGER NOT NULL,
    stored_size      INTEGER NOT NULL,
    sha256           TEXT,
    etag             TEXT,
    content_type     TEXT NOT NULL,
    metadata         TEXT NOT NULL,
    tags             TEXT NOT NULL,
    transform        TEXT,
    caller_scope     TEXT,
    idem_key         TEXT,
    idem_fp          TEXT,
    charges          TEXT NOT NULL,
    attempt          INTEGER NOT NULL,
    lease_owner      TEXT,
    lease_until      INTEGER NOT NULL,
    fence            INTEGER NOT NULL,
    expires_at       INTEGER,
    next_at          INTEGER NOT NULL,
    final_after      INTEGER,
    last_error       TEXT,
    result           TEXT,
    policy_revision  TEXT NOT NULL,
    created_at       INTEGER NOT NULL,
    updated_at       INTEGER NOT NULL,
    PRIMARY KEY (id)
);
--;;
CREATE UNIQUE INDEX IF NOT EXISTS bucketweave_transfers_idem ON bucketweave_transfers (namespace, idem_key);
--;;
CREATE INDEX IF NOT EXISTS bucketweave_transfers_due ON bucketweave_transfers (state, next_at);
--;;
CREATE INDEX IF NOT EXISTS bucketweave_transfers_key ON bucketweave_transfers (namespace, logical_key);
--;;
CREATE INDEX IF NOT EXISTS bucketweave_transfers_target ON bucketweave_transfers (target_fp, state);
--;;
CREATE TABLE IF NOT EXISTS bucketweave_usage (
    scope      TEXT NOT NULL,
    metric     TEXT NOT NULL,
    window_id  TEXT NOT NULL,
    reserved   INTEGER NOT NULL,
    committed  INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (scope, metric, window_id)
);
--;;
CREATE TABLE IF NOT EXISTS bucketweave_cursors (
    namespace  TEXT NOT NULL,
    name       TEXT NOT NULL,
    value      TEXT NOT NULL,
    revision   INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (namespace, name)
);
