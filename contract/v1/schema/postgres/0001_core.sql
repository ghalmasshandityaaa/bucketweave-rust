CREATE TABLE IF NOT EXISTS bucketweave_migrations (
    id         TEXT COLLATE "C" NOT NULL,
    checksum   TEXT COLLATE "C" NOT NULL,
    applied_at BIGINT NOT NULL,
    min_reader BIGINT NOT NULL,
    min_writer BIGINT NOT NULL,
    PRIMARY KEY (id)
);
--;;
CREATE TABLE IF NOT EXISTS bucketweave_routes (
    namespace        TEXT COLLATE "C" NOT NULL,
    logical_key      TEXT COLLATE "C" NOT NULL,
    state            TEXT COLLATE "C" NOT NULL,
    revision         BIGINT NOT NULL,
    generation       TEXT COLLATE "C" NOT NULL,
    provider_id      TEXT COLLATE "C" NOT NULL,
    target_fp        TEXT COLLATE "C" NOT NULL,
    physical_key     TEXT COLLATE "C" NOT NULL,
    provider_version TEXT,
    ownership        TEXT COLLATE "C" NOT NULL,
    size             BIGINT NOT NULL,
    stored_size      BIGINT NOT NULL,
    sha256           TEXT COLLATE "C",
    etag             TEXT,
    content_type     TEXT NOT NULL,
    metadata         TEXT NOT NULL,
    tags             TEXT NOT NULL,
    transform        TEXT,
    copies           BIGINT NOT NULL,
    policy_revision  TEXT COLLATE "C" NOT NULL,
    created_at       BIGINT NOT NULL,
    updated_at       BIGINT NOT NULL,
    PRIMARY KEY (namespace, logical_key)
);
--;;
CREATE INDEX IF NOT EXISTS bucketweave_routes_target ON bucketweave_routes (target_fp, physical_key);
--;;
CREATE INDEX IF NOT EXISTS bucketweave_routes_state ON bucketweave_routes (state, updated_at);
--;;
CREATE TABLE IF NOT EXISTS bucketweave_transfers (
    id               TEXT COLLATE "C" NOT NULL,
    namespace        TEXT COLLATE "C" NOT NULL,
    logical_key      TEXT COLLATE "C" NOT NULL,
    kind             TEXT COLLATE "C" NOT NULL,
    state            TEXT COLLATE "C" NOT NULL,
    generation       TEXT COLLATE "C" NOT NULL,
    base_revision    BIGINT NOT NULL,
    provider_id      TEXT COLLATE "C" NOT NULL,
    target_fp        TEXT COLLATE "C" NOT NULL,
    physical_key     TEXT COLLATE "C" NOT NULL,
    staging_key      TEXT COLLATE "C",
    provider_version TEXT,
    remote_upload_id TEXT,
    part_size        BIGINT,
    size             BIGINT NOT NULL,
    stored_size      BIGINT NOT NULL,
    sha256           TEXT COLLATE "C",
    etag             TEXT,
    content_type     TEXT NOT NULL,
    metadata         TEXT NOT NULL,
    tags             TEXT NOT NULL,
    transform        TEXT,
    caller_scope     TEXT COLLATE "C",
    idem_key         TEXT COLLATE "C",
    idem_fp          TEXT COLLATE "C",
    charges          TEXT NOT NULL,
    attempt          BIGINT NOT NULL,
    lease_owner      TEXT COLLATE "C",
    lease_until      BIGINT NOT NULL,
    fence            BIGINT NOT NULL,
    expires_at       BIGINT,
    next_at          BIGINT NOT NULL,
    final_after      BIGINT,
    last_error       TEXT COLLATE "C",
    result           TEXT,
    policy_revision  TEXT COLLATE "C" NOT NULL,
    created_at       BIGINT NOT NULL,
    updated_at       BIGINT NOT NULL,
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
    scope      TEXT COLLATE "C" NOT NULL,
    metric     TEXT COLLATE "C" NOT NULL,
    window_id  TEXT COLLATE "C" NOT NULL,
    reserved   BIGINT NOT NULL,
    committed  BIGINT NOT NULL,
    updated_at BIGINT NOT NULL,
    PRIMARY KEY (scope, metric, window_id)
);
--;;
CREATE TABLE IF NOT EXISTS bucketweave_cursors (
    namespace  TEXT COLLATE "C" NOT NULL,
    name       TEXT COLLATE "C" NOT NULL,
    value      TEXT NOT NULL,
    revision   BIGINT NOT NULL,
    updated_at BIGINT NOT NULL,
    PRIMARY KEY (namespace, name)
);
