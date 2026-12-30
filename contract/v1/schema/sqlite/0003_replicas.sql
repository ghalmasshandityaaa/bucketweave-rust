CREATE TABLE IF NOT EXISTS bucketweave_replicas (
    namespace        TEXT NOT NULL,
    generation       TEXT NOT NULL,
    target_fp        TEXT NOT NULL,
    provider_id      TEXT NOT NULL,
    logical_key      TEXT NOT NULL,
    physical_key     TEXT NOT NULL,
    provider_version TEXT,
    ownership        TEXT NOT NULL,
    state            TEXT NOT NULL,
    stored_size      INTEGER NOT NULL,
    etag             TEXT,
    transfer_id      TEXT,
    charges          TEXT NOT NULL,
    verified_at      INTEGER,
    last_error       TEXT,
    created_at       INTEGER NOT NULL,
    updated_at       INTEGER NOT NULL,
    PRIMARY KEY (namespace, generation, target_fp)
);
--;;
CREATE INDEX IF NOT EXISTS bucketweave_replicas_target ON bucketweave_replicas (target_fp, physical_key);
--;;
CREATE INDEX IF NOT EXISTS bucketweave_replicas_state ON bucketweave_replicas (namespace, state, verified_at);
--;;
CREATE INDEX IF NOT EXISTS bucketweave_replicas_key ON bucketweave_replicas (namespace, logical_key);
--;;
CREATE INDEX IF NOT EXISTS bucketweave_replicas_transfer ON bucketweave_replicas (transfer_id);
