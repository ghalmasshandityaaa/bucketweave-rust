CREATE TABLE IF NOT EXISTS bucketweave_replicas (
    namespace        TEXT COLLATE "C" NOT NULL,
    generation       TEXT COLLATE "C" NOT NULL,
    target_fp        TEXT COLLATE "C" NOT NULL,
    provider_id      TEXT COLLATE "C" NOT NULL,
    logical_key      TEXT COLLATE "C" NOT NULL,
    physical_key     TEXT COLLATE "C" NOT NULL,
    provider_version TEXT,
    ownership        TEXT COLLATE "C" NOT NULL,
    state            TEXT COLLATE "C" NOT NULL,
    stored_size      BIGINT NOT NULL,
    etag             TEXT,
    transfer_id      TEXT COLLATE "C",
    charges          TEXT NOT NULL,
    verified_at      BIGINT,
    last_error       TEXT COLLATE "C",
    created_at       BIGINT NOT NULL,
    updated_at       BIGINT NOT NULL,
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
