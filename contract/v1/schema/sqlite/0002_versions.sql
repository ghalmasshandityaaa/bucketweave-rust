CREATE TABLE IF NOT EXISTS bucketweave_versions (
    namespace         TEXT NOT NULL,
    logical_key       TEXT NOT NULL,
    revision          INTEGER NOT NULL,
    generation        TEXT NOT NULL,
    kind              TEXT NOT NULL,
    provider_id       TEXT NOT NULL,
    target_fp         TEXT NOT NULL,
    physical_key      TEXT NOT NULL,
    provider_version  TEXT,
    ownership         TEXT NOT NULL,
    size              INTEGER NOT NULL,
    stored_size       INTEGER NOT NULL,
    sha256            TEXT,
    etag              TEXT,
    content_type      TEXT NOT NULL,
    metadata          TEXT NOT NULL,
    tags              TEXT NOT NULL,
    transform         TEXT,
    policy_revision   TEXT NOT NULL,
    noncurrent_at     INTEGER,
    retention_mode    TEXT,
    retain_until      INTEGER,
    legal_hold        INTEGER NOT NULL,
    provider_enforced INTEGER NOT NULL,
    created_at        INTEGER NOT NULL,
    updated_at        INTEGER NOT NULL,
    PRIMARY KEY (namespace, logical_key, revision)
);
--;;
CREATE UNIQUE INDEX IF NOT EXISTS bucketweave_versions_generation ON bucketweave_versions (namespace, generation);
--;;
CREATE INDEX IF NOT EXISTS bucketweave_versions_target ON bucketweave_versions (target_fp, physical_key);
--;;
CREATE INDEX IF NOT EXISTS bucketweave_versions_noncurrent ON bucketweave_versions (namespace, noncurrent_at);
