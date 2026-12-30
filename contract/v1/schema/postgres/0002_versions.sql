CREATE TABLE IF NOT EXISTS bucketweave_versions (
    namespace         TEXT COLLATE "C" NOT NULL,
    logical_key       TEXT COLLATE "C" NOT NULL,
    revision          BIGINT NOT NULL,
    generation        TEXT COLLATE "C" NOT NULL,
    kind              TEXT COLLATE "C" NOT NULL,
    provider_id       TEXT COLLATE "C" NOT NULL,
    target_fp         TEXT COLLATE "C" NOT NULL,
    physical_key      TEXT COLLATE "C" NOT NULL,
    provider_version  TEXT,
    ownership         TEXT COLLATE "C" NOT NULL,
    size              BIGINT NOT NULL,
    stored_size       BIGINT NOT NULL,
    sha256            TEXT COLLATE "C",
    etag              TEXT,
    content_type      TEXT NOT NULL,
    metadata          TEXT NOT NULL,
    tags              TEXT NOT NULL,
    transform         TEXT,
    policy_revision   TEXT COLLATE "C" NOT NULL,
    noncurrent_at     BIGINT,
    retention_mode    TEXT COLLATE "C",
    retain_until      BIGINT,
    legal_hold        BIGINT NOT NULL,
    provider_enforced BIGINT NOT NULL,
    created_at        BIGINT NOT NULL,
    updated_at        BIGINT NOT NULL,
    PRIMARY KEY (namespace, logical_key, revision)
);
--;;
CREATE UNIQUE INDEX IF NOT EXISTS bucketweave_versions_generation ON bucketweave_versions (namespace, generation);
--;;
CREATE INDEX IF NOT EXISTS bucketweave_versions_target ON bucketweave_versions (target_fp, physical_key);
--;;
CREATE INDEX IF NOT EXISTS bucketweave_versions_noncurrent ON bucketweave_versions (namespace, noncurrent_at);
