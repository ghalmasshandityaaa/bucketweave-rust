CREATE TABLE IF NOT EXISTS bucketweave_audit (
    namespace    TEXT COLLATE "C" NOT NULL,
    seq          BIGINT NOT NULL,
    occurred_at  BIGINT NOT NULL,
    actor        TEXT,
    action       TEXT COLLATE "C" NOT NULL,
    logical_key  TEXT COLLATE "C",
    generation   TEXT COLLATE "C",
    revision     BIGINT,
    provider_id  TEXT COLLATE "C",
    operation_id TEXT COLLATE "C",
    outcome      TEXT COLLATE "C" NOT NULL,
    code         TEXT COLLATE "C",
    details      TEXT NOT NULL,
    prev_hash    TEXT COLLATE "C" NOT NULL,
    hash         TEXT COLLATE "C" NOT NULL,
    PRIMARY KEY (namespace, seq)
);
--;;
CREATE INDEX IF NOT EXISTS bucketweave_audit_key ON bucketweave_audit (namespace, logical_key);
