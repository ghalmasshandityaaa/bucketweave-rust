CREATE TABLE IF NOT EXISTS bucketweave_audit (
    namespace    TEXT NOT NULL,
    seq          INTEGER NOT NULL,
    occurred_at  INTEGER NOT NULL,
    actor        TEXT,
    action       TEXT NOT NULL,
    logical_key  TEXT,
    generation   TEXT,
    revision     INTEGER,
    provider_id  TEXT,
    operation_id TEXT,
    outcome      TEXT NOT NULL,
    code         TEXT,
    details      TEXT NOT NULL,
    prev_hash    TEXT NOT NULL,
    hash         TEXT NOT NULL,
    PRIMARY KEY (namespace, seq)
);
--;;
CREATE INDEX IF NOT EXISTS bucketweave_audit_key ON bucketweave_audit (namespace, logical_key);
