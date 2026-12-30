CREATE TABLE IF NOT EXISTS bucketweave_jobs (
    id          TEXT NOT NULL,
    namespace   TEXT NOT NULL,
    kind        TEXT NOT NULL,
    state       TEXT NOT NULL,
    dedupe_key  TEXT,
    logical_key TEXT,
    generation  TEXT,
    provider_id TEXT,
    target_fp   TEXT,
    params      TEXT NOT NULL,
    position    TEXT,
    progress    TEXT NOT NULL,
    attempt     INTEGER NOT NULL,
    lease_owner TEXT,
    lease_until INTEGER NOT NULL,
    fence       INTEGER NOT NULL,
    next_at     INTEGER NOT NULL,
    last_error  TEXT,
    created_at  INTEGER NOT NULL,
    updated_at  INTEGER NOT NULL,
    PRIMARY KEY (id)
);
--;;
CREATE UNIQUE INDEX IF NOT EXISTS bucketweave_jobs_dedupe ON bucketweave_jobs (namespace, dedupe_key);
--;;
CREATE INDEX IF NOT EXISTS bucketweave_jobs_due ON bucketweave_jobs (state, next_at);
--;;
CREATE INDEX IF NOT EXISTS bucketweave_jobs_target ON bucketweave_jobs (target_fp, state);
