CREATE TABLE IF NOT EXISTS bucketweave_jobs (
    id          TEXT COLLATE "C" NOT NULL,
    namespace   TEXT COLLATE "C" NOT NULL,
    kind        TEXT COLLATE "C" NOT NULL,
    state       TEXT COLLATE "C" NOT NULL,
    dedupe_key  TEXT COLLATE "C",
    logical_key TEXT COLLATE "C",
    generation  TEXT COLLATE "C",
    provider_id TEXT COLLATE "C",
    target_fp   TEXT COLLATE "C",
    params      TEXT NOT NULL,
    position    TEXT,
    progress    TEXT NOT NULL,
    attempt     BIGINT NOT NULL,
    lease_owner TEXT COLLATE "C",
    lease_until BIGINT NOT NULL,
    fence       BIGINT NOT NULL,
    next_at     BIGINT NOT NULL,
    last_error  TEXT COLLATE "C",
    created_at  BIGINT NOT NULL,
    updated_at  BIGINT NOT NULL,
    PRIMARY KEY (id)
);
--;;
CREATE UNIQUE INDEX IF NOT EXISTS bucketweave_jobs_dedupe ON bucketweave_jobs (namespace, dedupe_key);
--;;
CREATE INDEX IF NOT EXISTS bucketweave_jobs_due ON bucketweave_jobs (state, next_at);
--;;
CREATE INDEX IF NOT EXISTS bucketweave_jobs_target ON bucketweave_jobs (target_fp, state);
