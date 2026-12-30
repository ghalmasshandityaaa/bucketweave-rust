CREATE TABLE IF NOT EXISTS bucketweave_outbox (
    id          TEXT COLLATE "C" NOT NULL,
    namespace   TEXT COLLATE "C" NOT NULL,
    logical_key TEXT COLLATE "C" NOT NULL,
    sequence    BIGINT NOT NULL,
    event_type  TEXT COLLATE "C" NOT NULL,
    payload     TEXT NOT NULL,
    state       TEXT COLLATE "C" NOT NULL,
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
CREATE INDEX IF NOT EXISTS bucketweave_outbox_due ON bucketweave_outbox (namespace, state, next_at);
--;;
CREATE INDEX IF NOT EXISTS bucketweave_outbox_key ON bucketweave_outbox (namespace, logical_key, sequence);
