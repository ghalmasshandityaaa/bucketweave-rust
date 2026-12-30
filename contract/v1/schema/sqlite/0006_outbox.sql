CREATE TABLE IF NOT EXISTS bucketweave_outbox (
    id          TEXT NOT NULL,
    namespace   TEXT NOT NULL,
    logical_key TEXT NOT NULL,
    sequence    INTEGER NOT NULL,
    event_type  TEXT NOT NULL,
    payload     TEXT NOT NULL,
    state       TEXT NOT NULL,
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
CREATE INDEX IF NOT EXISTS bucketweave_outbox_due ON bucketweave_outbox (namespace, state, next_at);
--;;
CREATE INDEX IF NOT EXISTS bucketweave_outbox_key ON bucketweave_outbox (namespace, logical_key, sequence);
