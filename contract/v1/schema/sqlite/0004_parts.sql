CREATE TABLE IF NOT EXISTS bucketweave_parts (
    transfer_id TEXT NOT NULL,
    part_number INTEGER NOT NULL,
    size        INTEGER NOT NULL,
    etag        TEXT,
    sha256      TEXT,
    created_at  INTEGER NOT NULL,
    updated_at  INTEGER NOT NULL,
    PRIMARY KEY (transfer_id, part_number)
);
