CREATE TABLE IF NOT EXISTS bucketweave_parts (
    transfer_id TEXT COLLATE "C" NOT NULL,
    part_number BIGINT NOT NULL,
    size        BIGINT NOT NULL,
    etag        TEXT,
    sha256      TEXT COLLATE "C",
    created_at  BIGINT NOT NULL,
    updated_at  BIGINT NOT NULL,
    PRIMARY KEY (transfer_id, part_number)
);
