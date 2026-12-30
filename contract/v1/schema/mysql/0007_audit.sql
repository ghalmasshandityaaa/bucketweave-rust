CREATE TABLE IF NOT EXISTS bucketweave_audit (
    namespace    VARBINARY(63) NOT NULL,
    seq          BIGINT NOT NULL,
    occurred_at  BIGINT NOT NULL,
    actor        TEXT,
    action       VARCHAR(32) NOT NULL,
    logical_key  VARBINARY(1024),
    generation   VARCHAR(32),
    revision     BIGINT,
    provider_id  VARCHAR(63),
    operation_id VARCHAR(32),
    outcome      VARCHAR(16) NOT NULL,
    code         VARCHAR(64),
    details      MEDIUMTEXT NOT NULL,
    prev_hash    VARCHAR(64) NOT NULL,
    hash         VARCHAR(64) NOT NULL,
    PRIMARY KEY (namespace, seq),
    KEY bucketweave_audit_key (namespace, logical_key)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin;
