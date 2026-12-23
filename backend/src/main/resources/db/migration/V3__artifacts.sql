CREATE TABLE artifacts (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    job_id          UUID         NOT NULL REFERENCES jobs(id) ON DELETE RESTRICT,
    execution_id    UUID         NOT NULL REFERENCES job_executions(id) ON DELETE RESTRICT,
    filename        VARCHAR(255) NOT NULL,
    storage_key     VARCHAR(512) NOT NULL UNIQUE,
    content_type    VARCHAR(128) NOT NULL,
    format          VARCHAR(32)  NOT NULL,
    file_size       BIGINT       NOT NULL CHECK (file_size >= 0),
    sha256_checksum VARCHAR(64)  NOT NULL,
    status          VARCHAR(16)  NOT NULL DEFAULT 'STAGED' CHECK (status IN ('STAGED', 'READY')),
    created_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_artifacts_execution_id UNIQUE (execution_id)
);

CREATE INDEX idx_artifacts_job_id ON artifacts(job_id);
CREATE INDEX idx_artifacts_staged_created_at ON artifacts(status, created_at) WHERE status = 'STAGED';
