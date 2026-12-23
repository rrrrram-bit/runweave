ALTER TABLE artifacts
    DROP CONSTRAINT IF EXISTS artifacts_status_check;

ALTER TABLE artifacts
    ADD CONSTRAINT artifacts_status_check
    CHECK (status IN ('STAGED', 'READY', 'DELETING'));

ALTER TABLE artifacts
    ADD COLUMN IF NOT EXISTS deleting_started_at TIMESTAMPTZ NULL;

CREATE INDEX IF NOT EXISTS idx_artifacts_deleting_started_at
    ON artifacts (deleting_started_at ASC, id ASC)
    WHERE status = 'DELETING';
