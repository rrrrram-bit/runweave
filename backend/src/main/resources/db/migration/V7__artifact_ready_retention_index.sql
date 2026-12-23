CREATE INDEX IF NOT EXISTS idx_artifacts_ready_created_at
    ON artifacts (created_at ASC, id ASC)
    WHERE status = 'READY';
