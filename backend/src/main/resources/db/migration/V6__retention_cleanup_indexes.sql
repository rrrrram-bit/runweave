CREATE INDEX IF NOT EXISTS idx_job_logs_logged_at_id
    ON job_logs (logged_at ASC, id ASC);

CREATE INDEX IF NOT EXISTS idx_outbox_published_at_id
    ON outbox_events (published_at ASC, id ASC)
    WHERE status = 'PUBLISHED' AND published_at IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_refresh_tokens_expires_at_id
    ON refresh_tokens (expires_at ASC, id ASC);
