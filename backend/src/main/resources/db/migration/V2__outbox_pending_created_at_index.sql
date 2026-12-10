CREATE INDEX idx_outbox_pending_created_at
    ON outbox_events(created_at ASC)
    WHERE status = 'PENDING';
