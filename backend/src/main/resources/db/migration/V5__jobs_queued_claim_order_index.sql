CREATE INDEX IF NOT EXISTS idx_jobs_queued_claim_order
    ON jobs (
        (CASE priority
            WHEN 'CRITICAL' THEN 0
            WHEN 'HIGH' THEN 1
            WHEN 'NORMAL' THEN 2
            WHEN 'LOW' THEN 3
            ELSE 4
        END),
        created_at ASC,
        id ASC
    )
    WHERE status = 'QUEUED' AND active_execution_id IS NULL;
