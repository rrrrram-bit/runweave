CREATE EXTENSION IF NOT EXISTS "pgcrypto";

CREATE TABLE users (
    id            UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    email         VARCHAR(255) NOT NULL UNIQUE,
    password_hash VARCHAR(255) NOT NULL,
    full_name     VARCHAR(150) NOT NULL,
    role          VARCHAR(32)  NOT NULL DEFAULT 'USER' CHECK (role IN ('USER', 'ADMIN')),
    is_active     BOOLEAN      NOT NULL DEFAULT TRUE,
    created_at    TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at    TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE TABLE refresh_tokens (
    id         UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id    UUID        NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    token_hash VARCHAR(64) NOT NULL UNIQUE,
    expires_at TIMESTAMPTZ NOT NULL,
    revoked_at TIMESTAMPTZ NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_refresh_tokens_user_id ON refresh_tokens(user_id);

CREATE TABLE workers (
    id                VARCHAR(128) PRIMARY KEY,
    hostname          VARCHAR(255) NOT NULL,
    status            VARCHAR(32)  NOT NULL DEFAULT 'ACTIVE' CHECK (status IN ('ACTIVE', 'DRAINING', 'OFFLINE')),
    max_concurrency   INT          NOT NULL CHECK (max_concurrency > 0),
    active_jobs       INT          NOT NULL DEFAULT 0 CHECK (active_jobs >= 0),
    version           VARCHAR(64)  NULL,
    last_heartbeat_at TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    registered_at     TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_workers_status_heartbeat ON workers(status, last_heartbeat_at);

CREATE TABLE job_schedules (
    id                 UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    created_by         UUID             NOT NULL REFERENCES users(id),
    name               VARCHAR(200)     NOT NULL,
    job_type           VARCHAR(64)      NOT NULL CHECK (job_type IN ('HTTP_WEBHOOK', 'DATA_SYNC', 'REPORT_GENERATION')),
    payload            JSONB            NOT NULL DEFAULT '{}'::jsonb,
    priority           VARCHAR(16)      NOT NULL DEFAULT 'NORMAL' CHECK (priority IN ('CRITICAL', 'HIGH', 'NORMAL', 'LOW')),
    cron_expression    VARCHAR(100)     NOT NULL,
    timezone           VARCHAR(64)      NOT NULL DEFAULT 'UTC',
    misfire_policy     VARCHAR(32)      NOT NULL DEFAULT 'FIRE_ONCE' CHECK (misfire_policy IN ('SKIP', 'FIRE_ONCE', 'CATCH_UP')),
    max_retries        INT              NOT NULL DEFAULT 3 CHECK (max_retries >= 0),
    initial_backoff_ms BIGINT           NOT NULL DEFAULT 5000 CHECK (initial_backoff_ms > 0),
    backoff_multiplier DOUBLE PRECISION NOT NULL DEFAULT 2.0 CHECK (backoff_multiplier >= 1.0),
    timeout_ms         BIGINT           NOT NULL DEFAULT 300000 CHECK (timeout_ms > 0),
    is_active          BOOLEAN          NOT NULL DEFAULT TRUE,
    last_run_at        TIMESTAMPTZ      NULL,
    next_run_at        TIMESTAMPTZ      NOT NULL,
    version            BIGINT           NOT NULL DEFAULT 0,
    created_at         TIMESTAMPTZ      NOT NULL DEFAULT NOW(),
    updated_at         TIMESTAMPTZ      NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_schedules_active_next_run ON job_schedules(next_run_at) WHERE is_active = TRUE;
CREATE INDEX idx_schedules_created_by ON job_schedules(created_by, created_at DESC);

CREATE TABLE jobs (
    id                       UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    created_by               UUID             NOT NULL REFERENCES users(id),
    schedule_id              UUID             NULL REFERENCES job_schedules(id) ON DELETE SET NULL,
    scheduled_for            TIMESTAMPTZ      NULL,
    name                     VARCHAR(200)     NOT NULL,
    job_type                 VARCHAR(64)      NOT NULL CHECK (job_type IN ('HTTP_WEBHOOK', 'DATA_SYNC', 'REPORT_GENERATION')),
    payload                  JSONB            NOT NULL DEFAULT '{}'::jsonb,
    priority                 VARCHAR(16)      NOT NULL DEFAULT 'NORMAL' CHECK (priority IN ('CRITICAL', 'HIGH', 'NORMAL', 'LOW')),
    status                   VARCHAR(32)      NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING', 'QUEUED', 'RUNNING', 'RETRY_SCHEDULED', 'COMPLETED', 'DEAD_LETTER', 'CANCELLED')),
    schedule_type            VARCHAR(16)      NOT NULL DEFAULT 'IMMEDIATE' CHECK (schedule_type IN ('IMMEDIATE', 'DELAYED', 'RECURRING')),
    scheduled_at             TIMESTAMPTZ      NULL,
    next_run_at              TIMESTAMPTZ      NULL,
    max_retries              INT              NOT NULL DEFAULT 3 CHECK (max_retries >= 0),
    retry_count              INT              NOT NULL DEFAULT 0 CHECK (retry_count >= 0 AND retry_count <= max_retries),
    initial_backoff_ms       BIGINT           NOT NULL DEFAULT 5000 CHECK (initial_backoff_ms > 0),
    backoff_multiplier       DOUBLE PRECISION NOT NULL DEFAULT 2.0 CHECK (backoff_multiplier >= 1.0),
    timeout_ms               BIGINT           NOT NULL DEFAULT 300000 CHECK (timeout_ms > 0),
    idempotency_key          VARCHAR(128)     NULL,
    idempotency_request_hash VARCHAR(64)      NULL,
    active_execution_id      UUID             NULL,
    lease_owner              VARCHAR(128)     NULL,
    lease_epoch              BIGINT           NOT NULL DEFAULT 0 CHECK (lease_epoch >= 0),
    lease_token              UUID             NULL,
    lease_expires_at         TIMESTAMPTZ      NULL,
    version                  BIGINT           NOT NULL DEFAULT 0,
    created_at               TIMESTAMPTZ      NOT NULL DEFAULT NOW(),
    updated_at               TIMESTAMPTZ      NOT NULL DEFAULT NOW()
);

CREATE UNIQUE INDEX uq_jobs_user_idempotency
    ON jobs(created_by, idempotency_key)
    WHERE idempotency_key IS NOT NULL;

CREATE UNIQUE INDEX uq_jobs_schedule_tick
    ON jobs(schedule_id, scheduled_for)
    WHERE schedule_id IS NOT NULL;

CREATE INDEX idx_jobs_status_next_run
    ON jobs(status, next_run_at)
    WHERE status IN ('PENDING', 'RETRY_SCHEDULED');

CREATE INDEX idx_jobs_running_lease
    ON jobs(lease_expires_at)
    WHERE status = 'RUNNING';

CREATE INDEX idx_jobs_created_by_created_at ON jobs(created_by, created_at DESC);
CREATE INDEX idx_jobs_status_priority ON jobs(status, priority);

CREATE TABLE job_executions (
    id             UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    job_id         UUID         NOT NULL REFERENCES jobs(id) ON DELETE RESTRICT,
    worker_id      VARCHAR(128) NOT NULL REFERENCES workers(id),
    lease_epoch    BIGINT       NOT NULL CHECK (lease_epoch >= 1),
    lease_token    UUID         NULL,
    attempt_number INT          NOT NULL CHECK (attempt_number >= 1),
    status         VARCHAR(32)  NOT NULL CHECK (status IN ('RUNNING', 'SUCCEEDED', 'FAILED', 'TIMED_OUT')),
    started_at     TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    finished_at    TIMESTAMPTZ  NULL,
    duration_ms    BIGINT       NULL CHECK (duration_ms >= 0),
    error_message  TEXT         NULL,
    result_summary JSONB        NULL,
    created_at     TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

ALTER TABLE jobs
    ADD CONSTRAINT fk_jobs_active_execution
    FOREIGN KEY (active_execution_id) REFERENCES job_executions(id)
    ON DELETE SET NULL
    DEFERRABLE INITIALLY DEFERRED;

CREATE UNIQUE INDEX uq_job_executions_job_attempt ON job_executions(job_id, attempt_number);
CREATE INDEX idx_job_executions_worker_status ON job_executions(worker_id, status);

CREATE TABLE job_logs (
    id           BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    execution_id UUID        NOT NULL REFERENCES job_executions(id) ON DELETE CASCADE,
    level        VARCHAR(16) NOT NULL CHECK (level IN ('DEBUG', 'INFO', 'WARN', 'ERROR')),
    message      TEXT        NOT NULL,
    metadata     JSONB       NULL,
    logged_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_job_logs_execution_id_id ON job_logs(execution_id, id ASC);

CREATE TABLE outbox_events (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    aggregate_type  VARCHAR(64) NOT NULL,
    aggregate_id    UUID        NOT NULL,
    event_type      VARCHAR(64) NOT NULL,
    payload         JSONB       NOT NULL,
    status          VARCHAR(32) NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING', 'PROCESSING', 'PUBLISHED', 'FAILED')),
    claim_token     UUID        NULL,
    locked_by       VARCHAR(128) NULL,
    locked_until    TIMESTAMPTZ NULL,
    retry_count     INT         NOT NULL DEFAULT 0 CHECK (retry_count >= 0),
    max_retries     INT         NOT NULL DEFAULT 10 CHECK (max_retries > 0),
    next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_error      TEXT        NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    published_at    TIMESTAMPTZ NULL
);

CREATE INDEX idx_outbox_pending ON outbox_events(next_attempt_at, created_at) WHERE status = 'PENDING';
CREATE INDEX idx_outbox_processing_locked ON outbox_events(locked_until) WHERE status = 'PROCESSING';
CREATE INDEX idx_outbox_aggregate ON outbox_events(aggregate_id, status);

CREATE TABLE dead_letter_jobs (
    id                UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    job_id            UUID        NOT NULL REFERENCES jobs(id) ON DELETE RESTRICT,
    last_execution_id UUID        NULL REFERENCES job_executions(id),
    job_snapshot      JSONB       NOT NULL,
    failure_reason    TEXT        NOT NULL,
    stack_trace       TEXT        NULL,
    total_attempts    INT         NOT NULL CHECK (total_attempts >= 1),
    failed_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    reprocessed_at    TIMESTAMPTZ NULL,
    reprocessed_by    UUID        NULL REFERENCES users(id)
);

CREATE UNIQUE INDEX uq_dlq_active_job ON dead_letter_jobs(job_id) WHERE reprocessed_at IS NULL;
CREATE INDEX idx_dlq_failed_at ON dead_letter_jobs(failed_at DESC) WHERE reprocessed_at IS NULL;
