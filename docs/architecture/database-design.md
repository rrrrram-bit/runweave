# RunWeave — Database Design

## 1. Overview

PostgreSQL 16 is the **authoritative system of record** for RunWeave. All schema migrations are managed deterministically via **Flyway** (`src/main/resources/db/migration`).

### Design Principles
- **UUID Primary Keys**: Domain entities use `UUID` (`gen_random_uuid()`) to prevent enumeration and simplify distributed ID generation.
- **Transactional Outbox (`PROCESSING` Claiming)**: `outbox_events` includes `PROCESSING`, `locked_by`, and `locked_until` so dispatchers never hold PostgreSQL row locks across Redis network calls.
- **Monotonic Fencing (`lease_epoch`)**: `jobs` tracks `lease_epoch` (incremented atomically on every claim), `active_execution_id`, `lease_owner`, `lease_token`, and `lease_expires_at`.
- **Deferred Circular Referential Integrity**: `jobs.active_execution_id` references `job_executions(id)` via `DEFERRABLE INITIALLY DEFERRED ON DELETE SET NULL`, allowing atomic single-transaction claim + execution creation without circular insert deadlocks.
- **Immutable Audit History**: `job_executions` (`UNIQUE (job_id, attempt_number)`), `job_logs`, and historical `dead_letter_jobs` rows are preserved across retries and replays.

---

## 2. Entity-Relationship Diagram

```mermaid
erDiagram
    USERS ||--o{ REFRESH_TOKENS : "owns"
    USERS ||--o{ JOB_SCHEDULES : "creates"
    USERS ||--o{ JOBS : "creates"
    JOB_SCHEDULES ||--o{ JOBS : "spawns"
    JOBS ||--o{ JOB_EXECUTIONS : "has attempts"
    JOBS |o--o| JOB_EXECUTIONS : "active_execution_id (deferred)"
    WORKERS ||--o{ JOB_EXECUTIONS : "executes"
    JOB_EXECUTIONS ||--o{ JOB_LOGS : "produces"
    JOBS ||--o{ DEAD_LETTER_JOBS : "enters"
    USERS ||--o{ DEAD_LETTER_JOBS : "reprocesses"

    USERS {
        uuid id PK
        varchar email UK
        varchar password_hash
        varchar full_name
        varchar role
        boolean is_active
        timestamptz created_at
        timestamptz updated_at
    }

    REFRESH_TOKENS {
        uuid id PK
        uuid user_id FK
        varchar token_hash UK
        timestamptz expires_at
        timestamptz revoked_at
        timestamptz created_at
    }

    JOB_SCHEDULES {
        uuid id PK
        uuid created_by FK
        varchar name
        varchar job_type
        jsonb payload
        varchar priority
        varchar cron_expression
        varchar timezone
        varchar misfire_policy
        int max_retries
        bigint initial_backoff_ms
        double backoff_multiplier
        bigint timeout_ms
        boolean is_active
        timestamptz last_run_at
        timestamptz next_run_at
        bigint version
        timestamptz created_at
        timestamptz updated_at
    }

    JOBS {
        uuid id PK
        uuid created_by FK
        uuid schedule_id FK
        timestamptz scheduled_for
        varchar name
        varchar job_type
        jsonb payload
        varchar priority
        varchar status
        varchar schedule_type
        timestamptz scheduled_at
        timestamptz next_run_at
        int max_retries
        int retry_count
        bigint initial_backoff_ms
        double backoff_multiplier
        bigint timeout_ms
        varchar idempotency_key
        varchar idempotency_request_hash
        uuid active_execution_id FK
        varchar lease_owner
        bigint lease_epoch
        uuid lease_token
        timestamptz lease_expires_at
        bigint version
        timestamptz created_at
        timestamptz updated_at
    }

    JOB_EXECUTIONS {
        uuid id PK
        uuid job_id FK
        varchar worker_id FK
        bigint lease_epoch
        uuid lease_token
        int attempt_number
        varchar status
        timestamptz started_at
        timestamptz finished_at
        bigint duration_ms
        text error_message
        jsonb result_summary
        timestamptz created_at
    }

    JOB_LOGS {
        bigint id PK
        uuid execution_id FK
        varchar level
        text message
        jsonb metadata
        timestamptz logged_at
    }

    OUTBOX_EVENTS {
        uuid id PK
        varchar aggregate_type
        uuid aggregate_id
        varchar event_type
        jsonb payload
        varchar status
        uuid claim_token
        varchar locked_by
        timestamptz locked_until
        int retry_count
        int max_retries
        timestamptz next_attempt_at
        text last_error
        timestamptz created_at
        timestamptz published_at
    }

    WORKERS {
        varchar id PK
        varchar hostname
        varchar status
        int max_concurrency
        int active_jobs
        varchar version
        timestamptz last_heartbeat_at
        timestamptz registered_at
    }

    DEAD_LETTER_JOBS {
        uuid id PK
        uuid job_id FK
        uuid last_execution_id FK
        jsonb job_snapshot
        text failure_reason
        text stack_trace
        int total_attempts
        timestamptz failed_at
        timestamptz reprocessed_at
        uuid reprocessed_by FK
    }
```

---

## 3. Table Specifications

### 3.1 `users`

| Column | Type | Constraints | Description |
| :--- | :--- | :--- | :--- |
| `id` | `UUID` | `PRIMARY KEY DEFAULT gen_random_uuid()` | Unique user ID. |
| `email` | `VARCHAR(255)` | `NOT NULL, UNIQUE` | Normalized lowercase email. |
| `password_hash` | `VARCHAR(255)` | `NOT NULL` | BCrypt hash (cost 12). |
| `full_name` | `VARCHAR(150)` | `NOT NULL` | Display name. |
| `role` | `VARCHAR(32)` | `NOT NULL DEFAULT 'USER' CHECK (role IN ('USER', 'ADMIN'))` | Authorization role. |
| `is_active` | `BOOLEAN` | `NOT NULL DEFAULT TRUE` | Account active flag. |
| `created_at` | `TIMESTAMPTZ` | `NOT NULL DEFAULT NOW()` | Creation timestamp. |
| `updated_at` | `TIMESTAMPTZ` | `NOT NULL DEFAULT NOW()` | Last update timestamp. |

### 3.2 `refresh_tokens`

| Column | Type | Constraints | Description |
| :--- | :--- | :--- | :--- |
| `id` | `UUID` | `PRIMARY KEY DEFAULT gen_random_uuid()` | Token record ID. |
| `user_id` | `UUID` | `NOT NULL REFERENCES users(id) ON DELETE CASCADE` | Owner user. |
| `token_hash` | `VARCHAR(64)` | `NOT NULL, UNIQUE` | SHA-256 hash of opaque refresh token. |
| `expires_at` | `TIMESTAMPTZ` | `NOT NULL` | Expiration timestamp. |
| `revoked_at` | `TIMESTAMPTZ` | `NULL` | Set on rotation or logout. |
| `created_at` | `TIMESTAMPTZ` | `NOT NULL DEFAULT NOW()` | Issuance timestamp. |

### 3.3 `job_schedules`

| Column | Type | Constraints | Description |
| :--- | :--- | :--- | :--- |
| `id` | `UUID` | `PRIMARY KEY DEFAULT gen_random_uuid()` | Schedule ID. |
| `created_by` | `UUID` | `NOT NULL REFERENCES users(id)` | Owner user. |
| `name` | `VARCHAR(200)` | `NOT NULL` | Schedule name. |
| `job_type` | `VARCHAR(64)` | `NOT NULL CHECK (job_type IN ('HTTP_WEBHOOK', 'DATA_SYNC', 'REPORT_GENERATION'))` | Handler type. |
| `payload` | `JSONB` | `NOT NULL DEFAULT '{}'` | Template payload. |
| `priority` | `VARCHAR(16)` | `NOT NULL DEFAULT 'NORMAL' CHECK (priority IN ('CRITICAL', 'HIGH', 'NORMAL', 'LOW'))` | Priority for spawned jobs. |
| `cron_expression` | `VARCHAR(100)` | `NOT NULL` | 6-field Spring cron expression. |
| `timezone` | `VARCHAR(64)` | `NOT NULL DEFAULT 'UTC'` | IANA timezone (e.g., `America/New_York`). |
| `misfire_policy` | `VARCHAR(32)` | `NOT NULL DEFAULT 'FIRE_ONCE' CHECK (misfire_policy IN ('SKIP', 'FIRE_ONCE', 'CATCH_UP'))` | Policy for missed ticks. |
| `max_retries` | `INT` | `NOT NULL DEFAULT 3 CHECK (max_retries >= 0)` | Retry limit per spawned job. |
| `initial_backoff_ms` | `BIGINT` | `NOT NULL DEFAULT 5000 CHECK (initial_backoff_ms > 0)` | Initial backoff (ms). |
| `backoff_multiplier` | `DOUBLE PRECISION` | `NOT NULL DEFAULT 2.0 CHECK (backoff_multiplier >= 1.0)` | Backoff multiplier. |
| `timeout_ms` | `BIGINT` | `NOT NULL DEFAULT 300000 CHECK (timeout_ms > 0)` | Hard timeout (ms). |
| `is_active` | `BOOLEAN` | `NOT NULL DEFAULT TRUE` | `FALSE` when paused. |
| `last_run_at` | `TIMESTAMPTZ` | `NULL` | Last triggered tick. |
| `next_run_at` | `TIMESTAMPTZ` | `NOT NULL` | Next UTC execution timestamp. |
| `version` | `BIGINT` | `NOT NULL DEFAULT 0` | Optimistic lock version. |
| `created_at` | `TIMESTAMPTZ` | `NOT NULL DEFAULT NOW()` | Creation timestamp. |
| `updated_at` | `TIMESTAMPTZ` | `NOT NULL DEFAULT NOW()` | Last update timestamp. |

### 3.4 `jobs`

| Column | Type | Constraints | Description |
| :--- | :--- | :--- | :--- |
| `id` | `UUID` | `PRIMARY KEY DEFAULT gen_random_uuid()` | Unique job ID. |
| `created_by` | `UUID` | `NOT NULL REFERENCES users(id)` | Submitting user. |
| `schedule_id` | `UUID` | `NULL REFERENCES job_schedules(id) ON DELETE SET NULL` | Parent schedule if recurring. |
| `scheduled_for` | `TIMESTAMPTZ` | `NULL` | Exact cron tick timestamp. |
| `name` | `VARCHAR(200)` | `NOT NULL` | Job name. |
| `job_type` | `VARCHAR(64)` | `NOT NULL CHECK (job_type IN ('HTTP_WEBHOOK', 'DATA_SYNC', 'REPORT_GENERATION'))` | Handler type. |
| `payload` | `JSONB` | `NOT NULL DEFAULT '{}'` | Input parameters. |
| `priority` | `VARCHAR(16)` | `NOT NULL DEFAULT 'NORMAL' CHECK (priority IN ('CRITICAL', 'HIGH', 'NORMAL', 'LOW'))` | Queue priority. |
| `status` | `VARCHAR(32)` | `NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING', 'QUEUED', 'RUNNING', 'RETRY_SCHEDULED', 'COMPLETED', 'DEAD_LETTER', 'CANCELLED'))` | Lifecycle status. |
| `schedule_type` | `VARCHAR(16)` | `NOT NULL DEFAULT 'IMMEDIATE' CHECK (schedule_type IN ('IMMEDIATE', 'DELAYED', 'RECURRING'))` | Scheduling mode. |
| `scheduled_at` | `TIMESTAMPTZ` | `NULL` | Requested time for `DELAYED` jobs. |
| `next_run_at` | `TIMESTAMPTZ` | `NULL` | Next execution time (`DELAYED` or `RETRY_SCHEDULED`). |
| `max_retries` | `INT` | `NOT NULL DEFAULT 3 CHECK (max_retries >= 0)` | Max retry attempts. |
| `retry_count` | `INT` | `NOT NULL DEFAULT 0 CHECK (retry_count >= 0 AND retry_count <= max_retries)` | Retries consumed. |
| `initial_backoff_ms` | `BIGINT` | `NOT NULL DEFAULT 5000 CHECK (initial_backoff_ms > 0)` | Base backoff (ms). |
| `backoff_multiplier` | `DOUBLE PRECISION` | `NOT NULL DEFAULT 2.0 CHECK (backoff_multiplier >= 1.0)` | Backoff multiplier. |
| `timeout_ms` | `BIGINT` | `NOT NULL DEFAULT 300000 CHECK (timeout_ms > 0)` | Hard timeout (ms). |
| `idempotency_key` | `VARCHAR(128)` | `NULL` | Optional client deduplication key. |
| `idempotency_request_hash` | `VARCHAR(64)` | `NULL` | SHA-256 fingerprint of canonical submission payload (`409` if mismatched). |
| `active_execution_id` | `UUID` | `NULL` | FK added via `DEFERRABLE INITIALLY DEFERRED` to `job_executions(id)`. |
| `lease_owner` | `VARCHAR(128)` | `NULL` | Worker ID holding active lease. |
| `lease_epoch` | `BIGINT` | `NOT NULL DEFAULT 0 CHECK (lease_epoch >= 0)` | Monotonic fencing token incremented on every claim. |
| `lease_token` | `UUID` | `NULL` | Optional ownership nonce for the active claim. |
| `lease_expires_at` | `TIMESTAMPTZ` | `NULL` | Lease expiration timestamp. |
| `version` | `BIGINT` | `NOT NULL DEFAULT 0` | Optimistic lock version. |
| `created_at` | `TIMESTAMPTZ` | `NOT NULL DEFAULT NOW()` | Creation timestamp. |
| `updated_at` | `TIMESTAMPTZ` | `NOT NULL DEFAULT NOW()` | Last update timestamp. |

**Circular Referential Integrity Strategy (`jobs.active_execution_id`)**:
Because `job_executions.job_id` references `jobs(id)` and `jobs.active_execution_id` references `job_executions(id)`, the `active_execution_id` foreign key is declared **after** `job_executions` is created using:
```sql
ALTER TABLE jobs
    ADD CONSTRAINT fk_jobs_active_execution
    FOREIGN KEY (active_execution_id) REFERENCES job_executions(id)
    ON DELETE SET NULL
    DEFERRABLE INITIALLY DEFERRED;
```
PostgreSQL validates this constraint at `COMMIT` time, enabling atomic single-transaction claim + execution creation without circular insert ordering issues.

### 3.5 `job_executions`

| Column | Type | Constraints | Description |
| :--- | :--- | :--- | :--- |
| `id` | `UUID` | `PRIMARY KEY DEFAULT gen_random_uuid()` | Unique execution ID (`X-RunWeave-Execution-Id`). |
| `job_id` | `UUID` | `NOT NULL REFERENCES jobs(id) ON DELETE RESTRICT` | Parent job. |
| `worker_id` | `VARCHAR(128)` | `NOT NULL REFERENCES workers(id)` | Claiming worker. |
| `lease_epoch` | `BIGINT` | `NOT NULL CHECK (lease_epoch >= 1)` | Monotonic fencing epoch for this attempt. |
| `lease_token` | `UUID` | `NULL` | Optional ownership nonce. |
| `attempt_number` | `INT` | `NOT NULL CHECK (attempt_number >= 1)` | 1-based attempt counter. |
| `status` | `VARCHAR(32)` | `NOT NULL CHECK (status IN ('RUNNING', 'SUCCEEDED', 'FAILED', 'TIMED_OUT'))` | Attempt outcome. |
| `started_at` | `TIMESTAMPTZ` | `NOT NULL DEFAULT NOW()` | Start timestamp. |
| `finished_at` | `TIMESTAMPTZ` | `NULL` | Completion timestamp. |
| `duration_ms` | `BIGINT` | `NULL CHECK (duration_ms >= 0)` | Duration in ms. |
| `error_message` | `TEXT` | `NULL` | Redacted error summary. |
| `result_summary` | `JSONB` | `NULL` | Handler output metadata. |
| `created_at` | `TIMESTAMPTZ` | `NOT NULL DEFAULT NOW()` | Creation timestamp. |

**Unique Constraint**: `uq_job_executions_job_attempt`: `UNIQUE (job_id, attempt_number)`

### 3.6 `job_logs`

| Column | Type | Constraints | Description |
| :--- | :--- | :--- | :--- |
| `id` | `BIGINT` | `GENERATED ALWAYS AS IDENTITY PRIMARY KEY` | Monotonic cursor ID. |
| `execution_id` | `UUID` | `NOT NULL REFERENCES job_executions(id) ON DELETE CASCADE` | Associated execution. |
| `level` | `VARCHAR(16)` | `NOT NULL CHECK (level IN ('DEBUG', 'INFO', 'WARN', 'ERROR'))` | Log severity. |
| `message` | `TEXT` | `NOT NULL` | Redacted log message. |
| `metadata` | `JSONB` | `NULL` | Redacted structured context. |
| `logged_at` | `TIMESTAMPTZ` | `NOT NULL DEFAULT NOW()` | Emission timestamp. |

### 3.7 `outbox_events`

| Column | Type | Constraints | Description |
| :--- | :--- | :--- | :--- |
| `id` | `UUID` | `PRIMARY KEY DEFAULT gen_random_uuid()` | Outbox event ID. |
| `aggregate_type` | `VARCHAR(64)` | `NOT NULL` | e.g., `JOB`, `DLQ`. |
| `aggregate_id` | `UUID` | `NOT NULL` | Target `job_id`. |
| `event_type` | `VARCHAR(64)` | `NOT NULL` | `JOB_ENQUEUE_READY`, `JOB_ENQUEUE_DELAYED`, `JOB_REPLAY_ENQUEUE`. |
| `payload` | `JSONB` | `NOT NULL` | Event payload (`jobId`, `priority`, `nextRunAtEpochMs`). |
| `status` | `VARCHAR(32)` | `NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING', 'PROCESSING', 'PUBLISHED', 'FAILED'))` | Dispatch state. |
| `claim_token` | `UUID` | `NULL` | Fresh fencing token generated on every `PROCESSING` claim; required in `TX2` finalization and cleared when leaving `PROCESSING`. |
| `locked_by` | `VARCHAR(128)` | `NULL` | Dispatcher instance ID currently publishing. |
| `locked_until` | `TIMESTAMPTZ` | `NULL` | Claim lease expiration for `PROCESSING` recovery. |
| `retry_count` | `INT` | `NOT NULL DEFAULT 0 CHECK (retry_count >= 0)` | Failed publish attempts. |
| `max_retries` | `INT` | `NOT NULL DEFAULT 10 CHECK (max_retries > 0)` | Max retries before `FAILED`. |
| `next_attempt_at` | `TIMESTAMPTZ` | `NOT NULL DEFAULT NOW()` | Next dispatch attempt time. |
| `last_error` | `TEXT` | `NULL` | Last Redis publish error. |
| `created_at` | `TIMESTAMPTZ` | `NOT NULL DEFAULT NOW()` | Creation timestamp. |
| `published_at` | `TIMESTAMPTZ` | `NULL` | Timestamp when published to Redis. |

### 3.8 `workers`

| Column | Type | Constraints | Description |
| :--- | :--- | :--- | :--- |
| `id` | `VARCHAR(128)` | `PRIMARY KEY` | Worker instance ID. |
| `hostname` | `VARCHAR(255)` | `NOT NULL` | Host/container name. |
| `status` | `VARCHAR(32)` | `NOT NULL DEFAULT 'ACTIVE' CHECK (status IN ('ACTIVE', 'DRAINING', 'OFFLINE'))` | Worker lifecycle state. |
| `max_concurrency` | `INT` | `NOT NULL CHECK (max_concurrency > 0)` | Semaphore permit limit. |
| `active_jobs` | `INT` | `NOT NULL DEFAULT 0 CHECK (active_jobs >= 0)` | Active job count. |
| `version` | `VARCHAR(64)` | `NULL` | App build version. |
| `last_heartbeat_at` | `TIMESTAMPTZ` | `NOT NULL DEFAULT NOW()` | Last synced heartbeat. |
| `registered_at` | `TIMESTAMPTZ` | `NOT NULL DEFAULT NOW()` | Registration timestamp. |

### 3.9 `dead_letter_jobs`

| Column | Type | Constraints | Description |
| :--- | :--- | :--- | :--- |
| `id` | `UUID` | `PRIMARY KEY DEFAULT gen_random_uuid()` | DLQ entry ID. |
| `job_id` | `UUID` | `NOT NULL REFERENCES jobs(id) ON DELETE RESTRICT` | Associated job. |
| `last_execution_id` | `UUID` | `NULL REFERENCES job_executions(id)` | Final failed execution attempt. |
| `job_snapshot` | `JSONB` | `NOT NULL` | Snapshot of job config and payload at failure time. |
| `failure_reason` | `TEXT` | `NOT NULL` | Redacted root-cause error message. |
| `stack_trace` | `TEXT` | `NULL` | Truncated, redacted stack trace. |
| `total_attempts` | `INT` | `NOT NULL CHECK (total_attempts >= 1)` | Attempts executed prior to DLQ entry. |
| `failed_at` | `TIMESTAMPTZ` | `NOT NULL DEFAULT NOW()` | Timestamp when moved to DLQ. |
| `reprocessed_at` | `TIMESTAMPTZ` | `NULL` | Set when replayed; `NULL` means unresolved. |
| `reprocessed_by` | `UUID` | `NULL REFERENCES users(id)` | Admin who triggered replay. |

---

## 4. Indexing Strategy

| Table | Index Name | Definition | Purpose |
| :--- | :--- | :--- | :--- |
| `users` | `idx_users_email` | `UNIQUE (email)` | Fast login lookup. |
| `refresh_tokens` | `idx_refresh_tokens_user_id` | `(user_id)` | Token revocation by user. |
| `job_schedules` | `idx_schedules_active_next_run` | `(next_run_at) WHERE is_active = TRUE` | Cron generator polling. |
| `job_schedules` | `idx_schedules_created_by` | `(created_by, created_at DESC)` | User schedule listing. |
| `jobs` | `uq_jobs_user_idempotency` | `UNIQUE (created_by, idempotency_key) WHERE idempotency_key IS NOT NULL` | Per-user API idempotency. |
| `jobs` | `uq_jobs_schedule_tick` | `UNIQUE (schedule_id, scheduled_for) WHERE schedule_id IS NOT NULL` | Idempotent cron tick spawning. |
| `jobs` | `idx_jobs_status_next_run` | `(status, next_run_at) WHERE status IN ('PENDING', 'RETRY_SCHEDULED')` | Delayed/retry promotion & recovery. |
| `jobs` | `idx_jobs_running_lease` | `(lease_expires_at) WHERE status = 'RUNNING'` | Authoritative lease expiration reaper. |
| `jobs` | `idx_jobs_created_by_created_at` | `(created_by, created_at DESC)` | User job listing. |
| `job_executions` | `uq_job_executions_job_attempt` | `UNIQUE (job_id, attempt_number)` | Prevent duplicate attempt numbers. |
| `job_executions` | `idx_job_executions_worker_status` | `(worker_id, status)` | Active worker execution lookup. |
| `job_logs` | `idx_job_logs_execution_id_id` | `(execution_id, id ASC)` | Cursor-based log pagination. |
| `outbox_events` | `idx_outbox_pending` | `(next_attempt_at, created_at) WHERE status = 'PENDING'` | Fast `SKIP LOCKED` outbox claiming. |
| `outbox_events` | `idx_outbox_processing_locked` | `(locked_until) WHERE status = 'PROCESSING'` | Recovery of expired `PROCESSING` claims. |
| `outbox_events` | `idx_outbox_aggregate` | `(aggregate_id, status)` | Reconciliation check for pending/processing outbox events. |
| `dead_letter_jobs` | `uq_dlq_active_job` | `UNIQUE (job_id) WHERE reprocessed_at IS NULL` | At most one unresolved DLQ entry per job. |
| `dead_letter_jobs` | `idx_dlq_failed_at` | `(failed_at DESC) WHERE reprocessed_at IS NULL` | Unresolved DLQ listing. |

---

## 5. Deletion & Audit-Retention Policy

- **No Hard Deletion of Jobs or Executions**: Users cannot hard-delete `jobs`; they can only cancel non-running jobs (`status = 'CANCELLED'`). `job_executions` and `dead_letter_jobs` use `ON DELETE RESTRICT` to preserve audit history.
- **Scheduled Retention Cleanup** (runs daily in `scheduler` profile):
  - `outbox_events`: Delete rows where `status = 'PUBLISHED' AND published_at < NOW() - INTERVAL '7 days'`.
  - `refresh_tokens`: Delete rows where `expires_at < NOW() - INTERVAL '30 days'`.
  - `job_logs`: Pruned by `logged_at < NOW() - INTERVAL '90 days'` while retaining `job_executions` summary rows.
