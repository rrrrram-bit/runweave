# RunWeave — Job Lifecycle & Execution Mechanics

## 1. Execution Semantics

RunWeave provides **at-least-once execution semantics**:
- Every scheduled or queued job is guaranteed to be dispatched and attempted until it succeeds, is cancelled, or exhausts its retries and enters the Dead-Letter Queue.
- Because arbitrary external side effects (e.g., third-party HTTP webhooks) cannot participate in RunWeave's PostgreSQL transactions, **RunWeave does not claim exactly-once execution of external side effects**.
- **Internal vs. Downstream Fencing**:
  - **PostgreSQL `lease_epoch`** protects **internal** job state within RunWeave (ensuring stale workers cannot overwrite newer execution attempts).
  - **`X-RunWeave-Idempotency-Key`** (a stable **job-level** key across all retries) supports downstream duplicate request detection.
  - **`X-RunWeave-Execution-Id`** identifies each individual execution attempt.
  - **`X-RunWeave-Lease-Epoch`** is sent as an informational monotonic fencing header, but **downstream fencing requires the receiving service to persist and enforce the epoch**—merely sending an epoch header does not guarantee external exactly-once execution.

---

## 2. Job & Schedule State Machines

### 2.1 Job Instance State Machine (`jobs.status`)

```mermaid
stateDiagram-v2
    [*] --> PENDING : Created (DELAYED)
    [*] --> QUEUED : Created (IMMEDIATE or Spawned by Schedule)

    PENDING --> QUEUED : Scheduler promotes due job + Outbox
    PENDING --> CANCELLED : User cancels

    QUEUED --> RUNNING : Worker atomic claim (lease_epoch + 1, execution_id)
    QUEUED --> CANCELLED : User cancels before claim

    RUNNING --> COMPLETED : Fenced update (Handler succeeds)
    RUNNING --> RETRY_SCHEDULED : Fenced failure OR Lease expired (retry_count < max_retries)
    RUNNING --> DEAD_LETTER : Retries exhausted / Non-retryable / Reaper exhausted

    RETRY_SCHEDULED --> QUEUED : Backoff elapsed (Scheduler promotes + Outbox)
    RETRY_SCHEDULED --> CANCELLED : User cancels during backoff

    DEAD_LETTER --> QUEUED : Admin transactional DLQ replay + Outbox

    COMPLETED --> [*]
    CANCELLED --> [*]
```

### 2.2 Recurring Schedule Lifecycle (`job_schedules`)

```mermaid
flowchart LR
    Active["Schedule Active<br/>(is_active = true, next_run_at)"] -->|"next_run_at <= NOW()"| MisfireCheck{"Missed ticks?"}
    MisfireCheck -->|"On-time"| Spawn["Tx: Insert jobs (QUEUED)<br/>+ outbox_events<br/>+ Advance next_run_at"]
    MisfireCheck -->|"SKIP"| AdvanceOnly["Tx: Advance next_run_at<br/>to next future tick"]
    MisfireCheck -->|"FIRE_ONCE"| Spawn
    MisfireCheck -->|"CATCH_UP (cap 10)"| SpawnMultiple["Tx: Insert N jobs + outbox<br/>+ Advance next_run_at"]
    Active -->|"User pauses"| Paused["Schedule Paused<br/>(is_active = false)"]
    Paused -->|"User resumes"| Recompute["Recompute next_run_at<br/>from NOW()"] --> Active
```

---

## 3. Transactional Outbox & Two-Phase Dispatch

### 3.1 Atomic Persistence
`POST /api/v1/jobs`, recurring schedule spawning, delayed/retry promotion, and DLQ replay all insert an `outbox_events` row (`status = 'PENDING'`) in the **same PostgreSQL transaction** as the `jobs` state change.

### 3.2 Outbox Dispatcher (No DB Locks Held During Redis I/O)
To avoid holding PostgreSQL row locks across network calls to Redis, the Outbox Dispatcher uses a **three-step claim-publish-finalize** cycle:
1. **Claim Transaction (`TX1`)**:
   ```sql
   WITH claimed AS (
       SELECT id FROM outbox_events
       WHERE status = 'PENDING' AND next_attempt_at <= clock_timestamp()
       ORDER BY created_at ASC
       LIMIT 10
       FOR UPDATE SKIP LOCKED
   )
   UPDATE outbox_events
   SET status = 'PROCESSING',
       claim_token = gen_random_uuid(),
       locked_by = :dispatcherId,
       locked_until = clock_timestamp() + INTERVAL '120 seconds'
   WHERE id IN (SELECT id FROM claimed)
   RETURNING *;
   ```
   `TX1` commits immediately, releasing all row locks. A fresh `claim_token` (`UUID`) is generated for every `PROCESSING` claim.
2. **Publish Outside Transaction**:
   For each claimed event, the dispatcher calls Redis (using the atomic enqueue Lua script for `READY`/`REPLAY` events or `ZADD runweave:queue:delayed` for `DELAYED` events).
3. **Finalize Transaction (`TX2`)**:
   - **Success**: `UPDATE outbox_events SET status = 'PUBLISHED', published_at = clock_timestamp(), claim_token = NULL, locked_by = NULL, locked_until = NULL WHERE id = :id AND status = 'PROCESSING' AND locked_by = :dispatcherId AND claim_token = :claimToken`.
   - **Failure**: Increment `retry_count`. If `retry_count < max_retries`, reset `status = 'PENDING'` with exponential backoff on `next_attempt_at` and `last_error`; otherwise set `status = 'FAILED'`. Each failed dispatch update increments the `runweave.outbox.dispatch.failures` Micrometer counter, and `RunWeaveMetrics` reports `FAILED` totals via `runweave.outbox.events{status="FAILED"}`. Always require `AND claim_token = :claimToken` and clear `claim_token = NULL, locked_by = NULL, locked_until = NULL`.

### 3.3 Expired `PROCESSING` Recovery & Admin Recovery
- Every `15s`, a recovery sweep resets expired claims (`status = 'PROCESSING' AND locked_until <= clock_timestamp()`) back to `PENDING` (incrementing `retry_count`, or `FAILED` if exhausted) and clears `claim_token = NULL`, `locked_by = NULL`, `locked_until = NULL`.
- Because `TX2` requires the exact `claim_token` generated in `TX1`, a stale dispatcher that wakes up after its `PROCESSING` claim expired cannot overwrite or finalize a newer claim.
- Permanently `FAILED` events can be inspected via `GET /api/v1/admin/outbox?status=FAILED` and re-queued via `POST /api/v1/admin/outbox/{eventId}/retry`.
- **At-Least-Once Delivery**: If a dispatcher crashes after publishing to Redis but before `TX2`, recovery re-publishes the event. Duplicate messages are harmless because of Redis `queued_set` deduplication and PostgreSQL's atomic job claim.

---

## 4. Redis Queue Maintenance, Promotion & Reconciliation

### 4.1 Atomic Redis Queue Operations (`RedisQueueService`)
- **Authoritative Claiming Note**: Workers claim jobs **directly from PostgreSQL** (`FOR UPDATE SKIP LOCKED`), not via Redis queue pops. `RedisQueueService` still maintains auxiliary Redis queue structures safely via atomic Lua scripts:
  - **Enqueue Lua Script** (`KEYS[1] = runweave:queue:queued_set`, `KEYS[2] = runweave:queue:ready:{priority}`, `ARGV[1] = jobId`): checks `SISMEMBER` and pushes to `ready:{priority}` only when absent.
  - **Remove Queued Lua Script** (`removeQueued`): atomically removes `jobId` from `queued_set` and all four `ready:*` lists asynchronously once claimed or pruned during reconciliation.
  - **Atomic Ready Pop (`atomicPopReady`)**: available queue primitive for priority-ordered pop + `SREM` (with 10% anti-starvation check), used by queue consistency/concurrency tests rather than worker claiming.

### 4.2 Delayed-Job & Retry Promotion
1. Scheduler pops due `jobId`s from `runweave:queue:delayed` (`ZRANGEBYSCORE` + `ZREM` via Lua) and also runs a PostgreSQL fallback query (`idx_jobs_status_next_run`) for `status IN ('PENDING', 'RETRY_SCHEDULED') AND next_run_at <= NOW()`.
2. In PostgreSQL, updates `jobs` (`status = 'QUEUED', next_run_at = NULL, version = version + 1`) and inserts `JOB_ENQUEUE_READY` into `outbox_events`.

### 4.3 Safe Reconciliation & Total Redis Loss Recovery
If Redis loses all data (`ready:*`, `queued_set`, `delayed` wiped):
- The Scheduler periodically queries PostgreSQL for:
  1. `QUEUED` jobs with `active_execution_id IS NULL AND updated_at < NOW() - INTERVAL '60 seconds'` and `NOT EXISTS (SELECT 1 FROM outbox_events WHERE aggregate_id = jobs.id AND status IN ('PENDING', 'PROCESSING'))`.
  2. `PENDING` / `RETRY_SCHEDULED` jobs with `next_run_at <= NOW()`.
- For each candidate, it runs the **same atomic Enqueue Lua script** (`SISMEMBER queued_set`):
  - Under normal backlog (job is legitimately waiting in Redis), `SISMEMBER` returns `1` -> **no-op**, preventing duplicate flooding.
  - After Redis data loss, `SISMEMBER` returns `0` -> job is atomically restored to `ready:{priority}` and `queued_set`.

---

## 5. Worker Claim, Monotonic Fencing & Timeouts

### 5.1 Atomic Claim (`lease_epoch` + `active_execution_id`)
1. Worker acquires a `Semaphore(maxConcurrency)` permit before claiming work.
2. Worker claims the next ready job directly from PostgreSQL (`ORDER BY CASE priority WHEN 'CRITICAL' THEN 0 WHEN 'HIGH' THEN 1 WHEN 'NORMAL' THEN 2 WHEN 'LOW' THEN 3 ELSE 4 END ASC, created_at ASC, id ASC ... FOR UPDATE SKIP LOCKED`), generates `executionId = UUID.randomUUID()` and `leaseToken = UUID.randomUUID()`, and asynchronously removes the claimed `jobId` from Redis `queued_set` and `ready:*` lists via `RedisQueueService.removeQueued(jobId)`.
3. In a **single PostgreSQL transaction** (using `DEFERRABLE INITIALLY DEFERRED` FK on `active_execution_id`):
   ```sql
   UPDATE jobs
   SET status = 'RUNNING',
       active_execution_id = :executionId,
       lease_owner = :workerId,
       lease_epoch = lease_epoch + 1,
       lease_token = :leaseToken,
       lease_expires_at = clock_timestamp() + INTERVAL '60 seconds',
       version = version + 1,
       updated_at = clock_timestamp()
   WHERE id = :jobId
     AND status = 'QUEUED'
     AND active_execution_id IS NULL
   RETURNING id, lease_epoch, retry_count, timeout_ms;
   ```
   Followed by `INSERT INTO job_executions (id, job_id, worker_id, lease_epoch, lease_token, attempt_number, status) ...`.
4. If `0` rows updated, aborts cleanly. Otherwise registers `jobId:executionId` in Redis `runweave:leases`.

### 5.2 Why `lease_epoch` (and not UUIDs alone)
Random UUIDv4 tokens have no total ordering. A monotonically increasing `lease_epoch BIGINT` (`1, 2, 3...`) establishes a strict causal order across attempts, ensuring stale workers and out-of-order downstream deliveries can always be distinguished from newer claims.

### 5.3 PostgreSQL Lease Time Semantics (`clock_timestamp()` vs `NOW()`)
In PostgreSQL, `NOW()` is an alias for `transaction_timestamp()`, which remains **constant for the entire duration of a transaction**. If a transaction waits on a row lock or executes multiple statements, `NOW()` reflects when the transaction *started*, not the current wall-clock time when the lease is evaluated.

Therefore, RunWeave uses **`clock_timestamp()`** for all lease expiration decisions:
- **Explicit Row Locking**: Both worker completion/renewal and Reaper reclamation acquire a row-level lock on the `jobs` row before evaluating lease ownership (`UPDATE ... WHERE ...` or `SELECT ... FOR UPDATE`).
- **Worker Renewal & Completion**: Must satisfy `lease_expires_at > clock_timestamp()`.
- **Reaper Reclamation**: Must satisfy `lease_expires_at <= clock_timestamp()`.
- **Mutual Exclusion**: Because PostgreSQL's row lock serializes concurrent updates to the same `jobs` row, whichever transaction acquires the lock first evaluates `clock_timestamp()` and transitions the row (`lease_expires_at` is extended, or `status` leaves `RUNNING` and `active_execution_id` is cleared). The second transaction then sees either a changed `status`/`lease_epoch` or a non-matching `clock_timestamp()` condition and affects `0` rows—guaranteeing worker completion and Reaper reclamation can never both succeed.

### 5.4 Ownership, Renewal vs. Reaper Race & Hard Timeouts
- **Lease Renewal** (every `15s` while running, only if `clock_timestamp() < started_at + timeout_ms`):
  ```sql
  UPDATE jobs
  SET lease_expires_at = clock_timestamp() + INTERVAL '60 seconds',
      updated_at = clock_timestamp()
  WHERE id = :jobId
    AND active_execution_id = :executionId
    AND lease_epoch = :leaseEpoch
    AND status = 'RUNNING'
    AND lease_expires_at > clock_timestamp()
  RETURNING lease_expires_at;
  ```
  - If `0` rows are updated (the Reaper already expired/reclaimed the lease), the worker **immediately cancels/interrupts** the virtual thread executing the job.
  - **Redis Lease Index Renewal**: After a successful PostgreSQL renewal, the worker updates Redis `runweave:leases` using `ZADD runweave:leases <new_lease_expires_at_epoch_ms> <jobId>:<executionId>`. If this Redis `ZADD` fails, **PostgreSQL remains authoritative**: the job is not reclaimed based solely on the stale Redis timestamp, and the Reaper's post-lock revalidation repairs Redis with the authoritative PostgreSQL `lease_expires_at`.
- **Worker Completion / Failure** (fenced + lease-time checked):
  Every worker completion, retry transition, or non-retryable DLQ transition **must** lock the `jobs` row and require:
  `WHERE id = :jobId AND active_execution_id = :executionId AND lease_epoch = :leaseEpoch AND status = 'RUNNING' AND lease_expires_at > clock_timestamp()`.
  If `0` rows are updated, the worker aborts its local transaction so it never overwrites a Reaper-reclaimed job.
- **Hard Timeout Enforcement**:
  Each execution is bounded by `jobs.timeout_ms` via a scheduled timeout future that interrupts the virtual thread (`future.cancel(true)`) and cancels active I/O (e.g., `HttpClient` request). On timeout, the worker marks `job_executions.status = 'TIMED_OUT'` and transitions the job to `RETRY_SCHEDULED` (or `DEAD_LETTER` if retries exhausted) via the same fenced update.

---

## 6. Retry Mechanism & Dead-Letter Queue

### 6.1 Exponential Backoff with Jitter
For retryable failures or lease expirations (`retry_count < max_retries`):
$$\text{baseDelay} = \min(\text{maxDelayMs}, \text{initialBackoffMs} \times \text{backoffMultiplier}^{\text{retryCount}})$$
$$\text{nextRunAt} = \text{now} + \text{baseDelay} + \text{baseDelay} \times \text{random}(-0.2, +0.2)$$
Transitions `jobs.status = 'RETRY_SCHEDULED'`, increments `retry_count`, clears lease fields, and writes `JOB_ENQUEUE_DELAYED` to `outbox_events`.

### 6.2 Atomic Crash Recovery (Two-Step Reaper Transaction)
Every `15s`, the Scheduler identifies expired lease candidates from Redis (`ZRANGEBYSCORE runweave:leases -inf :nowEpochMs`) **and** runs a **PostgreSQL fallback scan** (`SELECT id, active_execution_id, lease_epoch FROM jobs WHERE status = 'RUNNING' AND lease_expires_at <= clock_timestamp() ORDER BY lease_expires_at ASC LIMIT 50`) so recovery works even if Redis is unavailable or missing entries. **Jobs are never reclaimed based solely on Redis timestamps.**

For each candidate `(jobId, executionId, leaseEpoch)`, the Reaper executes an explicit **two-step transaction**:
1. **Step 1 — Lock the `jobs` Row**:
   ```sql
   SELECT id, status, active_execution_id, lease_epoch, lease_expires_at,
          (status = 'RUNNING' AND lease_expires_at <= clock_timestamp()) AS still_expired,
          retry_count, max_retries, initial_backoff_ms, backoff_multiplier
   FROM jobs
   WHERE id = :jobId
     AND active_execution_id = :executionId
     AND lease_epoch = :leaseEpoch
   FOR UPDATE;
   ```
   If `0` rows are returned (another transition already completed or reclaimed the job), the Reaper exits the transaction as a no-op and removes the stale member from Redis (`ZREM runweave:leases <jobId>:<executionId>`).
2. **Step 2 — Post-Lock Revalidation with `clock_timestamp()`**:
   After acquiring the row lock, the Reaper evaluates `still_expired` (`status = 'RUNNING' AND lease_expires_at <= clock_timestamp()`):
   - **If `still_expired = FALSE`** (e.g., the worker renewed the lease right before the lock was acquired): The Reaper exits the transaction **without modifying `job_executions` or `jobs`**, and repairs Redis `runweave:leases` via `ZADD runweave:leases <pg_lease_expires_at_epoch_ms> <jobId>:<executionId>`.
   - **If `still_expired = TRUE`**:
     1. **Mark Execution Timed Out**: Update `job_executions` (`SET status = 'TIMED_OUT', finished_at = clock_timestamp(), error_message = 'Worker lease expired' WHERE id = :executionId AND status = 'RUNNING'`).
     2. **Transition Parent Job**:
        - **Retry Allowed (`retry_count < max_retries`)**: Update `jobs` (`status = 'RETRY_SCHEDULED'`, `retry_count = retry_count + 1`, `next_run_at = :nextRunAt`, `active_execution_id = NULL`, `lease_owner = NULL`, `lease_token = NULL`, `lease_expires_at = NULL`, `version = version + 1`) **and** insert a `JOB_ENQUEUE_DELAYED` event into `outbox_events`.
        - **Retries Exhausted (`retry_count >= max_retries`)**: Update `jobs` (`status = 'DEAD_LETTER'`, clear `active_execution_id`, `lease_owner`, `lease_token`, `lease_expires_at`, `version = version + 1`) **and** insert a `dead_letter_jobs` record.
     3. **Commit Atomically**: All updates (`job_executions`, `jobs`, and `outbox_events` or `dead_letter_jobs`) commit in the same PostgreSQL transaction, followed by best-effort `ZREM runweave:leases <jobId>:<executionId>`.

### 6.3 Dead-Letter Queue & Repeated Replay
- When retries are exhausted (`retry_count >= max_retries`) or a non-retryable error occurs, `jobs.status` transitions to `DEAD_LETTER` and a row is inserted into `dead_letter_jobs` (`reprocessed_at = NULL`).
- Partial unique index `uq_dlq_active_job` (`WHERE reprocessed_at IS NULL`) allows at most one unresolved DLQ entry per job while preserving all historical reprocessed entries.
- `POST /api/v1/dlq/{dlqId}/replay` updates `dead_letter_jobs.reprocessed_at = clock_timestamp()`, resets `jobs.status = 'QUEUED', retry_count = 0`, clears lease fields, and inserts `JOB_REPLAY_ENQUEUE` into `outbox_events`.
