# RunWeave Live Docker Crash-Recovery End-to-End Report

## 1. Objective

Verify that RunWeave's distributed lease-expiration, reaper reclamation, retry scheduling, monotonic `lease_epoch` fencing, and worker failover mechanisms recover cleanly when a worker container is abruptly terminated (`SIGKILL`) mid-execution, without losing the job or corrupting capacity accounting.

---

## 2. Architecture Overview

RunWeave separates durable state management in PostgreSQL from low-latency dispatch in Redis:

1. **Ingress (`api` profile):** `JobController` / `JobService` persists the job in PostgreSQL (`jobs`) and writes a `JOB_ENQUEUE_READY` event to `outbox_events` in the same transaction.
2. **Dispatch (`scheduler` profile):** At the time of this E2E run, `OutboxDispatcher` (`250 ms` poll) claimed outbox events and pushed job IDs into legacy Redis priority queues (`runweave:queue:ready:{priority}` + `runweave:queue:queued_set`). *(Phase 2 replaced those Redis queue structures with best-effort Redis Pub/Sub worker wake-up notifications on `runweave:wakeup:workers` plus PostgreSQL fallback polling, while worker claiming, leases, and reaper behavior remain unchanged.)*
3. **Claim & Lease (`worker` profile):** `WorkerPoller` calls `JobClaimService.tryClaimNext(workerId)`, which atomically locks the highest-priority `QUEUED` job (`FOR UPDATE SKIP LOCKED`), reserves capacity on `workers`, increments `lease_epoch`, assigns a fresh `lease_token` and `lease_expires_at` (`clock_timestamp() + 60s`), and creates a `RUNNING` row in `job_executions`.
4. **Lease Renewal (`worker` profile):** `JobLeaseRenewalManager` renews `lease_expires_at` every `15s` (`lease-renewal-interval-ms: 15000`) and mirrors the lease to Redis (`runweave:leases`).
5. **Crash Detection & Reclamation (`scheduler` profile):**
   - `LeaseReaperService.reapExpiredLeases()` runs every `15s` (`reaper-interval-ms: 15000`), scanning Redis `runweave:leases` and PostgreSQL (`clock_timestamp()`).
   - `JobLeaseService.tryReclaimExpiredLease(...)` acquires row locks in global order `jobs -> workers -> job_executions`, re-verifies expiry against `clock_timestamp()`, marks the abandoned `job_executions` row `TIMED_OUT` (`"Worker lease expired"`), transitions the job to `RETRY_SCHEDULED` (or `DEAD_LETTER` if retries are exhausted) while preserving `lease_epoch`, enqueues a delayed outbox event, and releases the crashed worker's `active_jobs` slot.
   - `WorkerHealthReconciliationService.reconcileWorkerHealth()` (`reconcile-interval-ms: 30000`) marks workers with stale heartbeats (`> 30s`) `OFFLINE` and resets orphaned `active_jobs` counts once no `RUNNING` executions remain.

---

## 3. Test Environment & Configuration

- **Orchestration:** Docker Compose (`postgres:16-alpine`, `redis:7-alpine`, `runweave-api`, `runweave-scheduler`, and `worker` scaled to 2 replicas: `runweave-worker-1` and `runweave-worker-2`).
- **Key Timing Parameters (`application.yml`):**
  - `runweave.worker.lease-duration-ms`: `60000` (60s lease)
  - `runweave.worker.lease-renewal-interval-ms`: `15000` (15s renewal)
  - `runweave.worker.heartbeat-interval-ms`: `10000` (10s heartbeat)
  - `runweave.worker.heartbeat-ttl-seconds`: `30` (30s heartbeat TTL)
  - `runweave.scheduler.reaper-interval-ms`: `15000` (15s lease reaper scan)
  - `runweave.scheduler.reconcile-interval-ms`: `30000` (30s worker health reconciliation)
  - `runweave.scheduler.promote-interval-ms`: `1000` (1s delayed job promotion)

---

## 4. Test Workload & Payload

A dedicated `DATA_SYNC` job was submitted via `POST /api/v1/jobs`:

- **Job ID:** `ca9a8d08-e404-4977-95d4-0caeb53b0f1e`
- **Type:** `DATA_SYNC`
- **Schedule Mode:** `IMMEDIATE`
- **Observed Retry / Execution Configuration:** `maxRetries >= 1`, `timeoutMs >= 120000` (allowing Attempt 2 to run ~120s to completion without hitting per-attempt timeout).

---

## 5. Observed Crash-Recovery Sequence

### 5.1 Initial Claim & Abrupt Worker 2 Termination
- **Attempt 1** was claimed by **Worker 2** with `lease_epoch = 1` (`status = RUNNING`).
- While Attempt 1 was actively executing, the **Worker 2** container was abruptly terminated (`SIGKILL` via `docker kill`), simulating a hard process crash with no graceful `DRAINING` / `OFFLINE` shutdown hook.

### 5.2 Scheduler Lease-Expiration Detection
- Because Worker 2 was killed, `JobLeaseRenewalManager` stopped renewing `lease_expires_at` (`15s` interval) and `WorkerRegistrationService` stopped sending heartbeats.
- Once the `60s` lease elapsed, `LeaseReaperService.reapExpiredLeases()` detected the expired lease and invoked `JobLeaseService.tryReclaimExpiredLease(...)`.

### 5.3 Execution Timeout & Retry Scheduling
- `JobLeaseService` marked Attempt 1 in `job_executions` as `TIMED_OUT` with error message:
  - `Worker lease expired`
- Because `retry_count < max_retries`, the job was transitioned to `RETRY_SCHEDULED` (`retry_count` incremented to `1`), lease ownership columns (`active_execution_id`, `lease_owner`, `lease_token`, `lease_expires_at`) were cleared, and a `JOB_ENQUEUE_DELAYED` outbox event was persisted.
- Worker 2's `active_jobs` capacity was released inside the same reclamation transaction.

### 5.4 Worker 1 Reassignment & `lease_epoch` Increment
- After the configured retry backoff elapsed, `DelayedJobPromoter` and `OutboxDispatcher` promoted the job back to `QUEUED`.
- The surviving **Worker 1** container claimed **Attempt 2** via `JobClaimService.tryClaimNext(...)`:
  - `lease_epoch` incremented monotonically from **`1` → `2`**.
  - A new `execution_id` and `lease_token` were issued for Attempt 2.

### 5.5 Final Successful Completion
- **Attempt 2** executed on **Worker 1** for approximately **120 seconds** and completed cleanly (`SUCCEEDED` / `COMPLETED`).
- `JobExecutionFinalizer.finalizeSuccess(...)` verified the active lease (`lease_epoch = 2`, matching `lease_token` and `workerId`) and transitioned the job to `COMPLETED`.

---

## 6. Verified PostgreSQL Execution Evidence

| Metric | Verified Value |
|---|---|
| **Job ID** | `ca9a8d08-e404-4977-95d4-0caeb53b0f1e` |
| **Attempt 1** | `TIMED_OUT` on **Worker 2** (`error_message`: `Worker lease expired`) |
| **Attempt 2** | `SUCCEEDED` (`COMPLETED`) on **Worker 1** (`duration`: ~120 seconds) |
| **Final Job Status** | `COMPLETED` |
| **Final `retry_count`** | `1` |
| **Final `lease_epoch`** | `2` |

---

## 7. Technical Conclusions

### Verified Behavior (Live Docker Stack)
- Abrupt `SIGKILL` termination of an active worker container is detected automatically after the `60s` lease TTL + `15s` reaper interval.
- The abandoned execution is fenced and marked `TIMED_OUT` (`Worker lease expired`) rather than remaining stuck in `RUNNING`.
- Retry scheduling (`RETRY_SCHEDULED` → delayed outbox → `DelayedJobPromoter` → `QUEUED`) re-enqueues the job cleanly.
- A surviving worker (`Worker 1`) claims Attempt 2 with an incremented `lease_epoch` (`1` → `2`) and drives the job to `COMPLETED`.

### Untested Scenarios & Limitations
- **Paused-Zombie-Worker Test:** A separate live Docker experiment was subsequently performed and is documented in `docs/testing/zombie-worker-fencing-e2e.md`. It verified lease-loss detection after Worker 2 resumed and preservation of Worker 1's completed execution. An actual stale database write rejection (`FENCED_OUT`) was not independently exercised live; that behavior remains covered by Testcontainers integration tests (`JobExecutionFinalizationIntegrationTest` and `ReaperAndCapacityAccountingIntegrationTest`).
- **Recovery Latency Floor:** Under default configuration (`lease-duration-ms = 60000`, `reaper-interval-ms = 15000`), worst-case crash detection takes up to `~75s` plus retry backoff before a surviving worker can re-claim the job.
