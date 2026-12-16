# RunWeave Live Paused-Zombie-Worker Fencing End-to-End Report

**Date:** 15 December 2026

## 1. Objective

Verify that a paused worker detects lease loss after another worker reclaims the job and successfully completes the retry, while preserving the newer execution's final database state.

---

## 2. Test Workload & Environment

- **Orchestration:** Docker Compose (`postgres:16-alpine`, `redis:7-alpine`, `runweave-api`, `runweave-scheduler`, and `worker` scaled to 2 replicas: `runweave-worker-1` and `runweave-worker-2`).
- **Job ID:** `53886612-b4e7-4dfa-9508-3e39040466b4`
- **Job Type:** `DATA_SYNC`

---

## 3. Execution Timeline & Observed Behavior

1. **Attempt 1 Claimed by Worker 2 (`lease_epoch = 1`):**
   - Worker 2 claimed job `53886612-b4e7-4dfa-9508-3e39040466b4` under Execution ID `2dd58720-1026-42d2-8720-5662815ac45a` with `lease_epoch = 1`.
2. **Worker 2 Paused (`SIGSTOP`):**
   - While Attempt 1 was `RUNNING`, Worker 2 was paused (`docker pause`), freezing its JVM threads (including `DataSyncJobHandler` and `JobLeaseRenewalManager`).
3. **Lease Expiration & Scheduler Reclamation:**
   - With Worker 2 frozen, its `60s` lease expired without renewal.
   - `LeaseReaperService` / `JobLeaseService.tryReclaimExpiredLease(...)` marked Execution `2dd58720-1026-42d2-8720-5662815ac45a` as `TIMED_OUT` and transitioned the job to `RETRY_SCHEDULED` (`retry_count = 1`), then `DelayedJobPromoter` / `OutboxDispatcher` re-enqueued it as `QUEUED`.
4. **Attempt 2 Claimed & Completed by Worker 1 (`lease_epoch = 2`):**
   - Worker 1 claimed Attempt 2 under Execution ID `8b8c55cd-6e64-49c2-b372-e4db59fb53e9` with `lease_epoch = 2`.
   - Worker 1 executed Attempt 2 for approximately **120 seconds** and completed cleanly (`SUCCEEDED`).
5. **Worker 2 Unpaused (`SIGCONT`):**
   - After Worker 1 completed the retry, Worker 2 was unpaused (`docker unpause`).
   - Upon resuming, `JobLeaseRenewalManager` attempted to renew Attempt 1's stale lease via `jobRepository.renewLeaseFenced(...)`, which returned empty, triggering `CancellationReason.LEASE_LOST` and halting the stale execution.

---

## 4. Observed Timeline (UTC)

- **Attempt 1 started:** `17:21:36 UTC`
- **Attempt 1 timed out:** `17:23:28 UTC`
- **Attempt 2 started:** `17:29:47 UTC`
- **Attempt 2 completed:** `17:31:47 UTC`
- **Attempt 2 duration:** approximately 120 seconds.

---

## 5. Log Evidence

On unpausing Worker 2, the container logged:

```text
Confirmed lease loss for job 53886612-b4e7-4dfa-9508-3e39040466b4
```

*(Emitted by `JobLeaseRenewalManager.ActiveRenewalHandle.performRenewalStep` when `renewLeaseFenced` returned no rows, cancelling `ExecutionControl` with `CancellationReason.LEASE_LOST`.)*

---

## 6. Final PostgreSQL Verification

| Entity / Field | Verified State |
|---|---|
| **Job ID** | `53886612-b4e7-4dfa-9508-3e39040466b4` |
| **Job Status** | `COMPLETED` |
| **Retry Count** | `1` |
| **Lease Epoch** | `2` |
| **Active Execution ID** | `NULL` |
| **Attempt 1 (`2dd58720-1026-42d2-8720-5662815ac45a`, Worker 2, `lease_epoch = 1`)** | `TIMED_OUT` |
| **Attempt 2 (`8b8c55cd-6e64-49c2-b372-e4db59fb53e9`, Worker 1, `lease_epoch = 2`)** | `SUCCEEDED` (~120 seconds) |

---

## 7. Technical Conclusions & Limitations

### Verified Behavior
- Pausing Worker 2 froze its lease renewals; the scheduler detected the expired lease, marked Attempt 1 `TIMED_OUT`, and reassigned the job to Worker 1 with `lease_epoch = 2`.
- Worker 1 drove Attempt 2 to `COMPLETED` while Worker 2 was paused.
- When Worker 2 was unpaused, `JobLeaseRenewalManager` detected lease loss and cancelled the stale local execution. The final database state remained `COMPLETED`, with Worker 1's successful retry preserved.

### Limitation
- **Stale Database Write Rejection Not Independently Exercised Live:** In this live run, `JobLeaseRenewalManager` detected lease loss during renewal and aborted the stale execution before `JobExecutionFinalizer` attempted a terminal database write. Consequently, stale lease-loss detection was verified live, while an actual stale `JobExecutionFinalizer` database write rejection (`FENCED_OUT`) was not independently exercised in the live Docker run (it remains verified by Testcontainers integration tests in `JobExecutionFinalizationIntegrationTest` and `ReaperAndCapacityAccountingIntegrationTest`).
