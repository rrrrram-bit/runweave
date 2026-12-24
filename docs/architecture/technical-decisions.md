# RunWeave — Technical Decisions & Engineering Rationale

## 1. Technology Selection Rationale

| Technology | Role | Why Chosen |
| :--- | :--- | :--- |
| **Java 21 + Spring Boot 3** | Backend Runtime | Virtual Threads (`Project Loom`) enable high-concurrency I/O-bound job execution (webhooks, API syncs) with simple blocking code and minimal memory overhead. |
| **Modular Monolith** | Architecture Style | Avoids premature microservices network/operational overhead while keeping `auth`, `job`, `scheduler`, `worker`, `dlq`, and `monitoring` decoupled. Role-based profiles (`api`, `scheduler`, `worker`) enable independent horizontal scaling. |
| **PostgreSQL 16** | Authoritative Store | Strong ACID guarantees, `FOR UPDATE SKIP LOCKED` job claiming, Transactional Outbox support, `DEFERRABLE` FKs, partial unique indexes, expression indexes, and `CHECK` constraints. |
| **Redis 7** | Best-Effort Wake-up & Ephemeral State | Pub/Sub worker wake-up channel (`runweave:wakeup:workers`), lease-scan `ZSET`, TTL-based worker heartbeats, and fixed-window rate-limit counters. |
| **React + TypeScript** | Monitoring UI | Type-safe SPA for job/schedule management, cursor-based log tailing, and admin DLQ/outbox recovery. |
| **Docker & GitHub Actions** | Packaging & CI/CD | Reproducible containers and Testcontainers-backed CI verification. |

---

## 2. Wake-up Notifications & Outbox Consistency

1. **Coalesced Post-Commit Wake-ups**: `OutboxPublisher.enqueueReady(...)` inserts an `outbox_events` row (`PENDING`) inside the caller's PostgreSQL transaction and schedules a best-effort Redis `PUBLISH` (`runweave:wakeup:workers`) via `TransactionSynchronization.afterCommit()`. Multiple enqueues in one transaction emit at most one signal, rolled-back transactions emit zero signals, and Redis errors never roll back committed PostgreSQL work.
2. **Non-Blocking Backup Dispatch (`claim_token` Fencing)**: `OutboxDispatcher` claims `PENDING` rows (`SELECT ... FOR UPDATE SKIP LOCKED` -> `status = 'PROCESSING'`, `claim_token = UUID`, `locked_by`, `locked_until`), commits `TX1`, validates the event and emits at most one coalesced best-effort backup wake-up per ready batch outside any DB transaction, and marks `PUBLISHED` in `TX2` requiring `AND claim_token = :claimToken`. Because Redis Pub/Sub is strictly best-effort, a Redis outage does not fail healthy outbox events.
3. **Recovery**: Expired `PROCESSING` claims (`locked_until <= clock_timestamp()`) are reset to `PENDING` by a periodic sweeper. Events failing validation/internal errors increment `retry_count` and alert via `runweave.outbox.dispatch.failures` / `FAILED` status (`POST /api/v1/admin/outbox/{eventId}/retry`).

---

## 3. Redis Architecture

| Key / Channel Pattern | Redis Type | Purpose |
| :--- | :--- | :--- |
| `runweave:wakeup:workers` | `Pub/Sub` | Best-effort notification channel waking idle `WorkerPoller` instances (`AFTER_COMMIT` + `OUTBOX_DISPATCHER` backup). |
| `runweave:leases` | `ZSET` | Fast-scan index of `jobId:executionId` entries scored by `lease_expires_at` epoch ms (updated via `ZADD` on claim and renewal; PostgreSQL remains authoritative with a fallback scan). |
| `runweave:worker:heartbeat:{workerId}` | `STRING` | JSON worker status with `TTL = 30s`, refreshed every `10s`. |
| `runweave:ratelimit:{bucket}:{identifier}` | `STRING` | Fixed-window rate-limit counters with `PEXPIRE` (`auth_register`, `auth_login`, `auth_refresh`, `job_create`, `schedule_create`). |

**PostgreSQL remains the sole system of truth for queued jobs**—total Redis data loss or unavailability requires no queue reconciliation; workers continue claiming directly via PostgreSQL fallback polling (`runweave.worker.poll-interval-ms`).

---

## 4. Concurrency, Fencing & Idempotency Strategy

### 4.1 Worker Concurrency & Monotonic Fencing (`lease_epoch`)
- Each worker bounds concurrency with `Semaphore(maxConcurrency)` (default `50`) paired with `Executors.newVirtualThreadPerTaskExecutor()`. Permits are acquired *before* polling PostgreSQL (`FOR UPDATE SKIP LOCKED` via `JobClaimService`).
- Each claim atomically increments `jobs.lease_epoch` (`BIGINT`) and assigns `active_execution_id` (`UUID`). Every lease renewal, completion, retry, or DLQ transition requires `WHERE active_execution_id = :executionId AND lease_epoch = :leaseEpoch AND status = 'RUNNING'`.
- **Why `lease_epoch` over UUIDs alone**: Random UUIDv4s have no total ordering; a monotonic `BIGINT` epoch provides strict causal ordering across attempts.

### 4.2 API & Downstream Webhook Idempotency
- **API Submission**: `POST /api/v1/jobs` pairs `(created_by, idempotency_key)` with a SHA-256 `idempotency_request_hash`. Matching payload returns `200 OK` with the existing job; mismatched payload returns `409 Conflict`.
- **Downstream Webhooks (At-Least-Once)**:
  - `X-RunWeave-Idempotency-Key`: Stable **job-level** key across all retries (`jobs.idempotency_key` or `"job:" + job.id`) for downstream duplicate request detection.
  - `X-RunWeave-Job-Id`: `job.id`.
  - `X-RunWeave-Execution-Id`: `execution.id` (identifies each individual attempt).
  - `X-RunWeave-Lease-Epoch`: `job.lease_epoch` (informational monotonic fencing epoch; **downstream fencing requires the receiving service to persist and enforce this epoch**—sending the header alone does not guarantee external exactly-once execution).

---

## 5. Failure Scenarios & Mitigations

| Failure Scenario | System Behavior & Mitigation |
| :--- | :--- |
| **Redis unavailable during `POST /api/v1/jobs` or at worker startup** | Job and `outbox_events` commit cleanly in PostgreSQL. `WorkerWakeupPublisher` catches Redis errors after commit without rollback; `OutboxDispatcher` swallows Redis errors so valid outbox events are not falsely marked `FAILED`. Workers boot without failing on `WorkerWakeupSubscriber`, auto-recover Pub/Sub in the background, and claim jobs via `poll-interval-ms` fallback polling. |
| **Pub/Sub notification dropped or worker busy during signal** | `WorkerPoller` uses a latched `wakeupPending` flag cleared *before* PostgreSQL claim attempts and checked under `wakeupLock` *before* `Condition.awaitNanos(...)`. Mid-poll signals trigger an immediate follow-up check; dropped packets are covered by `poll-interval-ms` fallback polling and backup `OutboxDispatcher` signals. |
| **Worker capacity saturated with PG backlog** | `WorkerPoller` records `capacitySaturated` under `wakeupLock` when `Semaphore` permits reach 0, and `dispatchExecution()` triggers an immediate local `CAPACITY_RELEASE` wake-up upon releasing a permit. |
| **Worker crashes (`SIGKILL` / OOM) mid-execution** | Worker heartbeat expires (`30s`). Job lease expires (`60s`). Reaper marks `job_executions` as `TIMED_OUT` and transitions the job to `RETRY_SCHEDULED` (with backoff + outbox) or `DEAD_LETTER`. |
| **Lease renewal vs. Reaper race (GC pause)** | Renewal/completion locks `jobs` and requires `lease_expires_at > clock_timestamp()`, then updates Redis `runweave:leases` via `ZADD`. Reaper uses a two-step transaction: `SELECT ... FOR UPDATE` by `(job_id, active_execution_id, lease_epoch)` followed by post-lock `lease_expires_at <= clock_timestamp()` revalidation (plus a PostgreSQL fallback scan). Stale Redis entries are repaired via `ZADD`/`ZREM` and never trigger reclamation alone. |
| **Total Redis data loss** | Zero job loss: queued jobs, delayed schedules, retries, and lease authority reside in PostgreSQL. Workers continue polling PostgreSQL directly while Redis recovers. |
| **Replayed DLQ job fails a second time** | Partial unique index `uq_dlq_active_job (WHERE reprocessed_at IS NULL)` permits inserting a new DLQ row while retaining prior reprocessed entries. |

---

## 6. Security & Webhook SSRF Hardening

### 6.1 Authentication, Authorization & Data Hiding
- BCrypt (cost 12) password hashing; `15m` JWT access tokens; `7d` SHA-256 hashed refresh tokens in PostgreSQL with `family_id` tracking so reuse of a rotated/revoked token revokes all active tokens in that family.
- Strict service-layer ownership checks (`createdBy == currentUser.id || ADMIN`) on all jobs, schedules, artifacts, executions, and logs. `ADMIN`-only access for `/api/v1/workers`, `/api/v1/dlq/**`, and `/api/v1/admin/**`.
- Internal lease/ownership fields (`leaseEpoch`, `leaseOwner`, `activeExecutionId`) are hidden from `USER` responses; `leaseToken` is never exposed via any REST API. Cross-tenant `ADMIN` reads of jobs, executions, and schedules redact secrets without mutating persisted rows.

### 6.2 Webhook SSRF Protection (`HTTP_WEBHOOK`)
1. **Scheme Validation**: Only `http://` and `https://` allowed.
2. **IPv4 & IPv6 Blocking**: Reject loopback (`127.0.0.0/8`, `::1/128`), private/ULA (`10.0.0.0/8`, `172.16.0.0/12`, `192.168.0.0/16`, `fc00::/7`), link-local/metadata (`169.254.0.0/16`, `169.254.169.254`, `fe80::/10`), unspecified (`0.0.0.0/8`, `::/128`), multicast, CGNAT (`100.64.0.0/10`), and IPv4-mapped IPv6 (`::ffff:0:0/96`).
3. **DNS Rebinding Protection**: Custom `DnsResolver` resolves and validates the IP **once**, then pins that exact IP for the TCP connection (preserving `Host` / SNI).
4. **Redirect Restrictions**: Automatic HTTP redirects are **disabled** (`followRedirects = NEVER`).
5. **Request/Response Limits**: Connect timeout `5s`, default request timeout `15s` (bounded by remaining job timeout, max `60s`), default max request `256 KB` (configurable up to `1 MB`), default max response `64 KB` (configurable up to `1 MB`).
6. **Log Redaction**: `Authorization`, `Cookie`, `Set-Cookie`, `X-Api-Key`, and secret query parameters are redacted before persisting to `job_logs` or `dead_letter_jobs`.

---

## 7. Remaining Unresolved Trade-offs

1. **Outbox Polling Latency vs. DB Load**: Polling `outbox_events` every `200ms–500ms` trades sub-50ms dispatch latency for simplicity; `LISTEN/NOTIFY` can be added later if needed.
2. **PostgreSQL Log Growth**: Storing `job_logs` in PostgreSQL is operationally simple for a modular monolith, but high-volume deployments will eventually require monthly partitioning or archival to object storage.
3. **At-Least-Once External Side Effects**: Downstream webhook receivers must deduplicate using `X-RunWeave-Idempotency-Key` / `X-RunWeave-Execution-Id` to handle crash-after-HTTP-send scenarios.
4. **Broadcast Pub/Sub Thundering Herd**: Each `runweave:wakeup:workers` signal wakes all idle workers concurrently; `FOR UPDATE SKIP LOCKED` preserves correctness with one extra indexed PG check per idle peer. If fleets scale beyond a handful of workers, shard channels or targeted permits can be layered later without schema changes.
