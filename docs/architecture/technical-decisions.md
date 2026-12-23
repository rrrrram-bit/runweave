# RunWeave — Technical Decisions & Engineering Rationale

## 1. Technology Selection Rationale

| Technology | Role | Why Chosen |
| :--- | :--- | :--- |
| **Java 21 + Spring Boot 3** | Backend Runtime | Virtual Threads (`Project Loom`) enable high-concurrency I/O-bound job execution (webhooks, API syncs) with simple blocking code and minimal memory overhead. |
| **Modular Monolith** | Architecture Style | Avoids premature microservices network/operational overhead while keeping `auth`, `job`, `scheduler`, `worker`, `dlq`, and `monitoring` decoupled. Role-based profiles (`api`, `scheduler`, `worker`) enable independent horizontal scaling. |
| **PostgreSQL 16** | Authoritative Store | Strong ACID guarantees, `FOR UPDATE SKIP LOCKED` job claiming, Transactional Outbox support, `DEFERRABLE` FKs, partial unique indexes, expression indexes, and `CHECK` constraints. |
| **Redis 7** | Auxiliary Queues & Ephemeral State | Low-latency ready/delayed queues, `queued_set` deduplication, lease scan `ZSET`, TTL-based worker heartbeats, and fixed-window rate-limit counters. |
| **React + TypeScript** | Monitoring UI | Type-safe SPA for job/schedule management, cursor-based log tailing, and admin DLQ/outbox recovery. |
| **Docker & GitHub Actions** | Packaging & CI/CD | Reproducible containers and Testcontainers-backed CI verification. |

---

## 2. PostgreSQL & Redis Consistency (Two-Phase Outbox)

1. **Atomic Write**: Every state change requiring Redis queueing writes both the domain update and an `outbox_events` row (`PENDING`) in the same PostgreSQL transaction.
2. **Non-Blocking Dispatch (`claim_token` Fencing)**: `OutboxDispatcher` claims a batch (`SELECT ... FOR UPDATE SKIP LOCKED` -> `status = 'PROCESSING'`, fresh `claim_token = UUID`, `locked_by`, `locked_until`), **commits the claim transaction**, publishes to Redis **outside any database transaction**, and then marks `PUBLISHED` (clearing `claim_token`) in a short final transaction requiring `AND claim_token = :claimToken`. PostgreSQL row locks are never held during Redis network I/O, and stale dispatchers cannot finalize a newer claim.
3. **Recovery**: Expired `PROCESSING` claims (`locked_until <= clock_timestamp()`) are reset to `PENDING` (clearing `claim_token`) by a periodic sweeper. Permanently `FAILED` events trigger alerting metrics and can be recovered by an `ADMIN` via `/api/v1/admin/outbox/{eventId}/retry`.

---

## 3. Redis Architecture

| Key Pattern | Redis Type | Purpose |
| :--- | :--- | :--- |
| `runweave:queue:ready:{priority}` | `LIST` | FIFO ready queues (`CRITICAL`, `HIGH`, `NORMAL`, `LOW`) containing `jobId` strings. |
| `runweave:queue:queued_set` | `SET` | Authoritative deduplication set of `jobId`s currently present in any `ready` list. |
| `runweave:queue:delayed` | `ZSET` | Trigger index of delayed/retry `jobId`s scored by `next_run_at` epoch ms. |
| `runweave:leases` | `ZSET` | Fast-scan index of `jobId:executionId` entries scored by `lease_expires_at` epoch ms (updated via `ZADD` on claim and renewal; PostgreSQL remains authoritative with a fallback scan). |
| `runweave:worker:heartbeat:{workerId}` | `STRING` | JSON worker status with `TTL = 30s`, refreshed every `10s`. |
| `runweave:ratelimit:{bucket}:{identifier}` | `STRING` | Fixed-window rate-limit counters with `PEXPIRE` (`auth_register`, `auth_login`, `auth_refresh`, `job_create`, `schedule_create`). |
| `runweave:lock:scheduler:leader` | `STRING` | Reserved key prefix (scheduler loops currently coordinate safely via PostgreSQL row locks). |

Redis uses AOF (`appendonly yes`), while **PostgreSQL remains the source of truth**—total Redis loss is recovered automatically via the reconciliation sweep using the same `queued_set` atomic enqueue Lua script.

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
| **Redis unavailable during `POST /api/v1/jobs`** | Job and `outbox_events` commit in PostgreSQL. `OutboxDispatcher` retries with exponential backoff; permanently failed events alert and support admin retry. |
| **Dispatcher crashes after Redis push, before `PUBLISHED`** | `PROCESSING` claim expires (`locked_until`); sweeper resets to `PENDING` and re-publishes. `queued_set` deduplicates if still queued; PostgreSQL atomic claim rejects duplicate pickup. |
| **Worker crashes (`SIGKILL` / OOM) mid-execution** | Worker heartbeat expires (`30s`). Job lease expires (`60s`). Reaper marks `job_executions` as `TIMED_OUT` and transitions the job to `RETRY_SCHEDULED` (with backoff + outbox) or `DEAD_LETTER`. |
| **Lease renewal vs. Reaper race (GC pause)** | Renewal/completion locks `jobs` and requires `lease_expires_at > clock_timestamp()`, then updates Redis `runweave:leases` via `ZADD`. Reaper uses a two-step transaction: `SELECT ... FOR UPDATE` by `(job_id, active_execution_id, lease_epoch)` followed by post-lock `lease_expires_at <= clock_timestamp()` revalidation (plus a PostgreSQL fallback scan). Stale Redis entries are repaired via `ZADD`/`ZREM` and never trigger reclamation alone. |
| **Total Redis data loss** | Reconciliation scans stale `QUEUED` jobs (`> 60s`, no pending outbox) and runs the atomic `queued_set` enqueue Lua script, restoring all missing jobs without duplicating backlogged ones. |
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
4. **Redis `queued_set` Memory Footprint**: Maintaining `runweave:queue:queued_set` adds ~64 bytes per queued job in Redis; acceptable for millions of queued jobs, though extreme queue depths (>10M) would warrant sharding or stream-based consumers.
