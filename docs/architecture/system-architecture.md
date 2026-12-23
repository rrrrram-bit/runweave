# RunWeave — System Architecture

## 1. Overview

**RunWeave** is a distributed job scheduling and execution platform designed to reliably schedule, prioritize, execute, and monitor background workloads at scale.

The backend is built as a **Modular Monolith** using **Java 21** and **Spring Boot**, avoiding premature microservices complexity while preserving strict internal module boundaries. To support horizontal scaling, the single deployable backend supports **role-based runtime profiles** (`api`, `scheduler`, `worker`, or `all` for local development):

- **API Nodes** handle client requests, authentication, job/schedule creation, and monitoring queries.
- **Scheduler Nodes** run the **Transactional Outbox Dispatcher**, **Recurring Schedule Generator**, **Delayed Job Promoter**, **Redis Reconciliation**, **Retention Cleanup**, and **Lease & Heartbeat Reaper**.
- **Worker Nodes** claim eligible `QUEUED` jobs atomically in PostgreSQL (`FOR UPDATE SKIP LOCKED`) with monotonic `lease_epoch` fencing, execute workloads concurrently using Java 21 Virtual Threads, renew execution leases, emit heartbeats, run crash-safe artifact cleanup, and record execution logs.

**PostgreSQL** is the **authoritative system of record** for all state transitions, job claims, dashboard aggregations, execution ownership, and audit history. **Redis** serves as an **auxiliary queueing, deduplication set, delayed-trigger index, lease-scan index, heartbeat, and rate-limiting coordination layer**.

---

## 2. System Architecture Diagram

```mermaid
flowchart TB
    Client["React + TypeScript SPA<br/>(Monitoring & Management UI)"]
    API_Client["External API Clients<br/>(REST / Webhooks)"]

    subgraph Edge["Edge / Reverse Proxy"]
        LB["Load Balancer / Nginx"]
    end

    subgraph Backend["RunWeave Backend (Java 21 / Spring Boot Modular Monolith)"]
        direction TB
        subgraph API_Mode["Profile: api (Horizontally Scalable)"]
            AuthMod["Auth Module<br/>(Spring Security + JWT)"]
            JobMod["Job & Schedule Module<br/>(CRUD, Idempotency Hash, Outbox Write)"]
            MonMod["Monitoring & DLQ Module<br/>(Scoped Metrics, Logs, Admin Replay)"]
        end

        subgraph Sched_Mode["Profile: scheduler (Multi-Instance Safe via PG Locks)"]
            OutboxDisp["Outbox Dispatcher<br/>(Claim Tx -> Redis -> Mark PUBLISHED)"]
            CronGen["Recurring Schedule Generator<br/>(job_schedules -> jobs + outbox)"]
            DelayedProm["Delayed Job Promoter<br/>(Due Jobs -> QUEUED + outbox)"]
            Reaper["Lease & Heartbeat Reaper<br/>(Expired Leases -> RETRY_SCHEDULED / DLQ)"]
        end

        subgraph Worker_Mode["Profile: worker (Horizontally Scalable)"]
            Poller["Priority Queue Poller<br/>(PG SKIP LOCKED Claim + Lease Registration)"]
            ExecPool["Virtual Thread Executor<br/>(Semaphore + Lease Renewal + Hard Timeout)"]
            Handlers["Pluggable Job Handlers<br/>(HTTP_WEBHOOK, DATA_SYNC, REPORT_GENERATION)"]
            HB["Worker Heartbeat Emitter"]
        end
    end

    subgraph Data["Persistence & Coordination"]
        PG[("PostgreSQL (Source of Truth)<br/>jobs, job_schedules, job_executions,<br/>job_logs, outbox_events, dead_letter_jobs")]
        Redis[("Redis (Coordination & Queues)<br/>Ready Lists, queued_set, Delayed ZSET,<br/>Lease ZSET, Heartbeats, Leader Lock")]
    end

    Client -->|"HTTPS / REST"| LB
    API_Client -->|"HTTPS / REST"| LB
    LB --> AuthMod
    LB --> JobMod
    LB --> MonMod

    JobMod -->|"1. Atomic Tx: Job + Outbox Event"| PG
    MonMod -->|"Read Dashboards, History, Logs, Workers, DLQ, Outbox"| PG

    OutboxDisp -->|"Claim PROCESSING (SKIP LOCKED)"| PG
    OutboxDisp -->|"Atomic Enqueue (Outside DB Tx)"| Redis
    OutboxDisp -->|"Mark PUBLISHED / Retry"| PG
    CronGen -->|"Create Job Instances + Outbox"| PG
    DelayedProm -->|"Pop Due Triggers"| Redis
    DelayedProm -->|"Transition to QUEUED + Outbox"| PG
    Reaper -->|"Scan Expired Leases & PG Fallback"| Redis
    Reaper -->|"Two-Step Lock + Revalidate -> RETRY_SCHEDULED / DLQ"| PG

    Poller -->|"Atomic Claim (FOR UPDATE SKIP LOCKED)"| PG
    Poller -->|"Async removeQueued & ZADD Leases"| Redis
    ExecPool -->|"Fenced Lease Renewal & Result"| PG
    ExecPool -->|"Register / Remove Lease Index"| Redis
    ExecPool --> Handlers
    Handlers -->|"Write Logs & Staged Artifacts"| PG
    HB -->|"SETEX Heartbeat (10s / TTL 30s)"| Redis
    HB -->|"Sync Worker Metadata"| PG
```

---

## 3. Component Responsibilities

### 3.1 Frontend (`React` + `TypeScript`)
- **Authentication**: Login, registration, single-flight refresh token rotation, and role-aware navigation (`USER` vs `ADMIN`).
- **Job & Schedule Console**: Create immediate/delayed jobs and recurring cron schedules (with IANA timezone, misfire policy, and structured report builder); inspect or cancel jobs; pause/resume/delete schedules; download `READY` PDF/JSON/CSV artifacts.
- **Monitoring Dashboard**: User-scoped metrics for `USER` accounts; global PostgreSQL-derived job status counts, outbox health, unresolved DLQ count, and worker fleet capacity for `ADMIN` accounts.
- **Execution & Log Viewer**: Inspect per-attempt execution history (`job_executions`) and cursor-paginated redacted logs (`job_logs`).
- **DLQ & Outbox Manager (`ADMIN`)**: View unresolved dead-letter jobs, trigger transactional DLQ replay, and recover permanently failed outbox events.

### 3.2 Modular Monolith Backend (`Java 21` + `Spring Boot`)

| Module | Package | Responsibilities |
| :--- | :--- | :--- |
| **Auth** | `com.runweave.auth` | User registration, BCrypt password hashing, JWT access tokens (`15m`), revocable SHA-256 hashed refresh tokens (`7d`) with reuse family revocation (`family_id`), RBAC (`USER`, `ADMIN`). |
| **Job** | `com.runweave.job` | Job & recurring schedule CRUD, cron/timezone validation, payload depth/size validation, API idempotency with request fingerprinting (`409` on mismatch), state transitions, outbox event creation, ownership enforcement, cross-tenant `ADMIN` secret redaction. |
| **Scheduler** | `com.runweave.scheduler` | Outbox Dispatcher (claim-commit, publish-outside-tx, finalize-commit), Recurring Schedule Generator, Delayed Job Promoter, Safe Redis Reconciliation (restore & stale pruning), Lease & Heartbeat Reaper, and batched retention cleanup. |
| **Worker** | `com.runweave.worker` | PostgreSQL `FOR UPDATE SKIP LOCKED` job claiming (`CASE priority` ordering + `lease_epoch` increment), bounded Java 21 Virtual Thread execution, adaptive lease renewal, cooperative deadline/cancellation propagation, exponential backoff + jitter retries, DLQ routing, SSRF-hardened webhook execution, and CSV/JSON/PDF report generation. |
| **Artifact** | `com.runweave.artifact` | Path-safe staging under `RUNWEAVE_ARTIFACTS_DIR`, fenced promotion (`STAGED -> READY`), authenticated downloads, and crash-safe two-phase (`DELETING`) retention & orphan cleanup. |
| **DLQ** | `com.runweave.dlq` | Persisting redacted dead-letter snapshots (supporting repeated failures across replays), `ADMIN` inspection, and transactional replay via the outbox. |
| **Monitoring** | `com.runweave.monitoring` | PostgreSQL-backed user-scoped and global `ADMIN` dashboard summaries, worker fleet monitoring, Micrometer metrics, and cursor-based log retrieval with ownership checks. |
| **Common** | `com.runweave.common` | Shared enums, RFC 7807 `ProblemDetail` error handling, Redis key constants, SSRF-safe HTTP client with DNS pinning, bounded `ThreadPoolTaskScheduler` scheduling config, and log redaction utilities. |

### 3.3 PostgreSQL (Authoritative System of Record)
- Owns all durable state with ACID transactions: `users`, `refresh_tokens`, `job_schedules`, `jobs`, `job_executions`, `job_logs`, `outbox_events`, `workers`, `artifacts`, and `dead_letter_jobs`.
- Guarantees **consistency between job state and Redis publishing** via the **Transactional Outbox Pattern** (`outbox_events`).
- Enforces **monotonic execution ownership** via `active_execution_id`, `lease_owner`, `lease_epoch`, `lease_token`, and `lease_expires_at` on `jobs`.

### 3.4 Redis (Queues & Ephemeral Coordination)
- **Priority Ready Queues**: Four Lists (`runweave:queue:ready:CRITICAL`, `HIGH`, `NORMAL`, `LOW`) holding `jobId` strings.
- **Queue Deduplication Set**: `runweave:queue:queued_set` (`SET`) tracking `jobId`s currently queued in Redis ready lists so publisher retries and reconciliation never duplicate queued entries.
- **Delayed / Retry Index**: A `ZSET` (`runweave:queue:delayed`) scored by `next_run_at` epoch ms.
- **Lease Expiration Index**: A `ZSET` (`runweave:leases`) tracking `jobId:executionId` scored by `lease_expires_at` epoch ms for fast reaper scanning.
- **Worker Heartbeats**: Ephemeral keys (`runweave:worker:heartbeat:{workerId}`) with `30s` TTL updated every `10s`.
- **Worker Claim Authority**: Workers claim `QUEUED` jobs directly in PostgreSQL via `FOR UPDATE SKIP LOCKED` in `CASE priority` + FIFO order (`JobRepository.lockNextQueuedJob()`) rather than popping jobs from Redis via `LPOP`/`SREM`. Initial lease mirror updates asynchronously remove claimed jobs from Redis (`removeQueued`), and `RedisReconciliationService` prunes stale entries and restores missing stale `QUEUED` jobs back into Redis.

---

## 4. End-to-End Request & Execution Flow

### 4.1 Transactional Outbox & At-Least-Once Execution Flow

```mermaid
sequenceDiagram
    autonumber
    actor User as Client / UI
    participant API as API Module
    participant PG as PostgreSQL
    participant Outbox as Outbox Dispatcher
    participant Redis as Redis
    participant Worker as Worker Module

    User->>API: POST /api/v1/jobs (JWT + Idempotency-Key)
    API->>API: Validate JWT, Payload, Request Hash, SSRF
    API->>PG: BEGIN TX: INSERT jobs + INSERT outbox_events (PENDING) -> COMMIT

    API-->>User: 201 Created (Sanitized Job DTO)

    loop Outbox Dispatch (No DB locks held during Redis I/O)
        Outbox->>PG: TX1: SELECT ... FOR UPDATE SKIP LOCKED -> SET status=PROCESSING, claim_token=UUID, locked_until -> COMMIT
        Outbox->>Redis: Lua Atomic Enqueue (SISMEMBER queued_set -> SADD + RPUSH)
        Outbox->>PG: TX2: UPDATE outbox_events SET status=PUBLISHED, claim_token=NULL WHERE id & claim_token match -> COMMIT
    end

    Worker->>PG: BEGIN TX: SELECT ... FOR UPDATE SKIP LOCKED -> SET status=RUNNING, lease_epoch=lease_epoch+1, active_execution_id + INSERT job_executions -> COMMIT
    Worker->>Redis: Async removeQueued(jobId) + ZADD runweave:leases leaseExpiresAt jobId:executionId

    Worker->>Worker: Execute Handler on Virtual Thread (PG lease renewal + ZADD runweave:leases + hard timeout)
    Worker->>PG: INSERT INTO job_logs (redacted structured logs)

    alt Execution Succeeds
        Worker->>PG: BEGIN TX: UPDATE jobs SET status=COMPLETED (WHERE active_execution_id, lease_epoch & lease_expires_at > clock_timestamp()) + UPDATE job_executions -> COMMIT
        Worker->>Redis: ZREM runweave:leases jobId:executionId
    else Transient Failure (retry_count < max_retries)
        Worker->>PG: BEGIN TX: UPDATE jobs SET status=RETRY_SCHEDULED, retry_count=retry_count+1, next_run_at=... (fenced) + INSERT outbox_events -> COMMIT
        Worker->>Redis: ZREM runweave:leases jobId:executionId
    else Retries Exhausted / Non-Retryable
        Worker->>PG: BEGIN TX: UPDATE jobs SET status=DEAD_LETTER (fenced) + INSERT dead_letter_jobs -> COMMIT
        Worker->>Redis: ZREM runweave:leases jobId:executionId
    end
```

---

## 5. Deployment Topology (Docker Compose)

For local development and single-host deployments, RunWeave runs via Docker Compose:

- `runweave-postgres`: PostgreSQL 16 with persistent volume and healthcheck.
- `runweave-redis`: Redis 7 with AOF persistence (`appendonly yes`) and healthcheck.
- `runweave-api`: Spring Boot (`SPRING_PROFILES_ACTIVE=api`) behind Nginx.
- `runweave-scheduler`: Spring Boot (`SPRING_PROFILES_ACTIVE=scheduler`) running outbox dispatch, cron generation, delayed promotion, reconciliation, and lease reaping.
- `worker` (`worker` Compose service): Spring Boot (`SPRING_PROFILES_ACTIVE=worker`), horizontally scalable (`docker compose up --scale worker=3`).
- `runweave-web`: Nginx serving the React + TypeScript SPA and proxying `/api/*` to `runweave-api`.
