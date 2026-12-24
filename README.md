# RunWeave

**RunWeave** is a distributed job orchestration platform built with **Java 21**, **Spring Boot 3.4**, **PostgreSQL 16**, **Redis 7**, and **React + TypeScript**. It separates API ingestion, background scheduling, and distributed worker execution across independent processes so asynchronous workloads are claimed safely, fenced against stale workers, retried with backoff, and observed with execution logs and downloadable artifacts.

---

## Core Features

- **Job Lifecycle & Priorities**: `IMMEDIATE` and `DELAYED` jobs across 4 priority tiers (`CRITICAL`, `HIGH`, `NORMAL`, `LOW`) with `Idempotency-Key` request-payload conflict detection (`409 Conflict`).
- **Recurring Cron Scheduling**: 6-field Spring cron schedules with explicit IANA timezones, misfire policies (`FIRE_ONCE`, `SKIP`, `CATCH_UP`), pause/resume controls, and unique schedule-tick deduplication.
- **Distributed Worker Pool**: Horizontally scalable workers using Java 21 virtual threads, bounded per-worker concurrency (`Semaphore`), heartbeats (`10s` interval / `30s` TTL), and graceful shutdown draining.
- **Fenced Leases & Crash Recovery**: Monotonic `lease_epoch` + `lease_token` fencing, deadline-aware lease renewal, two-step reaper recovery for expired leases, exponential backoff retries, and Dead Letter Queue (`dead_letter_jobs`) replay.
- **Transactional Outbox & Redis Worker Wake-up**: Producers write `jobs` and `outbox_events` atomically in PostgreSQL and emit coalesced post-commit Redis Pub/Sub wake-up notifications (`runweave:wakeup:workers`), paired with capacity-release re-wake, bounded fallback polling (`250ms`), and backup outbox dispatch. Redis unavailability never loses or stalls queued jobs.
- **Supported Job Handlers**:
  - `DATA_SYNC`: Deterministic batch simulation handler.
  - `HTTP_WEBHOOK`: SSRF-hardened outbound HTTP client (URL canonicalization, special-purpose IP blocking, pinned DNS resolution, disabled redirects, bounded responses, idempotency headers).
  - `REPORT_GENERATION`: UTF-8 CSV (RFC-4180 with spreadsheet formula neutralization), JSON, and multi-page corporate PDFs (`PDFBox` + bundled `DejaVuSans` fonts), staged and promoted via `STAGED -> READY -> DELETING` lifecycle with SHA-256 checksums and owner/`ADMIN` authenticated downloads.
- **Security & Observability**: JWT access tokens, single-flight refresh-token rotation with `family_id` reuse revocation, BCrypt(12) passwords, role-based access (`USER`, `ADMIN`), Redis rate limiting, recursive secret redaction in logs/DLQ/cross-tenant `ADMIN` reads, and Actuator/Prometheus metrics.

---

## Architecture Overview

```mermaid
flowchart TB
    Client["React 18 + TypeScript SPA"] -->|"HTTP / SPA + /api proxy"| Web["Nginx (non-root) :3000 -> :8080"]
    Web -->|"/api/* & /actuator/health"| API["Spring Boot: api"]

    Scheduler["Spring Boot: scheduler<br/>Outbox, Cron, Delayed Promoter,<br/>Lease Reaper, Health Reconciler, Retention"]
    Worker["Spring Boot: worker (xN)<br/>Pub/Sub Wake-up + Fallback Poll,<br/>PG Claim, Virtual Threads, Lease Renewal"]

    API -->|"ACID Jobs, Schedules, Outbox"| PG[("PostgreSQL 16<br/>Authoritative System of Record")]
    API -->|"Artifact Downloads"| Vol[("artifacts_data Volume")]
    API -.->|"afterCommit Pub/Sub Wake-up"| Redis[("Redis 7 (Auth)<br/>Wake-up Channel, Leases, Heartbeats, Rate Limits")]
    Scheduler -->|"SKIP LOCKED, Leases, Retries"| PG
    Scheduler -.->|"Backup Wake-up & Lease Scan Hints"| Redis
    Worker -->|"FOR UPDATE SKIP LOCKED & Fenced Results"| PG
    Redis -.->|"Pub/Sub Wake-up (Fallback if down)"| Worker
    Worker -->|"Heartbeats & Lease Mirrors"| Redis
    Worker -->|"Staged/Ready/Deleting Cleanup"| Vol
```

---

## Technology Stack

- **Backend**: Java 21, Spring Boot 3.4.1, Spring Security, Spring Data JPA, Hibernate 6, Flyway (`V1`–`V9`), Apache PDFBox 3.0.3, Apache HttpClient 5, `dnsjava`, JJWT 0.12.6, Micrometer/Prometheus.
- **Infrastructure**: PostgreSQL 16 (`postgres:16-alpine`), Redis 7 (`redis:7-alpine`), Nginx (`nginx:1.27-alpine`), Docker & Docker Compose.
- **Frontend**: React 18, TypeScript, Vite 6, Tailwind CSS v4, TanStack Query v5, React Router v7.
- **Testing & Tooling**: JUnit 5, Mockito, Testcontainers (PostgreSQL + Redis), Vitest, Testing Library, MSW, Python 3 stdlib benchmark suite.

---

## Key Backend Engineering Decisions

1. **PostgreSQL Authoritative Claiming (`FOR UPDATE SKIP LOCKED`)**: Workers claim `QUEUED` jobs directly in PostgreSQL using an expression index over priority and FIFO `created_at` (`V5`) inside a `REQUIRES_NEW` transaction following global lock order `jobs -> workers -> job_executions` (supported by a deferrable `active_execution_id` FK). If Redis restarts or loses state, job claiming continues without data loss.
2. **Monotonic Fencing (`lease_epoch`)**: Each claim increments `lease_epoch` and rotates `lease_token`. `JobExecutionFinalizer` performs conditional updates requiring matching `lease_epoch` and `lease_token` inside `REQUIRES_NEW`, preventing a stalled/zombie worker from overwriting recovered work or promoting staged artifacts.
3. **Two-Phase Transactional Outbox**: Producers persist `jobs` and `outbox_events` in one ACID transaction. `OutboxDispatcher` claims events with `claim_token`, commits before best-effort Redis wake-up I/O, and marks `PUBLISHED` only if ownership still matches.
4. **Crash-Safe Artifact Deletion**: Retention cleanup transitions expired `READY` artifacts to `DELETING` (`V8`) in a short DB transaction before deleting files on disk, recovering stale `DELETING` rows if a worker crashes mid-cleanup.
5. **SSRF & Secret Protection**: Outbound webhooks validate canonicalized hosts, reject special-purpose IP ranges, and pin resolved IPs through `PinnedDnsResolver`. Cross-tenant `ADMIN` reads, job logs, and DLQ snapshots apply non-mutating recursive secret redaction.

---

## Benchmark Results (Phase 1 Polling vs Phase 2 Redis Wake-up)

Measured on a single host (`8`-core / `16`-thread AMD Ryzen 7 7730U, `7.5 GiB` RAM) running Docker Compose (`postgres:16-alpine`, `redis:7-alpine`, `api`, `scheduler`, `web`, and `1`/`2`/`4` workers) with `1,000` zero-delay `DATA_SYNC` jobs × `3` repetitions per worker count (`9,000` jobs per phase, `0` failed, `0` incomplete). See [docs/benchmarks.md](docs/benchmarks.md) for all 18 runs, pooled percentiles, and formulas.

| Workers | Phase 1 Exec TPS | Phase 2 Exec TPS | Exec TPS Delta | Phase 1 Mean p50 / p99 (ms) | Phase 2 Mean p50 / p99 (ms) | Mean p99 Delta |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 96.26 jobs/s | 97.36 jobs/s | +1.15% | 5785.32 / 9182.31 | 5226.07 / 8119.17 | -11.58% |
| 2 | 133.59 jobs/s | 129.00 jobs/s | -3.43% | 3548.52 / 5725.69 | 3545.12 / 5632.46 | -1.63% |
| 4 | 138.19 jobs/s | 141.26 jobs/s | +2.23% | 3072.80 / 4569.20 | 2762.19 / 3848.47 | -15.77% |

**Key observations**: Phase 2 wake-up notifications cut warm minimum dispatch latency to `9.5–11.0ms` and reduced `4`-worker tail latency (`-15.77%` mean p99), while steady-state burst execution throughput remained PostgreSQL write/lock-bound (`+1.15%` at 1 worker, a **`-3.43%` regression at 2 workers**, and `+2.23%` at 4 workers, with single-host burst submission TPS `-10.1%` to `-16.1%` lower due to concurrent worker claiming during submission).

---

## Setup & Local Execution

### Prerequisites

- Docker & Docker Compose v2
- Java 21 & Maven 3.9+ (for running backend tests on host)
- Node.js 26 LTS (`frontend/.nvmrc`) & npm
- Python 3.10+ (for [scripts/benchmark_workers.py](scripts/benchmark_workers.py))

### Start with Docker Compose

```bash
cp .env.example .env
# Populate distinct random values in .env for RUNWEAVE_JWT_SECRET, POSTGRES_PASSWORD, REDIS_PASSWORD
docker compose up --build -d
curl -fsS http://127.0.0.1:3000/actuator/health
```

- Default Compose binds only `web` at `http://127.0.0.1:3000`; `postgres`, `redis`, and `api` stay internal.
- Layer [docker-compose.dev.yml](docker-compose.dev.yml) to expose `127.0.0.1:5432`, `6379`, and `8080` for local host development and benchmarking; layer [docker-compose.oci.yml](docker-compose.oci.yml) for memory-bounded small-VM deployments.
- Promote a registered user to `ADMIN` directly in PostgreSQL:
  ```sql
  UPDATE users SET role = 'ADMIN' WHERE email = 'admin@example.com';
  ```

---

## Testing & Benchmark Commands

### Backend (Requires Docker for Testcontainers)

```bash
cd backend
mvn verify
```

### Frontend

```bash
cd frontend
npm ci
npm run typecheck
npm run lint
npm test
npm run build
```

### Python Benchmark Unit Tests

```bash
python3 -m py_compile scripts/benchmark_workers.py scripts/test_benchmark_workers.py
python3 -m unittest discover -s scripts -p "test_*.py" -v
```

---

## Known Limitations

- **Single PostgreSQL primary bottleneck**: Claiming (`FOR UPDATE SKIP LOCKED`), execution logs, and finalization contend on one PostgreSQL primary, capping multi-worker scaling on DB-heavy short jobs (as shown in the 2-to-4 worker Phase 1 benchmark).
- **At-least-once external webhooks**: Internal job state transitions are fenced monotonically (`lease_epoch`), while downstream webhook receivers must deduplicate retries via `X-RunWeave-Idempotency-Key`.
- **Single-host artifact volume**: Compose uses a shared Docker named volume (`artifacts_data`) across local `api` and `worker` containers rather than distributed object storage.
- **Edge TLS termination**: Nginx serves HTTP on `:8080` (`127.0.0.1:3000` on host); HTTPS/TLS must be terminated at an external reverse proxy.
- **Outbox polling**: `OutboxDispatcher` polls PostgreSQL (`250ms` default) rather than using `LISTEN/NOTIFY`.

---

## Documentation

- [docs/benchmarks.md](docs/benchmarks.md) — Phase 1 baseline benchmark report and instructions
- [docs/architecture/system-architecture.md](docs/architecture/system-architecture.md)
- [docs/architecture/database-design.md](docs/architecture/database-design.md)
- [docs/architecture/api-specification.md](docs/architecture/api-specification.md)
- [docs/architecture/job-lifecycle.md](docs/architecture/job-lifecycle.md)
- [docs/architecture/technical-decisions.md](docs/architecture/technical-decisions.md)
- [docs/testing/crash-recovery-e2e.md](docs/testing/crash-recovery-e2e.md)
- [docs/testing/zombie-worker-fencing-e2e.md](docs/testing/zombie-worker-fencing-e2e.md)
