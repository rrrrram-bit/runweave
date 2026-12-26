# RunWeave

[![RunWeave CI](https://github.com/rrrrram-bit/runweave/actions/workflows/ci.yml/badge.svg)](https://github.com/rrrrram-bit/runweave/actions/workflows/ci.yml)

**RunWeave** is a distributed job orchestration platform built with **Java 21**, **Spring Boot 3.4.1**, **PostgreSQL 16**, **Redis 7**, and **React 18 + TypeScript**. It isolates API ingestion, background scheduling, and distributed worker execution across independent processes so asynchronous workloads are claimed safely, fenced against zombie workers, retried with backoff, and observed via execution logs and downloadable artifacts.

> **Live Public Demo**: *Deployment Pending (OCI Always Free)* — see [docs/deployment/oci-public-demo.md](docs/deployment/oci-public-demo.md). Public instances enable a sandboxed `DEMO` role (`HTTP_WEBHOOK` and admin consoles blocked, bounded payloads/delays/rates, automatic `1h` retention cleanup); the React app also includes a zero-backend browser `/playground`.

---

## Architecture Overview

```mermaid
flowchart TB
    Client["React 18 + TypeScript SPA"] -->|"HTTP / SPA + /api proxy"| Web["Nginx (non-root) :3000 -> :8080"]
    Web -->|"/api/* & =/actuator/health"| API["Spring Boot: api"]

    Scheduler["Spring Boot: scheduler<br/>Outbox, Cron, Delayed Promoter,<br/>Lease Reaper, Health Reconciler, Retention"]
    Worker["Spring Boot: worker (xN)<br/>Pub/Sub Wake-up + Fallback Poll,<br/>PG Claim, Virtual Threads, Lease Renewal"]

    API -->|"ACID Jobs, Schedules, Outbox"| PG[("PostgreSQL 16<br/>Authoritative System of Record")]
    API -->|"Artifact Downloads"| Vol[("artifacts_data Volume")]
    API -.->|"Rate Limits & afterCommit Wake-up"| Redis[("Redis 7 (Auth)<br/>Wake-up Channel, Leases, Heartbeats, Rate Limits")]
    Scheduler -->|"SKIP LOCKED, Leases, Retries"| PG
    Scheduler -.->|"Wake-ups (afterCommit / Outbox) & Lease Scan Hints"| Redis
    Worker -->|"FOR UPDATE SKIP LOCKED & Fenced Results"| PG
    Redis -.->|"Pub/Sub Wake-up (Auto-Recovering)"| Worker
    Worker -->|"Heartbeats & Lease Mirrors"| Redis
    Worker -->|"Staged/Ready/Deleting Cleanup"| Vol
```

**Capabilities & Stack**: `IMMEDIATE`/`DELAYED` priority jobs (`CRITICAL`–`LOW`), `Idempotency-Key` conflict checks (`409`), timezone-aware cron schedules (`FIRE_ONCE`/`SKIP`/`CATCH_UP`), Java 21 virtual-thread workers, `DATA_SYNC`, SSRF-hardened `HTTP_WEBHOOK`, and `REPORT_GENERATION` (UTF-8 CSV with formula neutralization, JSON, multi-page PDF via PDFBox + `DejaVuSans`). Roles: `USER`, `ADMIN`, `DEMO` (Flyway `V1`–`V10`).

---

## Key Design Decisions

1. **PostgreSQL Authoritative Claiming (`FOR UPDATE SKIP LOCKED`)**: Workers claim `QUEUED` jobs directly in PostgreSQL (`REQUIRES_NEW`, lock order `jobs -> workers -> job_executions` with deferrable `active_execution_id` FK), so Redis restarts never drop queued work.
2. **Monotonic Fencing (`lease_epoch` + `lease_token`)**: `JobExecutionFinalizer` requires matching `lease_epoch` and `lease_token`, preventing zombie workers from overwriting recovered executions or promoting staged artifacts.
3. **Two-Phase Outbox + Auto-Recovering Redis Wake-ups**: `OutboxDispatcher` commits claim tokens before best-effort Pub/Sub publish (`runweave:wakeup:workers`); workers keep bounded fallback polling (`250ms`) and auto-resubscribe if Redis restarts or boots late.
4. **Crash-Safe Artifact Lifecycle (`STAGED -> READY -> DELETING`)**: Artifacts promote atomically on fenced completion and transition through `DELETING` (`V8`) before disk deletion so worker crashes mid-cleanup recover cleanly.
5. **Defense in Depth**: Pinned DNS + special-purpose IP blocking for `HTTP_WEBHOOK`, single-flight refresh-token rotation with reuse revocation, recursive secret redaction on logs/DLQ/cross-tenant `ADMIN` reads, and policy enforcement for `DEMO` accounts.

---

## Measured Benchmarks & Chaos Resilience

### Throughput & Tail Latency (9,000 Jobs per Phase)
Measured on an 8-core / 16-thread host (`1,000` zero-delay `DATA_SYNC` jobs × `3` runs per worker count, `0` failed, `0` incomplete; see [docs/benchmarks.md](docs/benchmarks.md)):

| Workers | Phase 1 Polling TPS | Phase 2 Wake-up TPS | Phase 3 DB-Opt TPS | Phase 1 -> Phase 3 Mean p50 / p99 (ms) |
|---:|---:|---:|---:|---:|
| 1 | 96.26 jobs/s | 97.36 jobs/s | **103.17 jobs/s** | 5785.32 / 9182.31 -> **4853.83 / 7570.14** |
| 2 | 133.59 jobs/s | 129.00 jobs/s (-3.43%) | **154.14 jobs/s** | 3548.52 / 5725.69 -> **2891.64 / 4664.76** |
| 4 | 138.19 jobs/s | 141.26 jobs/s | **159.21 jobs/s** | 3072.80 / 4569.20 -> **2368.31 / 3389.90** |

*(Phase 2 mean p50 / p99: `5226.07 / 8119.17` ms at 1 worker, `3545.12 / 5632.46` ms at 2 workers, `2762.19 / 3848.47` ms at 4 workers.)*

### 10,000-Job Chaos Experiment (`4` Workers + Fault Injection)
Executed in an isolated 4-worker Docker Compose stack under concurrent `WORKER_SIGKILL` and `REDIS_RESTART` faults (suite `20261225T093640Z-2e2b54`; [docs/testing/chaos-failure-test.md](docs/testing/chaos-failure-test.md)):

- **Outcome**: `10,000 / 10,000` accepted (`HTTP 201`) and `10,000 / 10,000` `COMPLETED` (`0` failed/dead-letter/incomplete).
- **Faults Survived**: `4 / 4` worker-kill faults recovered through lease expiry and job reassignment (`174` `TIMED_OUT` attempts across `156` retried jobs, including `18` surviving 2 kills) and `2 / 2` `REDIS_RESTART` outages (`PUBSUB NUMSUB` restored to `4 / 4` workers).
- **Zero-Corruption Invariants**: `0` duplicate `SUCCEEDED` executions, `0` concurrent `RUNNING` claims, `0` non-contiguous attempts, `0` interval/epoch overlaps, and `0` DLQ or offline-worker drift.

---

## Quick Start & Verification

**Prerequisites**:
- **Docker-only runtime**: Docker Engine and Docker Compose v2 (multi-stage builds compile the Java `21` backend and React frontend inside containers; no host JDK, Maven, Node.js, PostgreSQL, or Redis required).
- **Local development & test suites**: Java `21`, Apache Maven `3.9+`, and Docker (Testcontainers) for backend tests; Node.js `26.x` (`>=26.0.0 <27.0.0`) + `npm` for frontend checks; Python `3` for `scripts/`.

```bash
cp .env.example .env
# Populate distinct random secrets in .env (RUNWEAVE_JWT_SECRET, POSTGRES_PASSWORD, REDIS_PASSWORD)
docker compose up --build -d
curl -fsS http://127.0.0.1:3000/healthz
curl -fsS http://127.0.0.1:3000/actuator/health
```

- Default `docker-compose.yml` publishes only `web` (`127.0.0.1:3000:8080`), where Nginx serves `/healthz` (`ok`) and proxies exact `=/actuator/health` to `api` (`404` on other `/actuator/*` paths); `postgres`, `redis`, `api`, `scheduler`, and `worker` stay internal.
- Layer [docker-compose.dev.yml](docker-compose.dev.yml) to publish loopback ports for `postgres` (`127.0.0.1:5432`), `redis` (`127.0.0.1:6379`), and `api` (`127.0.0.1:8080`, exposing `/actuator/health`, `/actuator/info`, and `ADMIN`-authenticated `/actuator/metrics` and `/actuator/prometheus`), or layer [docker-compose.oci.yml](docker-compose.oci.yml) for small-VM memory caps.
- Promote an `ADMIN` user in PostgreSQL: `UPDATE users SET role = 'ADMIN' WHERE email = 'admin@example.com';`

| Suite | Command | Scope |
|---|---|---|
| Backend | `cd backend && mvn verify` | JUnit 5 + PostgreSQL/Redis Testcontainers |
| Frontend | `cd frontend && npm ci && npm run typecheck && npm run lint && npm test && npm run build` | TypeScript, ESLint, Vitest + MSW, Vite bundle |
| Python Harnesses | `python3 -m unittest discover -s scripts -p "test_*.py" -v` | Benchmark & chaos harness unit tests |

---

## Known Limitations

- **Single PostgreSQL Primary Bottleneck**: Heavy bursts saturate single-primary row locks (`FOR UPDATE SKIP LOCKED`) and log/finalization writes, flattening scaling beyond 2–4 workers on zero-delay jobs.
- **At-Least-Once External Webhooks**: Lease fencing prevents stale DB mutations, but an `HTTP_WEBHOOK` crash after socket send requires downstream receivers to deduplicate via `X-RunWeave-Idempotency-Key`.
- **Single-Host Artifact Volume**: Compose shares a local `artifacts_data` volume between `api` and `worker` rather than S3/object storage.
- **External TLS Termination & Outbox Polling**: Nginx exposes HTTP on `:8080` (`127.0.0.1:3000` on host) expecting an upstream TLS reverse proxy; `OutboxDispatcher` polls PostgreSQL (`250ms` default) instead of `LISTEN/NOTIFY`.

- **Redis Outage Auth Failure Mode**: While PostgreSQL polling (`250ms`) keeps queued/scheduled job execution available and job/schedule creation rate limits fail open during a Redis outage, `AuthController` rate limits (`register`, `login`, `refresh`) fail closed with `503 Service Unavailable`.

---

## Documentation

- [docs/benchmarks.md](docs/benchmarks.md) · [docs/testing/chaos-failure-test.md](docs/testing/chaos-failure-test.md) · [docs/deployment/oci-public-demo.md](docs/deployment/oci-public-demo.md)
- Architecture: [system-architecture.md](docs/architecture/system-architecture.md) · [database-design.md](docs/architecture/database-design.md) · [api-specification.md](docs/architecture/api-specification.md) · [job-lifecycle.md](docs/architecture/job-lifecycle.md) · [technical-decisions.md](docs/architecture/technical-decisions.md)
- E2E Runbooks: [crash-recovery-e2e.md](docs/testing/crash-recovery-e2e.md) · [zombie-worker-fencing-e2e.md](docs/testing/zombie-worker-fencing-e2e.md)
