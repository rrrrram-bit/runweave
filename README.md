
<div align="center">

<img src="https://capsule-render.vercel.app/api?type=waving&color=0:070B18,30:172554,65:1D4ED8,100:06B6D4&height=270&section=header&text=RunWeave&fontSize=82&fontColor=FFFFFF&fontAlignY=37&desc=Distributed%20Job%20Orchestration%20Platform&descSize=19&descAlignY=59&animation=fadeIn" width="100%" alt="RunWeave"/>

<img src="https://readme-typing-svg.demolab.com?font=Outfit&weight=600&size=23&duration=3000&pause=1100&color=38BDF8&center=true&vCenter=true&repeat=true&width=850&height=48&lines=Claim+Safely.;Execute+Concurrently.;Recover+Automatically.;Fence+Out+Stale+Workers.;Build+Systems+That+Survive+Failure." alt="Engineering principles"/>

### Background jobs that survive worker crashes.

A distributed job orchestration platform for scheduling, executing, coordinating, and recovering asynchronous workloads across independent processes.

<br/>

<a href="https://github.com/rrrrram-bit/runweave">
<img src="https://img.shields.io/badge/EXPLORE_RUNWEAVE-1D4ED8?style=for-the-badge&logo=github&logoColor=white" alt="Explore RunWeave"/>
</a>
<a href="docs/architecture/system-architecture.md">
<img src="https://img.shields.io/badge/TECHNICAL_DOCS-0891B2?style=for-the-badge&logo=readthedocs&logoColor=white" alt="Technical docs"/>
</a>
<a href="docs/deployment/oci-public-demo.md">
<img src="https://img.shields.io/badge/DEPLOYMENT_GUIDE-172554?style=for-the-badge&logo=docker&logoColor=white" alt="Deployment guide"/>
</a>

<br/><br/>

<a href="https://github.com/rrrrram-bit/runweave/actions/workflows/ci.yml">
<img src="https://img.shields.io/github/actions/workflow/status/rrrrram-bit/runweave/ci.yml?branch=main&label=CI&logo=githubactions&style=flat-square" alt="CI status"/>
</a>
<img src="https://img.shields.io/badge/Java-21-1D4ED8?style=flat-square&logo=openjdk&logoColor=white" alt="Java 21"/>
<img src="https://img.shields.io/badge/Spring_Boot-3.4-0E7490?style=flat-square&logo=springboot&logoColor=white" alt="Spring Boot"/>
<img src="https://img.shields.io/badge/PostgreSQL-16-0891B2?style=flat-square&logo=postgresql&logoColor=white" alt="PostgreSQL"/>
<img src="https://img.shields.io/badge/Redis-7-172554?style=flat-square&logo=redis&logoColor=white" alt="Redis"/>
<img src="https://img.shields.io/badge/React-18-1D4ED8?style=flat-square&logo=react&logoColor=white" alt="React"/>
<img src="https://img.shields.io/badge/TypeScript-5-0891B2?style=flat-square&logo=typescript&logoColor=white" alt="TypeScript"/>
<img src="https://img.shields.io/badge/Docker-Compose-0E7490?style=flat-square&logo=docker&logoColor=white" alt="Docker Compose"/>

<br/><br/>

<img src="https://img.shields.io/badge/10K-CHAOS%20JOBS-1D4ED8?style=flat-square"/>
<img src="https://img.shields.io/badge/394-BACKEND%20TESTS-0891B2?style=flat-square"/>
<img src="https://img.shields.io/badge/72-FRONTEND%20TESTS-0E7490?style=flat-square"/>
<img src="https://img.shields.io/badge/28-PYTHON%20TESTS-172554?style=flat-square"/>

<br/><br/>

[Overview](#overview) ·
[Features](#core-capabilities) ·
[Architecture](#system-architecture) ·
[Execution](#job-execution-lifecycle) ·
[Benchmarks](#performance-engineering) ·
[Chaos Testing](#chaos-engineering) ·
[Setup](#getting-started) ·
[Documentation](#technical-documentation)

</div>

---

## ◈ Overview

> **Persist the work. Coordinate the workers. Recover from failure.**

RunWeave is a distributed background job orchestration platform built with Java, Spring Boot, PostgreSQL, Redis, and React.

It enables clients to submit asynchronous jobs that can be scheduled, claimed, executed, retried, monitored, and recovered across independent worker processes.

The system is designed around a critical reliability requirement:

**A job should not be lost simply because the process executing it crashes.**

PostgreSQL acts as the authoritative source of job state. Redis provides low-latency worker wake-up notifications, while polling provides a fallback when notifications are lost or Redis becomes unavailable.

Workers claim jobs using transactional database coordination, maintain renewable execution leases, and use fencing epochs to prevent stale workers from modifying state after ownership has changed.

### Engineering objectives

- Durable job submission and lifecycle management.
- Safe concurrent job claiming.
- Distributed worker coordination.
- Crash recovery and automatic retries.
- Protection against stale execution attempts.
- Reliable scheduling and delayed execution.
- Measurable throughput and tail latency.
- Controlled failure testing and recovery verification.

---

## 🌟 Highlights

- Completed 10,000 / 10,000 jobs through 4 worker kills and 2 Redis restarts.
- About 15% higher throughput and 26% lower p99 start latency with 4 workers, against the baseline, on one host.

## 💡 The Problem It Solves

Some work is too slow to finish inside a web request. Running it in a background thread is simple, but the work can vanish if the process crashes. RunWeave saves the job first and runs it later.

| Term | Meaning |
|---|---|
| Lease | Time-limited ownership of a job |
| Fencing epoch | Number that increases on each claim, to reject stale owners |
| Transactional outbox | Event saved in the same transaction as the change |
| Dead-letter queue | Holds jobs that could not be completed |
| At-least-once | Work may repeat after a failure |

---

## ⚡ Core Capabilities

<table>
<tr>
<td width="50%" valign="top">

### Scheduling and orchestration

- Immediate job submission.
- Delayed job execution.
- Recurring cron schedules.
- Priority-based execution.
- Time-zone-aware scheduling.
- Misfire handling.
- Persistent scheduling state.

</td>
<td width="50%" valign="top">

### Distributed execution

- Independent worker processes.
- Worker registration and heartbeats.
- Bounded worker concurrency.
- Atomic PostgreSQL job claiming.
- Renewable execution leases.
- Fencing-token protection.
- Graceful worker shutdown.

</td>
</tr>
<tr>
<td width="50%" valign="top">

### Reliability and recovery

- Transactional outbox.
- Redis Pub/Sub wake-ups.
- Configurable polling fallback.
- Expired lease reclamation.
- Retry backoff.
- Dead-letter queue.
- Dead-letter replay.

</td>
<td width="50%" valign="top">

### Security and access control

- JWT authentication.
- Refresh-token rotation.
- Role-based access control.
- Resource ownership enforcement.
- API rate limiting.
- Trusted proxy validation.
- SSRF protection.
- Restricted DEMO role.

</td>
</tr>
<tr>
<td width="50%" valign="top">

### Reports and artifacts

- CSV generation.
- JSON generation.
- PDF generation.
- SHA-256 artifact checksums.
- Authenticated downloads.
- Artifact retention cleanup.

</td>
<td width="50%" valign="top">

### Monitoring and operations

- Job execution history.
- Execution-level logs.
- Worker fleet monitoring.
- Dashboard metrics.
- Prometheus metrics.
- Outbox inspection.
- Dead-letter inspection.

</td>
</tr>
</table>

### Supported job handlers

| Job type | Responsibility |
|---|---|
| `DATA_SYNC` | Simulated batch data synchronization |
| `REPORT_GENERATION` | Generate CSV, JSON, and PDF reports |
| `HTTP_WEBHOOK` | Deliver HTTP requests to external endpoints |

---

## 🧬 Core Execution Model

RunWeave separates durable state from transient coordination.

| Responsibility | Technology | Purpose |
|---|---|---|
| Job persistence | PostgreSQL | Authoritative job state |
| Job claiming | PostgreSQL | Atomic concurrent claiming |
| Event publication | Transactional outbox | Durable event intent |
| Worker wake-up | Redis Pub/Sub | Low-latency notifications |
| Signal recovery | Polling | Discover work after missed signals |
| Execution ownership | Worker leases | Time-bounded ownership |
| Stale execution protection | Fencing epochs | Reject obsolete attempts |
| Failure handling | Retry and DLQ | Controlled recovery |

> Redis tells workers that work may exist. PostgreSQL decides which worker owns it.

---

## 🔄 Job Execution Lifecycle

```mermaid
flowchart TD
    A["Client submits job"] --> B["Validate request"]
    B --> C["Persist job in PostgreSQL"]
    C --> D["Create outbox event"]
    D --> E["Commit transaction"]

    E --> F["Outbox dispatcher"]
    F --> G["Publish Redis wake-up"]

    G --> H["Worker wakes"]
    G -. Lost signal .-> I["Fallback polling"]

    I --> J["PostgreSQL job claim"]
    H --> J

    J --> K["Acquire lease and fencing epoch"]
    K --> L["Execute handler"]

    L --> M{"Execution outcome"}

    M -->|Success| N["Validate ownership"]
    N --> O["Mark COMPLETED"]

    M -->|Retryable failure| P["Schedule retry"]
    P --> Q["Delayed job promotion"]
    Q --> J

    M -->|Permanent failure or retries exhausted| R["Dead-letter handling"]
    R --> S["DEAD_LETTER"]
```

### Step by step

1. The API checks identity, rate limits and input.
2. The job and its outbox event are committed together.
3. A Redis message wakes idle workers.
4. A worker locks the job and takes a lease.
5. The handler runs while the lease is renewed.
6. The result is saved only if the worker still owns the lease.
7. Failures are retried or moved to the dead-letter queue.

### What happens when a worker crashes?

Consider a job claimed by Worker A.

| Step | Event | System behavior |
|---|---|---|
| 1 | Worker A claims a job | Execution begins with lease epoch 1 |
| 2 | Worker A crashes | Lease eventually expires |
| 3 | Recovery detects expiration | Previous attempt becomes eligible for retry |
| 4 | Worker B claims the job | A newer ownership epoch is established |
| 5 | Worker A attempts to finalize | Stale ownership is rejected |

This is the purpose of fencing: an execution attempt that has lost ownership cannot overwrite state established by a newer owner.

---

## 🏗 System Architecture

RunWeave separates the API, scheduler, workers, persistence layer, and coordination infrastructure.

### Distributed architecture

```mermaid
flowchart TB
    Client["React 18 + TypeScript SPA"] -->|"HTTP / SPA + /api proxy"| Web["Nginx (non-root) :3000 -> :8080"]
    Web -->|"/api/* and /actuator/health"| API["Spring Boot: api"]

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

### Component responsibilities

| Component | Responsibility |
|---|---|
| React + TypeScript | Job management and monitoring interface |
| Nginx | Frontend serving and API reverse proxy |
| Spring Boot API | Authentication, job submission, schedules, REST APIs |
| Scheduler | Outbox dispatch, delayed promotion, recurring schedules, lease recovery |
| Worker processes | Job claiming, execution, lifecycle updates |
| PostgreSQL | Durable jobs, executions, schedules, and ownership state |
| Redis | Worker wake-up and coordination |
| Artifact volume | Generated report and file persistence |

### Important architectural decisions

| Decision | Reason |
|---|---|
| PostgreSQL over Kafka | Durable relational job state and transactional claiming without introducing a separate broker as the source of truth |
| `FOR UPDATE SKIP LOCKED` | Concurrent workers can claim different jobs without waiting on already-locked rows |
| Transactional outbox | Persist job changes and event intent atomically |
| Redis Pub/Sub | Reduce idle-worker wake-up latency |
| Polling fallback | Preserve eventual job discovery if notifications are missed |
| Lease epochs | Reject stale execution ownership |
| At-least-once execution | Allow recovery without claiming exactly-once external side effects |

---

## 🛡 Reliability and Failure Recovery

Reliable background processing requires more than retrying failed jobs. It requires controlling ownership and preserving consistent state during failure.

### Worker lease lifecycle

```text
Worker claims job
       |
       v
Lease established
       |
       v
Periodic lease renewal
       |
       +------ Renewal succeeds
       |              |
       |              v
       |        Continue execution
       |
       +------ Renewal fails
                      |
                      v
              Ownership invalidated
                      |
                      v
              Recovery / reclamation
                      |
                      v
              New execution attempt
```

### Failure scenarios

| Failure scenario | Expected behavior |
|---|---|
| Worker process crashes | Lease expires and job becomes eligible for recovery |
| Redis becomes unavailable | Polling continues to discover jobs |
| Wake-up signal is lost | Fallback polling discovers available work |
| Worker loses lease | Stale execution cannot finalize |
| Handler fails | Retry policy determines next action |
| Retry limit is exhausted | Job enters dead-letter handling |
| Scheduler restarts | Durable database state supports recovery |
| Worker starts while Redis is unavailable | Subscriber retries connection and subscription |

### Delivery semantics

RunWeave provides **at-least-once execution semantics**.

A worker may perform an external side effect and crash before recording success. The system may therefore execute that job again.

Fencing protects RunWeave's database state. It does not automatically make arbitrary external systems exactly-once.

For webhook integrations, downstream systems should deduplicate requests using the supplied `X-RunWeave-Idempotency-Key` mechanism where supported.

---

## 📈 Performance Engineering

RunWeave includes a repeatable benchmarking framework to measure execution throughput and submit-to-start latency.

### Benchmark methodology

| Parameter | Configuration |
|---|---|
| Jobs per run | 1,000 |
| Repetitions per worker setting | 3 |
| Worker configurations | 1, 2, 4 |
| Total jobs per suite | 9,000 |
| Submission concurrency | 16 |
| Priority | `NORMAL` |
| Job type | `DATA_SYNC` |
| Record count | 250 |
| Batch size | 100 |
| Simulated step delay | 0 ms |
| Environment | Single host |

### Execution throughput

<sub>Higher is better · Jobs per second</sub>

| Workers | Baseline | Redis wake-up | Database optimizations |
|---:|---:|---:|---:|
| 1 | 96.26 | 97.36 | **103.17** |
| 2 | 133.59 | 129.00 | **154.14** |
| 4 | 138.19 | 141.26 | **159.21** |

### Submit-to-start latency — p50

<sub>Lower is better · Milliseconds</sub>

| Workers | Baseline | Redis wake-up | Database optimizations |
|---:|---:|---:|---:|
| 1 | 5785.32 | 5226.07 | **4853.83** |
| 2 | 3548.52 | 3545.12 | **2891.64** |
| 4 | 3072.80 | 2762.19 | **2368.31** |

### Submit-to-start latency — p99

<sub>Lower is better · Milliseconds</sub>

| Workers | Baseline | Redis wake-up | Database optimizations |
|---:|---:|---:|---:|
| 1 | 9182.31 | 8119.17 | **7570.14** |
| 2 | 5725.69 | 5632.46 | **4664.76** |
| 4 | 4569.20 | 3848.47 | **3389.90** |

### Measured performance improvement

Optimized configuration compared with baseline:

| Metric | 1 worker | 2 workers | 4 workers |
|---|---:|---:|---:|
| Throughput improvement | +7.18% | +15.38% | +15.22% |
| p50 latency reduction | 16.09% | 18.51% | 22.93% |
| p99 latency reduction | 17.56% | 18.53% | 25.81% |

### Performance interpretation

Database optimization produced the strongest measured throughput improvement.

However, increasing worker concurrency does not produce linear scaling.

- Two workers deliver approximately 1.49× the throughput of one worker in the optimized configuration.
- Four workers deliver approximately 1.54× the throughput of one worker.
- Increasing from two workers to four workers improves throughput by approximately 3.29%.

This demonstrates diminishing returns under the tested workload, with shared PostgreSQL resources and single-host contention likely contributing to the bottleneck.

Redis wake-ups primarily improve worker responsiveness. They should not be represented as a guaranteed throughput multiplier.

### Benchmark limitations

These are controlled engineering measurements, not production-scale performance claims.

- All services and the benchmark driver share one host.
- The workload is a burst of jobs.
- Results are specific to the tested job type and configuration.
- Database optimizations were shipped together, so individual causal contributions cannot be isolated.
- Single-host results do not establish multi-node scalability.

All 9,000 jobs in each reported benchmark suite completed without failures or incomplete jobs.

For full methodology, hardware details, and raw measurements, see [`docs/benchmarks.md`](docs/benchmarks.md).

---

## 💥 Chaos Engineering

RunWeave was tested under worker termination and Redis restart scenarios using an isolated Docker Compose environment.

### Experiment configuration

| Parameter | Result |
|---|---:|
| Jobs submitted | 10,000 |
| Jobs accepted | 10,000 |
| Jobs completed | 10,000 |
| Worker-kill faults | 4 |
| Redis restart faults | 2 |
| Worker count during recovery checks | 4 |

### Experiment results

| Metric | Result |
|---|---:|
| Accepted jobs | 10,000 / 10,000 |
| Completed jobs | 10,000 / 10,000 |
| Lost or incomplete jobs | 0 |
| Dead-letter jobs | 0 |
| Cancelled jobs | 0 |
| Duplicate successful executions | 0 |
| Concurrent database `RUNNING` claims | 0 |
| Non-contiguous attempt histories | 0 |
| Execution interval/lease epoch overlaps | 0 |
| Jobs retried | 156 |
| Timed-out attempts | 174 |

### Fault injection and recovery

- Four worker-kill faults recovered through lease expiry and job reassignment.
- Redis was restarted twice.
- Worker Pub/Sub subscriptions recovered to `4/4`.
- Jobs with expired leases were reclaimed and retried.
- Stale ownership was rejected using fencing epochs.

### Side-effect verification scope

The 10,000-job chaos workload used simulated `DATA_SYNC` jobs. Therefore, the experiment did not directly measure duplicate external business side effects.

Webhook idempotency was verified separately using an integration test that exercised HTTP delivery across attempts with different lease epochs and confirmed a single downstream side-effect record using the idempotency key.

Zero duplicate successful execution records in the chaos experiment is not the same as proving zero duplicate external side effects.

Detailed fault timings, recovery intervals, anomaly explanations, and experiment evidence are available in [`docs/testing/chaos-failure-test.md`](docs/testing/chaos-failure-test.md).

---

## 🔐 Security and Restricted Demo Mode

RunWeave includes a restricted `DEMO` role intended for controlled demonstrations.

### Demo guardrails

| Control | Restriction |
|---|---|
| Admin APIs | Blocked |
| Actuator endpoints | Restricted |
| Webhook jobs | Blocked |
| Job submission rate | 15 per 60 seconds |
| Schedule creation rate | 5 per 60 seconds |
| Payload size | 32 KiB |
| Data sync records | Maximum 1,000 |
| Data sync delay | Maximum 500 ms |
| Report sections | Maximum 10 |
| Report rows | Maximum 100 |
| Report characters | Maximum 25,000 |
| Job timeout | Maximum 60 seconds |
| Maximum retries | 2 |
| Delayed job delay | Maximum 3,600 seconds |
| Active schedules | Maximum 3 |
| Cron interval | Minimum 60 seconds |

Restrictions are enforced by the backend, not just the frontend.

Demo account provisioning is disabled by default and requires configured credentials when enabled.

### Automatic cleanup

Demo data is subject to scheduled retention cleanup.

Cleanup targets eligible terminal demo jobs, executions, logs, dead-letter entries, artifacts, and stale schedules while preserving active jobs and non-demo user data.

### Deployment considerations

The OCI deployment guide is available at [`docs/deployment/oci-public-demo.md`](docs/deployment/oci-public-demo.md).

Important deployment considerations:

- Configure exact trusted proxy CIDRs for the intended network topology.
- Deploy behind HTTPS termination.
- Store secrets outside Git.
- Public self-registration is currently enabled.
- Visitors sharing a single DEMO account share its job quota and demo data visibility.

No live OCI deployment is claimed.

---

## 🛠 Technology Stack

<div align="center">

### Backend

<img src="https://skillicons.dev/icons?i=java,spring&theme=dark" alt="Java and Spring"/>

### Data and coordination

<img src="https://skillicons.dev/icons?i=postgres,redis&theme=dark" alt="PostgreSQL and Redis"/>

### Frontend

<img src="https://skillicons.dev/icons?i=react,ts,vite&theme=dark" alt="React TypeScript Vite"/>

### Infrastructure and tooling

<img src="https://skillicons.dev/icons?i=docker,git,github,python&theme=dark" alt="Docker Git GitHub Python"/>

</div>

| Layer | Technologies |
|---|---|
| Backend | Java 21, Spring Boot 3.4, Spring Security |
| Database | PostgreSQL 16 |
| Coordination | Redis 7 |
| Frontend | React 18, TypeScript, Vite |
| API | REST |
| Infrastructure | Docker Compose, Nginx |
| Backend testing | JUnit 5, Mockito, Testcontainers |
| Frontend testing | Vitest, Testing Library, MSW |
| Automation | Maven, npm, GitHub Actions |
| Reporting | CSV, JSON, PDF |

---

## 🧪 Testing and Quality Assurance

RunWeave uses automated tests across backend services, integration boundaries, frontend behavior, and Python reliability utilities.

### Latest reported verification

<table>
<tr>
<td width="33%" align="center">

### 394

**Backend tests**

<sub>Passed</sub>

</td>
<td width="33%" align="center">

### 72

**Frontend tests**

<sub>Passed</sub>

</td>
<td width="33%" align="center">

### 28

**Python tests**

<sub>Passed</sub>

</td>
</tr>
</table>

| Validation | Result |
|---|---|
| Backend Maven verification | 394 passed, 0 failures |
| Frontend TypeScript | Passed |
| Frontend ESLint | 0 errors |
| Frontend Vitest | 72 passed |
| Frontend production build | Passed |
| Python test suite | 28 passed |
| Docker Compose configurations | 4 validated |
| Nginx configurations | Both proxy modes validated |
| Git diff hygiene | Passed |
| GitHub Actions | All 3 jobs passed |

### CI pipeline

The GitHub Actions workflow verifies:

1. Backend tests.
2. Frontend verification.
3. Docker Compose configuration.

[View RunWeave GitHub Actions](https://github.com/rrrrram-bit/runweave/actions).

### Reliability scenarios covered

- Concurrent PostgreSQL job claiming.
- Transactional outbox dispatch and recovery.
- Worker lease reclamation.
- Fencing and stale-worker protection.
- Redis wake-up resilience.
- Worker shutdown and deferred cleanup.
- Webhook execution and idempotency behavior.
- Worker termination and Redis restart chaos scenarios.

---

## 🗂 Repository Structure

```text
backend/    API, scheduler and worker code
frontend/   React dashboard
scripts/    Benchmark and failure-test scripts
docs/       Design, testing, deployment and benchmarks
```

---

## 🚀 Getting Started

### Prerequisites

- **Docker-only runtime**: Docker Engine and Docker Compose v2 (multi-stage builds compile the Java 21 backend and React frontend inside containers; no host JDK, Maven, Node.js, PostgreSQL, or Redis required).
- **Local development and test suites**: Java 21, Apache Maven 3.9+, Docker (Testcontainers) for backend tests; Node.js 26.x (`>=26.0.0 <27.0.0`) and `npm` for frontend checks; Python 3 for `scripts/`.

### 1. Clone the repository

```bash
git clone https://github.com/rrrrram-bit/runweave.git
cd runweave
```

### 2. Configure environment variables

**Linux / WSL**

```bash
cp .env.example .env
```

**Windows PowerShell**

```powershell
Copy-Item .env.example .env
```

Populate distinct random secrets in `.env` (`POSTGRES_PASSWORD`, `REDIS_PASSWORD`, `RUNWEAVE_JWT_SECRET`).

Never commit real credentials or secrets.

### 3. Start the application

```bash
docker compose up --build -d
```

- Layer [docker-compose.dev.yml](docker-compose.dev.yml) (`docker compose -f docker-compose.yml -f docker-compose.dev.yml up --build -d`) to publish loopback ports for PostgreSQL (`127.0.0.1:5432`), Redis (`127.0.0.1:6379`), and API (`127.0.0.1:8080`, exposing `/actuator/health`, `/actuator/info`, and `ADMIN`-authenticated `/actuator/metrics` and `/actuator/prometheus`).
- Layer [docker-compose.oci.yml](docker-compose.oci.yml) (`docker compose -f docker-compose.yml -f docker-compose.oci.yml up --build -d`) for small-VM memory caps.
- Promote an `ADMIN` user in PostgreSQL if needed: `UPDATE users SET role = 'ADMIN' WHERE email = 'admin@example.com';`

Check service status:

```bash
docker compose ps
```

Inspect logs:

```bash
docker compose logs -f
```

### 4. Verify backend health

```bash
curl -fsS http://127.0.0.1:3000/healthz
curl -fsS http://127.0.0.1:3000/actuator/health
```

Default `docker-compose.yml` publishes only `web` at `127.0.0.1:3000` (not API port `8080`), where Nginx serves `/healthz` (`ok`) and proxies the exact `/actuator/health` path to the API (`404` on other `/actuator/*` paths); `postgres`, `redis`, `api`, `scheduler`, and `worker` stay internal.

Open `http://127.0.0.1:3000` in your browser.

### 5. Run backend tests

```bash
cd backend
mvn verify
```

### 6. Run the frontend locally

```bash
cd frontend
npm ci
npm run dev
```

### 7. Verify frontend

```bash
npm run typecheck
npm run lint
npm test
npm run build
```

### 8. Run Python tests

From the repository root:

```bash
python3 -m unittest discover -s scripts -p "test_*.py" -v
```

### 9. Stop the application

```bash
docker compose down
```

This stops containers without deleting named volumes.

See [`.env.example`](.env.example) and [`docker-compose.yml`](docker-compose.yml) for environment configuration.

---

## 🔌 Main API Endpoints

| Method | Endpoint | Purpose |
|---|---|---|
| `POST` | `/api/v1/auth/login` | Authenticate a user |
| `POST` | `/api/v1/jobs` | Submit a job |
| `GET` | `/api/v1/jobs` | List jobs |
| `GET` | `/api/v1/jobs/{jobId}` | Retrieve job details |
| `GET` | `/api/v1/jobs/{jobId}/executions` | Retrieve execution history |
| `POST` | `/api/v1/schedules` | Create a schedule |
| `GET` | `/api/v1/jobs/{jobId}/artifacts` | List generated artifacts |
| `POST` | `/api/v1/dlq/{dlqId}/replay` | Replay a dead-letter job |

For complete request and response contracts, see [`docs/architecture/api-specification.md`](docs/architecture/api-specification.md).

---

## 📚 Technical Documentation

| Document | Description |
|---|---|
| [System Architecture](docs/architecture/system-architecture.md) | Overall architecture and service boundaries |
| [Database Design](docs/architecture/database-design.md) | Schema and persistence design |
| [API Specification](docs/architecture/api-specification.md) | API contracts |
| [Job Lifecycle](docs/architecture/job-lifecycle.md) | Job states and transitions |
| [Technical Decisions](docs/architecture/technical-decisions.md) | Architectural trade-offs |
| [Benchmark Results](docs/benchmarks.md) | Benchmark methodology and raw results |
| [Chaos Testing](docs/testing/chaos-failure-test.md) | Failure injection and recovery evidence |
| [OCI Deployment](docs/deployment/oci-public-demo.md) | Restricted demo deployment instructions |

---

## ⚖️ Design Decisions and Limitations

### Why PostgreSQL instead of Kafka as the job queue?

RunWeave needs durable job state, transactional claiming, ownership management, retry metadata, and execution history.

PostgreSQL provides the transactional primitives required for these operations. Using it as the authoritative source avoids introducing a separate message broker as a second source of job state.

Redis is used for low-latency wake-up notifications, not as the authoritative job store.

### Why at-least-once execution?

A worker can perform an external side effect and crash before committing its success state.

The system must allow recovery and retry, which means a job can execute more than once.

Fencing protects database ownership and state transitions, while external systems need their own idempotency mechanisms.

### Why simulated data synchronization?

The `DATA_SYNC` handler provides a controlled, repeatable workload for testing execution throughput, worker concurrency, database contention, retries, and recovery.

It is a benchmark workload, not a production integration with a real third-party data provider.

### Known limitations

1. **At-least-once execution:** A handler can execute more than once after failure.
2. **External idempotency:** Fencing does not guarantee exactly-once external side effects.
3. **Single PostgreSQL primary:** Database resources can become the scaling bottleneck.
4. **Local artifact storage:** Multi-host deployment requires shared or object-based storage.
5. **Single-host benchmarks:** Measurements do not establish multi-node production scalability.
6. **Shared demo account:** Concurrent demo visitors share data and quotas.
7. **Open registration:** Public self-registration remains enabled and requires operational abuse controls.
8. **Deployment:** OCI deployment has not been performed; HTTPS, network restrictions, and secrets require deployment-specific configuration.
9. **Tracing:** Distributed OpenTelemetry tracing is not currently included.
10. **Redis outage behavior:** PostgreSQL fallback polling at 250ms keeps queued and scheduled job execution available and job/schedule creation rate limits fail open during Redis outages, whereas `AuthController` `register`, `login`, and `refresh` rate limits fail closed with HTTP 503.

---

## 🤝 Feedback and Contributions

Technical feedback, reproducible bug reports, and architectural suggestions are welcome.

When opening an issue, include:

- A clear description of the problem.
- Steps to reproduce it.
- Expected and observed behavior.
- Relevant sanitized logs.
- Environment details.

Never include credentials, access tokens, or sensitive user data.

<div align="center">

<a href="https://github.com/rrrrram-bit/runweave/issues/new">
<img src="https://img.shields.io/badge/REPORT_A_BUG-1D4ED8?style=for-the-badge&logo=github&logoColor=white" alt="Report a bug"/>
</a>
<a href="https://github.com/rrrrram-bit/runweave/issues">
<img src="https://img.shields.io/badge/SUGGEST_AN_IMPROVEMENT-172554?style=for-the-badge&logo=github&logoColor=white" alt="Suggest an improvement"/>
</a>

</div>

---

<div align="center">

<img src="https://readme-typing-svg.demolab.com?font=Outfit&weight=700&size=28&duration=3500&pause=1400&color=38BDF8&center=true&vCenter=true&repeat=true&width=850&height=55&lines=CLAIM+SAFELY.;EXECUTE+CONCURRENTLY.;RECOVER+AUTOMATICALLY.;ENGINEERED+FOR+FAILURE." alt="RunWeave engineering philosophy"/>

### RUNWEAVE

**Distributed Execution. Engineered for Reliability.**

*Persist the work. Coordinate the workers. Recover from failure.*

<br/>

[Source Code](https://github.com/rrrrram-bit/runweave) ·
[Technical Documentation](docs/architecture/system-architecture.md) ·
[GitHub Actions](https://github.com/rrrrram-bit/runweave/actions)

<br/>

<sub>Designed and engineered by Ram.</sub>

<img src="https://capsule-render.vercel.app/api?type=waving&color=0:070B18,30:172554,65:1D4ED8,100:06B6D4&height=130&section=footer" width="100%" alt="RunWeave footer"/>

</div>
