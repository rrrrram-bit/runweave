<!-- ============================================================ -->
<!--                                                              -->
<!--                    RUNWEAVE | BLUE EDITION                   -->
<!--              Distributed Execution Infrastructure            -->
<!--                                                              -->
<!-- ============================================================ -->

<div align="center">

<img src="https://capsule-render.vercel.app/api?type=waving&color=0:070B18,30:172554,65:1D4ED8,100:06B6D4&height=270&section=header&text=RunWeave&fontSize=82&fontColor=FFFFFF&fontAlignY=37&desc=Distributed%20Job%20Orchestration%20Platform&descSize=19&descAlignY=59&animation=fadeIn" width="100%" alt="RunWeave — Distributed Job Orchestration"/>

<img src="https://readme-typing-svg.demolab.com?font=Outfit&weight=600&size=23&duration=3000&pause=1100&color=38BDF8&center=true&vCenter=true&repeat=true&width=850&height=48&lines=Claim+Safely.;Execute+Concurrently.;Recover+Automatically.;Fence+Out+Stale+Workers.;Build+Systems+That+Survive+Failure." alt="RunWeave Engineering Principles"/>

<br/>

### Background jobs that survive worker crashes.

A distributed job orchestration platform for scheduling, executing, coordinating, and recovering asynchronous workloads across independent processes.

<br/>

<a href="https://github.com/rrrrram-bit/runweave">
<img src="https://img.shields.io/badge/EXPLORE_RUNWEAVE-1D4ED8?style=for-the-badge&logo=github&logoColor=white" alt="Explore RunWeave"/>
</a>
<a href="https://github.com/rrrrram-bit/runweave/issues">
<img src="https://img.shields.io/badge/REPORT_AN_ISSUE-172554?style=for-the-badge&logo=github&logoColor=white" alt="Report an Issue"/>
</a>
<a href="https://github.com/rrrrram-bit/runweave/tree/main/docs">
<img src="https://img.shields.io/badge/TECHNICAL_DOCS-0891B2?style=for-the-badge&logo=readthedocs&logoColor=white" alt="Technical Documentation"/>
</a>

<br/><br/>

<img src="https://github.com/rrrrram-bit/runweave/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI Status"/>
<img src="https://img.shields.io/badge/Java-21-1D4ED8?style=flat-square&logo=openjdk&logoColor=white" alt="Java 21"/>
<img src="https://img.shields.io/badge/Spring_Boot-3.4-1D4ED8?style=flat-square&logo=springboot&logoColor=white" alt="Spring Boot"/>
<img src="https://img.shields.io/badge/PostgreSQL-16-0E7490?style=flat-square&logo=postgresql&logoColor=white" alt="PostgreSQL"/>
<img src="https://img.shields.io/badge/Redis-7-0891B2?style=flat-square&logo=redis&logoColor=white" alt="Redis"/>
<img src="https://img.shields.io/badge/React-18-172554?style=flat-square&logo=react&logoColor=61DAFB" alt="React"/>
<img src="https://img.shields.io/badge/TypeScript-Blue-1D4ED8?style=flat-square&logo=typescript&logoColor=white" alt="TypeScript"/>
<img src="https://img.shields.io/badge/Docker-Compose-0E7490?style=flat-square&logo=docker&logoColor=white" alt="Docker Compose"/>

<br/>

<img src="https://img.shields.io/github/stars/rrrrram-bit/runweave?style=flat-square&color=1D4ED8&logo=github" alt="Stars"/>
<img src="https://img.shields.io/github/forks/rrrrram-bit/runweave?style=flat-square&color=0891B2" alt="Forks"/>
<img src="https://img.shields.io/github/last-commit/rrrrram-bit/runweave?style=flat-square&color=0E7490" alt="Last Commit"/>
<img src="https://img.shields.io/github/repo-size/rrrrram-bit/runweave?style=flat-square&color=172554" alt="Repository Size"/>

<br/><br/>

<img src="https://img.shields.io/badge/DOMAIN-Distributed%20Systems-172554?style=flat-square" alt="Distributed Systems"/>
<img src="https://img.shields.io/badge/EXECUTION-Concurrent%20Workers-1D4ED8?style=flat-square" alt="Concurrent Workers"/>
<img src="https://img.shields.io/badge/CONSISTENCY-Transactional%20Outbox-0E7490?style=flat-square" alt="Transactional Outbox"/>
<img src="https://img.shields.io/badge/RECOVERY-Fenced%20Leases-0891B2?style=flat-square" alt="Fenced Leases"/>
<img src="https://img.shields.io/badge/DESIGN-PostgreSQL%20First-172554?style=flat-square" alt="PostgreSQL First"/>

<br/><br/>

[Overview](#overview) ·
[Features](#core-capabilities) ·
[Execution](#how-it-works) ·
[Architecture](#system-architecture) ·
[Benchmarks](#performance-engineering) ·
[Setup](#getting-started) ·
[Documentation](#documentation)

</div>

---

<a id="overview"></a>

## ◈ Overview

> **A job should not be lost because the process executing it disappeared.**

RunWeave is a distributed background job orchestration platform built around one central engineering principle:

**Persist work first. Coordinate workers second. Recover when execution fails.**

It manages asynchronous workloads across independent API, scheduler, and worker processes. Jobs are persisted in PostgreSQL, claimed through transactional concurrency control, and executed by workers that maintain renewable leases.

Redis provides low-latency worker wake-up signals, while PostgreSQL remains the authoritative source of job state.

This separation allows RunWeave to continue discovering work even when Redis becomes unavailable or a notification is missed.

### The execution philosophy

<table>
<tr>
<td width="33%" align="center">

### 01

**CLAIM**

Workers atomically acquire available jobs without competing for the same database row.

</td>
<td width="33%" align="center">

### 02

**EXECUTE**

Workers maintain renewable leases and use fencing to protect execution ownership.

</td>
<td width="33%" align="center">

### 03

**RECOVER**

Expired work is reclaimed, retried, or moved to the dead-letter queue.

</td>
</tr>
</table>

### Engineering challenges addressed

- Concurrent workers competing for the same workload.
- Worker crashes during active execution.
- Stale workers attempting to finalize previously owned jobs.
- Database and message-broker consistency.
- Lost wake-up signals and delayed job discovery.
- Retry management and failure recovery.
- Execution latency and database contention.
- Operational visibility across a worker fleet.

---

<a id="core-capabilities"></a>

## ⚡ Core Capabilities

<table>
<tr>
<td width="50%" valign="top">

### ◈ Scheduling & Orchestration

- Immediate job submission.
- Delayed job execution.
- Recurring cron schedules.
- Priority-based job execution.
- Time-zone-aware scheduling.
- Misfire handling policies.
- Persistent job lifecycle.

</td>
<td width="50%" valign="top">

### ◈ Distributed Execution

- Independent worker processes.
- Worker registration and heartbeats.
- Bounded worker concurrency.
- Atomic PostgreSQL job claiming.
- Renewable worker leases.
- Fencing-token protection.
- Graceful worker shutdown.

</td>
</tr>
<tr>
<td width="50%" valign="top">

### ◈ Reliability & Recovery

- Transactional outbox.
- Redis Pub/Sub wake-ups.
- Polling fallback.
- Expired lease reclamation.
- Exponential retry backoff.
- Dead-letter queue.
- Dead-letter replay.

</td>
<td width="50%" valign="top">

### ◈ Security & Access Control

- JWT authentication.
- Refresh-token rotation.
- Role-based access control.
- Resource ownership enforcement.
- Rate limiting.
- Secret redaction.
- SSRF protection for webhook execution.

</td>
</tr>
<tr>
<td width="50%" valign="top">

### ◈ Reports & Artifacts

- CSV report generation.
- JSON report generation.
- PDF report generation.
- SHA-256 artifact checksums.
- Authenticated artifact downloads.
- Artifact retention cleanup.

</td>
<td width="50%" valign="top">

### ◈ Observability & Operations

- Execution history.
- Job-level logs.
- Worker fleet monitoring.
- Dashboard metrics.
- Prometheus metrics.
- Outbox failure inspection.
- Dead-letter inspection.

</td>
</tr>
</table>

### Supported job handlers

| Job Type | Responsibility |
|:---|:---|
| `REPORT_GENERATION` | Generate CSV, JSON, and PDF reports |
| `HTTP_WEBHOOK` | Deliver requests to external HTTP endpoints |
| `DATA_SYNC` | Execute simulated batch synchronization workloads |

---

## 🧬 The Core Execution Model

RunWeave separates durable state from transient coordination.

| Responsibility | Technology | Purpose |
|:---|:---|:---|
| Job persistence | PostgreSQL | Authoritative job state |
| Job claiming | PostgreSQL | Atomic concurrent claiming |
| Event publication | Transactional outbox | Durable event intent |
| Worker wake-up | Redis Pub/Sub | Low-latency notification |
| Signal recovery | Polling | Discover work after missed signals |
| Execution ownership | Worker leases | Time-bounded ownership |
| Stale execution protection | Fencing epochs | Reject obsolete execution results |
| Failure handling | Retry and DLQ | Controlled recovery |

> Redis tells workers that work may exist. PostgreSQL decides which worker owns it.

---

<a id="how-it-works"></a>

## 🔄 How It Works

### Job execution lifecycle

```mermaid
flowchart TD
    A["Job submitted through API"] --> B["Validate and persist job"]
    B --> C["Create transactional outbox event"]
    C --> D["Commit PostgreSQL transaction"]

    D --> E["Publish best-effort Redis wake-up"]
    E --> F["Worker wakes or polling detects work"]

    F --> G["Atomic PostgreSQL job claim"]
    G --> H["Acquire execution lease and fencing epoch"]
    H --> I["Execute job handler"]

    I --> J{"Execution outcome"}

    J -->|Success| K["Validate ownership and finalize"]
    J -->|Retryable failure| L["Schedule retry with backoff"]
    J -->|Permanent failure| M["Dead-letter handling"]

    L --> N["Delayed-job promotion"]
    N --> F

    K --> O["COMPLETED"]
    M --> P["DEAD_LETTER"]

    classDef input fill:#172554,stroke:#38BDF8,color:#FFFFFF
    classDef process fill:#1D4ED8,stroke:#60A5FA,color:#FFFFFF
    classDef decision fill:#27272A,stroke:#38BDF8,color:#FFFFFF
    classDef success fill:#14532D,stroke:#4ADE80,color:#FFFFFF
    classDef failure fill:#7F1D1D,stroke:#FCA5A5,color:#FFFFFF

    class A,B,C,D input
    class E,F,G,H,I process
    class J decision
    class K,O success
    class L,M,N,P failure
```

### What happens when a worker crashes?

Consider a job claimed by Worker A.

| Step | Event | System Behavior |
|:---:|:---|:---|
| 1 | Worker A claims a job | Execution begins with lease epoch 1 |
| 2 | Worker A stops responding | Its lease eventually expires |
| 3 | Recovery detects expiration | The previous execution is timed out and eligible for retry |
| 4 | Worker B claims the job | A newer ownership epoch is established |
| 5 | Worker A attempts to finalize | Its stale ownership is rejected |

This is the purpose of fencing: a worker that has lost ownership cannot overwrite the state established by a newer owner.

---

<a id="system-architecture"></a>

## 🏗 System Architecture

RunWeave separates the application API, scheduling engine, execution workers, persistence layer, and coordination infrastructure.

### Distributed system overview

```mermaid
flowchart TB
    USER["Client / Browser"]

    subgraph PRESENTATION["PRESENTATION"]
        UI["React + TypeScript"]
        NG["Nginx"]
        UI --> NG
    end

    subgraph APPLICATION["APPLICATION SERVICES"]
        API["Spring Boot API"]
        AUTH["Authentication & Authorization"]
        JOB["Job Management"]
        SCHEDULE["Schedule Management"]

        API --> AUTH
        API --> JOB
        API --> SCHEDULE
    end

    subgraph EXECUTION["EXECUTION SERVICES"]
        SCH["Scheduler"]
        W1["Worker 1"]
        W2["Worker 2"]
        WN["Worker N"]
    end

    subgraph DATABASE["DURABLE DATA"]
        PG[("PostgreSQL")]
        OUTBOX["Transactional Outbox"]
        EXEC["Execution Records"]
        ART["Artifact Volume"]

        PG --- OUTBOX
        PG --- EXEC
    end

    subgraph COORDINATION["COORDINATION"]
        REDIS[("Redis")]
        SIGNAL["Pub/Sub Wake-up"]
    end

    USER --> UI
    NG --> API

    JOB --> PG
    SCHEDULE --> PG
    SCH --> PG

    OUTBOX --> SCH
    SCH -.-> REDIS

    REDIS -.-> W1
    REDIS -.-> W2
    REDIS -.-> WN

    W1 --> PG
    W2 --> PG
    WN --> PG

    W1 --> ART
    W2 --> ART
    WN --> ART

    PG --> W1
    PG --> W2
    PG --> WN

    REDIS --- SIGNAL

    classDef presentation fill:#172554,stroke:#38BDF8,color:#FFFFFF
    classDef application fill:#1D4ED8,stroke:#60A5FA,color:#FFFFFF
    classDef execution fill:#0E7490,stroke:#67E8F9,color:#FFFFFF
    classDef database fill:#18181B,stroke:#A1A1AA,color:#FFFFFF
    classDef coordination fill:#164E63,stroke:#22D3EE,color:#FFFFFF

    class USER,UI,NG presentation
    class API,AUTH,JOB,SCHEDULE application
    class SCH,W1,W2,WN execution
    class PG,OUTBOX,EXEC,ART database
    class REDIS,SIGNAL coordination
```

### Component responsibilities

| Component | Responsibility |
|:---|:---|
| React + TypeScript | Job management and monitoring interface |
| Nginx | Frontend serving and API reverse proxy |
| Spring Boot API | Authentication, job submission, schedules, and REST APIs |
| Scheduler | Outbox dispatch, delayed promotion, recurring schedules, and lease recovery |
| Worker processes | Job claiming, execution, and lifecycle updates |
| PostgreSQL | Durable job state, execution history, and scheduling data |
| Redis | Worker wake-up and supporting coordination |
| Artifact volume | Generated report and file persistence |

### Critical design decisions

| Decision | Engineering rationale |
|:---|:---|
| `FOR UPDATE SKIP LOCKED` | Concurrent workers skip rows already locked by another transaction |
| `lease_epoch` and `lease_token` | Protect against stale execution ownership |
| Transactional outbox | Persist job creation and event publication intent atomically |
| Redis Pub/Sub | Reduce idle-worker wake-up latency |
| Polling fallback | Preserve eventual job discovery when notifications are lost |
| PostgreSQL-authoritative state | Avoid depending on volatile broker state for job correctness |
| At-least-once execution | Make recovery possible without falsely promising exactly-once external side effects |

---

## 🛡 Failure Handling & Reliability

Reliable background processing is not simply about starting a job. It is about maintaining correct ownership and state when execution does not go as planned.

### Worker ownership

A worker's lease is time-bounded and periodically renewed.

```text
Worker A claims job
       |
       v
Lease established
       |
       v
Periodic renewal
       |
       +------ Renewal succeeds
       |              |
       |              v
       |        Continue execution
       |
       +------ Renewal fails
                      |
                      v
              Ownership becomes invalid
                      |
                      v
              Recovery / reclamation
```

### Recovery behavior

| Failure scenario | Expected behavior |
|:---|:---|
| Worker process crashes | Lease expires and work becomes eligible for recovery |
| Redis becomes unavailable | Polling continues to discover jobs |
| Wake-up signal is missed | Fallback polling discovers available work |
| Worker loses lease | Stale execution cannot finalize successfully |
| Job handler fails | Retry policy determines the next action |
| Retry limit is exhausted | Job enters dead-letter handling |
| Scheduler process restarts | Durable database state supports recovery |

### Delivery semantics

RunWeave provides at-least-once execution semantics.

A worker may perform an external side effect and crash before recording success. Recovery can then execute the job again.

Fencing protects RunWeave's database state. It does not automatically make arbitrary external systems exactly-once.

Webhook receivers should deduplicate requests using the supplied `X-RunWeave-Idempotency-Key` mechanism where supported.

---

<a id="performance-engineering"></a>

## 📈 Performance Engineering

RunWeave includes a repeatable benchmark framework to measure job submission throughput, execution throughput, and submit-to-start latency.

### Benchmark environment

| Parameter | Configuration |
|:---|:---|
| Processor | AMD Ryzen 7 7730U |
| Memory | 7.5 GiB |
| Jobs per run | 1,000 |
| Repetitions per worker setting | 3 |
| Worker configurations | 1, 2, 4 |
| Total jobs per suite | 9,000 |
| Workload | `DATA_SYNC` benchmark workload |
| Environment | Single host |

### Execution throughput

<text align="center">Higher is better · Jobs per second</text>

| Workers | Baseline | Redis Wake-up | Database Optimizations |
|---:|---:|---:|---:|
| 1 | 96.26 | 97.36 | **103.17** |
| 2 | 133.59 | 129.00 | **154.14** |
| 4 | 138.19 | 141.26 | **159.21** |

### p99 submit-to-start latency

<text align="center">Lower is better · Milliseconds</text>

| Workers | Baseline | Redis Wake-up | Database Optimizations |
|---:|---:|---:|---:|
| 1 | 9182.31 | 8119.17 | **7570.14** |
| 2 | 5725.69 | 5632.46 | **4664.76** |
| 4 | 4569.20 | 3848.47 | **3389.90** |

### Measured improvements

<div align="center">

<table>
<tr>
<td width="33%" align="center">

### +15.38%

**Execution throughput**

<sub>Two workers vs baseline</sub>

</td>
<td width="33%" align="center">

### +15.22%

**Execution throughput**

<sub>Four workers vs baseline</sub>

</td>
<td width="33%" align="center">

### -25.81%

**p99 latency**

<sub>Four workers vs baseline</sub>

</td>
</tr>
</table>

</div>

### Performance interpretation

The results show that database execution optimizations produced the strongest measured improvement.

However, increasing concurrency does not produce linear scaling:

- Two workers deliver approximately 1.49× the execution throughput of one worker in the optimized configuration.
- Four workers deliver approximately 1.54× the throughput of one worker.
- Increasing from two workers to four workers improves throughput by only 3.29%.

This indicates diminishing returns under the tested workload, with shared PostgreSQL resources and single-host contention likely contributing to the bottleneck.

Redis wake-ups primarily improve worker responsiveness. They should not be represented as a guaranteed throughput multiplier.

### Benchmark transparency

These results are controlled engineering measurements, not production-scale claims.

- All application services and the benchmark driver share one host.
- The workload is a saturated burst of jobs.
- Initial cold/JIT warm-up affects the first repetition.
- Worker configurations were tested in a fixed order.
- The three database optimizations were shipped together, so individual causal contributions cannot be isolated.

All 9,000 jobs in each reported benchmark suite completed, with zero failures, incomplete jobs, or timeouts.

For full methodology and raw results, see [`docs/benchmarks.md`](docs/benchmarks.md).

---

<a id="technology-stack"></a>

## 🛠 Technology Stack

<div align="center">

### Backend Engineering

<img src="https://skillicons.dev/icons?i=java,spring&theme=dark" alt="Java and Spring"/>

<br/>

<img src="https://img.shields.io/badge/Java-21-1D4ED8?style=for-the-badge&logo=openjdk&logoColor=white" alt="Java 21"/>
<img src="https://img.shields.io/badge/Spring_Boot-3.4-0E7490?style=for-the-badge&logo=springboot&logoColor=white" alt="Spring Boot"/>

### Data & Coordination

<img src="https://skillicons.dev/icons?i=postgres,redis&theme=dark" alt="PostgreSQL and Redis"/>

### Frontend Engineering

<img src="https://skillicons.dev/icons?i=react,ts,vite&theme=dark" alt="React TypeScript Vite"/>

### Infrastructure & Tooling

<img src="https://skillicons.dev/icons?i=docker,git,github,python&theme=dark" alt="Docker Git Python"/>

</div>

| Layer | Technologies |
|:---|:---|
| Backend | Java 21, Spring Boot 3.4, Spring Security, JPA |
| Database | PostgreSQL 16 |
| Coordination | Redis 7 |
| Frontend | React 18, TypeScript, Vite, Tailwind CSS, TanStack Query |
| Infrastructure | Docker Compose, Nginx |
| Testing | JUnit 5, Mockito, Testcontainers, Vitest, Testing Library, MSW |
| Build & Automation | Maven, npm, GitHub Actions |
| Reporting | PDFBox, CSV, JSON |

---

## 🧪 Testing & Quality Assurance

RunWeave uses automated tests across backend services, integration boundaries, frontend behavior, and benchmark utilities.

### Previously reported validation

<table>
<tr>
<td width="33%" align="center">

### 360

**Backend Tests**

<sub>Passed</sub>

</td>
<td width="33%" align="center">

### 71

**Frontend Tests**

<sub>Passed</sub>

</td>
<td width="33%" align="center">

### 22

**Python Tests**

<sub>Passed</sub>

</td>
</tr>
</table>

| Validation | Reported result |
|:---|:---|
| Backend `mvn verify` | 360 tests passed, 0 failures, 0 errors, 0 skipped |
| Frontend typecheck | Passed |
| Frontend lint | 0 errors, 4 pre-existing warnings |
| Frontend tests | 71 passed |
| Frontend production build | Passed |
| Python syntax compilation | Passed |
| Python tests | 22 passed |
| Docker Compose configuration | Passed |
| Git whitespace validation | Passed |

These are previously reported local validation results, not a claim that every check has just been rerun.

### Reliability scenarios covered

- Concurrent PostgreSQL job claiming.
- Transactional outbox dispatch and recovery.
- Worker lease reclamation.
- Fencing and stale-worker protection.
- Redis wake-up resilience.
- Worker shutdown and deferred cleanup.
- Webhook execution and idempotency-related behavior.

**Large-scale chaos validation:** The 10,000-job worker-kill and Redis-restart experiment remains pending. No successful live chaos-test result is claimed.

---

<a id="getting-started"></a>

## 🚀 Getting Started

### Prerequisites

- Java 21
- Maven
- Docker Engine
- Docker Compose v2
- Node.js and npm

### 01 — Clone the repository

```bash
git clone https://github.com/rrrrram-bit/runweave.git
cd runweave
```

### 02 — Configure environment variables

**Linux / WSL**

```bash
cp .env.example .env
```

**Windows PowerShell**

```powershell
Copy-Item .env.example .env
```

Configure the required database passwords and JWT secret.

Never commit real credentials or secrets.

### 03 — Start the services

```bash
docker compose up --build -d
```

Inspect service status:

```bash
docker compose ps
```

Inspect application logs:

```bash
docker compose logs -f
```

### 04 — Verify application health

```bash
curl http://localhost:8080/actuator/health
```

Open the configured frontend port in your browser.

### 05 — Run backend tests

```bash
cd backend
mvn verify
```

### 06 — Run frontend development server

```bash
cd frontend
npm ci
npm run dev
```

### 07 — Verify frontend

```bash
npm run typecheck
npm run lint
npm test
npm run build
```

### 08 — Run Python tests

From the repository root:

```bash
python3 -m unittest discover -s scripts -p "test_*.py" -v
```

### 09 — Stop the services

```bash
docker compose down
```

This stops the containers without removing named volumes.

For environment details, see [`.env.example`](.env.example) and [`docker-compose.yml`](docker-compose.yml).

---

## 🔌 Main API Endpoints

| Method | Endpoint | Purpose |
|:---|:---|:---|
| `POST` | `/api/v1/auth/login` | Authenticate a user |
| `POST` | `/api/v1/jobs` | Submit a job |
| `GET` | `/api/v1/jobs/{jobId}/executions` | Retrieve execution history |
| `POST` | `/api/v1/schedules` | Create a recurring schedule |
| `GET` | `/api/v1/jobs/{jobId}/artifacts` | List generated artifacts |
| `POST` | `/api/v1/dlq/{dlqId}/replay` | Replay a dead-letter job |

See the [API specification](docs/architecture/api-specification.md) for the complete endpoint contracts.

---

## 📚 Technical Documentation

| Document | Description |
|:---|:---|
| [System Architecture](docs/architecture/system-architecture.md) | Overall architecture and service boundaries |
| [Database Design](docs/architecture/database-design.md) | Database schema and persistence design |
| [API Specification](docs/architecture/api-specification.md) | API contracts and endpoints |
| [Job Lifecycle](docs/architecture/job-lifecycle.md) | Execution states and transitions |
| [Technical Decisions](docs/architecture/technical-decisions.md) | Architectural trade-offs |
| [Benchmark Results](docs/benchmarks.md) | Performance methodology and results |
| [Crash Recovery](docs/testing/crash-recovery-e2e.md) | Crash recovery procedures |
| [Chaos Testing](docs/testing/chaos-failure-test.md) | Failure-injection test methodology |

---

## ⚠️ Limitations & Engineering Trade-offs

A reliable system should be explicit about what it does not guarantee.

1. **At-least-once execution:** A handler may execute more than once if a worker crashes after an external side effect but before recording completion.
2. **External idempotency:** Fencing protects database state, not arbitrary external systems. Webhook receivers should deduplicate requests.
3. **Single PostgreSQL primary:** Shared database resources limit scaling as worker concurrency increases.
4. **Local artifact storage:** Multi-host deployment requires shared or object-based artifact storage.
5. **Single-host benchmarks:** Current benchmark results do not establish multi-node production scalability.
6. **Live fault injection:** The 10,000-job chaos experiment has not yet been completed.
7. **Production deployment:** HTTPS termination and deployment-specific hardening remain deployment responsibilities.

---

## 🗺 Roadmap

- [ ] Complete the 10,000-job worker-kill and Redis-restart experiment.
- [ ] Quantify lost jobs, duplicate executions, duplicate side effects, and recovery time.
- [ ] Publish a restricted public demo with enforced safety limits.
- [ ] Document secure OCI Compose deployment and HTTPS.
- [ ] Add OpenTelemetry distributed tracing.
- [ ] Improve production deployment hardening.
- [ ] Publish dashboard, execution-detail, and worker-monitoring screenshots.

---

## 🤝 Feedback & Contributions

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
<img src="https://img.shields.io/badge/REPORT_A_BUG-1D4ED8?style=for-the-badge&logo=github&logoColor=white" alt="Report a Bug"/>
</a>
<a href="https://github.com/rrrrram-bit/runweave/issues">
<img src="https://img.shields.io/badge/SUGGEST_AN_IMPROVEMENT-172554?style=for-the-badge&logo=github&logoColor=white" alt="Suggest an Improvement"/>
</a>

</div>

---

## 📊 Repository Insights

<div align="center">

<img src="https://img.shields.io/github/commit-activity/m/rrrrram-bit/runweave?style=for-the-badge&color=1D4ED8" alt="Commit Activity"/>
<img src="https://img.shields.io/github/languages/count/rrrrram-bit/runweave?style=for-the-badge&color=0891B2" alt="Languages"/>
<img src="https://img.shields.io/github/languages/top/rrrrram-bit/runweave?style=for-the-badge&color=172554" alt="Primary Language"/>

<br/><br/>

<img src="https://img.shields.io/github/issues/rrrrram-bit/runweave?style=flat-square&color=1D4ED8" alt="Open Issues"/>
<img src="https://img.shields.io/github/issues-closed/rrrrram-bit/runweave?style=flat-square&color=0891B2" alt="Closed Issues"/>
<img src="https://img.shields.io/github/issues-pr/rrrrram-bit/runweave?style=flat-square&color=0E7490" alt="Pull Requests"/>

<br/><br/>

[Commit History](https://github.com/rrrrram-bit/runweave/commits/main) ·
[Contributors](https://github.com/rrrrram-bit/runweave/graphs/contributors) ·
[Source Code](https://github.com/rrrrram-bit/runweave)

</div>

---

<div align="center">

<img src="https://readme-typing-svg.demolab.com?font=Outfit&weight=700&size=28&duration=3500&pause=1400&color=38BDF8&center=true&vCenter=true&repeat=true&width=850&height=55&lines=CLAIM+SAFELY.;EXECUTE+CONCURRENTLY.;RECOVER+AUTOMATICALLY.;ENGINEERED+FOR+FAILURE." alt="RunWeave Engineering Philosophy"/>

### RUNWEAVE

**Distributed Execution. Engineered for Reliability.**

*Persist the work. Coordinate the workers. Recover from failure.*

<br/>

<a href="https://github.com/rrrrram-bit/runweave">Source Code</a>
&nbsp;·&nbsp;
<a href="https://github.com/rrrrram-bit/runweave/issues">Feedback</a>
&nbsp;·&nbsp;
<a href="docs/architecture/system-architecture.md">Architecture</a>

<br/><br/>

<sub>Designed and engineered by Ram.</sub>

<img src="https://capsule-render.vercel.app/api?type=waving&color=0:070B18,30:172554,65:1D4ED8,100:06B6D4&height=130&section=footer" width="100%" alt="RunWeave Footer"/>

</div>

<!-- ============================================================ -->
<!--                    END OF RUNWEAVE README                    -->
<!-- ============================================================ -->
