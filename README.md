# RunWeave

<div align="center">

# RUNWEAVE

### Distributed Job Orchestration Platform

**Reliable Execution · Distributed Coordination · Fault-Tolerant Workflows**

*An infrastructure platform that transforms background job execution into a reliable, observable and distributed system.*

[**EXPLORE RUNWEAVE**](#-overview) · [**VIEW SOURCE CODE**](https://github.com/rrrrram-bit/runweave) · [**REPORT AN ISSUE**](https://github.com/rrrrram-bit/runweave/issues)

<br/>

![Java](https://img.shields.io/badge/Java-21-ED8B00?style=for-the-badge&logo=openjdk&logoColor=white)
![Spring Boot](https://img.shields.io/badge/Spring_Boot-3.4-6DB33F?style=for-the-badge&logo=springboot&logoColor=white)
![React](https://img.shields.io/badge/React-18-61DAFB?style=for-the-badge&logo=react&logoColor=black)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-4169E1?style=for-the-badge&logo=postgresql&logoColor=white)
![Redis](https://img.shields.io/badge/Redis-7-DC382D?style=for-the-badge&logo=redis&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?style=for-the-badge&logo=docker&logoColor=white)

<br/>

![GitHub Repository Size](https://img.shields.io/github/repo-size/rrrrram-bit/runweave?style=flat-square&color=64748b)
![GitHub Last Commit](https://img.shields.io/github/last-commit/rrrrram-bit/runweave?style=flat-square&color=64748b)
![GitHub Contributors](https://img.shields.io/github/contributors/rrrrram-bit/runweave?style=flat-square&color=64748b)
![GitHub Stars](https://img.shields.io/github/stars/rrrrram-bit/runweave?style=flat-square&color=64748b)

</div>

---

## ◈ Overview

### Background processing should never depend on a single process.

RunWeave is a distributed job orchestration platform engineered to schedule, coordinate, execute and monitor asynchronous workloads across independent services.

Rather than relying on a single application process to execute background tasks, RunWeave separates API processing, scheduling and job execution into dedicated components.

It combines PostgreSQL-backed job state, Redis-based coordination, distributed workers, execution leases and fault-recovery mechanisms to create a reliable foundation for asynchronous workloads.

The engineering focus is not simply executing a job.

It is ensuring that jobs are **claimed safely, executed reliably, recovered intelligently and observed transparently.**

<div align="center">

| 01 — ORCHESTRATE | 02 — EXECUTE | 03 — RECOVER |
|:---:|:---:|:---:|
| Schedule and prioritize workloads | Coordinate distributed workers | Handle failures and stale executions |

</div>

## 🎯 The Engineering Challenge

### Distributed execution is harder than background execution.

A basic background task system can execute jobs in a single process. However, distributed execution introduces more complex engineering problems.

**The Challenges**

- Multiple workers competing to claim the same job.
- Worker crashes during execution.
- Delayed jobs requiring reliable scheduling.
- Recurring workloads requiring consistent generation.
- Database and message coordination failures.
- Stale workers attempting to complete abandoned jobs.
- Failed executions requiring controlled retries.
- Limited visibility into execution state and failures.

### The RunWeave Approach

RunWeave addresses these challenges through database-backed coordination, dedicated scheduling services, worker leases, fencing mechanisms, transactional event publication and execution lifecycle tracking.

The objective is to make asynchronous execution predictable even when individual components fail.

---

## 🌐 System Architecture

RunWeave follows a modular distributed architecture with independent API, scheduler and worker services.

```mermaid
flowchart TB
    U[Client / Browser]
    F[React Frontend]
    A[Spring Boot API]

    P[(PostgreSQL)]
    R[(Redis)]

    S[Scheduler Service]
    W[Distributed Worker Pool]

    O[Transactional Outbox]
    H[Execution Handlers]
    AR[Artifact Storage]

    U --> F
    F --> A

    A --> P
    A --> R

    P --> O
    O --> R

    S --> P
    S --> R

    W --> P
    W --> R
    W --> H

    H --> AR
    H --> P
```

### Architectural Responsibilities

| Component | Responsibility |
|---|---|
| React Frontend | Job management, execution monitoring and administration |
| Spring Boot API | Authentication, job submission and management APIs |
| PostgreSQL | Authoritative job state and persistent data |
| Redis | Queue coordination and scheduling support |
| Scheduler | Delayed-job promotion and recurring execution generation |
| Worker Pool | Distributed job claiming and execution |
| Transactional Outbox | Reliable event publication |
| Artifact Storage | Generated report and execution artifact persistence |

### Architecture Principles

- PostgreSQL remains the authoritative source of job state.
- Redis provides auxiliary coordination and queue indexing.
- API, scheduler and worker responsibilities are separated.
- Database transactions protect critical state transitions.
- Worker leases and fencing protect execution ownership.
- Persistent storage supports recovery across service restarts.

---

## ⚡ Core Capabilities

### ◈ Distributed Job Processing

- Immediate job execution.
- Delayed job scheduling.
- Priority-based execution.
- Multiple worker instances.
- Configurable execution concurrency.

### ◈ Scheduling Engine

- Delayed job promotion.
- Recurring schedule generation.
- Dedicated scheduler service.
- Database-backed scheduling state.

### ◈ Reliability Engineering

- Automatic retries with backoff.
- Dead Letter Queue (DLQ).
- Worker lease management.
- Lease renewal.
- Fencing against stale workers.
- Abandoned-job recovery.
- Execution lifecycle management.

### ◈ Distributed Consistency

- PostgreSQL-backed job claiming.
- `SELECT ... FOR UPDATE SKIP LOCKED`.
- Transactional Outbox Pattern.
- Idempotent event processing safeguards.
- Redis reconciliation.

### ◈ Execution Observability

- Execution history.
- Structured job logs.
- Worker monitoring.
- Execution status tracking.
- Failure visibility.
- Execution duration measurement.

### ◈ Artifact Generation

- CSV report generation.
- JSON report generation.
- PDF report generation.
- Artifact persistence.
- SHA-256 integrity metadata.
- Artifact retention management.

### ◈ Webhook Execution

- HTTP webhook jobs.
- Request and response processing.
- Webhook target validation.
- Payload validation.
- Sensitive-data redaction.

### ◈ Security

- JWT authentication.
- Role-based authorization.
- BCrypt password hashing.
- Refresh-token rotation.
- API rate limiting.
- Sensitive log redaction.
- Restricted management endpoints.

---

## 🧬 Engineering Differentiators

| Engineering Problem | RunWeave Approach |
|---|---|
| Concurrent job claiming | PostgreSQL row locking with `SKIP LOCKED` |
| Worker crash | Lease expiration and recovery |
| Stale worker execution | Fencing mechanisms |
| Database-event consistency | Transactional Outbox Pattern |
| Delayed execution | Dedicated scheduler |
| Recurring workloads | Recurring schedule generator |
| Repeated failures | Retry and backoff policies |
| Permanently failed jobs | Dead Letter Queue |
| Queue inconsistency | Redis reconciliation |
| Generated output | Persistent artifact lifecycle |

These mechanisms are central to RunWeave's engineering design, rather than optional additions to a simple task queue.

---

## 🔄 Job Lifecycle

```mermaid
flowchart TD
    A[Job Submitted] --> B[Persist Job in PostgreSQL]
    B --> C{Execution Type}

    C -->|Immediate| D[Queued]
    C -->|Delayed| E[Scheduled]
    C -->|Recurring| F[Recurring Schedule]

    E --> G[Scheduler Promotes Job]
    F --> H[Scheduler Generates Execution]

    G --> D
    H --> D

    D --> I[Worker Claims Job]
    I --> J[Acquire Execution Lease]
    J --> K[Execute Handler]

    K --> L{Execution Result}

    L -->|Success| M[Mark Completed]
    L -->|Failure| N{Retry Available?}

    N -->|Yes| O[Apply Backoff]
    O --> D

    N -->|No| P[Dead Letter Queue]
```

### Execution Guarantees

RunWeave uses leases, fencing and database-backed state transitions to reduce duplicate and stale execution risks.

These mechanisms provide controlled recovery and ownership protection; they should not be interpreted as a blanket exactly-once execution guarantee for arbitrary external side effects.

---

## 🛠 Technology Stack

### Backend Engineering

| Technology | Purpose |
|---|---|
| Java 21 | Backend programming language |
| Spring Boot 3.4 | REST APIs and application services |
| Spring Security | Authentication and authorization |
| Spring Data JPA | Persistence and data access |
| Maven | Dependency and build management |
| Flyway | Database migrations |

### Distributed Infrastructure

| Technology | Purpose |
|---|---|
| PostgreSQL 16 | Persistent state and transactional coordination |
| Redis 7 | Queue and scheduling coordination |
| Docker | Containerization |
| Docker Compose | Multi-service orchestration |

### Frontend Engineering

| Technology | Purpose |
|---|---|
| React 18 | User interface |
| TypeScript | Type-safe frontend development |
| Vite | Frontend build tooling |
| Tailwind CSS | UI styling |
| TanStack Query | Server-state management |
| React Router | Application navigation |

### Testing and Quality Assurance

| Technology | Purpose |
|---|---|
| JUnit 5 | Backend testing |
| Mockito | Unit-test mocking |
| Vitest | Frontend testing |
| Testing Library | Component and UI testing |
| Docker Compose | Multi-service integration testing |

---

## 🖥 Application Experience

RunWeave provides a frontend for interacting with the distributed execution infrastructure.

### Job Management

- Create and submit jobs.
- Configure execution priority.
- Schedule delayed and recurring workloads.
- Inspect job details.
- Review execution status.

### Execution Monitoring

- Inspect execution history.
- Review job logs.
- Track execution outcomes.
- Monitor worker activity.
- Investigate failures.

### Administrative Operations

- Monitor workers.
- Manage failed executions.
- Inspect operational information.
- Review system activity.

> **Screenshots:** Add actual application screenshots here after the final UI review.

---

## 🗃 Repository Structure

```text
runweave/
│
├── backend/
│   ├── src/main/java/com/runweave/
│   │   ├── artifact/
│   │   ├── auth/
│   │   ├── common/
│   │   ├── job/
│   │   ├── outbox/
│   │   ├── scheduler/
│   │   └── worker/
│   │
│   ├── src/main/resources/
│   │   └── db/migration/
│   │
│   ├── src/test/
│   └── Dockerfile
│
├── frontend/
│   ├── src/
│   │   ├── api/
│   │   ├── auth/
│   │   ├── components/
│   │   ├── pages/
│   │   └── test/
│   │
│   ├── Dockerfile
│   └── nginx.conf
│
├── docs/
│   ├── architecture/
│   └── testing/
│
├── docker-compose.yml
├── docker-compose.dev.yml
├── docker-compose.oci.yml
├── .env.example
└── README.md
```

---

## 🚀 Getting Started

### Prerequisites

- Java 21
- Node.js and npm
- Docker Desktop or Docker Engine
- Docker Compose

### 01 — Clone the Repository

```bash
git clone https://github.com/rrrrram-bit/runweave.git
cd runweave
```

### 02 — Configure Environment Variables

```bash
cp .env.example .env
```

Configure the required PostgreSQL credentials, Redis password and JWT signing secret in `.env`.

Use strong, distinct secrets.

**Never commit `.env` or production credentials.**

### 03 — Start the Application

```bash
docker compose up --build -d
```

### 04 — Verify Services

```bash
docker compose ps
```

Check application health:

```bash
curl http://localhost:3000/actuator/health
```

Open:

```text
http://localhost:3000
```

### 05 — Inspect Logs

```bash
docker compose logs -f api
```

Individual services:

```bash
docker compose logs -f scheduler
docker compose logs -f worker
docker compose logs -f web
```

---

## 🧪 Testing & Quality Assurance

### Backend

```bash
cd backend
mvn test
```

### Frontend

```bash
cd frontend
npm ci
npm test
npm run build
```

Run integration workflows using the project's configured Docker Compose and test setup.

---

## 🔐 Security & Reliability

RunWeave's design emphasizes controlled execution, secure access and persistent state management.

| Area | Engineering Approach |
|---|---|
| Authentication | JWT-based authentication |
| Authorization | Role-based access control |
| Password Security | BCrypt hashing |
| Token Management | Refresh-token rotation |
| Job Ownership | Database-backed execution state |
| Worker Ownership | Lease and fencing mechanisms |
| Event Consistency | Transactional Outbox |
| Rate Limiting | Configurable rate-limit policies |
| Webhook Safety | Target URL validation |
| Logging | Sensitive-data redaction |
| Persistence | PostgreSQL and Redis volumes |

---

## 📈 Project Roadmap

### Implemented Engineering Foundation

- [x] Distributed API, scheduler and worker services
- [x] Immediate and delayed jobs
- [x] Recurring scheduling
- [x] Priority-based execution
- [x] Worker leases and fencing
- [x] Automatic retries and DLQ
- [x] Transactional Outbox Pattern
- [x] Redis reconciliation
- [x] Job execution logs and history
- [x] CSV, JSON and PDF report generation
- [x] Webhook job handling
- [x] JWT authentication and access control
- [x] Docker Compose deployment configuration

### Future Engineering Directions

- [ ] Kubernetes-based deployment
- [ ] Worker autoscaling
- [ ] Distributed tracing
- [ ] Advanced workload dependency management
- [ ] Multi-region infrastructure
- [ ] Advanced execution analytics

Future directions are planned improvements, not currently available capabilities.

---

## 👨‍💻 Author

<div align="center">

### Ram

**Backend Engineering · Java · Distributed Systems**

[GitHub Profile](https://github.com/rrrrram-bit) · [RunWeave Repository](https://github.com/rrrrram-bit/runweave)

</div>

---

## 🤝 Feedback & Contributions

Suggestions, reproducible bug reports and architectural improvements are welcome.

[Open an Issue](https://github.com/rrrrram-bit/runweave/issues) · [Explore Source Code](https://github.com/rrrrram-bit/runweave)

---

<div align="center">

# RUNWEAVE

### Reliable by Design. Distributed by Architecture.

*Engineered for workloads that cannot afford unreliable execution.*

**Built with Java · Spring Boot · PostgreSQL · Redis · React**

</div>
