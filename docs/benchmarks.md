# RunWeave — Phase 1 Baseline Performance Benchmark

## 1. Purpose

Establish a reproducible baseline for RunWeave job submission throughput, worker execution throughput, and submit-to-start latency across **1, 2, and 4 worker instances** before introducing Phase 2 optimizations.

Measurements are collected strictly for jobs submitted by each benchmark run, using PostgreSQL authoritative execution timestamps (`jobs.created_at`, `job_executions.started_at`, `job_executions.finished_at`).

---

## 2. Environment & Hardware Information

- **Host OS**: Linux (WSL2 / Ubuntu environment)
- **CPU**: AMD Ryzen 7 7730U with Radeon Graphics (`8` cores / `16` threads, `x86_64`)
- **System Memory**: `7.5 GiB` RAM, `2.0 GiB` swap
- **Storage / NVMe Device & Power Profile**: Unknown (not inspected)
- **Deployment Topology**: Single-host Docker Compose (`postgres`, `redis`, `api`, `scheduler`, `worker` scaled to `1` / `2` / `4`, `web`)

---

## 3. Software Versions

- **Java**: OpenJDK `21` (`21.0.13.1`)
- **Backend Framework**: Spring Boot `3.4.1` (`com.runweave:runweave-backend:1.0.0`, Apache Maven `3.9.12`)
- **PostgreSQL**: `postgres:16-alpine` (Flyway `V1`–`V9`, `max_connections=100`)
- **Redis**: `redis:7-alpine`
- **Nginx**: `nginx:1.27-alpine`
- **Benchmark Runner**: Python `3.14.4` (standard library only, [scripts/benchmark_workers.py](../scripts/benchmark_workers.py))

---

## 4. Exact Benchmark Configuration & Workload

- **Official Suite ID**: `20261224T102651Z-115053`
- **Total Workload**: `9,000` jobs (`3` worker counts × `3` repetitions × `1,000` jobs per repetition)
- **Submission Concurrency**: `16` concurrent authenticated HTTP threads (`POST /api/v1/jobs` via `http://127.0.0.1:8080/api`)
- **Worker Verification**: Authenticated as `ADMIN`; active, heartbeat-healthy, idle (`activeJobs == 0`) worker count verified via `GET /api/v1/workers` before **every** repetition (`9/9` `VERIFIED`)
- **Worker & Pool Overrides Applied for Benchmark**:
  - `RUNWEAVE_RATE_LIMIT_JOB_CREATE_MAX_REQUESTS=5000` / `RUNWEAVE_RATE_LIMIT_JOB_CREATE_WINDOW_SECONDS=60` (code defaults remain `60/60s`)
  - `HIKARI_MAX_POOL_SIZE=10` / `HIKARI_MIN_IDLE=2` across `api`, `scheduler`, and `worker` (`10 + 10 + 4×10 = 60 <= 100` `max_connections`)
  - `RUNWEAVE_WORKER_MAX_CONCURRENCY=50`, `poll-interval-ms=250`, `spring.threads.virtual.enabled=true`
- **Job Type & Payload** (`DATA_SYNC`, `NORMAL` priority, `IMMEDIATE`, `maxRetries=0`, `timeoutMs=300000`, unique `name` and `Idempotency-Key`):

```json
{
  "name": "bench-<suite-id>-w<workers>-r<rep>-00001",
  "jobType": "DATA_SYNC",
  "priority": "NORMAL",
  "scheduleType": "IMMEDIATE",
  "maxRetries": 0,
  "timeoutMs": 300000,
  "payload": {
    "source": "bench-source",
    "destination": "bench-destination",
    "recordCount": 250,
    "batchSize": 100,
    "simulateStepDelayMs": 0
  }
}
```

---

## 5. Methodology

- **Submission Throughput (`jobs/sec`)**:
  $$\text{Submission Throughput} = \frac{N_{\text{submitted}}}{t_{\text{submit\_end}} - t_{\text{submit\_start}}}$$
- **Execution Throughput (`jobs/sec`)**:
  $$\text{Execution Throughput} = \frac{N_{\text{completed}}}{\max_{j \in T}(\text{final\_finished\_at}_j) - \min_{j \in S}(\text{first\_started\_at}_j)}$$
  where $S$ is all submitted jobs starting attempt 1 and $T$ is all terminal jobs (`COMPLETED`, `DEAD_LETTER`, `CANCELLED`). Partial/timed-out runs set `is_partial=True` and keep `execution_throughput_jobs_per_sec` `None` (reporting partial ratio separately).
- **Submit-to-Start Latency (`ms`)**:
  $$\text{Latency}_j = \left(\text{job\_executions.started\_at}_{j,\text{attempt}=1} - \text{jobs.created\_at}_j\right) \times 1000$$
  Percentiles (`p50`, `p99`) use R-7 / NIST linear interpolation on sorted latencies: $i = q \cdot (n - 1)$, $P_q = x_{\lfloor i \rfloor} + (i - \lfloor i \rfloor)(x_{\lceil i \rceil} - x_{\lfloor i \rfloor})$.

---

## 6. Observed Results (Suite `20261224T102651Z-115053`)

All `9,000` submitted jobs across all `9` repetitions completed (`9,000` `COMPLETED`, `0` failed, `0` incomplete, `0` timeouts, `0` retries).

### Per-Repetition Measurements

| Workers | Rep | Submitted | Completed | Failed / Incomplete | Submission TPS (jobs/s) | Execution TPS (jobs/s) | p50 Latency (ms) | p99 Latency (ms) | Min / Mean / Max Latency (ms) |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 1 | 1000 | 1000 | 0 / 0 | 309.66 | 72.54 | 8315.89 | 12294.49 | 1227.90 / 8067.73 / 12388.71 |
| 1 | 2 | 1000 | 1000 | 0 / 0 | 569.21 | 105.79 | 4553.33 | 7746.79 | 78.15 / 4456.18 / 7799.40 |
| 1 | 3 | 1000 | 1000 | 0 / 0 | 608.05 | 110.44 | 4486.74 | 7505.65 | 172.19 / 4371.25 / 7583.89 |
| 2 | 1 | 1000 | 1000 | 0 / 0 | 475.56 | 117.25 | 4111.72 | 6415.73 | 13.88 / 3995.29 / 6440.93 |
| 2 | 2 | 1000 | 1000 | 0 / 0 | 516.32 | 138.41 | 3536.88 | 5456.94 | 201.24 / 3403.18 / 5495.88 |
| 2 | 3 | 1000 | 1000 | 0 / 0 | 589.86 | 145.10 | 2996.97 | 5304.40 | 142.28 / 2988.93 / 5335.75 |
| 4 | 1 | 1000 | 1000 | 0 / 0 | 321.26 | 121.96 | 3803.73 | 5295.90 | 238.97 / 3622.46 / 5330.50 |
| 4 | 2 | 1000 | 1000 | 0 / 0 | 387.50 | 144.29 | 2876.51 | 4470.63 | 140.39 / 2729.22 / 4510.61 |
| 4 | 3 | 1000 | 1000 | 0 / 0 | 358.98 | 148.32 | 2538.15 | 3941.08 | 23.83 / 2418.54 / 3966.14 |

### Aggregate Summary & Scaling Efficiency

| Workers | Verification | Total Completed / Submitted | Mean Submission TPS (jobs/s) | Mean Execution TPS (jobs/s) | Speedup vs 1 Worker | Scaling Efficiency | Mean p50 Latency (ms) | Mean p99 Latency (ms) |
|---:|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | `VERIFIED` | 3000 / 3000 | 495.64 | 96.26 | 1.00x | 100.0% | 5785.32 | 9182.31 |
| 2 | `VERIFIED` | 3000 / 3000 | 527.24 | 133.59 | 1.39x (+38.8%) | 69.4% | 3548.52 (-38.7%) | 5725.69 (-37.6%) |
| 4 | `VERIFIED` | 3000 / 3000 | 355.92 | 138.19 | 1.44x (+3.4% vs 2w) | 35.9% | 3072.80 (-13.4% vs 2w) | 4569.20 (-20.2% vs 2w) |

---

## 7. Interpretation, Diminishing Returns & Limitations

- **Diminishing returns from 2 to 4 workers (+3.4% throughput, 35.9% scaling efficiency)**:
  - **PostgreSQL contention on a single primary**: Every `DATA_SYNC` job performs synchronous PostgreSQL transactions (`FOR UPDATE SKIP LOCKED` claim in `JobClaimService`, `workers.active_jobs` update, `job_executions` insert, `job_logs` insert, and fenced finalization). At `4` concurrent workers (`maxConcurrency=50` each), row lock and WAL flush contention on the single shared PostgreSQL container saturate throughput around `~138–148 jobs/s`.
  - **Zero-delay handler (`simulateStepDelayMs=0`)**: Each job takes sub-millisecond handler CPU, so execution time is dominated by database round-trips and JVM/polling overhead rather than compute concurrency. I/O-bound workloads (`HTTP_WEBHOOK`, `REPORT_GENERATION` PDFs) will exhibit different scaling characteristics (not measured here).
  - **Single-host resource sharing**: All containers (`postgres`, `redis`, `api`, `scheduler`, `web`, and `1`–`4` JVM workers) plus the Python client shared the same 8-core/16-thread `7.5 GiB` laptop host, which also explains lower client submission throughput during 4-worker runs (`355.92` vs `527.24 jobs/s`).
- **Repetition-1 cold warmup effect**: Across all three worker counts, Repetition 1 showed noticeably lower throughput and higher tail latency than Repetitions 2–3 (`72.54` vs `105.79`/`110.44` jobs/s at 1w; `117.25` vs `138.41`/`145.10` at 2w; `121.96` vs `144.29`/`148.32` at 4w) due to JVM JIT warmup, HikariCP pool initialization, and PostgreSQL buffer cache warming (especially on freshly scaled worker containers).
- **Queue-drain latency bias**: Because `1,000` jobs were burst-submitted in `~1.6–3.2s` at `309–608 jobs/s` while worker execution drained at `~72–148 jobs/s`, `p50`/`p99` submit-to-start latencies (`2.5–12.3s`) reflect queue-drain waiting time for the burst rather than steady-state idle dispatch latency.

---

## 8. Execution Instructions

### A. Connection Budget & Rate-Limit Override for Benchmarking

With `postgres:16-alpine` default `max_connections=100`, default `HIKARI_MAX_POOL_SIZE=20` across `1 api + 1 scheduler + 4 workers` totals `120` potential connections. Temporarily override `api`, `scheduler`, and `worker` with `--no-deps` (leaving `postgres`, `redis`, and `web` untouched):

```bash
RUNWEAVE_RATE_LIMIT_JOB_CREATE_MAX_REQUESTS=5000 \
RUNWEAVE_RATE_LIMIT_JOB_CREATE_WINDOW_SECONDS=60 \
HIKARI_MAX_POOL_SIZE=10 \
HIKARI_MIN_IDLE=2 \
docker compose -f docker-compose.yml -f docker-compose.dev.yml up -d --build --no-deps api scheduler worker
```

### B. 20-Job Smoke Test (Default `60/60s` Rate Limit)

```bash
python3 scripts/benchmark_workers.py \
  --api-url http://127.0.0.1:8080/api \
  --email "<ADMIN_EMAIL>" \
  --workers 1 \
  --job-count 20 \
  --repetitions 1 \
  --submit-concurrency 4 \
  --pg-mode docker-compose \
  --compose-file docker-compose.yml \
  --compose-file docker-compose.dev.yml
```

### C. Official 9,000-Job Baseline (1, 2, 4 Workers × 3 Repetitions × 1,000 Jobs)

```bash
HIKARI_MAX_POOL_SIZE=10 \
HIKARI_MIN_IDLE=2 \
python3 scripts/benchmark_workers.py \
  --api-url http://127.0.0.1:8080/api \
  --email "<ADMIN_EMAIL>" \
  --workers 1 2 4 \
  --job-count 1000 \
  --repetitions 3 \
  --submit-concurrency 16 \
  --manage-workers \
  --pg-mode docker-compose \
  --compose-file docker-compose.yml \
  --compose-file docker-compose.dev.yml
```
