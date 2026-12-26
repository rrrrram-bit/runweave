# RunWeave — Worker Performance Benchmarks (Phase 1, Phase 2 & Phase 3)

## 1. Purpose

Measure and compare RunWeave job submission throughput, worker execution throughput, submit-to-start latency, and scaling efficiency across **1, 2, and 4 worker instances** across three milestones:

1. **Phase 1 (`20261224T102651Z-115053`)**: Fixed-interval PostgreSQL polling (`poll-interval-ms=250`) with legacy Redis ready/delayed queue writes and reconciliation.
2. **Phase 2 (`20261224T163632Z-7628ce`)**: Best-effort Redis Pub/Sub worker wake-up notifications (`runweave:wakeup:workers`), capacity-release re-wake, `250ms` fallback polling, and removed Redis ready/delayed queue infrastructure.
3. **Phase 3 (`20261224T180203Z-fa0558`)**: PostgreSQL execution-path transaction reductions (`JobExecution` `Persistable` insert skipping JPA `merge` select, removing the redundant immediate synchronous `renewLeaseFenced` call before handler execution while guarding claim-time expiry, and batching normal execution lifecycle logs via `JobLogService` / `ExecutionLogBatchScope`).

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

All three suites ran identically:

- **Total Workload per Suite**: `9,000` jobs (`3` worker counts × `3` repetitions × `1,000` jobs per repetition)
- **Submission Concurrency**: `16` concurrent authenticated HTTP threads (`POST /api/v1/jobs` via `http://127.0.0.1:8080/api`)
- **Worker Verification**: Authenticated as `ADMIN`; active, heartbeat-healthy, idle (`activeJobs == 0`) worker count verified via `GET /api/v1/workers` before **every** repetition (`9/9` `VERIFIED`)
- **Benchmark Environment Overrides** (restored to `60/60s` and `20/5` afterward):
  - `RUNWEAVE_RATE_LIMIT_JOB_CREATE_MAX_REQUESTS=5000` / `RUNWEAVE_RATE_LIMIT_JOB_CREATE_WINDOW_SECONDS=60` (code defaults remain `60/60s`)
  - `HIKARI_MAX_POOL_SIZE=10` / `HIKARI_MIN_IDLE=2` across `api`, `scheduler`, and `worker` (`10 + 10 + 4×10 = 60 <= 100` `max_connections`)
  - `RUNWEAVE_WORKER_MAX_CONCURRENCY=50`, `poll-interval-ms=250` (Phase 2/3 fallback interval), `wakeup-enabled=true` (Phase 2/3), `spring.threads.virtual.enabled=true`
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
  where $S$ is all submitted jobs starting attempt 1 and $T$ is all terminal jobs (`COMPLETED`, `DEAD_LETTER`, `CANCELLED`). Partial/timed-out runs set `is_partial=True` and keep `execution_throughput_jobs_per_sec` `None`.
- **Submit-to-Start Latency (`ms`)**:
  $$\text{Latency}_j = \left(\text{job\_executions.started\_at}_{j,\text{attempt}=1} - \text{jobs.created\_at}_j\right) \times 1000$$
  Percentiles (`p50`, `p99`) use R-7 / NIST linear interpolation on sorted latencies: $i = q \cdot (n - 1)$, $P_q = x_{\lfloor i \rfloor} + (i - \lfloor i \rfloor)(x_{\lceil i \rceil} - x_{\lfloor i \rfloor})$.
- **Aggregate vs Pooled Percentiles**: Per-run `mean p50` / `mean p99` report the arithmetic mean across the 3 repetitions in `aggregates_*.csv`; **pooled p50 / p99** are calculated directly across all `3,000` underlying `raw_*.csv` job latencies per worker count rather than averaging quantiles.

---

## 6. Phase 1 Baseline Results (Suite `20261224T102651Z-115053`)

All `9,000` submitted jobs completed (`9,000` `COMPLETED`, `0` failed, `0` incomplete, `0` timeouts, `0` retries).

### Phase 1 Per-Repetition Measurements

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

---

## 7. Phase 2 Redis Pub/Sub Wake-up Results (Suite `20261224T163632Z-7628ce`)

All `9,000` submitted jobs completed (`9,000` `COMPLETED`, `0` failed, `0` incomplete, `0` timeouts, `0` retries).

### Phase 2 Per-Repetition Measurements

| Workers | Rep | Submitted | Completed | Failed / Incomplete | Submission TPS (jobs/s) | Execution TPS (jobs/s) | p50 Latency (ms) | p99 Latency (ms) | Min / Mean / Max Latency (ms) |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 1 | 1000 | 1000 | 0 / 0 | 300.74 | 73.88 | 7108.37 | 10397.44 | 184.01 / 6835.02 / 10494.06 |
| 1 | 2 | 1000 | 1000 | 0 / 0 | 388.35 | 103.24 | 4517.58 | 7095.42 | 21.91 / 4331.89 / 7151.34 |
| 1 | 3 | 1000 | 1000 | 0 / 0 | 558.38 | 114.98 | 4052.25 | 6864.64 | 11.02 / 3958.41 / 6915.05 |
| 2 | 1 | 1000 | 1000 | 0 / 0 | 422.85 | 115.89 | 4120.23 | 6243.01 | 19.87 / 3937.30 / 6284.63 |
| 2 | 2 | 1000 | 1000 | 0 / 0 | 479.50 | 132.78 | 3468.99 | 5390.38 | 12.52 / 3230.38 / 5450.39 |
| 2 | 3 | 1000 | 1000 | 0 / 0 | 519.11 | 138.33 | 3046.14 | 5263.99 | 10.12 / 3015.22 / 5300.15 |
| 4 | 1 | 1000 | 1000 | 0 / 0 | 243.97 | 117.44 | 3459.78 | 4379.40 | 15.18 / 3076.56 / 4423.81 |
| 4 | 2 | 1000 | 1000 | 0 / 0 | 307.32 | 137.39 | 2661.04 | 4020.20 | 10.30 / 2435.05 / 4040.82 |
| 4 | 3 | 1000 | 1000 | 0 / 0 | 361.74 | 168.96 | 2165.74 | 3145.81 | 9.53 / 1964.90 / 3169.37 |

---

## 8. Phase 3 PostgreSQL Transaction-Optimization Results (Suite `20261224T180203Z-fa0558`)

All `9,000` submitted jobs completed (`9,000` `COMPLETED`, `0` failed, `0` incomplete, `0` timeouts, `0` retries).

### Phase 3 Per-Repetition Measurements

| Workers | Rep | Submitted | Completed | Failed / Incomplete | Submission TPS (jobs/s) | Execution TPS (jobs/s) | p50 Latency (ms) | p99 Latency (ms) | Min / Mean / Max Latency (ms) |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 1 | 1000 | 1000 | 0 / 0 | 270.80 | 77.19 | 6507.19 | 9549.98 | 187.14 / 6355.46 / 9593.54 |
| 1 | 2 | 1000 | 1000 | 0 / 0 | 416.17 | 109.71 | 4215.27 | 6698.13 | 14.85 / 4114.90 / 6739.86 |
| 1 | 3 | 1000 | 1000 | 0 / 0 | 602.71 | 122.62 | 3839.02 | 6462.31 | 9.62 / 3725.79 / 6515.17 |
| 2 | 1 | 1000 | 1000 | 0 / 0 | 470.04 | 131.47 | 3500.48 | 5456.40 | 14.32 / 3354.08 / 5503.18 |
| 2 | 2 | 1000 | 1000 | 0 / 0 | 535.91 | 156.34 | 2672.87 | 4504.84 | 10.53 / 2580.76 / 4547.05 |
| 2 | 3 | 1000 | 1000 | 0 / 0 | 591.42 | 174.59 | 2501.58 | 4033.04 | 9.94 / 2412.20 / 4059.14 |
| 4 | 1 | 1000 | 1000 | 0 / 0 | 284.25 | 134.27 | 3039.23 | 3939.85 | 19.88 / 2696.53 / 3953.59 |
| 4 | 2 | 1000 | 1000 | 0 / 0 | 363.88 | 166.01 | 2107.28 | 3271.10 | 12.46 / 1944.95 / 3298.52 |
| 4 | 3 | 1000 | 1000 | 0 / 0 | 380.18 | 177.36 | 1958.43 | 2958.74 | 11.32 / 1752.12 / 2981.77 |

---

## 9. Phase 1 vs Phase 2 vs Phase 3 Aggregate Comparison

### Per-Run Averages & Scaling Efficiency

| Workers | Metric Scope | Mean Sub TPS (jobs/s) | Mean Exec TPS (jobs/s) | Speedup vs 1w | Scaling Efficiency | Mean p50 (ms) | Mean p99 (ms) | Failed / Incomplete |
|---:|---|---:|---:|---:|---:|---:|---:|---:|
| 1 | Phase 1 | 495.64 | 96.26 | 1.00x | 100.0% | 5785.32 | 9182.31 | 0 / 0 |
| 1 | Phase 2 | 415.82 | 97.36 | 1.00x | 100.0% | 5226.07 | 8119.17 | 0 / 0 |
| 1 | Phase 3 | **429.89** | **103.17** | 1.00x | 100.0% | **4853.83** | **7570.14** | 0 / 0 |
| **1** | **Delta (P2 vs P1)** | **-16.10%** | **+1.15%** | — | **0.0 pp** | **-9.67%** | **-11.58%** | **0 / 0** |
| **1** | **Delta (P3 vs P2)** | **+3.38%** | **+5.97%** | — | **0.0 pp** | **-7.12%** | **-6.76%** | **0 / 0** |
| **1** | **Delta (P3 vs P1)** | **-13.26%** | **+7.18%** | — | **0.0 pp** | **-16.10%** | **-17.56%** | **0 / 0** |
| 2 | Phase 1 | 527.24 | 133.59 | 1.39x | 69.4% | 3548.52 | 5725.69 | 0 / 0 |
| 2 | Phase 2 | 473.82 | 129.00 | 1.32x | 66.2% | 3545.12 | 5632.46 | 0 / 0 |
| 2 | Phase 3 | **532.46** | **154.14** | **1.49x** | **74.7%** | **2891.64** | **4664.76** | 0 / 0 |
| **2** | **Delta (P2 vs P1)** | **-10.13%** | **-3.43%** | — | **-3.1 pp** | **-0.10%** | **-1.63%** | **0 / 0** |
| **2** | **Delta (P3 vs P2)** | **+12.37%** | **+19.48%** | — | **+8.4 pp** | **-18.43%** | **-17.18%** | **0 / 0** |
| **2** | **Delta (P3 vs P1)** | **+0.99%** | **+15.38%** | — | **+5.3 pp** | **-18.51%** | **-18.53%** | **0 / 0** |
| 4 | Phase 1 | 355.92 | 138.19 | 1.44x | 35.9% | 3072.80 | 4569.20 | 0 / 0 |
| 4 | Phase 2 | 304.34 | 141.26 | 1.45x | 36.3% | 2762.19 | 3848.47 | 0 / 0 |
| 4 | Phase 3 | **342.77** | **159.21** | **1.54x** | **38.6%** | **2368.31** | **3389.90** | 0 / 0 |
| **4** | **Delta (P2 vs P1)** | **-14.49%** | **+2.23%** | — | **+0.4 pp** | **-10.11%** | **-15.77%** | **0 / 0** |
| **4** | **Delta (P3 vs P2)** | **+12.63%** | **+12.71%** | — | **+2.3 pp** | **-14.26%** | **-11.92%** | **0 / 0** |
| **4** | **Delta (P3 vs P1)** | **-3.69%** | **+15.22%** | — | **+2.7 pp** | **-22.93%** | **-25.81%** | **0 / 0** |

### Pooled Latency Across All 3,000 Individual Jobs per Worker Count

| Workers | Phase 1 Pooled p50 / p99 (ms) | Phase 2 Pooled p50 / p99 (ms) | P2 vs P1 Pooled p50 / p99 | Phase 3 Pooled p50 / p99 (ms) | P3 vs P2 Pooled p50 / p99 | P3 vs P1 Pooled p50 / p99 |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 5440.26 / 12129.25 | 4989.49 / 10264.98 | -8.29% / -15.37% | **4665.34 / 9435.27** | -6.50% / -8.08% | -14.24% / -22.21% |
| 2 | 3539.85 / 6319.70 | 3561.47 / 6163.25 | +0.61% / -2.48% | **2881.20 / 5376.92** | -19.10% / -12.76% | -18.61% / -14.92% |
| 4 | 3064.30 / 5254.07 | 2677.31 / 4318.11 | -12.63% / -17.81% | **2280.13 / 3922.93** | -14.84% / -9.15% | -25.59% / -25.34% |

---

## 10. Interpretation, Limitations & Anomalies

- **Phase 2 mixed throughput impact — including a `2`-worker regression (`-3.43%`)**:
  - Phase 2 does **not** universally improve burst throughput: `1`-worker (`+1.15%`) and `4`-worker (`+2.23%`) mean execution throughput moved modestly within run-to-run variance, whereas `2`-worker mean execution throughput **regressed by `-3.43%`** (`133.59` → `129.00 jobs/s`, scaling efficiency `69.4%` → `66.2%`, and pooled `p50` slightly higher by `+0.61%` at `3561.47ms` vs `3539.85ms`).
  - **Why Phase 2 burst throughput stayed flat/regressed slightly**: Under a `1,000`-job immediate burst (`simulateStepDelayMs=0`), workers already pull continuously inside `pollLoop()` until exhausted; reducing idle poll wake delay cannot accelerate saturated steady-state PostgreSQL writes (`FOR UPDATE SKIP LOCKED` claims, `workers.active_jobs`, `job_executions`, `job_logs`, fenced finalization). Furthermore, `POST /api/v1/jobs` emitting `afterCommit` Redis Pub/Sub wake-ups starts worker claiming earlier during the client submission burst, increasing API-vs-worker PostgreSQL lock overlap on the single primary host (`mean submission TPS` decreased by `10.1%–16.1%` across 1/2/4 workers).
- **Phase 3 DB-transaction reduction gains (`+5.97%` to `+19.48%` over Phase 2)**:
  - Addressing the PostgreSQL execution-path bottleneck directly recovered and exceeded Phase 1 throughput across every worker count: mean execution TPS improved vs Phase 2 by **`+5.97%`** (`1`w), **`+19.48%`** (`2`w, reaching `74.7%` scaling efficiency), and **`+12.71%`** (`4`w, peaking at `177.36 jobs/s` in `w4-r3`), while lowering pooled `p99` latency by **`-14.92%` to `-25.34%`** vs Phase 1.
- **Minimum dispatch and tail latency improvements**:
  - Removing the up-to-`250ms` idle polling wait improved warm minimum submit-to-start latency from `78.15 / 142.28 / 23.83 ms` (Phase 1) down to `11.02 / 10.12 / 9.53 ms` (Phase 2 warm runs) and `9.62 / 9.94 / 11.32 ms` (Phase 3 warm runs).
  - **Warmup variance & single-host limits**: Repetition 1 on freshly scaled containers (`w1-r1`, `w2-r1`, `w4-r1`) consistently ran slower than Repetitions 2–3 due to JIT warmup and HikariCP initialization, and all containers plus the benchmark driver shared one laptop host (`8C/16T`, `7.5 GiB` RAM).
- **Diminishing returns from 2 to 4 workers remain**: `+3.30%` mean execution throughput gain from 2→4 workers in Phase 3 (`154.14` → `159.21 jobs/s`, `38.6%` scaling efficiency) confirms the primary remaining bottleneck on zero-delay jobs is PostgreSQL write/row-lock throughput on the single primary host.

---

## 11. Execution Instructions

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

### C. Official 9,000-Job Benchmark (1, 2, 4 Workers × 3 Repetitions × 1,000 Jobs)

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
