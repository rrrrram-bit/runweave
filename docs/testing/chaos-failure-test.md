# RunWeave Phase 3: Isolated Chaos & Failure-Recovery Test Guide

## 1. Environment Isolation (`-p runweave-chaos`)

To prevent collisions with the local development Compose stack (`runweave_*` containers/volumes and ports `3000`, `5432`, `6379`, `8080`), chaos testing uses a separate Compose project **`runweave-chaos`** with [docker-compose.chaos.yml](../../docker-compose.chaos.yml) layered onto [docker-compose.yml](../../docker-compose.yml) (without `docker-compose.dev.yml`) and an untracked `.env.chaos` copied from [.env.chaos.example](../../.env.chaos.example):

- **Containers:** `runweave-chaos-postgres`, `runweave-chaos-redis`, `runweave-chaos-api`, `runweave-chaos-scheduler`, `runweave-chaos-web`, and scaled workers `runweave-chaos-worker-1..N`
- **Network:** `runweave-chaos_default`
- **Volumes:** `runweave-chaos_postgres_data`, `runweave-chaos_redis_data`, `runweave-chaos_artifacts_data`
- **Host Ports (loopback only):** `15432` (PostgreSQL), `16379` (Redis), `18080` (API), `13000` (Web)

All worker/Redis fault injection in [scripts/chaos_failure_test.py](../../scripts/chaos_failure_test.py) refuses default project names (`""`, `"runweave"`, `"default"`), verifies `--api-url` matches the isolated Compose API port, and validates `com.docker.compose.project` and `com.docker.compose.service` labels via `docker inspect` before issuing any signal.

### Workload-Aware Scheduling, Wave Pacing & Event Readiness

1. **Docker Event Recorder Readiness Handshake:** Before spawning fault injection, `DockerEventsRecorder.start()` launches `docker events` (capturing stderr safely), records `_probe_started_ns = time.time_ns()`, waits briefly (`0.15s`) for the stream to open, and triggers a uniquely tokenized read-only container `exec` probe (`docker exec <postgres-cid> test -n <probe_token>` via `probe_container_event`, retried at a spaced `2.5s` interval if needed). Fault injection is blocked until the reader thread parses a container `exec_*` JSON event matching the target Postgres container ID, Compose project (`runweave-chaos`), current probe token, and `timeNano > _probe_started_ns`; premature exit (`RuntimeError`) or timeout (`TimeoutError`, default `10s`) aborts safely.
2. **Workload Timing Budget & Controlled Waves:** `validate_workload_timing_budget()` models the complete worst-case sequential fault critical path: per-Redis-restart `fault_interval + max(1.0, redis_outage) + redis_health_timeout (30s) + redis_subscriber_timeout (15s) + docker_events_wait_timeout (5s)`, plus per-worker-kill `fault_interval + docker_events_wait_timeout (5s) + worker_kill_allowance (5s)`, plus `timing_safety_margin (15s)`. Configurations whose estimated active workload span falls below this required budget are rejected before job submission. For cohorts up to `500` jobs (`--submission-waves 0` auto -> `6` waves, default `--wave-interval-seconds 16.0`), jobs submit in controlled waves (e.g., `100` jobs in `6` waves × `16–17` jobs @ `20s`/job = `100.0s` active window >= `84.0s` worst-case budget for 1 kill + 1 Redis restart, while keeping per-job duration below the `60s` lease TTL), and large cohorts (`> 500` jobs, e.g., `10,000` jobs across `50` slot-generations @ `5.0s`/job = `250.0s` >= `225.0s` worst-case budget) default to `1` wave. Between waves, progression reacts to `fault_schedule_completed` or observable PostgreSQL `nonterminal_jobs <= min_running_threshold` rather than blind sleeps.
3. **Time-Specific Worker `SIGKILL` Correlation:** Targets only a running worker holding active cohort `RUNNING` executions, records `target_worker_id` and `target_active_executions_before`, captures `kill`/`die`/`start` daemon events, and joins `chaos_cohort` (`TEMP TABLE`) in `build_worker_kill_timeline_sql()` plus time-window overlap checks in `correlate_worker_kill_faults()`:
   - Matches exact `target_worker_id`, `container_hostname`, `TIMED_OUT` status, and cohort `job_id`.
   - Requires the execution interval `[started_at, finished_at]` to overlap the kill window `[docker_kill_utc/started_at_utc, docker_die_utc/completed_at_utc]` (rejecting pre-kill timeouts and other workers' executions).
   - Requires exact `N+1` retry recovery on a distinct worker with monotonic `lease_epoch` and terminal `final_job_status`, tracked independently per fault (`ambiguous_shared_execution_ids` must be empty).
4. **Redis Restart:** Captures `die`/`start` events, verifies cohort activity before and during the outage, verifies `redis-cli ping` (`PONG`), and verifies Pub/Sub subscriber recovery via `redis-cli --raw PUBSUB NUMSUB runweave:wakeup:workers` against the surviving worker count. Because live worker containers run with `spring.main.web-application-type=none` and do not expose HTTP `/actuator/metrics`, in-worker `runweave.worker.wakeup.received` counter increment is proven separately in [WorkerWakeupRedisResilienceIntegrationTest.java](../../backend/src/test/java/com/runweave/worker/WorkerWakeupRedisResilienceIntegrationTest.java).
5. **Failure Conditions:** The suite fails cleanly on recorder non-readiness, insufficient workload budget, drained workload before fault completion (`fault_schedule_abort_reason`), missing fault counts, idle/uncorrelated worker kills, missing `N+1` retry recovery, missing Redis `die`/`start`/`PONG`/`PUBSUB NUMSUB` evidence, lost `ACCEPTED` jobs, or `OFFLINE` run-worker capacity drift.

---

## 2. Worker Failure Timing & `restart: unless-stopped`

`worker` uses `restart: unless-stopped` in `docker-compose.yml`, and [backend/Dockerfile](../../backend/Dockerfile) launches the JVM via `exec java`. Sending `docker kill -s KILL <worker_cid>` terminates PID 1 immediately (`exit 137`) without triggering `WorkerPoller.stop()` graceful draining. In controlled experiment `20261225T162959Z-a94c2c`, Docker did **not** automatically restart the externally killed container under `unless-stopped` (`exit 137`, no `start` event): surviving workers reclaimed and completed all `50` interrupted jobs after lease expiration, manual `docker start` was required to restart the container, and `WorkerRegistrationService` registered a fresh worker identity (`<hostname>-worker-<uuid>`) afterward. Automatic container restart has not passed and is not claimed here. To hold a worker offline for a controlled downtime window regardless of restart policy, override `RUNWEAVE_CHAOS_WORKER_RESTART=no` in `.env.chaos`.

The harness streams `docker events` and queries PostgreSQL to capture six lifecycle timestamps:
1. **`t_kill`**: harness clock + Docker `kill`/`die` daemon event (`timeNano`).
2. **`t_container_restart`**: Docker `start` daemon event + `State.StartedAt`.
3. **`t_worker_registered`**: `workers.registered_at` for the new `worker_id` sharing `<hostname>`.
4. **`t_lease_reclaimed`**: `job_executions.finished_at` on the `TIMED_OUT` execution (`"Worker lease expired"`, set via PostgreSQL `clock_timestamp()`).
5. **`t_retry_start`**: `job_executions.started_at` on `attempt_number + 1`.
6. **`t_final_complete`**: `job_executions.finished_at` on the final terminal execution.

---

## 3. Workload & Honest Measurement Scope

- **Main 10,000-job workload:** `DATA_SYNC` using the verified [DataSyncJobHandler](../../backend/src/main/java/com/runweave/worker/handler/DataSyncJobHandler.java) payload contract, notably **`simulateStepDelayMs`** (not `stepDelayMs`). Default chaos calibration uses `recordCount=500`, `batchSize=100`, `simulateStepDelayMs=1000` (`5.0s` per job across 5 batches; `250.0s` estimated active window across 50 slot-generations on 4×50 slots) with `maxRetries=3`.
- **Database vs. Handler Execution Overlap:** `job_executions` proves non-overlapping database claim/finalization intervals, contiguous `attempt_number`, monotonic `lease_epoch`, and at most one `SUCCEEDED` execution per job. Because `DataSyncJobHandler` checks `ExecutionControl` cooperatively and `SIGKILL` destroys the worker JVM immediately, killed workers cannot execute handlers past `t_kill`; however, database timestamps alone cannot observe physical in-JVM handler overlap if a non-killed worker is `SIGSTOP`-paused and ignores `Thread.interrupt()`.
- **External Side Effects:** `DATA_SYNC` is an in-JVM simulation and does **not** prove external side-effect idempotency. In-process stale-worker/lease-expiry `HTTP_WEBHOOK` duplicate delivery vs. downstream `X-RunWeave-Idempotency-Key` deduplication and fencing is verified in [WebhookChaosIdempotencyIntegrationTest.java](../../backend/src/test/java/com/runweave/worker/WebhookChaosIdempotencyIntegrationTest.java) without weakening production SSRF rules (this integration test models lease expiry rather than OS `SIGKILL`).
- **Redis Integration Scope:** [WorkerWakeupRedisResilienceIntegrationTest.java](../../backend/src/test/java/com/runweave/worker/WorkerWakeupRedisResilienceIntegrationTest.java) uses a local TCP proxy for deterministic Pub/Sub reconnection testing without container port rebinding; real Redis process stop/start under persistence and `AUTH` is exercised by [scripts/chaos_failure_test.py](../../scripts/chaos_failure_test.py).

---

## 4. Abort & Cleanup Behavior (`SIGINT` / `SIGTERM`)

After preflight succeeds (`cleanup_armed = True`), terminating the harness via `SIGINT` or `SIGTERM` sets `aborted = True` (causing a non-zero exit code) and executes `finally` cleanup in the isolated `runweave-chaos` project:

- **Always on abort (with or without `--cleanup-on-abort`):** Unsent submission tasks stop cleanly (`ABORTED_BEFORE_SEND`), any stopped Redis/Postgres/worker containers are restored, and the worker service is scaled back to `--restore-workers` (`1` by default) and verified healthy (`API /actuator/health == UP`).
- **Without `--cleanup-on-abort`:** **Worker restoration is NOT job cancellation.** Any cohort jobs already persisted as `PENDING`, `QUEUED`, or `RETRY_SCHEDULED` remain in the isolated database (and restored workers continue claiming them normally).
- **With `--cleanup-on-abort`:** In addition to restoring worker scale and health, the harness queries PostgreSQL strictly for `PENDING`, `QUEUED`, and `RETRY_SCHEDULED` jobs matching `created_by = <chaos_user_id>` and `name LIKE '<run_prefix>-%'`, and cancels only those cohort jobs via `POST /v1/jobs/{id}/cancel`. Unrelated users' or historical runs' jobs are never touched, `DELETE` SQL is never used, and `RUNNING` jobs are allowed to finish or time out naturally.

---

## 5. Non-Disruptive & Execution Commands

```bash
# Validate rendered Compose names/volumes without starting containers
docker compose -p runweave-chaos --env-file .env.chaos.example \
  -f docker-compose.yml -f docker-compose.chaos.yml config

# Run Python harness unit tests & backend resilience integration tests
python3 -m unittest scripts/test_chaos_failure_test.py
mvn -f backend/pom.xml test -Dtest=WorkerWakeupRedisResilienceIntegrationTest,WebhookChaosIdempotencyIntegrationTest
```

For live execution (only when explicitly authorized): copy `.env.chaos.example` to `.env.chaos` with unique chaos secrets, start `runweave-chaos` with `--scale worker=4`, run a calibrated 100-job dry run first, then run the 10,000-job experiment:

```bash
# 100-job dry run (6 controlled waves x 16-17 jobs @ 20s/job = 100.0s active window >= 84.0s worst-case fault budget)
python3 scripts/chaos_failure_test.py \
  --compose-project runweave-chaos --env-file .env.chaos \
  --api-url http://127.0.0.1:18080/api --workers 4 \
  --job-count 100 --submission-waves 6 --wave-interval-seconds 16.0 \
  --record-count 2500 --batch-size 100 --step-delay-ms 800 \
  --max-retries 3 --worker-kills 1 --redis-restarts 1 \
  --redis-outage-seconds 5 --fault-interval-seconds 2.0 --drain-timeout 300
```

---

## 6. Measured Live Chaos Experiment Results

Executed against the isolated `runweave-chaos` Docker Compose stack (`postgres:16-alpine`, `redis:7-alpine`, `api`, `scheduler`, `web`, and `4` scaled `worker` containers, `--seed 42`):

### A. Calibrated 100-Job Dry Run (`20261225T091504Z-1d5903`)

- **Workload**: `100` `DATA_SYNC` jobs across `6` controlled waves (`16–17` jobs/wave, `recordCount=2500`, `batchSize=100`, `simulateStepDelayMs=800`, `estimated_workload_window_seconds=100.0s >= 84.0s`).
- **Outcome**: **`passed: true`**, `100/100` `ACCEPTED` (HTTP `201`), `100/100` `COMPLETED`, `0` `DEAD_LETTER`, `0` `incomplete_jobs`, `0` duplicate `SUCCEEDED`, `0` interval/epoch overlaps, `0` offline worker drift.
- **Faults**:
  - `fault-01` (`REDIS_RESTART`): `17` running executions before and during outage, `redis_healthy_after=true`, `PUBSUB NUMSUB runweave:wakeup:workers = 4/4` (`docker die 09:15:30.621Z`, `docker start 09:15:36.092Z`).
  - `fault-02` (`WORKER_SIGKILL` on `runweave-chaos-worker-4`): `1` active cohort execution timed out (`TIMED_OUT` attempt `1`, `lease_epoch=1`), reclaimed at `09:16:28.027Z`, retried at `09:16:34.014Z` on `worker-1` (`attempt=2`, `lease_epoch=2`), `COMPLETED` at `09:16:54.034Z`.

### B. Full 10,000-Job Chaos Experiment (`20261225T093640Z-2e2b54`)

- **Workload**: `10,000` `DATA_SYNC` jobs (`recordCount=500`, `batchSize=100`, `simulateStepDelayMs=1000`, `maxRetries=3`, `--workers 4`, `--worker-concurrency 50`, `--fault-interval-seconds 10.0`, `--redis-outage-seconds 5.0`, `estimated_workload_window_seconds=250.0s >= 225.0s`, `--drain-timeout 600`).
- **Outcome**: **`passed: true`**, `0` failure reasons, `10,000/10,000` `ACCEPTED` (HTTP `201`), **`10,000/10,000` `COMPLETED`**, `0` `DEAD_LETTER`, `0` `CANCELLED`, `0` `incomplete_jobs`.
- **Execution & Fencing Invariants**: `156` jobs retried (`174` `TIMED_OUT` executions, including `18` jobs interrupted across two kills that succeeded on attempt `3`; `10,000` `SUCCEEDED`), **`0` duplicate `SUCCEEDED`**, **`0` concurrent DB `RUNNING` executions per job**, **`0` non-contiguous attempt numbers**, **`0` DB interval/epoch overlaps**, **`0` DLQ mismatches**, and **`0` `OFFLINE` worker `active_jobs` drift**.
- **Per-Fault Observed Recovery**:
  - `fault-01` (`WORKER_SIGKILL` `worker-4` @ `09:37:15.854Z`): `50` timed-out executions → `50/50` retried (`COMPLETED`), `0` ambiguous.
  - `fault-02` (`WORKER_SIGKILL` `worker-2` @ `09:37:30.419Z`): `49` timed-out executions → `49/49` retried (`COMPLETED`), `0` ambiguous.
  - `fault-03` (`WORKER_SIGKILL` `worker-4` new JVM @ `09:37:44.389Z`): `25` timed-out executions → `25/25` retried (`COMPLETED`), `0` ambiguous.
  - `fault-04` (`REDIS_RESTART` @ `09:37:58.532Z`..`09:38:04.343Z`): `274` running executions / `8,669` non-terminal jobs during outage, `redis_healthy_after=true`, **`PUBSUB NUMSUB runweave:wakeup:workers = 4/4`**.
  - `fault-05` (`WORKER_SIGKILL` `worker-2` new JVM @ `09:38:25.560Z`): `50` timed-out executions → `50/50` retried (`COMPLETED`), `0` ambiguous.
  - `fault-06` (`REDIS_RESTART` @ `09:38:39.245Z`..`09:38:44.831Z`): `257` running executions / `7,297` non-terminal jobs during outage, `redis_healthy_after=true`, **`PUBSUB NUMSUB runweave:wakeup:workers = 4/4`**.
- **Production Defect Found & Fixed During Chaos Testing**: Prior run `20261225T092717Z-8ee460` surfaced a real bug in `WorkerWakeupSubscriber`: workers booting while Redis was temporarily stopped caught `RuntimeException` in `start()` and never retried `container.start()` (leaving `isListening() == false` permanently even after Redis recovered). Adding background startup recovery in `WorkerWakeupSubscriber` (`2s` reset + retry loop) resolved this; in `20261225T093640Z-2e2b54`, restarted `worker-2` registered `ACTIVE` at `09:38:39.385Z` mid-outage and automatically reached `4/4` `PUBSUB NUMSUB` subscribers once Redis came back online.
