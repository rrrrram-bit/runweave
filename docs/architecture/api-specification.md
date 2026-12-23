# RunWeave — API Specification

## 1. Overview

All APIs follow RESTful conventions under `/api/v1`.
- **Content-Type**: `application/json`
- **Authentication**: Bearer JWT Access Token in `Authorization: Bearer <token>` (except public auth endpoints and `/actuator/health`).
- **Error Format**: Standardized **RFC 7807 Problem Details** (`application/problem+json`).

---

## 2. Authentication & Authorization Model

Every endpoint enforces both **role-based access control (RBAC)** and **resource ownership checks** inside the backend service layer.

| Role | Permissions |
| :--- | :--- |
| `USER` | Register/login/logout; create, list, view, and cancel **only their own** jobs (`job.createdBy == currentUser.id`); create, list, view, pause, resume, and delete **only their own** recurring schedules; view executions and logs **only for their own jobs**; view **user-scoped** dashboard summary metrics. |
| `ADMIN` | All `USER` permissions across **all users' resources**, plus global worker fleet inspection (`/api/v1/workers`), system-wide metrics (`/api/v1/admin/dashboard/summary`), Dead-Letter Queue inspection and replay (`/api/v1/dlq/**`), and failed outbox event recovery (`/api/v1/admin/outbox/**`). |

> **Ownership & Sensitive Field Protection**:
> - Service-layer methods verify `resource.createdBy.equals(currentUser.id) || currentUser.role == Role.ADMIN`, returning `403 Forbidden` on unauthorized access.
> - Internal execution ownership fields (`leaseToken`, `leaseEpoch`, `leaseOwner`, `leaseExpiresAt`, `activeExecutionId`) are **never** exposed in `USER` responses. `leaseToken` is **never** exposed in any REST API response (including `ADMIN`).

---

## 3. Endpoints Summary

| Category | Method | Endpoint | Required Role | Scope / Ownership | Description |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Auth** | `POST` | `/api/v1/auth/register` | Public | N/A | Register a new `USER` account. |
| **Auth** | `POST` | `/api/v1/auth/login` | Public | N/A | Authenticate and receive JWT + refresh token. |
| **Auth** | `POST` | `/api/v1/auth/refresh` | Public | N/A | Rotate refresh token and issue new access token. |
| **Auth** | `POST` | `/api/v1/auth/logout` | Public (`permitAll`) | Provided `refreshToken` | Revoke the submitted refresh token hash (returns `204 No Content`). |
| **Auth** | `GET` | `/api/v1/auth/me` | Authenticated | Self | Get current user profile. |
| **Jobs** | `POST` | `/api/v1/jobs` | `USER`, `ADMIN` | Self | Create an immediate or delayed job (rate-limited via `job_create`; supports `Idempotency-Key` + payload fingerprint; returns `201` or `200` on replay). |
| **Jobs** | `GET` | `/api/v1/jobs` | `USER`, `ADMIN` | `USER`: own jobs; `ADMIN`: all (optional `userId` filter) | List jobs with filtering & pagination (cross-tenant `ADMIN` payloads are recursively redacted). |
| **Jobs** | `GET` | `/api/v1/jobs/{jobId}` | `USER`, `ADMIN` | Owner or `ADMIN` | Get job details (owners retain full payload; cross-tenant `ADMIN` payloads are recursively redacted). |
| **Jobs** | `POST` | `/api/v1/jobs/{jobId}/cancel` | `USER`, `ADMIN` | Owner or `ADMIN` | Cancel a `PENDING`, `QUEUED`, or `RETRY_SCHEDULED` job. |
| **Schedules** | `POST` | `/api/v1/schedules` | `USER`, `ADMIN` | Self | Create a recurring cron schedule (`job_schedules`; rate-limited via `schedule_create` before SSRF DNS checks). |
| **Schedules** | `GET` | `/api/v1/schedules` | `USER`, `ADMIN` | `USER`: own schedules; `ADMIN`: all | List recurring schedules (cross-tenant `ADMIN` payloads are recursively redacted). |
| **Schedules** | `GET` | `/api/v1/schedules/{scheduleId}` | `USER`, `ADMIN` | Owner or `ADMIN` | Get recurring schedule details (cross-tenant `ADMIN` payloads are recursively redacted). |
| **Schedules** | `POST` | `/api/v1/schedules/{scheduleId}/pause` | `USER`, `ADMIN` | Owner or `ADMIN` | Pause a recurring schedule (`is_active = false`). |
| **Schedules** | `POST` | `/api/v1/schedules/{scheduleId}/resume` | `USER`, `ADMIN` | Owner or `ADMIN` | Resume a schedule and recompute `next_run_at`. |
| **Schedules** | `DELETE` | `/api/v1/schedules/{scheduleId}` | `USER`, `ADMIN` | Owner or `ADMIN` | Deactivate/delete a recurring schedule (existing spawned jobs remain for audit). |
| **Executions** | `GET` | `/api/v1/jobs/{jobId}/executions` | `USER`, `ADMIN` | Parent job owner or `ADMIN` | Paginated execution attempts for a job (`attemptNumber DESC`). |
| **Artifacts** | `GET` | `/api/v1/jobs/{jobId}/artifacts` | `USER`, `ADMIN` | Parent job owner or `ADMIN` | List `READY` artifacts generated for a job (PDF/JSON/CSV; omits storage keys). |
| **Artifacts** | `GET` | `/api/v1/artifacts/{artifactId}/download` | `USER`, `ADMIN` | Parent job owner or `ADMIN` | Authenticated download stream for a `READY` artifact with `Content-Disposition` and `X-Artifact-Sha256`. |
| **Logs** | `GET` | `/api/v1/executions/{executionId}/logs` | `USER`, `ADMIN` | Parent job owner or `ADMIN` | Cursor-paginated redacted logs for an execution. |
| **Dashboard** | `GET` | `/api/v1/dashboard/summary` | `USER`, `ADMIN` | Scoped to `currentUser.id` | User-specific job status counts and active schedule count. |
| **Admin** | `GET` | `/api/v1/admin/dashboard/summary` | `ADMIN` | Global | System-wide queue depths, job counts, outbox lag, and worker fleet capacity. |
| **Admin** | `GET` | `/api/v1/admin/jobs/{jobId}` | `ADMIN` | Global | Full diagnostic job view (includes `activeExecutionId`, `leaseOwner`, `leaseEpoch`, `leaseExpiresAt`; omits `leaseToken`). |
| **Admin** | `GET` | `/api/v1/workers` | `ADMIN` | Global | Paginated list of registered workers and PostgreSQL-derived heartbeat health. |
| **Admin** | `GET` | `/api/v1/workers/{workerId}` | `ADMIN` | Global | Detailed worker capacity and heartbeat health for a single worker. |
| **Admin** | `GET` | `/api/v1/dlq` | `ADMIN` | Global | Paginated list of DLQ entries (`unresolvedOnly=true`, ordered by `failedAt DESC, id ASC`). |
| **Admin** | `GET` | `/api/v1/dlq/{dlqId}` | `ADMIN` | Global | Retrieve a single DLQ entry with sanitized `jobSnapshot` and redacted `failureReason`. |
| **Admin** | `POST` | `/api/v1/dlq/{dlqId}/replay` | `ADMIN` | Global | Transactionally mark DLQ reprocessed, reset job to `QUEUED`, and enqueue `JOB_REPLAY_ENQUEUE` via outbox. |
| **Admin** | `GET` | `/api/v1/admin/outbox` | `ADMIN` | Global | Paginated list of outbox events (`status` optional, ordered by `createdAt DESC, id ASC`). |
| **Admin** | `GET` | `/api/v1/admin/outbox/{eventId}` | `ADMIN` | Global | Detailed outbox event view (redacted `payload` and `lastError`; omits `claimToken`). |
| **Admin** | `POST` | `/api/v1/admin/outbox/{eventId}/retry` | `ADMIN` | Global | Conditionally transition a `FAILED` outbox event to `PENDING` (`retryCount = 0`). |

---

## 4. Detailed Endpoint Contracts

### 4.1 Auth Endpoints

#### `POST /api/v1/auth/register`
**Request:**
```json
{
  "email": "engineer@runweave.io",
  "password": "StrongPassword123!",
  "fullName": "Alex Rivera"
}
```
**Response (`201 Created`):**
```json
{
  "id": "550e8400-e29b-41d4-a716-446655440000",
  "email": "engineer@runweave.io",
  "fullName": "Alex Rivera",
  "role": "USER",
  "createdAt": "2026-12-08T05:45:00Z"
}
```

#### `POST /api/v1/auth/login`
**Response (`200 OK`):**
```json
{
  "accessToken": "eyJhbGciOiJIUzI1NiIs...",
  "refreshToken": "rw_rt_9f8a7b6c5d4e...",
  "tokenType": "Bearer",
  "expiresInSeconds": 900,
  "user": {
    "id": "550e8400-e29b-41d4-a716-446655440000",
    "email": "engineer@runweave.io",
    "fullName": "Alex Rivera",
    "role": "USER",
    "createdAt": "2026-12-08T05:45:00Z"
  }
}
```

#### `POST /api/v1/auth/refresh` & `POST /api/v1/auth/logout`
Both endpoints are public (`permitAll`) so expired-access-token clients can rotate or revoke a refresh token using `{ "refreshToken": "..." }`:
- `/refresh` atomically rotates the single-use opaque refresh token and returns a new `AuthResponse`. Reusing a previously rotated or revoked token revokes all active tokens sharing the same `family_id` and returns `401 Unauthorized`.
- `/logout` marks the matching `refresh_tokens.revoked_at` timestamp (idempotent) and returns `204 No Content`.

---

### 4.2 Job Management Endpoints

#### `POST /api/v1/jobs`
Creates an `IMMEDIATE` or `DELAYED` job and writes an `outbox_events` record in the same PostgreSQL transaction.
- **API Idempotency & Request Fingerprinting**:
  - Clients may pass `Idempotency-Key: <unique-client-key>` (max 128 chars).
  - The server computes a canonical **SHA-256 `idempotency_request_hash`** over `{name, jobType, priority, scheduleType, scheduledAt, maxRetries, initialBackoffMs, backoffMultiplier, timeoutMs, payload}`.
  - If `(created_by, idempotency_key)` already exists:
    - **Same hash**: Returns `200 OK` with the existing job.
    - **Different hash**: Returns `409 Conflict` (`idempotency-conflict`) to prevent silent parameter corruption.
- **SSRF Validation**: `HTTP_WEBHOOK` URLs are validated against IPv4/IPv6 restricted ranges at submission time and re-validated with DNS pinning at execution time.

**Request:**
```json
{
  "name": "Send Billing Webhook",
  "jobType": "HTTP_WEBHOOK",
  "priority": "HIGH",
  "scheduleType": "IMMEDIATE",
  "scheduledAt": null,
  "maxRetries": 3,
  "initialBackoffMs": 5000,
  "backoffMultiplier": 2.0,
  "timeoutMs": 30000,
  "payload": {
    "url": "https://api.example.com/webhooks/billing",
    "method": "POST",
    "body": {
      "invoiceId": "inv_9921"
    }
  }
}
```
**Response (`201 Created`, or `200 OK` on idempotent replay):**
```json
{
  "id": "7c9e6679-7425-40de-944b-e07fc1f90ae7",
  "scheduleId": null,
  "name": "Send Billing Webhook",
  "jobType": "HTTP_WEBHOOK",
  "priority": "HIGH",
  "status": "QUEUED",
  "scheduleType": "IMMEDIATE",
  "scheduledAt": null,
  "nextRunAt": null,
  "maxRetries": 3,
  "retryCount": 0,
  "timeoutMs": 30000,
  "idempotencyKey": "billing-inv-9921",
  "payload": {
    "url": "https://api.example.com/webhooks/billing",
    "method": "POST",
    "body": {
      "invoiceId": "inv_9921"
    }
  },
  "createdAt": "2026-12-08T05:50:00Z",
  "updatedAt": "2026-12-08T05:50:00Z"
}
```
> Note: Cross-tenant `ADMIN` reads via `/api/v1/jobs`, `/api/v1/jobs/{jobId}`, `/api/v1/schedules`, and `/api/v1/schedules/{scheduleId}` return recursively redacted `payload` objects (and cross-tenant execution reads redact `resultSummary` and `errorMessage`) without mutating persisted rows.

#### `POST /api/v1/jobs/{jobId}/cancel`
Cancels a job if `status IN ('PENDING', 'QUEUED', 'RETRY_SCHEDULED')`. Returns `409 Conflict` if `RUNNING`, `COMPLETED`, `DEAD_LETTER`, or `CANCELLED`.

---

### 4.3 Recurring Schedule Endpoints

#### `POST /api/v1/schedules`
**Request:**
```json
{
  "name": "Nightly Invoice Sync",
  "jobType": "DATA_SYNC",
  "priority": "NORMAL",
  "cronExpression": "0 0 2 * * *",
  "timezone": "America/New_York",
  "misfirePolicy": "FIRE_ONCE",
  "maxRetries": 3,
  "initialBackoffMs": 5000,
  "backoffMultiplier": 2.0,
  "timeoutMs": 120000,
  "payload": {
    "source": "stripe",
    "batchSize": 500
  }
}
```
**Response (`201 Created`):**
```json
{
  "id": "b2c3d4e5-f6a7-8901-bcde-f12345678901",
  "name": "Nightly Invoice Sync",
  "jobType": "DATA_SYNC",
  "priority": "NORMAL",
  "cronExpression": "0 0 2 * * *",
  "timezone": "America/New_York",
  "misfirePolicy": "FIRE_ONCE",
  "maxRetries": 3,
  "timeoutMs": 120000,
  "isActive": true,
  "lastRunAt": null,
  "nextRunAt": "2026-12-09T07:00:00Z",
  "payload": {
    "source": "stripe",
    "batchSize": 500
  },
  "createdAt": "2026-12-08T05:55:00Z",
  "updatedAt": "2026-12-08T05:55:00Z"
}
```

#### `GET /api/v1/jobs/{jobId}/artifacts` & `GET /api/v1/artifacts/{artifactId}/download`
Parent job owner (`job.createdBy == currentUser.id`) or `ADMIN` only (`403 Forbidden` otherwise; `404 Not Found` if missing or not in `READY` status).
- `GET /api/v1/jobs/{jobId}/artifacts` returns `READY` artifact descriptors (`id`, `filename`, `contentType`, `format`, `fileSize`, `sha256Checksum`, `status`, `createdAt`) ordered by `createdAt DESC`, omitting `storageKey` and filesystem paths. `STAGED` and `DELETING` artifacts are never exposed.
- `GET /api/v1/artifacts/{artifactId}/download` streams the `READY` file bytes with `Content-Type`, `Content-Disposition: attachment; filename="..."`, `X-Content-Type-Options: nosniff`, and `X-Artifact-Sha256`.

---

### 4.4 Executions, Logs, DLQ & Monitoring

#### `GET /api/v1/jobs/{jobId}/executions?page=0&size=20`
Parent job owner (`job.createdBy == currentUser.id`) or `ADMIN` only (`403 Forbidden` otherwise; `404 Not Found` if the job does not exist).
Executions are returned in fixed descending attempt order (`attemptNumber DESC`). Arbitrary client-supplied sorting is not supported.
Internal fencing and ownership fields (`leaseToken`, `leaseEpoch`, and internal database-only fields) are never exposed.

**Query Parameters:**
- `page`: Zero-based page index (`default = 0`, `min = 0`). Values `< 0` return `400 Bad Request` (RFC 7807 `ProblemDetail`).
- `size`: Page size (`default = 20`, `min = 1`, `max = 100`). Values `< 1` or `> 100` return `400 Bad Request`.

**Response (`200 OK`):**
```json
{
  "executions": [
    {
      "id": "a1b2c3d4-e5f6-7890-abcd-ef1234567890",
      "jobId": "7c9e6679-7425-40de-944b-e07fc1f90ae7",
      "workerId": "worker-node-1-8f2a",
      "attemptNumber": 1,
      "status": "FAILED",
      "startedAt": "2026-12-08T05:50:01Z",
      "finishedAt": "2026-12-08T05:50:06Z",
      "durationMs": 5012,
      "errorMessage": "HTTP 503 Service Unavailable from target endpoint",
      "resultSummary": null
    }
  ],
  "page": 0,
  "size": 20,
  "totalElements": 1,
  "totalPages": 1,
  "hasNext": false
}
```

#### `GET /api/v1/executions/{executionId}/logs?afterId=0&limit=100`
Parent job owner (`job.createdBy == currentUser.id`) or `ADMIN` only (`403 Forbidden` otherwise; `404 Not Found` if the execution or parent job does not exist).
Uses keyset cursor pagination ordered by log `id ASC`. Sensitive values are redacted before persistence via `LogRedactor`.

**Query Parameters:**
- `afterId`: Exclusive lower-bound log ID cursor (`default = 0`, `min = 0`). Negative values (`< 0`) return `400 Bad Request` (RFC 7807 `ProblemDetail`).
- `limit`: Maximum number of log entries to return (`default = 100`, `min = 1`, `max = 500`). Values `< 1` or `> 500` return `400 Bad Request`.

**Response (`200 OK`):**
```json
{
  "executionId": "a1b2c3d4-e5f6-7890-abcd-ef1234567890",
  "logs": [
    {
      "id": 42,
      "level": "INFO",
      "message": "Starting execution attempt 1",
      "metadata": {
        "attemptNumber": 1
      },
      "loggedAt": "2026-12-08T05:50:01Z"
    }
  ],
  "nextCursor": 42
}
```
When no newer logs exist after `afterId`, `logs` is empty and `nextCursor` equals `afterId`.

#### `GET /api/v1/dlq?unresolvedOnly=true&page=0&size=20` (`ADMIN` Only)
Lists DLQ entries ordered deterministically by `failedAt DESC, id ASC`. Supports `unresolvedOnly=true` (default, `reprocessedAt IS NULL`) and `unresolvedOnly=false` (includes historical reprocessed entries). `page` must be `>= 0` and `size` must be between `1` and `100`.

**Response (`200 OK`):**
```json
{
  "entries": [
    {
      "id": "d4e5f6a7-b8c9-0123-4567-89abcdef0123",
      "jobId": "7c9e6679-7425-40de-944b-e07fc1f90ae7",
      "lastExecutionId": "8f14e45f-ceea-467a-a8e2-29199c62c221",
      "jobSnapshot": {
        "jobId": "7c9e6679-7425-40de-944b-e07fc1f90ae7",
        "name": "webhook-notification",
        "jobType": "HTTP_WEBHOOK",
        "priority": "NORMAL",
        "scheduleType": "IMMEDIATE",
        "maxRetries": 3,
        "retryCount": 3,
        "timeoutMs": 30000,
        "payload": {
          "url": "https://api.example.com/hook",
          "headers": {
            "Authorization": "[REDACTED]"
          }
        }
      },
      "failureReason": "HTTP 502 Bad Gateway",
      "totalAttempts": 4,
      "failedAt": "2026-12-08T05:55:00Z",
      "reprocessedAt": null,
      "reprocessedBy": null
    }
  ],
  "page": 0,
  "size": 20,
  "totalElements": 1,
  "totalPages": 1,
  "hasNext": false
}
```
`stackTrace`, `leaseToken`, and all other lease credentials are omitted. `jobSnapshot` is restricted to safe metadata fields and nested `payload` values are redacted via `LogRedactor`. `failureReason` is also redacted via `LogRedactor`.

#### `GET /api/v1/dlq/{dlqId}` (`ADMIN` Only)
Returns a single `DlqEntryResponse` with the same sanitized snapshot and redacted `failureReason`. Returns `404 Not Found` if `dlqId` does not exist.

#### `POST /api/v1/dlq/{dlqId}/replay` (`ADMIN` Only)
Transactionally replays a dead-lettered job using the global lock order (`jobs -> dead_letter_jobs`) without touching Redis directly:
1. Locks the target `jobs` row (`FOR UPDATE`) and the `dead_letter_jobs` row (`FOR UPDATE`).
2. Marks `dead_letter_jobs.reprocessed_at = clock_timestamp()` and `reprocessed_by = currentAdmin.id`.
3. Conditionally transitions `jobs` from `DEAD_LETTER` to `QUEUED`, resets `retry_count = 0`, clears `next_run_at`, `active_execution_id`, `lease_owner`, `lease_token`, and `lease_expires_at`, and increments `version`. Execution attempt history (`job_executions.attempt_number`) is preserved and remains monotonically increasing.
4. Inserts a `JOB_REPLAY_ENQUEUE` event into `outbox_events` within the same transaction for asynchronous dispatch by `OutboxDispatcher`.

Returns `404 Not Found` if the DLQ entry does not exist, and `409 Conflict` if the DLQ entry was already reprocessed, the job is not in `DEAD_LETTER` status, or active execution/lease fields are non-null.

**Response (`200 OK`):**
```json
{
  "dlqId": "d4e5f6a7-b8c9-0123-4567-89abcdef0123",
  "jobId": "7c9e6679-7425-40de-944b-e07fc1f90ae7",
  "status": "QUEUED",
  "reprocessedAt": "2026-12-08T06:00:00Z",
  "reprocessedBy": "11111111-2222-3333-4444-555555555555"
}
```

#### `GET /api/v1/dashboard/summary` (`USER` & `ADMIN` — User-Scoped)
Returns dashboard metrics scoped strictly to the authenticated user (`job.createdBy == currentUser.id` / `schedule.createdBy == currentUser.id`).
Never accepts a `userId` query parameter and never exposes global worker, outbox, DLQ, or other users' metrics (even for `ADMIN`).
All `JobStatus` enum keys are always present (defaulting to `0`).

**Response (`200 OK`):**
```json
{
  "totalJobs": 12,
  "jobCountsByStatus": {
    "PENDING": 1,
    "QUEUED": 2,
    "RUNNING": 1,
    "RETRY_SCHEDULED": 0,
    "COMPLETED": 7,
    "DEAD_LETTER": 1,
    "CANCELLED": 0
  },
  "activeSchedules": 2,
  "totalSchedules": 3
}
```

#### `GET /api/v1/admin/dashboard/summary` (`ADMIN` Only — System-Wide)
Protected by both URL-level (`/api/v1/admin/**`) and method-level (`@PreAuthorize("hasRole('ADMIN')")`) `ADMIN` authorization (`401` unauthenticated, `403` for `USER`).
Returns authoritative PostgreSQL aggregates for global jobs, active schedules, worker fleet capacity, outbox backlog, and unresolved DLQ count:

- **Worker Capacity Semantics:**
  - `activeWorkerCapacity`, `activeWorkerJobs`, and `availableCapacity = SUM(GREATEST(maxConcurrency - activeJobs, 0))` are computed across `ACTIVE` workers only.
  - `DRAINING` and `OFFLINE` workers never contribute to `availableCapacity` for new claims; their active execution counts are reported separately via `drainingWorkerJobs` and `offlineWorkerJobs`.
- **Outbox Age Semantics:**
  - `oldestPendingAgeSeconds` is calculated from the oldest `PENDING` outbox row (`ORDER BY created_at ASC LIMIT 1`) against PostgreSQL `clock_timestamp()`, clamped at `>= 0`, and returns `0` when no `PENDING` events exist.

**Response (`200 OK`):**
```json
{
  "totalJobs": 42,
  "jobCountsByStatus": {
    "PENDING": 2,
    "QUEUED": 5,
    "RUNNING": 3,
    "RETRY_SCHEDULED": 1,
    "COMPLETED": 28,
    "DEAD_LETTER": 2,
    "CANCELLED": 1
  },
  "activeSchedules": 6,
  "workers": {
    "activeWorkers": 2,
    "drainingWorkers": 1,
    "offlineWorkers": 1,
    "activeWorkerCapacity": 100,
    "activeWorkerJobs": 3,
    "availableCapacity": 97,
    "drainingWorkerJobs": 1,
    "offlineWorkerJobs": 0
  },
  "outbox": {
    "countsByStatus": {
      "PENDING": 2,
      "PROCESSING": 1,
      "PUBLISHED": 38,
      "FAILED": 1
    },
    "oldestPendingAgeSeconds": 4
  },
  "unresolvedDlqCount": 2
}
```

#### `GET /api/v1/workers?page=0&size=20` (`ADMIN` Only)
Returns a bounded page of registered workers ordered deterministically by `lastHeartbeatAt DESC, id ASC`.
Worker state and heartbeat health are derived from PostgreSQL (`workers.last_heartbeat_at` and `runweave.worker.heartbeat-ttl-seconds`).

**Query Parameters:**
- `page`: Zero-based page index (`default = 0`, `min = 0`). Values `< 0` return `400 Bad Request` (RFC 7807 `ProblemDetail`).
- `size`: Page size (`default = 20`, `min = 1`, `max = 100`). Values `< 1` or `> 100` return `400 Bad Request`.

**Heartbeat Health Semantics:**
- `availableCapacity = max(0, maxConcurrency - activeJobs)`
- `heartbeatAgeSeconds = max(0, secondsBetween(lastHeartbeatAt, currentTime))`
- `heartbeatHealthy = true` when `status` is `ACTIVE` or `DRAINING` and `lastHeartbeatAt` is within `runweave.worker.heartbeat-ttl-seconds`; `false` when stale or when `status` is `OFFLINE`.

**Response (`200 OK`):**
```json
{
  "workers": [
    {
      "id": "worker-node-1-8f2a",
      "hostname": "worker-node-1",
      "status": "ACTIVE",
      "version": "1.0.0",
      "registeredAt": "2026-12-10T09:00:00Z",
      "lastHeartbeatAt": "2026-12-10T09:15:00Z",
      "maxConcurrency": 50,
      "activeJobs": 4,
      "availableCapacity": 46,
      "heartbeatAgeSeconds": 5,
      "heartbeatHealthy": true
    }
  ],
  "page": 0,
  "size": 20,
  "totalElements": 1,
  "totalPages": 1,
  "hasNext": false
}
```

#### `GET /api/v1/workers/{workerId}` (`ADMIN` Only)
Returns capacity and PostgreSQL-authoritative heartbeat health for a single worker (`404 Not Found` if missing, `403 Forbidden` for non-admin `USER`, `401 Unauthorized` if unauthenticated).

**Response (`200 OK`):**
```json
{
  "id": "worker-node-1-8f2a",
  "hostname": "worker-node-1",
  "status": "DRAINING",
  "version": "1.0.0",
  "registeredAt": "2026-12-10T09:00:00Z",
  "lastHeartbeatAt": "2026-12-10T09:15:00Z",
  "maxConcurrency": 50,
  "activeJobs": 2,
  "availableCapacity": 48,
  "heartbeatAgeSeconds": 5,
  "heartbeatHealthy": true
}
```

#### `GET /api/v1/admin/outbox?status=FAILED&page=0&size=20` (`ADMIN` Only)
Returns a paginated list of outbox events ordered deterministically by `createdAt DESC, id ASC`. Protected by both URL-level (`/api/v1/admin/**`) and method-level (`@PreAuthorize("hasRole('ADMIN')")`) authorization.

**Query Parameters:**
- `status`: Optional `OutboxStatus` filter (`PENDING`, `PROCESSING`, `PUBLISHED`, `FAILED`). Invalid enum values return `400 Bad Request` (RFC 7807 `ProblemDetail`).
- `page`: Zero-based page index (`default = 0`, `min = 0`). Values `< 0` return `400 Bad Request`.
- `size`: Page size (`default = 20`, `min = 1`, `max = 100`). Values `< 1` or `> 100` return `400 Bad Request`.

`claimToken` is never exposed. `payload` is recursively sanitized via `LogRedactor.redactMetadata(...)` and `lastError` is redacted via `LogRedactor.redact(...)`.

**Response (`200 OK`):**
```json
{
  "events": [
    {
      "id": "a1b2c3d4-e5f6-7890-abcd-ef1234567890",
      "aggregateType": "JOB",
      "aggregateId": "7c9e6679-7425-40de-944b-e07fc1f90ae7",
      "eventType": "JOB_ENQUEUE_READY",
      "payload": {
        "jobId": "7c9e6679-7425-40de-944b-e07fc1f90ae7",
        "priority": "HIGH"
      },
      "status": "FAILED",
      "retryCount": 10,
      "maxRetries": 10,
      "nextAttemptAt": "2026-12-10T09:10:00Z",
      "lastError": "Redis connection refused",
      "lockedBy": null,
      "lockedUntil": null,
      "createdAt": "2026-12-10T09:00:00Z",
      "publishedAt": null
    }
  ],
  "page": 0,
  "size": 20,
  "totalElements": 1,
  "totalPages": 1,
  "hasNext": false
}
```

#### `GET /api/v1/admin/outbox/{eventId}` (`ADMIN` Only)
Returns a single `OutboxEventResponse` with redacted `payload` and `lastError` and without `claimToken`. Returns `404 Not Found` if `eventId` does not exist.

#### `POST /api/v1/admin/outbox/{eventId}/retry` (`ADMIN` Only)
Manually transitions an eligible `FAILED` outbox event back to `PENDING` for asynchronous dispatch by `OutboxDispatcher`:
1. Acquires a row lock (`SELECT * FROM outbox_events WHERE id = :id FOR UPDATE`). Returns `404 Not Found` if missing.
2. Verifies `status == FAILED` and `claim_token IS NULL AND locked_by IS NULL AND locked_until IS NULL`. Otherwise returns `409 Conflict` (`PENDING`, `PROCESSING`, `PUBLISHED`, or unexpected claim metadata).
3. Executes a conditional `UPDATE ... WHERE id = :id AND status = 'FAILED' AND claim_token IS NULL AND locked_by IS NULL AND locked_until IS NULL RETURNING next_attempt_at` setting `status = 'PENDING'`, `retry_count = 0`, `next_attempt_at = clock_timestamp()`.
4. Never publishes directly to Redis inside the admin transaction and never overwrites a live `PROCESSING` claim.

**Retry Budget & Diagnostic Semantics:**
- `retryCount` is reset to `0` to grant a fresh dispatch cycle (representing attempts within the current dispatch cycle rather than lifetime attempts).
- `lastError` is preserved across manual retry so operators retain the most recent failure diagnostic until a subsequent dispatch attempt fails and overwrites it.
- `id`, `aggregateType`, `aggregateId`, `eventType`, `payload`, `maxRetries`, and `createdAt` remain unchanged.

**Response (`200 OK`):**
```json
{
  "id": "a1b2c3d4-e5f6-7890-abcd-ef1234567890",
  "status": "PENDING",
  "retryCount": 0,
  "nextAttemptAt": "2026-12-10T09:20:00Z"
}
```

---

### 4.8 Observability & Actuator Endpoints

| Endpoint | Access | Notes |
| :--- | :--- | :--- |
| `GET /actuator/health` | Public (`permitAll`) | Returns `status` (`UP`/`DOWN`). Component details (`db`, `redis`) are visible only when authenticated as `ADMIN`. |
| `GET /actuator/health/liveness` | Public (`permitAll`) | Kubernetes liveness probe (no internal component details exposed). |
| `GET /actuator/health/readiness` | Public (`permitAll`) | Kubernetes readiness probe (no internal component details exposed). |
| `GET /actuator/info` | Public (`permitAll`) | Safe Maven `build-info` metadata (`artifact`, `name`, `version`, `time`, `group`). No environment variables or secrets. |
| `GET /actuator/metrics` | `ADMIN` Only | Micrometer metric catalog (`401` unauthenticated, `403` for `USER`). |
| `GET /actuator/prometheus` | `ADMIN` Only | Prometheus scrape endpoint (`401` unauthenticated, `403` for `USER`). |

**Custom RunWeave Micrometer Metrics:**

| Metric Name | Type | Tags | Semantics |
| :--- | :--- | :--- | :--- |
| `runweave.outbox.events` | Gauge | `status` (`PENDING`, `PROCESSING`, `PUBLISHED`, `FAILED`) | Read-only PostgreSQL count of outbox events per status. |
| `runweave.outbox.oldest.pending.age` | Gauge (`seconds`) | — | Age in whole seconds of the oldest `PENDING` outbox event using `clock_timestamp()` (`0` when none). |
| `runweave.outbox.dispatch.failures` | Counter | — | Incremented once per failed `OutboxDispatcher` publish attempt after `markFailedAttempt` updates the claimed row (`updated > 0`). |
| `runweave.dlq.unresolved` | Gauge | — | Count of unresolved `dead_letter_jobs` (`reprocessed_at IS NULL`). |
| `runweave.worker.capacity.available` | Gauge | — | Spare concurrency slots (`SUM(GREATEST(max_concurrency - active_jobs, 0))`) across `ACTIVE` workers only. |
| `runweave.worker.active.jobs` | Gauge | — | Total `active_jobs` assignments across `ACTIVE`, `DRAINING`, and `OFFLINE` workers. |

**Security Across Runtime Profiles:**
- `api` and `all` profiles enforce Actuator and REST API RBAC through `SecurityConfig`.
- Standalone `scheduler` and `worker` profiles default to `spring.main.web-application-type: none`; when management HTTP endpoints are enabled (`SPRING_MAIN_WEB_APPLICATION_TYPE=servlet`), `ManagementSecurityConfig` enforces stateless JWT security (using `RUNWEAVE_JWT_SECRET`): `/actuator/health`, `/actuator/health/**`, and `/actuator/info` are public, `/actuator/**` requires `ADMIN`, and all unmatched routes are denied (`denyAll()`).

**Metric Cardinality & Prometheus Query Guidance:**
- All metric tags are strictly bounded (`application` and `OutboxStatus` enum `status`) and contain no per-user, per-job, per-worker, or sensitive identifiers (`jobId`, `executionId`, `workerId`, `userId`, `email`, payloads, or tokens).
- Outbox, DLQ, and worker aggregate gauges (`runweave.outbox.events`, `runweave.outbox.oldest.pending.age`, `runweave.dlq.unresolved`, `runweave.worker.capacity.available`, `runweave.worker.active.jobs`) are cluster-wide PostgreSQL readings repeated by each runtime instance that registers them. **Do not `sum()` duplicate global gauge readings across targets**; deduplicate with `max by (application)` (or `max by (application, status)` for `runweave_outbox_events`), e.g.:
  - `max by (application, status) (runweave_outbox_events)`
  - `max by (application) (runweave_dlq_unresolved)`
  - `max by (application) (runweave_worker_capacity_available)`
- `runweave.outbox.dispatch.failures` is an event counter recorded by `scheduler` (and `all`) instances and **should be summed across scheduler targets**, e.g.:
  - `sum by (application) (rate(runweave_outbox_dispatch_failures_total[5m]))`

---

## 5. Standard Error Responses (RFC 7807)

```json
{
  "type": "https://runweave.io/errors/idempotency-conflict",
  "title": "Idempotency Key Conflict",
  "status": 409,
  "detail": "Idempotency-Key was previously used with a different request payload",
  "instance": "/api/v1/jobs",
  "timestamp": "2026-12-08T05:52:00Z"
}
```

| HTTP Status | Scenario |
| :--- | :--- |
| `400 Bad Request` | Bean validation failure, malformed JSON, invalid cron/timezone, invalid sort/pagination parameter, payload depth/size violation, or SSRF-blocked webhook URL. |
| `401 Unauthorized` | Missing, expired, or invalid JWT access token, or invalid/reused refresh token. |
| `403 Forbidden` | Non-admin accessing `/api/v1/workers`, `/api/v1/dlq`, `/api/v1/admin/**`, or accessing another user's job/schedule/artifact/logs. |
| `404 Not Found` | Resource does not exist (or artifact is not `READY`). |
| `409 Conflict` | Invalid state transition, `Idempotency-Key` payload mismatch, optimistic locking conflict, unique constraint conflict, or retrying an already reprocessed DLQ entry. |
| `429 Too Many Requests` | Per-IP auth rate limit (`auth_register`, `auth_login`, `auth_refresh`) or per-user creation rate limit (`job_create`, `schedule_create`) exceeded; includes `Retry-After` header. |
