#!/usr/bin/env python3
"""Isolated Phase 3 chaos/failure-recovery harness for RunWeave (Python stdlib only).

Runs exclusively against an isolated Docker Compose project (default: `runweave-chaos`)
with independent PostgreSQL, Redis, artifact volumes, container names, and ports.
Submits a cohort of unique DATA_SYNC jobs using deterministic Idempotency-Key values,
injects randomized worker SIGKILL crashes and Redis stop/start outages while jobs
are actively executing, records UTC + monotonic + Docker daemon fault timestamps,
and audits run-scoped PostgreSQL reconciliation state.

Explicit scope & limitations:
- DATA_SYNC executes deterministic simulated batches (`simulateStepDelayMs`) and does
  NOT prove external downstream side-effect idempotency (see `WebhookChaosIdempotencyIntegrationTest`).
- `job_executions` checks prove database claim/finalization interval non-overlap and at
  most one SUCCEEDED execution; they cannot directly observe in-JVM handler overlap if a
  non-killed worker is paused and ignores Thread.interrupt().
"""

from __future__ import annotations

import argparse
import concurrent.futures
import csv
import dataclasses
import datetime as dt
import getpass
import json
import os
import pathlib
import random
import signal
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from typing import Any, Sequence

TERMINAL_JOB_STATUSES = frozenset({"COMPLETED", "DEAD_LETTER", "CANCELLED"})
CANCELLABLE_JOB_STATUSES = frozenset({"PENDING", "QUEUED", "RETRY_SCHEDULED"})
DISALLOWED_DEFAULT_PROJECTS = frozenset({"", "runweave", "default"})
WAKEUP_CHANNEL = "runweave:wakeup:workers"
SUBMISSION_CLASS_ACCEPTED = "ACCEPTED"
SUBMISSION_CLASS_AMBIGUOUS = "AMBIGUOUS"
SUBMISSION_CLASS_REJECTED = "REJECTED"


@dataclasses.dataclass(frozen=True)
class ContainerInfo:
    container_id: str
    name: str
    service: str
    project: str
    hostname: str
    running: bool
    started_at_raw: str | None
    restart_policy: str = ""


@dataclasses.dataclass(frozen=True)
class ActiveWorkerExecutions:
    hostname: str
    worker_id: str
    running_executions: int


@dataclasses.dataclass(frozen=True)
class CohortActivity:
    total_persisted: int
    running_jobs: int
    nonterminal_jobs: int
    running_executions: int
    by_worker: tuple[ActiveWorkerExecutions, ...] = ()


@dataclasses.dataclass(frozen=True)
class ReclaimedExecutionTrace:
    timed_out_execution_id: str
    job_id: str
    timed_out_worker_id: str
    timed_out_hostname: str
    timed_out_status: str
    timed_out_attempt_number: int
    timed_out_lease_epoch: int
    timed_out_started_at_utc: str
    timed_out_finished_at_utc: str
    retry_attempt_number: int | None
    retry_lease_epoch: int | None
    retry_started_at_utc: str
    retry_worker_id: str
    retry_status: str
    final_finished_at_utc: str
    final_job_status: str


@dataclasses.dataclass(frozen=True)
class SubmissionRecord:
    index: int
    name: str
    idempotency_key: str
    job_id: str | None
    http_status: int | None
    error: str | None
    submitted_at_utc: str
    submitted_at_monotonic: float

    @property
    def classification(self) -> str:
        return classify_submission_outcome(self.http_status, self.error, self.job_id)


@dataclasses.dataclass(frozen=True)
class FaultEvent:
    fault_id: str
    fault_type: str  # WORKER_SIGKILL | REDIS_RESTART
    target_service: str
    container_id: str
    container_name: str
    container_hostname: str
    started_at_utc: str
    started_at_monotonic: float
    completed_at_utc: str
    completed_at_monotonic: float
    cohort_running_executions_before: int = 0
    cohort_running_executions_during_outage: int | None = None
    cohort_nonterminal_jobs_during_outage: int | None = None
    cohort_active_during_fault: bool = False
    target_worker_id: str | None = None
    target_active_executions_before: int = 0
    redis_healthy_after: bool | None = None
    redis_wakeup_channel: str | None = None
    redis_wakeup_subscribers_after: int | None = None
    expected_redis_wakeup_subscribers: int | None = None
    docker_kill_utc: str | None = None
    docker_die_utc: str | None = None
    docker_start_utc: str | None = None
    notes: str = ""


@dataclasses.dataclass(frozen=True)
class DbAuditSummary:
    expected_count: int
    accepted_count: int
    accepted_missing_jobs: int
    accepted_id_mismatches: int
    ambiguous_count: int
    ambiguous_persisted_jobs: int
    ambiguous_unpersisted_jobs: int
    rejected_count: int
    rejected_unexpected_persisted_jobs: int
    persisted_count: int
    unexpected_prefixed_jobs: int
    status_counts: dict[str, int]
    completed_jobs: int
    dead_letter_jobs: int
    cancelled_jobs: int
    incomplete_jobs: int
    jobs_retried: int
    total_retries: int
    execution_status_counts: dict[str, int]
    duplicate_succeeded_jobs: int
    concurrent_db_running_jobs: int
    non_contiguous_attempt_jobs: int
    db_execution_interval_overlap_jobs: int
    dlq_mismatch_jobs: int
    outbox_status_counts: dict[str, int]
    unhealthy_offline_worker_drift_count: int


class ApiClientError(RuntimeError):
    """Raised on HTTP or transport failure from the RunWeave API."""

    def __init__(self, message: str, http_status: int | None = None) -> None:
        super().__init__(message)
        self.http_status = http_status


def validate_isolated_project(project_name: str) -> str:
    """Ensure the harness never targets the default/development Compose project."""
    normalized = project_name.strip()
    if normalized.lower() in DISALLOWED_DEFAULT_PROJECTS:
        raise ValueError(
            f"Refusing to run chaos against disallowed project {project_name!r}. "
            "Use an isolated Compose project such as 'runweave-chaos'."
        )
    return normalized


def classify_submission_outcome(
    http_status: int | None, error: str | None, job_id: str | None
) -> str:
    """Classify client submission into ACCEPTED, REJECTED, or AMBIGUOUS."""
    if http_status in (200, 201) and job_id:
        return SUBMISSION_CLASS_ACCEPTED
    if error == "ABORTED_BEFORE_SEND" or http_status == 429:
        return SUBMISSION_CLASS_REJECTED
    if http_status is not None and 400 <= http_status < 500:
        return SUBMISSION_CLASS_REJECTED
    return SUBMISSION_CLASS_AMBIGUOUS


def compute_submission_stats(submissions: Sequence[SubmissionRecord]) -> dict[str, Any]:
    """Summarize submission outcomes by classification and HTTP status."""
    by_class = {
        SUBMISSION_CLASS_ACCEPTED: 0,
        SUBMISSION_CLASS_AMBIGUOUS: 0,
        SUBMISSION_CLASS_REJECTED: 0,
    }
    by_status: dict[str, int] = {}
    for sub in submissions:
        cls = sub.classification
        by_class[cls] = by_class.get(cls, 0) + 1
        if sub.error == "ABORTED_BEFORE_SEND":
            st_key = "ABORTED_BEFORE_SEND"
        elif sub.http_status is not None:
            st_key = str(sub.http_status)
        else:
            st_key = "TRANSPORT_ERROR"
        by_status[st_key] = by_status.get(st_key, 0) + 1
    return {
        "total_planned": len(submissions),
        "by_classification": by_class,
        "by_http_status": by_status,
    }


def parse_host_port(raw_endpoint: str) -> tuple[str, int]:
    """Parse Compose `port` output (e.g. '127.0.0.1:18080') into (host, port)."""
    text = raw_endpoint.strip().splitlines()[0].strip()
    if text.startswith("["):
        close = text.find("]")
        if close <= 1 or not text[close + 1 :].startswith(":"):
            raise ValueError(f"Malformed IPv6 host:port endpoint: {raw_endpoint!r}")
        return text[1:close], int(text[close + 2 :])
    if ":" not in text:
        raise ValueError(f"Malformed host:port endpoint: {raw_endpoint!r}")
    host, port_str = text.rsplit(":", 1)
    return host, int(port_str)


def validate_api_url_matches_compose(
    api_url: str, compose_published_endpoint: str | None
) -> None:
    """Verify `--api-url` resolves to a loopback endpoint matching the isolated Compose API container."""
    parsed = urllib.parse.urlparse(api_url)
    if parsed.scheme not in ("http", "https") or not parsed.hostname:
        raise ValueError(f"Invalid --api-url: {api_url!r}")
    api_host = parsed.hostname.lower()
    if api_host not in ("127.0.0.1", "localhost", "::1"):
        raise ValueError(
            f"Refusing non-loopback --api-url {api_url!r} for isolated local chaos execution."
        )
    api_port = parsed.port or (443 if parsed.scheme == "https" else 80)
    if compose_published_endpoint is None:
        raise ValueError(
            "Isolated Compose API service has no published loopback port; cannot verify target API."
        )
    _, published_port = parse_host_port(compose_published_endpoint)
    if api_port != published_port:
        raise ValueError(
            f"--api-url port {api_port} does not match isolated Compose API port {published_port} "
            f"(endpoint={compose_published_endpoint!r}). Refusing to risk targeting the wrong stack."
        )


def build_data_sync_chaos_payload(
    *,
    name: str,
    priority: str = "NORMAL",
    source: str = "chaos-src",
    destination: str = "chaos-dst",
    record_count: int = 500,
    batch_size: int = 100,
    step_delay_ms: int = 200,
    max_retries: int = 3,
    timeout_ms: int = 300_000,
) -> dict[str, Any]:
    """Validate and construct a CreateJobRequest using DataSyncJobHandler's simulateStepDelayMs contract."""
    if not name or not name.strip():
        raise ValueError("Job name must not be blank")
    if len(name) > 200:
        raise ValueError("Job name must not exceed 200 characters")
    if priority not in ("CRITICAL", "HIGH", "NORMAL", "LOW"):
        raise ValueError(f"Unsupported priority: {priority}")
    if not source or not source.strip():
        raise ValueError("DATA_SYNC source must not be blank")
    if not destination or not destination.strip():
        raise ValueError("DATA_SYNC destination must not be blank")
    if not 0 <= record_count <= 1_000_000:
        raise ValueError("recordCount must be between 0 and 1,000,000")
    if not 1 <= batch_size <= 10_000:
        raise ValueError("batchSize must be between 1 and 10,000")
    if not 0 <= step_delay_ms <= 5_000:
        raise ValueError("simulateStepDelayMs must be between 0 and 5,000")
    if not 0 <= max_retries <= 20:
        raise ValueError("maxRetries must be between 0 and 20")
    if not 1_000 <= timeout_ms <= 3_600_000:
        raise ValueError("timeoutMs must be between 1,000 and 3,600,000")

    return {
        "name": name,
        "jobType": "DATA_SYNC",
        "priority": priority,
        "scheduleType": "IMMEDIATE",
        "maxRetries": max_retries,
        "timeoutMs": timeout_ms,
        "payload": {
            "source": source,
            "destination": destination,
            "recordCount": record_count,
            "batchSize": batch_size,
            "simulateStepDelayMs": step_delay_ms,
        },
    }


def utc_now_iso() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat()


def parse_utc_timestamp(raw: str | None) -> dt.datetime | None:
    if raw is None:
        return None
    text = raw.strip()
    if not text:
        return None
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    parsed = dt.datetime.fromisoformat(text)
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=dt.timezone.utc)
    return parsed.astimezone(dt.timezone.utc)


def parse_docker_inspect_container(
    payload: dict[str, Any], *, expected_project: str, expected_service: str
) -> ContainerInfo:
    """Validate Docker container metadata against expected Compose project and service labels."""
    config = payload.get("Config") or {}
    labels = config.get("Labels") or {}
    project = labels.get("com.docker.compose.project", "")
    service = labels.get("com.docker.compose.service", "")
    if project != expected_project or service != expected_service:
        raise RuntimeError(
            f"Safety abort: container {payload.get('Id', '')[:12]} belongs to project={project!r}, "
            f"service={service!r}, expected project={expected_project!r}, service={expected_service!r}"
        )
    state = payload.get("State") or {}
    host_cfg = payload.get("HostConfig") or {}
    restart_cfg = host_cfg.get("RestartPolicy") or {}
    return ContainerInfo(
        container_id=str(payload["Id"]),
        name=str(payload.get("Name", "")).lstrip("/"),
        service=service,
        project=project,
        hostname=str(config.get("Hostname", "")),
        running=bool(state.get("Running", False)),
        started_at_raw=state.get("StartedAt"),
        restart_policy=str(restart_cfg.get("Name", "") or ""),
    )


def format_psql_value(val: str | None) -> str:
    if val is None:
        return "\\N"
    return val.replace("\\", "\\\\").replace("\t", " ").replace("\n", " ").replace("\r", " ")


def build_cohort_stdin_tsv(submissions: Sequence[SubmissionRecord]) -> str:
    """Encode (idx, idempotency_key, submitted_job_id, submission_class) rows for psql COPY FROM STDIN."""
    lines: list[str] = []
    for item in submissions:
        lines.append(
            f"{item.index}\t{format_psql_value(item.idempotency_key)}\t"
            f"{format_psql_value(item.job_id)}\t{format_psql_value(item.classification)}"
        )
    return "\n".join(lines) + ("\n" if lines else "")


def _sql_quote(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def build_abort_cancellable_jobs_sql(*, chaos_user_id: str, run_prefix: str) -> str:
    """Return non-terminal cancellable job IDs belonging strictly to this user and run prefix."""
    uid = str(uuid.UUID(chaos_user_id))
    quoted_prefix = _sql_quote(run_prefix)
    return (
        "SELECT id::text FROM jobs "
        f"WHERE created_by = '{uid}'::uuid "
        f"AND name LIKE {quoted_prefix} || '-%' "
        "AND status IN ('PENDING', 'QUEUED', 'RETRY_SCHEDULED') "
        "ORDER BY created_at ASC;"
    )


def build_cohort_activity_sql(*, chaos_user_id: str, run_prefix: str) -> str:
    """Query current persisted/running cohort state and RUNNING executions per worker instance."""
    uid = str(uuid.UUID(chaos_user_id))
    quoted_prefix = _sql_quote(run_prefix)
    return f"""
WITH scoped_jobs AS (
    SELECT j.id, j.status
    FROM jobs j
    WHERE j.created_by = '{uid}'::uuid
      AND j.name LIKE {quoted_prefix} || '-%'
),
running_execs AS (
    SELECT e.worker_id, w.hostname
    FROM job_executions e
    JOIN scoped_jobs sj ON sj.id = e.job_id
    JOIN workers w ON w.id = e.worker_id
    WHERE e.status = 'RUNNING'
)
SELECT 'COHORT_ACTIVITY',
       (SELECT COUNT(*)::bigint FROM scoped_jobs),
       (SELECT COUNT(*) FILTER (WHERE status = 'RUNNING')::bigint FROM scoped_jobs),
       (SELECT COUNT(*) FILTER (WHERE status IN ('PENDING', 'QUEUED', 'RUNNING', 'RETRY_SCHEDULED'))::bigint FROM scoped_jobs),
       (SELECT COUNT(*)::bigint FROM running_execs);

WITH scoped_jobs AS (
    SELECT j.id
    FROM jobs j
    WHERE j.created_by = '{uid}'::uuid
      AND j.name LIKE {quoted_prefix} || '-%'
)
SELECT 'WORKER_EXEC',
       w.hostname,
       e.worker_id,
       COUNT(*)::bigint
FROM job_executions e
JOIN scoped_jobs sj ON sj.id = e.job_id
JOIN workers w ON w.id = e.worker_id
WHERE e.status = 'RUNNING'
  AND w.status = 'ACTIVE'
GROUP BY w.hostname, e.worker_id
ORDER BY COUNT(*) DESC, w.hostname ASC, e.worker_id ASC;
""".strip()


def parse_cohort_activity_output(stdout_text: str) -> CohortActivity:
    """Parse pipe-delimited output from build_cohort_activity_sql."""
    total_persisted = 0
    running_jobs = 0
    nonterminal_jobs = 0
    running_executions = 0
    by_worker: list[ActiveWorkerExecutions] = []
    for line in stdout_text.splitlines():
        stripped = line.strip()
        if not stripped:
            continue
        parts = stripped.split("|")
        tag = parts[0]
        if tag == "COHORT_ACTIVITY":
            total_persisted = int(parts[1])
            running_jobs = int(parts[2])
            nonterminal_jobs = int(parts[3])
            running_executions = int(parts[4])
        elif tag == "WORKER_EXEC":
            by_worker.append(ActiveWorkerExecutions(
                hostname=parts[1],
                worker_id=parts[2],
                running_executions=int(parts[3]),
            ))
    return CohortActivity(
        total_persisted=total_persisted,
        running_jobs=running_jobs,
        nonterminal_jobs=nonterminal_jobs,
        running_executions=running_executions,
        by_worker=tuple(by_worker),
    )


def build_reconciliation_sql(
    *,
    chaos_user_id: str,
    run_prefix: str,
    tsv_rows: str,
    worker_hostnames: Sequence[str] = (),
    run_baseline_utc: str | None = None,
) -> str:
    """Build single-session, run-scoped PostgreSQL reconciliation SQL.

    Uses a session-scoped TEMP TABLE populated via COPY FROM STDIN so every audit query
    stays strictly scoped to this chaos cohort without creating permanent tables or scanning
    unrelated historical jobs.
    """
    uid = str(uuid.UUID(chaos_user_id))
    quoted_prefix = _sql_quote(run_prefix)

    unique_hosts = sorted({h for h in worker_hostnames if h})
    if unique_hosts:
        hosts_clause = ", ".join(_sql_quote(h) for h in unique_hosts)
        baseline_filter = (
            f" AND w.registered_at >= {_sql_quote(run_baseline_utc)}::timestamptz"
            if run_baseline_utc
            else ""
        )
        offline_drift_sql = f"""
SELECT 'OFFLINE_WORKER_DRIFT',
       COUNT(*)::bigint
FROM workers w
WHERE w.status = 'OFFLINE'
  AND w.active_jobs <> 0
  AND w.hostname IN ({hosts_clause}){baseline_filter};
""".strip()
    else:
        offline_drift_sql = "SELECT 'OFFLINE_WORKER_DRIFT', 0::bigint;"

    return f"""
CREATE TEMP TABLE chaos_cohort (
    idx              INT  NOT NULL,
    idempotency_key  TEXT PRIMARY KEY,
    submitted_job_id UUID NULL,
    submission_class TEXT NOT NULL
) ON COMMIT PRESERVE ROWS;

COPY chaos_cohort (idx, idempotency_key, submitted_job_id, submission_class) FROM STDIN WITH (FORMAT text, NULL '\\N');
{tsv_rows}\\.

WITH cohort_jobs AS (
    SELECT c.idx,
           c.idempotency_key,
           c.submitted_job_id,
           c.submission_class,
           j.id AS db_job_id
    FROM chaos_cohort c
    LEFT JOIN jobs j
      ON j.created_by = '{uid}'::uuid
     AND j.idempotency_key = c.idempotency_key
)
SELECT 'COHORT_RECON',
       COUNT(*) FILTER (WHERE submission_class = 'ACCEPTED')::bigint,
       COUNT(*) FILTER (WHERE submission_class = 'ACCEPTED' AND db_job_id IS NULL)::bigint,
       COUNT(*) FILTER (WHERE submission_class = 'ACCEPTED' AND submitted_job_id IS NOT NULL AND db_job_id IS DISTINCT FROM submitted_job_id)::bigint,
       COUNT(*) FILTER (WHERE submission_class = 'AMBIGUOUS')::bigint,
       COUNT(*) FILTER (WHERE submission_class = 'AMBIGUOUS' AND db_job_id IS NOT NULL)::bigint,
       COUNT(*) FILTER (WHERE submission_class = 'AMBIGUOUS' AND db_job_id IS NULL)::bigint,
       COUNT(*) FILTER (WHERE submission_class = 'REJECTED')::bigint,
       COUNT(*) FILTER (WHERE submission_class = 'REJECTED' AND db_job_id IS NOT NULL)::bigint
FROM cohort_jobs;

SELECT 'UNEXPECTED_PREFIXED_JOBS',
       COUNT(*)::bigint
FROM jobs j
WHERE j.created_by = '{uid}'::uuid
  AND j.name LIKE {quoted_prefix} || '-%'
  AND NOT EXISTS (
      SELECT 1 FROM chaos_cohort c WHERE c.idempotency_key = j.idempotency_key
  );

SELECT 'JOB_STATUS',
       j.status,
       COUNT(*)::bigint,
       COALESCE(SUM(j.retry_count), 0)::bigint,
       COUNT(*) FILTER (WHERE j.retry_count > 0)::bigint
FROM chaos_cohort c
JOIN jobs j
  ON j.created_by = '{uid}'::uuid
 AND j.idempotency_key = c.idempotency_key
GROUP BY j.status;

WITH scoped_jobs AS (
    SELECT j.id, j.max_retries, j.status, j.active_execution_id
    FROM chaos_cohort c
    JOIN jobs j
      ON j.created_by = '{uid}'::uuid
     AND j.idempotency_key = c.idempotency_key
)
SELECT 'EXEC_STATUS',
       e.status,
       COUNT(*)::bigint
FROM job_executions e
JOIN scoped_jobs sj ON sj.id = e.job_id
GROUP BY e.status;

WITH scoped_jobs AS (
    SELECT j.id
    FROM chaos_cohort c
    JOIN jobs j
      ON j.created_by = '{uid}'::uuid
     AND j.idempotency_key = c.idempotency_key
),
per_job AS (
    SELECT e.job_id,
           COUNT(*)::int AS total_attempts,
           COUNT(*) FILTER (WHERE e.status = 'SUCCEEDED')::int AS succ_cnt,
           COUNT(*) FILTER (WHERE e.status = 'RUNNING')::int AS run_cnt,
           MIN(e.attempt_number) AS min_attempt,
           MAX(e.attempt_number) AS max_attempt
    FROM job_executions e
    JOIN scoped_jobs sj ON sj.id = e.job_id
    GROUP BY e.job_id
),
db_overlaps AS (
    SELECT DISTINCT e1.job_id
    FROM job_executions e1
    JOIN scoped_jobs sj ON sj.id = e1.job_id
    JOIN job_executions e2
      ON e2.job_id = e1.job_id
     AND e1.attempt_number < e2.attempt_number
     AND (
         COALESCE(e1.finished_at, clock_timestamp()) > e2.started_at
         OR e1.lease_epoch >= e2.lease_epoch
     )
)
SELECT 'EXEC_ANOMALIES',
       (SELECT COUNT(*) FROM per_job WHERE succ_cnt > 1)::bigint,
       (SELECT COUNT(*) FROM per_job WHERE run_cnt > 1)::bigint,
       (SELECT COUNT(*) FROM per_job WHERE min_attempt <> 1 OR max_attempt <> total_attempts)::bigint,
       (SELECT COUNT(*) FROM db_overlaps)::bigint;

WITH scoped_jobs AS (
    SELECT j.id, j.max_retries, j.status, j.active_execution_id
    FROM chaos_cohort c
    JOIN jobs j
      ON j.created_by = '{uid}'::uuid
     AND j.idempotency_key = c.idempotency_key
)
SELECT 'DLQ_MISMATCH',
       COUNT(*)::bigint
FROM scoped_jobs sj
LEFT JOIN dead_letter_jobs d
  ON d.job_id = sj.id
 AND d.reprocessed_at IS NULL
WHERE (sj.status = 'DEAD_LETTER' AND (d.id IS NULL OR d.total_attempts <> sj.max_retries + 1 OR sj.active_execution_id IS NOT NULL))
   OR (sj.status <> 'DEAD_LETTER' AND d.id IS NOT NULL);

WITH scoped_jobs AS (
    SELECT j.id
    FROM chaos_cohort c
    JOIN jobs j
      ON j.created_by = '{uid}'::uuid
     AND j.idempotency_key = c.idempotency_key
)
SELECT 'OUTBOX_STATUS',
       o.status,
       COUNT(*)::bigint
FROM outbox_events o
JOIN scoped_jobs sj ON sj.id = o.aggregate_id
GROUP BY o.status;

{offline_drift_sql}
""".strip()


def build_worker_kill_timeline_sql(
    *,
    chaos_user_id: str,
    run_prefix: str,
    tsv_rows: str,
    killed_hostnames: Sequence[str],
) -> str:
    """Build cohort-scoped SQL correlating killed worker instances with TIMED_OUT reclamation & retries."""
    uid = str(uuid.UUID(chaos_user_id))
    quoted_prefix = _sql_quote(run_prefix)
    if not killed_hostnames:
        return "SELECT 'NO_KILLS';"
    quoted_hosts = ", ".join(_sql_quote(h) for h in sorted(set(killed_hostnames)))
    return f"""
CREATE TEMP TABLE chaos_cohort (
    idx              INT  NOT NULL,
    idempotency_key  TEXT PRIMARY KEY,
    submitted_job_id UUID NULL,
    submission_class TEXT NOT NULL
) ON COMMIT PRESERVE ROWS;

COPY chaos_cohort (idx, idempotency_key, submitted_job_id, submission_class) FROM STDIN WITH (FORMAT text, NULL '\\N');
{tsv_rows}\\.

SELECT 'WORKER_REG',
       w.hostname,
       w.id,
       w.status,
       w.active_jobs::text,
       to_char(w.registered_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"')
FROM workers w
WHERE w.hostname IN ({quoted_hosts})
ORDER BY w.registered_at ASC;

SELECT 'RECLAIMED_TRACE',
       e_to.id::text,
       e_to.job_id::text,
       e_to.worker_id,
       w_to.hostname,
       e_to.status,
       e_to.attempt_number::text,
       e_to.lease_epoch::text,
       to_char(e_to.started_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"'),
       COALESCE(to_char(e_to.finished_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"'), ''),
       COALESCE(e_next.attempt_number::text, ''),
       COALESCE(e_next.lease_epoch::text, ''),
       COALESCE(to_char(e_next.started_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"'), ''),
       COALESCE(e_next.worker_id, ''),
       COALESCE(e_next.status, ''),
       COALESCE(to_char(e_final.finished_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"'), ''),
       j.status
FROM chaos_cohort c
JOIN jobs j
  ON j.created_by = '{uid}'::uuid
 AND j.idempotency_key = c.idempotency_key
 AND j.name LIKE {quoted_prefix} || '-%'
JOIN job_executions e_to ON e_to.job_id = j.id
JOIN workers w_to ON w_to.id = e_to.worker_id
LEFT JOIN job_executions e_next
  ON e_next.job_id = e_to.job_id
 AND e_next.attempt_number = e_to.attempt_number + 1
LEFT JOIN LATERAL (
    SELECT ef.finished_at
    FROM job_executions ef
    WHERE ef.job_id = e_to.job_id
    ORDER BY ef.attempt_number DESC
    LIMIT 1
) e_final ON TRUE
WHERE w_to.hostname IN ({quoted_hosts})
  AND e_to.status = 'TIMED_OUT'
ORDER BY e_to.finished_at ASC NULLS LAST, e_to.job_id ASC, e_to.attempt_number ASC;
""".strip()


def parse_reclaimed_traces(stdout_text: str) -> list[ReclaimedExecutionTrace]:
    """Parse RECLAIMED_TRACE rows from build_worker_kill_timeline_sql."""
    traces: list[ReclaimedExecutionTrace] = []
    for line in stdout_text.splitlines():
        stripped = line.strip()
        if not stripped:
            continue
        parts = stripped.split("|")
        if parts[0] != "RECLAIMED_TRACE":
            continue
        if len(parts) != 17:
            raise ValueError(f"Expected 17 pipe fields in RECLAIMED_TRACE row, got {len(parts)}: {stripped!r}")
        traces.append(ReclaimedExecutionTrace(
            timed_out_execution_id=parts[1],
            job_id=parts[2],
            timed_out_worker_id=parts[3],
            timed_out_hostname=parts[4],
            timed_out_status=parts[5],
            timed_out_attempt_number=int(parts[6]),
            timed_out_lease_epoch=int(parts[7]),
            timed_out_started_at_utc=parts[8],
            timed_out_finished_at_utc=parts[9],
            retry_attempt_number=int(parts[10]) if parts[10] else None,
            retry_lease_epoch=int(parts[11]) if parts[11] else None,
            retry_started_at_utc=parts[12],
            retry_worker_id=parts[13],
            retry_status=parts[14],
            final_finished_at_utc=parts[15],
            final_job_status=parts[16],
        ))
    return traces


def _trace_overlaps_worker_kill(trace: ReclaimedExecutionTrace, fault: FaultEvent) -> bool:
    """Return True only when execution [started_at, finished_at] strictly overlaps the exact kill window."""
    if not fault.target_worker_id or trace.timed_out_worker_id != fault.target_worker_id:
        return False
    if trace.timed_out_hostname != fault.container_hostname:
        return False
    if trace.timed_out_status != "TIMED_OUT":
        return False

    exec_start = parse_utc_timestamp(trace.timed_out_started_at_utc)
    exec_finish = parse_utc_timestamp(trace.timed_out_finished_at_utc)
    kill_start = parse_utc_timestamp(fault.docker_kill_utc or fault.started_at_utc)
    kill_end = parse_utc_timestamp(fault.docker_die_utc or fault.docker_kill_utc or fault.completed_at_utc)
    if exec_start is None or exec_finish is None or kill_start is None or kill_end is None:
        return False

    # Execution must have been claimed before/at worker death, and timed out at/after kill initiation.
    return exec_start <= kill_end and exec_finish >= kill_start


def _trace_has_valid_retry_recovery(trace: ReclaimedExecutionTrace, killed_worker_id: str) -> bool:
    """Verify exact N+1 retry on a distinct worker instance with monotonic epoch and terminal job state."""
    if trace.retry_attempt_number != trace.timed_out_attempt_number + 1:
        return False
    if not trace.retry_worker_id or trace.retry_worker_id == killed_worker_id:
        return False
    if trace.retry_lease_epoch is None or trace.retry_lease_epoch <= trace.timed_out_lease_epoch:
        return False
    exec_finish = parse_utc_timestamp(trace.timed_out_finished_at_utc)
    retry_start = parse_utc_timestamp(trace.retry_started_at_utc)
    if exec_finish is None or retry_start is None or retry_start < exec_finish:
        return False
    return trace.final_job_status in TERMINAL_JOB_STATUSES


def correlate_worker_kill_faults(
    faults: Sequence[FaultEvent],
    traces: Sequence[ReclaimedExecutionTrace],
    *,
    cohort_job_ids: set[str] | frozenset[str] | None = None,
) -> list[dict[str, Any]]:
    """Independently correlate each WORKER_SIGKILL fault with cohort executions overlapping that exact kill event."""
    correlations: list[dict[str, Any]] = []
    claimed_execution_ids: set[str] = set()
    for fault in faults:
        if fault.fault_type != "WORKER_SIGKILL":
            continue

        same_worker_traces = [
            t for t in traces
            if fault.target_worker_id
            and t.timed_out_worker_id == fault.target_worker_id
            and (cohort_job_ids is None or t.job_id in cohort_job_ids)
        ]
        matched = [t for t in same_worker_traces if _trace_overlaps_worker_kill(t, fault)]
        excluded_pre_or_post_count = len(same_worker_traces) - len(matched)
        ambiguous_shared_ids = sorted(
            t.timed_out_execution_id for t in matched if t.timed_out_execution_id in claimed_execution_ids
        )
        for t in matched:
            claimed_execution_ids.add(t.timed_out_execution_id)

        valid_retried = [
            t for t in matched if fault.target_worker_id and _trace_has_valid_retry_recovery(t, fault.target_worker_id)
        ]
        outcome_counts: dict[str, int] = {}
        for t in matched:
            outcome_counts[t.final_job_status] = outcome_counts.get(t.final_job_status, 0) + 1
        correlations.append({
            "fault_id": fault.fault_id,
            "container_name": fault.container_name,
            "container_hostname": fault.container_hostname,
            "target_worker_id": fault.target_worker_id,
            "kill_window_start_utc": fault.docker_kill_utc or fault.started_at_utc,
            "kill_window_end_utc": fault.docker_die_utc or fault.docker_kill_utc or fault.completed_at_utc,
            "target_active_executions_before": fault.target_active_executions_before,
            "timed_out_executions": len(matched),
            "retried_executions": len(valid_retried),
            "unretried_executions": len(matched) - len(valid_retried),
            "excluded_non_overlapping_same_worker": excluded_pre_or_post_count,
            "ambiguous_shared_execution_ids": ambiguous_shared_ids,
            "final_job_status_counts": outcome_counts,
            "sample_traces": [dataclasses.asdict(t) for t in matched[:5]],
        })
    return correlations


def parse_reconciliation_output(stdout_text: str, expected_count: int) -> DbAuditSummary:
    """Parse structured pipe-delimited reconciliation query output into DbAuditSummary."""
    accepted_count = 0
    accepted_missing_jobs = 0
    accepted_id_mismatches = 0
    ambiguous_count = 0
    ambiguous_persisted_jobs = 0
    ambiguous_unpersisted_jobs = 0
    rejected_count = 0
    rejected_unexpected_persisted_jobs = 0
    unexpected_prefixed_jobs = 0
    status_counts: dict[str, int] = {}
    jobs_retried = 0
    total_retries = 0
    execution_status_counts: dict[str, int] = {}
    duplicate_succeeded_jobs = 0
    concurrent_db_running_jobs = 0
    non_contiguous_attempt_jobs = 0
    db_execution_interval_overlap_jobs = 0
    dlq_mismatch_jobs = 0
    outbox_status_counts: dict[str, int] = {}
    unhealthy_offline_worker_drift_count = 0

    for line in stdout_text.splitlines():
        stripped = line.strip()
        if not stripped:
            continue
        parts = stripped.split("|")
        tag = parts[0]
        if tag == "COHORT_RECON":
            accepted_count = int(parts[1])
            accepted_missing_jobs = int(parts[2])
            accepted_id_mismatches = int(parts[3])
            ambiguous_count = int(parts[4])
            ambiguous_persisted_jobs = int(parts[5])
            ambiguous_unpersisted_jobs = int(parts[6])
            rejected_count = int(parts[7])
            rejected_unexpected_persisted_jobs = int(parts[8])
        elif tag == "UNEXPECTED_PREFIXED_JOBS":
            unexpected_prefixed_jobs = int(parts[1])
        elif tag == "JOB_STATUS":
            st = parts[1]
            cnt = int(parts[2])
            status_counts[st] = cnt
            total_retries += int(parts[3])
            jobs_retried += int(parts[4])
        elif tag == "EXEC_STATUS":
            execution_status_counts[parts[1]] = int(parts[2])
        elif tag == "EXEC_ANOMALIES":
            duplicate_succeeded_jobs = int(parts[1])
            concurrent_db_running_jobs = int(parts[2])
            non_contiguous_attempt_jobs = int(parts[3])
            db_execution_interval_overlap_jobs = int(parts[4])
        elif tag == "DLQ_MISMATCH":
            dlq_mismatch_jobs = int(parts[1])
        elif tag == "OUTBOX_STATUS":
            outbox_status_counts[parts[1]] = int(parts[2])
        elif tag == "OFFLINE_WORKER_DRIFT":
            unhealthy_offline_worker_drift_count = int(parts[1])

    persisted_count = sum(status_counts.values())
    completed_jobs = status_counts.get("COMPLETED", 0)
    dead_letter_jobs = status_counts.get("DEAD_LETTER", 0)
    cancelled_jobs = status_counts.get("CANCELLED", 0)
    incomplete_jobs = persisted_count - completed_jobs - dead_letter_jobs - cancelled_jobs

    return DbAuditSummary(
        expected_count=expected_count,
        accepted_count=accepted_count,
        accepted_missing_jobs=accepted_missing_jobs,
        accepted_id_mismatches=accepted_id_mismatches,
        ambiguous_count=ambiguous_count,
        ambiguous_persisted_jobs=ambiguous_persisted_jobs,
        ambiguous_unpersisted_jobs=ambiguous_unpersisted_jobs,
        rejected_count=rejected_count,
        rejected_unexpected_persisted_jobs=rejected_unexpected_persisted_jobs,
        persisted_count=persisted_count,
        unexpected_prefixed_jobs=unexpected_prefixed_jobs,
        status_counts=status_counts,
        completed_jobs=completed_jobs,
        dead_letter_jobs=dead_letter_jobs,
        cancelled_jobs=cancelled_jobs,
        incomplete_jobs=incomplete_jobs,
        jobs_retried=jobs_retried,
        total_retries=total_retries,
        execution_status_counts=execution_status_counts,
        duplicate_succeeded_jobs=duplicate_succeeded_jobs,
        concurrent_db_running_jobs=concurrent_db_running_jobs,
        non_contiguous_attempt_jobs=non_contiguous_attempt_jobs,
        db_execution_interval_overlap_jobs=db_execution_interval_overlap_jobs,
        dlq_mismatch_jobs=dlq_mismatch_jobs,
        outbox_status_counts=outbox_status_counts,
        unhealthy_offline_worker_drift_count=unhealthy_offline_worker_drift_count,
    )


def resolve_submission_waves(job_count: int, requested_waves: int) -> int:
    """Resolve effective wave count (`0` defaults to 6 waves for <=500 jobs so faults stay well within budget)."""
    if job_count < 1:
        raise ValueError("job_count must be >= 1")
    if requested_waves < 0:
        raise ValueError("submission_waves must be >= 0")
    if requested_waves == 0:
        return min(job_count, 6 if job_count <= 500 else 1)
    return min(job_count, requested_waves)


def partition_submission_waves(plan: Sequence[Any], num_waves: int) -> list[list[Any]]:
    """Split planned jobs deterministically across `num_waves` non-empty waves preserving all items."""
    if num_waves < 1:
        raise ValueError("num_waves must be >= 1")
    total = len(plan)
    if total == 0:
        return []
    effective = min(total, num_waves)
    base, extra = divmod(total, effective)
    waves: list[list[Any]] = []
    cursor = 0
    for idx in range(effective):
        size = base + (1 if idx < extra else 0)
        waves.append(list(plan[cursor : cursor + size]))
        cursor += size
    return waves


def estimate_workload_window_seconds(
    *,
    job_count: int,
    workers: int,
    worker_concurrency: int,
    record_count: int,
    batch_size: int,
    step_delay_ms: int,
    num_waves: int,
    wave_interval_seconds: float,
) -> float:
    """Estimate active workload duration in seconds across overlapping waves."""
    batches = 0 if record_count <= 0 else ((record_count + batch_size - 1) // batch_size)
    single_job_sec = (batches * step_delay_ms) / 1000.0
    effective_waves = resolve_submission_waves(job_count, num_waves)
    jobs_per_wave = max(1, (job_count + effective_waves - 1) // effective_waves)
    total_slots = max(1, workers * max(1, worker_concurrency))
    slot_generations_per_wave = max(1, (jobs_per_wave + total_slots - 1) // total_slots)
    wave_runtime_sec = slot_generations_per_wave * single_job_sec
    return (effective_waves - 1) * min(max(0.0, wave_interval_seconds), wave_runtime_sec) + wave_runtime_sec


def estimate_required_fault_window_seconds(
    *,
    worker_kills: int,
    redis_restarts: int,
    fault_interval_seconds: float,
    redis_outage_seconds: float,
    redis_health_timeout_seconds: float = 30.0,
    redis_subscriber_timeout_seconds: float = 15.0,
    docker_events_wait_timeout_seconds: float = 5.0,
    worker_kill_allowance_seconds: float = 5.0,
    timing_safety_margin_seconds: float = 15.0,
) -> float:
    """Model the complete sequential critical path + configurable timeouts + safety margin."""
    if worker_kills == 0 and redis_restarts == 0:
        return 0.0
    redis_fault_cost = redis_restarts * (
        max(0.0, fault_interval_seconds)
        + max(1.0, redis_outage_seconds)
        + max(0.0, redis_health_timeout_seconds)
        + max(0.0, redis_subscriber_timeout_seconds)
        + max(0.0, docker_events_wait_timeout_seconds)
    )
    worker_kill_cost = worker_kills * (
        max(0.0, fault_interval_seconds)
        + max(0.0, docker_events_wait_timeout_seconds)
        + max(0.0, worker_kill_allowance_seconds)
    )
    return redis_fault_cost + worker_kill_cost + max(0.0, timing_safety_margin_seconds)


def validate_workload_timing_budget(
    *,
    job_count: int,
    workers: int,
    worker_concurrency: int,
    record_count: int,
    batch_size: int,
    step_delay_ms: int,
    num_waves: int,
    wave_interval_seconds: float,
    worker_kills: int,
    redis_restarts: int,
    fault_interval_seconds: float,
    redis_outage_seconds: float,
    redis_health_timeout_seconds: float = 30.0,
    redis_subscriber_timeout_seconds: float = 15.0,
    docker_events_wait_timeout_seconds: float = 5.0,
    worker_kill_allowance_seconds: float = 5.0,
    timing_safety_margin_seconds: float = 15.0,
) -> tuple[float, float]:
    """Fail upfront if configured workload duration is insufficient for worst-case fault critical path."""
    workload_sec = estimate_workload_window_seconds(
        job_count=job_count,
        workers=workers,
        worker_concurrency=worker_concurrency,
        record_count=record_count,
        batch_size=batch_size,
        step_delay_ms=step_delay_ms,
        num_waves=num_waves,
        wave_interval_seconds=wave_interval_seconds,
    )
    required_sec = estimate_required_fault_window_seconds(
        worker_kills=worker_kills,
        redis_restarts=redis_restarts,
        fault_interval_seconds=fault_interval_seconds,
        redis_outage_seconds=redis_outage_seconds,
        redis_health_timeout_seconds=redis_health_timeout_seconds,
        redis_subscriber_timeout_seconds=redis_subscriber_timeout_seconds,
        docker_events_wait_timeout_seconds=docker_events_wait_timeout_seconds,
        worker_kill_allowance_seconds=worker_kill_allowance_seconds,
        timing_safety_margin_seconds=timing_safety_margin_seconds,
    )
    if required_sec > 0.0 and workload_sec < required_sec:
        raise ValueError(
            f"Insufficient workload timing budget: estimated active workload window is {workload_sec:.1f}s "
            f"but worst-case fault critical path ({worker_kills} worker kill(s), {redis_restarts} Redis "
            f"restart(s), health={redis_health_timeout_seconds:.1f}s, sub={redis_subscriber_timeout_seconds:.1f}s, "
            f"events={docker_events_wait_timeout_seconds:.1f}s, margin={timing_safety_margin_seconds:.1f}s) "
            f"requires at least {required_sec:.1f}s. Increase --record-count/--step-delay-ms, "
            "--submission-waves, or --wave-interval-seconds."
        )
    return workload_sec, required_sec


def evaluate_chaos_suite(
    *,
    aborted: bool,
    summary: DbAuditSummary,
    faults: Sequence[FaultEvent],
    expected_worker_kills: int,
    expected_redis_restarts: int,
    worker_kill_correlations: Sequence[dict[str, Any]] | None = None,
    fault_schedule_abort_reason: str | None = None,
    docker_events_ready: bool = True,
) -> tuple[bool, list[str]]:
    """Evaluate all chaos invariants and return (passed, failure_reasons)."""
    reasons: list[str] = []
    if aborted:
        reasons.append("Suite aborted by signal")
    if (expected_worker_kills > 0 or expected_redis_restarts > 0) and not docker_events_ready:
        reasons.append("Docker event recorder was not ready before fault injection")
    if fault_schedule_abort_reason:
        reasons.append(f"Workload/fault scheduling error: {fault_schedule_abort_reason}")
    if summary.accepted_missing_jobs != 0:
        reasons.append(f"Lost {summary.accepted_missing_jobs} accepted job(s)")
    if summary.accepted_id_mismatches != 0:
        reasons.append(f"Found {summary.accepted_id_mismatches} accepted job ID mismatch(es)")
    if summary.ambiguous_unpersisted_jobs != 0:
        reasons.append(f"Found {summary.ambiguous_unpersisted_jobs} unpersisted ambiguous submission(s)")
    if summary.rejected_unexpected_persisted_jobs != 0:
        reasons.append(f"Found {summary.rejected_unexpected_persisted_jobs} unexpected persisted rejected job(s)")
    if summary.unexpected_prefixed_jobs != 0:
        reasons.append(f"Found {summary.unexpected_prefixed_jobs} unexpected run-prefixed job(s)")
    if summary.incomplete_jobs != 0:
        reasons.append(f"{summary.incomplete_jobs} persisted job(s) failed to reach terminal state")
    if summary.duplicate_succeeded_jobs != 0:
        reasons.append(f"Found {summary.duplicate_succeeded_jobs} job(s) with multiple SUCCEEDED executions")
    if summary.concurrent_db_running_jobs != 0:
        reasons.append(f"Found {summary.concurrent_db_running_jobs} job(s) with >1 RUNNING DB execution")
    if summary.non_contiguous_attempt_jobs != 0:
        reasons.append(f"Found {summary.non_contiguous_attempt_jobs} job(s) with non-contiguous attempt numbers")
    if summary.db_execution_interval_overlap_jobs != 0:
        reasons.append(f"Found {summary.db_execution_interval_overlap_jobs} job(s) with DB interval/epoch overlap")
    if summary.dlq_mismatch_jobs != 0:
        reasons.append(f"Found {summary.dlq_mismatch_jobs} DLQ invariant mismatch(es)")
    if summary.unhealthy_offline_worker_drift_count != 0:
        reasons.append(f"Found {summary.unhealthy_offline_worker_drift_count} OFFLINE run worker(s) with active_jobs != 0")

    observed_kills = sum(1 for f in faults if f.fault_type == "WORKER_SIGKILL")
    observed_redis = sum(1 for f in faults if f.fault_type == "REDIS_RESTART")
    if observed_kills != expected_worker_kills:
        reasons.append(f"Expected {expected_worker_kills} WORKER_SIGKILL fault(s), observed {observed_kills}")
    if observed_redis != expected_redis_restarts:
        reasons.append(f"Expected {expected_redis_restarts} REDIS_RESTART fault(s), observed {observed_redis}")

    corr_by_id = {c["fault_id"]: c for c in (worker_kill_correlations or [])}
    for f in faults:
        if not f.cohort_active_during_fault or f.cohort_running_executions_before <= 0:
            reasons.append(
                f"{f.fault_id} ({f.fault_type}) lacked active RUNNING cohort executions before injection"
            )
        if f.fault_type == "WORKER_SIGKILL":
            if not f.target_worker_id or f.target_active_executions_before <= 0:
                reasons.append(
                    f"{f.fault_id} (WORKER_SIGKILL) targeted worker without active cohort executions "
                    f"(worker_id={f.target_worker_id!r}, active={f.target_active_executions_before})"
                )
            if not f.docker_kill_utc or not f.docker_die_utc:
                reasons.append(f"{f.fault_id} (WORKER_SIGKILL) missing Docker kill/die daemon event timestamps")
            corr = corr_by_id.get(f.fault_id)
            if corr is None:
                reasons.append(f"{f.fault_id} (WORKER_SIGKILL) missing post-run TIMED_OUT execution correlation")
            else:
                if corr["timed_out_executions"] < 1:
                    reasons.append(
                        f"{f.fault_id} (WORKER_SIGKILL) had 0 TIMED_OUT cohort executions for killed worker "
                        f"{f.target_worker_id!r}"
                    )
                if corr["unretried_executions"] > 0:
                    reasons.append(
                        f"{f.fault_id} (WORKER_SIGKILL) had {corr['unretried_executions']} TIMED_OUT execution(s) "
                        "without correlated N+1 retry recovery"
                    )
                if corr.get("ambiguous_shared_execution_ids"):
                    reasons.append(
                        f"{f.fault_id} (WORKER_SIGKILL) had ambiguous shared execution correlation: "
                        f"{corr['ambiguous_shared_execution_ids']}"
                    )
        elif f.fault_type == "REDIS_RESTART":
            if not f.docker_die_utc or not f.docker_start_utc:
                reasons.append(f"{f.fault_id} (REDIS_RESTART) missing Docker die/start daemon event timestamps")
            if f.redis_healthy_after is not True:
                reasons.append(f"{f.fault_id} (REDIS_RESTART) failed Redis post-restart PONG health verification")
            if (f.cohort_running_executions_during_outage or 0) <= 0 and (
                f.cohort_nonterminal_jobs_during_outage or 0
            ) <= 0:
                reasons.append(
                    f"{f.fault_id} (REDIS_RESTART) recorded 0 active/non-terminal cohort jobs during Redis outage"
                )
            expected_subs = max(1, f.expected_redis_wakeup_subscribers or 1)
            observed_subs = f.redis_wakeup_subscribers_after
            if observed_subs is None or observed_subs < expected_subs:
                reasons.append(
                    f"{f.fault_id} (REDIS_RESTART) failed worker Pub/Sub reconnect check on "
                    f"{f.redis_wakeup_channel or WAKEUP_CHANNEL}: observed subscribers={observed_subs}, "
                    f"expected >= {expected_subs}"
                )

    if expected_worker_kills > 0:
        timed_out_execs = summary.execution_status_counts.get("TIMED_OUT", 0)
        if timed_out_execs == 0 or summary.jobs_retried == 0:
            reasons.append(
                "No-op worker-kill evidence: expected TIMED_OUT executions > 0 and jobs_retried > 0 "
                f"(got TIMED_OUT={timed_out_execs}, jobs_retried={summary.jobs_retried})"
            )

    return len(reasons) == 0, reasons


class RunWeaveApiClient:
    """Thread-safe stdlib HTTP client for pre-authenticated chaos submission and health checks."""

    def __init__(self, base_url: str, http_timeout_sec: float = 15.0) -> None:
        self.base_url = base_url.rstrip("/")
        self.http_timeout_sec = http_timeout_sec
        self._lock = threading.Lock()
        self._access_token: str | None = None
        self._refresh_token: str | None = None

    def login(self, email: str, password: str) -> dict[str, Any]:
        data = self._request_json(
            "POST",
            "/v1/auth/login",
            body={"email": email, "password": password},
            authenticated=False,
        )
        with self._lock:
            self._access_token = data["accessToken"]
            self._refresh_token = data.get("refreshToken")
        return data

    def refresh_before_chaos(self) -> None:
        with self._lock:
            rt = self._refresh_token
        if not rt:
            return
        data = self._request_json(
            "POST",
            "/v1/auth/refresh",
            body={"refreshToken": rt},
            authenticated=False,
        )
        with self._lock:
            self._access_token = data["accessToken"]
            self._refresh_token = data.get("refreshToken")

    def create_job(self, body: dict[str, Any], idempotency_key: str) -> tuple[int, dict[str, Any]]:
        return self._request_json_with_status(
            "POST",
            "/v1/jobs",
            body=body,
            extra_headers={"Idempotency-Key": idempotency_key},
            authenticated=True,
        )

    def get_job(self, job_id: str) -> dict[str, Any]:
        return self._request_json("GET", f"/v1/jobs/{job_id}", authenticated=True)

    def cancel_job(self, job_id: str) -> dict[str, Any]:
        return self._request_json("POST", f"/v1/jobs/{job_id}/cancel", authenticated=True)

    def get_active_workers(self) -> list[dict[str, Any]]:
        active: list[dict[str, Any]] = []
        page_num = 0
        while True:
            page = self._request_json("GET", f"/v1/workers?page={page_num}&size=100", authenticated=True)
            for worker in page.get("workers", []):
                if worker.get("status") == "ACTIVE":
                    active.append(worker)
            if not page.get("hasNext"):
                break
            page_num += 1
        return active

    def check_no_active_jobs(self) -> None:
        for st in ("PENDING", "QUEUED", "RUNNING", "RETRY_SCHEDULED"):
            page = self._request_json("GET", f"/v1/jobs?status={st}&page=0&size=1", authenticated=True)
            total = int(page.get("totalElements", 0))
            if total > 0:
                raise RuntimeError(f"Preflight failed: {total} existing {st} job(s) in isolated DB.")

    def check_api_actuator_health(self) -> str:
        root = self.base_url[:-4] if self.base_url.endswith("/api") else self.base_url
        req = urllib.request.Request(f"{root}/actuator/health", headers={"Accept": "application/json"}, method="GET")
        with urllib.request.urlopen(req, timeout=self.http_timeout_sec) as resp:
            data = json.loads(resp.read().decode("utf-8"))
            return str(data.get("status", "UNKNOWN"))

    def _request_json(
        self,
        method: str,
        path: str,
        *,
        body: dict[str, Any] | None = None,
        extra_headers: dict[str, str] | None = None,
        authenticated: bool = True,
    ) -> dict[str, Any]:
        _, parsed = self._request_json_with_status(
            method, path, body=body, extra_headers=extra_headers, authenticated=authenticated
        )
        return parsed

    def _request_json_with_status(
        self,
        method: str,
        path: str,
        *,
        body: dict[str, Any] | None = None,
        extra_headers: dict[str, str] | None = None,
        authenticated: bool = True,
    ) -> tuple[int, dict[str, Any]]:
        url = f"{self.base_url}{path}"
        headers: dict[str, str] = {"Accept": "application/json, application/problem+json"}
        if extra_headers:
            headers.update(extra_headers)
        if authenticated:
            with self._lock:
                tok = self._access_token
            if tok:
                headers["Authorization"] = f"Bearer {tok}"
        data: bytes | None = None
        if body is not None:
            headers["Content-Type"] = "application/json"
            data = json.dumps(body).encode("utf-8")
        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=self.http_timeout_sec) as resp:
                raw = resp.read().decode("utf-8")
                return resp.status, (json.loads(raw) if raw else {})
        except urllib.error.HTTPError as exc:
            detail = exc.read().decode("utf-8", errors="replace")
            raise ApiClientError(f"{method} {path} HTTP {exc.code}: {detail}", http_status=exc.code) from None
        except urllib.error.URLError as exc:
            raise ApiClientError(f"{method} {path} transport error: {exc.reason}") from exc


class ComposeChaosController:
    """Safely identifies and manipulates only containers inside the isolated Compose project."""

    def __init__(
        self,
        *,
        project_name: str,
        compose_files: Sequence[str],
        env_file: str | None,
        pg_user: str,
        pg_db: str,
    ) -> None:
        self.project_name = validate_isolated_project(project_name)
        self.compose_files = list(compose_files)
        self.env_file = env_file
        self.pg_user = pg_user
        self.pg_db = pg_db

    def _compose_cmd(self, *args: str) -> list[str]:
        cmd = ["docker", "compose", "-p", self.project_name]
        if self.env_file:
            cmd.extend(["--env-file", self.env_file])
        for cf in self.compose_files:
            cmd.extend(["-f", cf])
        cmd.extend(args)
        return cmd

    def get_published_endpoint(self, service: str, internal_port: int) -> str | None:
        proc = subprocess.run(
            self._compose_cmd("port", service, str(internal_port)),
            capture_output=True,
            text=True,
            check=False,
        )
        if proc.returncode != 0:
            return None
        out = proc.stdout.strip()
        return out if out else None

    def discover_service_containers(self, service: str) -> list[ContainerInfo]:
        proc = subprocess.run(
            [
                "docker", "ps", "-a",
                "--filter", f"label=com.docker.compose.project={self.project_name}",
                "--filter", f"label=com.docker.compose.service={service}",
                "--format", "{{.ID}}",
            ],
            capture_output=True,
            text=True,
            check=False,
        )
        if proc.returncode != 0:
            raise RuntimeError(f"docker ps failed: {proc.stderr.strip()}")
        ids = [line.strip() for line in proc.stdout.splitlines() if line.strip()]
        if not ids:
            return []
        inspect_proc = subprocess.run(
            ["docker", "inspect", *ids],
            capture_output=True,
            text=True,
            check=False,
        )
        if inspect_proc.returncode != 0:
            raise RuntimeError(f"docker inspect failed: {inspect_proc.stderr.strip()}")
        raw_list = json.loads(inspect_proc.stdout)
        return [
            parse_docker_inspect_container(
                item, expected_project=self.project_name, expected_service=service
            )
            for item in raw_list
        ]

    def verify_service_running(self, service: str) -> None:
        containers = self.discover_service_containers(service)
        running = [c for c in containers if c.running]
        if not running:
            raise RuntimeError(f"No running '{service}' container found in project {self.project_name!r}")

    def inspect_container(self, container_id: str, expected_service: str) -> ContainerInfo:
        proc = subprocess.run(
            ["docker", "inspect", container_id], capture_output=True, text=True, check=False
        )
        if proc.returncode != 0:
            raise RuntimeError(f"docker inspect {container_id} failed: {proc.stderr.strip()}")
        payload = json.loads(proc.stdout)[0]
        return parse_docker_inspect_container(
            payload, expected_project=self.project_name, expected_service=expected_service
        )

    def kill_worker(self, container_id: str) -> None:
        info = self.inspect_container(container_id, "worker")
        proc = subprocess.run(
            ["docker", "kill", "-s", "KILL", info.container_id],
            capture_output=True,
            text=True,
            check=False,
        )
        if proc.returncode != 0:
            raise RuntimeError(f"docker kill failed for {info.name}: {proc.stderr.strip()}")

    def stop_service_container(self, service: str, container_id: str) -> None:
        info = self.inspect_container(container_id, service)
        proc = subprocess.run(
            ["docker", "stop", info.container_id], capture_output=True, text=True, check=False
        )
        if proc.returncode != 0:
            raise RuntimeError(f"docker stop failed for {info.name}: {proc.stderr.strip()}")

    def start_service_container(self, service: str, container_id: str) -> None:
        info = self.inspect_container(container_id, service)
        proc = subprocess.run(
            ["docker", "start", info.container_id], capture_output=True, text=True, check=False
        )
        if proc.returncode != 0:
            raise RuntimeError(f"docker start failed for {info.name}: {proc.stderr.strip()}")

    def ensure_redis_healthy(self, timeout_sec: float = 30.0) -> bool:
        for c in self.discover_service_containers("redis"):
            if not c.running:
                self.start_service_container("redis", c.container_id)
        deadline = time.monotonic() + timeout_sec
        while time.monotonic() < deadline:
            proc = subprocess.run(
                self._compose_cmd("exec", "-T", "redis", "redis-cli", "ping"),
                capture_output=True,
                text=True,
                check=False,
            )
            if proc.returncode == 0 and "PONG" in proc.stdout:
                return True
            time.sleep(0.5)
        raise TimeoutError(f"Timed out waiting for {self.project_name} Redis PONG")

    def get_redis_pubsub_numsub(self, channel: str = WAKEUP_CHANNEL) -> int:
        proc = subprocess.run(
            self._compose_cmd("exec", "-T", "redis", "redis-cli", "--raw", "PUBSUB", "NUMSUB", channel),
            capture_output=True,
            text=True,
            check=False,
        )
        if proc.returncode != 0:
            raise RuntimeError(f"redis-cli PUBSUB NUMSUB failed: {proc.stderr.strip()}")
        lines = [line.strip() for line in proc.stdout.splitlines() if line.strip()]
        if len(lines) < 2:
            raise RuntimeError(f"Unexpected PUBSUB NUMSUB output: {proc.stdout!r}")
        return int(lines[-1])

    def wait_for_redis_wakeup_subscribers(
        self,
        expected_subscribers: int,
        *,
        channel: str = WAKEUP_CHANNEL,
        timeout_sec: float = 15.0,
        stop_event: threading.Event | None = None,
    ) -> int:
        deadline = time.monotonic() + timeout_sec
        observed = 0
        while time.monotonic() < deadline:
            try:
                observed = self.get_redis_pubsub_numsub(channel)
                if observed >= expected_subscribers:
                    return observed
            except Exception:
                observed = 0
            if stop_event is not None:
                if stop_event.wait(0.5):
                    return observed
            else:
                time.sleep(0.5)
        return observed

    def probe_container_event(self, container_id: str, probe_token: str) -> None:
        """Emit a uniquely identifiable read-only container exec probe on the isolated Postgres container."""
        info = self.inspect_container(container_id, "postgres")
        proc = subprocess.run(
            ["docker", "exec", info.container_id, "test", "-n", probe_token],
            capture_output=True,
            text=True,
            check=False,
        )
        if proc.returncode != 0:
            raise RuntimeError(f"Docker events readiness probe failed for {info.name}: {proc.stderr.strip()}")

    def ensure_postgres_ready(self, timeout_sec: float = 30.0) -> None:
        deadline = time.monotonic() + timeout_sec
        while time.monotonic() < deadline:
            proc = subprocess.run(
                self._compose_cmd(
                    "exec", "-T", "postgres", "pg_isready", "-U", self.pg_user, "-d", self.pg_db
                ),
                capture_output=True,
                text=True,
                check=False,
            )
            if proc.returncode == 0:
                return
            time.sleep(0.5)
        raise TimeoutError(f"Timed out waiting for {self.project_name} Postgres readiness")

    def scale_workers(self, count: int) -> None:
        proc = subprocess.run(
            self._compose_cmd("up", "-d", "--no-deps", "--scale", f"worker={count}", "worker"),
            capture_output=True,
            text=True,
            check=False,
        )
        if proc.returncode != 0:
            raise RuntimeError(f"Worker scaling failed: {proc.stderr.strip()}")

    def ensure_workers_started(self) -> None:
        for w in self.discover_service_containers("worker"):
            if not w.running:
                self.start_service_container("worker", w.container_id)

    def run_psql(self, sql: str) -> str:
        proc = subprocess.run(
            self._compose_cmd(
                "exec", "-T", "postgres",
                "psql", "-U", self.pg_user, "-d", self.pg_db,
                "-At", "-F", "|", "-v", "ON_ERROR_STOP=1", "-f", "-",
            ),
            input=sql,
            capture_output=True,
            text=True,
            check=False,
        )
        if proc.returncode != 0:
            raise RuntimeError(f"psql query failed: {proc.stderr.strip()}")
        return proc.stdout


class DockerEventsRecorder:
    """Streams Docker daemon events for the isolated chaos project with probe-verified readiness."""

    def __init__(self, project_name: str) -> None:
        self.project_name = validate_isolated_project(project_name)
        self._proc: subprocess.Popen[str] | None = None
        self._thread: threading.Thread | None = None
        self._stderr_thread: threading.Thread | None = None
        self._lock = threading.Lock()
        self._ready_event = threading.Event()
        self._eof_event = threading.Event()
        self._stderr_lines: list[str] = []
        self._expected_container_id: str | None = None
        self._expected_probe_token: str | None = None
        self._probe_started_ns: int | None = None
        self.probe_matched_event_utc: str | None = None
        self.events: list[dict[str, Any]] = []

    def is_ready(self) -> bool:
        return (
            self._ready_event.is_set()
            and self._proc is not None
            and self._proc.poll() is None
            and not self._eof_event.is_set()
        )

    @staticmethod
    def _event_container_id(ev: dict[str, Any]) -> str:
        actor = ev.get("Actor") or {}
        return str(ev.get("id") or actor.get("ID") or "")

    def _matches_readiness_probe(self, ev: dict[str, Any]) -> bool:
        token = self._expected_probe_token
        probe_ns = self._probe_started_ns
        if not token or probe_ns is None:
            return False
        if str(ev.get("Type", "")) != "container":
            return False
        actor = ev.get("Actor") or {}
        actor_id = self._event_container_id(ev)
        if self._expected_container_id and actor_id != self._expected_container_id:
            return False
        attrs = actor.get("Attributes") or {}
        if attrs and attrs.get("com.docker.compose.project") not in (None, self.project_name):
            return False
        action = str(ev.get("Action", ""))
        if not action.startswith("exec_") or token not in action:
            return False
        try:
            ev_nano = int(ev.get("timeNano") or 0)
        except (TypeError, ValueError):
            return False
        return ev_nano > probe_ns

    def start(
        self,
        *,
        timeout_sec: float = 10.0,
        expected_container_id: str | None = None,
        probe: Any = None,
        probe_retry_interval_sec: float = 2.5,
        stream_warmup_sec: float = 0.15,
    ) -> None:
        self._ready_event.clear()
        self._eof_event.clear()
        self._stderr_lines.clear()
        self._expected_container_id = expected_container_id
        self._expected_probe_token = f"runweave-probe-{uuid.uuid4().hex[:12]}"
        self._probe_started_ns = time.time_ns()
        self.probe_matched_event_utc = None

        self._proc = subprocess.Popen(
            [
                "docker", "events",
                "--filter", f"label=com.docker.compose.project={self.project_name}",
                "--filter", "type=container",
                "--format", "{{json .}}",
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        self._thread = threading.Thread(target=self._read_loop, name="docker-events-reader", daemon=True)
        self._stderr_thread = threading.Thread(target=self._read_stderr_loop, name="docker-events-stderr", daemon=True)
        self._thread.start()
        self._stderr_thread.start()

        deadline = time.monotonic() + timeout_sec
        if stream_warmup_sec > 0.0:
            warmup_end = min(deadline, time.monotonic() + stream_warmup_sec)
            while time.monotonic() < warmup_end:
                if self._proc.poll() is not None or self._eof_event.is_set():
                    break
                time.sleep(0.05)

        next_probe_at = 0.0  # trigger once immediately after stream warmup, then space retries by >= probe_retry_interval_sec
        last_probe_err: str | None = None
        while time.monotonic() < deadline:
            if self._ready_event.is_set() and self._proc.poll() is None and not self._eof_event.is_set():
                return
            rc = self._proc.poll()
            if rc is not None or self._eof_event.is_set():
                err_tail = " | ".join(self._stderr_lines[-5:]).strip()
                self.stop()
                raise RuntimeError(
                    f"DockerEventsRecorder exited before becoming ready (rc={rc}"
                    + (f", stderr={err_tail!r}" if err_tail else "")
                    + ")"
                )
            now = time.monotonic()
            if probe is not None and now >= next_probe_at:
                next_probe_at = now + max(0.5, probe_retry_interval_sec)
                try:
                    probe(self._expected_probe_token)
                    last_probe_err = None
                except Exception as exc:
                    last_probe_err = str(exc)
            if self._ready_event.wait(0.2):
                if self._proc.poll() is None and not self._eof_event.is_set():
                    return

        err_tail = " | ".join(self._stderr_lines[-5:]).strip()
        self.stop()
        raise TimeoutError(
            f"Timed out after {timeout_sec:.1f}s waiting for DockerEventsRecorder probe handshake "
            f"(token={self._expected_probe_token!r}, target_cid={self._expected_container_id!r})"
            + (f" (last_probe_error={last_probe_err!r})" if last_probe_err else "")
            + (f" (stderr={err_tail!r})" if err_tail else "")
        )

    def _read_loop(self) -> None:
        assert self._proc is not None and self._proc.stdout is not None
        try:
            for line in self._proc.stdout:
                text = line.strip()
                if not text:
                    continue
                try:
                    parsed = json.loads(text)
                except json.JSONDecodeError:
                    continue
                with self._lock:
                    self.events.append(parsed)
                if not self._ready_event.is_set() and self._matches_readiness_probe(parsed):
                    self.probe_matched_event_utc = event_iso_from_nano(parsed.get("timeNano"))
                    self._ready_event.set()
        finally:
            self._eof_event.set()

    def _read_stderr_loop(self) -> None:
        assert self._proc is not None and self._proc.stderr is not None
        for line in self._proc.stderr:
            text = line.strip()
            if text:
                with self._lock:
                    self._stderr_lines.append(text)
                    if len(self._stderr_lines) > 32:
                        del self._stderr_lines[0]

    def snapshot_events(self, container_id: str, since_nano: int) -> list[dict[str, Any]]:
        with self._lock:
            return [
                ev for ev in self.events
                if self._event_container_id(ev) == container_id and int(ev.get("timeNano") or 0) >= since_nano
            ]

    def stop(self) -> None:
        if self._proc is not None:
            try:
                self._proc.terminate()
                self._proc.wait(timeout=3)
            except Exception:
                self._proc.kill()
        if self._thread is not None:
            self._thread.join(timeout=2)
        if self._stderr_thread is not None:
            self._stderr_thread.join(timeout=1)


def event_iso_from_nano(time_nano: int | None) -> str | None:
    if not time_nano:
        return None
    sec, nsec = divmod(int(time_nano), 1_000_000_000)
    ts = dt.datetime.fromtimestamp(sec, tz=dt.timezone.utc) + dt.timedelta(microseconds=nsec // 1000)
    return ts.isoformat()


def wait_for_docker_events(
    events_recorder: DockerEventsRecorder,
    container_id: str,
    since_ns: int,
    required_actions: Sequence[str],
    *,
    stop_event: threading.Event | None = None,
    timeout_sec: float = 5.0,
) -> list[dict[str, Any]]:
    """Wait briefly for Docker daemon events (`kill`, `die`, `start`) to flush into events_recorder."""
    deadline = time.monotonic() + timeout_sec
    required = set(required_actions)
    latest: list[dict[str, Any]] = []
    while True:
        latest = events_recorder.snapshot_events(container_id, since_ns)
        seen = {str(e.get("Action", "")) for e in latest}
        if required.issubset(seen) or time.monotonic() >= deadline:
            return latest
        if stop_event is not None:
            if stop_event.wait(0.1):
                return events_recorder.snapshot_events(container_id, since_ns)
        else:
            time.sleep(0.1)


def wait_for_workers_ready(
    api: RunWeaveApiClient,
    expected_workers: int,
    *,
    timeout_sec: float = 90.0,
) -> None:
    deadline = time.monotonic() + timeout_sec
    last_msg = "pending"
    while time.monotonic() < deadline:
        try:
            active = api.get_active_workers()
            healthy_idle = sum(
                1 for w in active if w.get("heartbeatHealthy", True) and int(w.get("activeJobs", 0)) == 0
            )
            last_msg = f"active={len(active)}, healthy_idle={healthy_idle}"
            if len(active) == expected_workers and healthy_idle == expected_workers:
                return
        except ApiClientError as exc:
            last_msg = str(exc)
        time.sleep(1.0)
    raise TimeoutError(f"Timed out waiting for {expected_workers} ACTIVE healthy idle workers ({last_msg})")


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="RunWeave isolated Phase 3 chaos failure-recovery experiment."
    )
    parser.add_argument("--compose-project", default="runweave-chaos")
    parser.add_argument("--compose-file", action="append", dest="compose_files", default=[])
    parser.add_argument("--env-file", default=".env.chaos")
    parser.add_argument("--pg-user", default="runweave_chaos")
    parser.add_argument("--pg-db", default="runweave_chaos")
    parser.add_argument("--api-url", default="http://127.0.0.1:18080/api")
    parser.add_argument("--email", default=os.environ.get("RUNWEAVE_CHAOS_EMAIL"))
    parser.add_argument("--password", default=os.environ.get("RUNWEAVE_CHAOS_PASSWORD"))
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--worker-concurrency", type=int, default=50)
    parser.add_argument("--restore-workers", type=int, default=1)
    parser.add_argument("--job-count", type=int, default=10_000)
    parser.add_argument("--submit-concurrency", type=int, default=16)
    parser.add_argument("--submission-waves", type=int, default=0)
    parser.add_argument("--wave-interval-seconds", type=float, default=16.0)
    parser.add_argument("--priority", default="NORMAL", choices=("CRITICAL", "HIGH", "NORMAL", "LOW"))
    parser.add_argument("--record-count", type=int, default=500)
    parser.add_argument("--batch-size", type=int, default=100)
    parser.add_argument("--step-delay-ms", type=int, default=1000)
    parser.add_argument("--max-retries", type=int, default=3)
    parser.add_argument("--timeout-ms", type=int, default=300_000)
    parser.add_argument("--worker-kills", type=int, default=4)
    parser.add_argument("--redis-restarts", type=int, default=2)
    parser.add_argument("--redis-outage-seconds", type=float, default=5.0)
    parser.add_argument("--redis-health-timeout-seconds", type=float, default=30.0)
    parser.add_argument("--redis-subscriber-timeout-seconds", type=float, default=15.0)
    parser.add_argument("--docker-events-wait-timeout-seconds", type=float, default=5.0)
    parser.add_argument("--worker-kill-allowance-seconds", type=float, default=5.0)
    parser.add_argument("--timing-safety-margin-seconds", type=float, default=15.0)
    parser.add_argument("--fault-interval-seconds", type=float, default=10.0)
    parser.add_argument("--min-running-before-faults", type=int, default=None)
    parser.add_argument("--events-ready-timeout", type=float, default=10.0)
    parser.add_argument("--drain-timeout", type=float, default=600.0)
    parser.add_argument(
        "--cleanup-on-abort",
        action="store_true",
        help=(
            "On SIGINT/SIGTERM, in addition to restoring worker scale and stack health, query "
            "PostgreSQL for this run's PENDING/QUEUED/RETRY_SCHEDULED jobs (scoped strictly by "
            "chaos user ID and unique run prefix) and cancel them via POST /v1/jobs/{id}/cancel. "
            "Without this flag, worker restoration still runs on abort, while queued cohort jobs "
            "remain in the isolated database."
        ),
    )
    parser.add_argument("--output-dir", default="chaos-results")
    parser.add_argument("--seed", type=int, default=None)
    args = parser.parse_args(argv)
    validate_isolated_project(args.compose_project)
    if args.workers < 2:
        parser.error("--workers must be >= 2 for survivable worker-kill failover")
    if args.worker_concurrency < 1:
        parser.error("--worker-concurrency must be >= 1")
    if args.restore_workers < 1:
        parser.error("--restore-workers must be >= 1")
    if args.job_count < 1:
        parser.error("--job-count must be >= 1")
    if args.submission_waves < 0:
        parser.error("--submission-waves must be >= 0")
    if args.wave_interval_seconds < 0:
        parser.error("--wave-interval-seconds must be >= 0")
    if args.min_running_before_faults is not None and args.min_running_before_faults < 1:
        parser.error("--min-running-before-faults must be >= 1")
    if args.events_ready_timeout <= 0:
        parser.error("--events-ready-timeout must be > 0")
    for flag_name, val in (
        ("--redis-health-timeout-seconds", args.redis_health_timeout_seconds),
        ("--redis-subscriber-timeout-seconds", args.redis_subscriber_timeout_seconds),
        ("--docker-events-wait-timeout-seconds", args.docker_events_wait_timeout_seconds),
        ("--worker-kill-allowance-seconds", args.worker_kill_allowance_seconds),
        ("--timing-safety-margin-seconds", args.timing_safety_margin_seconds),
    ):
        if val < 0:
            parser.error(f"{flag_name} must be >= 0")
    if not args.compose_files:
        args.compose_files = ["docker-compose.yml", "docker-compose.chaos.yml"]
    return args


def cancel_nonterminal_cohort_jobs_on_abort(
    *,
    compose: ComposeChaosController,
    api: RunWeaveApiClient,
    chaos_user_id: str,
    run_prefix: str,
) -> tuple[int, int]:
    """Query PostgreSQL for non-terminal cohort jobs and cancel them via the API."""
    sql = build_abort_cancellable_jobs_sql(chaos_user_id=chaos_user_id, run_prefix=run_prefix)
    stdout = compose.run_psql(sql)
    job_ids = [line.strip() for line in stdout.splitlines() if line.strip()]
    cancelled = 0
    failed = 0
    for jid in job_ids:
        try:
            api.cancel_job(jid)
            cancelled += 1
        except Exception as exc:
            failed += 1
            print(f"Abort cleanup warning: cancel failed for job {jid}: {exc}", file=sys.stderr)
    return cancelled, failed


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    email = args.email or input("Chaos ADMIN email: ").strip()
    password = args.password or getpass.getpass("Chaos ADMIN password: ")
    if not email or not password:
        print("ADMIN credentials are required.", file=sys.stderr)
        return 2

    rng = random.Random(args.seed)
    suite_id = f"{dt.datetime.now(dt.timezone.utc).strftime('%Y%m%dT%H%M%SZ')}-{uuid.uuid4().hex[:6]}"
    run_prefix = f"chaos-{suite_id}"
    out_dir = pathlib.Path(args.output_dir) / suite_id
    out_dir.mkdir(parents=True, exist_ok=True)

    compose = ComposeChaosController(
        project_name=args.compose_project,
        compose_files=args.compose_files,
        env_file=args.env_file,
        pg_user=args.pg_user,
        pg_db=args.pg_db,
    )
    api = RunWeaveApiClient(args.api_url)
    events_recorder = DockerEventsRecorder(args.compose_project)

    stop_chaos = threading.Event()
    submissions: list[SubmissionRecord] = []
    faults: list[FaultEvent] = []
    faults_lock = threading.Lock()
    observed_worker_hostnames: set[str] = set()
    aborted = False
    chaos_user_id: str | None = None
    cleanup_armed = False
    exit_code = 1

    def on_signal(signum: int, _frame: Any) -> None:
        nonlocal aborted
        aborted = True
        stop_chaos.set()
        print(f"\nSignal {signum} received; initiating abort-safe cleanup...", file=sys.stderr)

    signal.signal(signal.SIGINT, on_signal)
    signal.signal(signal.SIGTERM, on_signal)

    try:
        published_api = compose.get_published_endpoint("api", 8080)
        validate_api_url_matches_compose(args.api_url, published_api)

        compose.ensure_postgres_ready()
        compose.ensure_redis_healthy()
        compose.verify_service_running("scheduler")
        if api.check_api_actuator_health() != "UP":
            raise RuntimeError("API actuator health is not UP")

        auth = api.login(email, password)
        user_info = auth.get("user") or {}
        if user_info.get("role") != "ADMIN":
            raise RuntimeError("ADMIN account is required for worker fleet verification.")
        chaos_user_id = str(user_info["id"])
        api.check_no_active_jobs()

        run_baseline_utc = compose.run_psql(
            "SELECT to_char(clock_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"');"
        ).strip()

        cleanup_armed = True
        compose.scale_workers(args.workers)
        wait_for_workers_ready(api, args.workers, timeout_sec=90.0)
        for wc in compose.discover_service_containers("worker"):
            if wc.hostname:
                observed_worker_hostnames.add(wc.hostname)

        estimated_workload_sec, required_fault_sec = validate_workload_timing_budget(
            job_count=args.job_count,
            workers=args.workers,
            worker_concurrency=args.worker_concurrency,
            record_count=args.record_count,
            batch_size=args.batch_size,
            step_delay_ms=args.step_delay_ms,
            num_waves=args.submission_waves,
            wave_interval_seconds=args.wave_interval_seconds,
            worker_kills=args.worker_kills,
            redis_restarts=args.redis_restarts,
            fault_interval_seconds=args.fault_interval_seconds,
            redis_outage_seconds=args.redis_outage_seconds,
            redis_health_timeout_seconds=args.redis_health_timeout_seconds,
            redis_subscriber_timeout_seconds=args.redis_subscriber_timeout_seconds,
            docker_events_wait_timeout_seconds=args.docker_events_wait_timeout_seconds,
            worker_kill_allowance_seconds=args.worker_kill_allowance_seconds,
            timing_safety_margin_seconds=args.timing_safety_margin_seconds,
        )

        # Refresh token immediately before chaos so access token remains valid (~900s) across Redis restarts
        api.refresh_before_chaos()
        pg_containers = [c for c in compose.discover_service_containers("postgres") if c.running]
        if not pg_containers:
            raise RuntimeError("No running isolated PostgreSQL container found for Docker events readiness handshake")
        pg_container_id = pg_containers[0].container_id
        events_recorder.start(
            timeout_sec=args.events_ready_timeout,
            expected_container_id=pg_container_id,
            probe=lambda token: compose.probe_container_event(pg_container_id, token),
        )
        docker_events_ready = events_recorder.is_ready()
        if not docker_events_ready:
            raise RuntimeError("DockerEventsRecorder reported not ready immediately after startup handshake")

        # Pre-generate deterministic keys so client submission & DB reconciliation stay 1:1
        plan: list[tuple[int, str, dict[str, Any]]] = []
        for i in range(1, args.job_count + 1):
            key = f"{run_prefix}-{i:05d}"
            plan.append((
                i,
                key,
                build_data_sync_chaos_payload(
                    name=key,
                    priority=args.priority,
                    record_count=args.record_count,
                    batch_size=args.batch_size,
                    step_delay_ms=args.step_delay_ms,
                    max_retries=args.max_retries,
                    timeout_ms=args.timeout_ms,
                ),
            ))

        effective_waves = resolve_submission_waves(args.job_count, args.submission_waves)
        submission_waves = partition_submission_waves(plan, effective_waves)
        fault_schedule: list[str] = (["WORKER_SIGKILL"] * args.worker_kills) + (["REDIS_RESTART"] * args.redis_restarts)
        rng.shuffle(fault_schedule)
        killed_worker_ids: set[str] = set()
        submissions_done = threading.Event()
        fault_schedule_completed = threading.Event()
        fault_schedule_abort_reason: str | None = None
        activity_sql = build_cohort_activity_sql(chaos_user_id=chaos_user_id, run_prefix=run_prefix)
        min_running_threshold = (
            args.min_running_before_faults
            if args.min_running_before_faults is not None
            else min(args.job_count, max(1, args.workers * 2))
        )

        def query_activity() -> CohortActivity:
            return parse_cohort_activity_output(compose.run_psql(activity_sql))

        def wait_for_cohort_running() -> tuple[bool, str | None]:
            wait_deadline = time.monotonic() + min(max(30.0, args.drain_timeout), 120.0)
            while not stop_chaos.is_set() and time.monotonic() < wait_deadline:
                act = query_activity()
                if act.running_executions >= min_running_threshold:
                    return True, None
                if submissions_done.is_set() and act.total_persisted > 0 and act.nonterminal_jobs == 0:
                    return False, (
                        f"Workload completed ({act.total_persisted} jobs) before reaching "
                        f"{min_running_threshold} active RUNNING cohort executions"
                    )
                if stop_chaos.wait(0.25):
                    return False, "Suite aborted while waiting for cohort RUNNING executions"
            act = query_activity()
            if act.running_executions > 0:
                return True, None
            return False, (
                f"Timed out waiting for cohort jobs to become RUNNING "
                f"(persisted={act.total_persisted}, nonterminal={act.nonterminal_jobs})"
            )

        def fault_injector() -> None:
            nonlocal fault_schedule_abort_reason
            try:
                if not fault_schedule:
                    return
                if not events_recorder.is_ready():
                    fault_schedule_abort_reason = "Docker event recorder is not ready before fault injection"
                    return
                ready, reason = wait_for_cohort_running()
                if not ready:
                    fault_schedule_abort_reason = reason
                    return

                for idx, kind in enumerate(fault_schedule, start=1):
                    if stop_chaos.wait(args.fault_interval_seconds):
                        return

                    act = query_activity()
                    if act.running_executions == 0:
                        brief_deadline = time.monotonic() + 3.0
                        while not stop_chaos.is_set() and time.monotonic() < brief_deadline:
                            if submissions_done.is_set() and act.nonterminal_jobs == 0:
                                break
                            if stop_chaos.wait(0.25):
                                return
                            act = query_activity()
                            if act.running_executions > 0:
                                break
                    if act.running_executions == 0:
                        fault_schedule_abort_reason = (
                            f"Cohort had 0 active RUNNING executions before fault {idx}/{len(fault_schedule)} ({kind}); "
                            "workload drained before requested faults could execute"
                        )
                        return

                    if kind == "WORKER_SIGKILL":
                        workers = [w for w in compose.discover_service_containers("worker") if w.running]
                        if len(workers) < 2:
                            fault_schedule_abort_reason = (
                                f"Refusing WORKER_SIGKILL {idx}/{len(fault_schedule)}: fewer than 2 running workers"
                            )
                            return
                        active_by_host: dict[str, ActiveWorkerExecutions] = {}
                        for w_exec in act.by_worker:
                            if w_exec.running_executions > 0 and w_exec.worker_id not in killed_worker_ids:
                                active_by_host.setdefault(w_exec.hostname, w_exec)
                        eligible = [w for w in workers if w.hostname in active_by_host]
                        if not eligible:
                            brief_wait = time.monotonic() + 5.0
                            while not stop_chaos.is_set() and time.monotonic() < brief_wait:
                                if stop_chaos.wait(0.5):
                                    return
                                act = query_activity()
                                workers = [w for w in compose.discover_service_containers("worker") if w.running]
                                active_by_host = {}
                                for w_exec in act.by_worker:
                                    if w_exec.running_executions > 0 and w_exec.worker_id not in killed_worker_ids:
                                        active_by_host.setdefault(w_exec.hostname, w_exec)
                                eligible = [w for w in workers if w.hostname in active_by_host]
                                if eligible:
                                    break
                        if not eligible:
                            fault_schedule_abort_reason = (
                                f"No live ACTIVE worker held active RUNNING cohort executions before WORKER_SIGKILL "
                                f"{idx}/{len(fault_schedule)}"
                            )
                            return
                        target = rng.choice(eligible)
                        active_info = active_by_host[target.hostname]
                        killed_worker_ids.add(active_info.worker_id)
                        observed_worker_hostnames.add(target.hostname)
                        since_ns = time.time_ns()
                        t0_utc, t0_mono = utc_now_iso(), time.monotonic()
                        compose.kill_worker(target.container_id)
                        t1_utc, t1_mono = utc_now_iso(), time.monotonic()
                        ev_list = wait_for_docker_events(
                            events_recorder,
                            target.container_id,
                            since_ns,
                            ("kill", "die", "start"),
                            stop_event=stop_chaos,
                            timeout_sec=min(2.0, args.docker_events_wait_timeout_seconds),
                        )
                        if not stop_chaos.is_set() and not any(e.get("Action") == "start" for e in ev_list):
                            post_kill_info = compose.inspect_container(target.container_id, "worker")
                            if not post_kill_info.running and post_kill_info.restart_policy != "no":
                                # Some Docker Engine versions treat explicit `docker kill` as manual stop
                                # under `restart: unless-stopped`; restart container immediately after SIGKILL die.
                                compose.start_service_container("worker", target.container_id)
                                ev_list = wait_for_docker_events(
                                    events_recorder,
                                    target.container_id,
                                    since_ns,
                                    ("kill", "die", "start"),
                                    stop_event=stop_chaos,
                                    timeout_sec=args.docker_events_wait_timeout_seconds,
                                )
                        kill_ts = next((event_iso_from_nano(e.get("timeNano")) for e in ev_list if e.get("Action") == "kill"), None)
                        die_ts = next((event_iso_from_nano(e.get("timeNano")) for e in ev_list if e.get("Action") == "die"), None)
                        start_ts = next((event_iso_from_nano(e.get("timeNano")) for e in ev_list if e.get("Action") == "start"), None)
                        with faults_lock:
                            faults.append(FaultEvent(
                                fault_id=f"fault-{idx:02d}",
                                fault_type="WORKER_SIGKILL",
                                target_service="worker",
                                container_id=target.container_id,
                                container_name=target.name,
                                container_hostname=target.hostname,
                                started_at_utc=t0_utc,
                                started_at_monotonic=t0_mono,
                                completed_at_utc=t1_utc,
                                completed_at_monotonic=t1_mono,
                                cohort_running_executions_before=act.running_executions,
                                cohort_active_during_fault=act.running_executions > 0,
                                target_worker_id=active_info.worker_id,
                                target_active_executions_before=active_info.running_executions,
                                docker_kill_utc=kill_ts,
                                docker_die_utc=die_ts,
                                docker_start_utc=start_ts,
                                notes=(
                                    f"SIGKILL sent to worker JVM PID 1 (worker_id={active_info.worker_id}, "
                                    f"active_cohort_execs={active_info.running_executions})"
                                ),
                            ))
                        if stop_chaos.is_set():
                            return
                    elif kind == "REDIS_RESTART":
                        redis_containers = compose.discover_service_containers("redis")
                        if not redis_containers:
                            fault_schedule_abort_reason = "No isolated Redis container found for REDIS_RESTART"
                            return
                        target = redis_containers[0]
                        since_ns = time.time_ns()
                        t0_utc, t0_mono = utc_now_iso(), time.monotonic()
                        compose.stop_service_container("redis", target.container_id)
                        stop_chaos.wait(max(1.0, args.redis_outage_seconds))
                        during_act = query_activity()
                        compose.start_service_container("redis", target.container_id)
                        healthy_after = compose.ensure_redis_healthy(timeout_sec=args.redis_health_timeout_seconds)
                        running_workers = [w for w in compose.discover_service_containers("worker") if w.running]
                        expected_subs = max(1, len(running_workers))
                        observed_subs = compose.wait_for_redis_wakeup_subscribers(
                            expected_subs,
                            channel=WAKEUP_CHANNEL,
                            timeout_sec=args.redis_subscriber_timeout_seconds,
                            stop_event=stop_chaos,
                        )
                        t1_utc, t1_mono = utc_now_iso(), time.monotonic()
                        ev_list = wait_for_docker_events(
                            events_recorder,
                            target.container_id,
                            since_ns,
                            ("die", "start"),
                            stop_event=stop_chaos,
                            timeout_sec=args.docker_events_wait_timeout_seconds,
                        )
                        die_ts = next((event_iso_from_nano(e.get("timeNano")) for e in ev_list if e.get("Action") == "die"), None)
                        start_ts = next((event_iso_from_nano(e.get("timeNano")) for e in ev_list if e.get("Action") == "start"), None)
                        with faults_lock:
                            faults.append(FaultEvent(
                                fault_id=f"fault-{idx:02d}",
                                fault_type="REDIS_RESTART",
                                target_service="redis",
                                container_id=target.container_id,
                                container_name=target.name,
                                container_hostname=target.hostname,
                                started_at_utc=t0_utc,
                                started_at_monotonic=t0_mono,
                                completed_at_utc=t1_utc,
                                completed_at_monotonic=t1_mono,
                                cohort_running_executions_before=act.running_executions,
                                cohort_running_executions_during_outage=during_act.running_executions,
                                cohort_nonterminal_jobs_during_outage=during_act.nonterminal_jobs,
                                cohort_active_during_fault=(
                                    act.running_executions > 0
                                    and (during_act.running_executions > 0 or during_act.nonterminal_jobs > 0)
                                ),
                                redis_healthy_after=healthy_after,
                                redis_wakeup_channel=WAKEUP_CHANNEL,
                                redis_wakeup_subscribers_after=observed_subs,
                                expected_redis_wakeup_subscribers=expected_subs,
                                docker_die_utc=die_ts,
                                docker_start_utc=start_ts,
                                notes=(
                                    f"Redis stopped for {args.redis_outage_seconds:.1f}s then restarted; "
                                    f"PUBSUB NUMSUB {WAKEUP_CHANNEL}={observed_subs}/{expected_subs} "
                                    "(worker containers run web-application-type=none without HTTP metrics)"
                                ),
                            ))
                        if stop_chaos.is_set():
                            return
            finally:
                fault_schedule_completed.set()

        injector_thread = threading.Thread(target=fault_injector, name="chaos-injector", daemon=True)
        injector_thread.start()

        def submit_one(entry: tuple[int, str, dict[str, Any]]) -> SubmissionRecord:
            idx, key, body = entry
            if stop_chaos.is_set():
                return SubmissionRecord(idx, key, key, None, None, "ABORTED_BEFORE_SEND", utc_now_iso(), time.monotonic())
            try:
                st, resp = api.create_job(body, key)
                return SubmissionRecord(idx, key, key, resp.get("id"), st, None, utc_now_iso(), time.monotonic())
            except ApiClientError as exc:
                return SubmissionRecord(idx, key, key, None, exc.http_status, str(exc), utc_now_iso(), time.monotonic())

        with concurrent.futures.ThreadPoolExecutor(max_workers=args.submit_concurrency) as pool:
            for wave_idx, wave_entries in enumerate(submission_waves):
                futs = [pool.submit(submit_one, item) for item in wave_entries]
                for fut in concurrent.futures.as_completed(futs):
                    submissions.append(fut.result())
                if wave_idx + 1 < len(submission_waves) and args.wave_interval_seconds > 0.0:
                    # Pace subsequent waves using observable non-terminal cohort count and fault completion
                    # (never raw sleep-only gating, and using nonterminal_jobs so newly submitted QUEUED
                    # wave jobs are not prematurely bypassed before workers claim them).
                    wave_deadline = time.monotonic() + args.wave_interval_seconds
                    while (
                        not stop_chaos.is_set()
                        and not fault_schedule_completed.is_set()
                        and time.monotonic() < wave_deadline
                    ):
                        if query_activity().nonterminal_jobs <= min_running_threshold:
                            break
                        stop_chaos.wait(0.5)
        submissions.sort(key=lambda s: s.index)
        submissions_done.set()

        injector_thread.join()
        compose.ensure_redis_healthy()
        compose.ensure_workers_started()
        for wc in compose.discover_service_containers("worker"):
            if wc.hostname:
                observed_worker_hostnames.add(wc.hostname)

        tsv = build_cohort_stdin_tsv(submissions)
        audit_sql = build_reconciliation_sql(
            chaos_user_id=chaos_user_id,
            run_prefix=run_prefix,
            tsv_rows=tsv,
            worker_hostnames=sorted(observed_worker_hostnames),
            run_baseline_utc=run_baseline_utc,
        )
        deadline = time.monotonic() + args.drain_timeout
        summary: DbAuditSummary | None = None
        while not stop_chaos.is_set() and time.monotonic() < deadline:
            summary = parse_reconciliation_output(compose.run_psql(audit_sql), expected_count=len(plan))
            if summary.persisted_count > 0 and summary.incomplete_jobs == 0:
                break
            stop_chaos.wait(2.0)

        if summary is None:
            summary = parse_reconciliation_output(compose.run_psql(audit_sql), expected_count=len(plan))

        killed_hosts = [f.container_hostname for f in faults if f.fault_type == "WORKER_SIGKILL"]
        timeline_out = compose.run_psql(
            build_worker_kill_timeline_sql(
                chaos_user_id=chaos_user_id,
                run_prefix=run_prefix,
                tsv_rows=tsv,
                killed_hostnames=killed_hosts,
            )
        )
        reclaimed_traces = parse_reclaimed_traces(timeline_out)
        cohort_job_ids = {s.job_id for s in submissions if s.job_id}
        worker_kill_correlations = correlate_worker_kill_faults(
            faults, reclaimed_traces, cohort_job_ids=cohort_job_ids
        )
        submission_stats = compute_submission_stats(submissions)
        passed, failure_reasons = evaluate_chaos_suite(
            aborted=aborted,
            summary=summary,
            faults=faults,
            expected_worker_kills=args.worker_kills,
            expected_redis_restarts=args.redis_restarts,
            worker_kill_correlations=worker_kill_correlations,
            fault_schedule_abort_reason=fault_schedule_abort_reason,
            docker_events_ready=docker_events_ready,
        )

        (out_dir / f"summary_{suite_id}.json").write_text(
            json.dumps({
                "suite_id": suite_id,
                "compose_project": args.compose_project,
                "run_baseline_utc": run_baseline_utc,
                "workload": "DATA_SYNC (SIMULATED; does not prove external side-effect idempotency)",
                "submission_waves": effective_waves,
                "wave_interval_seconds": args.wave_interval_seconds,
                "estimated_workload_window_seconds": estimated_workload_sec,
                "required_fault_budget_seconds": required_fault_sec,
                "docker_events_ready": docker_events_ready,
                "docker_events_probe_matched_utc": events_recorder.probe_matched_event_utc,
                "measurement_limitations": [
                    "Worker containers run with spring.main.web-application-type=none and expose no HTTP actuator metrics; post-restart Pub/Sub reconnection is verified via `redis-cli PUBSUB NUMSUB runweave:wakeup:workers`, while in-worker `runweave.worker.wakeup.received` counter increment is verified in WorkerWakeupRedisResilienceIntegrationTest.",
                    "DATA_SYNC simulates steps via simulateStepDelayMs and does not prove external downstream idempotency (covered by WebhookChaosIdempotencyIntegrationTest).",
                ],
                "passed": passed,
                "failure_reasons": failure_reasons,
                "fault_schedule_abort_reason": fault_schedule_abort_reason,
                "submission_stats": submission_stats,
                "faults": [dataclasses.asdict(f) for f in faults],
                "worker_kill_correlations": worker_kill_correlations,
                "db_audit": dataclasses.asdict(summary),
                "reclaimed_timeline_raw": timeline_out.splitlines(),
            }, indent=2) + "\n",
            encoding="utf-8",
        )
        with (out_dir / f"faults_{suite_id}.csv").open("w", encoding="utf-8", newline="") as fh:
            if faults:
                writer = csv.DictWriter(fh, fieldnames=list(dataclasses.asdict(faults[0]).keys()))
                writer.writeheader()
                for f in faults:
                    writer.writerow(dataclasses.asdict(f))

        exit_code = 0 if passed else 1
    finally:
        stop_chaos.set()
        events_recorder.stop()
        if cleanup_armed:
            try:
                compose.ensure_postgres_ready()
                compose.ensure_redis_healthy()
                compose.ensure_workers_started()
                if aborted and chaos_user_id is not None:
                    if args.cleanup_on_abort:
                        cancelled, cancel_failed = cancel_nonterminal_cohort_jobs_on_abort(
                            compose=compose,
                            api=api,
                            chaos_user_id=chaos_user_id,
                            run_prefix=run_prefix,
                        )
                        print(
                            f"Abort cleanup (--cleanup-on-abort): cancelled={cancelled}, failed={cancel_failed} "
                            f"non-terminal cohort job(s) for run_prefix={run_prefix!r}.",
                            file=sys.stderr,
                        )
                    else:
                        print(
                            "Abort notice: restoring worker scale only (--cleanup-on-abort not set; "
                            "existing queued cohort jobs remain in the isolated database).",
                            file=sys.stderr,
                        )
                compose.scale_workers(args.restore_workers)
                compose.verify_service_running("scheduler")
                if api.check_api_actuator_health() != "UP":
                    raise RuntimeError("Restored API actuator health is not UP")
                wait_for_workers_ready(api, args.restore_workers, timeout_sec=90.0)
            except Exception as cleanup_exc:
                exit_code = 1
                print(f"Abort-safe cleanup failure: {cleanup_exc}", file=sys.stderr)
    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
