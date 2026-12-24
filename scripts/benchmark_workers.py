#!/usr/bin/env python3
"""RunWeave Phase 1 baseline worker throughput and latency benchmark.

Uses Python standard library modules only. Submits authenticated DATA_SYNC jobs
via the REST API, waits for terminal states, queries PostgreSQL for exact
first-attempt execution timestamps, computes throughput and linear-interpolated
p50/p99 submit-to-start latencies, and exports raw + aggregate CSV/JSON reports.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import csv
import dataclasses
import datetime as dt
import getpass
import json
import math
import os
import pathlib
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
import uuid
from typing import Any, Callable, Iterable, Sequence

TERMINAL_JOB_STATUSES = frozenset({"COMPLETED", "DEAD_LETTER", "CANCELLED"})
FAILED_JOB_STATUSES = frozenset({"DEAD_LETTER", "CANCELLED"})
ALLOWED_WORKER_COUNTS = (1, 2, 4)


@dataclasses.dataclass(frozen=True)
class SubmissionOutcome:
    index: int
    name: str
    idempotency_key: str
    job_id: str | None
    http_status: int | None
    error: str | None
    retry_after_seconds: int | None = None
    submitted_at_monotonic: float = 0.0


@dataclasses.dataclass(frozen=True)
class DbJobMeasurement:
    job_id: str
    name: str
    status: str
    job_created_at: dt.datetime
    first_execution_id: str | None
    first_worker_id: str | None
    first_execution_status: str | None
    first_started_at: dt.datetime | None
    first_finished_at: dt.datetime | None
    final_execution_status: str | None
    final_finished_at: dt.datetime | None
    attempt_count: int

    @property
    def submit_to_start_ms(self) -> float | None:
        if self.first_started_at is None:
            return None
        return (self.first_started_at - self.job_created_at).total_seconds() * 1000.0

    @property
    def execution_duration_ms(self) -> float | None:
        if self.first_started_at is None or self.final_finished_at is None:
            return None
        return (self.final_finished_at - self.first_started_at).total_seconds() * 1000.0


@dataclasses.dataclass(frozen=True)
class BenchmarkRunResult:
    run_id: str
    worker_count: int
    repetition: int
    target_job_count: int
    total_submitted: int
    submission_failures: int
    successful_jobs: int
    failed_jobs: int
    dead_letter_jobs: int
    cancelled_jobs: int
    incomplete_jobs: int
    retried_jobs: int
    worker_count_verified: bool
    worker_verification_status: str
    worker_count_label: str
    is_partial: bool
    run_status: str
    submission_elapsed_seconds: float
    execution_window_seconds: float | None
    end_to_end_window_seconds: float | None
    submission_throughput_jobs_per_sec: float | None
    execution_throughput_jobs_per_sec: float | None
    partial_execution_throughput_jobs_per_sec: float | None
    submit_to_start_p50_ms: float | None
    submit_to_start_p99_ms: float | None
    submit_to_start_min_ms: float | None
    submit_to_start_max_ms: float | None
    submit_to_start_mean_ms: float | None
    latency_sample_count: int
    timed_out: bool


class RateLimitHitError(RuntimeError):
    """Raised when the API responds with HTTP 429 Too Many Requests."""

    def __init__(self, message: str, retry_after_seconds: int | None = None) -> None:
        super().__init__(message)
        self.retry_after_seconds = retry_after_seconds


class ApiClientError(RuntimeError):
    """Raised on non-429 HTTP or network API errors."""

    def __init__(self, message: str, http_status: int | None = None) -> None:
        super().__init__(message)
        self.http_status = http_status


def parse_utc_timestamp(raw: str | None) -> dt.datetime | None:
    """Parse PostgreSQL ISO-8601 UTC timestamp strings into aware UTC datetimes."""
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


def compute_percentile(sorted_values: Sequence[float], quantile: float) -> float | None:
    """Compute quantile in [0.0, 1.0] using R-7 / NIST linear interpolation.

    For n sorted samples x[0..n-1] and quantile q:
      i = q * (n - 1)
      lo = floor(i), hi = ceil(i)
      result = x[lo] + (i - lo) * (x[hi] - x[lo])
    Returns None when sorted_values is empty.
    """
    if not 0.0 <= quantile <= 1.0:
        raise ValueError(f"quantile must be within [0.0, 1.0], got {quantile}")
    n = len(sorted_values)
    if n == 0:
        return None
    if n == 1:
        return float(sorted_values[0])
    idx = quantile * (n - 1)
    lo = math.floor(idx)
    hi = math.ceil(idx)
    if lo == hi:
        return float(sorted_values[lo])
    frac = idx - lo
    return float(sorted_values[lo]) + frac * (float(sorted_values[hi]) - float(sorted_values[lo]))


def build_data_sync_job_request(
    *,
    name: str,
    priority: str = "NORMAL",
    source: str = "bench-source",
    destination: str = "bench-destination",
    record_count: int = 250,
    batch_size: int = 100,
    step_delay_ms: int = 0,
    max_retries: int = 0,
    timeout_ms: int = 300_000,
) -> dict[str, Any]:
    """Build a valid CreateJobRequest payload for DataSyncJobHandler."""
    if not name or not name.strip():
        raise ValueError("Job name must not be blank")
    if len(name) > 200:
        raise ValueError("Job name must not exceed 200 characters")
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


def validate_uuids(job_ids: Iterable[str]) -> list[str]:
    """Validate and canonicalize UUID strings to prevent malformed SQL literals."""
    validated: list[str] = []
    for raw in job_ids:
        validated.append(str(uuid.UUID(raw)))
    return validated


def build_measurements_sql(job_ids: Sequence[str]) -> str:
    """Build SQL selecting exact jobs.created_at and attempt-1 job_executions.started_at."""
    canonical_ids = validate_uuids(job_ids)
    if not canonical_ids:
        raise ValueError("job_ids must not be empty")
    in_clause = ", ".join(f"'{jid}'::uuid" for jid in canonical_ids)
    return f"""
SELECT
    j.id::text,
    j.name,
    j.status,
    to_char(j.created_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS job_created_at,
    COALESCE(e1.id::text, ''),
    COALESCE(e1.worker_id, ''),
    COALESCE(e1.status, ''),
    COALESCE(to_char(e1.started_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"'), ''),
    COALESCE(to_char(e1.finished_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"'), ''),
    COALESCE(e_last.status, ''),
    COALESCE(to_char(e_last.finished_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"'), ''),
    COALESCE(ec.attempt_count, 0)
FROM jobs j
LEFT JOIN job_executions e1
    ON e1.job_id = j.id AND e1.attempt_number = 1
LEFT JOIN LATERAL (
    SELECT status, finished_at
    FROM job_executions ex
    WHERE ex.job_id = j.id
    ORDER BY ex.attempt_number DESC
    LIMIT 1
) e_last ON TRUE
LEFT JOIN LATERAL (
    SELECT COUNT(*)::int AS attempt_count
    FROM job_executions ex2
    WHERE ex2.job_id = j.id
) ec ON TRUE
WHERE j.id IN ({in_clause})
ORDER BY j.created_at ASC, j.id ASC;
""".strip()


def build_status_counts_sql(job_ids: Sequence[str]) -> str:
    """Build SQL counting current statuses scoped strictly to job_ids."""
    canonical_ids = validate_uuids(job_ids)
    if not canonical_ids:
        raise ValueError("job_ids must not be empty")
    in_clause = ", ".join(f"'{jid}'::uuid" for jid in canonical_ids)
    return (
        "SELECT status, COUNT(*)::bigint "
        f"FROM jobs WHERE id IN ({in_clause}) GROUP BY status;"
    )


def parse_psql_measurement_rows(stdout_text: str) -> list[DbJobMeasurement]:
    """Parse pipe-delimited unaligned psql output rows into DbJobMeasurement records."""
    rows: list[DbJobMeasurement] = []
    for line in stdout_text.splitlines():
        stripped = line.strip()
        if not stripped:
            continue
        parts = line.split("|")
        if len(parts) != 12:
            raise ValueError(f"Expected 12 columns in psql measurement row, got {len(parts)}: {line!r}")
        created_at = parse_utc_timestamp(parts[3])
        if created_at is None:
            raise ValueError(f"Missing jobs.created_at in measurement row: {line!r}")
        rows.append(
            DbJobMeasurement(
                job_id=parts[0],
                name=parts[1],
                status=parts[2],
                job_created_at=created_at,
                first_execution_id=parts[4] or None,
                first_worker_id=parts[5] or None,
                first_execution_status=parts[6] or None,
                first_started_at=parse_utc_timestamp(parts[7]),
                first_finished_at=parse_utc_timestamp(parts[8]),
                final_execution_status=parts[9] or None,
                final_finished_at=parse_utc_timestamp(parts[10]),
                attempt_count=int(parts[11]),
            )
        )
    return rows


def parse_psql_status_counts(stdout_text: str) -> dict[str, int]:
    """Parse pipe-delimited `status|count` psql rows."""
    counts: dict[str, int] = {}
    for line in stdout_text.splitlines():
        stripped = line.strip()
        if not stripped:
            continue
        parts = stripped.split("|")
        if len(parts) != 2:
            raise ValueError(f"Expected 2 columns in status count row, got {len(parts)}: {line!r}")
        counts[parts[0]] = int(parts[1])
    return counts


def compute_run_metrics(
    *,
    run_id: str,
    worker_count: int,
    repetition: int,
    target_job_count: int,
    submission_outcomes: Sequence[SubmissionOutcome],
    db_measurements: Sequence[DbJobMeasurement],
    submission_elapsed_seconds: float,
    timed_out: bool,
    worker_count_verified: bool = True,
) -> BenchmarkRunResult:
    """Compute throughput, counts, and latency percentiles from observed run data.

    Execution throughput denominator uses the full measured cohort window:
    ``max(final_finished_at across all terminal jobs) - min(first_started_at across started jobs)``,
    so failed jobs finishing after the last successful job are included in the cohort window.
    Partial (timed-out or incomplete) runs set ``is_partial=True`` and leave
    ``execution_throughput_jobs_per_sec`` as ``None`` (exposing ``partial_execution_throughput_jobs_per_sec`` separately).
    """
    submitted_ids = {o.job_id for o in submission_outcomes if o.job_id is not None}
    total_submitted = len(submitted_ids)
    submission_failures = sum(1 for o in submission_outcomes if o.job_id is None)

    by_id = {m.job_id: m for m in db_measurements if m.job_id in submitted_ids}

    successful_jobs = 0
    dead_letter_jobs = 0
    cancelled_jobs = 0
    incomplete_jobs = 0
    retried_jobs = 0

    latencies_ms: list[float] = []
    created_times: list[dt.datetime] = []
    started_times: list[dt.datetime] = []
    terminal_finished_times: list[dt.datetime] = []

    for jid in submitted_ids:
        m = by_id.get(jid)
        if m is None:
            incomplete_jobs += 1
            continue

        if m.attempt_count > 1:
            retried_jobs += 1
        created_times.append(m.job_created_at)
        if m.first_started_at is not None:
            started_times.append(m.first_started_at)
            latencies_ms.append(m.submit_to_start_ms)  # type: ignore[arg-type]

        if m.status == "COMPLETED":
            successful_jobs += 1
            if m.final_finished_at is not None:
                terminal_finished_times.append(m.final_finished_at)
        elif m.status == "DEAD_LETTER":
            dead_letter_jobs += 1
            if m.final_finished_at is not None:
                terminal_finished_times.append(m.final_finished_at)
        elif m.status == "CANCELLED":
            cancelled_jobs += 1
            if m.final_finished_at is not None:
                terminal_finished_times.append(m.final_finished_at)
        else:
            incomplete_jobs += 1

    failed_jobs = dead_letter_jobs + cancelled_jobs
    is_partial = timed_out or incomplete_jobs > 0
    if is_partial:
        run_status = "PARTIAL_TIMEOUT"
    elif failed_jobs > 0 or submission_failures > 0:
        run_status = "COMPLETED_WITH_FAILURES"
    else:
        run_status = "COMPLETED"

    worker_verification_status = "VERIFIED" if worker_count_verified else "UNVERIFIED"
    worker_count_label = (
        str(worker_count) if worker_count_verified else f"{worker_count} (UNVERIFIED)"
    )

    submission_throughput = (
        total_submitted / submission_elapsed_seconds
        if total_submitted > 0 and submission_elapsed_seconds > 0
        else None
    )

    execution_window_seconds: float | None = None
    execution_throughput: float | None = None
    partial_execution_throughput: float | None = None
    if started_times and terminal_finished_times:
        window_sec = (max(terminal_finished_times) - min(started_times)).total_seconds()
        if window_sec > 0:
            execution_window_seconds = window_sec
            cohort_throughput = successful_jobs / window_sec
            if is_partial:
                if successful_jobs > 0:
                    partial_execution_throughput = cohort_throughput
            else:
                execution_throughput = cohort_throughput

    end_to_end_window_seconds: float | None = None
    if created_times and terminal_finished_times:
        e2e_sec = (max(terminal_finished_times) - min(created_times)).total_seconds()
        if e2e_sec > 0:
            end_to_end_window_seconds = e2e_sec

    sorted_latencies = sorted(latencies_ms)
    p50 = compute_percentile(sorted_latencies, 0.50)
    p99 = compute_percentile(sorted_latencies, 0.99)
    lat_min = sorted_latencies[0] if sorted_latencies else None
    lat_max = sorted_latencies[-1] if sorted_latencies else None
    lat_mean = (sum(sorted_latencies) / len(sorted_latencies)) if sorted_latencies else None

    return BenchmarkRunResult(
        run_id=run_id,
        worker_count=worker_count,
        repetition=repetition,
        target_job_count=target_job_count,
        total_submitted=total_submitted,
        submission_failures=submission_failures,
        successful_jobs=successful_jobs,
        failed_jobs=failed_jobs,
        dead_letter_jobs=dead_letter_jobs,
        cancelled_jobs=cancelled_jobs,
        incomplete_jobs=incomplete_jobs,
        retried_jobs=retried_jobs,
        worker_count_verified=worker_count_verified,
        worker_verification_status=worker_verification_status,
        worker_count_label=worker_count_label,
        is_partial=is_partial,
        run_status=run_status,
        submission_elapsed_seconds=submission_elapsed_seconds,
        execution_window_seconds=execution_window_seconds,
        end_to_end_window_seconds=end_to_end_window_seconds,
        submission_throughput_jobs_per_sec=submission_throughput,
        execution_throughput_jobs_per_sec=execution_throughput,
        partial_execution_throughput_jobs_per_sec=partial_execution_throughput,
        submit_to_start_p50_ms=p50,
        submit_to_start_p99_ms=p99,
        submit_to_start_min_ms=lat_min,
        submit_to_start_max_ms=lat_max,
        submit_to_start_mean_ms=lat_mean,
        latency_sample_count=len(sorted_latencies),
        timed_out=timed_out,
    )


def compute_worker_aggregates(runs: Sequence[BenchmarkRunResult]) -> list[dict[str, Any]]:
    """Aggregate repeated benchmark runs grouped by (worker count, verification status)."""
    grouped: dict[tuple[int, bool], list[BenchmarkRunResult]] = {}
    for run in runs:
        grouped.setdefault((run.worker_count, run.worker_count_verified), []).append(run)

    aggregates: list[dict[str, Any]] = []
    for worker_count, verified in sorted(grouped):
        group = grouped[(worker_count, verified)]
        sub_tps = [r.submission_throughput_jobs_per_sec for r in group if r.submission_throughput_jobs_per_sec is not None]
        # Exclude partial/timed-out runs from completed-run execution throughput aggregate.
        exec_tps = [
            r.execution_throughput_jobs_per_sec
            for r in group
            if not r.is_partial and r.execution_throughput_jobs_per_sec is not None
        ]
        p50s = [r.submit_to_start_p50_ms for r in group if r.submit_to_start_p50_ms is not None]
        p99s = [r.submit_to_start_p99_ms for r in group if r.submit_to_start_p99_ms is not None]

        verification_status = "VERIFIED" if verified else "UNVERIFIED"
        worker_count_label = str(worker_count) if verified else f"{worker_count} (UNVERIFIED)"

        aggregates.append({
            "worker_count": worker_count,
            "worker_count_verified": verified,
            "worker_verification_status": verification_status,
            "worker_count_label": worker_count_label,
            "repetitions": len(group),
            "completed_runs": sum(1 for r in group if not r.is_partial),
            "partial_runs": sum(1 for r in group if r.is_partial),
            "total_submitted": sum(r.total_submitted for r in group),
            "submission_failures": sum(r.submission_failures for r in group),
            "successful_jobs": sum(r.successful_jobs for r in group),
            "failed_jobs": sum(r.failed_jobs for r in group),
            "incomplete_jobs": sum(r.incomplete_jobs for r in group),
            "retried_jobs": sum(r.retried_jobs for r in group),
            "timed_out_runs": sum(1 for r in group if r.timed_out),
            "mean_submission_throughput_jobs_per_sec": (sum(sub_tps) / len(sub_tps)) if sub_tps else None,
            "mean_execution_throughput_jobs_per_sec": (sum(exec_tps) / len(exec_tps)) if exec_tps else None,
            "mean_submit_to_start_p50_ms": (sum(p50s) / len(p50s)) if p50s else None,
            "mean_submit_to_start_p99_ms": (sum(p99s) / len(p99s)) if p99s else None,
        })
    return aggregates


class RunWeaveApiClient:
    """Thread-safe HTTP client over Python stdlib urllib supporting JWT login and refresh."""

    def __init__(self, base_url: str, http_timeout_sec: float = 15.0) -> None:
        self.base_url = base_url.rstrip("/")
        self.http_timeout_sec = http_timeout_sec
        self._lock = threading.Lock()
        self._refresh_lock = threading.Lock()
        self._access_token: str | None = None
        self._refresh_token: str | None = None

    def register(self, email: str, password: str, full_name: str) -> dict[str, Any]:
        return self._request_json(
            "POST",
            "/v1/auth/register",
            body={"email": email, "password": password, "fullName": full_name},
            authenticated=False,
        )

    def login(self, email: str, password: str) -> dict[str, Any]:
        data = self._request_json(
            "POST",
            "/v1/auth/login",
            body={"email": email, "password": password},
            authenticated=False,
        )
        with self._lock:
            self._access_token = data["accessToken"]
            self._refresh_token = data["refreshToken"]
        return data

    def refresh(self, *, expected_stale_token: str | None = None) -> str | None:
        with self._refresh_lock:
            with self._lock:
                if expected_stale_token is not None and self._access_token and self._access_token != expected_stale_token:
                    return self._access_token
                if not self._refresh_token:
                    return None
                refresh_token = self._refresh_token
            try:
                data = self._request_json(
                    "POST",
                    "/v1/auth/refresh",
                    body={"refreshToken": refresh_token},
                    authenticated=False,
                )
            except Exception:
                return None
            with self._lock:
                self._access_token = data["accessToken"]
                self._refresh_token = data["refreshToken"]
                return self._access_token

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

    def create_job(self, body: dict[str, Any], idempotency_key: str) -> tuple[int, dict[str, Any]]:
        return self._request_json_with_status(
            "POST",
            "/v1/jobs",
            body=body,
            extra_headers={"Idempotency-Key": idempotency_key},
            authenticated=True,
        )

    def _current_access_token(self) -> str | None:
        with self._lock:
            return self._access_token

    def _request_json(
        self,
        method: str,
        path: str,
        *,
        body: dict[str, Any] | None = None,
        extra_headers: dict[str, str] | None = None,
        authenticated: bool = True,
    ) -> dict[str, Any]:
        _, payload = self._request_json_with_status(
            method,
            path,
            body=body,
            extra_headers=extra_headers,
            authenticated=authenticated,
        )
        return payload

    def _request_json_with_status(
        self,
        method: str,
        path: str,
        *,
        body: dict[str, Any] | None = None,
        extra_headers: dict[str, str] | None = None,
        authenticated: bool = True,
    ) -> tuple[int, dict[str, Any]]:
        token_before = self._current_access_token() if authenticated else None
        status, parsed = self._execute_once(
            method, path, body=body, extra_headers=extra_headers, token=token_before
        )
        if authenticated and status == 401:
            retry_token = self.refresh(expected_stale_token=token_before)
            if retry_token:
                status, parsed = self._execute_once(
                    method, path, body=body, extra_headers=extra_headers, token=retry_token
                )
        if status == 429:
            retry_after = parsed.get("_retry_after")
            raise RateLimitHitError(
                f"{method} {path} hit HTTP 429 Too Many Requests: {parsed.get('detail') or parsed}",
                retry_after_seconds=retry_after,
            )
        if not 200 <= status < 300:
            raise ApiClientError(
                f"{method} {path} failed with HTTP {status}: {parsed.get('detail') or parsed}",
                http_status=status,
            )
        return status, parsed

    def _execute_once(
        self,
        method: str,
        path: str,
        *,
        body: dict[str, Any] | None,
        extra_headers: dict[str, str] | None,
        token: str | None,
    ) -> tuple[int, dict[str, Any]]:
        url = f"{self.base_url}{path}"
        headers: dict[str, str] = {"Accept": "application/json, application/problem+json"}
        if extra_headers:
            headers.update(extra_headers)
        if token:
            headers["Authorization"] = f"Bearer {token}"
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
            raw_err = exc.read().decode("utf-8", errors="replace")
            try:
                parsed = json.loads(raw_err) if raw_err else {}
                if not isinstance(parsed, dict):
                    parsed = {"detail": raw_err}
            except json.JSONDecodeError:
                parsed = {"detail": raw_err}
            if exc.code == 429:
                retry_header = exc.headers.get("Retry-After")
                if retry_header and retry_header.isdigit():
                    parsed["_retry_after"] = int(retry_header)
            return exc.code, parsed
        except urllib.error.URLError as exc:
            raise ApiClientError(f"{method} {path} transport error: {exc.reason}") from exc


class PostgresClient:
    """Queries PostgreSQL using psql via Docker Compose, docker exec, or host psql."""

    def __init__(
        self,
        *,
        mode: str,
        compose_files: Sequence[str],
        env_file: str | None,
        pg_service: str,
        pg_container: str,
        pg_user: str,
        pg_db: str,
        pg_host: str,
        pg_port: int,
    ) -> None:
        self.mode = mode
        self.compose_files = list(compose_files)
        self.env_file = env_file
        self.pg_service = pg_service
        self.pg_container = pg_container
        self.pg_user = pg_user
        self.pg_db = pg_db
        self.pg_host = pg_host
        self.pg_port = pg_port

    def run_sql(self, sql: str) -> str:
        if self.mode == "docker-compose":
            cmd = ["docker", "compose"]
            for cf in self.compose_files:
                cmd.extend(["-f", cf])
            if self.env_file:
                cmd.extend(["--env-file", self.env_file])
            cmd.extend([
                "exec", "-T", self.pg_service,
                "psql", "-U", self.pg_user, "-d", self.pg_db,
                "-At", "-F", "|", "-v", "ON_ERROR_STOP=1", "-f", "-",
            ])
        elif self.mode == "docker-exec":
            cmd = [
                "docker", "exec", "-i", self.pg_container,
                "psql", "-U", self.pg_user, "-d", self.pg_db,
                "-At", "-F", "|", "-v", "ON_ERROR_STOP=1", "-f", "-",
            ]
        elif self.mode == "local-psql":
            cmd = [
                "psql", "-h", self.pg_host, "-p", str(self.pg_port),
                "-U", self.pg_user, "-d", self.pg_db,
                "-At", "-F", "|", "-v", "ON_ERROR_STOP=1", "-f", "-",
            ]
        else:
            raise ValueError(f"Unsupported pg_mode: {self.mode}")

        proc = subprocess.run(cmd, input=sql, capture_output=True, text=True, check=False)
        if proc.returncode != 0:
            raise RuntimeError(f"PostgreSQL query failed ({' '.join(cmd)}): {proc.stderr.strip()}")
        return proc.stdout

    def fetch_status_counts(self, job_ids: Sequence[str]) -> dict[str, int]:
        return parse_psql_status_counts(self.run_sql(build_status_counts_sql(job_ids)))

    def fetch_measurements(self, job_ids: Sequence[str]) -> list[DbJobMeasurement]:
        return parse_psql_measurement_rows(self.run_sql(build_measurements_sql(job_ids)))


def scale_compose_workers(
    *,
    worker_count: int,
    compose_files: Sequence[str],
    env_file: str | None,
    worker_service: str,
) -> None:
    """Scale only the worker service without recreating or restarting unrelated services."""
    cmd = ["docker", "compose"]
    for cf in compose_files:
        cmd.extend(["-f", cf])
    if env_file:
        cmd.extend(["--env-file", env_file])
    cmd.extend(["up", "-d", "--no-deps", "--scale", f"{worker_service}={worker_count}", worker_service])
    proc = subprocess.run(cmd, capture_output=True, text=True, check=False)
    if proc.returncode != 0:
        raise RuntimeError(f"Worker scaling command failed ({' '.join(cmd)}): {proc.stderr.strip()}")


def wait_for_workers_ready(
    client: RunWeaveApiClient,
    expected_workers: int,
    *,
    timeout_sec: float = 60.0,
    poll_interval_sec: float = 1.0,
) -> None:
    """Poll /api/v1/workers until expected ACTIVE, healthy, idle workers are registered."""
    deadline = time.monotonic() + timeout_sec
    last_summary = "no worker status fetched"
    while True:
        try:
            active = client.get_active_workers()
            healthy_idle = sum(
                1
                for w in active
                if w.get("heartbeatHealthy", True) and int(w.get("activeJobs", 0)) == 0
            )
            last_summary = f"active={len(active)}, healthy_idle={healthy_idle}"
            if len(active) == expected_workers and healthy_idle == expected_workers:
                return
        except ApiClientError as exc:
            if exc.http_status == 403:
                raise RuntimeError(
                    "Worker verification requires an ADMIN account (GET /api/v1/workers returned 403)."
                ) from exc
            last_summary = str(exc)
        if time.monotonic() >= deadline:
            raise TimeoutError(
                f"Timed out after {timeout_sec:.0f}s waiting for {expected_workers} ACTIVE healthy idle workers ({last_summary})"
            )
        time.sleep(poll_interval_sec)


def ensure_worker_count_verified_or_skipped(
    client: RunWeaveApiClient,
    *,
    expected_workers: int,
    user_role: str | None,
    manage_workers: bool,
    skip_worker_check: bool,
    worker_ready_timeout: float,
) -> bool:
    """Enforce worker-count verification policy and return True if verified, False if explicitly skipped."""
    if manage_workers:
        if skip_worker_check:
            raise RuntimeError("--skip-worker-check cannot be combined with --manage-workers")
        wait_for_workers_ready(client, expected_workers, timeout_sec=worker_ready_timeout)
        return True

    if user_role == "ADMIN":
        if skip_worker_check:
            print(
                f"WARNING: --skip-worker-check set; worker count {expected_workers} is UNVERIFIED."
            )
            return False
        wait_for_workers_ready(client, expected_workers, timeout_sec=worker_ready_timeout)
        return True

    if not skip_worker_check:
        raise RuntimeError(
            "Non-ADMIN account cannot verify active workers via /api/v1/workers when worker "
            "management is disabled. Authenticate as ADMIN or pass --skip-worker-check "
            "(results will be marked UNVERIFIED)."
        )

    print(
        f"WARNING: authenticated as role={user_role} with --skip-worker-check; "
        f"worker count {expected_workers} is UNVERIFIED."
    )
    return False


def submit_jobs_batch(
    client: RunWeaveApiClient,
    *,
    run_id: str,
    job_count: int,
    submit_concurrency: int,
    priority: str,
    source: str,
    destination: str,
    record_count: int,
    batch_size: int,
    step_delay_ms: int,
    max_retries: int,
    timeout_ms: int,
    retry_on_429: bool,
    max_submit_retries: int,
) -> tuple[list[SubmissionOutcome], float]:
    """Submit job_count unique DATA_SYNC jobs concurrently and return outcomes + elapsed seconds."""

    def submit_one(index: int) -> SubmissionOutcome:
        job_name = f"{run_id}-{index:05d}"
        idempotency_key = job_name
        body = build_data_sync_job_request(
            name=job_name,
            priority=priority,
            source=source,
            destination=destination,
            record_count=record_count,
            batch_size=batch_size,
            step_delay_ms=step_delay_ms,
            max_retries=max_retries,
            timeout_ms=timeout_ms,
        )

        attempts = 0
        while True:
            try:
                status, resp = client.create_job(body, idempotency_key)
                return SubmissionOutcome(
                    index=index,
                    name=job_name,
                    idempotency_key=idempotency_key,
                    job_id=resp.get("id"),
                    http_status=status,
                    error=None,
                    submitted_at_monotonic=time.monotonic(),
                )
            except RateLimitHitError as exc:
                attempts += 1
                if not retry_on_429 or attempts > max_submit_retries:
                    return SubmissionOutcome(
                        index=index,
                        name=job_name,
                        idempotency_key=idempotency_key,
                        job_id=None,
                        http_status=429,
                        error=(
                            f"{exc} (Pass --retry-on-429 or raise "
                            "RUNWEAVE_RATE_LIMIT_JOB_CREATE_MAX_REQUESTS for benchmark runs)"
                        ),
                        retry_after_seconds=exc.retry_after_seconds,
                        submitted_at_monotonic=time.monotonic(),
                    )
                wait_sec = max(1, exc.retry_after_seconds or 1)
                time.sleep(wait_sec)
            except ApiClientError as exc:
                return SubmissionOutcome(
                    index=index,
                    name=job_name,
                    idempotency_key=idempotency_key,
                    job_id=None,
                    http_status=exc.http_status,
                    error=str(exc),
                    submitted_at_monotonic=time.monotonic(),
                )

    t0 = time.monotonic()
    outcomes: list[SubmissionOutcome] = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=submit_concurrency) as executor:
        futures = [executor.submit(submit_one, i) for i in range(1, job_count + 1)]
        for fut in concurrent.futures.as_completed(futures):
            outcomes.append(fut.result())
    elapsed = time.monotonic() - t0
    outcomes.sort(key=lambda o: o.index)
    return outcomes, elapsed


def wait_for_terminal_jobs(
    pg: PostgresClient,
    job_ids: Sequence[str],
    *,
    timeout_sec: float,
    poll_interval_sec: float,
    progress_callback: Callable[[int, int, dict[str, int]], None] | None = None,
) -> bool:
    """Wait until all submitted jobs reach terminal states or timeout expires.

    Returns True if all jobs reached terminal states, False on timeout.
    """
    if not job_ids:
        return True
    deadline = time.monotonic() + timeout_sec
    total = len(job_ids)
    while True:
        counts = pg.fetch_status_counts(job_ids)
        terminal = sum(cnt for st, cnt in counts.items() if st in TERMINAL_JOB_STATUSES)
        if progress_callback is not None:
            progress_callback(terminal, total, counts)
        if terminal >= total:
            return True
        if time.monotonic() >= deadline:
            return False
        time.sleep(poll_interval_sec)


def export_raw_csv(
    path: pathlib.Path,
    *,
    run_result: BenchmarkRunResult,
    outcomes: Sequence[SubmissionOutcome],
    measurements: Sequence[DbJobMeasurement],
) -> None:
    by_id = {m.job_id: m for m in measurements}
    fieldnames = [
        "run_id",
        "worker_count",
        "worker_count_verified",
        "worker_verification_status",
        "worker_count_label",
        "repetition",
        "index",
        "job_id",
        "name",
        "idempotency_key",
        "http_status",
        "submission_error",
        "final_status",
        "attempt_count",
        "first_worker_id",
        "first_execution_status",
        "job_created_at",
        "first_started_at",
        "first_finished_at",
        "final_finished_at",
        "submit_to_start_ms",
        "execution_duration_ms",
    ]
    with path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames)
        writer.writeheader()
        for o in outcomes:
            m = by_id.get(o.job_id) if o.job_id else None
            writer.writerow({
                "run_id": run_result.run_id,
                "worker_count": run_result.worker_count,
                "worker_count_verified": run_result.worker_count_verified,
                "worker_verification_status": run_result.worker_verification_status,
                "worker_count_label": run_result.worker_count_label,
                "repetition": run_result.repetition,
                "index": o.index,
                "job_id": o.job_id or "",
                "name": o.name,
                "idempotency_key": o.idempotency_key,
                "http_status": o.http_status if o.http_status is not None else "",
                "submission_error": o.error or "",
                "final_status": m.status if m else ("SUBMISSION_FAILED" if o.error else "MISSING"),
                "attempt_count": m.attempt_count if m else 0,
                "first_worker_id": m.first_worker_id or "" if m else "",
                "first_execution_status": m.first_execution_status or "" if m else "",
                "job_created_at": m.job_created_at.isoformat() if m else "",
                "first_started_at": m.first_started_at.isoformat() if (m and m.first_started_at) else "",
                "first_finished_at": m.first_finished_at.isoformat() if (m and m.first_finished_at) else "",
                "final_finished_at": m.final_finished_at.isoformat() if (m and m.final_finished_at) else "",
                "submit_to_start_ms": (
                    f"{m.submit_to_start_ms:.3f}" if (m and m.submit_to_start_ms is not None) else ""
                ),
                "execution_duration_ms": (
                    f"{m.execution_duration_ms:.3f}" if (m and m.execution_duration_ms is not None) else ""
                ),
            })


def export_summary_reports(
    output_dir: pathlib.Path,
    *,
    suite_id: str,
    runs: Sequence[BenchmarkRunResult],
    aggregates: Sequence[dict[str, Any]],
    export_format: str,
    metadata: dict[str, Any],
) -> None:
    if export_format in ("json", "both"):
        payload = {
            "suite_id": suite_id,
            "generated_at_utc": dt.datetime.now(dt.timezone.utc).isoformat(),
            "percentile_method": "linear_interpolation_r7 (i = q * (n - 1))",
            "metadata": metadata,
            "runs": [dataclasses.asdict(r) for r in runs],
            "aggregates_by_worker_count": list(aggregates),
        }
        (output_dir / f"summary_{suite_id}.json").write_text(
            json.dumps(payload, indent=2) + "\n", encoding="utf-8"
        )

    if export_format in ("csv", "both"):
        runs_csv = output_dir / f"runs_{suite_id}.csv"
        fieldnames = [f.name for f in dataclasses.fields(BenchmarkRunResult)]
        with runs_csv.open("w", encoding="utf-8", newline="") as fh:
            writer = csv.DictWriter(fh, fieldnames=fieldnames)
            writer.writeheader()
            for r in runs:
                writer.writerow(dataclasses.asdict(r))

        if aggregates:
            agg_csv = output_dir / f"aggregates_{suite_id}.csv"
            with agg_csv.open("w", encoding="utf-8", newline="") as fh:
                writer = csv.DictWriter(fh, fieldnames=list(aggregates[0].keys()))
                writer.writeheader()
                for row in aggregates:
                    writer.writerow(row)


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="RunWeave Phase 1 baseline benchmark for DATA_SYNC jobs across 1, 2, or 4 workers."
    )
    parser.add_argument(
        "--api-url",
        default=os.environ.get("RUNWEAVE_API_URL", "http://127.0.0.1:8080/api"),
        help="Base RunWeave API URL (default: http://127.0.0.1:8080/api)",
    )
    parser.add_argument("--email", default=os.environ.get("RUNWEAVE_BENCH_EMAIL"))
    parser.add_argument("--password", default=os.environ.get("RUNWEAVE_BENCH_PASSWORD"))
    parser.add_argument(
        "--register",
        action="store_true",
        help="Attempt POST /v1/auth/register before logging in.",
    )
    parser.add_argument("--full-name", default="RunWeave Benchmark")
    parser.add_argument(
        "--workers",
        type=int,
        nargs="+",
        default=list(ALLOWED_WORKER_COUNTS),
        choices=ALLOWED_WORKER_COUNTS,
        help="Worker counts to benchmark (supported: 1, 2, 4; default: 1 2 4).",
    )
    parser.add_argument("--job-count", type=int, default=1000, help="Jobs per run (default: 1000).")
    parser.add_argument("--repetitions", type=int, default=3, help="Repetitions per worker count (default: 3).")
    parser.add_argument(
        "--submit-concurrency",
        type=int,
        default=16,
        help="Concurrent client HTTP submission threads (default: 16).",
    )
    parser.add_argument(
        "--priority",
        default="NORMAL",
        choices=("CRITICAL", "HIGH", "NORMAL", "LOW"),
        help="Priority assigned to benchmark jobs (default: NORMAL).",
    )
    parser.add_argument("--source", default="bench-source")
    parser.add_argument("--destination", default="bench-destination")
    parser.add_argument("--record-count", type=int, default=250)
    parser.add_argument("--batch-size", type=int, default=100)
    parser.add_argument("--step-delay-ms", type=int, default=0)
    parser.add_argument("--max-retries", type=int, default=0)
    parser.add_argument("--timeout-ms", type=int, default=300_000)
    parser.add_argument("--drain-timeout", type=float, default=300.0, help="Max wait seconds per run (default: 300).")
    parser.add_argument("--poll-interval", type=float, default=0.25, help="DB poll interval seconds (default: 0.25).")
    parser.add_argument("--http-timeout", type=float, default=15.0)
    parser.add_argument("--retry-on-429", action="store_true", help="Respect Retry-After and retry on HTTP 429.")
    parser.add_argument("--max-submit-retries", type=int, default=5)
    parser.add_argument(
        "--manage-workers",
        action="store_true",
        help="Scale only the Compose worker service via `docker compose up -d --no-deps --scale worker=N worker`.",
    )
    parser.add_argument(
        "--skip-worker-check",
        action="store_true",
        help="Skip /api/v1/workers verification (useful when authenticating with a non-ADMIN account).",
    )
    parser.add_argument("--worker-ready-timeout", type=float, default=60.0)
    parser.add_argument("--worker-service", default="worker")
    parser.add_argument(
        "--pg-mode",
        choices=("docker-compose", "docker-exec", "local-psql"),
        default="docker-compose",
        help="How to execute psql against PostgreSQL (default: docker-compose).",
    )
    parser.add_argument("--compose-file", action="append", dest="compose_files", default=[])
    parser.add_argument("--env-file", default=None)
    parser.add_argument("--pg-service", default=os.environ.get("RUNWEAVE_PG_SERVICE", "postgres"))
    parser.add_argument("--pg-container", default=os.environ.get("RUNWEAVE_PG_CONTAINER", "runweave-postgres"))
    parser.add_argument("--pg-user", default=os.environ.get("RUNWEAVE_PG_USER", "runweave"))
    parser.add_argument("--pg-db", default=os.environ.get("RUNWEAVE_PG_DB", "runweave"))
    parser.add_argument("--pg-host", default=os.environ.get("RUNWEAVE_PG_HOST", "127.0.0.1"))
    parser.add_argument("--pg-port", type=int, default=int(os.environ.get("RUNWEAVE_PG_PORT", "5432")))
    parser.add_argument(
        "--format",
        choices=("json", "csv", "both"),
        default="both",
        help="Export format (default: both).",
    )
    parser.add_argument("--output-dir", default="benchmark-results")
    parser.add_argument(
        "--allow-failures",
        action="store_true",
        help="Return exit code 0 even if some jobs fail or time out.",
    )
    args = parser.parse_args(argv)
    if args.job_count < 1:
        parser.error("--job-count must be >= 1")
    if args.repetitions < 1:
        parser.error("--repetitions must be >= 1")
    if args.submit_concurrency < 1:
        parser.error("--submit-concurrency must be >= 1")
    if args.drain_timeout <= 0 or args.poll_interval <= 0:
        parser.error("--drain-timeout and --poll-interval must be > 0")
    if args.manage_workers and args.skip_worker_check:
        parser.error("--skip-worker-check cannot be used when --manage-workers is enabled")
    if not args.compose_files:
        args.compose_files = ["docker-compose.yml"]
    return args


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    email = args.email or input("RunWeave email: ").strip()
    password = args.password or getpass.getpass("RunWeave password: ")
    if not email or not password:
        print("Email and password are required.", file=sys.stderr)
        return 2

    suite_id = f"{dt.datetime.now(dt.timezone.utc).strftime('%Y%m%dT%H%M%SZ')}-{uuid.uuid4().hex[:6]}"
    output_dir = pathlib.Path(args.output_dir) / suite_id
    output_dir.mkdir(parents=True, exist_ok=True)

    client = RunWeaveApiClient(args.api_url, http_timeout_sec=args.http_timeout)
    if args.register:
        try:
            client.register(email, password, args.full_name)
            print(f"Registered benchmark user {email}")
        except ApiClientError as exc:
            if exc.http_status == 409:
                print(f"User {email} already exists; proceeding to login.")
            else:
                print(f"Registration failed: {exc}", file=sys.stderr)
                return 1

    auth = client.login(email, password)
    user_role = auth.get("user", {}).get("role")
    print(f"Authenticated as {email} (role={user_role})")

    pg = PostgresClient(
        mode=args.pg_mode,
        compose_files=args.compose_files,
        env_file=args.env_file,
        pg_service=args.pg_service,
        pg_container=args.pg_container,
        pg_user=args.pg_user,
        pg_db=args.pg_db,
        pg_host=args.pg_host,
        pg_port=args.pg_port,
    )

    runs: list[BenchmarkRunResult] = []
    aborted_on_failure = False
    for worker_count in args.workers:
        if args.manage_workers:
            print(f"\nScaling Compose service '{args.worker_service}' to {worker_count} worker(s)...")
            scale_compose_workers(
                worker_count=worker_count,
                compose_files=args.compose_files,
                env_file=args.env_file,
                worker_service=args.worker_service,
            )

        for rep in range(1, args.repetitions + 1):
            worker_verified = ensure_worker_count_verified_or_skipped(
                client,
                expected_workers=worker_count,
                user_role=user_role,
                manage_workers=args.manage_workers,
                skip_worker_check=args.skip_worker_check,
                worker_ready_timeout=args.worker_ready_timeout,
            )
            worker_label = str(worker_count) if worker_verified else f"{worker_count} (UNVERIFIED)"
            run_id = f"bench-{suite_id}-w{worker_count}-r{rep}"
            print(
                f"\n=== Starting run {run_id} "
                f"(workers={worker_label}, rep={rep}/{args.repetitions}, jobs={args.job_count}) ==="
            )
            outcomes, submit_elapsed = submit_jobs_batch(
                client,
                run_id=run_id,
                job_count=args.job_count,
                submit_concurrency=args.submit_concurrency,
                priority=args.priority,
                source=args.source,
                destination=args.destination,
                record_count=args.record_count,
                batch_size=args.batch_size,
                step_delay_ms=args.step_delay_ms,
                max_retries=args.max_retries,
                timeout_ms=args.timeout_ms,
                retry_on_429=args.retry_on_429,
                max_submit_retries=args.max_submit_retries,
            )
            submitted_ids = [o.job_id for o in outcomes if o.job_id is not None]
            sub_failures = [o for o in outcomes if o.job_id is None]
            print(
                f"Submitted {len(submitted_ids)}/{args.job_count} jobs in {submit_elapsed:.2f}s "
                f"(submission failures={len(sub_failures)})"
            )
            if sub_failures:
                print(f"First submission error: {sub_failures[0].error}", file=sys.stderr)

            timed_out = False
            measurements: list[DbJobMeasurement] = []
            if submitted_ids:
                last_print = [0.0]

                def on_progress(done: int, total: int, counts: dict[str, int]) -> None:
                    now = time.monotonic()
                    if done >= total or (now - last_print[0]) >= 5.0:
                        last_print[0] = now
                        print(f"  Progress: {done}/{total} terminal ({counts})")

                completed_all = wait_for_terminal_jobs(
                    pg,
                    submitted_ids,
                    timeout_sec=args.drain_timeout,
                    poll_interval_sec=args.poll_interval,
                    progress_callback=on_progress,
                )
                timed_out = not completed_all
                measurements = pg.fetch_measurements(submitted_ids)

            run_result = compute_run_metrics(
                run_id=run_id,
                worker_count=worker_count,
                repetition=rep,
                target_job_count=args.job_count,
                submission_outcomes=outcomes,
                db_measurements=measurements,
                submission_elapsed_seconds=submit_elapsed,
                timed_out=timed_out,
                worker_count_verified=worker_verified,
            )
            runs.append(run_result)

            if args.format in ("csv", "both"):
                export_raw_csv(
                    output_dir / f"raw_{run_id}.csv",
                    run_result=run_result,
                    outcomes=outcomes,
                    measurements=measurements,
                )
            if args.format in ("json", "both"):
                by_id = {m.job_id: m for m in measurements}
                raw_jobs_json = []
                for o in outcomes:
                    m = by_id.get(o.job_id) if o.job_id else None
                    raw_jobs_json.append({
                        "index": o.index,
                        "job_id": o.job_id,
                        "name": o.name,
                        "idempotency_key": o.idempotency_key,
                        "http_status": o.http_status,
                        "submission_error": o.error,
                        "final_status": m.status if m else ("SUBMISSION_FAILED" if o.error else "MISSING"),
                        "attempt_count": m.attempt_count if m else 0,
                        "first_worker_id": m.first_worker_id if m else None,
                        "first_execution_status": m.first_execution_status if m else None,
                        "job_created_at": m.job_created_at.isoformat() if m else None,
                        "first_started_at": m.first_started_at.isoformat() if (m and m.first_started_at) else None,
                        "first_finished_at": m.first_finished_at.isoformat() if (m and m.first_finished_at) else None,
                        "final_finished_at": m.final_finished_at.isoformat() if (m and m.final_finished_at) else None,
                        "submit_to_start_ms": m.submit_to_start_ms if m else None,
                        "execution_duration_ms": m.execution_duration_ms if m else None,
                    })
                raw_payload = {
                    "run": dataclasses.asdict(run_result),
                    "jobs": raw_jobs_json,
                }
                (output_dir / f"raw_{run_id}.json").write_text(
                    json.dumps(raw_payload, indent=2) + "\n", encoding="utf-8"
                )

            if run_result.is_partial:
                tps_display = (
                    f"PARTIAL({run_result.partial_execution_throughput_jobs_per_sec:.2f})"
                    if run_result.partial_execution_throughput_jobs_per_sec is not None
                    else "PARTIAL(N/A)"
                )
            else:
                tps_display = (
                    f"{run_result.execution_throughput_jobs_per_sec:.2f}"
                    if run_result.execution_throughput_jobs_per_sec is not None
                    else "N/A"
                )
            print(
                f"Result {run_id} [workers={run_result.worker_count_label}, status={run_result.run_status}]: "
                f"submitted={run_result.total_submitted}, "
                f"ok={run_result.successful_jobs}, failed={run_result.failed_jobs}, "
                f"incomplete={run_result.incomplete_jobs}, "
                f"submit_tps={run_result.submission_throughput_jobs_per_sec}, "
                f"exec_tps={tps_display}, "
                f"p50_ms={run_result.submit_to_start_p50_ms}, "
                f"p99_ms={run_result.submit_to_start_p99_ms}"
            )

            run_has_issue = (
                run_result.submission_failures > 0
                or run_result.failed_jobs > 0
                or run_result.incomplete_jobs > 0
                or run_result.timed_out
            )
            if run_has_issue and not args.allow_failures:
                print(
                    f"Stopping suite early after run {run_id} reported issues "
                    f"(status={run_result.run_status}, submission_failures={run_result.submission_failures}, "
                    f"failed={run_result.failed_jobs}, incomplete={run_result.incomplete_jobs}). "
                    "Use --allow-failures to continue across repetitions despite failures.",
                    file=sys.stderr,
                )
                aborted_on_failure = True
                break
        if aborted_on_failure:
            break

    aggregates = compute_worker_aggregates(runs)
    export_summary_reports(
        output_dir,
        suite_id=suite_id,
        runs=runs,
        aggregates=aggregates,
        export_format=args.format,
        metadata={
            "api_url": args.api_url,
            "job_count": args.job_count,
            "repetitions": args.repetitions,
            "workers": args.workers,
            "submit_concurrency": args.submit_concurrency,
            "priority": args.priority,
            "payload": {
                "source": args.source,
                "destination": args.destination,
                "recordCount": args.record_count,
                "batchSize": args.batch_size,
                "simulateStepDelayMs": args.step_delay_ms,
            },
        },
    )
    print(f"\nExported benchmark reports to {output_dir}")

    has_issues = any(
        r.submission_failures > 0 or r.failed_jobs > 0 or r.incomplete_jobs > 0 or r.timed_out
        for r in runs
    )
    return 0 if (not has_issues or args.allow_failures) else 1


if __name__ == "__main__":
    raise SystemExit(main())
