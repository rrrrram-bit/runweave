#!/usr/bin/env python3
"""Controlled RunWeave priority contention test (50/50 worker slots held)."""

import getpass
import json
import os
import subprocess
import sys
import time
import traceback
import urllib.error
import urllib.request
import uuid

BASE_URL = os.environ.get("RUNWEAVE_API_URL", "http://localhost:8080/api").rstrip("/")
PG_CONTAINER = os.environ.get("RUNWEAVE_PG_CONTAINER", "runweave-postgres")
PG_USER = os.environ.get("RUNWEAVE_PG_USER", "runweave")
PG_DB = os.environ.get("RUNWEAVE_PG_DB", "runweave")

# Matches JobStatus.java: PENDING, QUEUED, RUNNING, RETRY_SCHEDULED, COMPLETED, DEAD_LETTER, CANCELLED
TERMINAL_STATUSES = ("COMPLETED", "CANCELLED", "DEAD_LETTER")


class RateLimitError(RuntimeError):
    """Raised when the API returns HTTP 429 Too Many Requests."""


def api_call(method: str, path: str, token: str | None = None, body: dict | None = None) -> dict:
    url = f"{BASE_URL}{path}"
    headers = {"Accept": "application/json"}
    data = None
    if body is not None:
        headers["Content-Type"] = "application/json"
        data = json.dumps(body).encode("utf-8")
    if token is not None:
        headers["Authorization"] = f"Bearer {token}"

    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            raw = resp.read().decode("utf-8")
            return json.loads(raw) if raw else {}
    except urllib.error.HTTPError as exc:
        detail = exc.read().decode("utf-8", errors="replace")
        if exc.code == 429:
            retry_after = exc.headers.get("Retry-After", "unknown")
            raise RateLimitError(
                f"{method} {path} hit HTTP 429 Rate Limit (Retry-After={retry_after}s): {detail}"
            ) from None
        raise RuntimeError(f"{method} {path} failed with HTTP {exc.code}: {detail}") from None


def get_active_worker(token: str) -> dict:
    page = api_call("GET", "/v1/workers?page=0&size=20", token=token)
    active = [w for w in page.get("workers", []) if w.get("status") == "ACTIVE"]
    if len(active) != 1:
        raise RuntimeError(f"Expected exactly 1 ACTIVE worker, found {len(active)}")
    return active[0]


def check_no_interfering_jobs(token: str) -> None:
    for status in ("PENDING", "QUEUED", "RUNNING", "RETRY_SCHEDULED"):
        page = api_call("GET", f"/v1/jobs?status={status}&page=0&size=1", token=token)
        total = int(page.get("totalElements", 0))
        if total > 0:
            raise RuntimeError(
                f"Preflight failed: found {total} existing {status} job(s) that could interfere with contention."
            )


def cancel_tagged_queued_jobs(token: str | None, job_ids: list[str]) -> None:
    """Cancel only PENDING/QUEUED/RETRY_SCHEDULED jobs created by this run_tag; never cancel RUNNING jobs."""
    if not token or not job_ids:
        return
    cancelled = 0
    failed = 0
    for jid in job_ids:
        try:
            job = api_call("GET", f"/v1/jobs/{jid}", token=token)
            if job.get("status") in ("PENDING", "QUEUED", "RETRY_SCHEDULED"):
                api_call("POST", f"/v1/jobs/{jid}/cancel", token=token)
                cancelled += 1
        except Exception as exc:
            failed += 1
            print(f"Cleanup warning: failed to cancel job {jid}: {exc}", file=sys.stderr)
    if cancelled > 0 or failed > 0:
        print(f"Cleanup cancellation summary: cancelled={cancelled}, failed={failed} (scoped to this run_tag).")


def drain_and_summarize_run_jobs(
    token: str | None,
    run_tag: str,
    blocker_ids: list[str],
    test_jobs: list[dict],
    drain_timeout_sec: float = 90.0,
) -> bool:
    """Wait for all run-tagged jobs to reach terminal states and print final summary.

    Returns True only if all created jobs reached terminal states before timeout.
    """
    all_ids = blocker_ids + [tj["id"] for tj in test_jobs]
    if not token or not all_ids:
        return True

    print(f"\nDraining all {len(all_ids)} run-tagged job(s) to terminal state (timeout={int(drain_timeout_sec)}s)...")
    statuses: dict[str, str] = {}
    deadline = time.monotonic() + drain_timeout_sec

    while True:
        statuses.clear()
        for jid in all_ids:
            try:
                statuses[jid] = api_call("GET", f"/v1/jobs/{jid}", token=token)["status"]
            except Exception as exc:
                statuses[jid] = f"ERROR({exc})"

        remaining = [jid for jid, st in statuses.items() if st not in TERMINAL_STATUSES]
        if not remaining or time.monotonic() >= deadline:
            break
        time.sleep(1.0)

    completed_count = sum(1 for st in statuses.values() if st == "COMPLETED")
    cancelled_count = sum(1 for st in statuses.values() if st == "CANCELLED")
    dead_letter_count = sum(1 for st in statuses.values() if st == "DEAD_LETTER")
    still_running_ids = [jid for jid, st in statuses.items() if st == "RUNNING"]
    other_non_terminal = [
        (jid, st) for jid, st in statuses.items() if st not in TERMINAL_STATUSES and st != "RUNNING"
    ]

    print(f"\n--- Final Run Summary (run_tag={run_tag}) ---")
    print(f"COMPLETED:     {completed_count}")
    print(f"CANCELLED:     {cancelled_count}")
    print(f"DEAD_LETTER:   {dead_letter_count}")
    print(f"STILL_RUNNING: {len(still_running_ids)}")

    if test_jobs:
        print("Priority test job final statuses:")
        for tj in test_jobs:
            print(
                f"  - {tj['priority']:<8} | id={tj['id']} | name={tj['name']} | "
                f"status={statuses.get(tj['id'], 'UNKNOWN')}"
            )

    if still_running_ids or other_non_terminal:
        print(
            "WARNING: Drain timeout expired before all run-tagged jobs reached terminal state; "
            "cleanup is NOT complete.",
            file=sys.stderr,
        )
        if still_running_ids:
            print(f"Remaining RUNNING job IDs ({len(still_running_ids)}): {still_running_ids}", file=sys.stderr)
        if other_non_terminal:
            print(f"Remaining non-terminal jobs: {other_non_terminal}", file=sys.stderr)
        return False

    print("All run-tagged blocker and test jobs reached terminal state.")
    return True


def query_db_authoritative_order(run_tag: str) -> list[tuple[str, str, str, str, str, int]]:
    sql = f"""
    SELECT j.priority,
           j.name,
           e.worker_id,
           e.started_at::text AS claim_started_at,
           COALESCE(
               (SELECT MIN(l.logged_at)::text
                FROM job_logs l
                WHERE l.execution_id = e.id
                  AND l.message LIKE 'Starting simulated data sync%'),
               'N/A'
           ) AS handler_started_at,
           (SELECT COUNT(*)::int FROM job_executions ex2 WHERE ex2.job_id = j.id) AS exec_count
    FROM jobs j
    JOIN job_executions e ON e.job_id = j.id
    WHERE j.name LIKE '{run_tag}-test-%'
    ORDER BY e.started_at ASC, e.id ASC;
    """
    proc = subprocess.run(
        [
            "docker",
            "exec",
            PG_CONTAINER,
            "psql",
            "-U",
            PG_USER,
            "-d",
            PG_DB,
            "-At",
            "-F",
            "|",
            "-c",
            sql,
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    if proc.returncode != 0:
        raise RuntimeError(f"psql query failed: {proc.stderr.strip()}")
    rows = []
    for line in proc.stdout.strip().splitlines():
        if line.strip():
            parts = line.split("|")
            if len(parts) == 6:
                rows.append((parts[0], parts[1], parts[2], parts[3], parts[4], int(parts[5])))
    return rows


def run_test(email: str, password: str) -> int:
    token: str | None = None
    run_tag = f"prio-{int(time.time())}-{uuid.uuid4().hex[:6]}"
    blocker_ids: list[str] = []
    test_jobs: list[dict] = []
    passed = False
    drained = False

    try:
        auth = api_call("POST", "/v1/auth/login", body={"email": email, "password": password})
        token = auth["accessToken"]
        if auth.get("user", {}).get("role") != "ADMIN":
            raise RuntimeError("Account must have ADMIN role to inspect /v1/workers.")

        # 1. Preflight: verify worker maxConcurrency=50, activeJobs=0, and no interfering jobs
        worker = get_active_worker(token)
        if worker["maxConcurrency"] != 50:
            raise RuntimeError(f"Expected maxConcurrency=50, got {worker['maxConcurrency']}")
        if worker["activeJobs"] != 0:
            raise RuntimeError(f"Worker has {worker['activeJobs']} activeJobs; wait until idle.")
        check_no_interfering_jobs(token)
        print(
            f"Preflight OK on {worker['id']}: maxConcurrency=50, activeJobs=0, "
            f"no pending/queued/running/retry jobs (run_tag={run_tag})"
        )

        # 2. Submit 50 LOW-priority blocker jobs (12 batches * 5000ms = ~60s each).
        # Note: 50 blockers + 4 test jobs = 54 POST /v1/jobs calls, which shares the
        # 60/60s per-user rate limit with any recent job creations; 429 is handled explicitly.
        blocker_payload = {
            "source": "contention-hold",
            "destination": "contention-sink",
            "recordCount": 1200,
            "batchSize": 100,
            "simulateStepDelayMs": 5000,
        }
        print("Submitting 50 LOW-priority blocker jobs (~60s each) to saturate 50/50 slots...")
        for i in range(1, 51):
            job = api_call(
                "POST",
                "/v1/jobs",
                token=token,
                body={
                    "name": f"{run_tag}-blocker-{i:02d}",
                    "jobType": "DATA_SYNC",
                    "priority": "LOW",
                    "scheduleType": "IMMEDIATE",
                    "payload": blocker_payload,
                },
            )
            blocker_ids.append(job["id"])

        # 3. Wait until all 50 blockers are RUNNING and worker activeJobs == 50
        print("Waiting for all 50 blockers to reach RUNNING (50/50)...")
        deadline = time.monotonic() + 20.0
        saturated = False
        while time.monotonic() < deadline:
            worker = get_active_worker(token)
            if worker["activeJobs"] == 50:
                running_count = sum(
                    1
                    for jid in blocker_ids
                    if api_call("GET", f"/v1/jobs/{jid}", token=token)["status"] == "RUNNING"
                )
                if running_count == 50:
                    saturated = True
                    break
            time.sleep(0.5)
        if not saturated:
            raise RuntimeError("ABORT: Timed out waiting for 50/50 blockers to be RUNNING.")

        print(f"Confirmed 50/50 slots held on {worker['id']}.")

        # 4. Submit 4 priority test jobs in reverse order: LOW, NORMAL, HIGH, CRITICAL
        for prio in ("LOW", "NORMAL", "HIGH", "CRITICAL"):
            created = api_call(
                "POST",
                "/v1/jobs",
                token=token,
                body={
                    "name": f"{run_tag}-test-{prio.lower()}",
                    "jobType": "DATA_SYNC",
                    "priority": prio,
                    "scheduleType": "IMMEDIATE",
                    "payload": {
                        "source": "prio-src",
                        "destination": "prio-dst",
                        "recordCount": 100,
                        "batchSize": 100,
                        "simulateStepDelayMs": 1000,
                    },
                },
            )
            test_jobs.append({"id": created["id"], "priority": prio, "name": created["name"]})

        # 5. Require all 4 priority test jobs to be QUEUED simultaneously while 50/50 blockers are RUNNING
        queued_deadline = time.monotonic() + 10.0
        statuses: dict[str, str] = {}
        all_queued = False
        while time.monotonic() < queued_deadline:
            statuses = {
                tj["priority"]: api_call("GET", f"/v1/jobs/{tj['id']}", token=token)["status"]
                for tj in test_jobs
            }
            if all(s == "QUEUED" for s in statuses.values()):
                all_queued = True
                break
            if any(s in ("RUNNING", "COMPLETED", "DEAD_LETTER", "CANCELLED") for s in statuses.values()):
                raise RuntimeError(f"ABORT: A test job left QUEUED before all 4 were QUEUED: {statuses}")
            time.sleep(0.2)
        if not all_queued:
            raise RuntimeError(f"ABORT: Timed out waiting for all 4 test jobs to reach QUEUED: {statuses}")

        worker_after_queue = get_active_worker(token)
        blocker_statuses = [
            api_call("GET", f"/v1/jobs/{jid}", token=token)["status"] for jid in blocker_ids
        ]
        if worker_after_queue["activeJobs"] != 50 or any(s != "RUNNING" for s in blocker_statuses):
            raise RuntimeError(
                f"ABORT: Blockers did not remain 50/50 RUNNING during queue gate "
                f"(activeJobs={worker_after_queue['activeJobs']}/50)."
            )

        print(f"Confirmed all 4 test jobs are QUEUED simultaneously while 50/50 blockers are RUNNING: {statuses}")

        # 6. Wait for 60s blockers to release slots and all 4 priority test jobs to reach terminal state
        print("Waiting for blockers to release slots (~60s) and all 4 priority test jobs to complete...")
        wait_deadline = time.monotonic() + 100.0
        final_test_statuses: dict[str, str] = {}
        while time.monotonic() < wait_deadline:
            final_test_statuses = {
                tj["priority"]: api_call("GET", f"/v1/jobs/{tj['id']}", token=token)["status"]
                for tj in test_jobs
            }
            if all(s in TERMINAL_STATUSES for s in final_test_statuses.values()):
                break
            time.sleep(0.5)
        else:
            raise RuntimeError(
                f"ABORT: Timed out waiting for priority test jobs to finish: {final_test_statuses}"
            )

        if any(st != "COMPLETED" for st in final_test_statuses.values()):
            raise RuntimeError(
                f"FAIL: All 4 priority test jobs must reach COMPLETED, got {final_test_statuses}"
            )

        # 7. Verify single execution per test job and authoritative DB started_at timestamps
        db_rows = query_db_authoritative_order(run_tag)
        if len(db_rows) != 4 or any(row[5] != 1 for row in db_rows):
            raise RuntimeError(f"FAIL: Expected exactly 1 execution per test job (4 total), got rows={db_rows}")

        print("\nAuthoritative PostgreSQL Claim Order vs Handler Start Order:")
        for idx, (prio, name, worker_id, claim_ts, handler_ts, exec_count) in enumerate(db_rows, start=1):
            print(
                f"{idx}. {prio:<8} | {name} | worker={worker_id} | "
                f"claim_started_at={claim_ts} | handler_started_at={handler_ts} | execs={exec_count}"
            )

        observed_db_order = [row[0] for row in db_rows]
        if observed_db_order != ["CRITICAL", "HIGH", "NORMAL", "LOW"]:
            raise RuntimeError(
                f"FAIL: Expected ['CRITICAL', 'HIGH', 'NORMAL', 'LOW'], got {observed_db_order}"
            )

        print("\nPASS: CRITICAL -> HIGH -> NORMAL -> LOW verified in PostgreSQL.")
        passed = True
    finally:
        # Cleanup and draining only; never return or suppress exceptions from try.
        all_created = blocker_ids + [tj["id"] for tj in test_jobs]
        if not passed:
            try:
                cancel_tagged_queued_jobs(token, all_created)
            except Exception as cleanup_exc:
                print(f"Cleanup error (non-fatal to original exception): {cleanup_exc}", file=sys.stderr)
        try:
            drained = drain_and_summarize_run_jobs(
                token, run_tag, blocker_ids, test_jobs, drain_timeout_sec=90.0
            )
        except Exception as drain_exc:
            drained = False
            print(f"Drain error (non-fatal to original exception): {drain_exc}", file=sys.stderr)

    if passed and not drained:
        print("FAIL: Priority order passed, but blocker drain did not complete before timeout.", file=sys.stderr)
    return 0 if passed and drained else 1


def main() -> int:
    email = os.environ.get("RUNWEAVE_ADMIN_EMAIL") or input("Admin email: ").strip()
    password = os.environ.get("RUNWEAVE_ADMIN_PASSWORD") or getpass.getpass("Admin password: ")
    try:
        return run_test(email, password)
    except Exception:
        traceback.print_exc(file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
