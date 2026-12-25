#!/usr/bin/env python3
"""Unit tests for the isolated Phase 3 chaos failure test harness."""

from __future__ import annotations

import dataclasses
import io
import json
import pathlib
import sys
import threading
import time
import unittest
import uuid
from unittest import mock

SCRIPTS_DIR = pathlib.Path(__file__).resolve().parent
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import chaos_failure_test as cft  # noqa: E402


def _sample_fault(fault_type: str, host: str = "workerhost1") -> cft.FaultEvent:
    if fault_type == "WORKER_SIGKILL":
        return cft.FaultEvent(
            fault_id="fault-01",
            fault_type="WORKER_SIGKILL",
            target_service="worker",
            container_id="cid1234567890",
            container_name="runweave-chaos-worker-1",
            container_hostname=host,
            started_at_utc="2026-12-25T00:00:00Z",
            started_at_monotonic=1.0,
            completed_at_utc="2026-12-25T00:00:02Z",
            completed_at_monotonic=3.0,
            cohort_running_executions_before=16,
            cohort_active_during_fault=True,
            target_worker_id=f"{host}-worker-1",
            target_active_executions_before=4,
            docker_kill_utc="2026-12-25T00:00:00.100000Z",
            docker_die_utc="2026-12-25T00:00:00.150000Z",
            docker_start_utc="2026-12-25T00:00:01.000000Z",
        )
    return cft.FaultEvent(
        fault_id="fault-02",
        fault_type="REDIS_RESTART",
        target_service="redis",
        container_id="cidredis12345",
        container_name="runweave-chaos-redis",
        container_hostname="redis",
        started_at_utc="2026-12-25T00:00:05Z",
        started_at_monotonic=6.0,
        completed_at_utc="2026-12-25T00:00:12Z",
        completed_at_monotonic=13.0,
        cohort_running_executions_before=14,
        cohort_running_executions_during_outage=10,
        cohort_nonterminal_jobs_during_outage=20,
        cohort_active_during_fault=True,
        redis_healthy_after=True,
        redis_wakeup_channel=cft.WAKEUP_CHANNEL,
        redis_wakeup_subscribers_after=4,
        expected_redis_wakeup_subscribers=4,
        docker_die_utc="2026-12-25T00:00:05.200000Z",
        docker_start_utc="2026-12-25T00:00:10.300000Z",
    )


def _sample_correlation(fault_id: str = "fault-01", host: str = "workerhost1") -> dict[str, object]:
    return {
        "fault_id": fault_id,
        "container_name": "runweave-chaos-worker-1",
        "container_hostname": host,
        "target_worker_id": f"{host}-worker-1",
        "kill_window_start_utc": "2026-12-25T00:00:00.100000Z",
        "kill_window_end_utc": "2026-12-25T00:00:00.150000Z",
        "target_active_executions_before": 4,
        "timed_out_executions": 4,
        "retried_executions": 4,
        "unretried_executions": 0,
        "excluded_non_overlapping_same_worker": 0,
        "ambiguous_shared_execution_ids": [],
        "final_job_status_counts": {"COMPLETED": 4},
        "sample_traces": [],
    }


def _sample_trace(
    *,
    exec_id: str = "exec-1",
    job_id: str = "job-1",
    worker_id: str = "workerhost1-worker-1",
    hostname: str = "workerhost1",
    attempt: int = 1,
    epoch: int = 1,
    started_at: str = "2026-12-25T00:00:00.000000Z",
    finished_at: str = "2026-12-25T00:01:05.000000Z",
    retry_attempt: int | None = 2,
    retry_epoch: int | None = 2,
    retry_started_at: str = "2026-12-25T00:01:06.000000Z",
    retry_worker_id: str = "workerhost2-worker-1",
    retry_status: str = "SUCCEEDED",
    final_status: str = "COMPLETED",
) -> cft.ReclaimedExecutionTrace:
    return cft.ReclaimedExecutionTrace(
        timed_out_execution_id=exec_id,
        job_id=job_id,
        timed_out_worker_id=worker_id,
        timed_out_hostname=hostname,
        timed_out_status="TIMED_OUT",
        timed_out_attempt_number=attempt,
        timed_out_lease_epoch=epoch,
        timed_out_started_at_utc=started_at,
        timed_out_finished_at_utc=finished_at,
        retry_attempt_number=retry_attempt,
        retry_lease_epoch=retry_epoch,
        retry_started_at_utc=retry_started_at,
        retry_worker_id=retry_worker_id,
        retry_status=retry_status,
        final_finished_at_utc="2026-12-25T00:01:20.000000Z",
        final_job_status=final_status,
    )


def dataclasses_replace_fault(fault: cft.FaultEvent, **changes: object) -> cft.FaultEvent:
    return dataclasses.replace(fault, **changes)  # type: ignore[arg-type]


def _sample_audit(**overrides: object) -> cft.DbAuditSummary:
    base = dict(
        expected_count=100,
        accepted_count=100,
        accepted_missing_jobs=0,
        accepted_id_mismatches=0,
        ambiguous_count=0,
        ambiguous_persisted_jobs=0,
        ambiguous_unpersisted_jobs=0,
        rejected_count=0,
        rejected_unexpected_persisted_jobs=0,
        persisted_count=100,
        unexpected_prefixed_jobs=0,
        status_counts={"COMPLETED": 100},
        completed_jobs=100,
        dead_letter_jobs=0,
        cancelled_jobs=0,
        incomplete_jobs=0,
        jobs_retried=5,
        total_retries=5,
        execution_status_counts={"SUCCEEDED": 100, "TIMED_OUT": 5},
        duplicate_succeeded_jobs=0,
        concurrent_db_running_jobs=0,
        non_contiguous_attempt_jobs=0,
        db_execution_interval_overlap_jobs=0,
        dlq_mismatch_jobs=0,
        outbox_status_counts={"PUBLISHED": 105},
        unhealthy_offline_worker_drift_count=0,
    )
    base.update(overrides)
    return cft.DbAuditSummary(**base)  # type: ignore[arg-type]


class ChaosFailureHarnessTests(unittest.TestCase):
    def test_validate_isolated_project_rejects_dev_and_empty_names(self) -> None:
        for bad in ("", "   ", "runweave", "RunWeave", "default"):
            with self.assertRaises(ValueError):
                cft.validate_isolated_project(bad)
        self.assertEqual(cft.validate_isolated_project("runweave-chaos"), "runweave-chaos")

    def test_validate_api_url_matches_compose_port(self) -> None:
        cft.validate_api_url_matches_compose("http://127.0.0.1:18080/api", "127.0.0.1:18080")
        with self.assertRaises(ValueError):
            cft.validate_api_url_matches_compose("http://127.0.0.1:8080/api", "127.0.0.1:18080")
        with self.assertRaises(ValueError):
            cft.validate_api_url_matches_compose("http://10.0.0.5:18080/api", "127.0.0.1:18080")
        with self.assertRaises(ValueError):
            cft.validate_api_url_matches_compose("http://127.0.0.1:18080/api", None)

    def test_build_data_sync_chaos_payload_uses_simulate_step_delay_ms(self) -> None:
        body = cft.build_data_sync_chaos_payload(
            name="chaos-00001",
            priority="HIGH",
            record_count=500,
            batch_size=100,
            step_delay_ms=200,
            max_retries=3,
            timeout_ms=120_000,
        )
        self.assertEqual(body["jobType"], "DATA_SYNC")
        self.assertEqual(body["priority"], "HIGH")
        self.assertEqual(body["maxRetries"], 3)
        self.assertEqual(body["payload"]["simulateStepDelayMs"], 200)
        self.assertNotIn("stepDelayMs", body["payload"])

        with self.assertRaises(ValueError):
            cft.build_data_sync_chaos_payload(name="bad-delay", step_delay_ms=5_001)
        with self.assertRaises(ValueError):
            cft.build_data_sync_chaos_payload(name="bad-priority", priority="UNKNOWN")

    def test_submission_classification_and_stats_distinguish_accepted_ambiguous_rejected(self) -> None:
        records = [
            cft.SubmissionRecord(1, "k1", "k1", str(uuid.uuid4()), 201, None, "t", 1.0),
            cft.SubmissionRecord(2, "k2", "k2", None, 429, "rate limited", "t", 2.0),
            cft.SubmissionRecord(3, "k3", "k3", None, None, "ABORTED_BEFORE_SEND", "t", 3.0),
            cft.SubmissionRecord(4, "k4", "k4", None, None, "transport timeout", "t", 4.0),
            cft.SubmissionRecord(5, "k5", "k5", None, 503, "unavailable", "t", 5.0),
        ]
        self.assertEqual(records[0].classification, "ACCEPTED")
        self.assertEqual(records[1].classification, "REJECTED")
        self.assertEqual(records[2].classification, "REJECTED")
        self.assertEqual(records[3].classification, "AMBIGUOUS")
        self.assertEqual(records[4].classification, "AMBIGUOUS")

        stats = cft.compute_submission_stats(records)
        self.assertEqual(stats["by_classification"], {"ACCEPTED": 1, "AMBIGUOUS": 2, "REJECTED": 2})
        self.assertEqual(stats["by_http_status"]["201"], 1)
        self.assertEqual(stats["by_http_status"]["429"], 1)
        self.assertEqual(stats["by_http_status"]["ABORTED_BEFORE_SEND"], 1)
        self.assertEqual(stats["by_http_status"]["TRANSPORT_ERROR"], 1)
        self.assertEqual(stats["by_http_status"]["503"], 1)

    def test_parse_docker_inspect_container_enforces_project_and_service_labels(self) -> None:
        valid_payload = {
            "Id": "abc123def456",
            "Name": "/runweave-chaos-worker-1",
            "Config": {
                "Hostname": "abc123def456",
                "Labels": {
                    "com.docker.compose.project": "runweave-chaos",
                    "com.docker.compose.service": "worker",
                },
            },
            "State": {"Running": True, "StartedAt": "2026-12-25T05:00:00Z"},
        }
        info = cft.parse_docker_inspect_container(
            valid_payload, expected_project="runweave-chaos", expected_service="worker"
        )
        self.assertEqual(info.name, "runweave-chaos-worker-1")
        self.assertEqual(info.hostname, "abc123def456")
        self.assertTrue(info.running)

        wrong_project = {
            **valid_payload,
            "Config": {
                "Hostname": "abc123def456",
                "Labels": {
                    "com.docker.compose.project": "runweave",
                    "com.docker.compose.service": "worker",
                },
            },
        }
        with self.assertRaises(RuntimeError):
            cft.parse_docker_inspect_container(
                wrong_project, expected_project="runweave-chaos", expected_service="worker"
            )

    def test_cohort_tsv_and_scoped_reconciliation_sql_include_classification_and_worker_scope(self) -> None:
        uid = str(uuid.uuid4())
        jid1 = str(uuid.uuid4())
        records = [
            cft.SubmissionRecord(1, "chaos-r1-00001", "chaos-r1-00001", jid1, 201, None, "2026-12-25T00:00:00Z", 1.0),
            cft.SubmissionRecord(2, "chaos-r1-00002", "chaos-r1-00002", None, 429, "429", "2026-12-25T00:00:01Z", 2.0),
        ]
        tsv = cft.build_cohort_stdin_tsv(records)
        self.assertEqual(
            tsv,
            f"1\tchaos-r1-00001\t{jid1}\tACCEPTED\n2\tchaos-r1-00002\t\\N\tREJECTED\n",
        )
        sql = cft.build_reconciliation_sql(
            chaos_user_id=uid,
            run_prefix="chaos-r1",
            tsv_rows=tsv,
            worker_hostnames=["host-a", "host-b"],
            run_baseline_utc="2026-12-25T00:00:00.000000Z",
        )
        self.assertIn("CREATE TEMP TABLE chaos_cohort", sql)
        self.assertIn("submission_class = 'ACCEPTED' AND db_job_id IS NULL", sql)
        self.assertIn("w.hostname IN ('host-a', 'host-b')", sql)
        self.assertIn("w.registered_at >= '2026-12-25T00:00:00.000000Z'::timestamptz", sql)
        self.assertNotIn("DELETE FROM", sql)

    def test_parse_reconciliation_output_separates_rejected_from_lost_accepted(self) -> None:
        stdout = "\n".join([
            "COHORT_RECON|995|0|0|1|1|0|4|0",
            "UNEXPECTED_PREFIXED_JOBS|0",
            "JOB_STATUS|COMPLETED|994|42|40",
            "JOB_STATUS|DEAD_LETTER|2|6|2",
            "EXEC_STATUS|SUCCEEDED|994",
            "EXEC_STATUS|TIMED_OUT|45",
            "EXEC_STATUS|FAILED|3",
            "EXEC_ANOMALIES|0|0|0|0",
            "DLQ_MISMATCH|0",
            "OUTBOX_STATUS|PUBLISHED|1042",
            "OFFLINE_WORKER_DRIFT|0",
        ])
        parsed = cft.parse_reconciliation_output(stdout, expected_count=1000)
        self.assertEqual(parsed.accepted_count, 995)
        self.assertEqual(parsed.accepted_missing_jobs, 0)
        self.assertEqual(parsed.ambiguous_persisted_jobs, 1)
        self.assertEqual(parsed.rejected_count, 4)
        self.assertEqual(parsed.persisted_count, 996)
        self.assertEqual(parsed.incomplete_jobs, 0)
        self.assertEqual(parsed.jobs_retried, 42)
        self.assertEqual(parsed.total_retries, 48)
        self.assertEqual(parsed.execution_status_counts["TIMED_OUT"], 45)

    def test_evaluate_chaos_suite_rejects_noop_faults_drift_and_lost_jobs(self) -> None:
        faults = [_sample_fault("WORKER_SIGKILL"), _sample_fault("REDIS_RESTART")]
        correlations = [_sample_correlation()]
        ok, reasons = cft.evaluate_chaos_suite(
            aborted=False,
            summary=_sample_audit(),
            faults=faults,
            expected_worker_kills=1,
            expected_redis_restarts=1,
            worker_kill_correlations=correlations,
        )
        self.assertTrue(ok, reasons)

        # No-op faults (e.g. TIMED_OUT == 0 when worker kills > 0) must fail
        noop_ok, noop_reasons = cft.evaluate_chaos_suite(
            aborted=False,
            summary=_sample_audit(execution_status_counts={"SUCCEEDED": 100}, jobs_retried=0),
            faults=faults,
            expected_worker_kills=1,
            expected_redis_restarts=1,
            worker_kill_correlations=correlations,
        )
        self.assertFalse(noop_ok)
        self.assertTrue(any("No-op worker-kill" in r for r in noop_reasons))

        # Missing Redis fault or offline drift must fail
        drift_ok, drift_reasons = cft.evaluate_chaos_suite(
            aborted=False,
            summary=_sample_audit(unhealthy_offline_worker_drift_count=1, unexpected_prefixed_jobs=2),
            faults=[_sample_fault("WORKER_SIGKILL")],
            expected_worker_kills=1,
            expected_redis_restarts=1,
            worker_kill_correlations=correlations,
        )
        self.assertFalse(drift_ok)
        self.assertEqual(len(drift_reasons), 3)

    def test_workload_aware_activity_correlation_and_strict_fault_evidence(self) -> None:
        uid = str(uuid.uuid4())
        act_sql = cft.build_cohort_activity_sql(chaos_user_id=uid, run_prefix="chaos-r1")
        self.assertIn(f"WHERE j.created_by = '{uid}'::uuid", act_sql)
        self.assertIn("j.name LIKE 'chaos-r1' || '-%'", act_sql)
        self.assertIn("AND w.status = 'ACTIVE'", act_sql)
        self.assertNotIn("DELETE", act_sql)

        activity = cft.parse_cohort_activity_output("\n".join([
            "COHORT_ACTIVITY|50|12|50|12",
            "WORKER_EXEC|host-1|host-1-worker-1|7",
            "WORKER_EXEC|host-2|host-2-worker-1|5",
        ]))
        self.assertEqual(activity.running_executions, 12)
        self.assertEqual(len(activity.by_worker), 2)
        self.assertEqual(activity.by_worker[0].worker_id, "host-1-worker-1")

        timeline_sql = cft.build_worker_kill_timeline_sql(
            chaos_user_id=uid,
            run_prefix="chaos-r1",
            tsv_rows="1\tchaos-r1-00001\tjob-a\tACCEPTED\n2\tchaos-r1-00002\tjob-b\tACCEPTED\n",
            killed_hostnames=["host-1"],
        )
        self.assertIn("CREATE TEMP TABLE chaos_cohort", timeline_sql)
        self.assertIn("FROM chaos_cohort c", timeline_sql)
        self.assertIn("j.name LIKE 'chaos-r1' || '-%'", timeline_sql)
        traces = cft.parse_reclaimed_traces("\n".join([
            "RECLAIMED_TRACE|exec-a|job-a|host-1-worker-1|host-1|TIMED_OUT|1|1|2026-12-24T23:59:59Z|2026-12-25T00:01:05Z|2|2|2026-12-25T00:01:06Z|host-2-worker-1|SUCCEEDED|2026-12-25T00:01:20Z|COMPLETED",
            "RECLAIMED_TRACE|exec-b|job-b|host-1-worker-1|host-1|TIMED_OUT|1|1|2026-12-24T23:59:59Z|2026-12-25T00:01:05Z|||||||RETRY_SCHEDULED",
        ]))
        self.assertEqual(len(traces), 2)
        corrs = cft.correlate_worker_kill_faults(
            [_sample_fault("WORKER_SIGKILL", host="host-1")],
            traces,
            cohort_job_ids={"job-a", "job-b"},
        )
        self.assertEqual(corrs[0]["timed_out_executions"], 2)
        self.assertEqual(corrs[0]["retried_executions"], 1)
        self.assertEqual(corrs[0]["unretried_executions"], 1)

        # Unretried killed execution, missing Redis subscriber reconnect, and early workload finish must all fail
        bad_redis = dataclasses_replace_fault(
            _sample_fault("REDIS_RESTART"),
            redis_wakeup_subscribers_after=1,
            expected_redis_wakeup_subscribers=4,
            cohort_running_executions_during_outage=0,
            cohort_nonterminal_jobs_during_outage=0,
            cohort_active_during_fault=False,
        )
        ok, reasons = cft.evaluate_chaos_suite(
            aborted=False,
            summary=_sample_audit(),
            faults=[_sample_fault("WORKER_SIGKILL", host="host-1"), bad_redis],
            expected_worker_kills=1,
            expected_redis_restarts=1,
            worker_kill_correlations=corrs,
            fault_schedule_abort_reason="Workload drained before final fault",
        )
        self.assertFalse(ok)
        self.assertTrue(any("without correlated n+1 retry" in r.lower() for r in reasons))
        self.assertTrue(any("pub/sub reconnect" in r.lower() for r in reasons))
        self.assertTrue(any("workload/fault scheduling" in r.lower() for r in reasons))

    def test_time_specific_worker_kill_correlation_rules(self) -> None:
        kill1 = _sample_fault("WORKER_SIGKILL", host="host-1")  # kill window 00:00:00.10..00:00:00.15
        kill2 = dataclasses.replace(
            _sample_fault("WORKER_SIGKILL", host="host-2"),
            fault_id="fault-03",
            container_name="runweave-chaos-worker-2",
            container_hostname="host-2",
            target_worker_id="host-2-worker-1",
            started_at_utc="2026-12-25T00:00:20Z",
            docker_kill_utc="2026-12-25T00:00:20.100000Z",
            docker_die_utc="2026-12-25T00:00:20.150000Z",
            completed_at_utc="2026-12-25T00:00:22Z",
        )
        cohort = {"job-overlap-1", "job-overlap-2", "job-prekill", "job-other-worker", "job-bad-retry"}

        # 1. Timeout BEFORE the kill event on same target worker must NOT count
        prekill_trace = _sample_trace(
            exec_id="ex-pre",
            job_id="job-prekill",
            worker_id="host-1-worker-1",
            hostname="host-1",
            started_at="2026-12-24T23:58:00Z",
            finished_at="2026-12-24T23:59:59Z",
            retry_started_at="2026-12-25T00:00:00Z",
        )
        # 2. Timeout on another worker must NOT count for kill1
        other_worker_trace = _sample_trace(
            exec_id="ex-other",
            job_id="job-other-worker",
            worker_id="host-3-worker-1",
            hostname="host-3",
            started_at="2026-12-24T23:59:50Z",
            finished_at="2026-12-25T00:01:05Z",
        )
        # 3. Execution outside chaos cohort must NOT count
        non_cohort_trace = _sample_trace(
            exec_id="ex-noncohort",
            job_id="unrelated-job",
            worker_id="host-1-worker-1",
            hostname="host-1",
            started_at="2026-12-24T23:59:50Z",
            finished_at="2026-12-25T00:01:05Z",
        )
        # 4. Valid overlapping execution on kill1 & separate valid overlapping execution on kill2
        valid_k1 = _sample_trace(
            exec_id="ex-k1",
            job_id="job-overlap-1",
            worker_id="host-1-worker-1",
            hostname="host-1",
            attempt=1,
            epoch=1,
            started_at="2026-12-24T23:59:55Z",
            finished_at="2026-12-25T00:01:05Z",
            retry_attempt=2,
            retry_epoch=2,
            retry_started_at="2026-12-25T00:01:06Z",
            retry_worker_id="host-2-worker-1",
        )
        valid_k2 = _sample_trace(
            exec_id="ex-k2",
            job_id="job-overlap-2",
            worker_id="host-2-worker-1",
            hostname="host-2",
            attempt=1,
            epoch=1,
            started_at="2026-12-25T00:00:15Z",
            finished_at="2026-12-25T00:01:25Z",
            retry_attempt=2,
            retry_epoch=2,
            retry_started_at="2026-12-25T00:01:26Z",
            retry_worker_id="host-1-worker-new",
        )

        # Verify prekill + other worker + non-cohort alone yields 0 matches and FAILS evaluator
        bad_corrs = cft.correlate_worker_kill_faults(
            [kill1], [prekill_trace, other_worker_trace, non_cohort_trace], cohort_job_ids=cohort
        )
        self.assertEqual(bad_corrs[0]["timed_out_executions"], 0)
        self.assertEqual(bad_corrs[0]["excluded_non_overlapping_same_worker"], 1)
        ok_bad, bad_reasons = cft.evaluate_chaos_suite(
            aborted=False,
            summary=_sample_audit(),
            faults=[kill1],
            expected_worker_kills=1,
            expected_redis_restarts=0,
            worker_kill_correlations=bad_corrs,
        )
        self.assertFalse(ok_bad)
        self.assertTrue(any("0 timed_out cohort executions" in r.lower() for r in bad_reasons))

        # Verify retry attempt != N+1 fails recovery correlation
        wrong_attempt = _sample_trace(
            exec_id="ex-bad-retry",
            job_id="job-bad-retry",
            worker_id="host-1-worker-1",
            hostname="host-1",
            attempt=1,
            epoch=1,
            started_at="2026-12-24T23:59:55Z",
            finished_at="2026-12-25T00:01:05Z",
            retry_attempt=3,  # skipped attempt 2
            retry_epoch=2,
            retry_started_at="2026-12-25T00:01:06Z",
            retry_worker_id="host-2-worker-1",
        )
        corrs_wrong_retry = cft.correlate_worker_kill_faults([kill1], [wrong_attempt], cohort_job_ids=cohort)
        self.assertEqual(corrs_wrong_retry[0]["retried_executions"], 0)
        self.assertEqual(corrs_wrong_retry[0]["unretried_executions"], 1)

        # Verify two worker-kill events correlate independently and pass
        independent_corrs = cft.correlate_worker_kill_faults(
            [kill1, kill2],
            [prekill_trace, other_worker_trace, non_cohort_trace, valid_k1, valid_k2],
            cohort_job_ids=cohort,
        )
        self.assertEqual(len(independent_corrs), 2)
        self.assertEqual(independent_corrs[0]["timed_out_executions"], 1)
        self.assertEqual(independent_corrs[0]["sample_traces"][0]["job_id"], "job-overlap-1")
        self.assertEqual(independent_corrs[1]["timed_out_executions"], 1)
        self.assertEqual(independent_corrs[1]["sample_traces"][0]["job_id"], "job-overlap-2")
        ok_both, both_reasons = cft.evaluate_chaos_suite(
            aborted=False,
            summary=_sample_audit(),
            faults=[kill1, kill2],
            expected_worker_kills=2,
            expected_redis_restarts=0,
            worker_kill_correlations=independent_corrs,
        )
        self.assertTrue(ok_both, both_reasons)

    def test_workload_timing_waves_budget_and_drained_workload_failures(self) -> None:
        # 1. Insufficient duration (1 wave of 100 jobs * 100ms = 0.5s vs 1 kill + 5s Redis restart) fails clearly
        with self.assertRaises(ValueError) as ctx:
            cft.validate_workload_timing_budget(
                job_count=100,
                workers=4,
                worker_concurrency=50,
                record_count=100,
                batch_size=100,
                step_delay_ms=100,
                num_waves=1,
                wave_interval_seconds=16.0,
                worker_kills=1,
                redis_restarts=1,
                fault_interval_seconds=2.0,
                redis_outage_seconds=5.0,
            )
        self.assertIn("Insufficient workload timing budget", str(ctx.exception))

        # 2. Old 39.0s calibration (4 waves x 8.0s + 15.0s) is rejected against 84.0s worst-case fault budget
        with self.assertRaises(ValueError) as old_ctx:
            cft.validate_workload_timing_budget(
                job_count=100,
                workers=4,
                worker_concurrency=50,
                record_count=2500,
                batch_size=100,
                step_delay_ms=600,
                num_waves=4,
                wave_interval_seconds=8.0,
                worker_kills=1,
                redis_restarts=1,
                fault_interval_seconds=2.0,
                redis_outage_seconds=5.0,
            )
        self.assertIn("Insufficient workload timing budget", str(old_ctx.exception))

        # 3. Updated 100-job controlled waves pass worst-case budget (100.0s >= 84.0s)
        workload_sec, required_sec = cft.validate_workload_timing_budget(
            job_count=100,
            workers=4,
            worker_concurrency=50,
            record_count=2500,
            batch_size=100,
            step_delay_ms=800,
            num_waves=0,  # auto -> 6 waves
            wave_interval_seconds=16.0,
            worker_kills=1,
            redis_restarts=1,
            fault_interval_seconds=2.0,
            redis_outage_seconds=5.0,
        )
        self.assertAlmostEqual(workload_sec, 100.0, places=3)
        self.assertAlmostEqual(required_sec, 84.0, places=3)
        self.assertGreaterEqual(workload_sec, required_sec)

        # 4. Default 10,000-job configuration satisfies worst-case sequential fault budget (250.0s >= 225.0s)
        big_workload_sec, big_required_sec = cft.validate_workload_timing_budget(
            job_count=10000,
            workers=4,
            worker_concurrency=50,
            record_count=500,
            batch_size=100,
            step_delay_ms=1000,
            num_waves=0,  # auto -> 1 wave
            wave_interval_seconds=16.0,
            worker_kills=4,
            redis_restarts=2,
            fault_interval_seconds=10.0,
            redis_outage_seconds=5.0,
        )
        self.assertAlmostEqual(big_workload_sec, 250.0, places=3)
        self.assertAlmostEqual(big_required_sec, 225.0, places=3)
        self.assertGreaterEqual(big_workload_sec, big_required_sec)

        # 5. Controlled waves preserve 100% of planned jobs & cohort reconciliation
        plan = list(range(1, 101))
        waves = cft.partition_submission_waves(plan, cft.resolve_submission_waves(100, 0))
        self.assertEqual([len(w) for w in waves], [17, 17, 17, 17, 16, 16])
        self.assertEqual([item for wave in waves for item in wave], plan)

        # 6. Drained workload before all faults finish CANNOT report success
        drained_ok, drained_reasons = cft.evaluate_chaos_suite(
            aborted=False,
            summary=_sample_audit(),
            faults=[_sample_fault("REDIS_RESTART")],
            expected_worker_kills=1,
            expected_redis_restarts=1,
            worker_kill_correlations=[],
            fault_schedule_abort_reason="Workload drained before WORKER_SIGKILL could execute",
        )
        self.assertFalse(drained_ok)
        self.assertTrue(any("expected 1 worker_sigkill" in r.lower() for r in drained_reasons))

    def test_docker_events_recorder_readiness_timeout_failure_and_injection_block(self) -> None:
        # 1a. Unrelated, wrong-container, wrong-project, and stale events do NOT satisfy probe readiness
        noise_gate = threading.Event()
        noise_tokens: list[str] = []
        noise_ready = threading.Event()

        class NoiseOnlyStream:
            def __init__(self) -> None:
                self._items: list[str] | None = None
                self._idx = 0

            def __iter__(self):
                return self

            def __next__(self) -> str:
                if self._items is None:
                    noise_ready.wait(2.0)
                    tok = noise_tokens[0]
                    future_ns = cft.time.time_ns() + 10_000_000_000
                    self._items = [
                        json.dumps({
                            "Type": "container",
                            "Action": "health_status",
                            "id": "pg1",
                            "timeNano": future_ns,
                            "Actor": {"Attributes": {"com.docker.compose.project": "runweave-chaos"}},
                        }) + "\n",
                        json.dumps({
                            "Type": "container",
                            "Action": f"exec_start: test -n {tok}",
                            "id": "other-container",
                            "timeNano": future_ns,
                            "Actor": {"Attributes": {"com.docker.compose.project": "runweave-chaos"}},
                        }) + "\n",
                        json.dumps({
                            "Type": "container",
                            "Action": f"exec_start: test -n {tok}",
                            "id": "pg1",
                            "timeNano": future_ns,
                            "Actor": {"Attributes": {"com.docker.compose.project": "other-project"}},
                        }) + "\n",
                        json.dumps({
                            "Type": "container",
                            "Action": f"exec_start: test -n {tok}",
                            "id": "pg1",
                            "timeNano": 1000,
                            "Actor": {"Attributes": {"com.docker.compose.project": "runweave-chaos"}},
                        }) + "\n",
                    ]
                if self._idx < len(self._items):
                    line = self._items[self._idx]
                    self._idx += 1
                    return line
                noise_gate.wait(2.0)
                raise StopIteration

        noise_proc = mock.Mock()
        noise_proc.stdout = NoiseOnlyStream()
        noise_proc.stderr = io.StringIO("")
        noise_proc.poll.return_value = None
        noise_proc.terminate = mock.Mock(side_effect=lambda: noise_gate.set())
        noise_proc.wait = mock.Mock()

        def capture_noise_probe(token: str) -> None:
            noise_tokens.append(token)
            noise_ready.set()

        with mock.patch("subprocess.Popen", return_value=noise_proc):
            rec_noise = cft.DockerEventsRecorder("runweave-chaos")
            with self.assertRaises(TimeoutError):
                rec_noise.start(
                    timeout_sec=0.35,
                    expected_container_id="pg1",
                    probe=capture_noise_probe,
                    probe_retry_interval_sec=2.5,
                    stream_warmup_sec=0.0,
                )
            self.assertFalse(rec_noise.is_ready())
            self.assertEqual(len(noise_tokens), 1)
            self.assertIsNone(rec_noise.probe_matched_event_utc)

        # 1b. Matching container exec probe event with current token and fresh timestamp satisfies readiness once
        live_gate = threading.Event()
        valid_tokens: list[str] = []
        valid_probe_ready = threading.Event()

        class NoiseThenValidProbeStream:
            def __init__(self) -> None:
                self._items: list[str] | None = None
                self._idx = 0

            def __iter__(self):
                return self

            def __next__(self) -> str:
                if self._items is None:
                    valid_probe_ready.wait(2.0)
                    tok = valid_tokens[0]
                    future_ns = cft.time.time_ns() + 10_000_000_000
                    self._items = [
                        json.dumps({
                            "Type": "container",
                            "Action": "exec_start: test -n stale-token",
                            "id": "pg1",
                            "timeNano": future_ns,
                            "Actor": {"Attributes": {"com.docker.compose.project": "runweave-chaos"}},
                        }) + "\n",
                        json.dumps({
                            "Type": "container",
                            "Action": f"exec_start: test -n {tok}",
                            "id": "pg1",
                            "timeNano": future_ns,
                            "Actor": {"Attributes": {"com.docker.compose.project": "runweave-chaos"}},
                        }) + "\n",
                    ]
                if self._idx < len(self._items):
                    line = self._items[self._idx]
                    self._idx += 1
                    return line
                live_gate.wait(2.0)
                raise StopIteration

        ready_proc = mock.Mock()
        ready_proc.stdout = NoiseThenValidProbeStream()
        ready_proc.stderr = io.StringIO("")
        ready_proc.poll.return_value = None
        ready_proc.terminate = mock.Mock(side_effect=lambda: live_gate.set())
        ready_proc.wait = mock.Mock()

        def ok_probe(token: str) -> None:
            valid_tokens.append(token)
            valid_probe_ready.set()

        with mock.patch("subprocess.Popen", return_value=ready_proc):
            rec = cft.DockerEventsRecorder("runweave-chaos")
            rec.start(
                timeout_sec=2.0,
                expected_container_id="pg1",
                probe=ok_probe,
                probe_retry_interval_sec=2.5,
                stream_warmup_sec=0.0,
            )
            self.assertTrue(rec.is_ready())
            self.assertEqual(len(valid_tokens), 1)
            self.assertIsNotNone(rec.probe_matched_event_utc)
            rec.stop()

        # 2. Recorder startup failure when process exits immediately with stderr
        failed_proc = mock.Mock()
        failed_proc.stdout = io.StringIO("")
        failed_proc.stderr = io.StringIO("Cannot connect to Docker daemon\n")
        failed_proc.poll.return_value = 1
        failed_proc.terminate = mock.Mock()
        failed_proc.wait = mock.Mock()

        with mock.patch("subprocess.Popen", return_value=failed_proc):
            rec_fail = cft.DockerEventsRecorder("runweave-chaos")
            with self.assertRaises(RuntimeError) as err_ctx:
                rec_fail.start(timeout_sec=1.0, expected_container_id="pg1", stream_warmup_sec=0.0)
            self.assertIn("Cannot connect to Docker daemon", str(err_ctx.exception))
            self.assertFalse(rec_fail.is_ready())

        # 3. Recorder startup timeout when stream stays open without delivering events
        blocking_gate = threading.Event()

        class BlockingStream:
            def __iter__(self):
                return self

            def __next__(self) -> str:
                blocking_gate.wait(2.0)
                raise StopIteration

        timeout_proc = mock.Mock()
        timeout_proc.stdout = BlockingStream()
        timeout_proc.stderr = io.StringIO("")
        timeout_proc.poll.return_value = None
        timeout_proc.terminate = mock.Mock(side_effect=lambda: blocking_gate.set())
        timeout_proc.wait = mock.Mock()

        with mock.patch("subprocess.Popen", return_value=timeout_proc):
            rec_timeout = cft.DockerEventsRecorder("runweave-chaos")
            with self.assertRaises(TimeoutError):
                rec_timeout.start(
                    timeout_sec=0.35,
                    expected_container_id="pg1",
                    probe=lambda _tok: None,
                    probe_retry_interval_sec=2.5,
                    stream_warmup_sec=0.0,
                )
            self.assertFalse(rec_timeout.is_ready())
            timeout_proc.terminate.assert_called()

        # 4. Fault evaluation blocks pass when recorder was not ready
        blocked_ok, blocked_reasons = cft.evaluate_chaos_suite(
            aborted=False,
            summary=_sample_audit(),
            faults=[],
            expected_worker_kills=1,
            expected_redis_restarts=1,
            docker_events_ready=False,
        )
        self.assertFalse(blocked_ok)
        self.assertTrue(any("not ready" in r.lower() for r in blocked_reasons))

    def test_snapshot_events_matches_docker_actor_id_without_top_level_id(self) -> None:
        rec = cft.DockerEventsRecorder("runweave-chaos")
        rec.events = [
            {
                "Type": "container",
                "Action": "kill",
                "Actor": {"ID": "worker-cid-2", "Attributes": {"com.docker.compose.project": "runweave-chaos"}},
                "timeNano": 2000,
            },
            {
                "Type": "container",
                "Action": "die",
                "Actor": {"ID": "worker-cid-2", "Attributes": {"com.docker.compose.project": "runweave-chaos"}},
                "timeNano": 2500,
            },
            {
                "Type": "container",
                "Action": "kill",
                "Actor": {"ID": "other-worker", "Attributes": {"com.docker.compose.project": "runweave-chaos"}},
                "timeNano": 2100,
            },
            {
                "Type": "container",
                "Action": "start",
                "Actor": {"ID": "worker-cid-2", "Attributes": {"com.docker.compose.project": "runweave-chaos"}},
                "timeNano": 1500,
            },
        ]
        matched = cft.wait_for_docker_events(
            rec, "worker-cid-2", 2000, ("kill", "die"), timeout_sec=0.1
        )
        self.assertEqual([e["Action"] for e in matched], ["kill", "die"])

        parsed = cft.parse_docker_inspect_container(
            {
                "Id": "worker-cid-2",
                "Name": "/runweave-chaos-worker-2",
                "Config": {
                    "Hostname": "w2",
                    "Labels": {"com.docker.compose.project": "runweave-chaos", "com.docker.compose.service": "worker"},
                },
                "State": {"Running": False, "StartedAt": "2026-12-25T09:00:00Z"},
                "HostConfig": {"RestartPolicy": {"Name": "unless-stopped"}},
            },
            expected_project="runweave-chaos",
            expected_service="worker",
        )
        self.assertEqual(parsed.restart_policy, "unless-stopped")
        self.assertFalse(parsed.running)

    def test_redis_pubsub_numsub_parsing(self) -> None:
        ctrl = cft.ComposeChaosController(
            project_name="runweave-chaos",
            compose_files=["docker-compose.yml", "docker-compose.chaos.yml"],
            env_file=".env.chaos.example",
            pg_user="runweave_chaos",
            pg_db="runweave_chaos",
        )
        with mock.patch("subprocess.run") as mock_run:
            mock_run.return_value = mock.Mock(returncode=0, stdout=f"{cft.WAKEUP_CHANNEL}\n4\n", stderr="")
            self.assertEqual(ctrl.get_redis_pubsub_numsub(), 4)

    def test_abort_cleanup_queries_db_and_cancels_only_cohort_jobs(self) -> None:
        uid = str(uuid.uuid4())
        sql = cft.build_abort_cancellable_jobs_sql(chaos_user_id=uid, run_prefix="chaos-abc")
        self.assertIn(f"WHERE created_by = '{uid}'::uuid", sql)
        self.assertIn("name LIKE 'chaos-abc' || '-%'", sql)
        self.assertIn("status IN ('PENDING', 'QUEUED', 'RETRY_SCHEDULED')", sql)
        self.assertNotIn("DELETE", sql)

        compose = mock.Mock()
        compose.run_psql.return_value = "job-1\njob-2\n"
        api = mock.Mock()
        cancelled, failed = cft.cancel_nonterminal_cohort_jobs_on_abort(
            compose=compose, api=api, chaos_user_id=uid, run_prefix="chaos-abc"
        )
        self.assertEqual((cancelled, failed), (2, 0))
        api.cancel_job.assert_has_calls([mock.call("job-1"), mock.call("job-2")])

    def test_parse_args_rejects_dev_project_or_single_worker(self) -> None:
        with self.assertRaises(ValueError):
            cft.parse_args(["--compose-project", "runweave"])
        with self.assertRaises(SystemExit):
            cft.parse_args(["--workers", "1"])


if __name__ == "__main__":
    unittest.main()
