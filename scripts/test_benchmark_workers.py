#!/usr/bin/env python3
"""Unit tests for RunWeave Phase 1 benchmark script calculations and parsing."""

from __future__ import annotations

import csv
import datetime as dt
import json
import pathlib
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))

import benchmark_workers as bw


class BenchmarkCalculationsTest(unittest.TestCase):

    def test_percentile_linear_interpolation_and_edge_cases(self) -> None:
        self.assertIsNone(bw.compute_percentile([], 0.50))
        self.assertEqual(42.5, bw.compute_percentile([42.5], 0.50))
        self.assertEqual(42.5, bw.compute_percentile([42.5], 0.99))

        # 5 elements: indices 0..4 => p50 index 2.0 (30.0), p99 index 3.96 => 40 + 0.96*(50-40) = 49.6
        samples = [10.0, 20.0, 30.0, 40.0, 50.0]
        self.assertAlmostEqual(30.0, bw.compute_percentile(samples, 0.50) or 0.0, places=6)
        self.assertAlmostEqual(49.6, bw.compute_percentile(samples, 0.99) or 0.0, places=6)

        with self.assertRaises(ValueError):
            bw.compute_percentile(samples, 1.01)

    def test_build_data_sync_job_request_validates_bounds(self) -> None:
        req = bw.build_data_sync_job_request(name="bench-1")
        self.assertEqual("DATA_SYNC", req["jobType"])
        self.assertEqual("IMMEDIATE", req["scheduleType"])
        self.assertEqual(250, req["payload"]["recordCount"])
        self.assertEqual(100, req["payload"]["batchSize"])

        with self.assertRaises(ValueError):
            bw.build_data_sync_job_request(name="   ")
        with self.assertRaises(ValueError):
            bw.build_data_sync_job_request(name="x", batch_size=0)
        with self.assertRaises(ValueError):
            bw.build_data_sync_job_request(name="x", record_count=1_000_001)

    def test_sql_uses_attempt_one_and_validates_uuids(self) -> None:
        id1 = "11111111-1111-1111-1111-111111111111"
        id2 = "22222222-2222-2222-2222-222222222222"
        sql = bw.build_measurements_sql([id1, id2])
        self.assertIn("e1.attempt_number = 1", sql)
        self.assertIn(f"'{id1}'::uuid", sql)
        self.assertIn(f"'{id2}'::uuid", sql)

        with self.assertRaises(ValueError):
            bw.build_measurements_sql(["not-a-uuid; DROP TABLE jobs;"])

    def test_parse_psql_measurement_rows_and_compute_metrics(self) -> None:
        j1 = "11111111-1111-1111-1111-111111111111"
        j2 = "22222222-2222-2222-2222-222222222222"
        j3 = "33333333-3333-3333-3333-333333333333"
        j4 = "44444444-4444-4444-4444-444444444444"

        raw_rows = "\n".join([
            f"{j1}|r-1|COMPLETED|2026-12-24T10:00:00.000000Z|e1|w1|SUCCEEDED|2026-12-24T10:00:00.100000Z|2026-12-24T10:00:00.500000Z|SUCCEEDED|2026-12-24T10:00:00.500000Z|1",
            f"{j2}|r-2|COMPLETED|2026-12-24T10:00:00.200000Z|e2|w1|FAILED|2026-12-24T10:00:00.500000Z|2026-12-24T10:00:00.700000Z|SUCCEEDED|2026-12-24T10:00:02.100000Z|2",
            f"{j3}|r-3|DEAD_LETTER|2026-12-24T10:00:00.400000Z|e3|w1|FAILED|2026-12-24T10:00:00.900000Z|2026-12-24T10:00:01.000000Z|FAILED|2026-12-24T10:00:01.000000Z|1",
            f"{j4}|r-4|QUEUED|2026-12-24T10:00:00.600000Z||||||||0",
        ])

        parsed = bw.parse_psql_measurement_rows(raw_rows)
        self.assertEqual(4, len(parsed))
        self.assertAlmostEqual(100.0, parsed[0].submit_to_start_ms or 0.0, places=3)
        self.assertAlmostEqual(300.0, parsed[1].submit_to_start_ms or 0.0, places=3)
        self.assertAlmostEqual(500.0, parsed[2].submit_to_start_ms or 0.0, places=3)
        self.assertIsNone(parsed[3].submit_to_start_ms)

        outcomes = [
            bw.SubmissionOutcome(1, "r-1", "k-1", j1, 201, None),
            bw.SubmissionOutcome(2, "r-2", "k-2", j2, 201, None),
            bw.SubmissionOutcome(3, "r-3", "k-3", j3, 201, None),
            bw.SubmissionOutcome(4, "r-4", "k-4", j4, 201, None),
            bw.SubmissionOutcome(5, "r-5", "k-5", None, 429, "rate limited"),
        ]

        result = bw.compute_run_metrics(
            run_id="run-1",
            worker_count=2,
            repetition=1,
            target_job_count=5,
            submission_outcomes=outcomes,
            db_measurements=parsed,
            submission_elapsed_seconds=2.0,
            timed_out=True,
            worker_count_verified=True,
        )

        self.assertEqual(4, result.total_submitted)
        self.assertEqual(1, result.submission_failures)
        self.assertEqual(2, result.successful_jobs)
        self.assertEqual(1, result.failed_jobs)
        self.assertEqual(1, result.dead_letter_jobs)
        self.assertEqual(0, result.cancelled_jobs)
        self.assertEqual(1, result.incomplete_jobs)
        self.assertEqual(1, result.retried_jobs)
        self.assertTrue(result.is_partial)
        self.assertEqual("PARTIAL_TIMEOUT", result.run_status)
        self.assertEqual("VERIFIED", result.worker_verification_status)
        self.assertEqual("2", result.worker_count_label)
        self.assertAlmostEqual(2.0, result.submission_throughput_jobs_per_sec or 0.0, places=6)
        # Execution window: 10:00:00.100Z to 10:00:02.100Z = 2.0s => partial 2 / 2.0 = 1.0 jobs/s
        self.assertAlmostEqual(2.0, result.execution_window_seconds or 0.0, places=6)
        self.assertIsNone(result.execution_throughput_jobs_per_sec)
        self.assertAlmostEqual(1.0, result.partial_execution_throughput_jobs_per_sec or 0.0, places=6)
        # Latencies: [100, 300, 500] => p50=300.0, p99=100+0.99*... -> index 1.98 => 496.0
        self.assertAlmostEqual(300.0, result.submit_to_start_p50_ms or 0.0, places=6)
        self.assertAlmostEqual(496.0, result.submit_to_start_p99_ms or 0.0, places=6)

        with tempfile.TemporaryDirectory() as tmpdir:
            out = pathlib.Path(tmpdir)
            raw_csv = out / "raw.csv"
            bw.export_raw_csv(raw_csv, run_result=result, outcomes=outcomes, measurements=parsed)
            with raw_csv.open("r", encoding="utf-8", newline="") as fh:
                csv_rows = list(csv.DictReader(fh))
            self.assertEqual(5, len(csv_rows))
            self.assertEqual("SUBMISSION_FAILED", csv_rows[4]["final_status"])
            self.assertEqual("VERIFIED", csv_rows[0]["worker_verification_status"])

            aggs = bw.compute_worker_aggregates([result])
            self.assertIsNone(aggs[0]["mean_execution_throughput_jobs_per_sec"])
            self.assertEqual(1, aggs[0]["partial_runs"])
            bw.export_summary_reports(
                out,
                suite_id="suite-1",
                runs=[result],
                aggregates=aggs,
                export_format="both",
                metadata={"note": "unit-test"},
            )
            summary = json.loads((out / "summary_suite-1.json").read_text(encoding="utf-8"))
            self.assertEqual(1, len(summary["runs"]))
            self.assertEqual(2, summary["aggregates_by_worker_count"][0]["worker_count"])

    def test_failed_job_finishing_after_last_successful_widens_cohort_window(self) -> None:
        j1 = "11111111-1111-1111-1111-111111111111"
        j2 = "22222222-2222-2222-2222-222222222222"
        raw_rows = "\n".join([
            f"{j1}|r-1|COMPLETED|2026-12-24T10:00:00.000000Z|e1|w1|SUCCEEDED|2026-12-24T10:00:00.100000Z|2026-12-24T10:00:01.100000Z|SUCCEEDED|2026-12-24T10:00:01.100000Z|1",
            f"{j2}|r-2|DEAD_LETTER|2026-12-24T10:00:00.100000Z|e2|w1|FAILED|2026-12-24T10:00:00.200000Z|2026-12-24T10:00:05.100000Z|FAILED|2026-12-24T10:00:05.100000Z|1",
        ])
        parsed = bw.parse_psql_measurement_rows(raw_rows)
        outcomes = [
            bw.SubmissionOutcome(1, "r-1", "k-1", j1, 201, None),
            bw.SubmissionOutcome(2, "r-2", "k-2", j2, 201, None),
        ]
        result = bw.compute_run_metrics(
            run_id="run-cohort",
            worker_count=1,
            repetition=1,
            target_job_count=2,
            submission_outcomes=outcomes,
            db_measurements=parsed,
            submission_elapsed_seconds=1.0,
            timed_out=False,
            worker_count_verified=True,
        )
        self.assertFalse(result.is_partial)
        self.assertEqual("COMPLETED_WITH_FAILURES", result.run_status)
        # Window is 10:00:00.100Z to 10:00:05.100Z = 5.0s (failed job extended cohort window);
        # numerator stays 1 successful job => 1 / 5.0 = 0.2 jobs/s.
        self.assertAlmostEqual(5.0, result.execution_window_seconds or 0.0, places=6)
        self.assertAlmostEqual(0.2, result.execution_throughput_jobs_per_sec or 0.0, places=6)
        self.assertIsNone(result.partial_execution_throughput_jobs_per_sec)

    def test_unverified_worker_count_labels_and_verification_policy(self) -> None:
        j1 = "11111111-1111-1111-1111-111111111111"
        raw_rows = (
            f"{j1}|r-1|COMPLETED|2026-12-24T10:00:00.000000Z|e1|w1|SUCCEEDED|"
            "2026-12-24T10:00:00.100000Z|2026-12-24T10:00:01.100000Z|SUCCEEDED|2026-12-24T10:00:01.100000Z|1"
        )
        parsed = bw.parse_psql_measurement_rows(raw_rows)
        outcomes = [bw.SubmissionOutcome(1, "r-1", "k-1", j1, 201, None)]
        res_unverified = bw.compute_run_metrics(
            run_id="run-unverified",
            worker_count=4,
            repetition=1,
            target_job_count=1,
            submission_outcomes=outcomes,
            db_measurements=parsed,
            submission_elapsed_seconds=0.5,
            timed_out=False,
            worker_count_verified=False,
        )
        self.assertFalse(res_unverified.worker_count_verified)
        self.assertEqual("UNVERIFIED", res_unverified.worker_verification_status)
        self.assertEqual("4 (UNVERIFIED)", res_unverified.worker_count_label)
        aggs = bw.compute_worker_aggregates([res_unverified])
        self.assertEqual("UNVERIFIED", aggs[0]["worker_verification_status"])
        self.assertEqual("4 (UNVERIFIED)", aggs[0]["worker_count_label"])

        # Verification policy checks
        fake_client = mock.Mock()
        fake_client.get_active_workers.return_value = [
            {"id": "w1", "status": "ACTIVE", "heartbeatHealthy": True, "activeJobs": 0},
            {"id": "w2", "status": "ACTIVE", "heartbeatHealthy": True, "activeJobs": 0},
        ]
        # ADMIN without manage_workers verifies active idle workers
        self.assertTrue(
            bw.ensure_worker_count_verified_or_skipped(
                fake_client,
                expected_workers=2,
                user_role="ADMIN",
                manage_workers=False,
                skip_worker_check=False,
                worker_ready_timeout=0.5,
            )
        )
        # Non-ADMIN without manage_workers requires explicit --skip-worker-check
        with self.assertRaises(RuntimeError):
            bw.ensure_worker_count_verified_or_skipped(
                fake_client,
                expected_workers=2,
                user_role="USER",
                manage_workers=False,
                skip_worker_check=False,
                worker_ready_timeout=0.5,
            )
        # Non-ADMIN with explicit --skip-worker-check returns verified=False (UNVERIFIED)
        self.assertFalse(
            bw.ensure_worker_count_verified_or_skipped(
                fake_client,
                expected_workers=2,
                user_role="USER",
                manage_workers=False,
                skip_worker_check=True,
                worker_ready_timeout=0.5,
            )
        )
        # manage_workers cannot skip verification
        with self.assertRaises(RuntimeError):
            bw.ensure_worker_count_verified_or_skipped(
                fake_client,
                expected_workers=2,
                user_role="ADMIN",
                manage_workers=True,
                skip_worker_check=True,
                worker_ready_timeout=0.5,
            )

    def test_parse_args_defaults_and_worker_choices(self) -> None:
        args = bw.parse_args([])
        self.assertEqual([1, 2, 4], args.workers)
        self.assertEqual(1000, args.job_count)
        self.assertEqual(3, args.repetitions)

        args_multi = bw.parse_args(["--workers", "1", "2", "4", "--job-count", "50", "--repetitions", "3"])
        self.assertEqual([1, 2, 4], args_multi.workers)
        self.assertEqual(50, args_multi.job_count)
        self.assertEqual(3, args_multi.repetitions)

        with self.assertRaises(SystemExit):
            bw.parse_args(["--workers", "3"])

    def test_wait_for_terminal_jobs_handles_timeout(self) -> None:
        fake_pg = mock.Mock()
        fake_pg.fetch_status_counts.return_value = {"RUNNING": 2}
        done = bw.wait_for_terminal_jobs(
            fake_pg,
            ["11111111-1111-1111-1111-111111111111", "22222222-2222-2222-2222-222222222222"],
            timeout_sec=0.05,
            poll_interval_sec=0.01,
        )
        self.assertFalse(done)

    def test_submit_jobs_batch_reports_429_without_crashing(self) -> None:
        fake_client = mock.Mock()
        fake_client.create_job.side_effect = bw.RateLimitHitError("429 hit", retry_after_seconds=60)
        outcomes, elapsed = bw.submit_jobs_batch(
            fake_client,
            run_id="bench-test",
            job_count=3,
            submit_concurrency=2,
            priority="NORMAL",
            source="src",
            destination="dst",
            record_count=10,
            batch_size=5,
            step_delay_ms=0,
            max_retries=0,
            timeout_ms=60_000,
            retry_on_429=False,
            max_submit_retries=0,
        )
        self.assertEqual(3, len(outcomes))
        self.assertGreaterEqual(elapsed, 0.0)
        self.assertTrue(all(o.http_status == 429 and o.job_id is None for o in outcomes))


    def test_worker_api_pagination_and_health_check(self) -> None:
        client = bw.RunWeaveApiClient("http://127.0.0.1:8080/api")
        pages = [
            {
                "workers": [
                    {"id": "w-old", "status": "OFFLINE", "heartbeatHealthy": False, "activeJobs": 0},
                    {"id": "w-1", "status": "ACTIVE", "heartbeatHealthy": True, "activeJobs": 0},
                ],
                "hasNext": True,
            },
            {
                "workers": [
                    {"id": "w-2", "status": "ACTIVE", "heartbeatHealthy": True, "activeJobs": 0},
                ],
                "hasNext": False,
            },
        ]
        with mock.patch.object(client, "_request_json", side_effect=pages) as req_mock:
            active = client.get_active_workers()
        self.assertEqual(["w-1", "w-2"], [w["id"] for w in active])
        self.assertEqual(2, req_mock.call_count)

        # Unhealthy heartbeat must fail readiness verification within timeout
        unhealthy_client = mock.Mock()
        unhealthy_client.get_active_workers.return_value = [
            {"id": "w-1", "status": "ACTIVE", "heartbeatHealthy": False, "activeJobs": 0},
        ]
        with self.assertRaises(TimeoutError):
            bw.wait_for_workers_ready(unhealthy_client, 1, timeout_sec=0.05, poll_interval_sec=0.01)

    def test_concurrent_refresh_on_401_is_single_flight(self) -> None:
        import concurrent.futures
        import threading

        client = bw.RunWeaveApiClient("http://127.0.0.1:8080/api")
        client._access_token = "old-access"
        client._refresh_token = "old-refresh"

        refresh_calls = 0
        refresh_lock = threading.Lock()
        barrier = threading.Barrier(4)

        def fake_execute(method: str, path: str, *, body=None, extra_headers=None, token=None):
            nonlocal refresh_calls
            if path == "/v1/auth/refresh":
                with refresh_lock:
                    refresh_calls += 1
                    idx = refresh_calls
                return 200, {"accessToken": f"new-access-{idx}", "refreshToken": f"new-refresh-{idx}"}
            if token == "old-access":
                barrier.wait(timeout=2.0)
                return 401, {"detail": "expired"}
            return 201, {"id": "job-1"}

        with mock.patch.object(client, "_execute_once", side_effect=fake_execute):
            with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
                futs = [pool.submit(client.create_job, {"name": f"j-{i}"}, f"k-{i}") for i in range(4)]
                statuses = [f.result()[0] for f in futs]

        self.assertEqual([201, 201, 201, 201], statuses)
        self.assertEqual(1, refresh_calls)

    def test_main_verifies_workers_before_each_repetition_and_stops_on_failure(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            fake_client = mock.Mock()
            fake_client.login.return_value = {"user": {"role": "ADMIN"}}
            fake_pg = mock.Mock()

            verify_calls = 0

            def fake_verify(*args, **kwargs) -> bool:
                nonlocal verify_calls
                verify_calls += 1
                return True

            failed_outcome = [bw.SubmissionOutcome(1, "j-1", "k-1", "11111111-1111-1111-1111-111111111111", 201, None)]
            failed_db = bw.parse_psql_measurement_rows(
                "11111111-1111-1111-1111-111111111111|j-1|DEAD_LETTER|2026-12-24T10:00:00.000000Z|"
                "e1|w1|FAILED|2026-12-24T10:00:00.100000Z|2026-12-24T10:00:00.200000Z|FAILED|2026-12-24T10:00:00.200000Z|1"
            )
            fake_pg.fetch_measurements.return_value = failed_db

            with (
                mock.patch.object(bw, "RunWeaveApiClient", return_value=fake_client),
                mock.patch.object(bw, "PostgresClient", return_value=fake_pg),
                mock.patch.object(bw, "ensure_worker_count_verified_or_skipped", side_effect=fake_verify),
                mock.patch.object(bw, "submit_jobs_batch", return_value=(failed_outcome, 0.1)) as sub_mock,
                mock.patch.object(bw, "wait_for_terminal_jobs", return_value=True),
            ):
                rc = bw.main([
                    "--email", "admin@example.com",
                    "--password", "dummy-test-only",
                    "--workers", "1", "2",
                    "--repetitions", "3",
                    "--job-count", "1",
                    "--output-dir", tmpdir,
                ])

            # Must stop after repetition 1 fails instead of continuing rep 2..3 and workers 2
            self.assertEqual(1, rc)
            self.assertEqual(1, verify_calls)
            self.assertEqual(1, sub_mock.call_count)

            # Now simulate two clean repetitions to verify worker readiness runs before EACH repetition
            verify_calls_ok = 0
            ok_outcome = [bw.SubmissionOutcome(1, "j-1", "k-1", "11111111-1111-1111-1111-111111111111", 201, None)]
            ok_db = bw.parse_psql_measurement_rows(
                "11111111-1111-1111-1111-111111111111|j-1|COMPLETED|2026-12-24T10:00:00.000000Z|"
                "e1|w1|SUCCEEDED|2026-12-24T10:00:00.100000Z|2026-12-24T10:00:00.200000Z|SUCCEEDED|2026-12-24T10:00:00.200000Z|1"
            )
            fake_pg.fetch_measurements.return_value = ok_db

            def fake_verify_ok(*args, **kwargs) -> bool:
                nonlocal verify_calls_ok
                verify_calls_ok += 1
                return True

            with (
                mock.patch.object(bw, "RunWeaveApiClient", return_value=fake_client),
                mock.patch.object(bw, "PostgresClient", return_value=fake_pg),
                mock.patch.object(bw, "ensure_worker_count_verified_or_skipped", side_effect=fake_verify_ok),
                mock.patch.object(bw, "submit_jobs_batch", return_value=(ok_outcome, 0.1)),
                mock.patch.object(bw, "wait_for_terminal_jobs", return_value=True),
            ):
                rc_ok = bw.main([
                    "--email", "admin@example.com",
                    "--password", "dummy-test-only",
                    "--workers", "1", "2",
                    "--repetitions", "3",
                    "--job-count", "1",
                    "--output-dir", tmpdir,
                ])

            self.assertEqual(0, rc_ok)
            self.assertEqual(6, verify_calls_ok)


if __name__ == "__main__":
    unittest.main()
