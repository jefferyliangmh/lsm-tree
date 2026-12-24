#!/usr/bin/env python3
"""Unit tests for strict WAL MANIFEST bounded-wait paired comparisons."""
from __future__ import annotations

import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

from summarize_wal_manifest_wait_ab import (  # noqa: E402
    CONFIGS,
    THREADS,
    paired_percentage_deltas,
    parse_log,
    validate_config_keys,
)


class PairedWaitAnalysisTest(unittest.TestCase):
    def test_pairs_same_round_independent_of_input_order(self) -> None:
        baseline = [
            {"round_id": "1", "throughput": "100"},
            {"round_id": "2", "throughput": "1000"},
            {"round_id": "3", "throughput": "500"},
        ]
        candidate = [
            {"round_id": "3", "throughput": "600"},
            {"round_id": "1", "throughput": "110"},
            {"round_id": "2", "throughput": "900"},
        ]
        actual = paired_percentage_deltas(candidate, baseline, "throughput")
        for observed, expected in zip(actual, [10.0, -10.0, 20.0]):
            self.assertAlmostEqual(observed, expected, places=10)

    def test_rejects_missing_round(self) -> None:
        baseline = [
            {"round_id": "1", "latency": "100"},
            {"round_id": "2", "latency": "200"},
        ]
        candidate = [{"round_id": "1", "latency": "90"}]
        with self.assertRaisesRegex(ValueError, "unpaired rounds"):
            paired_percentage_deltas(candidate, baseline, "latency")

    def test_rejects_duplicate_round(self) -> None:
        candidate = [
            {"round_id": "1", "throughput": "100"},
            {"round_id": "1", "throughput": "101"},
        ]
        baseline = [{"round_id": "1", "throughput": "99"}]
        with self.assertRaisesRegex(ValueError, "duplicate candidate round"):
            paired_percentage_deltas(candidate, baseline, "throughput")

    def test_rejects_non_positive_baseline(self) -> None:
        baseline = [{"round_id": "1", "throughput": "0"}]
        candidate = [{"round_id": "1", "throughput": "10"}]
        with self.assertRaisesRegex(ValueError, "must be positive"):
            paired_percentage_deltas(candidate, baseline, "throughput")

    def test_expected_policy_matrix_is_exact(self) -> None:
        expected = {(threads, cap, wait) for threads in THREADS for cap, wait in CONFIGS}
        validate_config_keys(expected)
        with self.assertRaisesRegex(ValueError, "incomplete bounded-wait matrix"):
            validate_config_keys(expected - {(8, 8, 25)})

    def test_single_writer_must_not_enter_timed_wait(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "wal-manifest-wait-r1-t1-cap8-wait5.log"
            values = {
                "threads": 1, "batch_size": 16, "records": 50000, "cas": 1,
                "sync_wal": 1, "sync_interval_us": 0, "bytes_per_sync": 0,
                "manifest_limit": 8, "manifest_wait_us": 5,
                "seconds": 1.0, "records_per_second": 50000,
                "payload_MiB_per_second": 1.7, "write_batches": 3125,
                "batch_latency_ns_p50": 100, "batch_latency_ns_p95": 200,
                "batch_latency_ns_p99": 300, "batch_latency_ns_max": 400,
                "wal_sync_counter": "disabled", "boundary_descriptors": 3125,
                "boundary_callback_batches": 3125, "batched_descriptors": 0,
                "max_manifest_batch": 1, "manifest_batch_failures": 0,
                "outstanding_descriptors": 0, "manifest_edit_attempts": 3125,
                "manifest_edit_successes": 3125, "manifest_edit_failures": 0,
                "noop_batches": 0, "peak_outstanding_descriptors": 1,
                "peak_outstanding_bytes": 272, "manifest_wait_calls": 0,
                "manifest_wait_timeouts": 0, "manifest_wait_ns": 0,
                "recovery_check": "outside_timed_window", "accounting": "valid",
            }
            result = "[wal-manifest-ab] " + " ".join(
                f"{key}={value}" for key, value in values.items())
            path.write_text(
                result + "\n[wal-manifest-ab-recovery] records=50000 result=PASS\n",
                encoding="utf-8",
            )
            time_path = path.with_name(
                "wal-manifest-wait-time-r1-t1-cap8-wait5.log")
            time_path.write_text(
                "User time (seconds): 1.0\nSystem time (seconds): 0.1\n"
                "Percent of CPU this job got: 100%\n"
                "Maximum resident set size (kbytes): 1000\n"
                "Voluntary context switches: 1\n"
                "Involuntary context switches: 0\nExit status: 0\n",
                encoding="utf-8",
            )
            self.assertEqual(parse_log(path)["manifest_wait_calls"], "0")
            values["manifest_wait_calls"] = 1
            values["manifest_wait_timeouts"] = 1
            values["manifest_wait_ns"] = 5000
            path.write_text(
                "[wal-manifest-ab] " + " ".join(
                    f"{key}={value}" for key, value in values.items()) +
                "\n[wal-manifest-ab-recovery] records=50000 result=PASS\n",
                encoding="utf-8",
            )
            with self.assertRaisesRegex(ValueError, "single-writer run entered"):
                parse_log(path)


if __name__ == "__main__":
    unittest.main(verbosity=2)
