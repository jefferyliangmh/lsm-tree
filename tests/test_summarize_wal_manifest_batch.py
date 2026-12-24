#!/usr/bin/env python3
"""Unit tests for same-round strict WAL MANIFEST A/B comparisons."""
from __future__ import annotations

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

from summarize_wal_manifest_batch import paired_percentage_deltas  # noqa: E402


class PairedPercentageDeltasTest(unittest.TestCase):
    def test_pairs_by_round_instead_of_dividing_independent_medians(self) -> None:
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

    def test_rejects_missing_or_unpaired_rounds(self) -> None:
        baseline = [
            {"round_id": "1", "latency": "100"},
            {"round_id": "2", "latency": "200"},
        ]
        candidate = [{"round_id": "1", "latency": "90"}]
        with self.assertRaisesRegex(ValueError, "unpaired rounds"):
            paired_percentage_deltas(candidate, baseline, "latency")

    def test_rejects_duplicate_rounds(self) -> None:
        rows = [
            {"round_id": "1", "throughput": "100"},
            {"round_id": "1", "throughput": "101"},
        ]
        with self.assertRaisesRegex(ValueError, "duplicate candidate round"):
            paired_percentage_deltas(rows, rows[:1], "throughput")

    def test_rejects_non_positive_baseline(self) -> None:
        baseline = [{"round_id": "1", "throughput": "0"}]
        candidate = [{"round_id": "1", "throughput": "10"}]
        with self.assertRaisesRegex(ValueError, "must be positive"):
            paired_percentage_deltas(candidate, baseline, "throughput")


if __name__ == "__main__":
    unittest.main(verbosity=2)
