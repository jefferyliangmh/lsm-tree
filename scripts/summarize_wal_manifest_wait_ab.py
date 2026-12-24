#!/usr/bin/env python3
"""Validate and summarize strict WAL MANIFEST bounded-wait A/B samples.

The baseline is cap=1/wait=0. Candidates are compared with the same writer
count and round. Every sample must include strict-mode accounting, a zero
outstanding queue at shutdown, and a successful close/reopen recovery marker.
"""
from __future__ import annotations

import argparse
import csv
import glob
import math
import re
import statistics
import sys
from pathlib import Path


THREADS = {1, 2, 4, 8}
ROUNDS = 7
CONFIGS = {(1, 0), (8, 0), (8, 5), (8, 10), (8, 25)}
KV_RE = re.compile(r"([A-Za-z][A-Za-z0-9_]*)=([^\s]+)")
TIME_PATTERNS = {
    "user_time_seconds": re.compile(r"^\s*User time \(seconds\):\s*([0-9.]+)$", re.MULTILINE),
    "system_time_seconds": re.compile(r"^\s*System time \(seconds\):\s*([0-9.]+)$", re.MULTILINE),
    "cpu_percent": re.compile(r"^\s*Percent of CPU this job got:\s*([0-9.]+)%$", re.MULTILINE),
    "max_rss_kb": re.compile(r"^\s*Maximum resident set size \(kbytes\):\s*([0-9]+)$", re.MULTILINE),
    "voluntary_context_switches": re.compile(r"^\s*Voluntary context switches:\s*([0-9]+)$", re.MULTILINE),
    "involuntary_context_switches": re.compile(r"^\s*Involuntary context switches:\s*([0-9]+)$", re.MULTILINE),
}
INTEGER_FIELDS = {
    "threads", "batch_size", "records", "cas", "sync_wal", "sync_interval_us",
    "bytes_per_sync", "manifest_limit", "manifest_wait_us", "write_batches",
    "batch_latency_ns_p50", "batch_latency_ns_p95", "batch_latency_ns_p99",
    "batch_latency_ns_max", "boundary_descriptors", "boundary_callback_batches",
    "batched_descriptors", "max_manifest_batch", "manifest_batch_failures",
    "outstanding_descriptors", "manifest_edit_attempts", "manifest_edit_successes",
    "manifest_edit_failures", "noop_batches", "peak_outstanding_descriptors",
    "peak_outstanding_bytes", "manifest_wait_calls", "manifest_wait_timeouts",
    "manifest_wait_ns",
}
REQUIRED_FIELDS = INTEGER_FIELDS | {
    "seconds", "records_per_second", "payload_MiB_per_second",
    "wal_sync_counter", "recovery_check", "accounting",
}


def paired_percentage_deltas(
    candidate_rows: list[dict[str, str]],
    baseline_rows: list[dict[str, str]],
    metric_key: str,
) -> list[float]:
    """Return same-round percentage deltas, rejecting duplicate/unpaired rounds."""
    def index(rows: list[dict[str, str]], label: str) -> dict[int, float]:
        values: dict[int, float] = {}
        for row in rows:
            round_id = int(row["round_id"])
            if round_id in values:
                raise ValueError(f"duplicate {label} round {round_id}")
            value = float(row[metric_key])
            if not math.isfinite(value):
                raise ValueError(f"non-finite {metric_key} in {label} round {round_id}")
            values[round_id] = value
        return values

    candidate = index(candidate_rows, "candidate")
    baseline = index(baseline_rows, "baseline")
    if candidate.keys() != baseline.keys():
        raise ValueError(
            f"unpaired rounds for {metric_key}: candidate={sorted(candidate)} "
            f"baseline={sorted(baseline)}"
        )
    if any(value <= 0 for value in baseline.values()):
        raise ValueError(f"baseline {metric_key} must be positive")
    return [
        (candidate[r] / baseline[r] - 1.0) * 100.0
        for r in sorted(baseline)
    ]


def validate_config_keys(keys: set[tuple[int, int, int]]) -> None:
    expected = {(threads, cap, wait) for threads in THREADS for cap, wait in CONFIGS}
    if keys != expected:
        missing = sorted(expected - keys)
        extra = sorted(keys - expected)
        raise ValueError(f"incomplete bounded-wait matrix: missing={missing} extra={extra}")


def parse_log(path: Path) -> dict[str, str]:
    text = path.read_text(encoding="utf-8", errors="replace")
    result_lines = [line for line in text.splitlines() if line.startswith("[wal-manifest-ab] ")]
    recovery_ok = any(
        line.startswith("[wal-manifest-ab-recovery] ") and "result=PASS" in line
        for line in text.splitlines()
    )
    if len(result_lines) != 1:
        raise ValueError(f"{path}: expected exactly one result line, found {len(result_lines)}")
    if not recovery_ok:
        raise ValueError(f"{path}: missing successful close/reopen recovery marker")
    values = dict(KV_RE.findall(result_lines[0]))
    missing = REQUIRED_FIELDS - values.keys()
    if missing:
        raise ValueError(f"{path}: missing fields {sorted(missing)}")
    if values["accounting"] != "valid" or values["recovery_check"] != "outside_timed_window":
        raise ValueError(f"{path}: invalid benchmark accounting/recovery declaration")
    if values["wal_sync_counter"] != "disabled":
        raise ValueError(f"{path}: instrumented WAL Sync counter is not allowed in throughput run")

    ints: dict[str, int] = {}
    for key in INTEGER_FIELDS:
        try:
            ints[key] = int(values[key])
        except ValueError as exc:
            raise ValueError(f"{path}: invalid integer {key}={values[key]}") from exc
        if ints[key] < 0:
            raise ValueError(f"{path}: negative counter {key}")

    if ints["threads"] not in THREADS or ints["records"] != 50000 or ints["batch_size"] != 16:
        raise ValueError(f"{path}: unexpected workload shape")
    if ints["cas"] != 1 or ints["sync_wal"] != 1 or ints["sync_interval_us"] != 0 or ints["bytes_per_sync"] != 0:
        raise ValueError(f"{path}: sample does not use strict per-batch WAL durability")
    if (ints["manifest_limit"], ints["manifest_wait_us"]) not in CONFIGS:
        raise ValueError(f"{path}: unexpected cap/wait policy")
    if ints["manifest_batch_failures"] != 0 or ints["manifest_edit_failures"] != 0:
        raise ValueError(f"{path}: batch or MANIFEST edit failure present")
    if ints["outstanding_descriptors"] != 0:
        raise ValueError(f"{path}: outstanding descriptors remain at sample end")
    if ints["boundary_descriptors"] == 0 or ints["boundary_callback_batches"] == 0:
        raise ValueError(f"{path}: no durable-boundary activity")
    if ints["boundary_descriptors"] < ints["boundary_callback_batches"]:
        raise ValueError(f"{path}: callback count exceeds descriptor count")
    if ints["batched_descriptors"] != ints["boundary_descriptors"] - ints["boundary_callback_batches"]:
        raise ValueError(f"{path}: descriptor/callback coalescing counters do not reconcile")
    if ints["manifest_edit_successes"] + ints["manifest_edit_failures"] != ints["manifest_edit_attempts"]:
        raise ValueError(f"{path}: MANIFEST edit accounting does not reconcile")
    if ints["manifest_wait_timeouts"] > ints["manifest_wait_calls"]:
        raise ValueError(f"{path}: wait timeouts exceed timed wait calls")
    if ints["manifest_wait_us"] == 0 and ints["manifest_wait_calls"] != 0:
        raise ValueError(f"{path}: timed wait occurred with wait disabled")
    if ints["manifest_limit"] == 1 and ints["manifest_wait_calls"] != 0:
        raise ValueError(f"{path}: timed wait occurred with batch cap 1")
    if ints["threads"] == 1 and ints["manifest_wait_calls"] != 0:
        raise ValueError(f"{path}: single-writer run entered a MANIFEST batch wait")
    if ints["max_manifest_batch"] < 1 or ints["max_manifest_batch"] > ints["manifest_limit"]:
        raise ValueError(f"{path}: observed batch exceeds configured cap")
    expected_write_batches = sum(
        ((ints["records"] // ints["threads"] + (1 if t < ints["records"] % ints["threads"] else 0))
         + ints["batch_size"] - 1) // ints["batch_size"]
        for t in range(ints["threads"])
    )
    if ints["write_batches"] != expected_write_batches:
        raise ValueError(f"{path}: write-batch count does not match configured workload")
    if not (ints["batch_latency_ns_p50"] <= ints["batch_latency_ns_p95"] <=
            ints["batch_latency_ns_p99"] <= ints["batch_latency_ns_max"]):
        raise ValueError(f"{path}: non-monotonic latency percentiles")
    for key in ("seconds", "records_per_second", "payload_MiB_per_second"):
        try:
            values[key] = str(float(values[key]))
            number = float(values[key])
        except ValueError as exc:
            raise ValueError(f"{path}: invalid numeric value {key}") from exc
        if not math.isfinite(number) or number <= 0:
            raise ValueError(f"{path}: non-positive/non-finite {key}")

    match = re.fullmatch(
        r"wal-manifest-wait-r([0-9]+)-t([0-9]+)-cap([0-9]+)-wait([0-9]+)\.log",
        path.name,
    )
    if not match:
        raise ValueError(f"{path}: unexpected benchmark log name")
    round_id, file_threads, file_cap, file_wait = map(int, match.groups())
    if (round_id < 1 or round_id > ROUNDS or file_threads != ints["threads"] or
            file_cap != ints["manifest_limit"] or file_wait != ints["manifest_wait_us"]):
        raise ValueError(f"{path}: filename workload identity does not match result line")
    values["round_id"] = str(round_id)

    time_path = path.with_name(
        f"wal-manifest-wait-time-r{round_id}-t{file_threads}-cap{file_cap}-wait{file_wait}.log"
    )
    if not time_path.is_file():
        raise ValueError(f"{path}: missing GNU time resource log {time_path.name}")
    time_text = time_path.read_text(encoding="utf-8", errors="replace")
    for key, pattern in TIME_PATTERNS.items():
        found = pattern.search(time_text)
        if not found:
            raise ValueError(f"{time_path}: missing GNU time field {key}")
        values[key] = found.group(1)
    exit_status = re.search(r"^\s*Exit status:\s*([0-9]+)$", time_text, re.MULTILINE)
    if not exit_status or int(exit_status.group(1)) != 0:
        raise ValueError(f"{time_path}: process exit status is not zero")
    return values


def median(rows: list[dict[str, str]], key: str) -> float:
    return float(statistics.median(float(row[key]) for row in rows))


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--input-dir", default="out/ci")
    parser.add_argument("--output", default="out/ci/wal-manifest-wait-summary.csv")
    parser.add_argument("--paired-output", default="out/ci/wal-manifest-wait-paired-rounds.csv")
    parser.add_argument("--expected-rounds", type=int, default=ROUNDS)
    args = parser.parse_args()

    files = sorted(Path(name) for name in glob.glob(
        str(Path(args.input_dir) / "wal-manifest-wait-r*-t*-cap*-wait*.log")
    ))
    if not files:
        print("no bounded-wait A/B logs found", file=sys.stderr)
        return 2

    groups: dict[tuple[int, int, int], list[dict[str, str]]] = {}
    shape: tuple[int, int, int] | None = None
    try:
        for path in files:
            row = parse_log(path)
            current_shape = (int(row["records"]), int(row["batch_size"]), int(row["cas"]))
            if shape is None:
                shape = current_shape
            elif shape != current_shape:
                raise ValueError(f"{path}: workload shape differs from matrix")
            key = (int(row["threads"]), int(row["manifest_limit"]), int(row["manifest_wait_us"]))
            groups.setdefault(key, []).append(row)
        validate_config_keys(set(groups))
        for key, rows in groups.items():
            if len(rows) != args.expected_rounds:
                raise ValueError(f"cell {key}: expected {args.expected_rounds} rounds, found {len(rows)}")
            if {int(row["round_id"]) for row in rows} != set(range(1, args.expected_rounds + 1)):
                raise ValueError(f"cell {key}: round ids are incomplete")
    except (OSError, ValueError) as exc:
        print(str(exc), file=sys.stderr)
        return 2

    summary_rows: list[dict[str, object]] = []
    paired_rows: list[dict[str, object]] = []
    for threads in sorted(THREADS):
        baseline = sorted(groups[(threads, 1, 0)], key=lambda row: int(row["round_id"]))
        baseline_by_round = {int(row["round_id"]): row for row in baseline}
        for cap, wait_us in sorted(CONFIGS):
            candidate = sorted(groups[(threads, cap, wait_us)], key=lambda row: int(row["round_id"]))
            throughput = paired_percentage_deltas(candidate, baseline, "records_per_second")
            p99 = paired_percentage_deltas(candidate, baseline, "batch_latency_ns_p99")
            edits = paired_percentage_deltas(candidate, baseline, "manifest_edit_attempts")
            # Edit-count deltas are inverted for readability: positive means fewer edits.
            edit_reduction = [-delta for delta in edits]
            for row in candidate:
                round_id = int(row["round_id"])
                base = baseline_by_round[round_id]
                paired_rows.append({
                    "threads": threads, "round_id": round_id, "manifest_limit": cap,
                    "manifest_wait_us": wait_us,
                    "records_per_second": float(row["records_per_second"]),
                    "cap1_wait0_records_per_second": float(base["records_per_second"]),
                    "paired_throughput_delta_pct": round(
                        (float(row["records_per_second"]) / float(base["records_per_second"]) - 1.0) * 100.0, 3),
                    "batch_latency_ns_p99": int(row["batch_latency_ns_p99"]),
                    "cap1_wait0_batch_latency_ns_p99": int(base["batch_latency_ns_p99"]),
                    "paired_p99_delta_pct": round(
                        (int(row["batch_latency_ns_p99"]) / int(base["batch_latency_ns_p99"]) - 1.0) * 100.0, 3),
                    "manifest_edit_attempts": int(row["manifest_edit_attempts"]),
                    "cap1_wait0_manifest_edit_attempts": int(base["manifest_edit_attempts"]),
                    "paired_edit_reduction_pct": round(
                        (1.0 - int(row["manifest_edit_attempts"]) / int(base["manifest_edit_attempts"])) * 100.0, 3),
                    "batched_descriptors": int(row["batched_descriptors"]),
                    "boundary_descriptors": int(row["boundary_descriptors"]),
                    "manifest_wait_calls": int(row["manifest_wait_calls"]),
                    "manifest_wait_timeouts": int(row["manifest_wait_timeouts"]),
                    "manifest_wait_ns": int(row["manifest_wait_ns"]),
                })

            summary_rows.append({
                "threads": threads, "manifest_limit": cap, "manifest_wait_us": wait_us,
                "rounds": len(candidate), "records": int(candidate[0]["records"]),
                "batch_size": int(candidate[0]["batch_size"]),
                "median_records_per_second": round(median(candidate, "records_per_second"), 1),
                "median_paired_throughput_delta_pct": round(statistics.median(throughput), 3),
                "min_paired_throughput_delta_pct": round(min(throughput), 3),
                "max_paired_throughput_delta_pct": round(max(throughput), 3),
                "throughput_gain_rounds": sum(value > 0 for value in throughput),
                "median_batch_p99_ns": int(median(candidate, "batch_latency_ns_p99")),
                "median_paired_p99_delta_pct": round(statistics.median(p99), 3),
                "p99_improved_rounds": sum(value < 0 for value in p99),
                "median_paired_manifest_edit_reduction_pct": round(statistics.median(edit_reduction), 3),
                "median_boundary_descriptors": int(median(candidate, "boundary_descriptors")),
                "median_callback_batches": int(median(candidate, "boundary_callback_batches")),
                "median_batched_descriptors": int(median(candidate, "batched_descriptors")),
                "median_extra_descriptor_share_pct": round(statistics.median(
                    float(row["batched_descriptors"]) / max(1, int(row["boundary_descriptors"])) * 100.0
                    for row in candidate), 4),
                "median_max_batch": int(median(candidate, "max_manifest_batch")),
                "median_wait_calls": int(median(candidate, "manifest_wait_calls")),
                "median_wait_timeouts": int(median(candidate, "manifest_wait_timeouts")),
                "median_wait_ns": int(median(candidate, "manifest_wait_ns")),
                "median_cpu_us_per_record": round(statistics.median(
                    (float(row["user_time_seconds"]) + float(row["system_time_seconds"])) *
                    1_000_000.0 / float(row["records"]) for row in candidate), 3),
                "median_cpu_percent": round(median(candidate, "cpu_percent"), 1),
                "median_max_rss_kb": int(median(candidate, "max_rss_kb")),
                "median_voluntary_context_switches": int(median(candidate, "voluntary_context_switches")),
                "median_involuntary_context_switches": int(median(candidate, "involuntary_context_switches")),
            })

    for output, rows in ((Path(args.output), summary_rows), (Path(args.paired_output), paired_rows)):
        output.parent.mkdir(parents=True, exist_ok=True)
        with output.open("w", newline="", encoding="utf-8") as handle:
            writer = csv.DictWriter(handle, fieldnames=list(rows[0].keys()))
            writer.writeheader()
            writer.writerows(rows)

    print(f"validated_logs={len(files)} matrix_cells={len(summary_rows)} rounds_per_cell={args.expected_rounds}")
    print(f"summary_csv={args.output}")
    print(f"paired_csv={args.paired_output}")
    for row in summary_rows:
        print(
            f"threads={row['threads']} cap={row['manifest_limit']} wait_us={row['manifest_wait_us']} "
            f"paired_tput={row['median_paired_throughput_delta_pct']}% "
            f"gain_rounds={row['throughput_gain_rounds']}/{row['rounds']} "
            f"paired_p99={row['median_paired_p99_delta_pct']}% "
            f"edits_reduced={row['median_paired_manifest_edit_reduction_pct']}% "
            f"extra_share={row['median_extra_descriptor_share_pct']}% "
            f"max_batch={row['median_max_batch']} wait_calls={row['median_wait_calls']}"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
