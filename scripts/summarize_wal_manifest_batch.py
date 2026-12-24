#!/usr/bin/env python3
"""Summarize interleaved strict WAL MANIFEST batch-limit A/B logs.

Each input log must contain exactly one [wal-manifest-ab] line and a passing
[wal-manifest-ab-recovery] line. The script refuses incomplete/invalid cells.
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


KV_RE = re.compile(r"([A-Za-z][A-Za-z0-9_]*)=([^\s]+)")
TIME_PATTERNS = {
    "user_time_seconds": re.compile(r"^\s*User time \(seconds\):\s*([0-9.]+)$", re.MULTILINE),
    "system_time_seconds": re.compile(r"^\s*System time \(seconds\):\s*([0-9.]+)$", re.MULTILINE),
    "cpu_percent": re.compile(r"^\s*Percent of CPU this job got:\s*([0-9.]+)%$", re.MULTILINE),
    "max_rss_kb": re.compile(r"^\s*Maximum resident set size \(kbytes\):\s*([0-9]+)$", re.MULTILINE),
    "voluntary_context_switches": re.compile(r"^\s*Voluntary context switches:\s*([0-9]+)$", re.MULTILINE),
    "involuntary_context_switches": re.compile(r"^\s*Involuntary context switches:\s*([0-9]+)$", re.MULTILINE),
}


def parse_log(path: Path) -> dict[str, str]:
    text = path.read_text(encoding="utf-8", errors="replace")
    lines = [line for line in text.splitlines() if line.startswith("[wal-manifest-ab] ")]
    recovery_ok = any(
        line.startswith("[wal-manifest-ab-recovery] ") and "result=PASS" in line
        for line in text.splitlines()
    )
    if len(lines) != 1:
        raise ValueError(f"{path}: expected exactly one benchmark result line, found {len(lines)}")
    if not recovery_ok:
        raise ValueError(f"{path}: missing successful close/reopen recovery verification")
    values = dict(KV_RE.findall(lines[0]))
    required = {
        "threads", "batch_size", "records", "cas", "sync_wal", "sync_interval_us",
        "bytes_per_sync", "manifest_limit", "seconds", "records_per_second",
        "payload_MiB_per_second", "write_batches", "wal_sync_counter",
        "batch_latency_ns_p50", "batch_latency_ns_p95",
        "batch_latency_ns_p99", "batch_latency_ns_max", "boundary_descriptors",
        "boundary_callback_batches", "batched_descriptors",
        "max_manifest_batch", "manifest_batch_failures", "outstanding_descriptors",
        "manifest_edit_attempts", "manifest_edit_successes", "manifest_edit_failures",
        "peak_outstanding_descriptors",
        "peak_outstanding_bytes", "accounting",
    }
    missing = required.difference(values)
    if missing:
        raise ValueError(f"{path}: missing fields: {', '.join(sorted(missing))}")
    if values["accounting"] != "valid":
        raise ValueError(f"{path}: benchmark accounting is not valid")
    numeric = required - {"accounting", "wal_sync_counter"}
    for key in numeric:
        try:
            number = float(values[key])
        except ValueError as exc:
            raise ValueError(f"{path}: invalid numeric field {key}={values[key]}") from exc
        if not math.isfinite(number):
            raise ValueError(f"{path}: non-finite numeric field {key}={values[key]}")
    if float(values["manifest_edit_failures"]) != 0:
        raise ValueError(f"{path}: MANIFEST edit failure present")

    integer_fields = {
        "threads", "batch_size", "records", "cas", "sync_wal", "sync_interval_us",
        "bytes_per_sync", "manifest_limit", "write_batches",
        "batch_latency_ns_p50", "batch_latency_ns_p95", "batch_latency_ns_p99",
        "batch_latency_ns_max", "boundary_descriptors", "boundary_callback_batches",
        "batched_descriptors", "max_manifest_batch", "manifest_batch_failures",
        "outstanding_descriptors", "manifest_edit_attempts",
        "manifest_edit_successes", "manifest_edit_failures",
        "peak_outstanding_descriptors", "peak_outstanding_bytes",
    }
    parsed_ints: dict[str, int] = {}
    for key in integer_fields:
        try:
            parsed_ints[key] = int(values[key])
        except ValueError as exc:
            raise ValueError(f"{path}: expected integer {key}={values[key]}") from exc
        if parsed_ints[key] < 0:
            raise ValueError(f"{path}: negative counter {key}={values[key]}")
    if parsed_ints["threads"] < 1 or parsed_ints["batch_size"] < 1 or parsed_ints["records"] < 1:
        raise ValueError(f"{path}: invalid workload dimensions")
    if parsed_ints["cas"] not in (0, 1) or parsed_ints["manifest_limit"] < 1:
        raise ValueError(f"{path}: invalid mode or MANIFEST batch limit")
    if parsed_ints["sync_wal"] != 1 or parsed_ints["sync_interval_us"] != 0 or parsed_ints["bytes_per_sync"] != 0:
        raise ValueError(f"{path}: sample does not use strict per-batch WAL durability")
    if values["wal_sync_counter"] != "disabled":
        raise ValueError(f"{path}: WAL Sync counter must remain disabled in throughput samples")
    if parsed_ints["boundary_descriptors"] == 0 or parsed_ints["boundary_callback_batches"] == 0:
        raise ValueError(f"{path}: missing durable-boundary activity")
    if parsed_ints["manifest_batch_failures"] != 0 or parsed_ints["outstanding_descriptors"] != 0:
        raise ValueError(f"{path}: failed batch or unfinished descriptor at sample end")
    if parsed_ints["boundary_descriptors"] < parsed_ints["boundary_callback_batches"]:
        raise ValueError(f"{path}: callback batches exceed descriptors")
    if parsed_ints["batched_descriptors"] != (
        parsed_ints["boundary_descriptors"] - parsed_ints["boundary_callback_batches"]
    ):
        raise ValueError(f"{path}: descriptor/callback coalescing counters do not reconcile")
    if parsed_ints["manifest_edit_successes"] + parsed_ints["manifest_edit_failures"] != parsed_ints["manifest_edit_attempts"]:
        raise ValueError(f"{path}: MANIFEST edit accounting does not reconcile")
    per_thread = parsed_ints["records"] // parsed_ints["threads"]
    remainder = parsed_ints["records"] % parsed_ints["threads"]
    expected_write_batches = sum(
        (per_thread + (1 if thread < remainder else 0) + parsed_ints["batch_size"] - 1)
        // parsed_ints["batch_size"]
        for thread in range(parsed_ints["threads"])
    )
    if parsed_ints["write_batches"] != expected_write_batches:
        raise ValueError(f"{path}: write-batch count does not match configured workload")
    if parsed_ints["max_manifest_batch"] < 1 or parsed_ints["max_manifest_batch"] > parsed_ints["manifest_limit"]:
        raise ValueError(f"{path}: observed batch size outside configured cap")
    if not (parsed_ints["batch_latency_ns_p50"] <= parsed_ints["batch_latency_ns_p95"] <=
            parsed_ints["batch_latency_ns_p99"] <= parsed_ints["batch_latency_ns_max"]):
        raise ValueError(f"{path}: latency percentiles are not monotonic")
    try:
        elapsed = float(values["seconds"])
        throughput = float(values["records_per_second"])
        payload_rate = float(values["payload_MiB_per_second"])
    except ValueError as exc:
        raise ValueError(f"{path}: invalid timing/throughput value") from exc
    if (not math.isfinite(elapsed) or elapsed <= 0 or not math.isfinite(throughput) or
            throughput <= 0 or not math.isfinite(payload_rate) or payload_rate <= 0):
        raise ValueError(f"{path}: non-positive or non-finite timing/throughput")

    match = re.fullmatch(r"wal-manifest-group-r([0-9]+)-t([0-9]+)-cap([0-9]+)\.log", path.name)
    if not match:
        raise ValueError(f"{path}: unexpected benchmark log name")
    round_id, filename_threads, filename_cap = match.groups()
    if parsed_ints["threads"] != int(filename_threads) or parsed_ints["manifest_limit"] != int(filename_cap):
        raise ValueError(f"{path}: filename workload identity does not match result line")
    values["round_id"] = round_id
    time_path = path.with_name(
        f"wal-manifest-group-time-r{round_id}-t{filename_threads}-cap{filename_cap}.log")
    if not time_path.is_file():
        raise ValueError(f"{path}: missing GNU time resource log {time_path.name}")
    time_text = time_path.read_text(encoding="utf-8", errors="replace")
    for key, pattern in TIME_PATTERNS.items():
        found = pattern.search(time_text)
        if not found:
            raise ValueError(f"{time_path}: missing GNU time field {key}")
        values[key] = found.group(1)
    return values


def median_int(rows: list[dict[str, str]], key: str) -> int:
    return int(statistics.median(int(row[key]) for row in rows))


def median_float(rows: list[dict[str, str]], key: str) -> float:
    return float(statistics.median(float(row[key]) for row in rows))


def paired_percentage_deltas(
    candidate_rows: list[dict[str, str]],
    baseline_rows: list[dict[str, str]],
    metric_key: str,
) -> list[float]:
    """Return same-round percentage deltas; reject unpaired or duplicate rounds."""
    def index(rows: list[dict[str, str]], label: str) -> dict[int, float]:
        result: dict[int, float] = {}
        for row in rows:
            round_id = int(row["round_id"])
            if round_id in result:
                raise ValueError(f"duplicate {label} round {round_id}")
            value = float(row[metric_key])
            if not math.isfinite(value):
                raise ValueError(f"non-finite {metric_key} in {label} round {round_id}")
            result[round_id] = value
        return result

    candidate = index(candidate_rows, "candidate")
    baseline = index(baseline_rows, "baseline")
    if candidate.keys() != baseline.keys():
        raise ValueError(
            f"unpaired rounds for {metric_key}: candidate={sorted(candidate)} "
            f"baseline={sorted(baseline)}"
        )
    if any(value <= 0.0 for value in baseline.values()):
        raise ValueError(f"baseline {metric_key} must be positive for paired comparison")
    return [
        (candidate[round_id] / baseline[round_id] - 1.0) * 100.0
        for round_id in sorted(baseline)
    ]


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--input-dir", default="out/ci")
    parser.add_argument("--pattern", default="wal-manifest-group-r*-t*-cap*.log")
    parser.add_argument("--output", default="out/ci/wal-manifest-group-commit-summary.csv")
    parser.add_argument("--paired-output", default=None,
        help="round-level paired CSV (default: <output-stem>-paired-rounds.csv)")
    parser.add_argument("--expected-rounds", type=int, default=7)
    args = parser.parse_args()

    files = sorted(Path(p) for p in glob.glob(str(Path(args.input_dir) / args.pattern)))
    if not files:
        print("no A/B result logs found", file=sys.stderr)
        return 2

    groups: dict[tuple[int, int], list[dict[str, str]]] = {}
    global_shape: tuple[int, int, int] | None = None
    for path in files:
        try:
            row = parse_log(path)
            shape = (int(row["records"]), int(row["batch_size"]), int(row["cas"]))
            if global_shape is None:
                global_shape = shape
            elif shape != global_shape:
                raise ValueError(f"{path}: workload shape differs from matrix: {shape} != {global_shape}")
            key = (int(row["threads"]), int(row["manifest_limit"]))
            groups.setdefault(key, []).append(row)
        except (OSError, ValueError) as exc:
            print(str(exc), file=sys.stderr)
            return 2

    expected_threads = {1, 2, 4, 8}
    expected_limits = {1, 2, 4, 8}
    expected_cells = {(t, limit) for t in expected_threads for limit in expected_limits}
    if set(groups) != expected_cells:
        missing = sorted(expected_cells - set(groups))
        extra = sorted(set(groups) - expected_cells)
        print(f"incomplete A/B matrix: missing={missing} extra={extra}", file=sys.stderr)
        return 2

    rows_out: list[dict[str, object]] = []
    paired_rows_out: list[dict[str, object]] = []
    baseline_by_threads: dict[int, list[dict[str, str]]] = {}
    for threads in sorted(expected_threads):
        baseline_rows = groups[(threads, 1)]
        if len(baseline_rows) != args.expected_rounds:
            print(f"threads={threads} cap=1: expected {args.expected_rounds} rounds, got {len(baseline_rows)}", file=sys.stderr)
            return 2
        if {int(row["round_id"]) for row in baseline_rows} != set(range(1, args.expected_rounds + 1)):
            print(f"threads={threads} cap=1: round identifiers are incomplete", file=sys.stderr)
            return 2
        baseline_by_threads[threads] = baseline_rows

    for threads in sorted(expected_threads):
        baseline_rows = baseline_by_threads[threads]
        baseline_by_round = {int(row["round_id"]): row for row in baseline_rows}
        base_throughput = median_float(baseline_rows, "records_per_second")
        base_p99 = median_int(baseline_rows, "batch_latency_ns_p99")

        for limit in sorted(expected_limits):
            rows = groups[(threads, limit)]
            if len(rows) != args.expected_rounds:
                print(f"threads={threads} cap={limit}: expected {args.expected_rounds} rounds, got {len(rows)}", file=sys.stderr)
                return 2
            if {int(row["round_id"]) for row in rows} != set(range(1, args.expected_rounds + 1)):
                print(f"threads={threads} cap={limit}: round identifiers are incomplete", file=sys.stderr)
                return 2
            if any(int(row["records"]) != int(rows[0]["records"]) or
                   int(row["batch_size"]) != int(rows[0]["batch_size"]) or
                   int(row["cas"]) != int(rows[0]["cas"]) for row in rows):
                print(f"threads={threads} cap={limit}: workload shape differs between rounds", file=sys.stderr)
                return 2
            if any(int(row["max_manifest_batch"]) > limit for row in rows):
                print(f"threads={threads} cap={limit}: observed batch exceeds configured cap", file=sys.stderr)
                return 2

            throughput = median_float(rows, "records_per_second")
            p99 = median_int(rows, "batch_latency_ns_p99")
            paired_throughput = paired_percentage_deltas(
                rows, baseline_rows, "records_per_second")
            paired_p99 = paired_percentage_deltas(
                rows, baseline_rows, "batch_latency_ns_p99")
            paired_edit_reduction: list[float] = []
            paired_merge_share: list[float] = []

            candidate_by_round = {int(row["round_id"]): row for row in rows}
            for round_id in range(1, args.expected_rounds + 1):
                candidate = candidate_by_round[round_id]
                baseline = baseline_by_round[round_id]
                baseline_edits = int(baseline["manifest_edit_attempts"])
                candidate_edits = int(candidate["manifest_edit_attempts"])
                if baseline_edits <= 0:
                    raise ValueError(f"threads={threads} round={round_id}: baseline MANIFEST edits must be positive")
                edit_reduction = (1.0 - candidate_edits / baseline_edits) * 100.0
                merge_share = (
                    int(candidate["batched_descriptors"]) /
                    max(1, int(candidate["boundary_descriptors"])) * 100.0
                )
                paired_edit_reduction.append(edit_reduction)
                paired_merge_share.append(merge_share)
                paired_rows_out.append({
                    "threads": threads,
                    "round_id": round_id,
                    "manifest_limit": limit,
                    "records_per_second": round(float(candidate["records_per_second"]), 1),
                    "cap1_records_per_second": round(float(baseline["records_per_second"]), 1),
                    "paired_throughput_delta_vs_cap1_pct": round(paired_throughput[round_id - 1], 2),
                    "batch_latency_ns_p99": int(candidate["batch_latency_ns_p99"]),
                    "cap1_batch_latency_ns_p99": int(baseline["batch_latency_ns_p99"]),
                    "paired_p99_delta_vs_cap1_pct": round(paired_p99[round_id - 1], 2),
                    "boundary_descriptors": int(candidate["boundary_descriptors"]),
                    "boundary_callback_batches": int(candidate["boundary_callback_batches"]),
                    "batched_descriptors": int(candidate["batched_descriptors"]),
                    "max_manifest_batch": int(candidate["max_manifest_batch"]),
                    "manifest_edit_attempts": candidate_edits,
                    "cap1_manifest_edit_attempts": baseline_edits,
                    "paired_manifest_edit_reduction_vs_cap1_pct": round(edit_reduction, 2),
                    "batched_descriptor_share_pct": round(merge_share, 3),
                })

            rows_out.append({
                "threads": threads,
                "manifest_limit": limit,
                "rounds": len(rows),
                "records": int(rows[0]["records"]),
                "write_batch_size": int(rows[0]["batch_size"]),
                "median_records_per_second": round(throughput, 1),
                # Kept as a descriptive cell-median ratio; paired deltas below are
                # the primary comparison because each cap is order-rotated by round.
                "ratio_of_medians_throughput_delta_vs_cap1_pct": round((throughput / base_throughput - 1.0) * 100.0, 2),
                "median_paired_throughput_delta_vs_cap1_pct": round(statistics.median(paired_throughput), 2),
                "min_paired_throughput_delta_vs_cap1_pct": round(min(paired_throughput), 2),
                "max_paired_throughput_delta_vs_cap1_pct": round(max(paired_throughput), 2),
                "paired_rounds_with_throughput_gain": sum(value > 0.0 for value in paired_throughput),
                "median_batch_latency_p50_ns": median_int(rows, "batch_latency_ns_p50"),
                "median_batch_latency_p95_ns": median_int(rows, "batch_latency_ns_p95"),
                "median_batch_latency_p99_ns": p99,
                "ratio_of_medians_p99_delta_vs_cap1_pct": round((p99 / base_p99 - 1.0) * 100.0, 2) if base_p99 else 0.0,
                "median_paired_p99_delta_vs_cap1_pct": round(statistics.median(paired_p99), 2),
                "min_paired_p99_delta_vs_cap1_pct": round(min(paired_p99), 2),
                "max_paired_p99_delta_vs_cap1_pct": round(max(paired_p99), 2),
                "paired_rounds_with_p99_improvement": sum(value < 0.0 for value in paired_p99),
                "median_paired_manifest_edit_reduction_vs_cap1_pct": round(statistics.median(paired_edit_reduction), 2),
                "median_batched_descriptor_share_pct": round(statistics.median(paired_merge_share), 3),
                "median_boundary_descriptors": median_int(rows, "boundary_descriptors"),
                "median_boundary_callback_batches": median_int(rows, "boundary_callback_batches"),
                "median_batched_descriptors": median_int(rows, "batched_descriptors"),
                "median_max_manifest_batch": median_int(rows, "max_manifest_batch"),
                "median_manifest_edit_attempts": median_int(rows, "manifest_edit_attempts"),
                "median_peak_outstanding_descriptors": median_int(rows, "peak_outstanding_descriptors"),
                "median_peak_outstanding_bytes": median_int(rows, "peak_outstanding_bytes"),
                "median_cpu_us_per_record": round(statistics.median(
                    (float(row["user_time_seconds"]) + float(row["system_time_seconds"])) *
                    1_000_000.0 / float(row["records"]) for row in rows), 3),
                "median_cpu_percent": round(median_float(rows, "cpu_percent"), 1),
                "median_max_rss_kb": median_int(rows, "max_rss_kb"),
                "median_voluntary_context_switches": median_int(rows, "voluntary_context_switches"),
                "median_involuntary_context_switches": median_int(rows, "involuntary_context_switches"),
            })

    output = Path(args.output)
    paired_output = Path(args.paired_output) if args.paired_output else output.with_name(
        f"{output.stem}-paired-rounds.csv")
    output.parent.mkdir(parents=True, exist_ok=True)
    paired_output.parent.mkdir(parents=True, exist_ok=True)
    if output.resolve() == paired_output.resolve():
        print("summary and paired output paths must be different", file=sys.stderr)
        return 2
    with output.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(rows_out[0].keys()))
        writer.writeheader()
        writer.writerows(rows_out)
    with paired_output.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(paired_rows_out[0].keys()))
        writer.writeheader()
        writer.writerows(paired_rows_out)

    print(f"validated_logs={len(files)} matrix_cells={len(rows_out)} rounds_per_cell={args.expected_rounds}")
    print(f"summary_csv={output}")
    print(f"paired_rounds_csv={paired_output}")
    for row in rows_out:
        print(
            f"threads={row['threads']} cap={row['manifest_limit']} "
            f"median_ops_s={row['median_records_per_second']} "
            f"paired_delta_pct={row['median_paired_throughput_delta_vs_cap1_pct']} "
            f"paired_gain_rounds={row['paired_rounds_with_throughput_gain']}/{row['rounds']} "
            f"paired_p99_delta_pct={row['median_paired_p99_delta_vs_cap1_pct']} "
            f"paired_p99_improved_rounds={row['paired_rounds_with_p99_improvement']}/{row['rounds']} "
            f"merge_share_pct={row['median_batched_descriptor_share_pct']} "
            f"descriptors_per_callback={row['median_boundary_descriptors']}/"
            f"{row['median_boundary_callback_batches']} "
            f"cpu_us_per_record={row['median_cpu_us_per_record']} "
            f"max_rss_kb={row['median_max_rss_kb']}"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
