# WAL MANIFEST strict Group Commit — Stage 6 measurement harness

## Purpose

Stage 6 adds a reproducible end-to-end A/B harness for the opt-in ready-prefix setting introduced in Stage 4. It does not change library write behavior or the default. The matrix varies only `wal_manifest_max_batch_descriptors` across `1/2/4/8`; all cells use strict per-batch WAL durability.

## Existing evidence and its limits

The prior strict-path diagnostic recorded the following medians on Ubuntu 26.04.1, GCC 15.2, Intel Xeon 6975P-C (4 logical CPUs):

| Writers | Strict Put median ops/s | Strict concurrent Writes median ops/s |
|---:|---:|---:|
| 1 | 5,355 | 5,226 |
| 4 | 5,351 | 14,418 |
| 8 | 5,167 | 27,509 |

These measurements establish that strict single-Put throughput was dominated by durable-I/O latency and that concurrent physical grouping materially changed throughput. They are **historical diagnostic context only**: they do not compare Stage 4 batch caps, were not collected with the new benchmark's identical workload shape, and must not be used to select the production default.

The local Stage 5 Debug/`-O0` and TSan results are correctness evidence, not performance evidence. Their timings are deliberately excluded from throughput conclusions. Stage 4's Linux GCC/TSan CI (#1656) and Stage 5's Linux GCC/TSan CI (#1657) passed; the extended strict A/B jobs were skipped in those runs.

A single local Stage 5 `-O0` smoke at 8 writers / 20,000 records provides an implementation check, not a performance result:

| MANIFEST cap | Records/s | WriteBatch P99 | Descriptors | Callback batches | Extra descriptors batched | Max batch |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 18,993.5 | 34.77 ms | 384 | 384 | 0 | 1 |
| 4 | 19,608.9 | 31.48 ms | 360 | 355 | 5 | 2 |

All 20,000 values survived close/reopen in both samples. Cap 4 aggregated only 5 extra descriptors (about 1.4% of its 360 descriptors); the one-shot throughput delta (+3.2%) and P99 delta (-9.5%) are not statistically reliable because these are single, non-optimized local runs and the two runs are not an interleaved five-round matrix. This is a useful signal that natural ready-prefix batching can be sparse; it is not evidence to change the default. A separate 4-writer, Legacy-path smoke (`cas=0`, 1,000 records, cap 4) also passed full recovery and observed 47 descriptors in 45 callback batches (2 extra descriptors, maximum batch 2). The CI A/B below is specifically designed to confirm or reject this signal on a Release runner.

## Benchmark contract

`lsm_bench_wal_manifest_batch` accepts:

```text
[threads=8] [batch_size=16] [total_records=20000] [cas=1] [manifest_batch_limit=1]
```

Each cell fixes:

- `sync_wal=true`;
- `wal_sync_interval_us=0` and `wal_bytes_per_sync=0` (strict per-batch mode);
- `wal_group_commit_us=0` and `wal_cas_batch_us=0` (no time-window batching);
- one fixed WriteBatch size and record count;
- the same CAS setting and workload shape across batch-cap variants.

The timer covers successful `DB::Write` calls only. Per-WriteBatch latency is reported using nearest-rank P50/P95/P99/max. The benchmark checks the successful Put count, nonzero durable-boundary descriptor/callback counts, no outstanding descriptors, no MANIFEST batch failures, configured/observed batch limits, and edit-attempt accounting. The production WAL Sync call counter is deliberately disabled when write-path instrumentation is off, so the throughput run does not pretend to report exact fsync counts; descriptor count is reported as the worker-side strict-group count. A separate instrumented diagnostic would be required to expose the WAL Sync call counter, and is not mixed into these throughput samples. It closes and reopens the database and verifies every acknowledged key/value before returning success. Reopen validation is outside the throughput timer.

A second local diagnostic used the same `-O0` Stage 5 library and this container (Debian 13, Linux 6.18.64, GCC 14.2, 3 reported logical CPUs). For each writer count below, all four caps were run in five order-rotated rounds at 20,000 records / WriteBatch size 16 / CAS strict mode; all 40 process runs (20 per writer count) passed complete close/reopen verification. These are local diagnostic samples, not Release performance evidence:

| Writers | Cap | Median records/s | P99 WriteBatch latency | Median descriptors / callback batches | Median extra descriptors | Median max batch | Throughput delta vs cap 1 | P99 delta vs cap 1 |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 1 | 20,072.4 | 1.65 ms | 1,250 / 1,250 | 0 | 1 | 0.00% | 0.00% |
| 1 | 2 | 19,826.7 | 1.50 ms | 1,250 / 1,250 | 0 | 1 | -1.22% | -9.09% |
| 1 | 4 | 19,841.2 | 1.84 ms | 1,250 / 1,250 | 0 | 1 | -1.15% | +11.52% |
| 1 | 8 | 20,987.3 | 1.65 ms | 1,250 / 1,250 | 0 | 1 | +4.56% | 0.00% |
| 8 | 1 | 19,229.0 | 31.23 ms | 378 / 378 | 0 | 1 | 0.00% | 0.00% |
| 8 | 2 | 21,406.0 | 31.91 ms | 388 / 381 | 7 | 2 | +11.32% | +2.18% |
| 8 | 4 | 22,189.2 | 33.35 ms | 371 / 367 | 3 | 2 | +15.39% | +6.79% |
| 8 | 8 | 20,353.9 | 32.34 ms | 379 / 374 | 5 | 2 | +5.85% | +3.55% |

Interpretation: one writer never formed a ready-prefix batch at any configured cap (all 1,250 descriptors were committed separately). At eight writers, aggregation was still sparse (median 0.8–1.8% extra descriptors; the largest observed batch was only two). Apparent throughput medians varied by round and overlapped substantially; at eight writers P99 moved in the wrong direction for caps 2/4/8 versus cap 1. This local `-O0`, three-CPU environment cannot establish a Release performance win. The evidence supports keeping the default at 1 and using the dedicated Release CI matrix to make the decision.

The complete 40-sample local table above was captured immediately before the final output-only hardening of the benchmark result line (explicit terminal batch-failure/outstanding counters and correction of payload bytes from 34 to the exact 37 bytes per key/value pair). The timed write path, percentile calculation and worker counters used in the table were unchanged. The final binary was recompiled and a 2-writer / 2,000-record smoke verified the new terminal fields and full recovery. A subsequent attempt to repeat all 40 local samples with the final output format reached the local 300-second aggregate command limit after 30 completed samples; that partial rerun is discarded and is not included in the table. The push-triggered Release CI matrix remains the authoritative full A/B run.

The CI matrix uses 1/2/4/8 writer threads, cap 1/2/4/8 and five order-rotated rounds (80 process runs). `/usr/bin/time -v` captures process CPU, peak RSS and context-switch data for each run. The summary script refuses incomplete cells, invalid accounting, non-strict samples or any run lacking the successful recovery marker; it reports medians and deltas relative to cap 1 for the same writer count.

## Decision gate

Keep `wal_manifest_max_batch_descriptors=1` until all 16 cells (four writer counts × four caps, five rounds each; 80 runs) complete with valid accounting and recovery. Evaluate throughput together with WriteBatch P95/P99, actual boundary descriptors per callback, MANIFEST edit attempts, peak outstanding descriptors/bytes, CPU and RSS. An increased descriptor coalescing ratio alone is not sufficient. Do not select a cap that materially regresses one-writer latency or causes unacceptable tail latency/resource growth. Any default change is a separate follow-up after the measurement results are reviewed.

## Stage 6 implementation coverage

- Dedicated strict MANIFEST Group Commit benchmark executable.
- Machine-parseable measurement output and per-WriteBatch nearest-rank latency.
- Worker-side counter consistency (including zero failed batches and zero outstanding descriptors at sample end) and complete close/reopen data verification; WAL Sync-call counters remain explicitly disabled to avoid measurement instrumentation overhead. Payload MiB/s uses the benchmark's exact 12-byte key plus 25-byte value.
- Five-round, order-rotated 1/2/4/8 writer × 1/2/4/8 cap CI matrix, opt-in by commit marker `[run-wal-manifest-group-commit-ab]`.
- CSV summary with median throughput/P99 deltas, boundary callback aggregation and resource peaks.
- Stage 5 documentation's remote commit/CI status corrected.

## Current verification status

| Check | Result | Notes |
|---|---|---|
| Benchmark source compile/link | Pass | GCC 14.2, `-O0`, linked against the already-built Stage 5 local library; no new library source is changed by Stage 6 |
| 2-writer benchmark smoke | Pass | 2,000 records, cap 4; counters reconcile and all values survive reopen |
| 1-writer local matrix | Pass | Five interleaved rounds per cap, 20,000 records each; all four caps recover 20,000/20,000 values |
| 8-writer local matrix | Pass | Five interleaved rounds per cap, 20,000 records each; all four caps recover 20,000/20,000 values |
| Summarizer positive fixture | Pass | Synthetic complete 80-log / 16-cell matrix generated a 16-row CSV |
| Summarizer negative fixture | Pass | Deliberately nonzero outstanding descriptors were rejected; a missing matrix cell was also rejected |
| Workflow YAML parse | Pass | Workflow parses and includes the marker-gated measurement step |
| Full CMake all-target rebuild | Not completed locally | CMake regeneration succeeded, but rebuilding the large library under the local 300-second execution limit was terminated; no compiler diagnostic was emitted |
| Linux Release 80-run A/B | Pass | CI #1658 completed all 80 process runs; all close/reopen recovery checks passed |
| Windows MSVC | Deferred | Continues to be skipped on the development branch |

Stage 6 Release matrix CI #1658 completed successfully, but the original summary computed deltas as ratios of independent cell medians. Stage 7 adds same-round paired deltas and re-evaluates the existing artifact. The paired re-analysis shows substantial run-to-run variance and sparse coalescing; no production performance win is established. The default remains 1.
