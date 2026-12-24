# WAL MANIFEST Group Commit — Stage 4

## Scope

Stage 4 adds opportunistic ready-prefix batching to the Stage 3 WAL durable-boundary worker. It is an opt-in candidate optimization, not a production-default change and not a performance claim.

## Protocol

- The worker waits for the FIFO head, then drains only descriptors already published at that instant with nonblocking `TryPop`. It does not sleep, use a timer, or wait for future writers to fill a batch.
- A callback batch contains one WAL generation and a contiguous ordinal prefix. A descriptor from another generation is retained as pending work and is committed separately; cross-generation batching is disabled.
- `Options::wal_manifest_max_batch_descriptors` controls the upper bound. The default is **1**, which preserves one callback per descriptor. Values greater than 1 enable ready-prefix aggregation; the effective limit is additionally bounded by the queue capacity (256 descriptors).
- The DB folds same-segment boundaries to the latest strict `(durable_size,last_sequence)` prefix and omits boundaries already covered by the MANIFEST. Different segments remain separately represented in the same `VersionEdit`; VersionSet validates the complete candidate generation/segment state and global sequence order before append.
- `CompleteBatch` validates all in-flight slots, epochs and `WalSynced` completion tokens before publishing boundary completion. A failed batch is fail-closed for every uncommitted descriptor and its successors.
- `lsm.write-path` schema is now 5. New counters distinguish callback batches, committed descriptors, additional descriptors in batches, configured batch limit, observed max batch size, batch failures, real `LogAndApply` attempts/successes/failures and fully no-op batches. Queue snapshots remain weakly consistent.

## Implementation coverage

- `WalBoundaryQueue::TryPop` and `CompleteBatch`.
- `WalManifestWorker` ready-prefix aggregation with ordinal/generation checks and configurable cap.
- `DB::CommitWalDurableBoundaries` with single-descriptor fast path, same-segment fold, covered-prefix no-op and one `LogAndApply` per effective multi-descriptor batch.
- `Options::wal_manifest_max_batch_descriptors`, default 1.
- Deterministic worker tests for ready-prefix aggregation, configured `2/2/1` batch limiting, generation isolation and failure fan-out.
- DB integration test candidate for concurrent strict writes, write-path counters/property schema and close/reopen data verification.

## Local verification status

| Check | Result | Notes |
|---|---|---|
| `git diff --check` | Pass | No whitespace errors |
| GCC C++20 syntax checks | Pass | Modified DB/WAL/worker and relevant test translation units |
| `wal_completion` | Pass | CTest |
| `wal_manifest_worker` | Pass | CTest, including the new batch-cap tests |
| Full DB target link/run | Not completed | The local execution environment stopped `src/db.cpp` code generation at its 300-second command limit without compiler diagnostics; this is not a pass |
| Linux TSan | Not run | Requires a complete integrated build |
| Strict WAL performance A/B | Not run | Single-thread and 1/2/4/8-writer runs remain mandatory |
| Windows MSVC | Not run | Continue to defer until pre-merge validation |

## Decision gate

Keep the default batch limit at 1 until full Linux DB integration/recovery tests, TSan and strict workload A/B all pass. A reduction in MANIFEST Sync count alone is insufficient. Evaluate throughput, P50/P95/P99/max, CPU per operation, RSS, queue peaks and recovery correctness against the same revision and storage environment. Do not enable aggregation by default if single-thread performance regresses materially or tail latency/resource costs outweigh end-to-end benefit.
