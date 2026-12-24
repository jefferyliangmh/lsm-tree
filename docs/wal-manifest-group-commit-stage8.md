# WAL MANIFEST bounded ready-prefix wait — Stage 8

## Decision context: Stage 7 Release evidence

Stage 7 CI #1659 completed successfully on the Linux GCC and Linux TSan jobs. Its dedicated Release matrix completed all 112 process runs (4 writer counts × 5 policies × 7 rounds) and archived 112 benchmark logs plus 112 GNU-time resource logs. Each benchmark process reported a successful close/reopen recovery check.

The Stage 7 matrix compared the default cap 1/wait 0 baseline against cap 8 with wait windows 0, 5, 10 and 25 microseconds. The runner was a shared virtualized Linux environment; the data is useful for same-runner policy comparison, not a universal hardware claim.

The first Stage 7 result showed that a larger cap alone did not create meaningful batching:

- At 1 and 2 writers, no additional descriptor was combined for any cap.
- At 4 and 8 writers, additional descriptors represented only about 0.1–0.3% of descriptors.
- The largest observed MANIFEST batch remained 2 even when the configured cap was 8.
- Same-round paired throughput movement was small and inconsistent. Across writer counts, median paired throughput deltas ranged from approximately -0.39% to +1.62%; this is not a defensible production win.

Therefore `wal_manifest_max_batch_descriptors` remains 1 by default. Stage 8 investigates a different, opt-in mechanism rather than increasing the cap and assuming that more coalescing will happen.

## Stage 8 policy

`Options::wal_manifest_batch_wait_us` adds a bounded, opt-in ready-prefix collection window.

1. The worker immediately drains every descriptor already published at the instant it receives the first descriptor.
2. If the current batch is below its configured cap and the queue reports another outstanding descriptor for the same generation beyond the current in-flight batch, the worker may wait for a later publication.
3. The wait uses one absolute `steady_clock` deadline per batch. A descriptor arrival does not restart or extend the deadline.
4. A single writer or a lone descriptor does not pay the wait: the worker waits only when another same-generation reservation is already outstanding. This condition is checked against the queue's generation-aware reservation accounting, not an approximate global queue depth.
5. A generation change ends the current batch. A descriptor from the next generation is retained as pending work and is never merged into the previous generation's MANIFEST edit.
6. Queue failure wakes the timed wait immediately. Deadline expiry commits the current ready prefix; a later descriptor is processed by a subsequent callback.
7. The hard upper bound is 5000 microseconds. The production default remains zero.

The wait is a latency-for-coalescing experiment. It does not change WAL Sync order, MANIFEST failure handling, generation fences, on-disk WAL format, or strict-write success semantics.

## New observability

`lsm.write-path` schema advances to 6 and adds:

- `wal_manifest_batch_wait_us`: configured maximum wait window;
- `wal_manifest_batch_wait_calls`: number of timed collection waits entered;
- `wal_manifest_batch_wait_timeouts`: number of waits that reached their deadline;
- `wal_manifest_batch_wait_ns`: accumulated actual time spent in timed queue waits.

These are worker/queue observations. They are not a replacement for end-to-end WriteBatch latency or MANIFEST Edit accounting.

## Deterministic coverage

- A same-generation reservation published during the deadline joins the current batch.
- A lone descriptor does not enter a timed wait even when a nonzero wait is configured.
- A delayed follower that misses the absolute deadline is committed by a later callback; the first batch is not extended.
- If a same-generation follower cancels before WAL Sync, the timed wait wakes as soon as the generation's outstanding count falls back to the current batch; the current descriptor is not charged the rest of the wait window.
- Worker failure interrupts the wait and wakes every WAL-synced waiter. A still-Reserved token remains unresolved until its producer reports the actual Sync outcome, preserving the existing uncertain-result protocol.
- A configured wait above 5000 microseconds is rejected.
- Existing ordinal continuity, cross-generation isolation, batch-cap, shutdown, failure fan-out, and queue accounting tests remain in place.

## Stage 8 Release A/B matrix

The opt-in workflow marker is `[run-wal-manifest-batch-wait-ab]`.

The matrix fixes strict WAL durability (`sync_wal=1`, interval/byte thresholds zero), CAS mode, 16 records per WriteBatch and 50,000 records per process. It varies only the MANIFEST collection policy:

| Policy | Descriptor cap | Wait window |
|---|---:|---:|
| Baseline | 1 | 0 us |
| Current opportunistic cap | 8 | 0 us |
| Candidate | 8 | 5 us |
| Candidate | 8 | 10 us |
| Candidate | 8 | 25 us |

The matrix uses 1/2/4/8 writers and seven order-rotated rounds: 5 policies × 4 writer counts × 7 rounds = **140 process runs**. Every run includes full close/reopen key/value verification and GNU-time CPU/RSS/context-switch capture. The summarizer compares each candidate with cap 1/wait 0 within the same writer count and round, and rejects incomplete cells, invalid strict settings, failed recovery, counter mismatches, nonzero outstanding descriptors, missing time logs, or failed process exit status.

## Decision gate

Keep both production defaults unchanged (`wal_manifest_max_batch_descriptors=1`, `wal_manifest_batch_wait_us=0`) unless the Release matrix demonstrates repeatable paired throughput improvement at multiple writer counts without an unacceptable P95/P99 regression, resource growth, recovery defect or queue-accounting anomaly. Report actual additional descriptors per MANIFEST callback and Edit attempts; a configured wait window or cap is not evidence that batching occurred.

A single-thread regression is a veto. A small throughput median improvement without consistent round-level wins is not sufficient. No default change is included in Stage 8.
