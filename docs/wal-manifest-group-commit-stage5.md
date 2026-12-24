# WAL MANIFEST Group Commit — Stage 5 hardening

## Scope

Stage 5 hardens the opt-in Stage 4 implementation. It does not change the default `wal_manifest_max_batch_descriptors=1`, WAL on-disk format, strict write success contract, or the MANIFEST commit protocol.

## Changes

- Reclaim per-generation ordinal continuity state only after `RetireGeneration` has closed the old WAL admission and its generation fence has drained. This keeps the worker's auxiliary map bounded by active/recently retiring generations rather than the lifetime number of rotations.
- Protect ordinal state lookup/update/erase with a dedicated short mutex. The mutex is not held while the worker performs MANIFEST I/O.
- Add a deterministic DB-level test gate at the actual manifest-worker callback boundary. The test pauses the first callback, waits for at least two additional *queued* (already published, not merely reserved) descriptors, then releases the worker and asserts a multi-descriptor callback passed through `DB::CommitWalDurableBoundaries`.
- Retain close/reopen value checks, counter consistency assertions, and the conservative default.

## Required validation

- Worker test: drained generation ordinal state is reclaimed and does not leak across repeated generation lifetimes.
- DB integration: `wal_manifest_batched_descriptors > 0`, `wal_manifest_max_batch_descriptors >= 2`, all strict writes return successfully, and all values survive reopen.
- Linux GCC complete build and CTest; Linux TSan on worker and DB integration tests.
- Strict workload A/B is still required before changing the default; Stage 5 does not claim a throughput improvement.

## Safety constraints

- Only call `ForgetDrainedGeneration` after the WAL has permanently stopped publishing for that generation and its generation fence has completed.
- Do not erase ordinal state from `WaitGenerationDrained` alone: that API is also usable as a transient wait and does not itself close future publication.
- Do not hold the ordinal-state mutex across `CommitWalDurableBoundaries`, `VersionSet::LogAndApply`, or any file I/O.

## Local verification results

| Check | Result | Notes |
|---|---|---|
| `git diff --check` | Pass | No whitespace errors |
| GCC library build | Pass | `liblsm.a` built successfully from the Stage 5 source using the generated local Debug build with `-O0` appended to reduce large-TU compile time |
| `wal_manifest_worker` | Pass | CTest; 30 consecutive runs passed |
| `wal_pipeline` | Pass | CTest; 30 consecutive runs passed; deterministic DB multi-descriptor assertion and close/reopen checks passed |
| `manifest_recovery` | Pass | CTest; one complete run passed |
| TSan build | Pass | Instrumented Stage 5 library and the two changed WAL test executables built; generated library flags used `-fsanitize=thread` with `-O0` after the project target's `-O3` to fit the local compile limit |
| TSan `wal_manifest_worker` | Pass | CTest, no TSan report |
| TSan `wal_pipeline` | Pass | CTest, including DB-level batch and recovery checks; no TSan report |
| Full optimized Release build | Not completed locally | The local command limit terminated an earlier `src/db.cpp` optimized code-generation attempt; this is not a compiler failure or a pass |
| Full CTest / `wal_recovery` | Not completed locally | Existing large recovery translation unit was not rebuilt in this Stage 5 local pass |
| Strict workload performance A/B | Not run | Default remains 1; no performance claim |
| Windows MSVC | Not run | Deferred until pre-merge validation |

Stage 5 was pushed as commit `b9b5a29b19070f06d5eaea69595a56b491d3c302`. Remote CI run #1657 passed Linux GCC (all targets and regressions) and Linux TSan; Windows MSVC was skipped under the development-branch policy. The strict performance A/B steps were skipped, so no Stage 5 throughput improvement is claimed.
