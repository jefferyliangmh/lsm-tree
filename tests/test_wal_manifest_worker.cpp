#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <mutex>
#include <stdexcept>
#include <thread>
#include <vector>

#include "lsm/wal_manifest_worker.h"

namespace {
    using namespace std::chrono_literals;
    int g_failures = 0;

#define CHECK(condition, message) do { \
    if (condition) std::printf("[  OK  ] %s\n", message); \
    else { std::printf("[ FAIL ] %s\n", message); ++g_failures; } \
    std::fflush(stdout); \
} while (0)

    void TestWorkerCommitsInOrdinalOrderAndDrains() {
        std::mutex mu;
        std::vector<uint64_t> committed;
        lsm::WalManifestWorker worker({ 8, 4096 }, [&](const std::vector<lsm::WalBoundaryDescriptor>& batch) {
            std::lock_guard<std::mutex> lock(mu);
            for (const auto& descriptor : batch)
                committed.push_back(descriptor.ordinal);
            return lsm::Status::OK();
        });
        CHECK(worker.Start().ok(), "manifest worker starts after dependencies are ready");

        lsm::WalBoundaryQueue::Reservation first, second;
        CHECK(worker.Reserve(128, &first).ok() && worker.Reserve(128, &second).ok(),
            "manifest worker exposes pre-Sync bounded reservation");
        auto first_token = first.completion();
        auto second_token = second.completion();
        first.Publish(77, 0, 128, 10, 1);
        second.Publish(77, 0, 256, 20, 2);
        CHECK(first_token->Wait().ok() && second_token->Wait().ok(),
            "worker commits each durable boundary and completes strict tokens");
        CHECK(worker.StopAndJoin().ok(), "worker closes and drains before stopping");
        {
            std::lock_guard<std::mutex> lock(mu);
            CHECK(committed.size() == 2 && committed[0] == 1 && committed[1] == 2,
                "worker processes each generation in durable Sync ordinal order");
        }
        const auto stats = worker.GetStats();
        CHECK(stats.outstanding_descriptors == 0 && stats.outstanding_bytes == 0 &&
            stats.completed_descriptors == 2,
            "worker shutdown leaves no descriptor or byte accounting outstanding");
    }

    void TestWorkerRejectsOrdinalReordering() {
        std::atomic<int> commits{ 0 };
        lsm::WalManifestWorker worker({ 4, 1024 }, [&](const std::vector<lsm::WalBoundaryDescriptor>&) {
            commits.fetch_add(1, std::memory_order_relaxed);
            return lsm::Status::OK();
        });
        lsm::WalBoundaryQueue::Reservation second, first;
        CHECK(worker.Reserve(100, &second).ok() && worker.Reserve(100, &first).ok(),
            "reserve two descriptors for ordinal invariant test");
        auto second_token = second.completion();
        auto first_token = first.completion();
        second.Publish(91, 0, 200, 20, 2);
        first.Publish(91, 0, 100, 10, 1);
        CHECK(worker.Start().ok(), "start worker after intentionally reordered publication");
        const auto second_result = second_token->Wait();
        const auto first_result = first_token->Wait();
        CHECK(!second_result.ok() && !first_result.ok(),
            "ordinal gap makes the current and queued group fail closed");
        CHECK(commits.load(std::memory_order_relaxed) == 0,
            "worker does not submit an out-of-order descriptor to MANIFEST");
        CHECK(!worker.GetFailure().ok(), "worker preserves an observable sticky ordering failure");
        (void)worker.StopAndJoin();
    }

    void TestManifestFailureBroadcastsAndCallsOwner() {
        std::atomic<int> failure_callbacks{ 0 };
        std::atomic<size_t> failed_batch_size{ 0 };
        lsm::WalManifestWorker worker({ 4, 1024 }, [&](const std::vector<lsm::WalBoundaryDescriptor>& batch) {
            failed_batch_size.store(batch.size(), std::memory_order_relaxed);
            return lsm::Status::IOError("injected MANIFEST Sync failure");
        }, [&](const lsm::Status& error) {
            if (!error.ok()) failure_callbacks.fetch_add(1, std::memory_order_relaxed);
        }, 4);
        lsm::WalBoundaryQueue::Reservation first, second;
        CHECK(worker.Reserve(100, &first).ok() && worker.Reserve(100, &second).ok(),
            "reserve two strict groups before starting the failing worker");
        auto first_token = first.completion();
        auto second_token = second.completion();
        first.Publish(101, 0, 100, 10, 1);
        second.Publish(101, 0, 200, 20, 2);
        CHECK(worker.Start().ok(), "start worker for MANIFEST failure path");
        const auto first_result = first_token->Wait();
        const auto second_result = second_token->Wait();
        CHECK(!first_result.ok() && !second_result.ok(),
            "MANIFEST commit failure wakes current and queued strict waiters");
        CHECK(first_token->state() == lsm::WalGroupCompletionState::kFailedUncertain &&
            second_token->state() == lsm::WalGroupCompletionState::kFailedUncertain,
            "MANIFEST failure never misreports WAL-synced data as definitely absent");
        CHECK(failure_callbacks.load(std::memory_order_relaxed) == 1,
            "DB owner receives one worker failure notification");
        CHECK(failed_batch_size.load(std::memory_order_relaxed) == 2,
            "one failed MANIFEST callback covers both ready descriptors in the batch");
        const auto stats = worker.GetStats();
        CHECK(stats.boundary_batch_failures == 1 && stats.failed_descriptors == 2,
            "one failed MANIFEST callback fails every descriptor and increments batch failure accounting once");
        CHECK(!worker.StopAndJoin().ok(), "worker shutdown propagates its sticky failure");
    }

    void TestStopWaitsForPreexistingReservation() {
        std::mutex mu;
        std::condition_variable cv;
        bool stop_entered = false;
        lsm::WalManifestWorker worker({ 2, 512 }, [&](const std::vector<lsm::WalBoundaryDescriptor>& batch) {
            std::lock_guard<std::mutex> lock(mu);
            stop_entered = !batch.empty();
            cv.notify_all();
            return lsm::Status::OK();
        });
        CHECK(worker.Start().ok(), "start worker for close-with-reservation test");
        lsm::WalBoundaryQueue::Reservation reservation;
        CHECK(worker.Reserve(128, &reservation).ok(), "reserve before worker close");
        auto token = reservation.completion();
        std::atomic<bool> stopped{ false };
        std::thread stopper([&] {
            const auto result = worker.StopAndJoin();
            stopped.store(result.ok(), std::memory_order_release);
        });
        // The queue has a predicate-based close protocol; publishing the already reserved
        // descriptor after Close must still wake and drain the worker.
        std::this_thread::sleep_for(2ms);
        reservation.Publish(111, 0, 100, 10, 1);
        stopper.join();
        CHECK(token->Wait().ok(), "pre-close reservation can publish and commit after Close");
        CHECK(stopped.load(std::memory_order_acquire),
            "StopAndJoin waits for the already reserved descriptor to become terminal");
        {
            std::lock_guard<std::mutex> lock(mu);
            CHECK(stop_entered, "shutdown worker consumed the final published descriptor");
        }
    }

    void TestWorkerBatchesReadyPrefixWithoutWaiting() {
        std::mutex mu;
        std::vector<size_t> commit_sizes;
        std::vector<uint64_t> committed_ordinals;
        lsm::WalManifestWorker worker({ 8, 4096 },
            [&](const std::vector<lsm::WalBoundaryDescriptor>& batch) {
                std::lock_guard<std::mutex> lock(mu);
                commit_sizes.push_back(batch.size());
                for (const auto& descriptor : batch)
                    committed_ordinals.push_back(descriptor.ordinal);
                return lsm::Status::OK();
            }, {}, 8);

        lsm::WalBoundaryQueue::Reservation first, second, third;
        CHECK(worker.Reserve(77, 128, &first).ok() &&
            worker.Reserve(77, 128, &second).ok() &&
            worker.Reserve(77, 128, &third).ok(),
            "reserve three bounded descriptors for deterministic ready-prefix batching");
        auto first_token = first.completion();
        auto second_token = second.completion();
        auto third_token = third.completion();
        first.Publish(77, 0, 128, 10, 1);
        second.Publish(77, 0, 256, 20, 2);
        third.Publish(77, 1, 128, 30, 3);

        // 所有 descriptor 均在 worker 启动前就绪；这验证 ready-prefix 能被一次提交，
        // 不依赖 sleep/固定聚批窗口或调度器时序。
        CHECK(worker.Start().ok(), "start worker after three descriptors are already ready");
        CHECK(first_token->Wait().ok() && second_token->Wait().ok() && third_token->Wait().ok(),
            "one successful batch completes all three strict waiter tokens");
        CHECK(worker.StopAndJoin().ok(), "batched worker drains and stops");

        {
            std::lock_guard<std::mutex> lock(mu);
            CHECK(commit_sizes.size() == 1 && commit_sizes.front() == 3,
                "ready contiguous prefix is submitted through exactly one MANIFEST callback");
            CHECK(committed_ordinals.size() == 3 && committed_ordinals[0] == 1 &&
                committed_ordinals[1] == 2 && committed_ordinals[2] == 3,
                "batch preserves the exact durable ordinal order across segments");
        }
        const auto stats = worker.GetStats();
        CHECK(stats.boundary_completion_batches == 1 &&
            stats.boundary_committed_descriptors == 3 &&
            stats.batched_descriptors == 2 &&
            stats.max_descriptors_per_batch == 3,
            "batch metrics distinguish boundary completion callbacks from committed descriptors");
        CHECK(stats.outstanding_descriptors == 0 && stats.completed_descriptors == 3,
            "batch completion releases every bounded slot exactly once");
    }

    void TestWorkerDefaultsToOneDescriptorPerCallback() {
        std::mutex mu;
        std::vector<size_t> commit_sizes;
        lsm::WalManifestWorker worker({ 4, 2048 },
            [&](const std::vector<lsm::WalBoundaryDescriptor>& batch) {
                std::lock_guard<std::mutex> lock(mu);
                commit_sizes.push_back(batch.size());
                return lsm::Status::OK();
            });
        std::vector<lsm::WalBoundaryQueue::Reservation> reservations(3);
        std::vector<std::shared_ptr<lsm::WalGroupCompletion>> tokens;
        tokens.reserve(reservations.size());
        bool reserved = true;
        for (auto& reservation : reservations) {
            if (!worker.Reserve(204, 128, &reservation).ok()) {
                reserved = false;
                break;
            }
            tokens.push_back(reservation.completion());
        }
        CHECK(reserved, "reserve three descriptors for conservative default batch behavior");
        if (!reserved) return;
        for (size_t i = 0; i < reservations.size(); ++i)
            reservations[i].Publish(204, 0, 128 * (i + 1), 10 * (i + 1), i + 1);
        CHECK(worker.Start().ok(), "start worker with the default batch limit");
        bool all_committed = true;
        for (const auto& token : tokens)
            all_committed = all_committed && token->Wait().ok();
        CHECK(all_committed, "all default-mode descriptor waiters complete");
        CHECK(worker.StopAndJoin().ok(), "default-mode worker drains and stops");
        {
            std::lock_guard<std::mutex> lock(mu);
            CHECK(commit_sizes.size() == 3 && commit_sizes[0] == 1 &&
                commit_sizes[1] == 1 && commit_sizes[2] == 1,
                "default batch limit keeps one descriptor per MANIFEST callback");
        }
        const auto stats = worker.GetStats();
        CHECK(stats.boundary_completion_batches == 3 &&
            stats.boundary_committed_descriptors == 3 &&
            stats.batched_descriptors == 0 &&
            stats.max_descriptors_per_batch == 1,
            "default single-descriptor mode produces no group-commit metrics");
    }

    void TestWorkerRespectsConfiguredBatchLimit() {
        std::mutex mu;
        std::vector<size_t> commit_sizes;
        lsm::WalManifestWorker worker({ 8, 4096 },
            [&](const std::vector<lsm::WalBoundaryDescriptor>& batch) {
                std::lock_guard<std::mutex> lock(mu);
                commit_sizes.push_back(batch.size());
                return lsm::Status::OK();
            }, {}, 2);

        std::vector<lsm::WalBoundaryQueue::Reservation> reservations(5);
        std::vector<std::shared_ptr<lsm::WalGroupCompletion>> tokens;
        tokens.reserve(reservations.size());
        bool reserved = true;
        for (auto& reservation : reservations) {
            if (!worker.Reserve(203, 128, &reservation).ok()) {
                reserved = false;
                break;
            }
            tokens.push_back(reservation.completion());
        }
        CHECK(reserved, "reserve five descriptors for configured ready-prefix batch cap");
        if (!reserved) return;
        for (size_t i = 0; i < reservations.size(); ++i)
            reservations[i].Publish(203, 0,
                128 * (i + 1), 10 * (i + 1), i + 1);
        CHECK(true, "publish all five ordered descriptors before worker start");
        CHECK(worker.Start().ok(), "start worker with a two-descriptor batch cap");
        bool all_committed = true;
        for (const auto& token : tokens)
            all_committed = all_committed && token->Wait().ok();
        CHECK(all_committed, "all waiters complete across capped batches");
        CHECK(worker.StopAndJoin().ok(), "capped-batch worker drains and stops");
        {
            std::lock_guard<std::mutex> lock(mu);
            CHECK(commit_sizes.size() == 3 &&
                commit_sizes[0] == 2 && commit_sizes[1] == 2 && commit_sizes[2] == 1,
                "ready-prefix is split into 2/2/1 without exceeding configured batch cap");
        }
        const auto stats = worker.GetStats();
        CHECK(stats.boundary_completion_batches == 3 &&
            stats.boundary_committed_descriptors == 5 &&
            stats.batched_descriptors == 2 &&
            stats.max_descriptors_per_batch == 2,
            "capped batching metrics report callbacks, descriptors, and maximum batch size separately");
    }

    void TestWorkerReleasesDrainedGenerationOrdinalState() {
        lsm::WalManifestWorker worker({ 2, 1024 },
            [](const std::vector<lsm::WalBoundaryDescriptor>&) {
                return lsm::Status::OK();
            }, {}, 2);
        CHECK(worker.Start().ok(), "generation bookkeeping worker starts");

        auto publish_one = [&](uint64_t sequence) {
            lsm::WalBoundaryQueue::Reservation reservation;
            if (!worker.Reserve(303, 128, &reservation).ok()) return false;
            auto token = reservation.completion();
            reservation.Publish(303, 0, 128 + sequence, sequence, 1);
            return token->Wait().ok();
        };

        CHECK(publish_one(10), "first incarnation of a drained generation commits ordinal one");
        worker.ForgetDrainedGeneration(303);
        CHECK(publish_one(11),
            "explicitly retired generation releases its ordinal state after the fence");
        CHECK(worker.StopAndJoin().ok(), "generation bookkeeping worker drains and stops");
    }


    bool WaitForTimedWaitCalls(const lsm::WalManifestWorker& worker,
        uint64_t expected, std::chrono::milliseconds timeout = 1s) {
        const auto deadline = std::chrono::steady_clock::now() + timeout;
        while (std::chrono::steady_clock::now() < deadline) {
            if (worker.GetStats().timed_wait_calls >= expected) return true;
            std::this_thread::yield();
        }
        return worker.GetStats().timed_wait_calls >= expected;
    }

    void TestBatchWaitCoalescesAlreadyReservedDescriptor() {
        std::mutex mu;
        std::vector<size_t> commit_sizes;
        lsm::WalManifestWorker worker({ 8, 4096 },
            [&](const std::vector<lsm::WalBoundaryDescriptor>& batch) {
                std::lock_guard<std::mutex> lock(mu);
                commit_sizes.push_back(batch.size());
                return lsm::Status::OK();
            }, {}, 8, 5000);
        lsm::WalBoundaryQueue::Reservation first, second;
        CHECK(worker.Reserve(411, 128, &first).ok() &&
            worker.Reserve(411, 128, &second).ok(),
            "reserve two same-generation descriptors before the first boundary is consumed");
        const auto first_token = first.completion();
        const auto second_token = second.completion();
        first.Publish(411, 0, 128, 10, 1);
        CHECK(worker.Start().ok(), "start worker with a bounded 5ms candidate wait window");
        CHECK(WaitForTimedWaitCalls(worker, 1),
            "worker begins waiting only after observing another same-generation reservation");
        second.Publish(411, 0, 256, 20, 2);
        CHECK(first_token->Wait().ok() && second_token->Wait().ok(),
            "a descriptor published within the bounded wait window joins the same commit");
        CHECK(worker.StopAndJoin().ok(), "bounded-wait worker drains and stops");
        {
            std::lock_guard<std::mutex> lock(mu);
            CHECK(commit_sizes.size() == 1 && commit_sizes.front() == 2,
                "bounded wait aggregates the newly published descriptor into one callback");
        }
        const auto stats = worker.GetStats();
        CHECK(stats.timed_wait_calls == 1 && stats.timed_wait_timeouts == 0 &&
            stats.batched_descriptors == 1,
            "wait and aggregation counters reflect the single successful timed wait");
    }

    void TestBatchWaitDoesNotPenalizeSoloDescriptor() {
        std::atomic<int> commits{ 0 };
        lsm::WalManifestWorker worker({ 4, 2048 },
            [&](const std::vector<lsm::WalBoundaryDescriptor>& batch) {
                if (batch.size() == 1) commits.fetch_add(1, std::memory_order_relaxed);
                return lsm::Status::OK();
            }, {}, 8, 5000);
        lsm::WalBoundaryQueue::Reservation only;
        CHECK(worker.Reserve(412, 128, &only).ok(),
            "reserve a lone descriptor for the no-unnecessary-wait path");
        const auto token = only.completion();
        only.Publish(412, 0, 128, 10, 1);
        CHECK(worker.Start().ok() && token->Wait().ok(),
            "a lone strict descriptor commits without waiting for a future writer");
        CHECK(worker.StopAndJoin().ok(), "solo-descriptor worker stops cleanly");
        const auto stats = worker.GetStats();
        CHECK(commits.load(std::memory_order_relaxed) == 1 &&
            stats.timed_wait_calls == 0 && stats.timed_wait_ns == 0,
            "the configured wait window is skipped when no same-generation follower exists");
    }

    void TestBatchWaitTimeoutCommitsCurrentPrefix() {
        std::mutex mu;
        std::vector<size_t> commit_sizes;
        lsm::WalManifestWorker worker({ 4, 2048 },
            [&](const std::vector<lsm::WalBoundaryDescriptor>& batch) {
                std::lock_guard<std::mutex> lock(mu);
                commit_sizes.push_back(batch.size());
                return lsm::Status::OK();
            }, {}, 4, 5000);
        lsm::WalBoundaryQueue::Reservation first, delayed;
        CHECK(worker.Reserve(413, 128, &first).ok() &&
            worker.Reserve(413, 128, &delayed).ok(),
            "reserve one ready and one delayed descriptor for deadline behavior");
        const auto first_token = first.completion();
        const auto delayed_token = delayed.completion();
        first.Publish(413, 0, 128, 10, 1);
        CHECK(worker.Start().ok() && WaitForTimedWaitCalls(worker, 1),
            "worker starts its single absolute batch deadline for the delayed follower");
        CHECK(first_token->Wait().ok(),
            "worker commits the current prefix after the batch deadline expires");
        delayed.Publish(413, 0, 256, 20, 2);
        CHECK(delayed_token->Wait().ok() && worker.StopAndJoin().ok(),
            "the late descriptor is committed by a later callback without blocking shutdown");
        {
            std::lock_guard<std::mutex> lock(mu);
            CHECK(commit_sizes.size() == 2 && commit_sizes[0] == 1 && commit_sizes[1] == 1,
                "deadline expiry commits the first prefix and never waits again for its late follower");
        }
        const auto stats = worker.GetStats();
        CHECK(stats.timed_wait_calls == 1 && stats.timed_wait_timeouts == 1 &&
            stats.outstanding_descriptors == 0,
            "timeout accounting and final queue drain remain consistent");
    }

    void TestBatchWaitFailureWakesAllReservations() {
        lsm::WalManifestWorker worker({ 4, 2048 },
            [](const std::vector<lsm::WalBoundaryDescriptor>&) {
                return lsm::Status::OK();
            }, {}, 4, 5000);
        lsm::WalBoundaryQueue::Reservation first, delayed;
        CHECK(worker.Reserve(414, 128, &first).ok() &&
            worker.Reserve(414, 128, &delayed).ok(),
            "reserve descriptors for failure while the worker is waiting");
        const auto first_token = first.completion();
        const auto delayed_token = delayed.completion();
        first.Publish(414, 0, 128, 10, 1);
        CHECK(worker.Start().ok() && WaitForTimedWaitCalls(worker, 1),
            "worker is in the bounded wait when failure is injected");
        worker.FailAll(lsm::Status::IOError("injected worker failure during batch wait"));
        CHECK(delayed_token->state() == lsm::WalGroupCompletionState::kReserved,
            "failure preserves a reservation whose WAL Sync outcome is not yet known");
        // The producer now reports that its already-reserved WAL Sync succeeded. Since the
        // worker is failed, Publish must settle it as FailedUncertain and release its fence.
        delayed.Publish(414, 0, 256, 20, 2);
        CHECK(!first_token->Wait().ok() && !delayed_token->Wait().ok(),
            "worker failure interrupts timed wait and fails every WAL-synced strict token");
        CHECK(!worker.StopAndJoin().ok(),
            "shutdown preserves the failure observed while collecting a batch");
        CHECK(worker.GetStats().outstanding_descriptors == 0,
            "failure during timed wait releases all descriptor reservations");
    }

    void TestBatchWaitLimitValidation() {
        bool rejected = false;
        try {
            lsm::WalManifestWorker worker({ 2, 512 },
                [](const std::vector<lsm::WalBoundaryDescriptor>&) {
                    return lsm::Status::OK();
                }, {}, 2, 5001);
        }
        catch (const std::invalid_argument&) { rejected = true; }
        CHECK(rejected, "worker rejects a batch wait window larger than the 5ms safety bound");
    }

    void TestWorkerDoesNotBatchAcrossGenerations() {
        std::mutex mu;
        std::vector<uint64_t> committed_generations;
        bool invalid_batch_size = false;
        lsm::WalManifestWorker worker({ 4, 2048 },
            [&](const std::vector<lsm::WalBoundaryDescriptor>& batch) {
                std::lock_guard<std::mutex> lock(mu);
                invalid_batch_size = invalid_batch_size || batch.size() != 1;
                if (!batch.empty()) committed_generations.push_back(batch.front().generation);
                return lsm::Status::OK();
            }, {}, 8);

        lsm::WalBoundaryQueue::Reservation old_generation, new_generation;
        CHECK(worker.Reserve(201, 128, &old_generation).ok() &&
            worker.Reserve(202, 128, &new_generation).ok(),
            "reserve descriptors for adjacent WAL generations");
        auto old_token = old_generation.completion();
        auto new_token = new_generation.completion();
        old_generation.Publish(201, 0, 128, 10, 1);
        new_generation.Publish(202, 0, 128, 20, 1);
        CHECK(worker.Start().ok(), "start worker after adjacent generations are ready");
        CHECK(old_token->Wait().ok() && new_token->Wait().ok(),
            "both generations complete independently");
        CHECK(worker.StopAndJoin().ok(), "multi-generation worker drains");
        {
            std::lock_guard<std::mutex> lock(mu);
            CHECK(!invalid_batch_size,
                "generation boundary prevents a cross-generation MANIFEST batch");
            CHECK(committed_generations.size() == 2 &&
                committed_generations[0] == 201 && committed_generations[1] == 202,
                "worker preserves FIFO order while isolating generation commits");
        }
        const auto stats = worker.GetStats();
        CHECK(stats.boundary_completion_batches == 2 &&
            stats.boundary_committed_descriptors == 2 &&
            stats.batched_descriptors == 0 &&
            stats.max_descriptors_per_batch == 1,
            "different generations do not inflate group-commit metrics");
    }
}

int main() {
    TestWorkerCommitsInOrdinalOrderAndDrains();
    TestWorkerRejectsOrdinalReordering();
    TestManifestFailureBroadcastsAndCallsOwner();
    TestStopWaitsForPreexistingReservation();
    TestWorkerBatchesReadyPrefixWithoutWaiting();
    TestWorkerDefaultsToOneDescriptorPerCallback();
    TestWorkerRespectsConfiguredBatchLimit();
    TestWorkerReleasesDrainedGenerationOrdinalState();
    TestBatchWaitCoalescesAlreadyReservedDescriptor();
    TestBatchWaitDoesNotPenalizeSoloDescriptor();
    TestBatchWaitTimeoutCommitsCurrentPrefix();
    TestBatchWaitFailureWakesAllReservations();
    TestBatchWaitLimitValidation();
    TestWorkerDoesNotBatchAcrossGenerations();
    std::printf("WAL manifest worker: %s (%d failures)\n",
        g_failures == 0 ? "PASS" : "FAIL", g_failures);
    return g_failures == 0 ? 0 : 1;
}
