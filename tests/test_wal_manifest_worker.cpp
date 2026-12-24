#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <mutex>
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
        lsm::WalManifestWorker worker({ 8, 4096 }, [&](const lsm::WalBoundaryDescriptor& d) {
            std::lock_guard<std::mutex> lock(mu);
            committed.push_back(d.ordinal);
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
        lsm::WalManifestWorker worker({ 4, 1024 }, [&](const lsm::WalBoundaryDescriptor&) {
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
        lsm::WalManifestWorker worker({ 4, 1024 }, [](const lsm::WalBoundaryDescriptor&) {
            return lsm::Status::IOError("injected MANIFEST Sync failure");
        }, [&](const lsm::Status& error) {
            if (!error.ok()) failure_callbacks.fetch_add(1, std::memory_order_relaxed);
        });
        CHECK(worker.Start().ok(), "start worker for MANIFEST failure path");
        lsm::WalBoundaryQueue::Reservation first, second;
        CHECK(worker.Reserve(100, &first).ok() && worker.Reserve(100, &second).ok(),
            "reserve current and queued strict groups");
        auto first_token = first.completion();
        auto second_token = second.completion();
        first.Publish(101, 0, 100, 10, 1);
        second.Publish(101, 0, 200, 20, 2);
        const auto first_result = first_token->Wait();
        const auto second_result = second_token->Wait();
        CHECK(!first_result.ok() && !second_result.ok(),
            "MANIFEST commit failure wakes current and queued strict waiters");
        CHECK(first_token->state() == lsm::WalGroupCompletionState::kFailedUncertain &&
            second_token->state() == lsm::WalGroupCompletionState::kFailedUncertain,
            "MANIFEST failure never misreports WAL-synced data as definitely absent");
        CHECK(failure_callbacks.load(std::memory_order_relaxed) == 1,
            "DB owner receives one worker failure notification");
        CHECK(!worker.StopAndJoin().ok(), "worker shutdown propagates its sticky failure");
    }

    void TestStopWaitsForPreexistingReservation() {
        std::mutex mu;
        std::condition_variable cv;
        bool stop_entered = false;
        lsm::WalManifestWorker worker({ 2, 512 }, [&](const lsm::WalBoundaryDescriptor&) {
            std::lock_guard<std::mutex> lock(mu);
            stop_entered = true;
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
}

int main() {
    TestWorkerCommitsInOrdinalOrderAndDrains();
    TestWorkerRejectsOrdinalReordering();
    TestManifestFailureBroadcastsAndCallsOwner();
    TestStopWaitsForPreexistingReservation();
    std::printf("WAL manifest worker: %s (%d failures)\n",
        g_failures == 0 ? "PASS" : "FAIL", g_failures);
    return g_failures == 0 ? 0 : 1;
}
