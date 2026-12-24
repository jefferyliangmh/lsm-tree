#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <filesystem>
#include <mutex>
#include <string>
#include <thread>

#include "lsm/wal.h"
#include "lsm/wal_manifest_worker.h"

namespace {
    using namespace std::chrono_literals;

    int g_failures = 0;

#define CHECK(condition, message) do { \
    if (condition) std::printf("[  OK  ] %s\n", message); \
    else { std::printf("[ FAIL ] %s\n", message); ++g_failures; } \
    std::fflush(stdout); \
} while (0)

    struct Gate {
        std::mutex mutex;
        std::condition_variable cv;
        bool entered = false;
        bool released = false;

        void EnterAndWait() {
            std::unique_lock<std::mutex> lock(mutex);
            entered = true;
            cv.notify_all();
            cv.wait(lock, [&] { return released; });
        }

        bool WaitEntered() {
            std::unique_lock<std::mutex> lock(mutex);
            return cv.wait_for(lock, 3s, [&] { return entered; });
        }

        void Release() {
            std::lock_guard<std::mutex> lock(mutex);
            released = true;
            cv.notify_all();
        }
    };

    bool WaitForPublished(const lsm::WalManifestWorker& worker, size_t count) {
        const auto deadline = std::chrono::steady_clock::now() + 3s;
        while (std::chrono::steady_clock::now() < deadline) {
            if (worker.GetStats().published_descriptors >= count) return true;
            std::this_thread::yield();
        }
        return worker.GetStats().published_descriptors >= count;
    }

    bool WaitForReservationWait(const lsm::WalManifestWorker& worker) {
        const auto deadline = std::chrono::steady_clock::now() + 3s;
        while (std::chrono::steady_clock::now() < deadline) {
            if (worker.GetStats().reservation_waits != 0) return true;
            std::this_thread::yield();
        }
        return worker.GetStats().reservation_waits != 0;
    }

    std::string TestWalPath(const char* suffix) {
        const auto stamp = std::chrono::steady_clock::now().time_since_epoch().count();
        return (std::filesystem::temp_directory_path() /
            (std::string("lsm_wal_pipeline_") + suffix + "_" +
                std::to_string(stamp) + ".log")).string();
    }

    lsm::WAL::MetadataCallbacks MakeCallbacks(uint64_t generation,
        lsm::WalManifestWorker* worker) {
        lsm::WAL::MetadataCallbacks callbacks;
        callbacks.generation = generation;
        callbacks.publish_segments = [](uint32_t, uint32_t) {
            return lsm::Status::OK();
        };
        callbacks.durable_boundary = [](uint32_t, uint64_t, uint64_t) {
            return lsm::Status::OK();
        };
        callbacks.reserve_boundary = [worker, generation](
            lsm::WalBoundaryQueue::Reservation* reservation) {
            return worker->Reserve(generation,
                sizeof(lsm::WalBoundaryDescriptor) + sizeof(lsm::WalGroupCompletion) + 64,
                reservation);
        };
        callbacks.wait_generation_drained = [worker](uint64_t id) {
            worker->WaitGenerationDrained(id);
            return worker->GetFailure();
        };
        return callbacks;
    }

    void TestStrictWritersPipelinePastBlockedManifest(bool cas, bool direct_encode) {
        Gate gate;
        std::atomic<int> commits{ 0 };
        lsm::WalManifestWorker worker({ 8, 8192 }, [&](const lsm::WalBoundaryDescriptor&) {
            const int index = commits.fetch_add(1, std::memory_order_relaxed);
            if (index == 0) gate.EnterAndWait();
            return lsm::Status::OK();
        });
        CHECK(worker.Start().ok(), "pipeline worker starts");

        lsm::WAL::Tuning tuning;
        tuning.cas_leader = cas;
        tuning.direct_encode = direct_encode;
        const uint64_t generation = cas ? 703 : (direct_encode ? 702 : 701);
        const std::string path = TestWalPath(cas ? "cas" : (direct_encode ? "direct" : "legacy"));
        lsm::WAL wal(path, true, 1, true, tuning, false,
            MakeCallbacks(generation, &worker));
        CHECK(wal.OpenStatus().ok(), "tracked WAL opens for pipeline test");

        std::atomic<bool> first_returned{ false };
        std::atomic<bool> second_returned{ false };
        lsm::Status first_status;
        lsm::Status second_status;
        std::thread first([&] {
            first_status = wal.Append("pipeline-a", "value-a", lsm::RecordType::kValue);
            first_returned.store(true, std::memory_order_release);
        });
        const bool first_in_manifest = gate.WaitEntered();
        CHECK(first_in_manifest, "first strict group reaches the blocked MANIFEST worker");

        std::thread second([&] {
            second_status = wal.Append("pipeline-b", "value-b", lsm::RecordType::kValue);
            second_returned.store(true, std::memory_order_release);
        });
        const bool second_synced = WaitForPublished(worker, 2) &&
            wal.GetWriteStats().sync_calls >= 2;
        CHECK(second_synced,
            "second WAL group appends, Syncs, and publishes while first MANIFEST commit is blocked");
        CHECK(!first_returned.load(std::memory_order_acquire) &&
            !second_returned.load(std::memory_order_acquire),
            "strict writers do not return success before their durable boundary commits");

        gate.Release();
        first.join();
        second.join();
        CHECK(first_status.ok() && second_status.ok(),
            "both strict writers succeed after the worker commits both boundaries");
        CHECK(wal.StopAndSync().ok(), "WAL StopAndSync waits for the generation boundary fence");
        CHECK(worker.StopAndJoin().ok(), "worker drains final Sync descriptor and stops cleanly");
        std::filesystem::remove(path);
    }

    void TestCasAppendBatchCollectsEveryPhysicalGroupToken() {
        Gate gate;
        std::atomic<int> commits{ 0 };
        lsm::WalManifestWorker worker({ 8, 256 * 1024 }, [&](const lsm::WalBoundaryDescriptor&) {
            if (commits.fetch_add(1, std::memory_order_relaxed) == 0)
                gate.EnterAndWait();
            return lsm::Status::OK();
        });
        CHECK(worker.Start().ok(), "CAS batch worker starts");
        lsm::WAL::Tuning tuning;
        tuning.cas_leader = true;
        tuning.cas_batch_us = 0;
        const auto path = TestWalPath("cas-multigroup");
        lsm::WAL wal(path, true, 1, true, tuning, false,
            MakeCallbacks(706, &worker));
        CHECK(wal.OpenStatus().ok(), "CAS multi-group WAL opens");

        std::vector<lsm::WriteBatch::Entry> entries;
        entries.reserve(3);
        const std::string payload(40 * 1024, 'x');
        entries.push_back({ lsm::RecordType::kValue, "large-a", payload });
        entries.push_back({ lsm::RecordType::kValue, "large-b", payload });
        entries.push_back({ lsm::RecordType::kValue, "large-c", payload });

        std::atomic<bool> returned{ false };
        lsm::Status status;
        std::thread writer([&] {
            status = wal.AppendBatch(entries, nullptr, true);
            returned.store(true, std::memory_order_release);
        });
        const bool blocked = gate.WaitEntered();
        CHECK(blocked, "first physical group reaches the blocked MANIFEST worker");
        const bool all_groups_synced = WaitForPublished(worker, 3) &&
            wal.GetWriteStats().sync_calls >= 3;
        CHECK(all_groups_synced,
            "one CAS AppendBatch publishes a distinct token for every physical WAL group");
        CHECK(!returned.load(std::memory_order_acquire),
            "CAS AppendBatch waits for all physical group boundaries, not only its first group");
        gate.Release();
        writer.join();
        CHECK(status.ok(), "CAS AppendBatch returns after every group boundary commits");
        CHECK(wal.StopAndSync().ok(), "CAS multi-group WAL drains its generation fence");
        CHECK(worker.StopAndJoin().ok(), "CAS multi-group worker stops cleanly");
        std::filesystem::remove(path);
    }

    void TestReservationBackpressurePrecedesSecondSync() {
        Gate gate;
        lsm::WalManifestWorker worker({ 1, 1024 }, [&](const lsm::WalBoundaryDescriptor&) {
            static std::atomic<int> calls{ 0 };
            if (calls.fetch_add(1, std::memory_order_relaxed) == 0) gate.EnterAndWait();
            return lsm::Status::OK();
        });
        CHECK(worker.Start().ok(), "single-slot worker starts");
        lsm::WAL::Tuning tuning;
        const auto path = TestWalPath("backpressure");
        lsm::WAL wal(path, true, 1, true, tuning, false,
            MakeCallbacks(704, &worker));
        CHECK(wal.OpenStatus().ok(), "backpressure WAL opens");

        lsm::Status first_status;
        lsm::Status second_status;
        std::atomic<bool> second_returned{ false };
        std::thread first([&] {
            first_status = wal.Append("bp-a", "value-a", lsm::RecordType::kValue);
        });
        const bool first_blocked = gate.WaitEntered();
        CHECK(first_blocked, "first descriptor occupies the only outstanding queue slot");

        std::thread second([&] {
            second_status = wal.Append("bp-b", "value-b", lsm::RecordType::kValue);
            second_returned.store(true, std::memory_order_release);
        });
        const bool waited = WaitForReservationWait(worker);
        CHECK(waited, "second group waits for descriptor capacity before WAL Sync");
        CHECK(wal.GetWriteStats().sync_calls == 1 &&
            !second_returned.load(std::memory_order_acquire),
            "full queue applies pre-Sync backpressure without losing the descriptor");

        gate.Release();
        first.join();
        second.join();
        CHECK(first_status.ok() && second_status.ok(),
            "reservation waiter resumes after the prior boundary releases capacity");
        CHECK(wal.StopAndSync().ok(), "backpressure WAL drains its final boundary");
        CHECK(worker.StopAndJoin().ok(), "backpressure worker stops after all outstanding work");
        std::filesystem::remove(path);
    }

    void TestWorkerFailureReachesStrictWriters() {
        Gate gate;
        lsm::WalManifestWorker worker({ 8, 8192 }, [&](const lsm::WalBoundaryDescriptor&) {
            gate.EnterAndWait();
            return lsm::Status::IOError("injected MANIFEST Sync failure");
        });
        CHECK(worker.Start().ok(), "failure-path worker starts");
        lsm::WAL::Tuning tuning;
        tuning.cas_leader = true;
        const auto path = TestWalPath("failure");
        lsm::WAL wal(path, true, 1, true, tuning, false,
            MakeCallbacks(705, &worker));
        CHECK(wal.OpenStatus().ok(), "failure-path CAS WAL opens");

        lsm::Status first_status;
        lsm::Status second_status;
        std::thread first([&] {
            first_status = wal.Append("fail-a", "value-a", lsm::RecordType::kValue);
        });
        const bool first_blocked = gate.WaitEntered();
        CHECK(first_blocked, "first CAS group reaches injected MANIFEST failure gate");
        std::thread second([&] {
            second_status = wal.Append("fail-b", "value-b", lsm::RecordType::kValue);
        });
        CHECK(WaitForPublished(worker, 2),
            "second CAS group Syncs while first MANIFEST operation remains blocked");
        gate.Release();
        first.join();
        second.join();
        CHECK(!first_status.ok() && !second_status.ok(),
            "worker failure wakes every uncommitted strict CAS writer with an error");
        CHECK(!worker.GetFailure().ok() && !wal.StopAndSync().ok(),
            "MANIFEST uncertain state remains sticky through WAL shutdown");
        (void)worker.StopAndJoin();
        std::filesystem::remove(path);
    }
}

int main() {
    TestStrictWritersPipelinePastBlockedManifest(false, false);
    TestStrictWritersPipelinePastBlockedManifest(false, true);
    TestStrictWritersPipelinePastBlockedManifest(true, false);
    TestCasAppendBatchCollectsEveryPhysicalGroupToken();
    TestReservationBackpressurePrecedesSecondSync();
    TestWorkerFailureReachesStrictWriters();
    std::printf("WAL strict durability pipeline: %s (%d failures)\n",
        g_failures == 0 ? "PASS" : "FAIL", g_failures);
    return g_failures == 0 ? 0 : 1;
}
