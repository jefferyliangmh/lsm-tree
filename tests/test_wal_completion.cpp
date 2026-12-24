// ============================================================================
// 文件：test_wal_completion.cpp
// 模块：WAL Commit 严格持久化流水线基础协议
// 职责：独立验证共享 completion token、Sync 前 RAII reservation、数量/字节双上界、
//       Sync 后无分配发布、队列关闭/失败广播及 outstanding 生命周期。
// 说明：本测试不接管真实 WAL callback；通过后才允许将协议接入 Legacy/CAS/后台 Sync。
// ============================================================================
#include <atomic>
#include <cstdio>
#include <thread>
#include <vector>

#include "lsm/wal_completion.h"

namespace {
    int g_failures = 0;

#define CHECK(condition, message) do { \
    if (condition) std::printf("[  OK  ] %s\n", message); \
    else { std::printf("[ FAIL ] %s\n", message); ++g_failures; } \
    std::fflush(stdout); \
} while (0)

    void TestCompletionStateMachineAndMultipleWaiters() {
        auto completion = std::make_shared<lsm::WalGroupCompletion>();
        CHECK(completion->state() == lsm::WalGroupCompletionState::kReserved,
            "completion starts in Reserved");
        CHECK(!completion->MarkBoundaryCommitted(),
            "boundary cannot commit before WAL Sync");
        CHECK(completion->MarkWalSynced(), "Reserved transitions to WalSynced");
        CHECK(!completion->FailBeforeSync(lsm::Status::IOError()),
            "WAL-synced token cannot be downgraded to FailedBeforeSync");

        constexpr int kWaiters = 8;
        std::atomic<int> entered{ 0 };
        std::atomic<int> successful{ 0 };
        std::vector<std::thread> waiters;
        waiters.reserve(kWaiters);
        for (int i = 0; i < kWaiters; ++i) {
            waiters.emplace_back([&] {
                entered.fetch_add(1, std::memory_order_release);
                if (completion->Wait().ok())
                    successful.fetch_add(1, std::memory_order_relaxed);
            });
        }
        while (entered.load(std::memory_order_acquire) != kWaiters)
            std::this_thread::yield();
        CHECK(completion->MarkBoundaryCommitted(),
            "WalSynced transitions to BoundaryCommitted");
        for (auto& waiter : waiters) waiter.join();
        CHECK(successful.load(std::memory_order_relaxed) == kWaiters,
            "all waiters observe the same successful terminal result");
        CHECK(!completion->FailUncertain(lsm::Status::IOError()),
            "terminal completion cannot be overwritten by later failure");
    }

    void TestReservationBoundsAndCancel() {
        lsm::WalBoundaryQueue queue({ 1, 128 });
        lsm::WalBoundaryQueue::Reservation first;
        CHECK(queue.Reserve(128, &first).ok(), "first reservation consumes the full descriptor budget");

        std::atomic<bool> second_done{ false };
        std::atomic<bool> second_ok{ false };
        std::thread second([&] {
            lsm::WalBoundaryQueue::Reservation reservation;
            const auto status = queue.Reserve(64, &reservation);
            second_ok.store(status.ok(), std::memory_order_release);
            second_done.store(true, std::memory_order_release);
            if (status.ok()) reservation.Cancel();
        });
        while (queue.GetStats().reservation_waits == 0)
            std::this_thread::yield();
        CHECK(!second_done.load(std::memory_order_acquire),
            "capacity pressure blocks before WAL Sync rather than exceeding the bound");
        CHECK(queue.GetStats().outstanding_descriptors == 1 &&
            queue.GetStats().outstanding_bytes == 128,
            "outstanding count and byte budget include reserved descriptors");

        const auto first_token = first.completion();
        first.Cancel(lsm::Status::IOError("cancelled before Sync"));
        second.join();
        CHECK(second_done.load(std::memory_order_acquire) &&
            second_ok.load(std::memory_order_acquire),
            "cancelling a reservation wakes a blocked reserver");
        CHECK(first_token->state() == lsm::WalGroupCompletionState::kFailedBeforeSync,
            "RAII cancellation produces FailedBeforeSync");
        queue.WaitDrained();
        const auto stats = queue.GetStats();
        CHECK(stats.outstanding_descriptors == 0 && stats.outstanding_bytes == 0,
            "cancel releases descriptor and byte accounting exactly once");
        CHECK(stats.peak_outstanding_descriptors == 1 &&
            stats.peak_outstanding_bytes == 128,
            "peak counters report the configured resource envelope");
        lsm::WalBoundaryQueue::Reservation oversized;
        CHECK(!queue.Reserve(129, &oversized).ok(),
            "a single descriptor larger than the total byte budget is rejected immediately");
    }

    void TestReservationAllocationFailureRollsBack() {
        lsm::WalBoundaryQueue queue({ 2, 256 });
        queue.FailNextTokenAllocationForTesting();
        lsm::WalBoundaryQueue::Reservation failed;
        CHECK(!queue.Reserve(128, &failed).ok(),
            "injected completion-token allocation failure is returned before WAL Sync");
        const auto after_failure = queue.GetStats();
        CHECK(after_failure.outstanding_descriptors == 0 &&
            after_failure.outstanding_bytes == 0 &&
            after_failure.reserved_descriptors == 0,
            "allocation failure rolls back descriptor count and byte reservation");
        lsm::WalBoundaryQueue::Reservation retry;
        CHECK(queue.Reserve(128, &retry).ok(),
            "a failed allocation does not poison later reservations");
        retry.Cancel();
        queue.WaitDrained();
    }

    void TestPublishAndSuccessfulCompletion() {
        lsm::WalBoundaryQueue queue({ 4, 1024 });
        lsm::WalBoundaryQueue::Reservation reservation;
        CHECK(queue.Reserve(128, &reservation).ok(), "reserve descriptor before Sync");
        auto completion = reservation.completion();
        reservation.Publish(7, 3, 8192, 9001, 17);
        CHECK(completion->state() == lsm::WalGroupCompletionState::kWalSynced,
            "publishing a successfully synced group exposes WalSynced");
        CHECK(queue.GetStats().queued_descriptors == 1 &&
            queue.GetStats().outstanding_descriptors == 1,
            "published descriptor remains outstanding until MANIFEST completion");

        lsm::WalBoundaryDescriptor descriptor;
        CHECK(queue.WaitPop(&descriptor), "worker dequeues a published descriptor");
        CHECK(descriptor.generation == 7 && descriptor.segment == 3 &&
            descriptor.durable_size == 8192 && descriptor.last_sequence == 9001 &&
            descriptor.ordinal == 17,
            "descriptor captures immutable generation/segment/size/sequence/ordinal");
        CHECK(queue.GetStats().in_flight_descriptors == 1 &&
            queue.GetStats().outstanding_descriptors == 1,
            "dequeue does not release outstanding capacity");
        queue.Complete(std::move(descriptor), lsm::Status::OK());
        CHECK(completion->Wait().ok() &&
            completion->state() == lsm::WalGroupCompletionState::kBoundaryCommitted,
            "successful MANIFEST completion wakes the strict caller");
        queue.WaitDrained();
        const auto stats = queue.GetStats();
        CHECK(stats.outstanding_descriptors == 0 && stats.outstanding_bytes == 0,
            "successful completion releases all reserved resources");
        CHECK(stats.published_descriptors == 1 && stats.completed_descriptors == 1,
            "queue counters distinguish publication from durable completion");
        queue.Close();
        CHECK(!queue.WaitPop(&descriptor), "closed and drained queue terminates worker pop");
    }

    void TestWorkerFailureBroadcastAndPostSyncPublish() {
        lsm::WalBoundaryQueue queue({ 4, 1024 });
        lsm::WalBoundaryQueue::Reservation r1, r2, r3;
        CHECK(queue.Reserve(100, &r1).ok() && queue.Reserve(100, &r2).ok() &&
            queue.Reserve(100, &r3).ok(), "reserve two published groups and one in-progress group");
        auto t1 = r1.completion();
        auto t2 = r2.completion();
        auto t3 = r3.completion();
        r1.Publish(1, 0, 100, 10, 1);
        r2.Publish(1, 0, 200, 20, 2);
        lsm::WalBoundaryDescriptor active;
        CHECK(queue.WaitPop(&active), "worker takes the first group in-flight");

        std::atomic<int> failed_waiters{ 0 };
        std::vector<std::thread> waiters;
        for (const auto& token : { t1, t2 }) {
            waiters.emplace_back([&, token] {
                if (!token->Wait().ok()) failed_waiters.fetch_add(1, std::memory_order_relaxed);
            });
        }
        queue.FailAll(lsm::Status::IOError("injected MANIFEST Sync failure"));
        for (auto& waiter : waiters) waiter.join();
        CHECK(failed_waiters.load(std::memory_order_relaxed) == 2,
            "worker failure wakes both in-flight and queued strict waiters");
        CHECK(t1->state() == lsm::WalGroupCompletionState::kFailedUncertain &&
            t2->state() == lsm::WalGroupCompletionState::kFailedUncertain,
            "already WAL-synced groups fail as uncertain, never as not-written");

        // r3 在 FailAll 时仍 Reserved，不能被误判为 Sync 前失败；Sync 完成后的发布
        // 会消费 reservation，并以 FailedUncertain 结束，不会丢失一个静默等待者。
        CHECK(t3->state() == lsm::WalGroupCompletionState::kReserved,
            "failure broadcast preserves a reservation whose Sync result is not known yet");
        r3.Publish(1, 0, 300, 30, 3);
        CHECK(t3->state() == lsm::WalGroupCompletionState::kFailedUncertain,
            "post-Sync publication into a failed worker ends as uncertain without queue loss");
        CHECK(!queue.WaitPop(&active), "failed queue rejects further worker dispatch");
        queue.WaitDrained();
        CHECK(queue.GetStats().outstanding_descriptors == 0 &&
            queue.GetStats().outstanding_bytes == 0,
            "failure path releases queued, in-flight and late-published reservations");
    }

    void TestInvalidCompletionStateFailsClosed() {
        lsm::WalBoundaryQueue queue({ 3, 768 });
        lsm::WalBoundaryQueue::Reservation r1, r2;
        CHECK(queue.Reserve(128, &r1).ok() && queue.Reserve(128, &r2).ok(),
            "reserve descriptors for completion-state invariant failure");
        auto t1 = r1.completion();
        auto t2 = r2.completion();
        r1.Publish(4, 1, 100, 10, 1);
        r2.Publish(4, 1, 200, 20, 2);
        lsm::WalBoundaryDescriptor descriptor;
        CHECK(queue.WaitPop(&descriptor), "dequeue descriptor before invariant injection");
        CHECK(t1->FailUncertain(lsm::Status::Corruption("injected token state mismatch")),
            "inject an impossible terminal state before worker completion");
        queue.Complete(std::move(descriptor), lsm::Status::OK());
        CHECK(queue.GetStats().failed &&
            t2->state() == lsm::WalGroupCompletionState::kFailedUncertain,
            "completion protocol violation makes the entire queue sticky fail-closed");
        CHECK(!queue.WaitPop(&descriptor), "worker cannot continue after completion-state corruption");
        queue.WaitDrained();
        CHECK(queue.GetStats().outstanding_descriptors == 0,
            "fail-closed invariant path releases all descriptor accounting");
    }

    void TestCloseAllowsExistingReservationsToDrain() {
        lsm::WalBoundaryQueue queue({ 2, 512 });
        lsm::WalBoundaryQueue::Reservation reservation;
        CHECK(queue.Reserve(100, &reservation).ok(), "reserve before graceful close");
        auto completion = reservation.completion();
        queue.Close();
        lsm::WalBoundaryQueue::Reservation rejected;
        CHECK(!queue.Reserve(100, &rejected).ok(), "graceful close rejects new reservations");

        std::atomic<bool> worker_done{ false };
        std::thread worker([&] {
            lsm::WalBoundaryDescriptor descriptor;
            if (queue.WaitPop(&descriptor))
                queue.Complete(std::move(descriptor), lsm::Status::OK());
            lsm::WalBoundaryDescriptor unused;
            CHECK(!queue.WaitPop(&unused), "worker exits only after all pre-close reservations publish");
            worker_done.store(true, std::memory_order_release);
        });
        reservation.Publish(2, 1, 4096, 22, 4);
        worker.join();
        CHECK(worker_done.load(std::memory_order_acquire) && completion->Wait().ok(),
            "pre-close reservation can publish and complete after admission closes");
        queue.WaitDrained();
    }


    void TestGenerationOutstandingFenceIncludesReservedAndInflight() {
        lsm::WalBoundaryQueue queue({ 4, 1024 });
        lsm::WalBoundaryQueue::Reservation reservation;
        CHECK(queue.Reserve(707, 128, &reservation).ok(),
            "generation fence accounts a descriptor before WAL Sync");
        std::atomic<bool> drained{ false };
        std::thread waiter([&] {
            queue.WaitGenerationDrained(707);
            drained.store(true, std::memory_order_release);
        });
        while (queue.GetStats().reserved_descriptors == 0) std::this_thread::yield();
        CHECK(!drained.load(std::memory_order_acquire),
            "generation fence does not ignore a pre-Sync reservation");
        auto token = reservation.completion();
        reservation.Publish(707, 0, 128, 10, 1);
        lsm::WalBoundaryDescriptor descriptor;
        CHECK(queue.WaitPop(&descriptor), "generation descriptor enters worker in-flight state");
        CHECK(!drained.load(std::memory_order_acquire),
            "generation fence continues counting worker in-flight descriptors");
        queue.Complete(std::move(descriptor), lsm::Status::OK());
        waiter.join();
        CHECK(token->Wait().ok() && drained.load(std::memory_order_acquire),
            "generation fence opens only after durable completion releases its descriptor");
        queue.Close();
    }

    void TestTimedWaitEndsWhenSameGenerationFollowerCancels() {
        lsm::WalBoundaryQueue queue({ 4, 1024 });
        lsm::WalBoundaryQueue::Reservation first, follower;
        CHECK(queue.Reserve(708, 128, &first).ok() &&
            queue.Reserve(708, 128, &follower).ok(),
            "reserve a current descriptor and a same-generation follower");
        auto first_token = first.completion();
        first.Publish(708, 0, 128, 10, 1);

        lsm::WalBoundaryDescriptor current;
        CHECK(queue.WaitPop(&current), "move the first descriptor into the in-flight batch");

        std::atomic<bool> wait_returned{ false };
        std::atomic<bool> wait_popped_descriptor{ false };
        std::thread waiter([&] {
            lsm::WalBoundaryDescriptor next;
            const bool popped = queue.WaitPopUntil(
                std::chrono::steady_clock::now() + std::chrono::seconds(2),
                708, 1, &next);
            wait_popped_descriptor.store(popped, std::memory_order_release);
            wait_returned.store(true, std::memory_order_release);
        });
        const auto wait_deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(1);
        while (queue.GetStats().timed_wait_calls == 0 &&
            std::chrono::steady_clock::now() < wait_deadline)
            std::this_thread::yield();
        CHECK(queue.GetStats().timed_wait_calls == 1,
            "timed collection wait observes the outstanding same-generation follower");

        follower.Cancel(lsm::Status::IOError("injected pre-Sync follower cancellation"));
        waiter.join();
        CHECK(wait_returned.load(std::memory_order_acquire) &&
            !wait_popped_descriptor.load(std::memory_order_acquire),
            "timed wait returns immediately when the only follower cancels before Sync");
        CHECK(queue.GetStats().timed_wait_timeouts == 0,
            "follower cancellation is distinguished from exhausting the batch deadline");

        queue.Complete(std::move(current), lsm::Status::OK());
        CHECK(first_token->Wait().ok(),
            "cancelling the follower does not affect the current in-flight descriptor");
        queue.Close();
        queue.WaitDrained();
        CHECK(queue.GetStats().outstanding_descriptors == 0,
            "early wait cancellation leaves no outstanding queue accounting");
    }

    void TestConcurrentProducersSingleConsumer() {
        constexpr int kProducers = 4;
        constexpr int kPerProducer = 300;
        constexpr int kTotal = kProducers * kPerProducer;
        lsm::WalBoundaryQueue queue({ 16, 16 * 128 });
        std::atomic<bool> start{ false };
        std::atomic<int> produced{ 0 };
        std::atomic<int> consumed{ 0 };
        std::atomic<int> completion_errors{ 0 };

        std::thread consumer([&] {
            while (consumed.load(std::memory_order_acquire) < kTotal) {
                lsm::WalBoundaryDescriptor descriptor;
                if (!queue.WaitPop(&descriptor)) break;
                queue.Complete(std::move(descriptor), lsm::Status::OK());
                consumed.fetch_add(1, std::memory_order_release);
            }
        });

        std::vector<std::thread> producers;
        producers.reserve(kProducers);
        for (int producer = 0; producer < kProducers; ++producer) {
            producers.emplace_back([&, producer] {
                while (!start.load(std::memory_order_acquire)) std::this_thread::yield();
                for (int i = 0; i < kPerProducer; ++i) {
                    lsm::WalBoundaryQueue::Reservation reservation;
                    if (!queue.Reserve(128, &reservation).ok()) {
                        completion_errors.fetch_add(1, std::memory_order_relaxed);
                        return;
                    }
                    auto completion = reservation.completion();
                    reservation.Publish(10 + producer, 2,
                        static_cast<uint64_t>(i + 1) * 128,
                        static_cast<uint64_t>(producer) * kPerProducer + i + 1,
                        static_cast<uint64_t>(producer) * kPerProducer + i + 1);
                    if (!completion->Wait().ok())
                        completion_errors.fetch_add(1, std::memory_order_relaxed);
                    produced.fetch_add(1, std::memory_order_release);
                }
            });
        }
        start.store(true, std::memory_order_release);
        for (auto& producer : producers) producer.join();
        queue.Close();
        consumer.join();
        queue.WaitDrained();
        const auto stats = queue.GetStats();
        CHECK(produced.load(std::memory_order_acquire) == kTotal &&
            consumed.load(std::memory_order_acquire) == kTotal,
            "concurrent producers publish every descriptor exactly once");
        CHECK(completion_errors.load(std::memory_order_relaxed) == 0,
            "all concurrent group tokens complete successfully");
        CHECK(stats.peak_outstanding_descriptors <= 16 &&
            stats.peak_outstanding_bytes <= 16 * 128,
            "concurrent workload never exceeds quantity or byte bound");
        CHECK(stats.completed_descriptors == kTotal &&
            stats.outstanding_descriptors == 0 && stats.outstanding_bytes == 0,
            "all concurrent descriptors reach terminal completion without accounting leaks");
    }
} // namespace

int main() {
    TestCompletionStateMachineAndMultipleWaiters();
    TestReservationBoundsAndCancel();
    TestReservationAllocationFailureRollsBack();
    TestPublishAndSuccessfulCompletion();
    TestWorkerFailureBroadcastAndPostSyncPublish();
    TestInvalidCompletionStateFailsClosed();
    TestCloseAllowsExistingReservationsToDrain();
    TestGenerationOutstandingFenceIncludesReservedAndInflight();
    TestTimedWaitEndsWhenSameGenerationFollowerCancels();
    TestConcurrentProducersSingleConsumer();
    std::printf("\nWAL completion protocol: %s (%d failures)\n",
        g_failures == 0 ? "PASS" : "FAIL", g_failures);
    return g_failures == 0 ? 0 : 1;
}
