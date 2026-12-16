// ============================================================================
// 文件: tests/test_mpsc_queue.cpp
// 模块: MPSC 无锁队列单元测试
// 职责: 验证 MpscQueue 的正确性——单生产者顺序、多生产者并发无丢失、
//   批量 drain 一次取整段、生产者持续入队 + 消费者持续 drain 的压力场景。
// ============================================================================
#include <atomic>
#include <cstdio>
#include <thread>
#include <vector>

#include "lsm/mpsc_queue.h"
#include "port/atomic128.h"
#include "lsm/util/rcu.h"

static int g_failures = 0;
#define CHECK(c, what) do { \
    if (c) std::printf("[  OK  ] %s\n", what); \
    else { std::printf("[ FAIL ] %s\n", what); ++g_failures; } \
    std::fflush(stdout); \
} while (0)

struct RcuLifecycleView {
    mutable std::atomic<int> refs{ 0 };
    void Ref() const noexcept { refs.fetch_add(1, std::memory_order_acq_rel); }
    bool Unref() const noexcept {
        return refs.fetch_sub(1, std::memory_order_acq_rel) == 1;
    }
    int RefCount() const noexcept { return refs.load(std::memory_order_acquire); }
};

int main() {
    // Intel SDM and AMD APM both document aligned 16-byte atomic loads/stores
    // for AVX-capable processors; unknown vendors remain on the mutex fallback.
    constexpr uint32_t kCx16Avx = (1u << 13) | (1u << 28);
    CHECK(lsm::port::SupportsKnownVendorAvxAtomic128LoadStore(
        0x756e6547u, 0x49656e69u, 0x6c65746eu, kCx16Avx),
        "Intel CX16+AVX enables atomic 128-bit load/store");
    CHECK(lsm::port::SupportsKnownVendorAvxAtomic128LoadStore(
        0x68747541u, 0x69746e65u, 0x444d4163u, kCx16Avx),
        "AMD CX16+AVX uses its documented 128-bit load/store atomicity");
    CHECK(!lsm::port::SupportsKnownVendorAvxAtomic128LoadStore(
        0, 0, 0, kCx16Avx),
        "unknown CPU vendors use the mutex fallback");
    CHECK(!lsm::port::SupportsKnownVendorAvxAtomic128LoadStore(
        0x756e6547u, 0x49656e69u, 0x6c65746eu, 1u << 13),
        "Intel without AVX uses the mutex fallback");

    // A long-lived worker thread may open/close many DBs. Its TLS registration
    // must not keep each destroyed RCU Domain and its hazard-slot vector alive.
    {
        using Manager = lsm::util::RcuManager<RcuLifecycleView>;
        const size_t before = Manager::LiveDomainsForTesting();
        for (int i = 0; i < 128; ++i) {
            Manager manager;
            RcuLifecycleView* view = manager.GetReadView();
            view->Unref();
        }
        CHECK(Manager::LiveDomainsForTesting() == before,
            "RCU TLS registrations do not retain destroyed hazard domains");
    }

    // 测试 1：单生产者，drain 顺序正确.
    {
        lsm::MpscQueue<int> q;
        const int kN = 1000;
        std::vector<lsm::MpscQueue<int>::Node*> nodes(kN);
        for (int i = 0; i < kN; ++i) {
            nodes[i] = new lsm::MpscQueue<int>::Node(i);
            q.Push(nodes[i]);
        }
        auto [first, last] = q.DrainAll();
        int count = 0;
        for (auto* n = first; ; ) {
            if (n->value != count) { std::printf("[ FAIL ] 顺序错误\n"); ++g_failures; break; }
            ++count;
            auto* next = n->next.load();
            if (n == last) break;   // 保留 last 作为新 head，由测试在 drain 完成后释放
            delete n;
            n = next;
        }
        CHECK(count == kN, "单生产者 drain 顺序 + 总数正确");
        delete last;
    }

    // 测试 2：多生产者并发入队（8 线程 × 5 万），无丢失无重复。
    {
        lsm::MpscQueue<int> q;
        const int kThreads = 8;
        const int kPerThread = 50000;
        std::atomic<bool> start{ false };
        std::vector<std::thread> threads;
        for (int t = 0; t < kThreads; ++t) {
            threads.emplace_back([&, t] {
                while (!start.load(std::memory_order_acquire)) {}
                for (int i = 0; i < kPerThread; ++i)
                    q.Push(new lsm::MpscQueue<int>::Node(t * kPerThread + i));
            });
        }
        start.store(true, std::memory_order_release);
        for (auto& th : threads) th.join();

        std::vector<char> seen(static_cast<size_t>(kThreads) * kPerThread, 0);
        int total = 0;
        lsm::MpscQueue<int>::Node* retained_head = nullptr;
        for (;;) {
            auto [first, last] = q.DrainAll();
            if (first == nullptr) break;
            if (retained_head) delete retained_head; // head 已前移，旧哨兵可释放
            for (auto* n = first; ; ) {
                if (n->value >= 0 && n->value < kThreads * kPerThread)
                    seen[static_cast<size_t>(n->value)] = 1;
                ++total;
                auto* next = n->next.load();
                if (n == last) break;   // last 成为新 head，由测试在下一次 drain 后释放
                delete n;
                n = next;
            }
            retained_head = last;
        }
        CHECK(total == kThreads * kPerThread, "多生产者并发总数正确");
        bool all_seen = true;
        for (char s : seen) if (!s) { all_seen = false; break; }
        CHECK(all_seen, "多生产者并发无丢失");
        delete retained_head;
    }

    // 测试 3：生产者持续入队 + 消费者持续 drain（压力）。
    {
        lsm::MpscQueue<int> q;
        const int kProducers = 4;
        const int kPerProducer = 100000;
        std::atomic<bool> start{ false };
        std::atomic<long> produced{ 0 };
        std::vector<std::thread> producers;
        for (int t = 0; t < kProducers; ++t) {
            producers.emplace_back([&, t] {
                while (!start.load(std::memory_order_acquire)) {}
                for (int i = 0; i < kPerProducer; ++i) {
                    q.Push(new lsm::MpscQueue<int>::Node(t * kPerProducer + i));
                    produced.fetch_add(1, std::memory_order_relaxed);
                }
            });
        }
        start.store(true, std::memory_order_release);

        long consumed = 0;
        lsm::MpscQueue<int>::Node* retained_head = nullptr;
        // 消费者边生产边消费，直到所有节点被取走。
        while (consumed < static_cast<long>(kProducers) * kPerProducer) {
            auto [first, last] = q.DrainAll();
            if (first == nullptr) {
                if (produced.load(std::memory_order_relaxed) >=
                    static_cast<long>(kProducers) * kPerProducer) {
                    // 生产者已全部入队，但队列可能还有残留，再 drain 一次。
                    auto [f2, l2] = q.DrainAll();
                    if (f2 == nullptr) break;
                    first = f2; last = l2;
                } else {
                    std::this_thread::yield();
                    continue;
                }
            }
            if (retained_head) delete retained_head;
            for (auto* n = first; ; ) {
                auto* saved = n;
                ++consumed;
                if (n == last) break;   // last 成为新 head，由测试在下一次 drain 后释放
                n = n->next.load();
                delete saved;
            }
            retained_head = last;
        }
        for (auto& th : producers) th.join();
        CHECK(consumed == static_cast<long>(kProducers) * kPerProducer,
            "边生产边消费无丢失");
        delete retained_head;
    }

    // 测试 4（WR-D5 回归）：SetBaseSeq 后入队序号从 base+1 连续分配，
    // drain 链完整；反复重设基线（WAL 轮转场景）不破坏队列。
    // 契约: SetBaseSeq 仅无写者时调用；本测试全程单线程即满足。
    {
        using Q = lsm::MpscQueue<int>;
        Q q;
        bool seq_ok = true;
        bool chain_ok = true;
        uint64_t base = 0;
        Q::Node* retained_head = nullptr;   // 上一轮 drain 留下的 head（队列持有）
        for (int round = 0; round < 3; ++round) {
            // 重设基线前队列必须已排空（无写者契约）。此时 head_/tail_ 仍指向
            // 上一轮 last（仍存活），不得提前释放——它还是下一次入队的前驱。
            if (round > 0) {
                auto [f0, l0] = q.DrainAll();
                if (f0 != nullptr || l0 != retained_head) chain_ok = false;
            }
            base += 1000;
            q.SetBaseSeq(base);
            if (q.Seq() != base) seq_ok = false;
            const int kN = 64;
            for (int i = 0; i < kN; ++i) {
                Q::Node* node = new Q::Node(i);
                Q::BatchTicket t = q.PushReserve(node);
                if (t.first != base + 1 + static_cast<uint64_t>(i)) seq_ok = false;
                q.Link(t.prev, node);
            }
            auto [first, last] = q.DrainAll();
            int count = 0;
            for (Q::Node* n = first; n != nullptr; ) {
                if (n->value != count) chain_ok = false;
                ++count;
                Q::Node* next = n->next.load();
                if (n == last) break;   // last 成为新 head，由队列持有
                delete n;
                n = next;
            }
            if (count != kN) chain_ok = false;
            // head_ 已前移到本轮 last，旧 head 不再被 head_/tail_ 引用，
            // 也不会再作为入队前驱——此时释放才安全（与测试 2 同款协议）。
            if (retained_head) delete retained_head;
            retained_head = last;
        }
        delete retained_head;   // 末轮 head；初始哨兵由队列析构释放
        CHECK(seq_ok, "SetBaseSeq 后入队序号从 base+1 连续分配（WR-D5）");
        CHECK(chain_ok, "SetBaseSeq 反复重设后 drain 链完整无丢失（WR-D5）");
    }

    if (g_failures) {
        std::printf("\n[FAIL] %d check(s) failed\n", g_failures);
        return 1;
    }
    std::printf("\n[PASS] mpsc queue tests\n");
    return 0;
}
