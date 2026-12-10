// 验证「带序号 tail」128 位原子的平台特化：
// port::Atomic128（x86-64 lock cmpxchg16b 特化 / 回退 mutex）吞吐与正确性。
#include <chrono>
#include <cstdio>
#include <thread>
#include <vector>

#include "port/atomic128.h"

using Clock = std::chrono::steady_clock;
using lsm::port::Atomic128;
using lsm::port::Uint128;

struct Node { std::atomic<Node*> next{ nullptr }; };

// 模拟带序号 tail 的 PushReserve CAS 循环（Atomic128 版本）。
struct SeqTail {
    Atomic128 tail{ Uint128{} };

    uint64_t PushAtomic128(Node* n) {
        n->next.store(nullptr, std::memory_order_relaxed);
        Uint128 old = tail.Load(std::memory_order_relaxed);
        Uint128 neu = old;
        neu.lo = reinterpret_cast<uintptr_t>(n);
        neu.hi = old.hi + 1;
        int spins = 0;
        while (!tail.CompareExchangeWeak(old, neu, std::memory_order_acq_rel)) {
            neu.hi = old.hi + 1;
            if (++spins > 8) lsm::port::SpinRelax();
        }
        return neu.hi;
    }
};

int main() {
    const int kThreads = 16;
    const int kPer = 200000;
    const uint64_t total = (uint64_t)kThreads * kPer;

    std::printf("HasCx16=%d\n", (int)lsm::port::HasCx16());

    SeqTail st;
    std::vector<uint64_t> seqs(total, 0);
    auto t0 = Clock::now();
    std::vector<std::thread> ts;
    for (int t = 0; t < kThreads; ++t)
        ts.emplace_back([&, t] {
            for (int i = 0; i < kPer; ++i) {
                auto* n = new Node();
                seqs[(size_t)t * kPer + i] = st.PushAtomic128(n);
            }
        });
    for (auto& th : ts) th.join();
    double dt = std::chrono::duration<double>(Clock::now() - t0).count();
    std::vector<int> seen(total + 1, 0);
    bool ok = true;
    for (auto s : seqs) {
        if (s == 0 || s > total) { ok = false; break; }
        seen[s]++;
    }
    for (uint64_t i = 1; i <= total; ++i)
        if (seen[i] != 1) { ok = false; break; }
    std::printf("[Atomic128] %.3fs = %.1f M push/s  seq 连续: %s\n",
        dt, total / dt / 1e6, ok ? "PASS" : "FAIL");
    return ok ? 0 : 1;
}
