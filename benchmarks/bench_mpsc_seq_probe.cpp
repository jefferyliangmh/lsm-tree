// ============================================================================
// 文件: benchmarks/bench_mpsc_seq_probe.cpp
// 模块: Atomic128 带序号 tail CAS 吞吐与序号完整性探针
//
// Node 在计时前一次性分配；线程创建在计时前，ready/start gate 对齐起跑。
// 因而计时主要覆盖 PushAtomic128 CAS 路径，不把 new/delete 与线程启动成本
// 混入原子操作吞吐。结束后验证序号恰好覆盖 [1,total] 且无重复。
// ============================================================================
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <memory>
#include <thread>
#include <vector>
#include "port/atomic128.h"
using Clock = std::chrono::steady_clock;
using lsm::port::Atomic128;
using lsm::port::Uint128;
struct Node { std::atomic<Node*> next{nullptr}; };
struct SeqTail {
    Atomic128 tail{Uint128{}};
    uint64_t PushAtomic128(Node* node) {
        node->next.store(nullptr, std::memory_order_relaxed);
        Uint128 old = tail.Load(std::memory_order_relaxed);
        Uint128 desired = old;
        desired.lo = reinterpret_cast<uintptr_t>(node);
        desired.hi = old.hi + 1;
        while (!tail.CompareExchangeWeak(old, desired, std::memory_order_acq_rel)) {
            desired.lo = reinterpret_cast<uintptr_t>(node);
            desired.hi = old.hi + 1;
            lsm::port::SpinRelax();
        }
        return desired.hi;
    }
};
int main() {
    constexpr int kThreads = 16;
    constexpr int kPerThread = 200000;
    constexpr uint64_t total = static_cast<uint64_t>(kThreads) * kPerThread;
    std::printf("[atomic128] has_cx16=%d threads=%d ops_per_thread=%d total=%llu\n",
        static_cast<int>(lsm::port::HasCx16()), kThreads, kPerThread,
        static_cast<unsigned long long>(total));
    auto nodes = std::make_unique<Node[]>(static_cast<size_t>(total));
    std::vector<uint64_t> sequences(static_cast<size_t>(total), 0);
    SeqTail tail;
    std::atomic<int> ready{0};
    std::atomic<bool> start{false};
    std::vector<std::thread> workers;
    workers.reserve(kThreads);
    for (int t = 0; t < kThreads; ++t) {
        workers.emplace_back([&, t] {
            const size_t base = static_cast<size_t>(t) * kPerThread;
            ready.fetch_add(1, std::memory_order_release);
            while (!start.load(std::memory_order_acquire)) std::this_thread::yield();
            for (int i = 0; i < kPerThread; ++i)
                sequences[base + static_cast<size_t>(i)] =
                    tail.PushAtomic128(&nodes[base + static_cast<size_t>(i)]);
        });
    }
    while (ready.load(std::memory_order_acquire) != kThreads) std::this_thread::yield();
    const auto begin = Clock::now();
    start.store(true, std::memory_order_release);
    for (auto& worker : workers) worker.join();
    const double seconds = std::chrono::duration<double>(Clock::now() - begin).count();
    std::vector<uint8_t> seen(static_cast<size_t>(total) + 1, 0);
    bool ok = seconds > 0.0;
    uint64_t duplicates = 0, out_of_range = 0;
    for (uint64_t seq : sequences) {
        if (seq == 0 || seq > total) { ++out_of_range; continue; }
        if (++seen[static_cast<size_t>(seq)] != 1) ++duplicates;
    }
    for (uint64_t seq = 1; seq <= total; ++seq)
        if (seen[static_cast<size_t>(seq)] != 1) ++duplicates;
    ok = ok && duplicates == 0 && out_of_range == 0;
    std::printf("[atomic128-result] seconds=%.3f push_ops_per_sec=%.0f "
        "sequence_range=1..%llu duplicates_or_gaps=%llu out_of_range=%llu result=%s\n",
        seconds, static_cast<double>(total) / seconds,
        static_cast<unsigned long long>(total),
        static_cast<unsigned long long>(duplicates),
        static_cast<unsigned long long>(out_of_range), ok ? "PASS" : "FAIL");
    return ok ? 0 : 1;
}
