// ============================================================================
// 文件: benchmarks/bench_mpsc_seq_probe.cpp
// 模块: Atomic128 带序号 tail CAS 吞吐与序号完整性探针
//
// Node 在计时前一次性分配；线程创建在计时前，ready/start gate 对齐 worker。
// 每轮重新创建 tail/node/sequence，5 轮报告 median/MAD/CV。计时只覆盖 CAS
// Push 路径；结束后验证序号恰好覆盖 [1,total] 且无重复/缺口。
// ============================================================================
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <memory>
#include <thread>
#include <utility>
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

static double Median(std::vector<double> values) {
    if (values.empty()) return 0.0;
    std::sort(values.begin(), values.end());
    const size_t n = values.size();
    return n % 2 ? values[n / 2] : (values[n / 2 - 1] + values[n / 2]) / 2.0;
}
static double Mad(const std::vector<double>& values) {
    if (values.empty()) return 0.0;
    const double center = Median(values);
    std::vector<double> deviations;
    deviations.reserve(values.size());
    for (double value : values) deviations.push_back(std::abs(value - center));
    return Median(std::move(deviations));
}
static double CvPct(const std::vector<double>& values) {
    if (values.size() < 2) return 0.0;
    double mean = 0.0;
    for (double value : values) mean += value;
    mean /= static_cast<double>(values.size());
    if (mean == 0.0) return 0.0;
    double variance = 0.0;
    for (double value : values) {
        const double d = value - mean;
        variance += d * d;
    }
    return std::sqrt(variance / static_cast<double>(values.size())) /
        std::abs(mean) * 100.0;
}

static bool RunRound(int threads, int per_thread, uint64_t total,
    int round, double* ops_per_sec) {
    auto nodes = std::make_unique<Node[]>(static_cast<size_t>(total));
    std::vector<uint64_t> sequences(static_cast<size_t>(total), 0);
    SeqTail tail;
    std::atomic<int> ready{0};
    std::atomic<bool> start{false};
    std::vector<std::thread> workers;
    workers.reserve(static_cast<size_t>(threads));
    for (int t = 0; t < threads; ++t) {
        workers.emplace_back([&, t] {
            const size_t base = static_cast<size_t>(t) *
                static_cast<size_t>(per_thread);
            ready.fetch_add(1, std::memory_order_release);
            while (!start.load(std::memory_order_acquire))
                std::this_thread::yield();
            for (int i = 0; i < per_thread; ++i) {
                const size_t index = base + static_cast<size_t>(i);
                sequences[index] = tail.PushAtomic128(&nodes[index]);
            }
        });
    }
    while (ready.load(std::memory_order_acquire) != threads)
        std::this_thread::yield();
    const auto begin = Clock::now();
    start.store(true, std::memory_order_release);
    for (auto& worker : workers) worker.join();
    const double seconds = std::chrono::duration<double>(Clock::now() - begin).count();

    std::vector<uint8_t> seen(static_cast<size_t>(total) + 1, 0);
    uint64_t duplicates = 0, out_of_range = 0;
    for (uint64_t seq : sequences) {
        if (seq == 0 || seq > total) {
            ++out_of_range;
            continue;
        }
        if (++seen[static_cast<size_t>(seq)] != 1) ++duplicates;
    }
    for (uint64_t seq = 1; seq <= total; ++seq)
        if (seen[static_cast<size_t>(seq)] != 1) ++duplicates;
    if (seconds <= 0.0 || duplicates != 0 || out_of_range != 0) {
        std::fprintf(stderr, "[atomic128-round] round=%d invalid seconds=%.6f "
            "duplicates_or_gaps=%llu out_of_range=%llu\n",
            round, seconds, static_cast<unsigned long long>(duplicates),
            static_cast<unsigned long long>(out_of_range));
        return false;
    }
    *ops_per_sec = static_cast<double>(total) / seconds;
    std::printf("[atomic128-round] round=%d seconds=%.3f push_ops_per_sec=%.0f "
        "sequence_range=1..%llu duplicates_or_gaps=0 out_of_range=0 result=PASS\n",
        round, seconds, *ops_per_sec, static_cast<unsigned long long>(total));
    return true;
}

int main(int argc, char** argv) {
    const int threads = argc > 1 ? std::atoi(argv[1]) : 16;
    const int per_thread = argc > 2 ? std::atoi(argv[2]) : 200000;
    const int rounds = argc > 3 ? std::atoi(argv[3]) : 5;
    if (threads < 1 || threads > 256 || per_thread < 1 ||
        per_thread > 1000000 || rounds < 1 || rounds > 20 ||
        static_cast<uint64_t>(threads) * static_cast<uint64_t>(per_thread) > 10000000) {
        std::fprintf(stderr, "usage: %s [threads:1..256] [ops_per_thread:1..1000000] "
            "[rounds:1..20] (total ops <= 10000000)\n", argv[0]);
        return 2;
    }
    const uint64_t total = static_cast<uint64_t>(threads) *
        static_cast<uint64_t>(per_thread);
    std::printf("[atomic128] has_cx16=%d threads=%d ops_per_thread=%d total=%llu rounds=%d\n",
        static_cast<int>(lsm::port::HasCx16()), threads, per_thread,
        static_cast<unsigned long long>(total), rounds);
    std::vector<double> throughput;
    throughput.reserve(static_cast<size_t>(rounds));
    for (int round = 1; round <= rounds; ++round) {
        double ops_per_sec = 0.0;
        if (!RunRound(threads, per_thread, total, round, &ops_per_sec))
            return 1;
        throughput.push_back(ops_per_sec);
    }
    std::printf("[atomic128-summary] rounds=%zu median_ops_per_sec=%.0f "
        "MAD=%.0f CV=%.2f%%\n",
        throughput.size(), Median(throughput), Mad(throughput), CvPct(throughput));
    return 0;
}
