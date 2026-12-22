// ============================================================================
// 文件: benchmarks/bench_write_l1.cpp
// 模块: WAL + MemTable 并发 Put 热路径探针
//
// key/value 与 worker 线程输入在计时前准备；ready/start gate 对齐起跑。
// WAL sync 关闭、MemTable 阈值高于 workload，避免 rotation/flush/compaction
// 混入 Put-only 窗口。每轮使用新 DB，验证 Put 计数与维护计数，报告
// median/MAD/CV。DB open/close 不计入 Put wall time。
// ============================================================================
#include "lsm/db.h"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <string>
#include <thread>
#include <utility>
#include <vector>

using Clock = std::chrono::steady_clock;
namespace fs = std::filesystem;

struct RootGuard {
    fs::path path;
    ~RootGuard() {
        std::error_code ec;
        fs::remove_all(path, ec);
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

static bool RunRound(const fs::path& dir, int threads, int per_thread,
    uint64_t total, const std::vector<std::vector<std::string>>& keys,
    const std::string& value, int round, double* ops_per_sec) {
    lsm::Options opt;
    opt.db_path = dir.string();
    opt.sync_wal = false;
    opt.wal_sync_interval_us = 0;
    opt.wal_bytes_per_sync = 0;
    opt.memtable_entries = 1000000000ull;
    opt.memtable_bytes = 10ull * 1024 * 1024 * 1024;
    opt.bg_interval_ms = 3600000;
    opt.flush_threads = 1;
    opt.max_wal_bytes = 0;

    lsm::DB db(opt);
    const auto before = db.GetStats(true);
    std::atomic<int> ready{0};
    std::atomic<bool> start{false};
    std::atomic<uint64_t> successes{0}, errors{0};
    std::vector<std::thread> workers;
    workers.reserve(static_cast<size_t>(threads));
    for (int t = 0; t < threads; ++t) {
        workers.emplace_back([&, t] {
            ready.fetch_add(1, std::memory_order_release);
            while (!start.load(std::memory_order_acquire))
                std::this_thread::yield();
            for (const auto& key : keys[static_cast<size_t>(t)]) {
                const auto status = db.Put(key, value);
                if (status.ok()) successes.fetch_add(1, std::memory_order_relaxed);
                else {
                    errors.fetch_add(1, std::memory_order_relaxed);
                    break;
                }
            }
        });
    }
    while (ready.load(std::memory_order_acquire) != threads)
        std::this_thread::yield();
    const auto begin = Clock::now();
    start.store(true, std::memory_order_release);
    for (auto& worker : workers) worker.join();
    const double seconds = std::chrono::duration<double>(Clock::now() - begin).count();
    const auto after = db.GetStats(true);
    const bool monotonic = after.puts >= before.puts;
    const bool maintenance_monotonic = after.flushes >= before.flushes &&
        after.compactions >= before.compactions;
    const uint64_t delta = monotonic ? after.puts - before.puts : 0;
    const uint64_t flush_delta = after.flushes >= before.flushes
        ? after.flushes - before.flushes : 0;
    const uint64_t compaction_delta = after.compactions >= before.compactions
        ? after.compactions - before.compactions : 0;
    if (!monotonic || !maintenance_monotonic || delta != total ||
        successes.load() != total || errors.load() != 0 || seconds <= 0.0 ||
        flush_delta != 0 || compaction_delta != 0 ||
        after.immutable_memtables != 0) {
        std::fprintf(stderr, "[L1-round] round=%d invalid puts_delta=%llu "
            "successes=%llu errors=%llu flushes=%llu compactions=%llu immutable=%zu\n",
            round, static_cast<unsigned long long>(delta),
            static_cast<unsigned long long>(successes.load()),
            static_cast<unsigned long long>(errors.load()),
            static_cast<unsigned long long>(flush_delta),
            static_cast<unsigned long long>(compaction_delta),
            after.immutable_memtables);
        return false;
    }
    *ops_per_sec = static_cast<double>(total) / seconds;
    std::printf("[L1-round] round=%d threads=%d ops_per_thread=%d records=%llu "
        "seconds=%.3f ops_per_sec=%.0f puts_delta=%llu maintenance=none\n",
        round, threads, per_thread, static_cast<unsigned long long>(total),
        seconds, *ops_per_sec, static_cast<unsigned long long>(delta));
    return true;
}

int main(int argc, char** argv) {
    const int threads = argc > 1 ? std::atoi(argv[1]) : 16;
    const int per_thread = argc > 2 ? std::atoi(argv[2]) : 200000;
    const int rounds = argc > 3 ? std::atoi(argv[3]) : 3;
    if (threads < 1 || threads > 256 || per_thread < 1 || per_thread > 1000000 ||
        rounds < 1 || rounds > 20 ||
        static_cast<uint64_t>(threads) * static_cast<uint64_t>(per_thread) > 10000000) {
        std::fprintf(stderr, "usage: %s [threads:1..256] [ops_per_thread:1..1000000] "
            "[rounds:1..20] (total ops <= 10000000)\n", argv[0]);
        return 2;
    }
    const uint64_t total = static_cast<uint64_t>(threads) *
        static_cast<uint64_t>(per_thread);
    std::vector<std::vector<std::string>> keys(static_cast<size_t>(threads));
    for (int t = 0; t < threads; ++t) {
        auto& thread_keys = keys[static_cast<size_t>(t)];
        thread_keys.reserve(static_cast<size_t>(per_thread));
        for (int i = 0; i < per_thread; ++i)
            thread_keys.push_back("l1-" + std::to_string(t) + "-" + std::to_string(i));
    }
    const std::string value(64, 'v');
    const fs::path base = fs::temp_directory_path() / "wal_l1";
    std::error_code ec;
    fs::create_directories(base, ec);
    if (ec) return 1;
    const fs::path run_root = base /
        ("run-" + std::to_string(Clock::now().time_since_epoch().count()));
    fs::create_directories(run_root, ec);
    if (ec) return 1;
    RootGuard cleanup{run_root};

    std::printf("[L1-probe] threads=%d ops_per_thread=%d total=%llu rounds=%d "
        "key_prebuilt=1 sync_wal=0 rotation=disabled\n",
        threads, per_thread, static_cast<unsigned long long>(total), rounds);
    std::vector<double> throughput;
    throughput.reserve(static_cast<size_t>(rounds));
    for (int round = 1; round <= rounds; ++round) {
        const fs::path dir = run_root / ("db-" + std::to_string(round));
        double ops_per_sec = 0.0;
        if (!RunRound(dir, threads, per_thread, total, keys, value, round, &ops_per_sec))
            return 1;
        throughput.push_back(ops_per_sec);
    }
    std::printf("[L1-summary] rounds=%zu median_ops_per_sec=%.0f MAD=%.0f CV=%.2f%%\n",
        throughput.size(), Median(throughput), Mad(throughput), CvPct(throughput));
    return 0;
}
