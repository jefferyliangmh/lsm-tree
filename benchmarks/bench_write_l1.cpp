// 临时：L1 层压测——WAL + memtable 插入（大 memtable 不轮转、关后台、无读）。
#include "lsm/db.h"
#include <atomic>
#include <chrono>
#include <cstdio>
#include <filesystem>
#include <string>
#include <thread>
#include <vector>

using Clock = std::chrono::steady_clock;

int main(int argc, char** argv) {
    const int kThreads = (argc > 1) ? std::atoi(argv[1]) : 16;
    const int kPerThread = (argc > 2) ? std::atoi(argv[2]) : 500000;
    const std::string root =
        (std::filesystem::temp_directory_path() / "wal_l1").string();
    std::error_code ec;
    std::filesystem::remove_all(root, ec);
    std::filesystem::create_directories(root, ec);

    lsm::Options opt;
    opt.db_path = root;
    opt.sync_wal = false;
    // L1 隔离：memtable 极大（不轮转）+ 关后台巡检 + flush 不触发。
    opt.memtable_entries = 1000000000ull;
    opt.memtable_bytes = 10ull * 1024 * 1024 * 1024;
    opt.bg_interval_ms = 3600000;
    opt.flush_threads = 1;

    lsm::DB db(opt);
    const std::string value(64, 'v');
    std::atomic<uint64_t> ok{ 0 }, err{ 0 };
    auto t0 = Clock::now();

    std::vector<std::thread> threads;
    for (int t = 0; t < kThreads; ++t) {
        threads.emplace_back([&, t] {
            for (int i = 0; i < kPerThread; ++i) {
                std::string key = "k" + std::to_string(t) + "_" + std::to_string(i);
                lsm::Status st = db.Put(key, value);
                if (st.ok()) ok.fetch_add(1, std::memory_order_relaxed);
                else err.fetch_add(1, std::memory_order_relaxed);
            }
        });
    }
    for (auto& th : threads) th.join();

    double dt = std::chrono::duration<double>(Clock::now() - t0).count();
    const uint64_t total = ok.load() + err.load();
    std::printf("[L1 WAL+memtable] threads=%d per=%d ok=%llu err=%llu %.3fs = %.1f K ops/s\n",
        kThreads, kPerThread, (unsigned long long)ok.load(), (unsigned long long)err.load(),
        dt, (double)total / dt / 1000.0);
    std::filesystem::remove_all(root, ec);
    return err.load() == 0 ? 0 : 1;
}
