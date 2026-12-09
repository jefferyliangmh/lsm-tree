// 临时：L0 层 WAL 单独压测——16 线程大量 Append，只测 WAL（无 memtable/flush/compaction/读）。
#include "lsm/wal.h"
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
    const int kPerThread = (argc > 2) ? std::atoi(argv[2]) : 2000000;
    const std::string root =
        (std::filesystem::temp_directory_path() / "wal_probe").string();
    std::error_code ec;
    std::filesystem::remove_all(root, ec);
    std::filesystem::create_directories(root, ec);

    lsm::WAL::Tuning tuning;
    tuning.cas_leader = true;
    tuning.direct_encode = true;
    tuning.write_buffer_bytes = 65536;

    lsm::WAL wal(root + "/WAL-1.log", /*sync=*/false, /*initial_sequence=*/1,
        /*collect=*/false, tuning);
    if (!wal.OpenStatus().ok()) {
        std::printf("[FAIL] WAL open: %s\n", wal.OpenStatus().ToString().c_str());
        return 1;
    }

    const std::string value(64, 'v');
    std::atomic<uint64_t> ok_count{ 0 };
    std::atomic<uint64_t> err_count{ 0 };
    auto t0 = Clock::now();

    std::vector<std::thread> threads;
    for (int t = 0; t < kThreads; ++t) {
        threads.emplace_back([&, t] {
            for (int i = 0; i < kPerThread; ++i) {
                std::string key = "k" + std::to_string(t) + "_" + std::to_string(i);
                uint64_t seq = 0;
                lsm::Status st = wal.Append(key, value, lsm::RecordType::kValue, &seq, false);
                if (st.ok()) ok_count.fetch_add(1, std::memory_order_relaxed);
                else err_count.fetch_add(1, std::memory_order_relaxed);
            }
        });
    }
    for (auto& th : threads) th.join();

    double dt = std::chrono::duration<double>(Clock::now() - t0).count();
    const uint64_t total = ok_count.load() + err_count.load();
    std::printf("[WAL probe] threads=%d per=%d ok=%llu err=%llu %.3fs = %.1f K ops/s\n",
        kThreads, kPerThread,
        (unsigned long long)ok_count.load(), (unsigned long long)err_count.load(),
        dt, (double)total / dt / 1000.0);
    std::filesystem::remove_all(root, ec);
    return err_count.load() == 0 ? 0 : 1;
}
