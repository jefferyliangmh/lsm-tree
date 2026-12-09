// 临时：L1 直接压测——WAL Append + MemTable::Add 拆开，加诊断定位卡死/崩溃点。
#include "lsm/wal.h"
#include "lsm/memtable.h"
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
        (std::filesystem::temp_directory_path() / "wal_l1d").string();
    std::error_code ec;
    std::filesystem::remove_all(root, ec);
    std::filesystem::create_directories(root, ec);

    lsm::WAL::Tuning tuning;
    tuning.cas_leader = true;
    tuning.direct_encode = true;
    tuning.write_buffer_bytes = 65536;
    lsm::WAL wal(root + "/WAL-1.log", false, 1, false, tuning);

    lsm::MemTable mem(lsm::MemTableType::kSkipList, 16);

    const std::string value(64, 'v');
    std::atomic<uint64_t> ok{ 0 }, err{ 0 };
    std::atomic<uint64_t> seq{ 0 };
    auto t0 = Clock::now();

    std::vector<std::thread> threads;
    for (int t = 0; t < kThreads; ++t) {
        threads.emplace_back([&, t] {
            for (int i = 0; i < kPerThread; ++i) {
                std::string key = "k" + std::to_string(t) + "_" + std::to_string(i);
                uint64_t s = seq.fetch_add(1, std::memory_order_relaxed);
                lsm::Status st = wal.Append(key, value, lsm::RecordType::kValue, nullptr, false);
                if (!st.ok()) { err.fetch_add(1); std::fprintf(stderr, "[D] wal err %s\n", st.ToString().c_str()); std::fflush(stderr); continue; }
                mem.Add(s, key, value, lsm::ValueType::kValue);
                ok.fetch_add(1, std::memory_order_relaxed);
            }
        });
    }
    for (auto& th : threads) th.join();

    double dt = std::chrono::duration<double>(Clock::now() - t0).count();
    std::printf("[L1 direct] ok=%llu err=%llu %.3fs = %.1f K ops/s\n",
        (unsigned long long)ok.load(), (unsigned long long)err.load(),
        dt, (double)(ok.load() + err.load()) / dt / 1000.0);
    std::filesystem::remove_all(root, ec);
    return err.load() == 0 ? 0 : 1;
}
