// ============================================================================
// 文件: benchmarks/bench_read_scale.cpp
// 模块: 读路径伸缩性验证（lsm_bench_read_scale）
// 职责: 量化「读与写制衡」的两个点：
//   ① GetReadView 的全局 mu_ 锁竞争（读线程数增加时吞吐伸缩性）；
//   ② immutable 堆积（写快 flush 慢时读要查多个 memtable）对读的影响。
// 用法: lsm_bench_read_scale [总条数=2000000] [memtable_entries=400000]
// ============================================================================
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <string>
#include <thread>
#include <vector>

#include "lsm/db.h"
#include "lsm/options.h"

using Clock = std::chrono::steady_clock;
static double Secs(Clock::time_point t) {
    return std::chrono::duration<double>(Clock::now() - t).count();
}

int main(int argc, char** argv) {
    const int total = argc > 1 ? std::atoi(argv[1]) : 2000000;
    const int mt_entries = argc > 2 ? std::atoi(argv[2]) : 400000;
    namespace fs = std::filesystem;
    const fs::path dir = fs::temp_directory_path() / "lsm_read_scale";
    fs::remove_all(dir);
    fs::create_directories(dir);

    lsm::Options opt;
    opt.db_path = dir.string();
    opt.memtable_entries = mt_entries;

    lsm::DB db(opt);
    std::string val(25, 'x');
    for (int i = 0; i < total; ++i) {
        char key[32];
        std::snprintf(key, sizeof(key), "key%08d", i);
        db.Put(key, val);
    }

    for (int threads : { 1, 2, 4, 8, 16 }) {
        const int per = total / threads;
        std::atomic<uint64_t> hits{ 0 };
        std::vector<std::thread> ts;
        auto t0 = Clock::now();
        for (int t = 0; t < threads; ++t) {
            ts.emplace_back([&, t] {
                for (int i = 0; i < per; ++i) {
                    char key[32];
                    std::snprintf(key, sizeof(key), "key%08d", t * per + i);
                    std::string got;
                    if (db.Get(key, &got).ok()) hits.fetch_add(1, std::memory_order_relaxed);
                }
            });
        }
        for (auto& th : ts) th.join();
        double s = Secs(t0);
        std::printf("读线程=%2d: %.3fs => %.0f ops/s (hits=%llu)\n",
            threads, s, (per * threads) / s, (unsigned long long)hits.load());
    }
    fs::remove_all(dir);
    return 0;
}
