// ============================================================================
// 文件: benchmarks/bench_read_amp.cpp
// 模块: L0 堆积读放大验证（lsm_bench_read_amp）
// 职责: 小程序测试——写快导致 L0 堆积时读吞吐下降多少，手动 Compact 下沉后
//   读恢复多少。为「读性能优化」提供量化依据。
// 用法: lsm_bench_read_amp [条数=2100000] [读线程=8] [cas=1]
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
    const int total = argc > 1 ? std::atoi(argv[1]) : 2100000;
    const int rthreads = argc > 2 ? std::atoi(argv[2]) : 8;
    const int cas = argc > 3 ? std::atoi(argv[3]) : 1;
    namespace fs = std::filesystem;
    const fs::path dir = fs::temp_directory_path() / "lsm_read_amp_bench";
    fs::remove_all(dir);
    fs::create_directories(dir);

    lsm::Options opt;
    opt.db_path = dir.string();
    opt.wal_cas = cas != 0;
    opt.memtable_entries = 400000;

    lsm::DB db(opt);
    std::string val(25, 'x');

    // 写。
    auto t0 = Clock::now();
    for (int i = 0; i < total; ++i) {
        char key[32];
        std::snprintf(key, sizeof(key), "key%08d", i);
        db.Put(key, val);
    }
    double ws = Secs(t0);
    std::printf("写 %d 条: %.2fs (%.0f ops/s)\n", total, ws, total / ws);

    auto read_all = [&](const char* tag) {
        std::atomic<uint64_t> hits{ 0 };
        auto t1 = Clock::now();
        std::vector<std::thread> ts;
        const int per = total / rthreads;
        for (int t = 0; t < rthreads; ++t) {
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
        double rs = Secs(t1);
        lsm::Stats st = db.GetStats();
        std::printf("%s: %.2fs => %.0f ops/s (hits=%llu flushes=%llu compactions=%llu slowdowns=%llu stops=%llu)\n",
            tag, rs, (per * rthreads) / rs, (unsigned long long)hits.load(),
            (unsigned long long)st.flushes, (unsigned long long)st.compactions,
            (unsigned long long)st.write_slowdowns, (unsigned long long)st.write_stops);
    };

    read_all("读(Compact前)");
    auto tc = Clock::now();
    db.Compact();
    std::printf("Compact: %.2fs\n", Secs(tc));
    read_all("读(Compact后)");

    fs::remove_all(dir);
    return 0;
}
