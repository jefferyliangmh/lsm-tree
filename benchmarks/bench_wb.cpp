// ============================================================================
// 文件: benchmarks/bench_wb.cpp
// 模块: WriteBatch 大批量写吞吐基准（lsm_bench_wb）
// 职责: 验证 WriteBatch 大批量（batch=N）+ 落盘模式下的吞吐与落盘带宽，
//   对比单条 Put，评估「攒批逼近磁盘顺序写带宽」的上限。
// 用法: lsm_bench_wb [线程=8] [batch=1000] [总条数=4000000] [sync_wal=1] [cas=1]
// ============================================================================
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <string>
#include <thread>
#include <vector>

#include "lsm/db.h"
#include "lsm/options.h"
#include "lsm/write_batch.h"

int main(int argc, char** argv) {
    const int threads = argc > 1 ? std::atoi(argv[1]) : 8;
    const int batch_size = argc > 2 ? std::atoi(argv[2]) : 1000;
    const int total = argc > 3 ? std::atoi(argv[3]) : 4000000;
    const int sync_wal = argc > 4 ? std::atoi(argv[4]) : 1;
    const int cas = argc > 5 ? std::atoi(argv[5]) : 1;
    namespace fs = std::filesystem;
    const fs::path dir = fs::temp_directory_path() / "lsm_wb_bench";
    fs::remove_all(dir);
    fs::create_directories(dir);

    lsm::Options opt;
    opt.db_path = dir.string();
    opt.sync_wal = sync_wal != 0;
    opt.wal_cas = cas != 0;
    opt.wal_bytes_per_sync = 1048576;   // 1MB 一次 fsync
    opt.wal_sync_interval_us = 10000;
    opt.memtable_entries = 20000000;    // 大表，减少 rotate 干扰

    lsm::DB db(opt);
    std::string val(25, 'x');

    auto t0 = std::chrono::steady_clock::now();
    std::vector<std::thread> ts;
    for (int t = 0; t < threads; ++t) {
        ts.emplace_back([&, t] {
            lsm::WriteBatch wb;
            for (uint64_t i = 0; i < (uint64_t)total / threads; ++i) {
                char key[32];
                std::snprintf(key, sizeof(key), "k%08llu",
                    (unsigned long long)((uint64_t)t * 100000000 + i));
                wb.Put(key, val);
                if (wb.Count() >= (size_t)batch_size) {
                    db.Write(wb);
                    wb.Clear();
                }
            }
            if (!wb.Empty()) db.Write(wb);
        });
    }
    for (auto& th : ts) th.join();
    double s = std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count();

    std::printf("WriteBatch: %d threads, batch=%d, total=%d, sync_wal=%d, cas=%d\n",
        threads, batch_size, total, sync_wal, cas);
    std::printf("  %.3fs => %.0f ops/s (%.1f MB/s 落盘带宽)\n",
        s, total / s, total * 25.0 / s / 1e6);

    fs::remove_all(dir);
    return 0;
}
