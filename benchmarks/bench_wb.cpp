// ============================================================================
// 文件: benchmarks/bench_wb.cpp
// 模块: WriteBatch 大批量写吞吐基准
//
// 每条记录只计入一次成功的 DB::Write；线程启动在计时外，所有 worker 精确
// 分配 total 条（含余数）。输出吞吐以实际成功记录数核验，payload bytes
// 使用固定 9B key + 25B value，不把估算字节误称为设备落盘字节。
// ============================================================================
#include <algorithm>
#include "bench_temp_dir.h"
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdint>
#include <limits>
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
    const uint64_t total = argc > 3 ? std::strtoull(argv[3], nullptr, 10) : 4000000;
    const int sync_wal = argc > 4 ? std::atoi(argv[4]) : 1;
    const int cas = argc > 5 ? std::atoi(argv[5]) : 1;
    // 同步策略可由命令行显式指定，确保 strict 与 background 基准确实不同。
    // 默认值保持旧基准行为，避免改变既有调用者的测试口径。
    const uint64_t sync_interval_us = argc > 6
        ? std::strtoull(argv[6], nullptr, 10) : 10000;
    const uint64_t bytes_per_sync = argc > 7
        ? std::strtoull(argv[7], nullptr, 10) : 1048576;
    if (threads < 1 || threads > 256 || batch_size < 1 || batch_size > 1000000 ||
        total < 100 || total > 20000000 || (sync_wal != 0 && sync_wal != 1) ||
        (cas != 0 && cas != 1) ||
        sync_interval_us > (std::numeric_limits<uint32_t>::max)() ||
        bytes_per_sync > (std::numeric_limits<size_t>::max)() ||
        (!sync_wal && (sync_interval_us != 0 || bytes_per_sync != 0))) {
        std::fprintf(stderr, "usage: %s [threads:1..256] [batch:1..1000000] "
            "[total:100..20000000] [sync_wal:0|1] [cas:0|1] "
            "[wal_sync_interval_us:uint32] [wal_bytes_per_sync:size_t]\n", argv[0]);
        return 2;
    }
    namespace fs = std::filesystem;
    // key 预构造移出 Put/WriteBatch 计时；限制总量以控制 SSO 字符串数组内存。
    std::vector<std::string> keys;
    keys.reserve(static_cast<size_t>(total));
    for (uint64_t i = 0; i < total; ++i) {
        char key[32];
        std::snprintf(key, sizeof(key), "k%08llu",
            static_cast<unsigned long long>(i));
        keys.emplace_back(key);
    }
    fs::path dir;
    std::error_code ec;
    if (!bench::CreateUniqueTempDirectory("lsm_wb_bench", &dir, &ec)) {
        std::fprintf(stderr, "cannot create exclusive benchmark directory: %s\n", ec.message().c_str());
        return 1;
    }
    bench::ScopedDirectoryCleanup temp_cleanup(dir);
    lsm::Options opt;
    opt.db_path = dir.string();
    opt.sync_wal = sync_wal != 0;
    opt.wal_cas = cas != 0;
    opt.wal_bytes_per_sync = static_cast<size_t>(bytes_per_sync);
    opt.wal_sync_interval_us = static_cast<uint32_t>(sync_interval_us);
    opt.bg_interval_ms = 3600000;
    opt.memtable_entries = static_cast<size_t>(total + 1);
    opt.memtable_bytes = 16ull * 1024 * 1024 * 1024;
    opt.level0_trigger = 100000;
    opt.max_wal_bytes = 0;
    opt.max_wal_bytes = 0; // 禁止 WAL size rotation 污染纯 WriteBatch 窗口
    bool ok = true;
    {
        lsm::DB db(opt);
        const std::string value(25, 'x');
        std::atomic<int> ready{0};
        std::atomic<bool> start{false};
        std::atomic<uint64_t> errors{0};
        std::vector<std::thread> workers;
        const uint64_t base = total / static_cast<uint64_t>(threads);
        const uint64_t rem = total % static_cast<uint64_t>(threads);
        for (int t = 0; t < threads; ++t) {
            const uint64_t begin = static_cast<uint64_t>(t) * base +
                std::min(static_cast<uint64_t>(t), rem);
            const uint64_t count = base + (static_cast<uint64_t>(t) < rem ? 1u : 0u);
            workers.emplace_back([&, begin, count] {
                lsm::WriteBatch batch;
                batch.entries.reserve(static_cast<size_t>(std::min<uint64_t>(
                    static_cast<uint64_t>(batch_size), count)));
                bool worker_failed = false;
                ready.fetch_add(1, std::memory_order_release);
                while (!start.load(std::memory_order_acquire)) std::this_thread::yield();
                for (uint64_t i = 0; i < count; ++i) {
                    batch.Put(keys[static_cast<size_t>(begin + i)], value);
                    if (batch.Count() >= static_cast<size_t>(batch_size)) {
                        const auto st = db.Write(batch);
                        if (!st.ok()) {
                            errors.fetch_add(1, std::memory_order_relaxed);
                            worker_failed = true;
                            break;
                        }
                        batch.Clear();
                    }
                }
                if (!worker_failed && !batch.Empty()) {
                    const auto st = db.Write(batch);
                    if (!st.ok()) errors.fetch_add(1, std::memory_order_relaxed);
                }
            });
        }
        while (ready.load(std::memory_order_acquire) != threads) std::this_thread::yield();
        const auto before = db.GetStats();
        const auto t0 = std::chrono::steady_clock::now();
        start.store(true, std::memory_order_release);
        for (auto& worker : workers) worker.join();
        const double seconds = std::chrono::duration<double>(
            std::chrono::steady_clock::now() - t0).count();
        const auto after = db.GetStats();
        if (errors.load() != 0 || after.puts < before.puts ||
            after.puts - before.puts != total || seconds <= 0.0) {
            std::fprintf(stderr, "WriteBatch invalid errors=%llu puts_delta=%llu expected=%llu\n",
                static_cast<unsigned long long>(errors.load()),
                static_cast<unsigned long long>(after.puts >= before.puts ?
                    after.puts - before.puts : 0),
                static_cast<unsigned long long>(total));
            ok = false;
        } else {
            const double payload_mib = static_cast<double>(total * 34ull) / (1024.0 * 1024.0);
            std::printf("[write-batch] repeats=1 threads=%d batch=%d records=%llu key_prebuilt=1 "
                "sync_wal=%d sync_policy=%s wal_sync_interval_us=%llu wal_bytes_per_sync=%llu cas=%d "
                "seconds=%.3f records/s=%.0f user_payload_MiB=%.2f payload_MiB/s=%.1f "
                "puts_delta=%llu errors=0 stats_snapshot=weakly_consistent\n",
                threads, batch_size, static_cast<unsigned long long>(total), sync_wal,
                !sync_wal ? "disabled" :
                    (opt.wal_sync_interval_us == 0 && opt.wal_bytes_per_sync == 0
                        ? "strict_per_batch" : "budgeted_background"),
                static_cast<unsigned long long>(opt.wal_sync_interval_us),
                static_cast<unsigned long long>(opt.wal_bytes_per_sync), cas,
                seconds, static_cast<double>(total) / seconds, payload_mib,
                payload_mib / seconds,
                static_cast<unsigned long long>(after.puts - before.puts));
        }
    }
    fs::remove_all(dir, ec);
    return ok && !ec ? 0 : 1;
}
