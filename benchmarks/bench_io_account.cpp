// ============================================================================
// 文件: benchmarks/bench_io_account.cpp
// 模块: 写路径 I/O 核算基准（验证"物理带宽占用 ~50%"判断）
// 职责: 用两组独立口径核算写负载的真实磁盘流量——
//   ① 引擎逻辑写字节: WAL v2 编码长度（27B/record + key + value）+ flush +
//      compaction output；它是逻辑写放大口径，不等同于设备物理写入。
//   ② OS 进程写字节: Windows WriteTransferCount / Linux /proc/self/io write_bytes。
//      两个平台定义不同，均不应直接称为设备物理写入字节。
// 输出: MiB/s、引擎逻辑写放大、进程写 I/O 放大；Windows 才与 Windows
//   276.4 MiB/s 历史顺序写参考值比较，Linux 不跨平台套用该参考值。
// 用法: lsm_bench_io_account [threads=8] [ops_per_thread=200000] [value_bytes=100]
// 注意: 平台 API 只在本基准出现（与 lsm_soak 同例外，库本体不受影响）。
// ============================================================================
#include <algorithm>
#include "bench_temp_dir.h"
#include "bench_stats.h"
#include <atomic>
#include <chrono>
#include <cstdio>
#include <limits>
#include <cstdlib>
#include <filesystem>
#include <string>
#include <thread>
#include <vector>

#ifdef _WIN32
#include <windows.h>
#else
#include <fstream>
#endif

#include "lsm/db.h"
#include "lsm/options.h"
#include "p1_tuning.h"   // 与 lsm_bench_mt 同一份开关注入（统一测试口径）

using Clock = std::chrono::steady_clock;

static double SecsSince(Clock::time_point t) {
    return std::chrono::duration<double>(Clock::now() - t).count();
}

// 本进程累计写字节（OS 口径）。Windows: GetProcessIoCounters；
// Linux: /proc/self/io 的 write_bytes（实际下发存储层的字节）。
static bool ProcessWriteBytes(uint64_t* result) {
    if (!result) return false;
#ifdef _WIN32
    IO_COUNTERS io{};
    if (!::GetProcessIoCounters(::GetCurrentProcess(), &io)) return false;
    *result = io.WriteTransferCount;
    return true;
#else
    std::ifstream f("/proc/self/io");
    if (!f) return false;
    std::string line;
    while (std::getline(f, line)) {
        if (line.rfind("write_bytes:", 0) == 0) {
            *result = std::strtoull(line.c_str() + 12, nullptr, 10);
            return true;
        }
    }
    return false;
#endif
}

int main(int argc, char** argv) {
    const int threads = argc > 1 ? std::atoi(argv[1]) : 8;
    const int ops = argc > 2 ? std::atoi(argv[2]) : 200000;
    const int vbytes = argc > 3 ? std::atoi(argv[3]) : 100;
    if (threads < 1 || threads > 256 || ops < 1 || ops > 1000000 ||
        vbytes < 1 || vbytes > 1024 * 1024) return 2;

    namespace fs = std::filesystem;
    fs::path root;
    std::error_code ec;
    if (!bench::CreateUniqueTempDirectory("lsm_io_account", &root, &ec)) {
        std::fprintf(stderr, "cannot create exclusive benchmark directory: %s\n", ec.message().c_str());
        return 1;
    }
    bench::ScopedDirectoryCleanup temp_cleanup(root);

    lsm::Options opt;
    opt.db_path = root.string();
    opt.sync_wal = false;               // 判断口径：sync=off 基准
    opt.collect_write_path_stats = true;   // 分段占比（轮转成本量化，段复用决策依据）
    // ★ 与 bench_mt.cpp 完全同一组基准覆盖参数（逐项同值，杜绝口径漂移）：
    // memtable 用库默认 64MiB/400000 条。
    opt.level0_trigger = 4;
    opt.max_file_size = 16ull * 1024 * 1024;
    opt.max_bytes_for_level_base = 256ull * 1024 * 1024;
    opt.block_cache_capacity = 512ull * 1024 * 1024;
    opt.block_cache_shard_bits = 8;
    opt.block_restart_interval = 8;
    // 与 lsm_bench_mt 完全同一注入函数：未设环境变量时保持库默认，
    // 设了则两基准同一语义（杜绝测试项参数口径不一致）。
    bench::ApplyP1Tuning(&opt);
    opt.bg_interval_ms = 3600000;

    const std::string val(static_cast<size_t>(vbytes), 'x');
    // 键格式 io_<t>_<i>：长度可精确推算（WAL 字节核算用）。
    const uint64_t total_ops = static_cast<uint64_t>(threads) * static_cast<uint64_t>(ops);
    if (total_ops > 5000000) {
        std::fprintf(stderr, "total operations exceed the prebuilt-key safety limit (5000000)\n");
        return 2;
    }
    // 计时前构造 key，并精确累计用户字节与 WAL record 格式估算字节。
    // WAL 估算仅含 record framing + key/value，不包含文件头、MANIFEST 等元数据。
    std::vector<std::vector<std::string>> keys(static_cast<size_t>(threads));
    uint64_t expected_user_bytes = 0;
    uint64_t estimated_wal_record_bytes = 0;
    for (int t = 0; t < threads; ++t) {
        auto& thread_keys = keys[static_cast<size_t>(t)];
        thread_keys.reserve(static_cast<size_t>(ops));
        for (int i = 0; i < ops; ++i) {
            thread_keys.push_back("io_" + std::to_string(t) + "_" + std::to_string(i));
            const uint64_t user_record_bytes =
                static_cast<uint64_t>(thread_keys.back().size() + static_cast<size_t>(vbytes));
            expected_user_bytes += user_record_bytes;
            estimated_wal_record_bytes += 27 + user_record_bytes;
        }
    }

    std::printf("=== I/O accounting: threads=%d ops/thread=%d value=%dB (sync=off, library defaults) ===\n",
        threads, ops, vbytes);

    uint64_t io_before = 0;
    if (!ProcessWriteBytes(&io_before)) {
        std::fprintf(stderr, "OS process write-byte counter unavailable\n");
        return 1;
    }
    const auto t0 = Clock::now();
    lsm::Stats stats, mid_stats;
    double write_secs = 0;
    uint64_t io_mid = 0, io_write_before = 0;
    {
        lsm::DB db(opt);
        std::atomic<uint64_t> errors{ 0 };
        std::atomic<int> ready{ 0 };
        std::atomic<bool> start{ false };
        std::vector<std::thread> ws;
        for (int t = 0; t < threads; ++t) {
            ws.emplace_back([&, t] {
                ready.fetch_add(1, std::memory_order_release);
                while (!start.load(std::memory_order_acquire)) std::this_thread::yield();
                const auto& thread_keys = keys[static_cast<size_t>(t)];
                for (const auto& key : thread_keys) {
                    if (!db.Put(key, val).ok())
                        errors.fetch_add(1, std::memory_order_relaxed);
                }
            });
        }
        while (ready.load(std::memory_order_acquire) != threads) std::this_thread::yield();
        if (!ProcessWriteBytes(&io_write_before)) return 1;
        const auto write_begin = Clock::now();
        start.store(true, std::memory_order_release);
        for (auto& w : ws) w.join();
        const auto write_end = Clock::now();
        if (errors.load() != 0) { std::fprintf(stderr, "write errors=%llu\n",
            (unsigned long long)errors.load()); return 1; }
        // ★ 写阶段快照：纯写入窗口（不含收尾排空）的 I/O 与耗时——
        // "~50%带宽"判断必须以写阶段口径核验，收尾归并尾巴会稀释均值。
        write_secs = std::chrono::duration<double>(write_end - write_begin).count();
        if (!ProcessWriteBytes(&io_mid) || io_mid < io_write_before) return 1;
        mid_stats = db.GetStats();
        if (mid_stats.puts != total_ops ||
            mid_stats.user_write_bytes != expected_user_bytes) {
            std::fprintf(stderr, "write-phase Put/user-byte accounting mismatch\n");
            return 1;
        }
        // 收尾：显式 Flush+Compact 把全部后台写计入测量窗口（否则析构里的
        // final flush 会漏计）。Compact 排空让 compaction 字节也进窗口。
        if (!db.Flush().ok() || !db.Compact().ok()) return 1;
        if (!bench::WaitForMaintenanceIdle(db, "bench_io_account final", &stats))
            return 1;
    }
    const double secs = SecsSince(t0);
    uint64_t io_after = 0;
    if (!ProcessWriteBytes(&io_after) || io_after < io_before ||
        write_secs <= 0.0 || secs <= 0.0) return 1;

    // WAL record 字节格式估算：8B 外层头 + 19B payload 头 + key + value。
    // 该估算不包含 WAL 文件头、段元数据、MANIFEST/CURRENT 等其它写入。

    constexpr double MiB = 1024.0 * 1024.0;
#ifdef _WIN32
    constexpr double kReferenceSequentialWriteMiBps = 276.4;
#endif
    const uint64_t os_bytes = io_after - io_before;
    if (stats.puts != total_ops || stats.user_write_bytes != expected_user_bytes ||
        stats.compaction_conflict_blocked > stats.compaction_conflict_candidates) {
        std::fprintf(stderr, "invalid user-byte or compaction-conflict accounting\n");
        return 1;
    }
    const uint64_t selected_accounted_bytes =
        estimated_wal_record_bytes + stats.flush_bytes + stats.compaction_output_bytes;
    std::printf("wall=%.2fs ops=%llu throughput=%.0f ops/s\n", secs,
        (unsigned long long)total_ops, total_ops / secs);
    std::printf("[engine-accounted] user=%.1fMiB estimated_wal_record=%.1fMiB "
        "flush_sst=%.1fMiB compaction_output=%.1fMiB compaction_input=%.1fMiB\n",
        stats.user_write_bytes / MiB, estimated_wal_record_bytes / MiB,
        stats.flush_bytes / MiB, stats.compaction_output_bytes / MiB,
        stats.compaction_input_bytes / MiB);
    std::printf("[engine-accounted] selected_classes=%.1fMiB selected_class_rate=%.1fMiB/s "
        "selected_class_amplification=%.2fx scope=wal_records_plus_sst_outputs\n",
        selected_accounted_bytes / MiB, selected_accounted_bytes / MiB / secs,
        static_cast<double>(selected_accounted_bytes) /
            std::max<uint64_t>(1, stats.user_write_bytes));
#ifdef _WIN32
    std::printf("[os] process_write_transfer_bytes=%.1fMiB rate=%.1fMiB/s "
        "process_io_amplification=%.2fx reference_util=%.1f%% "
        "reference=windows_276.4MiB/s\n",
        os_bytes / MiB, os_bytes / MiB / secs,
        static_cast<double>(os_bytes) / std::max<uint64_t>(1, stats.user_write_bytes),
        100.0 * (os_bytes / MiB / secs) / kReferenceSequentialWriteMiBps);
#else
    std::printf("[os] process_write_bytes=%.1fMiB rate=%.1fMiB/s "
        "process_io_amplification=%.2fx reference_util=unavailable "
        "reason=cross_platform_reference_not_comparable\n",
        os_bytes / MiB, os_bytes / MiB / secs,
        static_cast<double>(os_bytes) / std::max<uint64_t>(1, stats.user_write_bytes));
#endif
    {
        // Put-only 窗口：WAL record 估算可按 workload 重建；OS 计数包含
        // 该窗口内实际发生的后台 I/O。后台 flush/compaction 可能跨越窗口边界，
        // 因此不把 Put join 时的弱一致累计值并入“完整引擎写入率”。
        const uint64_t mid_os = io_mid - io_write_before;
#ifdef _WIN32
        std::printf("[put-window] secs=%.2f ops/s=%.0f estimated_wal_record=%.1fMiB/s "
            "process_write=%.1fMiB/s reference_util=%.1f%% "
            "note=process_write_includes_concurrent_background_io\n",
            write_secs, total_ops / write_secs,
            estimated_wal_record_bytes / MiB / write_secs,
            mid_os / MiB / write_secs,
            100.0 * (mid_os / MiB / write_secs) / kReferenceSequentialWriteMiBps);
#else
        std::printf("[put-window] secs=%.2f ops/s=%.0f estimated_wal_record=%.1fMiB/s "
            "process_write=%.1fMiB/s reference_util=unavailable "
            "note=process_write_includes_concurrent_background_io\n",
            write_secs, total_ops / write_secs,
            estimated_wal_record_bytes / MiB / write_secs,
            mid_os / MiB / write_secs);
#endif
    }
    std::printf("[meta]   flushes=%llu compactions=%llu slowdowns=%llu stops=%llu stats_consistency=weakly_consistent maintenance=idle\n",
        (unsigned long long)stats.flushes, (unsigned long long)stats.compactions,
        (unsigned long long)stats.write_slowdowns, (unsigned long long)stats.write_stops);
    // 无候选时拦截率不可用，不能伪报为 0%。
    if (stats.compaction_conflict_candidates > 0)
        std::printf("[conflict] candidates=%llu blocked=%llu rate=%.1f%%\n",
            (unsigned long long)stats.compaction_conflict_candidates,
            (unsigned long long)stats.compaction_conflict_blocked,
            100.0 * stats.compaction_conflict_blocked / stats.compaction_conflict_candidates);
    else
        std::printf("[conflict] candidates=0 blocked=0 rate=unavailable\n");
    // 写放大分层分解：各目标层产出字节与任务数。
    if (stats.compaction_output_by_level.size() != stats.compaction_tasks_by_level.size()) {
        std::fprintf(stderr, "compaction per-level output/task vector size mismatch\n");
        return 1;
    }
    std::printf("[wa-by-level]");
    for (size_t i = 0; i < stats.compaction_output_by_level.size(); ++i) {
        if (stats.compaction_tasks_by_level[i] == 0) continue;
        std::printf(" L%zu=%.1fMiB/%llu次", i,
            stats.compaction_output_by_level[i] / MiB,
            (unsigned long long)stats.compaction_tasks_by_level[i]);
    }
    std::printf("\n");
    {
        const auto& wp = stats.write_path;
        // Stats 聚合快照始终弱一致；耗时字段必须检查自身的静止/可用标志。
        const bool stages_available =
            wp.capacity_wait.EstimatedTotalNsAvailable() &&
            wp.write_lock_wait.EstimatedTotalNsAvailable() &&
            wp.wal_append.EstimatedTotalNsAvailable() &&
            wp.memtable_lock_wait.EstimatedTotalNsAvailable() &&
            wp.memtable_add.EstimatedTotalNsAvailable() &&
            wp.rotation.EstimatedTotalNsAvailable();
        if (!stages_available) {
            std::printf("[stages] unavailable=1 reason=weak_snapshot_or_stage_without_samples "
                "window=full_lifecycle\n");
        } else {
            const uint64_t capacity = wp.capacity_wait.EstimatedTotalNs();
            const uint64_t write_lock = wp.write_lock_wait.EstimatedTotalNs();
            const uint64_t wal = wp.wal_append.EstimatedTotalNs();
            const uint64_t memtable_lock = wp.memtable_lock_wait.EstimatedTotalNs();
            const uint64_t memtable_add = wp.memtable_add.EstimatedTotalNs();
            const uint64_t rotation = wp.rotation.EstimatedTotalNs();
            const uint64_t sum = capacity + write_lock + wal + memtable_lock +
                memtable_add + rotation;
            if (sum == 0) {
                std::printf("[stages] unavailable=1 reason=no_sampled_stage_time "
                    "window=full_lifecycle\n");
            } else {
                const double denom = static_cast<double>(sum);
                std::printf("[stages] window=full_lifecycle selected_stage_sum=%.3fms "
                    "capacity=%.1f%% write_lock=%.1f%% wal=%.1f%% memtable_lock=%.1f%% "
                    "memtable_add=%.1f%% rotation=%.1f%% "
                    "avg_ns_per_put(capacity=%llu write_lock=%llu wal=%llu "
                    "memtable_lock=%llu memtable_add=%llu rotation=%llu)\n",
                    denom / 1e6,
                    100.0 * capacity / denom, 100.0 * write_lock / denom,
                    100.0 * wal / denom, 100.0 * memtable_lock / denom,
                    100.0 * memtable_add / denom, 100.0 * rotation / denom,
                    static_cast<unsigned long long>(capacity / total_ops),
                    static_cast<unsigned long long>(write_lock / total_ops),
                    static_cast<unsigned long long>(wal / total_ops),
                    static_cast<unsigned long long>(memtable_lock / total_ops),
                    static_cast<unsigned long long>(memtable_add / total_ops),
                    static_cast<unsigned long long>(rotation / total_ops));
            }
        }
        if (wp.background_flushes > 0) {
            std::printf("[bg-flush] count=%llu aggregate_ms=%.3f avg_ms=%.3f\n",
                static_cast<unsigned long long>(wp.background_flushes),
                wp.background_flush_ns / 1e6,
                static_cast<double>(wp.background_flush_ns) /
                    static_cast<double>(wp.background_flushes) / 1e6);
        } else {
            std::printf("[bg-flush] count=0 aggregate_ms=N/A avg_ms=N/A\n");
        }
    }
    fs::remove_all(root, ec);
    return 0;
}