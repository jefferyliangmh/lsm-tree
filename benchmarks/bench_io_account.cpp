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
#include <atomic>
#include <chrono>
#include <cstdio>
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
    const fs::path root = fs::temp_directory_path() / "lsm_io_account";
    std::error_code ec;
    fs::remove_all(root, ec);
    if (ec) return 1;
    fs::create_directories(root, ec);
    if (ec) return 1;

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

    const std::string val(static_cast<size_t>(vbytes), 'x');
    // 键格式 io_<t>_<i>：长度可精确推算（WAL 字节核算用）。
    const uint64_t total_ops = static_cast<uint64_t>(threads) * ops;

    std::printf("=== I/O accounting: threads=%d ops/thread=%d value=%dB (sync=off, library defaults) ===\n",
        threads, ops, vbytes);

    uint64_t io_before = 0;
    if (!ProcessWriteBytes(&io_before)) {
        std::fprintf(stderr, "OS process write-byte counter unavailable\\n");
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
                for (int i = 0; i < ops; ++i) {
                    if (!db.Put("io_" + std::to_string(t) + "_" + std::to_string(i), val).ok())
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
        if (mid_stats.puts != total_ops) {
            std::fprintf(stderr, "write-phase Put accounting mismatch\\n");
            return 1;
        }
        // 收尾：显式 Flush+Compact 把全部后台写计入测量窗口（否则析构里的
        // final flush 会漏计）。Compact 排空让 compaction 字节也进窗口。
        if (!db.Flush().ok() || !db.Compact().ok()) return 1;
        stats = db.GetStats();
    }
    const double secs = SecsSince(t0);
    uint64_t io_after = 0;
    if (!ProcessWriteBytes(&io_after) || io_after < io_before ||
        write_secs <= 0.0 || secs <= 0.0) return 1;

    // WAL 字节精确推算：v2 每条 = 8B 外层头 + 19B payload 头 + key + value。
    // key = "io_<t>_<i>"，逐线程逐条累加长度。
    uint64_t wal_bytes = 0;
    for (int t = 0; t < threads; ++t) {
        const std::string prefix = "io_" + std::to_string(t) + "_";
        for (int i = 0; i < ops; ++i)
            wal_bytes += 27 + prefix.size() + std::to_string(i).size() + vbytes;
    }

    constexpr double MiB = 1024.0 * 1024.0;
#ifdef _WIN32
    constexpr double kReferenceSequentialWriteMiBps = 276.4;
#endif
    const uint64_t os_bytes = io_after - io_before;
    if (stats.user_write_bytes == 0 ||
        stats.compaction_conflict_blocked > stats.compaction_conflict_candidates) {
        std::fprintf(stderr, "invalid user-byte or compaction-conflict accounting\\n");
        return 1;
    }
    const uint64_t engine_bytes = wal_bytes + stats.flush_bytes + stats.compaction_output_bytes;
    std::printf("wall=%.2fs ops=%llu throughput=%.0f ops/s\n", secs,
        (unsigned long long)total_ops, total_ops / secs);
    std::printf("[engine] user=%.1fMiB wal=%.1fMiB flush=%.1fMiB compact_out=%.1fMiB (in=%.1fMiB)\n",
        stats.user_write_bytes / MiB, wal_bytes / MiB, stats.flush_bytes / MiB,
        stats.compaction_output_bytes / MiB, stats.compaction_input_bytes / MiB);
    std::printf("[engine] logical_write_total=%.1fMiB logical_write_rate=%.1fMiB/s "
        "logical_write_amplification=%.2fx\n",
        engine_bytes / MiB, engine_bytes / MiB / secs,
        static_cast<double>(engine_bytes) / std::max<uint64_t>(1, stats.user_write_bytes));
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
        // 写阶段口径：WAL 全量发生在写阶段；flush/compaction 取写阶段快照。
        const uint64_t mid_engine = wal_bytes + mid_stats.flush_bytes +
            mid_stats.compaction_output_bytes;
        const uint64_t mid_os = io_mid - io_write_before;
#ifdef _WIN32
        std::printf("[write-phase] secs=%.2f ops/s=%.0f engine_logical=%.1fMiB/s "
            "process_write=%.1fMiB/s reference_util=%.1f%% flushes=%llu compact_out=%.1fMiB\n",
            write_secs, total_ops / write_secs, mid_engine / MiB / write_secs,
            mid_os / MiB / write_secs,
            100.0 * (mid_os / MiB / write_secs) / kReferenceSequentialWriteMiBps,
            (unsigned long long)mid_stats.flushes, mid_stats.compaction_output_bytes / MiB);
#else
        std::printf("[write-phase] secs=%.2f ops/s=%.0f engine_logical=%.1fMiB/s "
            "process_write=%.1fMiB/s reference_util=unavailable flushes=%llu compact_out=%.1fMiB\n",
            write_secs, total_ops / write_secs, mid_engine / MiB / write_secs,
            mid_os / MiB / write_secs,
            (unsigned long long)mid_stats.flushes, mid_stats.compaction_output_bytes / MiB);
#endif
    }
    std::printf("[meta]   flushes=%llu compactions=%llu slowdowns=%llu stops=%llu\n",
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
        std::fprintf(stderr, "compaction per-level output/task vector size mismatch\\n");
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
        const uint64_t sum = wp.capacity_wait_ns + wp.write_lock_wait_ns +
            wp.wal_append_ns + wp.memtable_lock_wait_ns + wp.memtable_add_ns +
            wp.rotation_ns;
        const double denom = sum > 0 ? static_cast<double>(sum) : 1.0;
        std::printf("[stages] capacity=%.1f%% wal=%.1f%% add=%.1f%% rotation=%.1f%% "
            "(avg ns/op: cap=%llu wal=%llu rot=%llu; bg_flush=%llu次 avg=%.1fms)\n",
            100.0 * wp.capacity_wait_ns / denom, 100.0 * wp.wal_append_ns / denom,
            100.0 * wp.memtable_add_ns / denom, 100.0 * wp.rotation_ns / denom,
            (unsigned long long)(wp.capacity_wait_ns / std::max<uint64_t>(1, total_ops)),
            (unsigned long long)(wp.wal_append_ns / std::max<uint64_t>(1, total_ops)),
            (unsigned long long)(wp.rotation_ns / std::max<uint64_t>(1, total_ops)),
            (unsigned long long)wp.background_flushes,
            wp.background_flushes > 0
                ? static_cast<double>(wp.background_flush_ns) / wp.background_flushes / 1e6 : 0.0);
    }
    fs::remove_all(root, ec);
    return 0;
}