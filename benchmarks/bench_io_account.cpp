// ============================================================================
// 文件: benchmarks/bench_io_account.cpp
// 模块: 写路径 I/O 核算基准（验证"物理带宽占用 ~50%"判断）
// 职责: 用两组独立口径核算写负载的真实磁盘流量——
//   ① 引擎统计: user_write_bytes / flush_bytes / compaction_output_bytes
//      （WAL 字节按 v2 记录格式从键值尺寸精确推算，逐条 27B 头 + key + value）
//   ② OS 进程 I/O 计数器: GetProcessIoCounters.WriteTransferCount
//      （本进程实际下发给存储栈的字节，含文件系统元数据放大）
// 输出: 各口径 MB/s、写放大（磁盘字节/用户字节）、占本机缓冲顺序写峰值
//   276.4 MB/s（disk_raw_win.txt 实测）的比例。
// 用法: lsm_bench_io_account [threads=8] [ops_per_thread=200000] [value_bytes=100]
// 注意: 平台 API 只在本基准出现（与 lsm_soak 同例外，库本体不受影响）。
// ============================================================================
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
static uint64_t ProcessWriteBytes() {
#ifdef _WIN32
    IO_COUNTERS io{};
    if (::GetProcessIoCounters(::GetCurrentProcess(), &io))
        return io.WriteTransferCount;
    return 0;
#else
    std::ifstream f("/proc/self/io");
    std::string line;
    while (std::getline(f, line)) {
        if (line.rfind("write_bytes:", 0) == 0)
            return std::strtoull(line.c_str() + 12, nullptr, 10);
    }
    return 0;
#endif
}

int main(int argc, char** argv) {
    const int threads = argc > 1 ? std::atoi(argv[1]) : 8;
    const int ops = argc > 2 ? std::atoi(argv[2]) : 200000;
    const int vbytes = argc > 3 ? std::atoi(argv[3]) : 100;
    if (threads < 1 || ops < 1 || vbytes < 0) return 2;

    namespace fs = std::filesystem;
    const fs::path root = fs::temp_directory_path() / "lsm_io_account";
    std::error_code ec;
    fs::remove_all(root, ec);
    fs::create_directories(root, ec);

    lsm::Options opt;
    opt.db_path = root.string();
    opt.sync_wal = false;               // 判断口径：sync=off 基准
    opt.collect_write_path_stats = true;   // 分段占比（轮转成本量化，段复用决策依据）
    // ★ 与 bench_mt.cpp 完全同一组基准覆盖参数（逐项同值，杜绝口径漂移）：
    opt.level0_trigger = 4;
    opt.memtable_entries = 35000;
    opt.memtable_bytes = 4ull * 1024 * 1024;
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

    const uint64_t io_before = ProcessWriteBytes();
    const auto t0 = Clock::now();
    lsm::Stats stats, mid_stats;
    double write_secs = 0;
    uint64_t io_mid = 0;
    {
        lsm::DB db(opt);
        std::atomic<uint64_t> errors{ 0 };
        std::vector<std::thread> ws;
        for (int t = 0; t < threads; ++t) {
            ws.emplace_back([&, t] {
                for (int i = 0; i < ops; ++i) {
                    if (!db.Put("io_" + std::to_string(t) + "_" + std::to_string(i), val).ok())
                        errors.fetch_add(1, std::memory_order_relaxed);
                }
            });
        }
        for (auto& w : ws) w.join();
        if (errors.load() != 0) { std::fprintf(stderr, "write errors=%llu\n",
            (unsigned long long)errors.load()); return 1; }
        // ★ 写阶段快照：纯写入窗口（不含收尾排空）的 I/O 与耗时——
        // "~50%带宽"判断必须以写阶段口径核验，收尾归并尾巴会稀释均值。
        write_secs = SecsSince(t0);
        io_mid = ProcessWriteBytes();
        mid_stats = db.GetStats();
        // 收尾：显式 Flush+Compact 把全部后台写计入测量窗口（否则析构里的
        // final flush 会漏计）。Compact 排空让 compaction 字节也进窗口。
        if (!db.Flush().ok() || !db.Compact().ok()) return 1;
        stats = db.GetStats();
    }
    const double secs = SecsSince(t0);
    const uint64_t io_after = ProcessWriteBytes();

    // WAL 字节精确推算：v2 每条 = 8B 外层头 + 19B payload 头 + key + value。
    // key = "io_<t>_<i>"，逐线程逐条累加长度。
    uint64_t wal_bytes = 0;
    for (int t = 0; t < threads; ++t) {
        const std::string prefix = "io_" + std::to_string(t) + "_";
        for (int i = 0; i < ops; ++i)
            wal_bytes += 27 + prefix.size() + std::to_string(i).size() + vbytes;
    }

    const double MB = 1024.0 * 1024.0;
    const uint64_t os_bytes = io_after - io_before;
    const uint64_t engine_bytes = wal_bytes + stats.flush_bytes + stats.compaction_output_bytes;
    std::printf("wall=%.2fs ops=%llu throughput=%.0f ops/s\n", secs,
        (unsigned long long)total_ops, total_ops / secs);
    std::printf("[engine] user=%.1fMB wal=%.1fMB flush=%.1fMB compact_out=%.1fMB (in=%.1fMB)\n",
        stats.user_write_bytes / MB, wal_bytes / MB, stats.flush_bytes / MB,
        stats.compaction_output_bytes / MB, stats.compaction_input_bytes / MB);
    std::printf("[engine] disk_total=%.1fMB => %.1f MB/s  WA=%.2fx  peak_util=%.1f%%\n",
        engine_bytes / MB, engine_bytes / MB / secs,
        static_cast<double>(engine_bytes) / std::max<uint64_t>(1, stats.user_write_bytes),
        100.0 * (engine_bytes / MB / secs) / 276.4);
    std::printf("[os]     WriteTransferCount=%.1fMB => %.1f MB/s  WA=%.2fx  peak_util=%.1f%%\n",
        os_bytes / MB, os_bytes / MB / secs,
        static_cast<double>(os_bytes) / std::max<uint64_t>(1, stats.user_write_bytes),
        100.0 * (os_bytes / MB / secs) / 276.4);
    {
        // 写阶段口径：WAL 全量发生在写阶段；flush/compaction 取写阶段快照。
        const uint64_t mid_engine = wal_bytes + mid_stats.flush_bytes +
            mid_stats.compaction_output_bytes;
        const uint64_t mid_os = io_mid - io_before;
        std::printf("[write-phase] secs=%.2f ops/s=%.0f engine=%.1fMB/s os=%.1fMB/s "
            "peak_util=%.1f%% (flushes=%llu compact_out=%.1fMB)\n",
            write_secs, total_ops / write_secs,
            mid_engine / MB / write_secs, mid_os / MB / write_secs,
            100.0 * (mid_os / MB / write_secs) / 276.4,
            (unsigned long long)mid_stats.flushes, mid_stats.compaction_output_bytes / MB);
    }
    std::printf("[meta]   flushes=%llu compactions=%llu slowdowns=%llu stops=%llu\n",
        (unsigned long long)stats.flushes, (unsigned long long)stats.compactions,
        (unsigned long long)stats.write_slowdowns, (unsigned long long)stats.write_stops);
    // DownForce 决策数据：跨层冲突拦截率（仅 max_tasks>1 时有候选）。
    std::printf("[conflict] candidates=%llu blocked=%llu rate=%.1f%%\n",
        (unsigned long long)stats.compaction_conflict_candidates,
        (unsigned long long)stats.compaction_conflict_blocked,
        stats.compaction_conflict_candidates > 0
            ? 100.0 * stats.compaction_conflict_blocked / stats.compaction_conflict_candidates : 0.0);
    // 写放大分层分解：各目标层产出字节与任务数。
    std::printf("[wa-by-level]");
    for (size_t i = 0; i < stats.compaction_output_by_level.size(); ++i) {
        if (stats.compaction_tasks_by_level[i] == 0) continue;
        std::printf(" L%zu=%.1fMB/%llu次", i,
            stats.compaction_output_by_level[i] / MB,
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