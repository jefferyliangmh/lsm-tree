// ============================================================================
// 文件: benchmarks/bench_write_contention.cpp
// 模块: WAL 写争用专项基准（lsm_bench_write_contention）
// 职责: 用 sync_wal(0|1) × 线程数(1/2/4/8) 矩阵定位写路径瓶颈——
//       区分"组提交聚合收益"与"fsync 磁盘物理上限"两种截然不同的约束。
//
// 设计要点:
//   - sync=0 组: WAL 不逐批 fsync，瓶颈在软件路径（写锁/WAL mutex/队列等待）。
//     线程数上升时观察 avg_batch（每批平均记录数）是否随之增大：
//     leader/follower 组提交把并发写聚合成批，avg_batch 越大摊薄越多，
//     这是"聚合收益"的直接证据。
//   - sync=1 组: 每批 FlushFileBuffers/fdatasync。Windows 实测约 1.17ms/次，
//     吞吐被磁盘 fsync 次数钉死（数百~数千 ops/s），加线程只能靠增大
//     avg_batch 摊薄，无法突破物理上限——这是磁盘约束而非代码缺陷。
//     为控制总时长，sync=1 组按线程数递减 ops_per_thread（见 main）。
//   - queue_pct = wal_queue_wait_ns 占总墙钟时间的百分比：follower 等待
//     自己的票号被 leader 发布的时间占比。该值高说明写者在排队等刷盘
//     （sync=1 时正常），sync=0 时该值高则提示组提交协议或锁竞争问题。
//   - memtable 阈值刻意调大（1000 万条 / 1GiB）：整个测试不触发轮转/flush/
//     背压，把测量隔离到纯 WAL 写路径。
//   - bench::ApplyP1Tuning 注入 P1 开关（LSM_P1=1 全开等），可做 A/B。
// 性能相关: 输出 write_lock/memtable_lock/memtable_add/wal_append/wal_mutex/
//           wal_queue/wal_sync 各分段占比与 avg_batch，是 WAL 优化验收的依据。
// 注意事项: db 必须先析构再删目录（~DB 会 Flush→Rotate 创建新 WAL）；
//           平台分支仅限临时目录选择（历史遗留，业务库代码不允许 #ifdef）。
// ============================================================================
#include <atomic>
#include <chrono>
#include <cstdio>
#include <filesystem>
#include <memory>
#include <string>
#include <thread>
#include <vector>
#include "lsm/db.h"
#include "p1_tuning.h"

// 平台分支仅为取系统临时目录（基准辅助代码；库业务代码的平台判断
// 只允许出现在 port/port.h 与 CMakeLists.txt）。
#ifdef _WIN32
#include <windows.h>
#endif

// 功能: 生成并清空一个唯一的基准目录路径（lsm_bench_<n>）。
// 参数: n=目录名后缀。 返回: 绝对路径字符串。
// 注意: 每次 RunBench 复用同名目录，先 remove_all 保证从空库开始。
static std::string FreshPath(const char* n) {
    std::filesystem::path path;
#ifdef _WIN32
    // Windows: 取 %TEMP%（GetTempPathA），避免硬编码盘符。
    char tmp[MAX_PATH] = {};
    ::GetTempPathA(MAX_PATH, tmp);
    path = std::filesystem::path(tmp) / (std::string("lsm_bench_") + n);
#else
    // POSIX: 固定 /tmp。
    path = std::filesystem::path("/tmp") / (std::string("lsm_bench_") + n);
#endif
    std::error_code ec;
    std::filesystem::remove_all(path, ec);
    return path.string();
}

// 功能: 跑一组 (threads, sync) 组合：并发写 → 输出吞吐与写路径分段占比。
// 参数: threads=写线程数; sync=是否每批 fsync; ops_per_thread=每线程写次数。
// 线程安全: 本函数串行调用；内部 DB 由多线程并发 Put。
static void RunBench(int threads, bool sync, int ops_per_thread) {
    lsm::Options opt;
    opt.db_path = FreshPath("wc");
    // 关键: 阈值调到 1000 万条 / 1GiB（默认 40 万条 / 64MiB），远超本测试
    // 最大 16 万条写入 → 全程零轮转/零 flush/零背压，测的是纯 WAL 写路径。
    opt.memtable_entries = 10'000'000;
    opt.memtable_bytes = 1ull * 1024 * 1024 * 1024;
    opt.sync_wal = sync;
    opt.collect_write_path_stats = true;   // 本基准就是要看分段诊断，恒开
    // P1 环境变量注入（LSM_P1=1 全开；未设置时保持库默认全关）。
    bench::ApplyP1Tuning(&opt);

    // db 必须在 remove_all 之前完成析构。否则 ~DB 中的 Flush() →
    // RotateMemtable() 会尝试在已被删除的目录里创建新 WAL，产生
    // "failed to remove unopened WAL" / "final flush failed" 的 IOError
    // 噪声（不影响正确性，但误导观察者）。
    {
        lsm::DB db(opt);
        const int total_ops = threads * ops_per_thread;

        auto t0 = std::chrono::steady_clock::now();
        std::vector<std::thread> workers;
        // 循环: 启动 threads 个写线程；键空间按线程号隔离（k<t>_<i>），
        // 值统一 "value"——本基准只测写路径耗时，不做读校验。
        for (int t = 0; t < threads; ++t) {
            workers.emplace_back([&db, t, ops_per_thread] {
                // 循环: 连续 Put，不采样延迟（分段占比由引擎插桩提供）。
                for (int i = 0; i < ops_per_thread; ++i) {
                    std::string key = "k" + std::to_string(t) + "_" + std::to_string(i);
                    db.Put(key, "value");
                }
                });
        }
        // 等全部线程结束再停表：口径含最慢线程收尾。
        for (auto& th : workers) th.join();
        auto elapsed_us = std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::steady_clock::now() - t0).count();

        const double ops_per_sec = static_cast<double>(total_ops) * 1e6 / elapsed_us;

        auto s = db.GetStats();
        const auto& wp = s.write_path;
        // 占比分母 = 墙钟总时长(ns)。注意各分段是"所有线程累计耗时"，
        // 多线程下各项之和可以超过 100%（并行重叠），占比只用于横向比较
        // 同一项随线程数/sync 的变化趋势。
        const double total_ns = static_cast<double>(elapsed_us) * 1000.0;

        std::printf("threads=%d sync=%d ops=%d elapsed_us=%lld ops/s=%.0f\n",
            threads, sync ? 1 : 0, total_ops, (long long)elapsed_us, ops_per_sec);
        // 软件路径三项：写锁等待 / memtable 锁等待 / memtable 插入。
        // SkipList 分片后 memtable_lock 应≈0；write_lock 高说明独占区过长。
        std::printf("  write_lock_wait=%.1f%% memtable_lock_wait=%.1f%% "
            "memtable_add=%.1f%%\n",
            100.0 * wp.write_lock_wait_ns / total_ns,
            100.0 * wp.memtable_lock_wait_ns / total_ns,
            100.0 * wp.memtable_add_ns / total_ns);
        // WAL 四项：append 总耗时 / 组提交 mutex 等待 / 队列(票号)等待 / fsync。
        // queue_pct 即 wal_queue_wait 占比：follower 等 leader 发布自己票号的
        // 时间。sync=1 时高属正常（等刷盘）；sync=0 时高提示协议/锁问题。
        std::printf("  wal_append=%.1f%% wal_mutex_wait=%.1f%% wal_queue_wait=%.1f%% wal_sync=%.1f%%\n",
            100.0 * wp.wal_append_ns / total_ns,
            100.0 * wp.wal_mutex_wait_ns / total_ns,
            100.0 * wp.wal_queue_wait_ns / total_ns,
            100.0 * wp.wal_sync_ns / total_ns);
        // wal_append_io = leader 实际写盘系统调用（累计墙钟，多线程下可 >100%）。
        // 与 wal_append 的差 = 「编码 + 取号 + 等 done」的软件开销——8 线程下
        // 两者分离才能归因「等 done 放大」还是「写盘成本」。
        std::printf("  wal_append_io=%.1f%%\n",
            100.0 * wp.wal_append_io_ns / total_ns);
        // avg_batch = records/batches：一次刷盘聚合的平均记录数（组提交收益
        // 核心指标）。线程越多聚合越大；若优化后 avg_batch 反降（如 3.25→1.90），
        // 说明批聚合被破坏（历史缺陷：cv 路径误加排空防护导致 leader 串行独揽）。
        std::printf("  wal_batches=%llu wal_records=%llu avg_batch=%.1f\n",
            (unsigned long long)wp.wal_batches,
            (unsigned long long)wp.wal_records,
            wp.wal_batches > 0 ? (double)wp.wal_records / wp.wal_batches : 0.0);
    }
    // db 已析构，目录仍完整，可以安全删除

    std::error_code ec;
    std::filesystem::remove_all(opt.db_path, ec);
}

// 功能: 依次跑 sync0/sync1 × t1/t2/t4/t8 测量矩阵。
// 返回: 恒 0（本基准只输出观测数据，不做正确性断言）。
int main() {
    // sync_wal=false：完整 1/2/4/8 线程各 200000 次（测量窗口秒级，
    // 避免短窗口云盘抖动主导结论；20000 条时 t1 仅 ~30ms 噪声过大）。
    // 循环: 线程数翻倍序列，观察 avg_batch 与 queue_pct 随并发度的变化，
    // 验证组提交聚合收益（软件路径，无磁盘约束）。
    std::printf("=== sync_wal=false ===\n");
    for (int threads : {1, 2, 4, 8})
        RunBench(threads, false, 200000);

    // sync_wal=true：Windows FlushFileBuffers 约 1.17ms/次，原版 leader 模型
    // 8 线程 avg_batch≈3，16 万次写入需要约 5 万次 fsync ≈ 60 秒，加上
    // leader 争抢可能超过 100 秒。用更小的 ops_per_thread 让 8 线程在
    // 可接受时间内完成，仍能观测 wal_mutex_wait / wal_queue_wait / avg_batch。
    std::printf("=== sync_wal=true "
        "(ops scaled down to bound Windows fsync cost; "
        "per-thread ops shown in ops= field) ===\n");
    // 每线程次数递减（50000/50000/30000/15000）：总写入量 5 万/10 万/12 万/12 万，
    // 让各组 fsync 总次数与总时长可控（约 1.17ms/次 × 数千批；云端 fsync
    // 快得多，窗口也在秒级）。
    // 口径差异不影响结论——本组比较的是 ops/s 与 avg_batch 的相对趋势，
    // 不是绝对工作量；每组实际 ops 在输出 ops= 字段中明示。
    RunBench(1, true, 50000);
    RunBench(2, true, 50000);
    RunBench(4, true, 30000);
    RunBench(8, true, 15000);
    return 0;
}