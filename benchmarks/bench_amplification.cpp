// ============================================================================
// 文件: benchmarks/bench_amplification.cpp
// 模块: 放大系数对比基准（lsm_bench_amp）
// 职责: 在 5 种配置组合（leveled / size-tiered / hybrid-standard / hybrid-adaptive / leveled+simd）下
//       测量写放大 WA、读放大 RA、空间放大 SA 与 Bloom 假阳性率 FPR，
//       并输出写/读吞吐与 p99 延迟，用于 compaction 策略与 filter 选型。
//
// 设计要点:
//   - 口径定义（与输出一致）:
//     WA = (flush 字节 + compaction 输出字节) / 用户写入字节；
//     RA = 读阶段同步 SST 逻辑块读取数 / Get 次数；
//     SA = 数据库目录总字节 / 用户写入字节；
//     FPR = filter 假阳性 / (假阳性 + 正确拒绝)。
//   - 小阈值放大观察: 每行 MemTable entries 动态设为约 keys/4（至少 100）/1MiB，
//     SST 256KiB、L1 1MiB。每行至少产生 4 代 MemTable，使 L0 trigger/fanout=4
//     能执行真实归并；读阶段前等待维护工单排空，避免 compaction I/O 污染 RA。
//   - RA 同时报告读阶段 block-cache lookup/hit/miss 增量；零 block reads 与全热缓存
//     不等于测量失败，但不能只按吞吐数值推断冷读或存储读放大。
//   - 读负载 10% 未命中（i%10==0 查 miss- 键）：给 Bloom 拦截路径施压，
//     FPR 才有统计意义。
//   - 每行配置独立目录 + EngineCounters::Reset()，行际计数互不污染。
// 性能相关: sync_wal=false、pipelined_compaction_io=true（读下一块与写
//           上一块重叠）；hybrid_write_heavy_ratio=2.0 让写密集负载走 tiered。
// 注意事项: 延迟采样在每 32 次操作的窗口末尾取 1 个（((i+1)&31)==0）；行数固定 5。
// ============================================================================
#include <algorithm>
#include "bench_temp_dir.h"
#include "bench_stats.h"
#include <charconv>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <limits>
#include <string>
#include <thread>
#include <vector>
#include "lsm/db.h"
#include "lsm/metrics.h"

// 功能: 严格解析十进制整数，拒绝非法字符、越界与整数溢出。
static bool ParseBoundedInt(const char* text, int minimum, int maximum, int* value) {
    if (!text || !value) return false;
    const char* end = text;
    while (*end != '\0') ++end;
    int parsed = 0;
    const auto result = std::from_chars(text, end, parsed);
    if (result.ec != std::errc{} || result.ptr != end ||
        parsed < minimum || parsed > maximum) return false;
    *value = parsed;
    return true;
}

// 功能: 返回自 t0 起经过的秒数。
static double Secs(std::chrono::steady_clock::time_point t0) {
    return std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count();
}

// 功能: 取样本的第 p 分位（最近下标，不插值）；空样本返回 0。
static uint64_t Percentile(std::vector<uint64_t> samples, double p) {
    if (samples.empty()) return 0;
    std::sort(samples.begin(), samples.end());
    // 最近秩定义：rank=ceil(p*N)，下标 rank-1；避免 floor(p*(N-1)) 系统性偏低。
    const size_t rank = std::max<size_t>(1,
        static_cast<size_t>(std::ceil(p * static_cast<double>(samples.size()))));
    return samples[std::min(samples.size() - 1, rank - 1)];
}

// 功能: 等待后台 Flush/Compaction 工单全部排空，且至少执行过真实 Compaction。
// 口径: submitted == started == completed，队列/在途/immutable/pending 均归零；
//       另要求实际 compaction 次数与输出字节相对基线增长，避免把 no-op 任务当作归并。
static bool WaitForCompactionQuiescence(lsm::DB& db, const lsm::Stats& baseline,
    lsm::Stats* snapshot, int level0_trigger, int timeout_ms = 30000) {
    if (!snapshot || timeout_ms <= 0) return false;
    const auto deadline = std::chrono::steady_clock::now() +
        std::chrono::milliseconds(timeout_ms);
    unsigned stable_idle_observations = 0;
    while (std::chrono::steady_clock::now() < deadline) {
        // 轮询期间后台生产者仍可能运行；这里只读取队列/计数状态，必须使用弱一致快照。
        const lsm::Stats current = db.GetStats();
        const bool flush_tasks_closed =
            current.flush_tasks_submitted == current.flush_tasks_started &&
            current.scheduler_flush_tasks == current.flush_tasks_submitted;
        const bool compaction_tasks_closed =
            current.compaction_tasks_submitted == current.compaction_tasks_started &&
            current.scheduler_compaction_tasks == current.compaction_tasks_submitted;
        const size_t l0_files = current.level_files.empty() ? 0 : current.level_files[0];
        const bool maintenance_idle =
            bench::IsMaintenanceIdle(current) &&
            level0_trigger > 0 && l0_files < static_cast<size_t>(level0_trigger) &&
            flush_tasks_closed && compaction_tasks_closed;
        const bool actual_compaction =
            current.compactions > baseline.compactions &&
            current.compaction_output_bytes > baseline.compaction_output_bytes;
        // GetStats() is weakly consistent. Require repeated idle observations,
        // then capture a quiescent snapshot at the completed drain boundary.
        stable_idle_observations = (maintenance_idle && actual_compaction)
            ? stable_idle_observations + 1 : 0;
        if (stable_idle_observations >= 3) {
            // 对静止快照再次核对所有队列/年龄/提交计数；若轮询与最终采样之间
            // 出现调度竞态，则继续等待，不能把一次瞬时 idle 直接当成成功排空。
            *snapshot = db.GetStats(true);
            const size_t settled_l0 = snapshot->level_files.empty()
                ? 0 : snapshot->level_files[0];
            const bool settled_compaction =
                snapshot->compactions > baseline.compactions &&
                snapshot->compaction_output_bytes > baseline.compaction_output_bytes;
            if (bench::IsMaintenanceIdle(*snapshot) &&
                settled_l0 < static_cast<size_t>(level0_trigger) && settled_compaction)
                return true;
            stable_idle_observations = 0;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    // Timeout means maintenance may still be active; retain a weak diagnostic snapshot.
    *snapshot = db.GetStats();
    return false;
}

// 功能: 递归统计目录下所有常规文件字节数（空间放大 SA 的分子）。
// 注意: 含 WAL/MANIFEST/CURRENT 等全部文件，口径是"磁盘占用"而非纯 SST。
static bool DirectoryBytes(const std::filesystem::path& path, uint64_t* result) {
    if (!result) return false;
    uint64_t total = 0;
    std::error_code ec;
    for (auto it = std::filesystem::recursive_directory_iterator(path, ec);
        !ec && it != std::filesystem::recursive_directory_iterator(); it.increment(ec)) {
        if (ec) return false;
        if (it->is_regular_file(ec)) {
            if (ec) return false;
            const uint64_t size = it->file_size(ec);
            if (ec || size > UINT64_MAX - total) return false;
            total += size;
        }
    }
    if (ec) return false;
    *result = total;
    return true;
}

// 一行配置 = 一种 (compaction 策略, memtable 实现, filter 类型) 组合。
struct Row {
    const char* style;               // 行名（也是子目录名）
    lsm::CompactionStyle compaction; // leveled / size-tiered / hybrid
    lsm::MemTableType memtable;      // skiplist / append-only-simd
    lsm::FilterKind filter;          // standard / adaptive / learned bloom
};

// 功能: 对一行配置执行 写入→Flush→读(含 10% miss)→Compact→统计放大系数。
// 参数: row=配置; keys=写键数; reads=读次数; root=基准根目录。
static bool RunRow(const Row& row, int keys, int reads, const std::filesystem::path& root) {
    const auto path = root / row.style;
    std::error_code ec;
    std::filesystem::remove_all(path, ec);
    if (ec) {
        std::fprintf(stderr, "cannot clear benchmark row directory %s: %s\n",
            path.string().c_str(), ec.message().c_str());
        return false;
    }
    // 全局引擎计数器清零：本行的 block_reads/filter 计数不受上一行污染。
    lsm::EngineCounters::Reset();

    lsm::Options opt;
    opt.db_path = path.string();
    opt.compaction_style = row.compaction;
    opt.memtable_type = row.memtable;
    opt.filter_kind = row.filter;
    // 小阈值组（远小于库默认）：把自动轮转阈值设在本轮总写入量之上，
    // 由四个明确的前台 Flush 批次各固化一张 MemTable/SST。
    // 这样五种配置使用完全相同的 Flush 触发边界，不再依赖后台自动轮转与
    // 最后一笔 Put/显式 Flush 的竞态；输出会明确标记为 foreground_explicit。
    // 256KiB SST、1MiB L1 保留小工作集放大观察能力，level0_trigger/fanout=4。
    opt.memtable_entries = static_cast<size_t>(keys) + 1;
    // 确保本基准不会在四个显式批次之间因字节阈值或 WAL 阈值自动轮转。
    opt.memtable_bytes = std::max<uint64_t>(1ull << 20,
        static_cast<uint64_t>(keys) * 1024 + 1);
    opt.max_wal_bytes = 0;                   // 关闭 WAL 字节阈值轮转，Flush 代数只由本基准显式批次决定。
    opt.max_file_size = std::max<uint64_t>(256 * 1024,
        static_cast<uint64_t>(keys) * 64);    // 至少 256KiB，并随最大输入规模扩展以容纳单批 SST。
    opt.level0_trigger = 4;                  // 同默认
    opt.tiered_fanout = 4;                   // tiered 同层攒 4 个文件才合并晋升
    opt.max_bytes_for_level_base = 1ull << 20;  // L1 1MiB（默认 64MiB）
    opt.block_cache_capacity = 8ull << 20;   // 8MiB：小缓存，让 RA 反映真实块读
    opt.pipelined_compaction_io = true;      // 归并读写流水线（库默认即 true）
    opt.sync_wal = false;                    // 基准口径：不逐批 fsync
    opt.hybrid_write_heavy_ratio = 2.0;      // 默认 4.0；调低使本写密集负载
                                             // 的 hybrid 年轻层确定走 tiered

    std::vector<uint64_t> write_latency_ns;
    std::vector<uint64_t> read_latency_ns;
    write_latency_ns.reserve(static_cast<size_t>(keys / 32));
    read_latency_ns.reserve(static_cast<size_t>(reads / 32));

    double write_put_sec = 0;
    double flush_sec = 0;
    double maintenance_drain_sec = 0;
    double read_sec = 0;
    uint64_t measured_flushes = 0;
    uint64_t measured_compactions = 0;
    uint64_t measured_compaction_output_bytes = 0;
    size_t settled_l0_files = 0;
    lsm::Stats st;
    uint64_t read_stage_block_reads = 0, read_stage_filter_lookups = 0;
    uint64_t read_filter_false_positives = 0, read_filter_rejects = 0;
    uint64_t block_reads_before_gets = 0, gets_before_gets = 0;
    uint64_t read_stage_cache_lookups = 0, read_stage_cache_hits = 0, read_stage_cache_misses = 0;
    {
        lsm::DB db(opt);
        const lsm::Stats maintenance_baseline = db.GetStats(true);
        // 四个相同大小的写入批次；Put 计时不包含显式 Flush 时间。
        // 每批同步调用一次 Flush，确保实际输出四张 SST，且触发方式在各行一致。
        const int flush_batches = 4;
        const int batch_size = (keys + flush_batches - 1) / flush_batches;
        const auto write_started = std::chrono::steady_clock::now();
        auto put_segment_started = write_started;
        uint64_t explicit_flushes = 0;
        for (int i = 0; i < keys; ++i) {
            const bool sample = ((i + 1) & 31) == 0;
            const auto op = sample ? std::chrono::steady_clock::now()
                : std::chrono::steady_clock::time_point{};
            char key_buffer[32];
            std::snprintf(key_buffer, sizeof(key_buffer), "k%08d", i);
            const std::string key(key_buffer);
            const auto put_status = db.Put(key, "value-" + std::to_string(i));
            if (sample) {
                write_latency_ns.push_back(static_cast<uint64_t>(
                    std::chrono::duration_cast<std::chrono::nanoseconds>(
                        std::chrono::steady_clock::now() - op).count()));
            }
            if (!put_status.ok()) {
                std::fprintf(stderr, "put failed at %d\n", i);
                return false;
            }
            if (((i + 1) % batch_size) == 0 || i + 1 == keys) {
                write_put_sec += std::chrono::duration<double>(
                    std::chrono::steady_clock::now() - put_segment_started).count();
                const auto flush_started = std::chrono::steady_clock::now();
                const auto flush_status = db.Flush();
                flush_sec += Secs(flush_started);
                if (!flush_status.ok()) {
                    std::fprintf(stderr, "explicit flush batch %llu failed: %s\n",
                        static_cast<unsigned long long>(explicit_flushes + 1),
                        flush_status.ToString().c_str());
                    return false;
                }
                ++explicit_flushes;
                const auto after_flush = db.GetStats();
                if (after_flush.flushes != maintenance_baseline.flushes + explicit_flushes) {
                    std::fprintf(stderr,
                        "explicit flush accounting mismatch: batch=%llu expected_total=%llu actual_total=%llu\n",
                        static_cast<unsigned long long>(explicit_flushes),
                        static_cast<unsigned long long>(maintenance_baseline.flushes + explicit_flushes),
                        static_cast<unsigned long long>(after_flush.flushes));
                    return false;
                }
                put_segment_started = std::chrono::steady_clock::now();
            }
        }
        if (explicit_flushes != static_cast<uint64_t>(flush_batches)) {
            std::fprintf(stderr, "explicit flush batch count mismatch: expected=4 actual=%llu\n",
                static_cast<unsigned long long>(explicit_flushes));
            return false;
        }
        if (!(write_put_sec > 0.0) || !std::isfinite(write_put_sec) ||
            !(flush_sec > 0.0) || !std::isfinite(flush_sec)) {
            std::fprintf(stderr, "write/flush measurement window has non-positive duration\n");
            return false;
        }

        // Flush 到至少四个 L0 SST 后，等待触发阈值对应的真实后台归并完成。
        // 此等待窗口单独报告，不混入 Put 吞吐、Put P99 或 Get RA。
        const auto maintenance_started = std::chrono::steady_clock::now();
        lsm::Stats maintenance_stats;
        if (!WaitForCompactionQuiescence(
                db, maintenance_baseline, &maintenance_stats, opt.level0_trigger)) {
            std::fprintf(stderr,
                "real compaction did not quiesce: flush=%llu/%llu/%llu compaction=%llu/%llu/%llu "
                "backlog=%zu/%zu inflight=%zu/%zu pending=%llu immutable=%zu compact_out=%llu\n",
                static_cast<unsigned long long>(maintenance_stats.scheduler_flush_tasks),
                static_cast<unsigned long long>(maintenance_stats.flush_tasks_started),
                static_cast<unsigned long long>(maintenance_stats.flush_tasks_submitted),
                static_cast<unsigned long long>(maintenance_stats.scheduler_compaction_tasks),
                static_cast<unsigned long long>(maintenance_stats.compaction_tasks_started),
                static_cast<unsigned long long>(maintenance_stats.compaction_tasks_submitted),
                maintenance_stats.flush_backlog_depth,
                maintenance_stats.compaction_backlog_depth,
                maintenance_stats.flush_tasks_inflight,
                maintenance_stats.compaction_tasks_inflight,
                static_cast<unsigned long long>(maintenance_stats.pending_compaction_bytes),
                maintenance_stats.immutable_memtables,
                static_cast<unsigned long long>(maintenance_stats.compaction_output_bytes));
            return false;
        }
        maintenance_drain_sec = Secs(maintenance_started);
        if (!(maintenance_drain_sec > 0.0) || !std::isfinite(maintenance_drain_sec)) {
            std::fprintf(stderr, "maintenance drain duration unavailable\n");
            return false;
        }
        measured_flushes = maintenance_stats.flushes - maintenance_baseline.flushes;
        if (measured_flushes != 4) {
            std::fprintf(stderr,
                "amplification workload flush count mismatch: expected=4 actual=%llu\n",
                static_cast<unsigned long long>(measured_flushes));
            return false;
        }
        measured_compactions = maintenance_stats.compactions - maintenance_baseline.compactions;
        measured_compaction_output_bytes =
            maintenance_stats.compaction_output_bytes - maintenance_baseline.compaction_output_bytes;

        // 预生成查询 key 和期望值，避免把字符串格式化/分配计入 Get 吞吐与延迟。
        std::vector<std::string> read_keys;
        std::vector<std::string> expected_read_values;
        read_keys.reserve(static_cast<size_t>(reads));
        expected_read_values.reserve(static_cast<size_t>(reads));
        for (int i = 0; i < reads; ++i) {
            const bool want_miss = (i % 10) == 0;
            if (want_miss) {
                // 在已有键的排序区间内部构造不存在键：k00000123x 位于
                // k00000123 与 k00000124 之间，避免 key-range 检查绕过 Bloom。
                const int anchor = 1 + static_cast<int>(
                    (static_cast<uint64_t>(i) * 104729ULL + 17ULL) %
                    static_cast<uint64_t>(keys - 2));
                char miss_buffer[40];
                std::snprintf(miss_buffer, sizeof(miss_buffer), "k%08dx", anchor);
                read_keys.emplace_back(miss_buffer);
                expected_read_values.emplace_back();
            } else {
                const int key_index = i % keys;
                char key_buffer[32];
                std::snprintf(key_buffer, sizeof(key_buffer), "k%08d", key_index);
                read_keys.emplace_back(key_buffer);
                expected_read_values.push_back("value-" + std::to_string(key_index));
            }
        }
        const lsm::Stats read_before = db.GetStats(true);
        const size_t read_before_l0 =
            read_before.level_files.empty() ? 0 : read_before.level_files[0];
        if (read_before_l0 >= static_cast<size_t>(opt.level0_trigger) ||
            read_before.pending_compaction_bytes != 0 ||
            read_before.immutable_memtables != 0 ||
            read_before.flush_backlog_depth != 0 || read_before.flush_tasks_inflight != 0 ||
            read_before.compaction_backlog_depth != 0 || read_before.compaction_tasks_inflight != 0) {
            std::fprintf(stderr,
                "read phase entered with eligible maintenance: L0=%zu trigger=%d pending=%llu\n",
                read_before_l0, opt.level0_trigger,
                static_cast<unsigned long long>(read_before.pending_compaction_bytes));
            return false;
        }
        settled_l0_files = read_before_l0;
        block_reads_before_gets = read_before.block_reads;
        gets_before_gets = read_before.gets;
        std::string value;
        int missing = 0;
        const lsm::Stats filter_before = read_before;
        // 读窗口在基线快照与所有查询准备完成后开始，只覆盖 Get + 校验循环。
        const auto read_started = std::chrono::steady_clock::now();
        // 单次流式读窗口不做预热；10% 不存在键用于观察 Bloom reject/FPR。
        for (int i = 0; i < reads; ++i) {
            const bool sample = ((i + 1) & 31) == 0;
            const auto op = sample ? std::chrono::steady_clock::now()
                : std::chrono::steady_clock::time_point{};
            const bool want_miss = (i % 10) == 0;
            auto status = db.Get(read_keys[static_cast<size_t>(i)], &value);
            // 校验分支: miss 查询必须 NotFound；命中查询必须 OK。
            // 违例计入 missing 并在行尾告警（不中断，保证矩阵跑完）。
            if (want_miss) {
                if (!status.IsNotFound()) ++missing;
            } else if (!status.ok() || value != expected_read_values[static_cast<size_t>(i)]) {
                ++missing;
            }
            if (sample) {
                read_latency_ns.push_back(static_cast<uint64_t>(
                    std::chrono::duration_cast<std::chrono::nanoseconds>(
                        std::chrono::steady_clock::now() - op).count()));
            }
        }
        read_sec = Secs(read_started);
        if (!(read_sec > 0.0) || !std::isfinite(read_sec)) {
            std::fprintf(stderr, "read measurement window has non-positive duration\n");
            return false;
        }
        // 在 Compact 前捕获读阶段快照，避免把归并迭代器读取混入 RA 分子。
        const lsm::Stats filter_after = db.GetStats(true);
        if (filter_after.block_reads < block_reads_before_gets ||
            filter_after.gets < gets_before_gets ||
            filter_after.gets - gets_before_gets != static_cast<uint64_t>(reads) ||
            filter_after.block_read_bytes < filter_before.block_read_bytes ||
            filter_after.block_cache_lookups < filter_before.block_cache_lookups ||
            filter_after.block_cache_hits < filter_before.block_cache_hits ||
            filter_after.block_cache_misses < filter_before.block_cache_misses ||
            filter_after.filter_lookups < filter_before.filter_lookups ||
            filter_after.filter_false_positives < filter_before.filter_false_positives ||
            filter_after.filter_rejects < filter_before.filter_rejects ||
            filter_after.level_files != filter_before.level_files ||
            filter_after.flushes != filter_before.flushes ||
            filter_after.compactions != filter_before.compactions ||
            filter_after.flush_bytes != filter_before.flush_bytes ||
            filter_after.compaction_output_bytes != filter_before.compaction_output_bytes ||
            filter_after.pending_compaction_bytes != 0 ||
            filter_after.immutable_memtables != 0 ||
            filter_after.flush_backlog_depth != 0 || filter_after.flush_tasks_inflight != 0 ||
            filter_after.compaction_backlog_depth != 0 || filter_after.compaction_tasks_inflight != 0 ||
            filter_after.flush_tasks_submitted != filter_before.flush_tasks_submitted ||
            filter_after.flush_tasks_started != filter_before.flush_tasks_started ||
            filter_after.scheduler_flush_tasks != filter_before.scheduler_flush_tasks ||
            filter_after.compaction_tasks_submitted != filter_before.compaction_tasks_submitted ||
            filter_after.compaction_tasks_started != filter_before.compaction_tasks_started ||
            filter_after.scheduler_compaction_tasks != filter_before.scheduler_compaction_tasks) {
            std::fprintf(stderr, "read-stage statistics counter regressed\n");
            return false;
        }
        read_stage_block_reads = filter_after.block_reads - block_reads_before_gets;
        read_stage_cache_lookups =
            filter_after.block_cache_lookups - filter_before.block_cache_lookups;
        read_stage_cache_hits =
            filter_after.block_cache_hits - filter_before.block_cache_hits;
        read_stage_cache_misses =
            filter_after.block_cache_misses - filter_before.block_cache_misses;
        if (read_stage_cache_lookups != read_stage_cache_hits + read_stage_cache_misses) {
            std::fprintf(stderr, "read-stage cache lookup accounting mismatch\n");
            return false;
        }
        read_stage_filter_lookups = filter_after.filter_lookups - filter_before.filter_lookups;
        read_filter_false_positives = filter_after.filter_false_positives -
            filter_before.filter_false_positives;
        read_filter_rejects = filter_after.filter_rejects - filter_before.filter_rejects;
        if (write_latency_ns.size() != static_cast<size_t>(keys / 32) ||
            read_latency_ns.size() != static_cast<size_t>(reads / 32)) {
            std::fprintf(stderr,
                "latency sample accounting mismatch write=%zu/%d read=%zu/%d\n",
                write_latency_ns.size(), keys / 32, read_latency_ns.size(), reads / 32);
            return false;
        }
        if (missing) {
            std::fprintf(stderr, "unexpected read mismatches: %d\n", missing);
            return false;
        }
        // 读窗口后不再调用 Compact：归并已在读阶段之前排空；最终 WA 使用该静止快照。
        st = filter_after;
        if (st.compactions != maintenance_baseline.compactions + measured_compactions ||
            st.compaction_output_bytes != maintenance_baseline.compaction_output_bytes +
                measured_compaction_output_bytes) {
            std::fprintf(stderr, "read phase changed settled compaction totals\n");
            return false;
        }
    }

    // 放大系数计算（分母防 0：无写入/无读时按 1 处理）。
    uint64_t space = 0;
    if (!DirectoryBytes(path, &space)) {
        std::fprintf(stderr, "directory byte accounting failed\n");
        return false;
    }
    if (st.user_write_bytes == 0) {
        std::fprintf(stderr, "user_write_bytes is zero; amplification denominator unavailable\n");
        return false;
    }
    const double user = static_cast<double>(st.user_write_bytes);
    // SST_WA: SST flush + compaction 输出 / 用户字节；不包含 WAL。
    const double sst_write_bytes = static_cast<double>(st.flush_bytes) +
        static_cast<double>(st.compaction_output_bytes);
    const double sst_write_amp = sst_write_bytes / user;
    // SA: 目录占用 / 用户字节（含 WAL/MANIFEST 与多版本冗余）。
    const double space_amp = static_cast<double>(space) / user;
    // RA: 读阶段同步 SST 逻辑块读取数 / Get 次数；不包含 Compact 的读取。
    const double read_amp = static_cast<double>(read_stage_block_reads) /
        static_cast<double>(reads == 0 ? 1 : reads);
    // FPR: 假阳性 / (假阳性 + 正确拒绝)——只在"键不存在"的 filter 查询中统计。
    if (read_filter_false_positives >
        (std::numeric_limits<uint64_t>::max)() - read_filter_rejects) {
        std::fprintf(stderr, "Bloom filter decision counter sum overflowed\n");
        return false;
    }
    const uint64_t fpr_den = read_filter_false_positives + read_filter_rejects;
    if (fpr_den > read_stage_filter_lookups) {
        std::fprintf(stderr,
            "Bloom filter decision accounting exceeds lookups: decisions=%llu lookups=%llu\n",
            static_cast<unsigned long long>(fpr_den),
            static_cast<unsigned long long>(read_stage_filter_lookups));
        return false;
    }
    const uint64_t expected_missing_queries =
        (static_cast<uint64_t>(reads) + 9) / 10;
    const uint64_t minimum_filter_decisions = (expected_missing_queries + 1) / 2;
    if (fpr_den < minimum_filter_decisions) {
        std::fprintf(stderr,
            "Bloom filter probe coverage too low: decisions=%llu expected_missing=%llu minimum=%llu "
            "rejects=%llu false_positives=%llu\n",
            static_cast<unsigned long long>(fpr_den),
            static_cast<unsigned long long>(expected_missing_queries),
            static_cast<unsigned long long>(minimum_filter_decisions),
            static_cast<unsigned long long>(read_filter_rejects),
            static_cast<unsigned long long>(read_filter_false_positives));
        return false;
    }

    const double fpr =
        static_cast<double>(read_filter_false_positives) / static_cast<double>(fpr_den);

    std::printf("%-14s %-18s %-16s write_put=%7.0f op/s p99=%8llu ns "
        "samples=%zu interval=32 window=Put_loop_including_key_value_construction "
        "flush=%6.3f s flush_trigger=foreground_explicit_batches flush_batches=4 "
        "post_flush_maintenance_drain=%6.3f s measured_flushes=%llu measured_compactions=%llu measured_compact_out=%llu "
        "L0_files=%zu L0_static_during_read=1 "
        "read_get_validate=%7.0f op/s p99=%8llu ns samples=%zu interval=32 "
        "RA_cache_lookups=%llu RA_cache_hits=%llu RA_cache_misses=%llu "
        "SST_WA=%.2f RA=%.3f SA=%.2f FPR=%s FPR_probes=%llu "
        "filter_lookups=%llu filter_fp=%llu filter_rejects=%llu user_bytes=%llu flush_bytes=%llu "
        "compact_out=%llu space_bytes=%llu read_block_reads=%llu get_ops=%d prefetch=%llu stats_consistency=weakly_consistent maintenance=idle\n",
        row.style, st.memtable_type.c_str(), st.filter_kind.c_str(),
        keys / write_put_sec,
        static_cast<unsigned long long>(Percentile(write_latency_ns, 0.99)),
        write_latency_ns.size(), flush_sec, maintenance_drain_sec,
        static_cast<unsigned long long>(measured_flushes),
        static_cast<unsigned long long>(measured_compactions),
        static_cast<unsigned long long>(measured_compaction_output_bytes),
        settled_l0_files,
        reads / read_sec,
        static_cast<unsigned long long>(Percentile(read_latency_ns, 0.99)),
        read_latency_ns.size(),
        static_cast<unsigned long long>(read_stage_cache_lookups),
        static_cast<unsigned long long>(read_stage_cache_hits),
        static_cast<unsigned long long>(read_stage_cache_misses),
        sst_write_amp, read_amp, space_amp,
        std::to_string(fpr).c_str(),
        static_cast<unsigned long long>(fpr_den),
        static_cast<unsigned long long>(read_stage_filter_lookups),
        static_cast<unsigned long long>(read_filter_false_positives),
        static_cast<unsigned long long>(read_filter_rejects),
        static_cast<unsigned long long>(st.user_write_bytes),
        static_cast<unsigned long long>(st.flush_bytes),
        static_cast<unsigned long long>(st.compaction_output_bytes),
        static_cast<unsigned long long>(space),
        static_cast<unsigned long long>(read_stage_block_reads), reads,
        static_cast<unsigned long long>(st.prefetch_blocks));
    std::filesystem::remove_all(path, ec);
    return !ec;
}

// 功能: 入口。依次跑 5 行配置组合并输出放大系数矩阵。
// 参数: argv[1]=键数(默认 4000) argv[2]=读次数(默认 4000)，范围 keys:400..1000000, reads:100..1000000。
// 返回: 任一配置行失败时非零退出。
int main(int argc, char** argv) {
    int keys = 4000;
    int reads = 4000;
    if (argc > 3 || (argc > 1 && !ParseBoundedInt(argv[1], 400, 1000000, &keys)) ||
        (argc > 2 && !ParseBoundedInt(argv[2], 100, 1000000, &reads))) {
        std::fprintf(stderr,
            "usage: %s [keys:400..1000000] [reads:100..1000000]\n", argv[0]);
        return 2;
    }

    std::filesystem::path root;
    std::error_code root_error;
    if (!bench::CreateUniqueTempDirectory("lsm_amp_bench", &root, &root_error)) {
        std::fprintf(stderr, "cannot create exclusive amplification benchmark root: %s\n",
            root_error.message().c_str());
        return 1;
    }
    bench::ScopedDirectoryCleanup root_cleanup(root);
    std::printf("amplification bench keys=%d reads=%d\n", keys, reads);
    std::printf("WA=(flush+compaction bytes)/user bytes; RA=synchronous logical SST block reads during Get/get; "
        "SA=directory bytes/user bytes\n");

    // 对照矩阵：前三行固定 SkipList + Standard Bloom，隔离比较三种 Compaction；
    // hybrid-standard vs hybrid-adaptive 单独隔离 Filter；最后一行是 SIMD + Learned Bloom 组合参照。
    const Row rows[] = {
        { "leveled", lsm::CompactionStyle::kLeveled, lsm::MemTableType::kSkipList,
            lsm::FilterKind::kStandardBloom },
        { "size-tiered", lsm::CompactionStyle::kSizeTiered, lsm::MemTableType::kSkipList,
            lsm::FilterKind::kStandardBloom },
        { "hybrid-standard", lsm::CompactionStyle::kHybrid, lsm::MemTableType::kSkipList,
            lsm::FilterKind::kStandardBloom },
        { "hybrid-adaptive", lsm::CompactionStyle::kHybrid, lsm::MemTableType::kSkipList,
            lsm::FilterKind::kAdaptiveBloom },
        { "leveled+simd", lsm::CompactionStyle::kLeveled, lsm::MemTableType::kAppendOnlySimd,
            lsm::FilterKind::kLearnedBloom },
    };
    // 逐行运行完整矩阵；任一行失败都会令程序非零退出。
    bool all_ok = true;
    for (const auto& row : rows)
        if (!RunRow(row, keys, reads, root)) all_ok = false;
    std::error_code ec;
    std::filesystem::remove_all(root, ec);
    if (ec) {
        std::fprintf(stderr, "cannot remove amplification benchmark root: %s\n",
            ec.message().c_str());
        all_ok = false;
    }
    return all_ok ? 0 : 1;
}
