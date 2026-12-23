// ============================================================================
// 文件: benchmarks/bench_mt.cpp
// 模块: 多线程端到端基准（lsm_bench_mt）
// 职责: 测量多线程写/读/混合吞吐与分位延迟，验证并发正确性（写入不丢、
//       读不串值），并在重启后全量校验 290 万键的持久化完整性。
//
// 设计要点:
//   - 命令行: lsm_bench_mt [线程数=8] [基线键数=500000] [每线程操作数=200000]
//             [sync_wal:0|1=0] [db-root=临时目录] [diagnostics:0|1=0]
//     验收口径即默认值: 8 线程 × 200000 ops，sync=0，db-root 指向原生文件系统
//     （如 benchroot；WSL /mnt/c 的 fsync 不落真盘，结论无效）。
//   - 三阶段吞吐口径:
//     写 = 8 线程并发各写 200000 个独占键 mt_<t>_<i>（另有单线程预写 50 万基线键）；
//     读 = 8 线程各随机读 200000 次基线键（SuperVersion 无锁读路径）；
//     混合 = 8 线程各 200000 次操作，偶数下标写 mix_<t>_<i>、奇数下标读基线键，
//     恰好 50% puts。
//   - 延迟采样: 每线程独立 vector，每 64 次操作采 1 个 µs 样本，join 后合并
//     计算 min/p50/p95/p99/max——避免跨线程共享采样容器的锁争用污染测量。
//   - diagnostics=1 时开启 collect_write_path_stats，输出写路径分段耗时
//     （capacity/write_lock/WAL/memtable_lock/memtable_add/rotation）、
//     WAL 细分（mutex/queue/append_io/sync）与 avg_batch（组提交聚合度）。
//   - bench::ApplyP1Tuning 从环境变量注入 P1 开关（LSM_P1=1 全开等），
//     库默认全关；A/B 对比只改环境变量、不改代码。
//   - 重启校验: 50 万基线 + 160 万并发写 + 80 万混合写 = 290 万键逐条比对。
// 性能相关: P1 验收（写 2.57×/混合 3.72×）的数据来源；avg_batch 是组提交
//           收益的核心观测量（批聚合把 N 次小 I/O 摊成 1 次）。
// 注意事项: 任一阶段出现丢失/串值立即失败退出；正确性优先于吞吐数字。
// ============================================================================
#include <algorithm>
#include "bench_temp_dir.h"
#include "bench_stats.h"
#include <atomic>
#include <charconv>
#include <chrono>
#include <cmath>
#include <cstdio>
#include <cstdint>
#include <cstdlib>
#include <limits>
#include <cstring>
#include <filesystem>
#include <random>
#include <string>
#include <thread>
#include <utility>
#include <vector>
#include "lsm/db.h"
#include "p1_tuning.h"

// 单调时钟：不受系统时间调整影响，适合测耗时。
using Clock = std::chrono::steady_clock;

// 功能: 返回自 t0 起经过的秒数（double）。
static double SecsSince(Clock::time_point t0) {
    return std::chrono::duration<double>(Clock::now() - t0).count();
}

// 功能: 严格解析十进制整数并做闭区间 [minimum, maximum] 校验。
// 返回: 成功且在范围内 true；失败不改动 *value。
static bool ParseInteger(const char* text, int minimum, int maximum, int* value) {
    if (!text || !value) return false;
    const char* end = text;
    // 循环: 定位字符串结尾，供 from_chars 使用。
    while (*end != '\0') ++end;
    int parsed = 0;
    const auto result = std::from_chars(text, end, parsed);
    // 拒绝：非法数字 / 有残余字符 / 越界。
    if (result.ec != std::errc{} || result.ptr != end ||
        parsed < minimum || parsed > maximum) return false;
    *value = parsed;
    return true;
}

// 功能: 打印一个阶段合并后的延迟分位（µs）。样本按值传入（调用处 move），
//       排序后按 nearest-rank（ceil(p*n)-1）取分位，不插值。
static void PrintLatency(const char* label, std::vector<uint64_t> samples) {
    // 无样本时仅提示，避免越界。
    if (samples.empty()) {
        std::printf("[%s-LAT] no samples\n", label);
        return;
    }
    std::sort(samples.begin(), samples.end());
    const auto at = [&samples](double percentile) {
        const size_t rank = std::max<size_t>(1, static_cast<size_t>(
            std::ceil(percentile * static_cast<double>(samples.size()))));
        return samples[std::min(samples.size() - 1, rank - 1)];
    };
    std::printf("[%s-LAT] sampled=%zu min=%llu ns p50=%llu ns p95=%llu ns "
        "p99=%llu ns max=%llu ns\n", label, samples.size(),
        (unsigned long long)samples.front(), (unsigned long long)at(0.50),
        (unsigned long long)at(0.95), (unsigned long long)at(0.99),
        (unsigned long long)samples.back());
}

// 功能: 累计计数器求差；after<before 属于测量不变量破坏，必须失败而非伪装为 0。
static uint64_t Delta(uint64_t before, uint64_t after) {
    if (after < before) {
        std::fprintf(stderr, "measurement counter regressed: before=%llu after=%llu\n",
            static_cast<unsigned long long>(before), static_cast<unsigned long long>(after));
        std::exit(1);
    }
    return after - before;
}

// 计算两个静止窗口快照间的采样估算总耗时。
// 必须使用“增量样本均值 × 增量 eligible 次数”，不能直接用 sampled total / ops，
// 否则 1/N 采样会把展示数值低估约 N 倍；也不使用整个生命周期比值替代窗口口径。
static uint64_t EstimatedDurationDelta(const lsm::DurationSnapshot& before,
    const lsm::DurationSnapshot& after) {
    // 阶段增量只能从两个静止窗口快照计算；弱一致端点不允许外推。
    if (before.weakly_consistent || after.weakly_consistent ||
        !before.quiescent_snapshot || !after.quiescent_snapshot ||
        before.total_ns_overflow || after.total_ns_overflow ||
        before.calls_overflow || after.calls_overflow ||
        before.eligible_calls_overflow || after.eligible_calls_overflow ||
        before.mixed_sampling_intervals || after.mixed_sampling_intervals ||
        before.sampling_interval == 0 ||
        before.sampling_interval != after.sampling_interval ||
        before.per_shard_sampling != after.per_shard_sampling ||
        before.total_ns > after.total_ns || before.calls > after.calls ||
        before.eligible_calls > after.eligible_calls ||
        before.calls > before.eligible_calls || after.calls > after.eligible_calls)
        return 0;
    const uint64_t sampled_ns = after.total_ns - before.total_ns;
    const uint64_t samples = after.calls - before.calls;
    const uint64_t eligible = after.eligible_calls - before.eligible_calls;
    if (samples == 0 || eligible == 0 || samples > eligible) return 0;
    const long double estimate = static_cast<long double>(sampled_ns) *
        static_cast<long double>(eligible) / static_cast<long double>(samples);
    const auto maximum = std::numeric_limits<uint64_t>::max();
    return estimate >= static_cast<long double>(maximum)
        ? 0 : static_cast<uint64_t>(estimate);
}

// 打印一个阶段的采样覆盖，便于判断估算是否有足够样本支撑。
static void PrintDurationCoverage(const char* name,
    const lsm::DurationSnapshot& before, const lsm::DurationSnapshot& after) {
    // 弱一致端点的分子/分母可能来自不同时间点，不展示伪精确采样覆盖率。
    if (before.weakly_consistent || after.weakly_consistent ||
        !before.quiescent_snapshot || !after.quiescent_snapshot ||
        before.calls_overflow || after.calls_overflow ||
        before.eligible_calls_overflow || after.eligible_calls_overflow ||
        before.mixed_sampling_intervals || after.mixed_sampling_intervals ||
        before.sampling_interval == 0 ||
        before.sampling_interval != after.sampling_interval ||
        before.per_shard_sampling != after.per_shard_sampling ||
        before.calls > before.eligible_calls || after.calls > after.eligible_calls ||
        after.calls < before.calls || after.eligible_calls < before.eligible_calls) {
        std::printf(" %s=unavailable", name);
        return;
    }
    const uint64_t calls = after.calls - before.calls;
    const uint64_t eligible = after.eligible_calls - before.eligible_calls;
    if (calls == 0 || eligible == 0 || calls > eligible) {
        std::printf(" %s=unavailable", name);
        return;
    }
    const uint32_t interval = after.sampling_interval;
    const double ratio = eligible == 0 ? 0.0 :
        static_cast<double>(calls) / static_cast<double>(eligible);
    std::printf(" %s=%llu/%llu/%u/%.3f", name,
        (unsigned long long)calls, (unsigned long long)eligible, interval, ratio);
}

// 功能: 输出一个阶段内写路径各分段的耗时增量（diagnostics=1 时调用）。
// 原理: 引擎累计 ns 计数器取阶段前后差值，除以操作数得 avg ns/op，
//       再按分段占比定位瓶颈（背压等待/写锁/WAL/memtable 锁/插入/轮转）。
//       WAL-DETAIL 的 avg_batch=records/batches 是组提交聚合度：
//       值越大说明一次刷盘摊薄的记录越多（leader/follower 批聚合收益）。
// 参数: before/after=阶段前后快照; operations=该阶段写操作数（分母口径：
//       纯写阶段=总写数；混合阶段=仅 puts 数）。
static void PrintWritePathDelta(const lsm::WritePathStats& before,
    const lsm::WritePathStats& after, uint64_t operations) {
    const auto quiescent = [](const lsm::DurationSnapshot& snapshot) {
        return !snapshot.weakly_consistent && snapshot.quiescent_snapshot;
    };
    if (!quiescent(before.capacity_wait) || !quiescent(after.capacity_wait) ||
        !quiescent(before.write_lock_wait) || !quiescent(after.write_lock_wait) ||
        !quiescent(before.wal_append) || !quiescent(after.wal_append) ||
        !quiescent(before.memtable_lock_wait) || !quiescent(after.memtable_lock_wait) ||
        !quiescent(before.memtable_add) || !quiescent(after.memtable_add) ||
        !quiescent(before.rotation) || !quiescent(after.rotation)) {
        std::printf("[WRITE-PATH] measured-stage sum=N/A reason=weak_or_non_quiescent_snapshot; "
            "duration attribution intentionally suppressed\n");
        return;
    }
    const uint64_t capacity = EstimatedDurationDelta(before.capacity_wait, after.capacity_wait);
    const uint64_t lock = EstimatedDurationDelta(before.write_lock_wait, after.write_lock_wait);
    const uint64_t wal = EstimatedDurationDelta(before.wal_append, after.wal_append);
    const uint64_t mem_lock = EstimatedDurationDelta(before.memtable_lock_wait, after.memtable_lock_wait);
    const uint64_t mem_add = EstimatedDurationDelta(before.memtable_add, after.memtable_add);
    const uint64_t rotation = EstimatedDurationDelta(before.rotation, after.rotation);
    // measured = 六个已计时分段之和（不含未插桩部分），作为占比分母。
    const uint64_t measured = capacity + lock + wal + mem_lock + mem_add + rotation;
    const auto ns_per_op = [operations](uint64_t value) {
        return operations == 0 ? 0.0 : static_cast<double>(value) / operations;
    };
    const auto share = [measured](uint64_t value) {
        return measured == 0 ? 0.0 : 100.0 * static_cast<double>(value) / measured;
    };
    const uint64_t batches = Delta(before.wal_batches, after.wal_batches);
    const uint64_t records = Delta(before.wal_records, after.wal_records);
    const uint64_t cas_completion_wait = Delta(
        before.wal_cas_completion_wait_ns, after.wal_cas_completion_wait_ns);
    const uint64_t cas_batch_wait_ns = Delta(
        before.wal_cas_batch_wait.total_ns, after.wal_cas_batch_wait.total_ns);
    const uint64_t cas_batch_wait_calls = Delta(
        before.wal_cas_batch_wait.calls, after.wal_cas_batch_wait.calls);
    const uint64_t cas_batch_wait_eligible = Delta(
        before.wal_cas_batch_wait.eligible_calls, after.wal_cas_batch_wait.eligible_calls);
    const uint32_t cas_batch_wait_interval = after.wal_cas_batch_wait.sampling_interval;
    const uint64_t flushes = Delta(before.background_flushes, after.background_flushes);
    const uint64_t flush_ns = Delta(before.background_flush_ns, after.background_flush_ns);
    std::printf("[WRITE-PATH] measured-stage sum=%.3f ms; avg ns/op: "
        "capacity=%.0f (%.1f%%), write_lock=%.0f (%.1f%%), WAL=%.0f (%.1f%%), "
        "memtable_lock=%.0f (%.1f%%), memtable_add=%.0f (%.1f%%), "
        "rotation=%.0f (%.1f%%)\n",
        measured / 1e6, ns_per_op(capacity), share(capacity), ns_per_op(lock), share(lock),
        ns_per_op(wal), share(wal), ns_per_op(mem_lock), share(mem_lock),
        ns_per_op(mem_add), share(mem_add),
        ns_per_op(rotation), share(rotation));
    // WAL 预算模式下，后台 SyncLoop 也会更新 Sync 原始计时器；
    // 若 WAL 自身的 prepare-write 端点仍是弱一致，则不能把 Sync 标量伪报为精确 ns/op。
    const bool wal_sync_window_valid =
        !before.wal_prepare_write.weakly_consistent &&
        !after.wal_prepare_write.weakly_consistent;
    const std::string wal_sync_ns_per_op = wal_sync_window_valid
        ? std::to_string(ns_per_op(Delta(before.wal_sync_ns, after.wal_sync_ns)))
        : "N/A(reason=background_wal_sync)";
    std::printf("[WAL-DETAIL] avg ns/op: mutex=%.0f queue=%.0f append_io=%.0f sync=%s; "
        "batches=%llu records=%llu avg_batch=%.2f\n",
        ns_per_op(Delta(before.wal_mutex_wait_ns, after.wal_mutex_wait_ns)),
        ns_per_op(Delta(before.wal_queue_wait_ns, after.wal_queue_wait_ns)),
        ns_per_op(Delta(before.wal_append_io_ns, after.wal_append_io_ns)),
        wal_sync_ns_per_op.c_str(),
        (unsigned long long)batches, (unsigned long long)records,
        batches == 0 ? 0.0 : static_cast<double>(records) / batches);
    // CAS completion wait is per writer and includes leader Append/Sync; it overlaps
    // those stages. Leader batch wait is a separate sampled interval, not additive.
    std::printf("[WAL-CAS] completion_wait_avg_ns/op=%.0f inclusive_overlap=1; "
        "leader_batch_wait_sampled_ms=%.3f avg_sample_ns=%.0f calls=%llu eligible=%llu "
        "sampling_interval=%u observed_ratio=%.4f adaptive_skips=%llu stats_consistency=weakly_consistent\n",
        ns_per_op(cas_completion_wait),
        static_cast<double>(cas_batch_wait_ns) / 1.0e6,
        cas_batch_wait_calls == 0 ? 0.0 :
            static_cast<double>(cas_batch_wait_ns) / cas_batch_wait_calls,
        (unsigned long long)cas_batch_wait_calls,
        (unsigned long long)cas_batch_wait_eligible,
        cas_batch_wait_interval,
        cas_batch_wait_eligible == 0 ? 0.0 :
            static_cast<double>(cas_batch_wait_calls) / cas_batch_wait_eligible,
        (unsigned long long)Delta(before.wal_cas_batch_adaptive_skips,
            after.wal_cas_batch_adaptive_skips));
    // 批次大小直方图：真实跟踪组提交聚合度（i=1..7 精确，8 表示 >=8）。
    std::printf("[WAL-HIST]");
    for (int i = 1; i <= 8; ++i) {
        std::printf(" %d条=%llu", i,
            (unsigned long long)Delta(before.wal_batch_hist[i], after.wal_batch_hist[i]));
    }
    std::printf("\n");
    std::printf("[WRITE-COORD] gate=%.0f completion_prepare=%.0f completion_publish=%.0f "
        "completion_lock=%.0f batch_accounting=%.0f RYW_publish=%.0f "
        "rotation_lock=%.0f rotation_prepare=%.0f rotation_commit=%.0f est_ns/op\n",
        ns_per_op(EstimatedDurationDelta(before.checkpoint_gate_wait, after.checkpoint_gate_wait)),
        ns_per_op(EstimatedDurationDelta(before.completion_prepare, after.completion_prepare)),
        ns_per_op(EstimatedDurationDelta(before.completion_publish, after.completion_publish)),
        ns_per_op(EstimatedDurationDelta(before.completion_lock_wait, after.completion_lock_wait)),
        ns_per_op(EstimatedDurationDelta(before.write_batch_accounting, after.write_batch_accounting)),
        ns_per_op(EstimatedDurationDelta(before.read_your_writes_publish, after.read_your_writes_publish)),
        ns_per_op(EstimatedDurationDelta(before.rotation_lock_wait, after.rotation_lock_wait)),
        ns_per_op(EstimatedDurationDelta(before.rotation_prepare, after.rotation_prepare)),
        ns_per_op(EstimatedDurationDelta(before.rotation_commit, after.rotation_commit)));
    std::printf("[WRITE-COORD-SAMPLES]");
    PrintDurationCoverage("gate", before.checkpoint_gate_wait, after.checkpoint_gate_wait);
    PrintDurationCoverage("complete_prepare", before.completion_prepare, after.completion_prepare);
    PrintDurationCoverage("complete_publish", before.completion_publish, after.completion_publish);
    PrintDurationCoverage("complete_lock", before.completion_lock_wait, after.completion_lock_wait);
    PrintDurationCoverage("batch_accounting", before.write_batch_accounting, after.write_batch_accounting);
    PrintDurationCoverage("ryw_publish", before.read_your_writes_publish, after.read_your_writes_publish);
    PrintDurationCoverage("rotation_lock", before.rotation_lock_wait, after.rotation_lock_wait);
    PrintDurationCoverage("rotation_prepare", before.rotation_prepare, after.rotation_prepare);
    PrintDurationCoverage("rotation_commit", before.rotation_commit, after.rotation_commit);
    std::printf("\n");
    std::printf("[CAPACITY] fast_check=%.0f stop_wait=%.0f slowdown_wait=%.0f "
        "compaction_backlog_wait=%.0f est_ns/op\n",
        ns_per_op(EstimatedDurationDelta(before.capacity_fast_check, after.capacity_fast_check)),
        ns_per_op(EstimatedDurationDelta(before.capacity_stop_wait, after.capacity_stop_wait)),
        ns_per_op(EstimatedDurationDelta(before.capacity_slowdown_wait, after.capacity_slowdown_wait)),
        ns_per_op(EstimatedDurationDelta(before.capacity_compaction_backlog_wait,
            after.capacity_compaction_backlog_wait)));
    std::printf("[MEMTABLE-MICRO] key_encode=%.0f shard_lock=%.0f search=%.0f node_create=%.0f "
        "node_link=%.0f est_ns/op; nodes=%llu node_bytes=%llu search_steps=%llu comparisons=%llu "
        "heap_key_fallbacks=%llu\n",
        ns_per_op(EstimatedDurationDelta(before.memtable_key_encode, after.memtable_key_encode)),
        ns_per_op(EstimatedDurationDelta(before.memtable_shard_lock_wait, after.memtable_shard_lock_wait)),
        ns_per_op(EstimatedDurationDelta(before.memtable_skiplist_search, after.memtable_skiplist_search)),
        ns_per_op(EstimatedDurationDelta(before.memtable_skiplist_node_create, after.memtable_skiplist_node_create)),
        ns_per_op(EstimatedDurationDelta(before.memtable_skiplist_node_link, after.memtable_skiplist_node_link)),
        (unsigned long long)Delta(before.skiplist_node_allocations, after.skiplist_node_allocations),
        (unsigned long long)Delta(before.skiplist_node_bytes, after.skiplist_node_bytes),
        (unsigned long long)Delta(before.skiplist_search_steps, after.skiplist_search_steps),
        (unsigned long long)Delta(before.skiplist_comparisons, after.skiplist_comparisons),
        (unsigned long long)Delta(before.skiplist_key_heap_fallbacks, after.skiplist_key_heap_fallbacks));
    std::printf("[MEMTABLE-MICRO-SAMPLES]");
    PrintDurationCoverage("key_encode", before.memtable_key_encode, after.memtable_key_encode);
    PrintDurationCoverage("shard_lock", before.memtable_shard_lock_wait, after.memtable_shard_lock_wait);
    PrintDurationCoverage("search", before.memtable_skiplist_search, after.memtable_skiplist_search);
    PrintDurationCoverage("node_create", before.memtable_skiplist_node_create, after.memtable_skiplist_node_create);
    PrintDurationCoverage("node_link", before.memtable_skiplist_node_link, after.memtable_skiplist_node_link);
    std::printf("\n");
    std::printf("[MEMTABLE-ALLOC] arena_fast=%.0f arena_std_block=%.0f arena_large=%.0f "
        "height_pick=%.0f node_init=%.0f key_value_copy=%.0f node_accounting=%.0f flat_chunk=%.0f est_ns/op\n",
        ns_per_op(EstimatedDurationDelta(before.memtable_arena_fast_allocate, after.memtable_arena_fast_allocate)),
        ns_per_op(EstimatedDurationDelta(before.memtable_arena_standard_block_allocate, after.memtable_arena_standard_block_allocate)),
        ns_per_op(EstimatedDurationDelta(before.memtable_arena_large_object_allocate, after.memtable_arena_large_object_allocate)),
        ns_per_op(EstimatedDurationDelta(before.memtable_skiplist_random_height, after.memtable_skiplist_random_height)),
        ns_per_op(EstimatedDurationDelta(before.memtable_skiplist_node_initialize, after.memtable_skiplist_node_initialize)),
        ns_per_op(EstimatedDurationDelta(before.memtable_skiplist_node_copy, after.memtable_skiplist_node_copy)),
        ns_per_op(EstimatedDurationDelta(before.memtable_skiplist_accounting, after.memtable_skiplist_accounting)),
        ns_per_op(EstimatedDurationDelta(before.memtable_flat_chunk_allocate, after.memtable_flat_chunk_allocate)));
    std::printf("[MEMTABLE-OTHER] meta_lock=%.0f meta_append=%.0f flat_append=%.0f "
        "flat_merge=%.0f flat_snapshot=%.0f flat_accounting=%.0f est_ns/op; "
        "meta_records=%llu flat_chunks=%llu flat_merged_records=%llu\n",
        ns_per_op(EstimatedDurationDelta(before.memtable_meta_lock_wait, after.memtable_meta_lock_wait)),
        ns_per_op(EstimatedDurationDelta(before.memtable_meta_append, after.memtable_meta_append)),
        ns_per_op(EstimatedDurationDelta(before.memtable_flat_record_append, after.memtable_flat_record_append)),
        ns_per_op(EstimatedDurationDelta(before.memtable_flat_run_merge, after.memtable_flat_run_merge)),
        ns_per_op(EstimatedDurationDelta(before.memtable_flat_snapshot_publish, after.memtable_flat_snapshot_publish)),
        ns_per_op(EstimatedDurationDelta(before.memtable_flat_index_accounting, after.memtable_flat_index_accounting)),
        (unsigned long long)Delta(before.meta_records, after.meta_records),
        (unsigned long long)Delta(before.flat_chunk_allocations, after.flat_chunk_allocations),
        (unsigned long long)Delta(before.flat_run_merge_records, after.flat_run_merge_records));
    std::printf("[SCHEDULE-SUBMIT] flush=%.0f compaction=%.0f est_ns/op\n",
        ns_per_op(EstimatedDurationDelta(before.flush_schedule_submit, after.flush_schedule_submit)),
        ns_per_op(EstimatedDurationDelta(before.compaction_schedule_submit, after.compaction_schedule_submit)));
    std::printf("[WAL-MICRO] node_acquire=%.0f node_recycle=%.0f reserve=%.0f enqueue_link=%.0f queue_drain=%.0f "
        "batch_assemble=%.0f io_lock=%.0f buffer_build=%.0f prepare_write=%.0f durable_boundary=%.0f est_ns/op\n",
        ns_per_op(EstimatedDurationDelta(before.wal_cas_node_acquire, after.wal_cas_node_acquire)),
        ns_per_op(EstimatedDurationDelta(before.wal_cas_node_recycle, after.wal_cas_node_recycle)),
        ns_per_op(EstimatedDurationDelta(before.wal_cas_enqueue_reserve, after.wal_cas_enqueue_reserve)),
        ns_per_op(EstimatedDurationDelta(before.wal_cas_enqueue_link, after.wal_cas_enqueue_link)),
        ns_per_op(EstimatedDurationDelta(before.wal_cas_queue_drain, after.wal_cas_queue_drain)),
        ns_per_op(EstimatedDurationDelta(before.wal_cas_batch_assemble, after.wal_cas_batch_assemble)),
        ns_per_op(EstimatedDurationDelta(before.wal_io_mutex_wait, after.wal_io_mutex_wait)),
        ns_per_op(EstimatedDurationDelta(before.wal_batch_buffer_build, after.wal_batch_buffer_build)),
        ns_per_op(EstimatedDurationDelta(before.wal_prepare_write, after.wal_prepare_write)),
        ns_per_op(EstimatedDurationDelta(before.wal_durable_boundary, after.wal_durable_boundary)));
    std::printf("[WAL-MICRO-SAMPLES]");
    PrintDurationCoverage("node_acquire", before.wal_cas_node_acquire, after.wal_cas_node_acquire);
    PrintDurationCoverage("node_recycle", before.wal_cas_node_recycle, after.wal_cas_node_recycle);
    PrintDurationCoverage("reserve", before.wal_cas_enqueue_reserve, after.wal_cas_enqueue_reserve);
    PrintDurationCoverage("link", before.wal_cas_enqueue_link, after.wal_cas_enqueue_link);
    PrintDurationCoverage("drain", before.wal_cas_queue_drain, after.wal_cas_queue_drain);
    PrintDurationCoverage("assemble", before.wal_cas_batch_assemble, after.wal_cas_batch_assemble);
    PrintDurationCoverage("io_lock", before.wal_io_mutex_wait, after.wal_io_mutex_wait);
    PrintDurationCoverage("buffer", before.wal_batch_buffer_build, after.wal_batch_buffer_build);
    PrintDurationCoverage("prepare", before.wal_prepare_write, after.wal_prepare_write);
    PrintDurationCoverage("boundary", before.wal_durable_boundary, after.wal_durable_boundary);
    std::printf("\n");
    std::printf("[WAL-CAS-WORK] pool_hits=%llu pool_misses=%llu reserve_retries=%llu "
        "leader_contention=%llu completion_cpu_relax_iterations=%llu completion_yields=%llu\n",
        (unsigned long long)Delta(before.wal_cas_pool_hits, after.wal_cas_pool_hits),
        (unsigned long long)Delta(before.wal_cas_pool_misses, after.wal_cas_pool_misses),
        (unsigned long long)Delta(before.wal_cas_queue_reserve_retries, after.wal_cas_queue_reserve_retries),
        (unsigned long long)Delta(before.wal_cas_leader_contention, after.wal_cas_leader_contention),
        (unsigned long long)Delta(before.wal_cas_completion_spin_iterations, after.wal_cas_completion_spin_iterations),
        (unsigned long long)Delta(before.wal_cas_completion_yields, after.wal_cas_completion_yields));
    const auto duration_delta = [](const lsm::DurationSnapshot& b,
        const lsm::DurationSnapshot& a) {
        if (b.total_ns_overflow || a.total_ns_overflow) return uint64_t{0};
        return EstimatedDurationDelta(b, a);
    };
    std::printf("[LOCK-WAIT-HOLD] write_wait=%.0f write_hold=%.0f "
        "memtable_wait=%.0f memtable_hold=%.0f completion_wait=%.0f completion_hold=%.0f "
        "flush_wait=%.0f flush_hold=%.0f compaction_wait=%.0f compaction_hold=%.0f "
        "est_ns/op estimate_available=0 weak_snapshot=1\n",
        ns_per_op(Delta(before.write_lock_wait_ns, after.write_lock_wait_ns)),
        ns_per_op(duration_delta(before.write_lock_hold, after.write_lock_hold)),
        ns_per_op(Delta(before.memtable_lock_wait_ns, after.memtable_lock_wait_ns)),
        ns_per_op(duration_delta(before.memtable_lock_hold, after.memtable_lock_hold)),
        ns_per_op(duration_delta(before.completion_lock_wait, after.completion_lock_wait)),
        ns_per_op(duration_delta(before.completion_lock_hold, after.completion_lock_hold)),
        ns_per_op(Delta(before.flush_mutex_wait_ns, after.flush_mutex_wait_ns)),
        ns_per_op(Delta(before.flush_mutex_hold_ns, after.flush_mutex_hold_ns)),
        ns_per_op(Delta(before.compaction_mutex_wait_ns, after.compaction_mutex_wait_ns)),
        ns_per_op(Delta(before.compaction_lock_hold_ns, after.compaction_lock_hold_ns)));
    std::printf("[BG-FLUSH] count=%llu aggregate=%.3f ms avg=%.3f ms\n",
        (unsigned long long)flushes, flush_ns / 1e6,
        flushes == 0 ? 0.0 : flush_ns / 1e6 / flushes);
}

// RAII 目录清理器：任何退出路径都删除基准目录；失败仅告警。
struct TempDirCleanup {
    std::filesystem::path path;  // 待清理的数据库目录
    ~TempDirCleanup() {
        std::error_code ec;
        std::filesystem::remove_all(path, ec);
        if (ec) std::fprintf(stderr, "benchmark cleanup failed: %s\n", ec.message().c_str());
    }
};

// 功能: 多线程基准入口。写(含背压)→读→混合→重启校验 290 万键。
// 参数: argv[1]=线程数 argv[2]=基线键数 argv[3]=每线程操作数
//       argv[4]=sync_wal(0|1) argv[5]=db-root argv[6]=diagnostics(0|1)。
// 返回: 0=全部通过；1=正确性/操作失败；2=参数或目录错误。
int main(int argc, char** argv) {
    int num_threads = 8;          // 验收口径 8 线程（上限 256 防误输入）
    int num_keys = 500000;        // 基线键 50 万：单线程预写，供读阶段随机命中
    int ops_per_thread = 200000;  // 每线程 20 万次：8×200000=160 万并发写
    int sync_wal_arg = 0;         // 默认 sync=0：不逐批 fsync（验收口径）
    int diagnostics_arg = 0;      // 默认关写路径插桩：计时本身有开销，A/B 需同口径
    // 参数校验 + 溢出防御：threads×ops 不得超过 size_t 上限。
    if (argc > 7 || (argc > 1 && !ParseInteger(argv[1], 1, 256, &num_threads)) ||
        (argc > 2 && !ParseInteger(argv[2], 1, (std::numeric_limits<int>::max)(), &num_keys)) ||
        (argc > 3 && !ParseInteger(argv[3], 1, (std::numeric_limits<int>::max)(), &ops_per_thread)) ||
        (argc > 4 && !ParseInteger(argv[4], 0, 1, &sync_wal_arg)) ||
        (argc > 6 && !ParseInteger(argv[6], 0, 1, &diagnostics_arg)) ||
        static_cast<uint64_t>(num_threads) * static_cast<uint64_t>(ops_per_thread) >
            (std::numeric_limits<size_t>::max)()) {
        std::fprintf(stderr, "usage: lsm_bench_mt [threads:1..256] [key-count] [ops-per-thread] [sync-wal: 0|1] [db-root] [diagnostics: 0|1]\n");
        return 2;
    }
    // db-root 可显式指定；只在其下独占创建本次运行目录，绝不清理碰撞路径。
    const std::filesystem::path db_root = argc > 5
        ? std::filesystem::path(argv[5])
        : std::filesystem::temp_directory_path();
    std::error_code cleanup_error;
    std::filesystem::path path;
    if (!bench::CreateUniqueDirectory(db_root, "lsm_bench_mt_db", &path, &cleanup_error)) {
        std::fprintf(stderr, "cannot create exclusive benchmark directory: %s\n",
            cleanup_error.message().c_str());
        return 2;
    }
    TempDirCleanup cleanup{ path };

    // 基准覆盖参数（与 bench.cpp 完全同口径；括号为 options.h 库默认值）:
    // 调小 memtable 让轮转/flush/背压真实发生，放大文件与缓存贴近生产布局。
    lsm::Options opt;
    opt.db_path = path.string();
    opt.sync_wal = sync_wal_arg != 0;
    opt.level0_trigger = 4;                    // 同默认：L0 满 4 文件触发 compaction
    // 避免周期定时任务在只读阶段额外读取 SST；阈值触发的正常后台 Compaction
    // 仍在写入负载期间保留，写后显式 Compact 再进入只读测量。
    opt.bg_interval_ms = 3600000;
    // memtable 用库默认 64MiB/400000 条。持续写 A/B：16MiB 时 4KiB 约 380MB/s、
    // 64KiB 约 403MB/s；64MiB 时分别约 574MB/s、879MB/s，且停写/减速次数下降。
    opt.max_file_size = 16ull * 1024 * 1024;   // 默认 2MiB → 16MiB：减少碎 SST
    opt.max_bytes_for_level_base = 256ull * 1024 * 1024;  // 默认 64MiB → 256MiB
    opt.block_cache_capacity = 512ull * 1024 * 1024;      // 默认 64MiB → 512MiB：热读走缓存
    opt.block_cache_shard_bits = 8;            // 默认 4 → 8：256 分片降低 LRU 锁争用
    opt.block_restart_interval = 8;            // 默认 16 → 8：块内重启点更密
    opt.collect_write_path_stats = diagnostics_arg != 0;
    // 基准参数覆盖：读取 LSM_P1/LSM_WAL_SPIN_NS/LSM_WRITE_BUF/LSM_PAR_FLUSH 等
    // 变量。未设置时保留当前 Options 默认值；当前默认值中已有多项 P1 机制开启。
    // 所有 A/B 必须打印有效配置，并保证除目标变量外其余负载/持久化契约一致。
    bench::ApplyP1Tuning(&opt);
    std::printf(
        "[BENCH-OPTIONS] preset=%s wal_spin_ns=%u wal_direct_encode=%d "
        "lock_free_backpressure=%d write_buffer_bytes=%zu async_rotation_io=%d "
        "wal_cas=%d wal_cas_batch_us=%u wal_cas_batch_adaptive=%d "
        "cas_completion_spin_iterations=%u wal_group_commit_us=%u "
        "memtable_shards_config=%d memtable_bytes=%zu memtable_entries=%zu "
        "level0_trigger=%d parallel_flush_builders=%d flush_threads=%d\n",
        bench::P1ModeName(), opt.wal_spin_ns, opt.wal_direct_encode ? 1 : 0,
        opt.lock_free_backpressure ? 1 : 0, opt.write_buffer_bytes,
        opt.async_rotation_io ? 1 : 0, opt.wal_cas ? 1 : 0,
        opt.wal_cas_batch_us, opt.wal_cas_batch_adaptive ? 1 : 0,
        opt.wal_cas_completion_spin_iterations,
        opt.wal_group_commit_us, opt.memtable_shards,
        opt.memtable_bytes, opt.memtable_entries, opt.level0_trigger,
        opt.parallel_flush_builders, opt.flush_threads);

    std::printf("=== Multi-thread benchmark (%d threads; keys=%d; ops/thread=%d; "
        "sync_wal=%s; wal_sync_interval_us=%u; wal_bytes_per_sync=%zu; "
        "diagnostics=%s; latency sample interval=64 ops) ===\n  DB root: %s\n",
        num_threads, num_keys, ops_per_thread, opt.sync_wal ? "true" : "false",
        opt.wal_sync_interval_us, opt.wal_bytes_per_sync,
        opt.collect_write_path_stats ? "true" : "false", db_root.string().c_str());

    const int kKeys = num_keys;
    const int kOpsPerThread = ops_per_thread;
    // 混合阶段按下标奇偶分流：偶数下标(0,2,...)写。每线程写数 = ceil(ops/2)，
    // 故总 puts = threads × (ops/2 + ops%2)；默认 8×100000 = 80 万。
    // 该值同时用于吞吐报告、诊断分母与重启校验总数（290 万 = 50万+160万+80万）。
    const uint64_t mixed_puts_expected = static_cast<uint64_t>(num_threads) *
        (static_cast<uint64_t>(kOpsPerThread) / 2 +
            static_cast<uint64_t>(kOpsPerThread) % 2);
    std::string val(100, 'x');    // 基线值固定 100 字节，读校验直接比内容

    {
        // 作用域 1：全部读写阶段。析构时 ~DB 收尾落盘，制造重启边界。
        lsm::DB db(opt);

        // ====================================================================
        // 阶段 1：写入 + 诊断
        // 先单线程预写 50 万基线键（后续读阶段的数据集），再进入 8 线程
        // 并发写阶段测组提交/背压。预写不计入并发吞吐口径。
        // ====================================================================
        std::printf("--- Write phase ---\n");
        auto t_write = Clock::now();

        int put_errors = 0;
        // 循环: 顺序写基线键 key_0..key_{kKeys-1}，值为固定 100 字节。
        for (int i = 0; i < kKeys; ++i) {
            if (i > 0 && i % 50000 == 0) {
                std::printf("[progress] %d/%d puts, %.1fs elapsed\n",
                    i, kKeys, SecsSince(t_write));
                std::fflush(stdout);
            }
            auto st = db.Put("key_" + std::to_string(i), val);
            if (!st.ok()) {
                // 错误日志限流：只打前 10 条，避免故障时刷屏拖慢退出。
                if (put_errors < 10)
                    std::fprintf(stderr, "[Put FAIL] key_%d: %s\n",
                        i, st.ToString().c_str());
                ++put_errors;
            }
        }
        double write_secs = SecsSince(t_write);
        if (!(write_secs > 0.0) || !std::isfinite(write_secs)) { std::fprintf(stderr, "single Put duration unavailable\n"); return 1; }
        if (put_errors != 0) return 1;
        std::printf("  Put: %.3fs, %.0f ops/s, errors=0\n", write_secs, kKeys / write_secs);

        std::printf("--- Concurrent write/backpressure phase (%d threads) ---\n",
            num_threads);
        // 每线程独立采样容器：无共享写，测量路径零额外争用。
        std::vector<std::vector<uint64_t>> latency_by_thread(num_threads);
        std::atomic<uint64_t> concurrent_write_errors{ 0 };
        std::atomic<int> write_ready{ 0 };
        std::atomic<bool> write_start{ false };
        std::vector<std::thread> writers;
        writers.reserve(num_threads);
        // 诊断快照：阶段前后差值才是本阶段的分段耗时。
        lsm::Stats write_before_stats;
        if (opt.collect_write_path_stats) {
            if (!bench::WaitForMaintenanceIdle(db, "bench_mt before concurrent write",
                    &write_before_stats)) return 1;
        } else {
            write_before_stats = db.GetStats();
        }
        const auto write_path_before = write_before_stats.write_path;
        // 循环: 启动 num_threads 个写线程；键空间按线程号隔离（mt_<t>_<i>），
        // 无跨线程同键覆盖，重启校验可逐键断言精确值。
        for (int thread = 0; thread < num_threads; ++thread) {
            writers.emplace_back([&, thread] {
                auto& samples = latency_by_thread[thread];
                samples.reserve(static_cast<size_t>(ops_per_thread / 64 + 1));
                write_ready.fetch_add(1, std::memory_order_release);
                while (!write_start.load(std::memory_order_acquire)) std::this_thread::yield();
                // 循环: 本线程写 ops_per_thread 个独占键；1/64 延迟抽样。
                for (int i = 0; i < ops_per_thread; ++i) {
                    const auto operation_start = (i % 64 == 0)
                        ? Clock::now() : Clock::time_point{};
                    auto status = db.Put("mt_" + std::to_string(thread) + "_" +
                        std::to_string(i), std::to_string(thread) + ":" +
                        std::to_string(i));
                    // 失败计数用 relaxed：只需最终总数，无顺序依赖；继续写完
                    // 剩余操作以保持负载形状，join 后统一判失败。
                    if (!status.ok()) {
                        concurrent_write_errors.fetch_add(1, std::memory_order_relaxed);
                        continue;
                    }
                    if (i % 64 == 0)
                        samples.push_back(static_cast<uint64_t>(
                            std::chrono::duration_cast<std::chrono::nanoseconds>(
                                Clock::now() - operation_start).count()));
                }
            });
        }
        while (write_ready.load(std::memory_order_acquire) != num_threads)
            std::this_thread::yield();
        const auto concurrent_write_start = Clock::now();
        write_start.store(true, std::memory_order_release);
        // 吞吐口径含最慢 worker 的最后一个 Put，但不含线程创建/初始化。
        for (auto& writer : writers) writer.join();
        const double concurrent_write_secs = SecsSince(concurrent_write_start);
        if (!(concurrent_write_secs > 0.0) || !std::isfinite(concurrent_write_secs)) { std::fprintf(stderr, "concurrent write duration unavailable\n"); return 1; }
        lsm::Stats write_after_stats;
        if (opt.collect_write_path_stats) {
            if (!bench::WaitForMaintenanceIdle(db, "bench_mt after concurrent write",
                    &write_after_stats)) return 1;
        } else {
            write_after_stats = db.GetStats();
        }
        if (write_after_stats.puts < write_before_stats.puts ||
            write_after_stats.puts - write_before_stats.puts !=
                static_cast<uint64_t>(num_threads) * static_cast<uint64_t>(ops_per_thread)) {
            std::fprintf(stderr, "concurrent write Put accounting mismatch\n");
            return 1;
        }
        // 任一写失败即整体失败：吞吐数字必须建立在完整写入之上。
        if (concurrent_write_errors.load(std::memory_order_relaxed) != 0) {
            std::fprintf(stderr, "concurrent write failures: %llu\n",
                (unsigned long long)concurrent_write_errors.load());
            return 1;
        }
        std::vector<uint64_t> write_latency_ns;
        // 循环: 合并各线程样本后统一算分位（此时已 join，无并发访问）。
        for (auto& samples : latency_by_thread)
            write_latency_ns.insert(write_latency_ns.end(), samples.begin(), samples.end());
        // 总写数 = 线程数 × 每线程操作数（默认 8×200000 = 160 万）。
        const uint64_t concurrent_ops = static_cast<uint64_t>(num_threads) *
            static_cast<uint64_t>(ops_per_thread);
        std::printf("  Writes: %llu ops in %.3fs => %.0f ops/s\n",
            (unsigned long long)concurrent_ops, concurrent_write_secs,
            concurrent_ops / concurrent_write_secs);
        PrintLatency("MT-WRITE", std::move(write_latency_ns));
        // 分支: diagnostics=1 才输出分段诊断（插桩有开销，默认关保口径）。
        if (opt.collect_write_path_stats)
            PrintWritePathDelta(write_path_before, write_after_stats.write_path, concurrent_ops);

        // 显式 Flush 把残余 memtable 落成 SST，读阶段面对确定磁盘布局。
        auto t_flush = Clock::now();
        auto st_flush = db.Flush();
        double flush_secs = SecsSince(t_flush);
        if (!st_flush.ok() || !(flush_secs > 0.0) || !std::isfinite(flush_secs)) {
            std::fprintf(stderr, "Flush failed or duration unavailable: %s\n", st_flush.ok() ? "non-positive duration" : st_flush.ToString().c_str()); return 1;
        }
        std::printf("  Flush: %.3fs, status=OK\n", flush_secs);
        auto t_compact = Clock::now();
        const auto st_compact = db.Compact();
        const double compact_secs = SecsSince(t_compact);
        if (!st_compact.ok() || !(compact_secs > 0.0) || !std::isfinite(compact_secs)) {
            std::fprintf(stderr, "Compact failed or duration unavailable: %s\n", st_compact.ok() ? "non-positive duration" : st_compact.ToString().c_str()); return 1;
        }
        std::printf("  Compact: %.3fs, status=OK\n", compact_secs);

        // 引擎计数：flush/compaction 次数、immutable 峰值与背压 slowdown/stop
        // 次数，用于解释吞吐差异（如 P1 背压快路径减少 stop）。
        lsm::Stats stats;
        if (!bench::WaitForMaintenanceIdle(db, "bench_mt after Flush/Compact", &stats))
            return 1;
        std::printf("  Stats: puts=%llu flushes=%llu compactions=%llu immutable=%zu "
            "immutable_peak=%zu slowdowns=%llu stops=%llu levels=",
            (unsigned long long)stats.puts,
            (unsigned long long)stats.flushes,
            (unsigned long long)stats.compactions,
            stats.immutable_memtables,
            stats.immutable_memtables_peak,
            (unsigned long long)stats.write_slowdowns,
            (unsigned long long)stats.write_stops);
        // 循环: 打印各层 SST 文件数，观察 leveled 布局是否符合预期。
        for (auto n : stats.level_files) std::printf(" %zu", n);
        std::printf(" stats_consistency=weakly_consistent maintenance=idle\n");

        // ====================================================================
        // 阶段 2：单线程全量验证（关键：定位 2% 丢失）
        // 历史缺陷背景：早期并发写曾出现约 2% 键丢失，此阶段用单线程读
        // 排除并发读干扰，先确认数据本身完整，再多线程测读吞吐。
        // ====================================================================
        std::printf("--- Single-thread verify phase ---\n");
        auto t_verify = Clock::now();
        int get_missing = 0;
        int get_wrong_value = 0;
        std::string vv;
        // 循环: 逐个校验 50 万基线键；区分"丢失"与"值错"两类故障并限流打印。
        for (int i = 0; i < kKeys; ++i) {
            std::string k = "key_" + std::to_string(i);
            auto s = db.Get(k, &vv);
            if (!s.ok()) {
                if (get_missing < 10)
                    std::fprintf(stderr, "[Verify MISSING] %s\n", k.c_str());
                ++get_missing;
            }
            // 分支: 键存在但值不等于写入值 → 串值/覆盖缺陷，单独计数。
            else if (vv != val) {
                if (get_wrong_value < 10)
                    std::fprintf(stderr, "[Verify WRONG] %s value_size=%zu\n",
                        k.c_str(), vv.size());
                ++get_wrong_value;
            }
        }
        double verify_secs = SecsSince(t_verify);
        if (!(verify_secs > 0.0) || !std::isfinite(verify_secs)) { std::fprintf(stderr, "verification duration unavailable\n"); return 1; }
        if (get_missing > 0 || get_wrong_value > 0) {
            std::printf("  Verify: invalid, missing=%d wrong=%d\n", get_missing, get_wrong_value);
            return 1;
        }
        std::printf("  Verify: %.3fs, %d ops/s, missing=0 wrong=0\n", verify_secs, static_cast<int>(kKeys / verify_secs));

        // 如果单线程验证就失败，多线程测试没有意义
        if (get_missing > 0 || get_wrong_value > 0) {
            std::printf("\n[ABORT] data integrity broken, skip MT benchmark\n");
            return 1;
        }

        // ====================================================================
        // 阶段 3：多线程并发读
        // 全部线程只读基线键，走 SuperVersion 无锁读视图（不拿写锁），
        // 测读路径的横向扩展能力；任何 miss/wrong 都判失败。
        // ====================================================================
        std::printf("--- Multi-thread read phase (%d threads) ---\n", num_threads);
        // 线程本地计数、结束时一次性 fetch_add 汇总，避免热路径原子争用。
        std::atomic<uint64_t> total_hits{ 0 };
        std::atomic<uint64_t> total_miss{ 0 };
        std::atomic<uint64_t> total_wrong{ 0 };
        const auto read_before_stats = db.GetStats();
        std::vector<std::vector<uint64_t>> read_latency_by_thread(num_threads);
        std::vector<std::thread> ts;
        ts.reserve(num_threads);
        std::atomic<int> read_ready{ 0 };
        std::atomic<bool> read_start{ false };

        // 循环: 启动读线程；每线程独立 RNG（种子含线程号），键序列可复现
        // 且线程间不同，避免所有线程命中同一热点键。
        for (int t = 0; t < num_threads; ++t) {
            ts.emplace_back([&, t] {
                auto& latency = read_latency_by_thread[t];
                latency.reserve(static_cast<size_t>(kOpsPerThread / 64 + 1));
                std::mt19937_64 rng(t * 123456789ULL + 42);
                std::string v;
                uint64_t hits = 0, miss = 0, wrong = 0;
                read_ready.fetch_add(1, std::memory_order_release);
                while (!read_start.load(std::memory_order_acquire)) std::this_thread::yield();
                // 循环: 随机读 kOpsPerThread 次基线键；三分类计数 + 1/64 抽样。
                for (int i = 0; i < kOpsPerThread; ++i) {
                    const auto operation_start = (i % 64 == 0)
                        ? Clock::now() : Clock::time_point{};
                    std::string key = "key_" + std::to_string(rng() % kKeys);
                    auto status = db.Get(key, &v);
                    // 三分类：读不到=丢失；读到但值错=串值；否则命中。
                    if (!status.ok()) ++miss;
                    else if (v != val) ++wrong;
                    else ++hits;
                    if (i % 64 == 0)
                        latency.push_back(static_cast<uint64_t>(
                            std::chrono::duration_cast<std::chrono::nanoseconds>(
                                Clock::now() - operation_start).count()));
                }
                total_hits.fetch_add(hits, std::memory_order_relaxed);
                total_miss.fetch_add(miss, std::memory_order_relaxed);
                total_wrong.fetch_add(wrong, std::memory_order_relaxed);
                });
        }
        while (read_ready.load(std::memory_order_acquire) != num_threads)
            std::this_thread::yield();
        const auto read_start_time = Clock::now();
        read_start.store(true, std::memory_order_release);
        for (auto& th : ts) th.join();
        double dt = std::chrono::duration<double>(Clock::now() - read_start_time).count();
        if (!(dt > 0.0) || !std::isfinite(dt)) { std::fprintf(stderr, "concurrent read duration unavailable\n"); return 1; }
        double total_ops = static_cast<double>(num_threads) * kOpsPerThread;
        uint64_t hits = total_hits.load();
        uint64_t miss = total_miss.load();
        uint64_t wrong = total_wrong.load();
        const auto read_after_stats = db.GetStats();
        if (read_after_stats.gets < read_before_stats.gets ||
            read_after_stats.gets - read_before_stats.gets !=
                static_cast<uint64_t>(num_threads) * static_cast<uint64_t>(kOpsPerThread)) {
            std::fprintf(stderr, "concurrent read Get accounting mismatch\n");
            return 1;
        }
        if (miss != 0 || wrong != 0) {
            std::fprintf(stderr, "concurrent read verification failed: miss=%llu wrong=%llu\n",
                static_cast<unsigned long long>(miss), static_cast<unsigned long long>(wrong));
            return 1;
        }
        std::printf("[MT-READ] %d threads × %d ops in %.3fs  =>  %.0f ops/s  "
            "(hits=%llu miss=0 wrong=0 hit_rate=100.00%%)\n",
            num_threads, kOpsPerThread, dt, total_ops / dt, static_cast<unsigned long long>(hits));
        std::vector<uint64_t> read_latency_ns;
        // 循环: 合并各线程延迟样本统一算分位。
        for (auto& samples : read_latency_by_thread)
            read_latency_ns.insert(read_latency_ns.end(), samples.begin(), samples.end());
        PrintLatency("MT-READ", std::move(read_latency_ns));
        // 读阶段命中率必须 100%；错误样本已在输出前拒绝。

        // 混合阶段：读写同池并发。偶数下标写新键、奇数下标读基线键，
        // 恰好 50% puts（确定性分流，比随机分流更可复现）。
        // 守护不变量: 写触发的轮转/flush/背压不得让并发读丢键或串值。
        std::printf("--- Concurrent mixed read/write phase (%d threads; 50%% puts) ---\n",
            num_threads);
        std::vector<std::vector<uint64_t>> mixed_put_latency_by_thread(num_threads);
        std::vector<std::vector<uint64_t>> mixed_get_latency_by_thread(num_threads);
        std::atomic<uint64_t> mixed_errors{ 0 };
        ts.clear();
        ts.reserve(num_threads);
        lsm::Stats mixed_before_stats;
        if (opt.collect_write_path_stats) {
            if (!bench::WaitForMaintenanceIdle(db, "bench_mt before mixed phase",
                    &mixed_before_stats)) return 1;
        } else {
            mixed_before_stats = db.GetStats();
        }
        const auto mixed_write_path_before = mixed_before_stats.write_path;
        std::atomic<int> mixed_ready{ 0 };
        std::atomic<bool> mixed_start_gate{ false };
        // 循环: 启动混合线程；RNG 只用于读键选择（分流由下标奇偶决定）。
        for (int t = 0; t < num_threads; ++t) {
            ts.emplace_back([&, t] {
                auto& put_latency = mixed_put_latency_by_thread[t];
                auto& get_latency = mixed_get_latency_by_thread[t];
                put_latency.reserve(static_cast<size_t>(kOpsPerThread / 128 + 2));
                get_latency.reserve(static_cast<size_t>(kOpsPerThread / 128 + 2));
                std::mt19937_64 rng(static_cast<uint64_t>(t) * 987654321ULL + 17);
                std::string value;
                mixed_ready.fetch_add(1, std::memory_order_release);
                while (!mixed_start_gate.load(std::memory_order_acquire)) std::this_thread::yield();
                // Put 固定落在偶数索引，Get 固定落在奇数索引。按每类自己的
                // 操作序号 1/64 分层采样，避免总索引抽样只覆盖偶数 Put。
                for (int i = 0; i < kOpsPerThread; ++i) {
                    const bool sample_put = (i % 128) == 0;
                    const bool sample_get = (i % 128) == 1;
                    const auto operation_start = (sample_put || sample_get)
                        ? Clock::now() : Clock::time_point{};
                    // 分支: 偶数下标 → 写线程独占新键 mix_<t>_<i>；
                    // 奇数下标 → 随机读基线键并校验值。
                    if ((i % 2) == 0) {
                        const std::string key = "mix_" + std::to_string(t) + "_" +
                            std::to_string(i);
                        const std::string mixed_value = "mix:" + std::to_string(t) + ":" +
                            std::to_string(i);
                        if (!db.Put(key, mixed_value).ok())
                            mixed_errors.fetch_add(1, std::memory_order_relaxed);
                    } else {
                        const std::string key = "key_" +
                            std::to_string(rng() % static_cast<uint64_t>(kKeys));
                        const auto status = db.Get(key, &value);
                        if (!status.ok() || value != val)
                            mixed_errors.fetch_add(1, std::memory_order_relaxed);
                    }
                    if (sample_put)
                        put_latency.push_back(static_cast<uint64_t>(
                            std::chrono::duration_cast<std::chrono::nanoseconds>(
                                Clock::now() - operation_start).count()));
                    else if (sample_get)
                        get_latency.push_back(static_cast<uint64_t>(
                            std::chrono::duration_cast<std::chrono::nanoseconds>(
                                Clock::now() - operation_start).count()));
                }
            });
        }
        while (mixed_ready.load(std::memory_order_acquire) != num_threads)
            std::this_thread::yield();
        const auto mixed_start = Clock::now();
        mixed_start_gate.store(true, std::memory_order_release);
        for (auto& th : ts) th.join();
        const double mixed_secs = std::chrono::duration<double>(Clock::now() - mixed_start).count();
        if (!(mixed_secs > 0.0) || !std::isfinite(mixed_secs)) { std::fprintf(stderr, "mixed duration unavailable\n"); return 1; }
        if (mixed_errors.load(std::memory_order_relaxed) != 0) {
            std::fprintf(stderr, "mixed operation failures=%llu\n", static_cast<unsigned long long>(mixed_errors.load(std::memory_order_relaxed))); return 1;
        }
        lsm::Stats mixed_after_stats;
        if (opt.collect_write_path_stats) {
            if (!bench::WaitForMaintenanceIdle(db, "bench_mt after mixed phase",
                    &mixed_after_stats)) return 1;
        } else {
            mixed_after_stats = db.GetStats();
        }
        const uint64_t mixed_total_ops = static_cast<uint64_t>(num_threads) *
            static_cast<uint64_t>(kOpsPerThread);
        if (mixed_after_stats.puts < mixed_before_stats.puts ||
            mixed_after_stats.gets < mixed_before_stats.gets ||
            mixed_after_stats.puts - mixed_before_stats.puts != mixed_puts_expected ||
            mixed_after_stats.gets - mixed_before_stats.gets != mixed_total_ops - mixed_puts_expected) {
            std::fprintf(stderr, "mixed phase Put/Get accounting mismatch\n");
            return 1;
        }
        std::printf("[MT-MIXED] %llu ops in %.3fs => %.0f ops/s (puts=%llu gets=%llu errors=%llu)\n",
            (unsigned long long)mixed_total_ops, mixed_secs, mixed_total_ops / mixed_secs,
            (unsigned long long)mixed_puts_expected,
            (unsigned long long)(mixed_total_ops - mixed_puts_expected),
            (unsigned long long)mixed_errors.load(std::memory_order_relaxed));
        std::vector<uint64_t> mixed_put_latency_ns;
        std::vector<uint64_t> mixed_get_latency_ns;
        for (int t = 0; t < num_threads; ++t) {
            const auto& put_samples = mixed_put_latency_by_thread[static_cast<size_t>(t)];
            const auto& get_samples = mixed_get_latency_by_thread[static_cast<size_t>(t)];
            mixed_put_latency_ns.insert(mixed_put_latency_ns.end(),
                put_samples.begin(), put_samples.end());
            mixed_get_latency_ns.insert(mixed_get_latency_ns.end(),
                get_samples.begin(), get_samples.end());
        }
        const uint64_t mixed_puts_per_thread =
            (static_cast<uint64_t>(kOpsPerThread) + 1) / 2;
        const uint64_t mixed_gets_per_thread =
            static_cast<uint64_t>(kOpsPerThread) / 2;
        const uint64_t expected_put_samples =
            static_cast<uint64_t>(num_threads) * ((mixed_puts_per_thread + 63) / 64);
        const uint64_t expected_get_samples =
            static_cast<uint64_t>(num_threads) * ((mixed_gets_per_thread + 63) / 64);
        if (mixed_put_latency_ns.size() != expected_put_samples ||
            mixed_get_latency_ns.size() != expected_get_samples) {
            std::fprintf(stderr,
                "mixed latency sample accounting mismatch put=%zu/%llu get=%zu/%llu\n",
                mixed_put_latency_ns.size(),
                static_cast<unsigned long long>(expected_put_samples),
                mixed_get_latency_ns.size(),
                static_cast<unsigned long long>(expected_get_samples));
            return 1;
        }
        std::vector<uint64_t> mixed_latency_ns;
        mixed_latency_ns.reserve(mixed_put_latency_ns.size() + mixed_get_latency_ns.size());
        mixed_latency_ns.insert(mixed_latency_ns.end(),
            mixed_put_latency_ns.begin(), mixed_put_latency_ns.end());
        mixed_latency_ns.insert(mixed_latency_ns.end(),
            mixed_get_latency_ns.begin(), mixed_get_latency_ns.end());
        PrintLatency("MT-MIXED", std::move(mixed_latency_ns));
        PrintLatency("MT-MIXED-PUT", std::move(mixed_put_latency_ns));
        PrintLatency("MT-MIXED-GET", std::move(mixed_get_latency_ns));
        if (mixed_errors.load(std::memory_order_relaxed) != 0) return 1;
        // 诊断分母只用 puts 数（读操作不走写路径，计入会稀释 ns/op）。
        if (opt.collect_write_path_stats)
            PrintWritePathDelta(mixed_write_path_before, mixed_after_stats.write_path,
                mixed_puts_expected);
        // 混合阶段收尾 Flush：把 mix_ 键全部落盘，供重启校验走 SST 路径。
        const auto mixed_flush_start = Clock::now();
        const auto mixed_flush_status = db.Flush();
        const double mixed_flush_secs = SecsSince(mixed_flush_start);
        if (!mixed_flush_status.ok() || !(mixed_flush_secs > 0.0) || !std::isfinite(mixed_flush_secs)) {
            std::fprintf(stderr, "mixed Flush failed or duration unavailable: %s\n",
                mixed_flush_status.ok() ? "non-positive duration" : mixed_flush_status.ToString().c_str()); return 1;
        }
        std::printf("[MT-MIXED-FLUSH] %.3fs status=OK\n", mixed_flush_secs);

        // ====================================================================
        // 阶段 4：再次单线程验证（检查多线程读是否影响数据）
        // 混合读写后再验基线键 + 全部 mix_ 键，排除"读路径破坏数据"的可能。
        // ====================================================================
        std::printf("--- Post-MT verify phase ---\n");
        int post_errors = 0;
        // 循环: 基线键必须原值不变（混合阶段只写 mix_ 前缀，不应触碰 key_）。
        for (int i = 0; i < kKeys; ++i) {
            std::string k = "key_" + std::to_string(i);
            auto status = db.Get(k, &vv);
            if (!status.ok() || vv != val) ++post_errors;
        }
        // 双层循环: 按线程号×下标重构每个 mix_ 键及其精确期望值。
        for (int thread = 0; thread < num_threads; ++thread) {
            for (int i = 0; i < kOpsPerThread; ++i) {
                // 奇数下标是读操作，没有对应 mix_ 键，跳过。
                if ((i % 2) != 0) continue;
                const std::string expected = "mix:" + std::to_string(thread) + ":" +
                    std::to_string(i);
                auto status = db.Get("mix_" + std::to_string(thread) + "_" +
                    std::to_string(i), &vv);
                if (!status.ok() || vv != expected) ++post_errors;
            }
        }
        std::printf("  Post-MT verify: errors=%d\n", post_errors);
        if (post_errors != 0) return 1;
    }

    // 重启校验：上面的 DB 已正常析构并 Flush，重新打开同一目录读取 CURRENT/MANIFEST/SST；
    // 这是 clean restart，不代表进程崩溃后的 WAL replay。
    // 默认口径共 290 万键 = 50 万基线 + 8×20 万并发写 + 8×10 万混合写，
    // 逐条比对精确值——守护"正常关闭后所有写入必须完整恢复"的不变量。
    std::printf("--- Recovery verification ---\n");
    double recovery_open_ms = 0.0;
    double recovery_verify_ms = 0.0;
    const uint64_t verified_keys = static_cast<uint64_t>(kKeys) +
        static_cast<uint64_t>(num_threads) * kOpsPerThread + mixed_puts_expected;
    {
        const auto recovery_open_start = Clock::now();
        lsm::DB db(opt);
        recovery_open_ms = std::chrono::duration<double, std::milli>(
            Clock::now() - recovery_open_start).count();
        const auto recovery_verify_start = Clock::now();
        std::string value;
        // 循环: 校验 50 万基线键。
        for (int i = 0; i < kKeys; ++i) {
            auto status = db.Get("key_" + std::to_string(i), &value);
            if (!status.ok() || value != val) {
                std::fprintf(stderr, "recovery mismatch for base key %d: %s\n",
                    i, status.ToString().c_str());
                return 1;
            }
        }
        // 双层循环: 校验 160 万并发写键（全部下标）与 80 万混合写键（偶数下标）。
        for (int thread = 0; thread < num_threads; ++thread) {
            for (int i = 0; i < kOpsPerThread; ++i) {
                const std::string expected = std::to_string(thread) + ":" +
                    std::to_string(i);
                auto status = db.Get("mt_" + std::to_string(thread) + "_" +
                    std::to_string(i), &value);
                if (!status.ok() || value != expected) {
                    std::fprintf(stderr, "recovery mismatch for mt key %d:%d: %s\n",
                        thread, i, status.ToString().c_str());
                    return 1;
                }
            }
            for (int i = 0; i < kOpsPerThread; ++i) {
                // 奇数下标是读操作，无对应 mix_ 键，跳过。
                if ((i % 2) != 0) continue;
                const std::string expected = "mix:" + std::to_string(thread) + ":" +
                    std::to_string(i);
                auto status = db.Get("mix_" + std::to_string(thread) + "_" +
                    std::to_string(i), &value);
                if (!status.ok() || value != expected) {
                    std::fprintf(stderr, "recovery mismatch for mixed key %d:%d: %s\n",
                        thread, i, status.ToString().c_str());
                    return 1;
                }
            }
        }

        recovery_verify_ms = std::chrono::duration<double, std::milli>(
            Clock::now() - recovery_verify_start).count();
    }
    // clean_open 只包含正常关闭后的 DB open/MANIFEST/SST 加载，不代表 crash-WAL replay。
    std::printf("[MT-RECOVERY] clean_open_ms=%.3f verify_ms=%.3f total_ms=%.3f "
        "verified_keys=%llu recovery_kind=clean_restart\n",
        recovery_open_ms, recovery_verify_ms, recovery_open_ms + recovery_verify_ms,
        (unsigned long long)verified_keys);
    return 0;
}