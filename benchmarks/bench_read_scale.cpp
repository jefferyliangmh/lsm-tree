// ============================================================================
// 文件: benchmarks/bench_read_scale.cpp
// 模块: 稳定 SST 布局下 Get 并发伸缩性
//
// 数据写入后显式 Flush；全键先统一预热，线程创建和启动屏障在计时外。
// 各线程分片覆盖全量 key（含余数），核验 value、Get 计数和逻辑 block 统计。
// 本基准不声称测量 immutable memtable 堆积；该场景需独立受控负载。
// ============================================================================
#include <algorithm>
#include "bench_temp_dir.h"
#include "bench_stats.h"
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <string>
#include <thread>
#include <utility>
#include <vector>
#include "lsm/db.h"
#include "lsm/options.h"

using Clock = std::chrono::steady_clock;
namespace fs = std::filesystem;
static double Seconds(Clock::time_point t) {
    return std::chrono::duration<double>(Clock::now() - t).count();
}
static double Median(std::vector<double> v) {
    std::sort(v.begin(), v.end());
    const size_t n = v.size();
    return n % 2 ? v[n / 2] : (v[n / 2 - 1] + v[n / 2]) / 2.0;
}
static double Mad(const std::vector<double>& v) {
    const double m = Median(v);
    std::vector<double> d;
    for (double x : v) d.push_back(std::abs(x - m));
    return Median(std::move(d));
}
static bool WaitForMaintenanceIdle(lsm::DB& db, const char* label,
    std::chrono::milliseconds timeout = std::chrono::seconds(30)) {
    lsm::Stats settled;
    return bench::WaitForMaintenanceIdle(db, label, &settled, timeout);
}

int main(int argc, char** argv) {
    const int total = argc > 1 ? std::atoi(argv[1]) : 2000000;
    const int mt_entries = argc > 2 ? std::atoi(argv[2]) : 400000;
    if (total < 100 || total > 10000000 || mt_entries < 100 ||
        mt_entries > total * 2) {
        std::fprintf(stderr, "usage: %s [total:100..10000000] [memtable_entries:100..2*total; estimated flushes <=256]\n", argv[0]);
        return 2;
    }
    const int estimated_flushes = (total + mt_entries - 1) / mt_entries;
    if (estimated_flushes > 256) {
        std::fprintf(stderr, "estimated flush count exceeds 256; increase memtable_entries\n");
        return 2;
    }
    fs::path dir;
    std::error_code ec;
    if (!bench::CreateUniqueTempDirectory("lsm_read_scale", &dir, &ec)) {
        std::fprintf(stderr, "cannot create exclusive benchmark directory: %s\n", ec.message().c_str());
        return 1;
    }
    bench::ScopedDirectoryCleanup temp_cleanup(dir);
    bool ok = true;
    size_t stable_l0_files = 0;
    std::vector<size_t> stable_level_files;
    uint64_t stable_flushes = 0;
    uint64_t stable_compactions = 0;
    uint64_t stable_flush_tasks_submitted = 0, stable_flush_tasks_started = 0;
    uint64_t stable_compaction_tasks_submitted = 0, stable_compaction_tasks_started = 0;
    {
        lsm::Options opt;
        opt.db_path = dir.string();
        opt.memtable_entries = static_cast<size_t>(mt_entries);
        // CLI 将估算 Flush 数限制为 256；实际输出还可能包含最终代际的额外 SST。
        // 本基准只测量 flushed multi-L0 Get，不测量 Compaction，因此用 512 作为
        // 明确高于最大可能 L0 文件数的触发线，而不是依赖估算值猜测余量。
        opt.level0_trigger = 512;
        opt.bg_interval_ms = 3600000;
        lsm::DB db(opt);
        const std::string expected(25, 'x');
        std::vector<std::string> keys(static_cast<size_t>(total));
        for (int i = 0; i < total; ++i) {
            char key[32];
            std::snprintf(key, sizeof(key), "key%08d", i);
            keys[static_cast<size_t>(i)] = key;
            if (!db.Put(keys[static_cast<size_t>(i)], expected).ok()) {
                std::fprintf(stderr, "Put failed at %d\n", i);
                ok = false;
                break;
            }
        }
        if (ok && !db.Flush().ok()) ok = false;
        // Flush() 成功只表示请求已接受；等待 scheduler completion 发布后再固定读布局。
        if (ok && !WaitForMaintenanceIdle(db, "read-scale pre-measurement")) ok = false;
        // 本基准刻意将 level0_trigger 设为高于 Flush 实际产出的 L0 文件数，
        // 因为 Flush 会通知后台循环立即唤醒，bg_interval_ms 不能阻止这次唤醒。
        // 此处验证阈值严格高于实际布局，而不是仅依据估算值认为没有压缩任务。
        if (ok) {
            const auto layout = db.GetStats(true);
            const size_t l0_files = layout.level_files.empty() ? 0 : layout.level_files[0];
            std::printf("[read-scale-layout] mode=flushed-multi-L0-SST L0_files=%zu trigger=%d pending_bytes=%llu "
                "flushes=%llu compactions=%llu stats_consistency=weakly_consistent maintenance=idle\n",
                l0_files, opt.level0_trigger,
                static_cast<unsigned long long>(layout.pending_compaction_bytes),
                static_cast<unsigned long long>(layout.flushes),
                static_cast<unsigned long long>(layout.compactions));
            // 稳定读布局要求没有进行中的维护；L0 文件数还必须低于触发阈值，
            // 避免 Flush 通知唤醒后台线程后在读测期间开始 Compaction。
            if (l0_files >= static_cast<size_t>(opt.level0_trigger) ||
                layout.pending_compaction_bytes != 0 || layout.immutable_memtables != 0 ||
                layout.flush_backlog_depth != 0 || layout.flush_tasks_inflight != 0 ||
                layout.compaction_backlog_depth != 0 || layout.compaction_tasks_inflight != 0 ||
                layout.compactions != 0 ||
                layout.flush_tasks_started != layout.flush_tasks_submitted ||
                layout.compaction_tasks_started != layout.compaction_tasks_submitted ||
                layout.scheduler_flush_tasks != layout.flush_tasks_submitted ||
                layout.scheduler_compaction_tasks != layout.compaction_tasks_submitted) {
                std::fprintf(stderr,
                    "read-scale layout is not quiescent: L0=%zu trigger=%d pending=%llu immutable=%zu "
                    "flush_backlog=%zu flush_inflight=%zu compaction_backlog=%zu compaction_inflight=%zu "
                    "compactions=%llu flush_tasks_started/submitted=%llu/%llu "
                    "flush_tasks_completed/submitted=%llu/%llu "
                    "compaction_tasks_started/submitted=%llu/%llu "
                    "compaction_tasks_completed/submitted=%llu/%llu\n",
                    l0_files, opt.level0_trigger,
                    static_cast<unsigned long long>(layout.pending_compaction_bytes),
                    layout.immutable_memtables, layout.flush_backlog_depth, layout.flush_tasks_inflight,
                    layout.compaction_backlog_depth, layout.compaction_tasks_inflight,
                    static_cast<unsigned long long>(layout.compactions),
                    static_cast<unsigned long long>(layout.flush_tasks_started),
                    static_cast<unsigned long long>(layout.flush_tasks_submitted),
                    static_cast<unsigned long long>(layout.scheduler_flush_tasks),
                    static_cast<unsigned long long>(layout.flush_tasks_submitted),
                    static_cast<unsigned long long>(layout.compaction_tasks_started),
                    static_cast<unsigned long long>(layout.compaction_tasks_submitted),
                    static_cast<unsigned long long>(layout.scheduler_compaction_tasks),
                    static_cast<unsigned long long>(layout.compaction_tasks_submitted));
                ok = false;
            }
            stable_l0_files = l0_files;
            stable_level_files = layout.level_files;
            stable_flushes = layout.flushes;
            stable_compactions = layout.compactions;
            stable_flush_tasks_submitted = layout.flush_tasks_submitted;
            stable_flush_tasks_started = layout.flush_tasks_started;
            stable_compaction_tasks_submitted = layout.compaction_tasks_submitted;
            stable_compaction_tasks_started = layout.compaction_tasks_started;
        }
        // Warm the full key set before comparing concurrency levels.
        std::string value;
        if (ok) {
            for (const auto& key : keys) {
                const auto st = db.Get(key, &value);
                if (!st.ok() || value != expected) { ok = false; break; }
            }
        }
        for (int threads : {1, 2, 4, 8, 16}) {
            if (!ok) break;
            std::vector<double> ops_s, block_reads_get, block_bytes_get;
            std::vector<double> cache_lookups_get, cache_hit_pct;
            for (int round = 0; round < 3; ++round) {
                std::atomic<int> ready{0};
                std::atomic<bool> start{false};
                std::vector<uint64_t> thread_errors(static_cast<size_t>(threads), 0);
                std::vector<std::thread> workers;
                // 静止基线在读线程创建前取得；不得对尚未 join 的 worker 请求静止快照。
                const auto before = db.GetStats(true);
                const size_t base = keys.size() / static_cast<size_t>(threads);
                const size_t rem = keys.size() % static_cast<size_t>(threads);
                for (int t = 0; t < threads; ++t) {
                    const size_t begin = static_cast<size_t>(t) * base +
                        std::min(static_cast<size_t>(t), rem);
                    const size_t count = base + (static_cast<size_t>(t) < rem ? 1u : 0u);
                    workers.emplace_back([&, begin, count, t] {
                        std::string got;
                        uint64_t local_errors = 0;
                        ready.fetch_add(1, std::memory_order_release);
                        while (!start.load(std::memory_order_acquire)) std::this_thread::yield();
                        for (size_t i = 0; i < count; ++i) {
                            const auto st = db.Get(keys[begin + i], &got);
                            if (!st.ok() || got != expected) ++local_errors;
                        }
                        thread_errors[static_cast<size_t>(t)] = local_errors;
                    });
                }
                while (ready.load(std::memory_order_acquire) != threads) std::this_thread::yield();
                const auto t0 = Clock::now();
                start.store(true, std::memory_order_release);
                for (auto& worker : workers) worker.join();
                const double seconds = Seconds(t0);
                const auto after = db.GetStats(true);
                uint64_t errors = 0;
                for (uint64_t thread_error_count : thread_errors)
                    errors += thread_error_count;
                const uint64_t hits = static_cast<uint64_t>(total) - errors;
                const size_t after_l0_files =
                    after.level_files.empty() ? 0 : after.level_files[0];
                const bool cache_counters_monotonic =
                    after.block_cache_lookups >= before.block_cache_lookups &&
                    after.block_cache_hits >= before.block_cache_hits &&
                    after.block_cache_misses >= before.block_cache_misses;
                const uint64_t cache_lookups = cache_counters_monotonic
                    ? after.block_cache_lookups - before.block_cache_lookups : 0;
                const uint64_t cache_hits = cache_counters_monotonic
                    ? after.block_cache_hits - before.block_cache_hits : 0;
                const uint64_t cache_misses = cache_counters_monotonic
                    ? after.block_cache_misses - before.block_cache_misses : 0;
                if (seconds <= 0.0 || !std::isfinite(seconds) ||
                    !cache_counters_monotonic || errors != 0 ||
                    hits != static_cast<uint64_t>(total) ||
                    cache_lookups != cache_hits + cache_misses ||
                    after.gets < before.gets ||
                    after.gets - before.gets != static_cast<uint64_t>(total) ||
                    after.block_reads < before.block_reads ||
                    after.block_read_bytes < before.block_read_bytes ||
                    after.block_cache_lookups < before.block_cache_lookups ||
                    after.block_cache_hits < before.block_cache_hits ||
                    after.block_cache_misses < before.block_cache_misses ||
                    after_l0_files != stable_l0_files ||
                    before.level_files != stable_level_files ||
                    after.level_files != stable_level_files ||
                    before.flushes != stable_flushes || after.flushes != stable_flushes ||
                    after.pending_compaction_bytes != 0 ||
                    after.immutable_memtables != 0 ||
                    before.flush_backlog_depth != 0 || after.flush_backlog_depth != 0 ||
                    before.flush_tasks_inflight != 0 || after.flush_tasks_inflight != 0 ||
                    before.compaction_backlog_depth != 0 || after.compaction_backlog_depth != 0 ||
                    before.compaction_tasks_inflight != 0 || after.compaction_tasks_inflight != 0 ||
                    before.flush_tasks_submitted != before.flush_tasks_started ||
                    after.flush_tasks_submitted != after.flush_tasks_started ||
                    before.compaction_tasks_submitted != before.compaction_tasks_started ||
                    after.compaction_tasks_submitted != after.compaction_tasks_started ||
                    after.flush_tasks_submitted != stable_flush_tasks_submitted ||
                    after.flush_tasks_started != stable_flush_tasks_started ||
                    after.compaction_tasks_submitted != stable_compaction_tasks_submitted ||
                    after.compaction_tasks_started != stable_compaction_tasks_started ||
                    after.scheduler_flush_tasks != before.scheduler_flush_tasks ||
                    after.scheduler_compaction_tasks != before.scheduler_compaction_tasks ||
                    after.scheduler_flush_tasks != after.flush_tasks_submitted ||
                    after.scheduler_compaction_tasks != after.compaction_tasks_submitted ||
                    after.compactions != stable_compactions) {
                    std::fprintf(stderr,
                        "read scale invalid threads=%d round=%d errors=%llu hits=%llu L0=%zu/%zu pending=%llu immutable=%zu compactions=%llu/%llu\n",
                        threads, round + 1, static_cast<unsigned long long>(errors),
                        static_cast<unsigned long long>(hits), after_l0_files, stable_l0_files,
                        static_cast<unsigned long long>(after.pending_compaction_bytes),
                        after.immutable_memtables,
                        static_cast<unsigned long long>(after.compactions),
                        static_cast<unsigned long long>(stable_compactions));
                    ok = false;
                    break;
                }
                ops_s.push_back(static_cast<double>(total) / seconds);
                block_reads_get.push_back(static_cast<double>(
                    after.block_reads - before.block_reads) / total);
                block_bytes_get.push_back(static_cast<double>(
                    after.block_read_bytes - before.block_read_bytes) / total);
                cache_lookups_get.push_back(static_cast<double>(cache_lookups) / total);
                if (cache_lookups != 0)
                    cache_hit_pct.push_back(
                        static_cast<double>(cache_hits) / cache_lookups * 100.0);
            }
            if (ok) {
                const bool cache_hit_pct_available =
                    cache_hit_pct.size() == ops_s.size();
                const std::string cache_hit_pct_summary = cache_hit_pct_available
                    ? std::to_string(Median(cache_hit_pct)) : "unavailable";
                std::printf("[read-scale] mode=prewarmed-cache threads=%d rounds=%zu ops/s median=%.0f MAD=%.0f "
                    "logical_block_reads/get median=%.4f logical_block_bytes/get median=%.1f "
                    "block_cache_lookups/get median=%.4f cache_hit_pct median=%s stats_consistency=weakly_consistent maintenance=idle\n",
                    threads, ops_s.size(), Median(ops_s), Mad(ops_s),
                    Median(block_reads_get), Median(block_bytes_get),
                    Median(cache_lookups_get), cache_hit_pct_summary.c_str());
            }
        }
    }
    fs::remove_all(dir, ec);
    return ok && !ec ? 0 : 1;
}
