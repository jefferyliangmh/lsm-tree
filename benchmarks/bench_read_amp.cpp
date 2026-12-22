// ============================================================================
// 文件: benchmarks/bench_read_amp.cpp
// 模块: L0 布局对只读查询放大的影响
//
// 先将写入数据显式 Flush 到 SST，再对未 Compact 与 Compact 后的布局进行
// 相同随机键序列、相同并发度的预热和三轮测量。每轮以 DB 统计增量核验
// Get 数、逻辑 block read/bytes、cache lookup/hit/miss 的分母与计数一致性。
// block_reads 是引擎逻辑 SST block 读取，不代表物理设备 I/O。
// ============================================================================
#include <algorithm>
#include "bench_temp_dir.h"
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <numeric>
#include <random>
#include <memory>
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
    if (v.empty()) return 0.0;
    std::sort(v.begin(), v.end());
    const size_t n = v.size();
    return n % 2 ? v[n / 2] : (v[n / 2 - 1] + v[n / 2]) / 2.0;
}
static double Mad(const std::vector<double>& v) {
    if (v.empty()) return 0.0;
    const double m = Median(v);
    std::vector<double> d;
    for (double x : v) d.push_back(std::abs(x - m));
    return Median(std::move(d));
}
static double CvPct(const std::vector<double>& v) {
    if (v.size() < 2) return 0.0;
    const double mean = std::accumulate(v.begin(), v.end(), 0.0) / v.size();
    if (mean == 0.0) return 0.0;
    double variance = 0.0;
    for (double x : v) variance += (x - mean) * (x - mean);
    return std::sqrt(variance / v.size()) / std::abs(mean) * 100.0;
}
static bool WaitForMaintenanceIdle(lsm::DB& db, const char* label,
    std::chrono::milliseconds timeout = std::chrono::seconds(30)) {
    const auto deadline = Clock::now() + timeout;
    lsm::Stats stats;
    do {
        // Poll with a weak snapshot: the quiescent form is reserved for the
        // final snapshot after all producers and maintenance tasks have stopped.
        stats = db.GetStats();
        const bool idle = stats.pending_compaction_bytes == 0 &&
            stats.immutable_memtables == 0 &&
            stats.flush_backlog_depth == 0 && stats.flush_tasks_inflight == 0 &&
            stats.compaction_backlog_depth == 0 && stats.compaction_tasks_inflight == 0 &&
            stats.flush_tasks_submitted == stats.flush_tasks_started &&
            stats.scheduler_flush_tasks == stats.flush_tasks_submitted &&
            stats.compaction_tasks_submitted == stats.compaction_tasks_started &&
            stats.scheduler_compaction_tasks == stats.compaction_tasks_submitted;
        if (idle) return true;
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    } while (Clock::now() < deadline);
    std::fprintf(stderr,
        "%s maintenance did not quiesce within %lldms: pending=%llu immutable=%zu "
        "flush_backlog=%zu flush_inflight=%zu flush_submitted/started/completed=%llu/%llu/%llu "
        "compaction_backlog=%zu compaction_inflight=%zu "
        "compaction_submitted/started/completed=%llu/%llu/%llu\n",
        label, static_cast<long long>(timeout.count()),
        static_cast<unsigned long long>(stats.pending_compaction_bytes),
        stats.immutable_memtables, stats.flush_backlog_depth, stats.flush_tasks_inflight,
        static_cast<unsigned long long>(stats.flush_tasks_submitted),
        static_cast<unsigned long long>(stats.flush_tasks_started),
        static_cast<unsigned long long>(stats.scheduler_flush_tasks),
        stats.compaction_backlog_depth, stats.compaction_tasks_inflight,
        static_cast<unsigned long long>(stats.compaction_tasks_submitted),
        static_cast<unsigned long long>(stats.compaction_tasks_started),
        static_cast<unsigned long long>(stats.scheduler_compaction_tasks));
    return false;
}
struct Result {
    double ops_s = 0.0, block_reads_get = 0.0, block_bytes_get = 0.0;
    double cache_hit_pct = -1.0;
    size_t l0_files = 0;
    uint64_t pending_bytes = 0;
};
static bool ReadPass(lsm::DB& db, const std::vector<std::string>& keys,
    const std::vector<size_t>& order, const std::string& expected, int threads,
    Result* out) {
    if (!out || threads < 1 || order.empty()) return false;
    std::atomic<int> ready{0};
    std::atomic<bool> start{false};
    std::vector<uint64_t> thread_errors(static_cast<size_t>(threads), 0);
    std::vector<std::thread> workers;
    workers.reserve(static_cast<size_t>(threads));
    const size_t base = order.size() / static_cast<size_t>(threads);
    const size_t rem = order.size() % static_cast<size_t>(threads);
    for (int t = 0; t < threads; ++t) {
        const size_t begin = static_cast<size_t>(t) * base +
            std::min(static_cast<size_t>(t), rem);
        const size_t count = base + (static_cast<size_t>(t) < rem ? 1u : 0u);
        workers.emplace_back([&, begin, count, t] {
            std::string value;
            uint64_t local_errors = 0;
            ready.fetch_add(1, std::memory_order_release);
            while (!start.load(std::memory_order_acquire)) std::this_thread::yield();
            for (size_t i = 0; i < count; ++i) {
                const auto st = db.Get(keys[order[begin + i]], &value);
                if (!st.ok() || value != expected) ++local_errors;
            }
            thread_errors[static_cast<size_t>(t)] = local_errors;
        });
    }
    while (ready.load(std::memory_order_acquire) != threads) std::this_thread::yield();
    const auto before = db.GetStats(true);
    const auto t0 = Clock::now();
    start.store(true, std::memory_order_release);
    for (auto& worker : workers) worker.join();
    const double seconds = Seconds(t0);
    const auto after = db.GetStats(true);
    uint64_t errors = 0;
    for (uint64_t thread_error_count : thread_errors)
        errors += thread_error_count;
    const uint64_t expected_gets = static_cast<uint64_t>(order.size());
    const uint64_t hits = expected_gets - errors;
    // ReadPass 期间必须维持同一静止 SST 布局；单个残留 L0 文件并不等于仍有
    // pending compaction，不能将“L0 必须为零”误当成静止快照条件。
    if (seconds <= 0.0 || errors != 0 || hits != expected_gets ||
        after.gets < before.gets || after.gets - before.gets != expected_gets ||
        after.block_reads < before.block_reads ||
        after.block_read_bytes < before.block_read_bytes ||
        after.block_cache_lookups < before.block_cache_lookups ||
        after.block_cache_hits < before.block_cache_hits ||
        after.block_cache_misses < before.block_cache_misses ||
        after.level_files != before.level_files ||
        after.flushes != before.flushes ||
        after.pending_compaction_bytes != before.pending_compaction_bytes ||
        after.immutable_memtables != before.immutable_memtables ||
        after.compactions != before.compactions ||
        before.flush_backlog_depth != 0 || after.flush_backlog_depth != 0 ||
        before.flush_tasks_inflight != 0 || after.flush_tasks_inflight != 0 ||
        before.compaction_backlog_depth != 0 || after.compaction_backlog_depth != 0 ||
        before.compaction_tasks_inflight != 0 || after.compaction_tasks_inflight != 0 ||
        after.flush_tasks_submitted != before.flush_tasks_submitted ||
        after.flush_tasks_started != before.flush_tasks_started ||
        after.compaction_tasks_submitted != before.compaction_tasks_submitted ||
        after.compaction_tasks_started != before.compaction_tasks_started ||
        before.flush_tasks_submitted != before.flush_tasks_started ||
        after.flush_tasks_submitted != after.flush_tasks_started ||
        before.compaction_tasks_submitted != before.compaction_tasks_started ||
        after.compaction_tasks_submitted != after.compaction_tasks_started ||
        before.scheduler_flush_tasks != before.flush_tasks_submitted ||
        after.scheduler_flush_tasks != after.flush_tasks_submitted ||
        before.scheduler_compaction_tasks != before.compaction_tasks_submitted ||
        after.scheduler_compaction_tasks != after.compaction_tasks_submitted ||
        after.pending_compaction_bytes != 0 || after.immutable_memtables != 0)
        return false;
    const uint64_t reads = after.block_reads - before.block_reads;
    const uint64_t bytes = after.block_read_bytes - before.block_read_bytes;
    const uint64_t lookups = after.block_cache_lookups - before.block_cache_lookups;
    const uint64_t cache_hits = after.block_cache_hits - before.block_cache_hits;
    const uint64_t cache_misses = after.block_cache_misses - before.block_cache_misses;
    // ReadAmp 的工作集明显大于 8MiB block cache；若一个测量轮次没有真实
    // block read/cache miss，则它只是全热缓存吞吐，不能作为读放大观测结果。
    if (lookups != cache_hits + cache_misses || reads == 0 || bytes == 0 ||
        cache_misses == 0) return false;
    out->ops_s = expected_gets / seconds;
    out->block_reads_get = static_cast<double>(reads) / expected_gets;
    out->block_bytes_get = static_cast<double>(bytes) / expected_gets;
    out->cache_hit_pct = lookups == 0 ? -1.0 :
        static_cast<double>(cache_hits) / lookups * 100.0;
    out->l0_files = after.level_files.empty() ? 0 : after.level_files[0];
    out->pending_bytes = after.pending_compaction_bytes;
    return true;
}
static bool MeasureState(lsm::DB& db, const char* label,
    const std::vector<std::string>& keys, const std::vector<size_t>& order,
    const std::string& value, int threads) {
    Result warm;
    if (!ReadPass(db, keys, order, value, threads, &warm)) {
        std::fprintf(stderr, "%s warmup invalid\n", label);
        return false;
    }
    std::vector<double> ops, reads, bytes, cache;
    for (int i = 0; i < 3; ++i) {
        Result r;
        if (!ReadPass(db, keys, order, value, threads, &r)) {
            std::fprintf(stderr, "%s round=%d invalid\n", label, i + 1);
            return false;
        }
        ops.push_back(r.ops_s);
        reads.push_back(r.block_reads_get);
        bytes.push_back(r.block_bytes_get);
        if (r.cache_hit_pct >= 0.0) cache.push_back(r.cache_hit_pct);
        std::printf("[%s-round] round=%d ops/s=%.0f logical_block_reads/get=%.4f "
            "logical_block_bytes/get=%.1f cache_hit=%s L0_files=%zu pending_bytes=%llu\n",
            label, i + 1, r.ops_s, r.block_reads_get, r.block_bytes_get,
            r.cache_hit_pct >= 0.0 ? std::to_string(r.cache_hit_pct).c_str() : "unavailable",
            r.l0_files, static_cast<unsigned long long>(r.pending_bytes));
    }
    const auto st = db.GetStats(true);
    std::printf("[%s-summary] rounds=3 ops/s median=%.0f MAD=%.0f CV=%.2f%% "
        "logical_block_reads/get median=%.4f logical_block_bytes/get median=%.1f "
        "cache_hit_pct median=%s L0_files=%zu pending_bytes=%llu\n",
        label, Median(ops), Mad(ops), CvPct(ops), Median(reads), Median(bytes),
        cache.empty() ? "unavailable" : std::to_string(Median(cache)).c_str(),
        st.level_files.empty() ? 0 : st.level_files[0],
        static_cast<unsigned long long>(st.pending_compaction_bytes));
    return true;
}
int main(int argc, char** argv) {
    const int total = argc > 1 ? std::atoi(argv[1]) : 2100000;
    const int readers = argc > 2 ? std::atoi(argv[2]) : 8;
    const int cas = argc > 3 ? std::atoi(argv[3]) : 0;
    if (total < 800001 || total > 10000000 || readers < 1 || readers > 256 ||
        (cas != 0 && cas != 1)) {
        std::fprintf(stderr, "usage: %s [total:800001..10000000] [readers:1..256] [cas:0|1]\n", argv[0]);
        return 2;
    }
    fs::path dir;
    std::error_code ec;
    if (!bench::CreateUniqueTempDirectory("lsm_read_amp", &dir, &ec)) {
        std::fprintf(stderr, "cannot create exclusive benchmark directory: %s\n", ec.message().c_str());
        return 1;
    }
    bench::ScopedDirectoryCleanup temp_cleanup(dir);
    bool ok = true;
    {
        const std::string value(100, 'v');
        std::vector<std::string> keys(static_cast<size_t>(total));
        std::vector<size_t> order(static_cast<size_t>(total));
        for (int i = 0; i < total; ++i) {
            char key[32];
            std::snprintf(key, sizeof(key), "key%08d", i);
            keys[static_cast<size_t>(i)] = key;
            order[static_cast<size_t>(i)] = static_cast<size_t>(i);
        }
        std::mt19937 rng(0x5eed);
        std::shuffle(order.begin(), order.end(), rng);
        lsm::Options opt;
        opt.db_path = dir.string();
        opt.sync_wal = false;
        opt.wal_cas = cas != 0;
        opt.memtable_entries = 400000;
        // 读工作集约 80MiB 以上；8MiB block cache 保证读测量能观察到缓存未命中，
        // 否则全热缓存下 block_reads/get=0，无法评价 L0 布局对读放大的影响。
        opt.block_cache_capacity = 8ull << 20;
        // 保留多个 L0 文件直到 before-compact 读测量结束。Flush 会立即通知后台循环；
        // 本输入上限下最大输出远小于 512，因此用固定高阈值彻底隔离自动 Compaction。
        opt.level0_trigger = 512;
        opt.bg_interval_ms = 3600000;
        auto db = std::make_unique<lsm::DB>(opt);
        std::printf("[options] total=%d readers=%d wal_cas=%d sync_wal=0 memtable_entries=%zu block_cache_bytes=%zu\n",
            total, readers, cas, opt.memtable_entries, opt.block_cache_capacity);
        for (int i = 0; i < total; ++i) {
            if (!db->Put(keys[static_cast<size_t>(i)], value).ok()) {
                std::fprintf(stderr, "prefill Put failed at %d\n", i);
                ok = false;
                break;
            }
        }
        if (ok && db->GetStats(true).puts != static_cast<uint64_t>(total)) ok = false;
        if (ok && !db->Flush().ok()) ok = false;
        // Flush() 成功只表示请求已接受；稳定读测量必须等待后台任务全部完成。
        if (ok && !WaitForMaintenanceIdle(*db, "read-amp pre-measurement")) ok = false;
        if (ok) {
            const auto st = db->GetStats(true);
            const size_t l0_files = st.level_files.empty() ? 0 : st.level_files[0];
            if (st.compactions != 0 || st.pending_compaction_bytes != 0 ||
                st.immutable_memtables != 0 || l0_files < 2 ||
                l0_files >= static_cast<size_t>(opt.level0_trigger) ||
                st.flush_backlog_depth != 0 || st.flush_tasks_inflight != 0 ||
                st.compaction_backlog_depth != 0 || st.compaction_tasks_inflight != 0 ||
                st.flush_tasks_submitted != st.flush_tasks_started ||
                st.scheduler_flush_tasks != st.flush_tasks_submitted ||
                st.compaction_tasks_submitted != st.compaction_tasks_started ||
                st.scheduler_compaction_tasks != st.compaction_tasks_submitted) {
                std::fprintf(stderr,
                    "before-compact state invalid: L0=%zu trigger=%d pending=%llu immutable=%zu compactions=%llu\n",
                    l0_files, opt.level0_trigger,
                    static_cast<unsigned long long>(st.pending_compaction_bytes),
                    st.immutable_memtables,
                    static_cast<unsigned long long>(st.compactions));
                ok = false;
            }
            std::printf("[before-compact-state] L0_files=%zu trigger=%d immutable_current=%zu "
                "immutable_peak=%zu pending_bytes=%llu flushes=%llu compactions=%llu\n",
                l0_files, opt.level0_trigger, st.immutable_memtables, st.immutable_memtables_peak,
                static_cast<unsigned long long>(st.pending_compaction_bytes),
                static_cast<unsigned long long>(st.flushes),
                static_cast<unsigned long long>(st.compactions));
            if (ok)
                ok = MeasureState(*db, "before-compact-warm", keys, order, value, readers);
        }
        // 关闭第一阶段 DB 后重新打开相同 SST。第一阶段阈值故意高于文件数，
        // 保证多 L0 对照读测量期间不会自动 Compact；第二阶段把阈值调整到当前
        // L0 文件数，前台 Compact 才会真实选中任务。后台巡检仍延后，避免竞态。
        db.reset();
        if (ok) {
            opt.level0_trigger = std::max(2,
                (total + static_cast<int>(opt.memtable_entries) - 1) /
                    static_cast<int>(opt.memtable_entries));
            db = std::make_unique<lsm::DB>(opt);
            const auto before_compact = db->GetStats(true);
            const size_t before_compact_l0 =
                before_compact.level_files.empty() ? 0 : before_compact.level_files[0];
            if (before_compact_l0 < static_cast<size_t>(opt.level0_trigger) ||
                before_compact.pending_compaction_bytes != 0 ||
                before_compact.immutable_memtables != 0 ||
                before_compact.compactions != 0 ||
                before_compact.flush_backlog_depth != 0 ||
                before_compact.flush_tasks_inflight != 0 ||
                before_compact.compaction_backlog_depth != 0 ||
                before_compact.compaction_tasks_inflight != 0 ||
                before_compact.flush_tasks_submitted != before_compact.flush_tasks_started ||
                before_compact.scheduler_flush_tasks != before_compact.flush_tasks_submitted ||
                before_compact.compaction_tasks_submitted != before_compact.compaction_tasks_started ||
                before_compact.scheduler_compaction_tasks != before_compact.compaction_tasks_submitted) {
                std::fprintf(stderr,
                    "reopened pre-compact layout invalid: L0=%zu trigger=%d pending=%llu immutable=%zu compactions=%llu\n",
                    before_compact_l0, opt.level0_trigger,
                    static_cast<unsigned long long>(before_compact.pending_compaction_bytes),
                    before_compact.immutable_memtables,
                    static_cast<unsigned long long>(before_compact.compactions));
                ok = false;
            }
            if (ok) {
                const auto t0 = Clock::now();
                const auto compact_status = db->Compact();
                const double elapsed = Seconds(t0);
                if (!compact_status.ok()) ok = false;
                else if (!WaitForMaintenanceIdle(*db, "read-amp post-compaction")) ok = false;
                else {
                    const auto compacted = db->GetStats(true);
                    const size_t l0_files = compacted.level_files.empty() ? 0 :
                        compacted.level_files[0];
                    // Leveled compaction may legitimately leave one unmergeable L0 file.
                    // Require progress (fewer L0 files), actual compaction and no pending work.
                    if (l0_files >= before_compact_l0 ||
                        compacted.compactions <= before_compact.compactions ||
                        compacted.pending_compaction_bytes != 0 ||
                        compacted.immutable_memtables != 0 ||
                        compacted.flush_backlog_depth != 0 || compacted.flush_tasks_inflight != 0 ||
                        compacted.compaction_backlog_depth != 0 || compacted.compaction_tasks_inflight != 0 ||
                        compacted.flush_tasks_submitted != compacted.flush_tasks_started ||
                        compacted.scheduler_flush_tasks != compacted.flush_tasks_submitted ||
                        compacted.compaction_tasks_submitted != compacted.compaction_tasks_started ||
                        compacted.scheduler_compaction_tasks != compacted.compaction_tasks_submitted) {
                        std::fprintf(stderr,
                            "post-compact layout invalid: L0=%zu before=%zu pending=%llu immutable=%zu compactions=%llu before_compactions=%llu\n",
                            l0_files, before_compact_l0,
                            static_cast<unsigned long long>(compacted.pending_compaction_bytes),
                            compacted.immutable_memtables,
                            static_cast<unsigned long long>(compacted.compactions),
                            static_cast<unsigned long long>(before_compact.compactions));
                        ok = false;
                    } else {
                        std::printf("[compact] seconds=%.3f L0_files=%zu before_L0_files=%zu trigger=%d pending_bytes=%llu\n",
                            elapsed, l0_files, before_compact_l0, opt.level0_trigger,
                            static_cast<unsigned long long>(compacted.pending_compaction_bytes));
                        ok = MeasureState(*db, "after-compact-warm", keys, order, value, readers);
                    }
                }
            }
        }
    }
    fs::remove_all(dir, ec);
    return ok && !ec ? 0 : 1;
}
