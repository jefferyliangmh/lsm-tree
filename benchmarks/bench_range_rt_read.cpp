// Range-tombstone point-read amplification probe.
//
// The same key range is measured before deletion (live hits) and after deletion
// (range-tombstone misses). Survivor hits and unrelated absent-key misses are
// controls. Key construction, Flush/Compact, and warmup stay outside timed Get
// windows. Each class has three rounds with exact counter/layout validation.
#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <random>
#include <string>
#include <utility>
#include <vector>
#include "bench_stats.h"
#include "lsm/db.h"
#include "lsm/options.h"

using Clock = std::chrono::steady_clock;
namespace fs = std::filesystem;

static bool ParseBoundedInt(const char* text, int minimum, int maximum, int* value) {
    if (!text || !*text || !value) return false;
    char* end = nullptr;
    const long parsed = std::strtol(text, &end, 10);
    if (end == text || *end != '\0' || parsed < minimum || parsed > maximum)
        return false;
    *value = static_cast<int>(parsed);
    return true;
}
static double Sec(Clock::time_point t) {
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
    d.reserve(v.size());
    for (double x : v) d.push_back(std::abs(x - m));
    return Median(std::move(d));
}
static std::string Key(int i, const char* prefix = "key") {
    char b[40];
    std::snprintf(b, sizeof(b), "%s%08d", prefix, i);
    return b;
}
static bool MaintenanceIdle(const lsm::Stats& s) {
    return s.pending_compaction_bytes == 0 && s.immutable_memtables == 0 &&
        s.flush_backlog_depth == 0 && s.flush_tasks_inflight == 0 &&
        s.compaction_backlog_depth == 0 && s.compaction_tasks_inflight == 0 &&
        s.flush_tasks_submitted == s.flush_tasks_started &&
        s.scheduler_flush_tasks == s.flush_tasks_submitted &&
        s.compaction_tasks_submitted == s.compaction_tasks_started &&
        s.scheduler_compaction_tasks == s.compaction_tasks_submitted;
}
static bool SameReadLayout(const lsm::Stats& base,
    const lsm::Stats& before, const lsm::Stats& after) {
    return MaintenanceIdle(base) && MaintenanceIdle(before) && MaintenanceIdle(after) &&
        base.level_files == before.level_files && base.level_files == after.level_files &&
        base.flushes == before.flushes && base.flushes == after.flushes &&
        base.compactions == before.compactions && base.compactions == after.compactions &&
        base.flush_tasks_submitted == before.flush_tasks_submitted &&
        base.flush_tasks_submitted == after.flush_tasks_submitted &&
        base.flush_tasks_started == before.flush_tasks_started &&
        base.flush_tasks_started == after.flush_tasks_started &&
        base.scheduler_flush_tasks == before.scheduler_flush_tasks &&
        base.scheduler_flush_tasks == after.scheduler_flush_tasks &&
        base.compaction_tasks_submitted == before.compaction_tasks_submitted &&
        base.compaction_tasks_submitted == after.compaction_tasks_submitted &&
        base.compaction_tasks_started == before.compaction_tasks_started &&
        base.compaction_tasks_started == after.compaction_tasks_started &&
        base.scheduler_compaction_tasks == before.scheduler_compaction_tasks &&
        base.scheduler_compaction_tasks == after.scheduler_compaction_tasks;
}
struct ReadResult {
    std::vector<double> ops_s;
    std::vector<double> block_reads_per_get;
    std::vector<double> block_bytes_per_get;
    std::vector<double> cache_hit_pct;
};
static bool RunReadClass(lsm::DB& db, const char* label,
    const std::vector<std::string>& keys, const std::string& expected,
    bool expect_not_found, int reads, ReadResult* result) {
    if (!result || keys.empty() || reads < 1) return keys.empty();
    std::string value;
    auto verify_one = [&](const std::string& key) {
        const auto status = db.Get(key, &value);
        return expect_not_found ? status.IsNotFound() :
            (status.ok() && value == expected);
    };

    // Warm the exact same query sequence before taking the measured baseline.
    for (int i = 0; i < reads; ++i)
        if (!verify_one(keys[static_cast<size_t>(i) % keys.size()])) return false;
    const lsm::Stats stable = db.GetStats(true);
    if (!MaintenanceIdle(stable)) return false;

    result->ops_s.clear();
    result->block_reads_per_get.clear();
    result->block_bytes_per_get.clear();
    result->cache_hit_pct.clear();
    for (int round = 0; round < 3; ++round) {
        const lsm::Stats before = db.GetStats(true);
        if (!MaintenanceIdle(before)) return false;
        const auto begin = Clock::now();
        for (int i = 0; i < reads; ++i) {
            if (!verify_one(keys[static_cast<size_t>(i) % keys.size()])) {
                std::fprintf(stderr, "%s round=%d value/status mismatch at op=%d\n",
                    label, round + 1, i);
                return false;
            }
        }
        const double seconds = Sec(begin);
        const lsm::Stats after = db.GetStats(true);
        if (seconds <= 0.0 || after.gets < before.gets ||
            after.gets - before.gets != static_cast<uint64_t>(reads) ||
            after.block_reads < before.block_reads ||
            after.block_read_bytes < before.block_read_bytes ||
            after.block_cache_lookups < before.block_cache_lookups ||
            after.block_cache_hits < before.block_cache_hits ||
            after.block_cache_misses < before.block_cache_misses ||
            !SameReadLayout(stable, before, after)) {
            std::fprintf(stderr, "%s round=%d counters/layout not stable\n", label, round + 1);
            return false;
        }
        const uint64_t block_reads = after.block_reads - before.block_reads;
        const uint64_t block_bytes = after.block_read_bytes - before.block_read_bytes;
        const uint64_t lookups = after.block_cache_lookups - before.block_cache_lookups;
        const uint64_t cache_hits = after.block_cache_hits - before.block_cache_hits;
        const uint64_t cache_misses = after.block_cache_misses - before.block_cache_misses;
        if (lookups != cache_hits + cache_misses) {
            std::fprintf(stderr, "%s round=%d block-cache counters do not reconcile\n",
                label, round + 1);
            return false;
        }
        result->ops_s.push_back(static_cast<double>(reads) / seconds);
        result->block_reads_per_get.push_back(static_cast<double>(block_reads) / reads);
        result->block_bytes_per_get.push_back(static_cast<double>(block_bytes) / reads);
        if (lookups != 0)
            result->cache_hit_pct.push_back(static_cast<double>(cache_hits) / lookups * 100.0);
    }
    const bool cache_hit_available = result->cache_hit_pct.size() == result->ops_s.size();
    const std::string cache_hit = cache_hit_available
        ? std::to_string(Median(result->cache_hit_pct)) : "unavailable";
    std::printf("[%s] n=%d rounds=3 ops/s median=%.0f MAD=%.0f "
        "logical_block_reads/get=%.4f logical_block_bytes/get=%.1f cache_hit=%s stats_consistency=weakly_consistent maintenance=idle\n",
        label, reads, Median(result->ops_s), Mad(result->ops_s),
        Median(result->block_reads_per_get), Median(result->block_bytes_per_get),
        cache_hit.c_str());
    return true;
}
static bool Measure(lsm::DB& db, const char* tag,
    const std::vector<std::string>& survivors,
    const std::vector<std::string>& range_keys,
    const std::vector<std::string>& absent_keys,
    const std::string& expected, int reads, bool range_deleted) {
    ReadResult survivor_result, range_result, absent_result;
    const std::string survivor_label = std::string(tag) + "-survivor-hit";
    const std::string range_label = std::string(tag) +
        (range_deleted ? "-deleted-range-miss" : "-range-live-hit");
    const std::string absent_label = std::string(tag) + "-absent-control-miss";
    if (!RunReadClass(db, survivor_label.c_str(), survivors, expected, false,
            reads, &survivor_result))
        return false;
    // At least the survivor control must traverse SST blocks. This detects a
    // accidentally all-resident workload instead of reporting only hot-cache throughput.
    if (survivor_result.block_reads_per_get.empty() ||
        Median(survivor_result.block_reads_per_get) <= 0.0 ||
        Median(survivor_result.block_bytes_per_get) <= 0.0) {
        std::fprintf(stderr, "%s survivor control had no logical SST block reads\n", tag);
        return false;
    }
    return RunReadClass(db, range_label.c_str(), range_keys, expected, range_deleted,
               reads, &range_result) &&
        RunReadClass(db, absent_label.c_str(), absent_keys, expected, true,
               reads, &absent_result);
}

int main(int argc, char** argv) {
    int total = 1000000;
    int value_bytes = 100;
    int delete_pct = 50;
    int reads = 0;
    if (argc > 6 ||
        (argc > 1 && !ParseBoundedInt(argv[1], 100, 10000000, &total)) ||
        (argc > 2 && !ParseBoundedInt(argv[2], 1, 1048576, &value_bytes)) ||
        (argc > 3 && !ParseBoundedInt(argv[3], 1, 99, &delete_pct)) ||
        (argc > 4 && !ParseBoundedInt(argv[4], 1, 10000000, &reads))) {
        std::fprintf(stderr, "usage: %s [total:100..10000000] [value_bytes:1..1048576] "
            "[delete_pct:1..99] [reads:1..10000000] [parent_dir]\n", argv[0]);
        return 2;
    }
    if (argc <= 4) reads = total;
    const uint64_t deleted_for_validation =
        static_cast<uint64_t>(total) * static_cast<uint64_t>(delete_pct) / 100;
    const uint64_t survivor_count_for_validation =
        static_cast<uint64_t>(total) - deleted_for_validation;
    const uint64_t survivor_value_bytes =
        survivor_count_for_validation * static_cast<uint64_t>(value_bytes);
    constexpr uint64_t kMinimumSurvivorPayloadBytes = 8ull << 20;
    if (survivor_value_bytes < kMinimumSurvivorPayloadBytes) {
        std::fprintf(stderr,
            "survivor working set too small: value_payload=%llu required_min=%llu bytes "
            "(increase total/value_bytes or lower delete_pct)\n",
            static_cast<unsigned long long>(survivor_value_bytes),
            static_cast<unsigned long long>(kMinimumSurvivorPayloadBytes));
        return 2;
    }
    const fs::path requested_parent =
        argc > 5 ? fs::path(argv[5]) : fs::temp_directory_path();
    if (requested_parent.empty()) {
        std::fprintf(stderr, "empty range benchmark parent directory\n");
        return 2;
    }
    std::error_code ec;
    // Resolve aliases and symlinks before checking the root: lexical checks alone
    // would allow paths such as "/tmp/.." to bypass the root-directory guard.
    fs::create_directories(requested_parent, ec);
    if (ec) {
        std::fprintf(stderr, "cannot create range benchmark parent: %s\n", ec.message().c_str());
        return 1;
    }
    const fs::path parent = fs::canonical(requested_parent, ec);
    if (ec || parent.empty() || parent == parent.root_path()) {
        std::fprintf(stderr, "unsafe range benchmark parent directory\n");
        return 2;
    }
    // argv[5] is a parent directory, never the DB directory itself. Atomically
    // create a fresh child and never adopt/delete a pre-existing colliding path.
    const fs::path dir = parent / ("lsm_range_rt_read-" +
        std::to_string(Clock::now().time_since_epoch().count()));
    if (!fs::create_directory(dir, ec) || ec) {
        std::fprintf(stderr, "cannot exclusively create range benchmark directory: %s\n",
            ec ? ec.message().c_str() : "path already exists");
        return 1;
    }
    bool ok = true;
    {
        lsm::Options opt;
        opt.db_path = dir.string();
        opt.sync_wal = false;
        // Tombstone point-read working set must exceed the cache; avoid reporting
        // only fully cached lookups as representative of SST point-read behavior.
        opt.block_cache_capacity = 4ull << 20;
        opt.level0_trigger = 1;
        lsm::DB db(opt);
        const std::string value(static_cast<size_t>(value_bytes), 'x');
        std::vector<std::string> all;
        all.reserve(static_cast<size_t>(total));
        for (int i = 0; i < total; ++i) all.push_back(Key(i));

        const int deleted = static_cast<int>(static_cast<int64_t>(total) * delete_pct / 100);
        const int lo = (total - deleted) / 2;
        const int hi = lo + deleted;
        std::vector<std::string> survivors;
        std::vector<std::string> range_keys;
        survivors.reserve(static_cast<size_t>(total - deleted));
        range_keys.reserve(static_cast<size_t>(deleted));
        for (int i = 0; i < total; ++i) {
            if (i < lo || i >= hi) survivors.push_back(all[static_cast<size_t>(i)]);
            else range_keys.push_back(all[static_cast<size_t>(i)]);
        }
        std::vector<std::string> absent_keys;
        absent_keys.reserve(static_cast<size_t>(reads));
        for (int i = 0; i < reads; ++i) absent_keys.push_back(Key(i, "zzz"));

        // Point reads use a reproducible shuffled access order rather than a
        // sequential key scan. The same shuffled vectors are reused both before
        // and after DeleteRange, preserving an identical query sequence.
        constexpr uint64_t kQuerySeed = 0x5eedULL;
        std::mt19937_64 query_rng(kQuerySeed);
        std::shuffle(survivors.begin(), survivors.end(), query_rng);
        std::shuffle(range_keys.begin(), range_keys.end(), query_rng);
        std::shuffle(absent_keys.begin(), absent_keys.end(), query_rng);
        std::printf("[query-order] mode=deterministic-shuffle seed=%llu\n",
            static_cast<unsigned long long>(kQuerySeed));

        const auto write_begin = Clock::now();
        for (const auto& key : all) {
            if (!db.Put(key, value).ok()) {
                ok = false;
                break;
            }
        }
        const double write_sec = Sec(write_begin);
        if (ok && (write_sec <= 0.0 ||
            db.GetStats().puts != static_cast<uint64_t>(total))) ok = false;
        if (ok && !db.Flush().ok()) ok = false;
        if (ok && !db.Compact().ok()) ok = false;
        if (ok) {
            lsm::Stats baseline;
            if (!bench::WaitForMaintenanceIdle(db, "range_rt_read baseline", &baseline))
                ok = false;
            if (ok) {
                std::printf("[baseline] writes=%d write_sec=%.3f ops/s=%.0f block_cache_bytes=%zu L0=%zu "
                    "flushes=%llu compactions=%llu\n",
                    total, write_sec, total / write_sec, opt.block_cache_capacity,
                    baseline.level_files.empty() ? 0 : baseline.level_files[0],
                    static_cast<unsigned long long>(baseline.flushes),
                    static_cast<unsigned long long>(baseline.compactions));
                ok = Measure(db, "baseline", survivors, range_keys, absent_keys,
                    value, reads, false);
            }
        }

        const lsm::Stats before_delete = db.GetStats(true);
        if (ok && deleted > 0 && !db.DeleteRange(Key(lo), Key(hi)).ok()) ok = false;
        if (ok && deleted > 0 && !db.Flush().ok()) ok = false;
        if (ok && deleted > 0 && !db.Compact().ok()) ok = false;
        if (ok) {
            lsm::Stats after_delete;
            if (!bench::WaitForMaintenanceIdle(db, "range_rt_read after-delete", &after_delete))
                ok = false;
            if (ok) {
            if (deleted > 0 &&
                (after_delete.compactions <= before_delete.compactions ||
                 after_delete.compaction_output_bytes <= before_delete.compaction_output_bytes)) {
                std::fprintf(stderr, "range tombstone did not produce measured compaction output\n");
                ok = false;
            }
            std::printf("[range-tombstone] deleted=%d/%d range=[%d,%d) L0=%zu "
                "flushes=%llu compactions=%llu compact_out_bytes=%llu\n",
                deleted, total, lo, hi,
                after_delete.level_files.empty() ? 0 : after_delete.level_files[0],
                static_cast<unsigned long long>(after_delete.flushes),
                static_cast<unsigned long long>(after_delete.compactions),
                static_cast<unsigned long long>(after_delete.compaction_output_bytes));
            if (ok) ok = Measure(db, "range-tombstone", survivors, range_keys, absent_keys,
                value, reads, deleted > 0);
            }
        }
        if (ok && deleted > 0) {
            std::string got;
            if (!db.Get(Key((lo + hi) / 2), &got).IsNotFound()) ok = false;
            if (!survivors.empty() &&
                (!db.Get(survivors.front(), &got).ok() || got != value)) ok = false;
        }
    }
    fs::remove_all(dir, ec);
    return ok && !ec ? 0 : 1;
}
