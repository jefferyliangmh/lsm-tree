// ============================================================================
// 文件: benchmarks/bench_write_contention.cpp
// 模块: 真实 DB 前台写入性能基准（WAL + MemTable）
// 职责: 对 sync_wal=0/1 × 线程数 1/2/4/8 做多轮重复测量，输出吞吐、
//       写延迟近似百分位、WAL 聚批和前台阶段采样归因。
// 口径: key 在计时前构造；DB/线程创建与析构、最终 Flush 均在计时外；
//       MemTable 容量足够大，避免后台轮转混入 WAL/MemTable 前台基准。
//       对照生产默认观测关闭与 1/64 归因采样；后台阶段覆盖由 metrics_integration/Soak 验证。
// 用法: lsm_bench_write_contention [async_ops_per_thread=200000] [repeats=6]
//                                [sync_ops_per_thread=10000]
//       可通过 LSM_P1/LSM_* 环境变量做受控选项 A/B；本程序会显式固定 sync_wal。
// ============================================================================

#include <algorithm>
#include "bench_temp_dir.h"
#include <atomic>
#include <chrono>
#include <cmath>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <limits>
#include <memory>
#include <mutex>
#include <string>
#include <stdexcept>
#include <thread>
#include <utility>
#include <vector>

#include "lsm/db.h"
#include "p1_tuning.h"

#ifdef _WIN32
#include <windows.h>
#endif

#ifndef LSM_PROFILE_GIT_COMMIT_SHA
#define LSM_PROFILE_GIT_COMMIT_SHA "unknown"
#endif
#ifndef LSM_PROFILE_COMPILER_ID
#define LSM_PROFILE_COMPILER_ID "unknown"
#endif
#ifndef LSM_PROFILE_COMPILER_VERSION
#define LSM_PROFILE_COMPILER_VERSION "unknown"
#endif
#ifndef LSM_PROFILE_BUILD_TYPE
#define LSM_PROFILE_BUILD_TYPE "unknown"
#endif

namespace {

using Clock = std::chrono::steady_clock;

const char* OsName() noexcept {
#if defined(_WIN32)
    return "windows";
#elif defined(__linux__)
    return "linux";
#elif defined(__APPLE__)
    return "macos";
#else
    return "unknown";
#endif
}

const char* ArchName() noexcept {
#if defined(_M_X64) || defined(__x86_64__)
    return "x86_64";
#elif defined(_M_ARM64) || defined(__aarch64__)
    return "arm64";
#elif defined(_M_IX86) || defined(__i386__)
    return "x86";
#else
    return "unknown";
#endif
}

struct RunResult {
    double elapsed_ms = 0.0;
    double ops_per_sec = 0.0;
    uint64_t operations = 0;
    uint64_t puts = 0;
    uint64_t wal_batches = 0;
    uint64_t wal_records = 0;
    bool avg_batch_available = false;
    double avg_batch = 0.0;
};

double Median(std::vector<double> values) {
    if (values.empty()) return 0.0;
    std::sort(values.begin(), values.end());
    const size_t n = values.size();
    return n % 2 == 0 ? (values[n / 2 - 1] + values[n / 2]) / 2.0 : values[n / 2];
}
double MedianAbsoluteDeviation(const std::vector<double>& values) {
    if (values.empty()) return 0.0;
    const double median = Median(values);
    std::vector<double> deviations;
    for (double value : values) deviations.push_back(std::abs(value - median));
    return Median(std::move(deviations));
}
double CoefficientOfVariationPct(const std::vector<double>& values) {
    if (values.size() < 2) return 0.0;
    double mean = 0.0;
    for (double value : values) mean += value;
    mean /= static_cast<double>(values.size());
    if (mean == 0.0) return 0.0;
    double variance = 0.0;
    for (double value : values) {
        const double delta = value - mean;
        variance += delta * delta;
    }
    return std::sqrt(variance / static_cast<double>(values.size())) /
        std::abs(mean) * 100.0;
}

std::string FreshPath(const std::string& suffix) {
    std::filesystem::path root;
#ifdef _WIN32
    char temp[MAX_PATH] = {};
    if (::GetTempPathA(MAX_PATH, temp) == 0)
        root = std::filesystem::temp_directory_path();
    else
        root = temp;
#else
    root = std::filesystem::temp_directory_path();
#endif
    std::filesystem::path path;
    std::error_code ec;
    if (!bench::CreateUniqueDirectory(root, "lsm_write_contention_" + suffix, &path, &ec))
        throw std::runtime_error("cannot exclusively create benchmark directory: " + ec.message());
    return path.string();
}

void PrintPercentile(const char* name,
    const lsm::LatencyHistogramSnapshot& histogram, double percentile) {
    // Percentiles require a stopped-writer, quiescent snapshot. Matching bucket
    // and count totals alone cannot make independently relaxed reads coherent.
    if (histogram.weakly_consistent || !histogram.quiescent_snapshot) {
        std::printf(" %s=N/A(reason=weak_snapshot)", name);
        return;
    }
    const auto bounds = histogram.PercentileBounds(percentile);
    if (!bounds.available) {
        std::printf(" %s=N/A", name);
        return;
    }
    std::printf(" %s=[%llu,%llu]ns", name,
        static_cast<unsigned long long>(bounds.lower_bound_ns),
        static_cast<unsigned long long>(bounds.upper_bound_ns));
}

bool RunBench(int threads, bool sync, bool collect_stats, uint64_t ops_per_thread,
    int repeat, RunResult* result) {
    const std::string suffix = std::string(sync ? "sync" : "async") +
        "_t" + std::to_string(threads) + "_r" + std::to_string(repeat);

    lsm::Options opt;
    opt.db_path = FreshPath(suffix);
    bench::ScopedDirectoryCleanup temp_cleanup(opt.db_path);
    opt.sync_wal = sync;
    opt.wal_bytes_per_sync = 1ull * 1024 * 1024;
    opt.wal_sync_interval_us = 10000;
    opt.collect_write_path_stats = collect_stats;
    opt.write_path_stats_sample_every = 64;

    // 允许通过基准专用环境变量调整 WAL/MemTable 算法选项。
    // 但本矩阵的 sync 契约与无后台轮转边界固定，防止环境变量悄悄改变实验口径。
    bench::ApplyP1Tuning(&opt);
    opt.sync_wal = sync;
    opt.collect_write_path_stats = collect_stats;
    opt.write_path_stats_sample_every = 64;
    opt.memtable_entries = 10'000'000;
    opt.memtable_bytes = 1ull * 1024 * 1024 * 1024;
    opt.bg_interval_ms = 3600000;

    if (threads <= 0 || ops_per_thread == 0 ||
        ops_per_thread > (std::numeric_limits<uint64_t>::max)() /
            static_cast<uint64_t>(threads)) {
        std::fprintf(stderr, "invalid write benchmark workload\n");
        return false;
    }
    const uint64_t total_operations = ops_per_thread * static_cast<uint64_t>(threads);
    if (total_operations == 0) {
        std::fprintf(stderr, "invalid write benchmark workload\n");
        return false;
    }

    bool ok = true;
    {
        lsm::DB db(opt);
        const std::string memtable_type = lsm::MemTableTypeName(opt.memtable_type);
        std::printf(
            "[write_config] sync_wal=%d collect_stats=%d memtable_type=%s memtable_shards_config=%d "
            "memtable_entries=%zu memtable_bytes=%zu level0_trigger=%d "
            "wal_cas=%d wal_direct_encode=%d wal_spin_ns=%u write_buffer_bytes=%zu "
            "lock_free_backpressure=%d async_rotation_io=%d wal_group_commit_us=%u "
            "wal_cas_batch_us=%u wal_cas_batch_adaptive=%d cas_completion_spin_iterations=%u "
            "wal_sync_interval_us=%u wal_bytes_per_sync=%zu\n",
            opt.sync_wal ? 1 : 0, collect_stats ? 1 : 0, memtable_type.c_str(), opt.memtable_shards,
            opt.memtable_entries, opt.memtable_bytes, opt.level0_trigger,
            opt.wal_cas ? 1 : 0, opt.wal_direct_encode ? 1 : 0,
            opt.wal_spin_ns, opt.write_buffer_bytes,
            opt.lock_free_backpressure ? 1 : 0, opt.async_rotation_io ? 1 : 0,
            opt.wal_group_commit_us, opt.wal_cas_batch_us,
            opt.wal_cas_batch_adaptive ? 1 : 0,
            opt.wal_cas_completion_spin_iterations,
            opt.wal_sync_interval_us, opt.wal_bytes_per_sync);
        const std::string value = "value";
        std::vector<std::vector<std::string>> keys(static_cast<size_t>(threads));
        for (int t = 0; t < threads; ++t) {
            auto& thread_keys = keys[static_cast<size_t>(t)];
            thread_keys.reserve(static_cast<size_t>(ops_per_thread));
            for (uint64_t i = 0; i < ops_per_thread; ++i)
                thread_keys.push_back("k" + std::to_string(t) + "_" + std::to_string(i));
        }

        std::atomic<int> ready{ 0 };
        std::atomic<bool> start{ false };
        auto completed_by_worker = std::make_unique<std::atomic<uint64_t>[]>(
            static_cast<size_t>(threads));
        for (int t = 0; t < threads; ++t)
            completed_by_worker[static_cast<size_t>(t)].store(0, std::memory_order_relaxed);
        std::atomic<int> finished_workers{ 0 };
        std::mutex progress_mutex;
        std::condition_variable progress_cv;
        std::vector<std::string> errors(static_cast<size_t>(threads));
        std::vector<std::thread> workers;
        workers.reserve(static_cast<size_t>(threads));
        for (int t = 0; t < threads; ++t) {
            workers.emplace_back([&, t] {
                const auto& thread_keys = keys[static_cast<size_t>(t)];
                ready.fetch_add(1, std::memory_order_release);
                while (!start.load(std::memory_order_acquire))
                    std::this_thread::yield();
                uint64_t local_completed = 0;
                for (const auto& key : thread_keys) {
                    const lsm::Status status = db.Put(key, value);
                    if (!status.ok()) {
                        errors[static_cast<size_t>(t)] =
                            "key=" + key + " status=" + status.ToString();
                        break;
                    }
                    ++local_completed;
                    if ((local_completed & 255u) == 0)
                        completed_by_worker[static_cast<size_t>(t)].store(
                            local_completed, std::memory_order_relaxed);
                }
                completed_by_worker[static_cast<size_t>(t)].store(
                    local_completed, std::memory_order_release);
                {
                    std::lock_guard<std::mutex> lk(progress_mutex);
                    finished_workers.fetch_add(1, std::memory_order_release);
                }
                progress_cv.notify_one();
            });
        }
        while (ready.load(std::memory_order_acquire) != threads)
            std::this_thread::yield();

        const auto begin = Clock::now();
        start.store(true, std::memory_order_release);
        {
            std::unique_lock<std::mutex> lk(progress_mutex);
            while (finished_workers.load(std::memory_order_acquire) != threads) {
                if (progress_cv.wait_for(lk, std::chrono::seconds(10), [&] {
                    return finished_workers.load(std::memory_order_acquire) == threads;
                })) break;
                lk.unlock();
                uint64_t completed = 0;
                for (int t = 0; t < threads; ++t)
                    completed += completed_by_worker[static_cast<size_t>(t)].load(
                        std::memory_order_relaxed);
                std::printf("[write_progress] sync=%d collect_stats=%d threads=%d repeat=%d "
                    "completed_operations=%llu/%llu finished_workers=%d/%d\n",
                    sync ? 1 : 0, collect_stats ? 1 : 0, threads, repeat,
                    static_cast<unsigned long long>(completed),
                    static_cast<unsigned long long>(total_operations),
                    finished_workers.load(std::memory_order_relaxed), threads);
                std::fflush(stdout);
                lk.lock();
            }
        }
        for (auto& worker : workers) worker.join();
        const auto end = Clock::now();

        for (int t = 0; t < threads; ++t) {
            if (!errors[static_cast<size_t>(t)].empty()) {
                std::fprintf(stderr, "[write_bench] sync=%d threads=%d repeat=%d %s\n",
                    sync ? 1 : 0, threads, repeat, errors[static_cast<size_t>(t)].c_str());
                ok = false;
            }
        }
        if (!ok) return false;

        const double elapsed_seconds =
            std::chrono::duration<double>(end - begin).count();
        if (elapsed_seconds <= 0.0) return false;

        // writer 已 join，且本 workload 必须不触发后台轮转；在这个静止边界
        // 请求 quiescent snapshot，避免把 weak snapshot 的默认 0 当成耗时。
        const lsm::Stats stats = db.GetStats(true);
        if (stats.flushes != 0 || stats.compactions != 0 ||
            stats.immutable_memtables != 0) {
            std::fprintf(stderr, "[write_bench] Put-only window unexpectedly triggered maintenance "
                "flushes=%llu compactions=%llu immutable=%zu\n",
                static_cast<unsigned long long>(stats.flushes),
                static_cast<unsigned long long>(stats.compactions),
                stats.immutable_memtables);
            return false;
        }
        if (stats.puts != total_operations ||
            (collect_stats && (stats.write_calls != total_operations ||
                stats.write_successes != total_operations || stats.write_failures != 0)) ||
            (!collect_stats && stats.write_calls != 0)) {
            std::fprintf(stderr,
                "[write_bench] write count mismatch: expected=%llu actual=%llu\n",
                static_cast<unsigned long long>(total_operations),
                static_cast<unsigned long long>(stats.puts));
            return false;
        }

        const auto& wp = stats.write_path;
        const auto duration_ns_per_op = [total_operations](
            const lsm::DurationSnapshot& duration) -> std::string {
            if (total_operations == 0 || !duration.EstimatedTotalNsAvailable())
                return "unavailable";
            return std::to_string(static_cast<double>(duration.EstimatedTotalNs()) /
                static_cast<double>(total_operations));
        };
        // sync_wal=true 且启用预算刷盘时，后台 SyncLoop 仍可能在该快照后
        // 完成最后一次 Seal/Sync；它的累计 Sync 标量不是已排空的稳定窗口。
        const bool background_wal_sync = sync &&
            (opt.wal_sync_interval_us > 0 || opt.wal_bytes_per_sync > 0);
        const auto raw_ns_per_op = [total_operations](
            uint64_t total_ns, uint64_t calls) -> std::string {
            if (total_operations == 0 || calls == 0)
                return "unavailable";
            return std::to_string(static_cast<double>(total_ns) /
                static_cast<double>(total_operations));
        };
        const auto wal_sync_ns_per_op = background_wal_sync
            ? std::string("unavailable")
            : raw_ns_per_op(wp.wal_sync_ns, wp.wal_sync_calls);
        const std::string write_lock_wait_estimate =
            duration_ns_per_op(wp.write_lock_wait);
        const std::string write_lock_hold_estimate =
            duration_ns_per_op(wp.write_lock_hold);
        const std::string memtable_add_estimate =
            duration_ns_per_op(wp.memtable_add);
        const std::string wal_append_estimate =
            duration_ns_per_op(wp.wal_append);
        const std::string wal_append_io_estimate =
            raw_ns_per_op(wp.wal_append_io_ns, wp.wal_append_io_calls);
        const std::string wal_sync_estimate = wal_sync_ns_per_op;
        result->elapsed_ms = elapsed_seconds * 1000.0;
        result->ops_per_sec = static_cast<double>(total_operations) / elapsed_seconds;
        result->operations = total_operations;
        result->puts = stats.puts;
        result->wal_batches = wp.wal_batches;
        result->wal_records = wp.wal_records;
        result->avg_batch_available = collect_stats && wp.wal_batches != 0;
        result->avg_batch = result->avg_batch_available
            ? static_cast<double>(wp.wal_records) / static_cast<double>(wp.wal_batches)
            : 0.0;
        const std::string avg_batch_text = result->avg_batch_available
            ? std::to_string(result->avg_batch) : "unavailable";

        std::printf(
            "[write_run] sync=%d collect_stats=%d threads=%d repeat=%d operations=%llu elapsed_ms=%.3f "
            "ops_per_sec=%.0f puts=%llu write_calls=%llu write_successes=%llu write_failures=%llu "
            "write_error_io=%llu write_error_corruption=%llu memtable=%s sample_every=%u sampled=%llu eligible=%llu "
            "wal_batches=%llu wal_records=%llu avg_batch=%s "
            "write_lock_wait_est_ns_per_op=%s write_lock_hold_est_ns_per_op=%s "
            "memtable_add_est_ns_per_op=%s wal_append_est_ns_per_op=%s "
            "wal_append_io_ns_per_op=%s wal_sync_ns_per_op=%s adaptive_skips=%llu "
            "completion_spin_iterations=%llu completion_yields=%llu",
            sync ? 1 : 0, collect_stats ? 1 : 0, threads, repeat,
            static_cast<unsigned long long>(total_operations),
            result->elapsed_ms, result->ops_per_sec,
            static_cast<unsigned long long>(stats.puts),
            static_cast<unsigned long long>(stats.write_calls),
            static_cast<unsigned long long>(stats.write_successes),
            static_cast<unsigned long long>(stats.write_failures),
            static_cast<unsigned long long>(stats.write_error_io),
            static_cast<unsigned long long>(stats.write_error_corruption),
            stats.memtable_type.c_str(),
            wp.write_latency.sampling_interval,
            static_cast<unsigned long long>(wp.write_latency.count),
            static_cast<unsigned long long>(wp.write_latency.eligible_count),
            static_cast<unsigned long long>(wp.wal_batches),
            static_cast<unsigned long long>(wp.wal_records), avg_batch_text.c_str(),
            write_lock_wait_estimate.c_str(),
            write_lock_hold_estimate.c_str(),
            memtable_add_estimate.c_str(),
            wal_append_estimate.c_str(),
            wal_append_io_estimate.c_str(),
            wal_sync_estimate.c_str(),
            static_cast<unsigned long long>(wp.wal_cas_batch_adaptive_skips),
            static_cast<unsigned long long>(wp.wal_cas_completion_spin_iterations),
            static_cast<unsigned long long>(wp.wal_cas_completion_yields));
        PrintPercentile("write_p50", wp.write_latency, 50.0);
        PrintPercentile("write_p95", wp.write_latency, 95.0);
        PrintPercentile("write_p99", wp.write_latency, 99.0);
        std::printf(" stats_consistency=weakly_consistent\n");
    }

    // DB 析构（含最终 Flush/Compact）已在计时外完成，再清理目录。
    std::error_code ec;
    std::filesystem::remove_all(opt.db_path, ec);
    return ok;
}

void RunMatrix(bool sync, uint64_t ops_per_thread, int repeats) {
    std::printf("\n[write_matrix] sync_wal=%d ops_per_thread=%llu repeats=%d "
        "measurement=Put_only key_prebuilt=1 stats_modes=disabled,1/64 order=alternating\n",
        sync ? 1 : 0, static_cast<unsigned long long>(ops_per_thread), repeats);
    for (int threads : { 1, 2, 4, 8 }) {
        std::vector<double> throughput[2];
        throughput[0].reserve(static_cast<size_t>(repeats));
        throughput[1].reserve(static_cast<size_t>(repeats));
        for (int repeat = 0; repeat < repeats; ++repeat) {
            // 每轮交替先后顺序，避免 disabled 与 1/64 永远处于不同温度/频率阶段。
            const bool first_collect = (repeat % 2) != 0;
            for (int slot = 0; slot < 2; ++slot) {
                const bool collect_stats = slot == 0 ? first_collect : !first_collect;
                RunResult result;
                if (!RunBench(threads, sync, collect_stats, ops_per_thread, repeat, &result))
                    std::exit(1);
                throughput[collect_stats ? 1 : 0].push_back(result.ops_per_sec);
            }
        }
        for (int mode = 0; mode < 2; ++mode) {
            const bool collect_stats = mode == 1;
            const auto& values = throughput[mode];
            std::printf("[write_summary] sync=%d collect_stats=%d threads=%d n=%zu "
                "median_ops_per_sec=%.0f MAD=%.0f CV=%.2f%% min_ops_per_sec=%.0f "
                "max_ops_per_sec=%.0f\n",
                sync ? 1 : 0, collect_stats ? 1 : 0, threads, values.size(),
                Median(values), MedianAbsoluteDeviation(values),
                CoefficientOfVariationPct(values),
                *std::min_element(values.begin(), values.end()),
                *std::max_element(values.begin(), values.end()));
        }
        std::vector<double> paired_overhead_pct;
        paired_overhead_pct.reserve(static_cast<size_t>(repeats));
        for (int repeat = 0; repeat < repeats; ++repeat) {
            const double baseline = throughput[0][static_cast<size_t>(repeat)];
            const double measured = throughput[1][static_cast<size_t>(repeat)];
            if (baseline <= 0.0) std::exit(1);
            paired_overhead_pct.push_back((baseline - measured) / baseline * 100.0);
        }
        std::printf("[paired_metrics_overhead] sync=%d threads=%d pairs=%zu "
            "median_overhead_pct=%.2f MAD_pct=%.2f "
            "(positive means instrumentation reduced throughput)\n",
            sync ? 1 : 0, threads, paired_overhead_pct.size(),
            Median(paired_overhead_pct), MedianAbsoluteDeviation(paired_overhead_pct));
    }
}

} // namespace

int main(int argc, char** argv) {
    const uint64_t async_ops = argc > 1
        ? static_cast<uint64_t>(std::strtoull(argv[1], nullptr, 10)) : 200000;
    const int repeats = argc > 2 ? std::atoi(argv[2]) : 6;
    const uint64_t sync_ops = argc > 3
        ? static_cast<uint64_t>(std::strtoull(argv[3], nullptr, 10)) : 10000;
    if (async_ops == 0 || sync_ops == 0 || repeats <= 0 ||
        async_ops > 1'000'000 || sync_ops > 1'000'000) {
        std::fprintf(stderr,
            "usage: lsm_bench_write_contention [async_ops_per_thread=200000] "
            "[repeats=5] [sync_ops_per_thread=10000]\n");
        return 2;
    }

    std::printf("[write_bench_env] commit=%s compiler=%s compiler_version=%s "
        "build_type=%s os=%s arch=%s hardware_threads=%u p1_bundle=%s\n",
        LSM_PROFILE_GIT_COMMIT_SHA, LSM_PROFILE_COMPILER_ID,
        LSM_PROFILE_COMPILER_VERSION, LSM_PROFILE_BUILD_TYPE,
        OsName(), ArchName(), std::thread::hardware_concurrency(), bench::P1ModeName());

    // 每种持久化契约都同时跑生产默认观测关闭与 1/64 归因两档，
    // 生产吞吐以 collect_stats=0 为主，不能用插桩吞吐替代。
    RunMatrix(false, async_ops, repeats);
    RunMatrix(true, sync_ops, repeats);
    return 0;
}
