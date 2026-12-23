// ============================================================================
// 文件: bench_metrics_overhead.cpp
// 模块: 测量观测开销基准
// 职责: 同一确定性 Put 负载分别运行统计关闭、热路径仅计数、1/64 低采样
//       与 1/1 全采样，单线程和四线程各测一组，量化热路径观测开销。
// 口径: 计时只覆盖 Put 调用；key 预构造、线程创建、Flush/Compact、析构与清理均在计时外。
//       使用足够大的 MemTable 避免写入窗口内轮转；真实后台 Flush/Compaction 覆盖由
//       metrics_integration 独立验证，不把不同模式下非确定的后台任务量混入 A/B。
// 用法: lsm_bench_metrics_overhead [operations=50000] [repeats=4]
// ============================================================================
#include "lsm/db.h"
#include "bench_temp_dir.h"
#include "bench_stats.h"
#include "lsm/options.h"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <numeric>
#include <string>
#include <thread>
#include <vector>

namespace {
    using Clock = std::chrono::steady_clock;

    struct Result {
        double elapsed_ms = 0;
        double ns_per_op = 0;
        double ops_per_sec = 0;
        uint64_t eligible = 0;
        uint64_t sampled = 0;
        double sampling_ratio = 0;
        uint64_t flushes = 0, compactions = 0;
        uint64_t flush_stage_calls = 0, compaction_stage_calls = 0;
        uint64_t flush_stage_eligible_calls = 0, compaction_stage_eligible_calls = 0;
        uint64_t output_build_eligible = 0, output_build_sampled = 0;
        uint64_t output_finish_calls = 0, output_finish_eligible_calls = 0;
        uint32_t output_build_sample_every = 1;
        uint32_t write_sample_every = 0;
        bool write_sampling_per_shard = false;
        bool write_sampling_ratio_available = false;
        bool output_build_sampling_ratio_available = false;
    };

    double Median(std::vector<double> values) {
        if (values.empty()) return 0;
        std::sort(values.begin(), values.end());
        const size_t mid = values.size() / 2;
        return values.size() % 2 ? values[mid] : (values[mid - 1] + values[mid]) / 2.0;
    }

    double MedianAbsoluteDeviation(const std::vector<double>& values) {
        if (values.empty()) return 0;
        const double median = Median(values);
        std::vector<double> deviations;
        deviations.reserve(values.size());
        for (const double value : values)
            deviations.push_back(std::abs(value - median));
        return Median(std::move(deviations));
    }

    double CoefficientOfVariationPct(const std::vector<double>& values) {
        if (values.size() < 2) return 0;
        const double mean = std::accumulate(values.begin(), values.end(), 0.0) /
            static_cast<double>(values.size());
        if (mean == 0) return 0;
        double squared_deviation = 0;
        for (const double value : values) {
            const double delta = value - mean;
            squared_deviation += delta * delta;
        }
        const double population_stddev = std::sqrt(
            squared_deviation / static_cast<double>(values.size()));
        return population_stddev / mean * 100.0;
    }

    Result RunOne(const std::string& root, const char* mode, bool enabled,
        uint32_t sample_every, uint64_t operations, uint32_t writer_threads, int repeat) {
        const auto dir = std::filesystem::path(root) /
            (std::string(mode) + "_t" + std::to_string(writer_threads) +
                "_" + std::to_string(repeat));
        std::error_code ec;
        Result out;
        {
        lsm::Options opt;
        opt.db_path = dir.string();
        opt.sync_wal = false;
        opt.collect_write_path_stats = enabled;
        opt.write_path_stats_sample_every = sample_every;
        // 所有观测模式使用相同预热工作量，避免不同预热规模改变计时起点的
        // MemTable 状态或分配布局；64 次同时是 1/64、1/1 采样周期的整数倍。
        // 计时窗口从各线程采样周期边界开始，基线快照只统计后续负载。
        constexpr uint64_t warmup_per_thread = 64;
        const uint64_t total_warmup = warmup_per_thread * writer_threads;
        // 通过大 MemTable 避免预热与 Put 计时区间触发后台轮转；维护路径在计时外显式排空。
        opt.memtable_bytes = std::max<size_t>(512ull * 1024,
            static_cast<size_t>(operations + total_warmup) * 512ull);
        opt.memtable_entries = static_cast<size_t>(operations + total_warmup) + 1;
        opt.level0_trigger = 2;
    opt.bg_interval_ms = 3600000;
        opt.flush_threads = 1;
        opt.compaction_threads = 1;
        opt.max_parallel_compactions = 1;
        opt.parallel_flush_builders = 1;

        lsm::DB db(opt);
        const std::string value(256, 'm');
        std::atomic<uint32_t> ready{0};
        std::atomic<bool> start{false};
        std::vector<std::string> errors(writer_threads);
        // 将 key 生成与字符串分配移出测量窗口，避免把 benchmark driver 成本
        // 误归因到 DB::Put；各线程 key 集互不重叠，仍保持确定性负载。
        std::vector<std::vector<std::string>> keys(writer_threads);
        const uint64_t base_operations = operations / writer_threads;
        const uint64_t remainder = operations % writer_threads;
        uint64_t next_key = 0;
        for (uint32_t worker = 0; worker < writer_threads; ++worker) {
            const uint64_t count = base_operations + (worker < remainder ? 1 : 0);
            auto& worker_keys = keys[worker];
            worker_keys.reserve(static_cast<size_t>(count));
            for (uint64_t i = 0; i < count; ++i)
                worker_keys.push_back("metrics-overhead-" + std::to_string(next_key++));
        }
        std::vector<std::thread> workers;
        workers.reserve(writer_threads);
        for (uint32_t worker = 0; worker < writer_threads; ++worker) {
            workers.emplace_back([&, worker] {
                const auto& worker_keys = keys[worker];
                for (uint64_t n = 0; n < warmup_per_thread; ++n) {
                    const std::string warmup_key = "metrics-overhead-warmup-" +
                        std::to_string(worker) + "-" + std::to_string(n);
                    const lsm::Status warmup = db.Put(warmup_key, value);
                    if (!warmup.ok()) {
                        errors[worker] = "warmup key=" + warmup_key +
                            " status=" + warmup.ToString();
                        break;
                    }
                }
                ready.fetch_add(1, std::memory_order_release);
                while (!start.load(std::memory_order_acquire))
                    std::this_thread::yield();
                if (errors[worker].empty()) {
                    for (const auto& key : worker_keys) {
                        const lsm::Status st = db.Put(key, value);
                        if (!st.ok()) {
                            errors[worker] = "key=" + key + " status=" + st.ToString();
                            break;
                        }
                    }
                }
            });
        }
        while (ready.load(std::memory_order_acquire) != writer_threads)
            std::this_thread::yield();

        // worker 已创建但仍在闸门等待，尚未 join；基线只读取稳定的单项累计计数，
        // 不请求 Duration/Histogram 的静止采样。
        const auto stats_before = db.GetStats();
        const auto begin = Clock::now();
        start.store(true, std::memory_order_release);
        for (auto& worker : workers) worker.join();
        for (uint32_t worker = 0; worker < writer_threads; ++worker) {
            if (!errors[worker].empty()) {
                std::fprintf(stderr, "mode=%s threads=%u repeat=%d Put failed: %s\n",
                    mode, writer_threads, repeat, errors[worker].c_str());
                std::exit(1);
            }
        }
        const auto end = Clock::now();
        // 只在 Put worker 全部退出后停止计时；维护工作不混入前台写吞吐。
        const lsm::Status flush = db.Flush();
        const lsm::Status compact = db.Compact();
        if (!flush.ok() || !compact.ok()) {
            std::fprintf(stderr, "mode=%s threads=%u repeat=%d maintenance failed: %s / %s\n",
                mode, writer_threads, repeat, flush.ToString().c_str(), compact.ToString().c_str());
            std::exit(1);
        }
        const double elapsed_ns =
            static_cast<double>(std::chrono::duration_cast<std::chrono::nanoseconds>(
                end - begin).count());
        if (!(elapsed_ns > 0.0) || !std::isfinite(elapsed_ns) || operations == 0) {
            std::fprintf(stderr, "mode=%s threads=%u repeat=%d measurement window unavailable\n",
                mode, writer_threads, repeat);
            std::exit(1);
        }
        out.elapsed_ms = elapsed_ns / 1.0e6;
        out.ns_per_op = elapsed_ns / static_cast<double>(operations);
        out.ops_per_sec = static_cast<double>(operations) * 1.0e9 / elapsed_ns;
        lsm::Stats stats;
        if (!bench::WaitForMaintenanceIdle(db, "metrics_overhead final", &stats)) {
            std::fprintf(stderr, "mode=%s threads=%u repeat=%d maintenance did not quiesce\n",
                mode, writer_threads, repeat);
            std::exit(1);
        }
        if (stats.write_calls < stats_before.write_calls ||
            stats.write_successes < stats_before.write_successes ||
            stats.write_failures < stats_before.write_failures ||
            (enabled && (stats.write_calls - stats_before.write_calls != operations ||
                stats.write_successes - stats_before.write_successes != operations ||
                stats.write_failures - stats_before.write_failures != 0))) {
            std::fprintf(stderr,
                "mode=%s repeat=%d write request accounting mismatch calls=%llu success=%llu fail=%llu\n",
                mode, repeat, static_cast<unsigned long long>(stats.write_calls - stats_before.write_calls),
                static_cast<unsigned long long>(stats.write_successes - stats_before.write_successes),
                static_cast<unsigned long long>(stats.write_failures - stats_before.write_failures));
            std::exit(1);
        }
        if (stats.write_path.write_latency.eligible_count <
                stats_before.write_path.write_latency.eligible_count ||
            stats.write_path.write_latency.count < stats_before.write_path.write_latency.count) {
            std::fprintf(stderr, "write latency measurement counters regressed\n");
            std::exit(1);
        }
        out.eligible = stats.write_path.write_latency.eligible_count -
            stats_before.write_path.write_latency.eligible_count;
        out.sampled = stats.write_path.write_latency.count -
            stats_before.write_path.write_latency.count;
        out.sampling_ratio = out.eligible == 0 ? 0.0 :
            static_cast<double>(out.sampled) / static_cast<double>(out.eligible);
        out.write_sample_every = stats.write_path.write_latency.sampling_interval;
        out.write_sampling_per_shard = stats.write_path.write_latency.per_shard_sampling;
        out.write_sampling_ratio_available =
            stats.write_path.write_latency.ObservedSamplingRatioAvailable();
        out.flushes = stats.flushes;
        out.compactions = stats.compactions;
        // sampled calls 表示真正进入延迟样本的次数；eligible calls 表示阶段被执行次数。
        // 仅计数模式下 sampled calls 必须为 0，eligible calls 仍可证明阶段覆盖。
        out.flush_stage_calls = stats.write_path.flush_builder_open.calls +
            stats.write_path.flush_iterate_add.calls +
            stats.write_path.flush_finish.calls +
            stats.write_path.flush_file_sync.calls +
            stats.write_path.flush_directory_sync.calls +
            stats.write_path.flush_reader_open.calls +
            stats.write_path.flush_manifest_commit.calls +
            stats.write_path.flush_publish.calls +
            stats.write_path.flush_reclaim.calls;
        out.flush_stage_eligible_calls = stats.write_path.flush_builder_open.eligible_calls +
            stats.write_path.flush_iterate_add.eligible_calls +
            stats.write_path.flush_finish.eligible_calls +
            stats.write_path.flush_file_sync.eligible_calls +
            stats.write_path.flush_directory_sync.eligible_calls +
            stats.write_path.flush_reader_open.eligible_calls +
            stats.write_path.flush_manifest_commit.eligible_calls +
            stats.write_path.flush_publish.eligible_calls +
            stats.write_path.flush_reclaim.eligible_calls;
        // Compaction 的 sampled 与 eligible 分开统计；input_read/output_build 的采样数独立输出，
        // 避免把不同采样率的 calls 相加后误读为同一口径。
        out.compaction_stage_calls = stats.write_path.compaction_plan.calls +
            stats.write_path.compaction_prepare.calls +
            stats.write_path.compaction_run.calls +
            stats.write_path.compaction_merge_pipeline.calls +
            stats.write_path.compaction_output_open.calls +
            stats.write_path.compaction_output_finish.calls +
            stats.write_path.compaction_output_sync.calls +
            stats.write_path.compaction_commit.calls +
            stats.write_path.compaction_directory_sync.calls +
            stats.write_path.compaction_reader_open.calls +
            stats.write_path.compaction_manifest_commit.calls +
            stats.write_path.compaction_reclaim.calls;
        out.compaction_stage_eligible_calls = stats.write_path.compaction_plan.eligible_calls +
            stats.write_path.compaction_prepare.eligible_calls +
            stats.write_path.compaction_run.eligible_calls +
            stats.write_path.compaction_merge_pipeline.eligible_calls +
            stats.write_path.compaction_output_open.eligible_calls +
            stats.write_path.compaction_output_finish.eligible_calls +
            stats.write_path.compaction_output_sync.eligible_calls +
            stats.write_path.compaction_commit.eligible_calls +
            stats.write_path.compaction_directory_sync.eligible_calls +
            stats.write_path.compaction_reader_open.eligible_calls +
            stats.write_path.compaction_manifest_commit.eligible_calls +
            stats.write_path.compaction_reclaim.eligible_calls;
        out.output_build_eligible = stats.write_path.compaction_output_build.eligible_calls;
        out.output_build_sampled = stats.write_path.compaction_output_build.calls;
        out.output_finish_calls = stats.write_path.compaction_output_finish.calls;
        out.output_finish_eligible_calls = stats.write_path.compaction_output_finish.eligible_calls;
        out.output_build_sample_every = stats.write_path.compaction_output_build.sampling_interval;
        out.output_build_sampling_ratio_available =
            stats.write_path.compaction_output_build.ObservedSamplingRatioAvailable();
        uint64_t expected_write_samples = 0;
        if (sample_every > 0) {
            for (uint32_t worker = 0; worker < writer_threads; ++worker) {
                const uint64_t worker_operations = operations / writer_threads +
                    (worker < (operations % writer_threads) ? 1 : 0);
                expected_write_samples += worker_operations / sample_every;
            }
        }
        const uint64_t eligible_delta =
            stats.write_path.write_latency.eligible_count -
            stats_before.write_path.write_latency.eligible_count;
        const uint64_t sample_delta =
            stats.write_path.write_latency.count -
            stats_before.write_path.write_latency.count;
        if (stats.flushes == 0 || (enabled &&
            (out.flush_stage_eligible_calls == 0 ||
             eligible_delta != operations ||
             stats.write_path.write_latency.sampling_interval != sample_every ||
             !stats.write_path.write_latency.per_shard_sampling ||
             (sample_every == 0 && sample_delta != 0) ||
             (sample_every > 0 && sample_delta != expected_write_samples)))) {
            std::fprintf(stderr,
                "mode=%s repeat=%d Put sampling or explicit Flush coverage is invalid\n",
                mode, repeat);
            std::exit(1);
        }
        }
        std::filesystem::remove_all(dir, ec);
        return out;
    }

    struct Mode {
        const char* name;
        bool enabled;
        uint32_t interval;
    };
}

int main(int argc, char** argv) {
    const uint64_t operations = argc > 1
        ? static_cast<uint64_t>(std::strtoull(argv[1], nullptr, 10)) : 50000;
    const int repeats = argc > 2 ? std::atoi(argv[2]) : 4;
    if (operations < 4 || operations > 1000000 || repeats <= 0) {
        std::fprintf(stderr, "usage: lsm_bench_metrics_overhead [operations=4..1000000] [repeats>0]\n");
        return 2;
    }

    std::filesystem::path root;
    std::error_code ec;
    if (!bench::CreateUniqueTempDirectory("lsm_metrics_overhead", &root, &ec)) {
        std::fprintf(stderr, "cannot create exclusive benchmark root: %s\n", ec.message().c_str());
        return 2;
    }
    bench::ScopedDirectoryCleanup temp_cleanup(root);

    const Mode modes[] = {
        { "disabled", false, 0 },
        { "hot_path_counters_only", true, 0 },
        { "low_1_64", true, 64 },
        { "full_1_1", true, 1 }
    };
    const uint32_t writer_counts[] = { 1, 4 };
    std::printf("[metrics_overhead] operations=%llu repeats=%d value_bytes=256 "
        "sync_wal=0 measured_region=Put_only maintenance=outside_timer writer_threads=1,4 "
        "shard_warmup=outside_timer sampling_scope=per_slot\n",
        static_cast<unsigned long long>(operations), repeats);

    for (size_t thread_index = 0; thread_index < 2; ++thread_index) {
        const uint32_t writer_threads = writer_counts[thread_index];
        std::vector<std::vector<Result>> results(4);
        std::printf("[scenario] writer_threads=%u operations=%llu\n",
            writer_threads, static_cast<unsigned long long>(operations));

        // 每轮交错运行四种观测模式，并轮换起始顺序；repeats 为 4 的倍数时，
        // 每种模式在各执行位置上的出现次数完全平衡。
        for (int repeat = 0; repeat < repeats; ++repeat) {
            for (size_t slot = 0; slot < 4; ++slot) {
                const size_t m = (static_cast<size_t>(repeat) + slot + thread_index) % 4;
                const Result r = RunOne(root.string(), modes[m].name, modes[m].enabled,
                    modes[m].interval, operations, writer_threads, repeat);
                results[m].push_back(r);
                std::printf("[run] threads=%u mode=%s repeat=%d order_slot=%zu "
                    "elapsed_ms=%.3f ns_per_op=%.1f effective_put_ops_per_sec=%.0f "
                    "eligible=%llu sampled=%llu sample_every=%u sampling_scope=%s observed_ratio=%.6f "
                    "write_ratio_available=%d flushes=%llu compactions=%llu "
                    "flush_stage_eligible=%llu flush_stage_sampled=%llu "
                    "compaction_stage_eligible=%llu compaction_stage_sampled=%llu "
                    "output_build_eligible=%llu output_build_sampled=%llu output_build_sample_every=%u "
                    "output_build_ratio=%.6f output_build_ratio_available=%d "
                    "output_finish_eligible=%llu output_finish_sampled=%llu\n",
                    writer_threads, modes[m].name, repeat, slot, r.elapsed_ms, r.ns_per_op,
                    r.ops_per_sec, static_cast<unsigned long long>(r.eligible),
                    static_cast<unsigned long long>(r.sampled), r.write_sample_every,
                    r.write_sampling_per_shard ? "per_slot" : "legacy_or_unknown", r.sampling_ratio,
                    r.write_sampling_ratio_available ? 1 : 0,
                    static_cast<unsigned long long>(r.flushes),
                    static_cast<unsigned long long>(r.compactions),
                    static_cast<unsigned long long>(r.flush_stage_eligible_calls),
                    static_cast<unsigned long long>(r.flush_stage_calls),
                    static_cast<unsigned long long>(r.compaction_stage_eligible_calls),
                    static_cast<unsigned long long>(r.compaction_stage_calls),
                    static_cast<unsigned long long>(r.output_build_eligible),
                    static_cast<unsigned long long>(r.output_build_sampled),
                    r.output_build_sample_every,
                    r.output_build_eligible == 0 ? 0.0 :
                        static_cast<double>(r.output_build_sampled) / r.output_build_eligible,
                    r.output_build_sampling_ratio_available ? 1 : 0,
                    static_cast<unsigned long long>(r.output_finish_eligible_calls),
                    static_cast<unsigned long long>(r.output_finish_calls));
            }
        }

        double medians[4] = {};
        for (size_t m = 0; m < 4; ++m) {
            std::vector<double> elapsed, ns, throughput;
            for (const auto& r : results[m]) {
                elapsed.push_back(r.elapsed_ms);
                ns.push_back(r.ns_per_op);
                throughput.push_back(r.ops_per_sec);
            }
            medians[m] = Median(ns);
            const double min_ns = ns.empty() ? 0.0 :
                *std::min_element(ns.begin(), ns.end());
            const double max_ns = ns.empty() ? 0.0 :
                *std::max_element(ns.begin(), ns.end());
            const double mad_ns = MedianAbsoluteDeviation(ns);
            const double cv_pct = CoefficientOfVariationPct(ns);
            std::printf("[median] threads=%u mode=%s repeats=%zu elapsed_ms=%.3f "
                "ns_per_op=%.1f min_ns_per_op=%.1f max_ns_per_op=%.1f "
                "mad_ns_per_op=%.1f cv_pct=%.2f effective_put_ops_per_sec=%.0f\n",
                writer_threads, modes[m].name, ns.size(), Median(elapsed), medians[m],
                min_ns, max_ns, mad_ns, cv_pct, Median(throughput));
        }
        const double base = medians[0] > 0 ? medians[0] : 1.0;
        std::printf("[overhead] threads=%u hot_path_counters_only_vs_disabled=%.2f%% "
            "low_1_64_vs_disabled=%.2f%% full_1_1_vs_disabled=%.2f%%\n",
            writer_threads, (medians[1] / base - 1.0) * 100.0,
            (medians[2] / base - 1.0) * 100.0,
            (medians[3] / base - 1.0) * 100.0);
        // 同一 repeat 内的 disabled/metrics 成对比较，降低跨轮机器负载漂移的影响。
        // 同时输出配对分布的中位数与范围，不以单个比值掩盖测量离散度。
        for (size_t m = 1; m < 4; ++m) {
            std::vector<double> paired_overhead;
            const size_t paired_count = std::min(results[0].size(), results[m].size());
            paired_overhead.reserve(paired_count);
            for (size_t i = 0; i < paired_count; ++i) {
                if (results[0][i].ns_per_op > 0) {
                    paired_overhead.push_back(
                        (results[m][i].ns_per_op / results[0][i].ns_per_op - 1.0) * 100.0);
                }
            }
            const double paired_min = paired_overhead.empty() ? 0.0 :
                *std::min_element(paired_overhead.begin(), paired_overhead.end());
            const double paired_max = paired_overhead.empty() ? 0.0 :
                *std::max_element(paired_overhead.begin(), paired_overhead.end());
            std::printf("[paired_overhead] threads=%u mode=%s pairs=%zu "
                "median_pct=%.2f min_pct=%.2f max_pct=%.2f mad_pct=%.2f\n",
                writer_threads, modes[m].name, paired_overhead.size(),
                Median(paired_overhead), paired_min, paired_max,
                MedianAbsoluteDeviation(paired_overhead));
        }
    }

    std::filesystem::remove_all(root, ec);
    return 0;
}
