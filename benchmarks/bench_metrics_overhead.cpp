// ============================================================================
// 文件: bench_metrics_overhead.cpp
// 模块: 测量观测开销基准
// 职责: 同一确定性 Put 负载分别运行统计关闭、1/64 低采样与 1/1 全采样，
//       用实际墙钟吞吐和 ns/op 量化观测开销，不凭经验声称“可忽略”。
// 口径: 计时只覆盖 Put 循环；建库、Flush、析构与目录清理不计入写操作时间。
//       每次运行使用独立空目录；输出各重复测量值与中位数，结果不做预设阈值判定。
// 用法: lsm_bench_metrics_overhead [operations=50000] [repeats=3]
// ============================================================================
#include "lsm/db.h"
#include "lsm/options.h"

#include <algorithm>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <string>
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
        uint64_t output_build_eligible = 0, output_build_sampled = 0;
        uint64_t output_finish_calls = 0;
        uint32_t output_build_sample_every = 1;
    };

    double Median(std::vector<double> values) {
        if (values.empty()) return 0;
        std::sort(values.begin(), values.end());
        const size_t mid = values.size() / 2;
        return values.size() % 2 ? values[mid] : (values[mid - 1] + values[mid]) / 2.0;
    }

    Result RunOne(const std::string& root, const char* mode, bool enabled,
        uint32_t sample_every, uint64_t operations, int repeat) {
        const auto dir = std::filesystem::path(root) /
            (std::string(mode) + "_" + std::to_string(repeat));
        std::error_code ec;
        std::filesystem::remove_all(dir, ec);

        Result out;
        {
        lsm::Options opt;
        opt.db_path = dir.string();
        opt.sync_wal = false;
        opt.collect_write_path_stats = enabled;
        opt.write_path_stats_sample_every = sample_every;
        // 小 memtable + 低 L0 trigger，确保每种模式都走 Flush 和真实 Compaction；
        // 维护阶段也纳入计时，避免只量到 Put 热路径而漏掉后台观测成本。
        opt.memtable_bytes = 512ull * 1024;
        opt.memtable_entries = 4000;
        opt.level0_trigger = 2;
        opt.flush_threads = 1;
        opt.compaction_threads = 1;
        opt.max_parallel_compactions = 1;
        opt.parallel_flush_builders = 1;

        lsm::DB db(opt);
        const std::string value(256, 'm');
        const auto begin = Clock::now();
        for (uint64_t i = 0; i < operations; ++i) {
            const std::string key = "metrics-overhead-" + std::to_string(i);
            const lsm::Status st = db.Put(key, value);
            if (!st.ok()) {
                std::fprintf(stderr, "mode=%s repeat=%d Put failed at %llu: %s\n",
                    mode, repeat, static_cast<unsigned long long>(i), st.ToString().c_str());
                std::exit(1);
            }
        }
        const lsm::Status flush = db.Flush();
        const lsm::Status compact = db.Compact();
        if (!flush.ok() || !compact.ok()) {
            std::fprintf(stderr, "mode=%s repeat=%d maintenance failed: %s / %s\n",
                mode, repeat, flush.ToString().c_str(), compact.ToString().c_str());
            std::exit(1);
        }
        const auto end = Clock::now();
        const double elapsed_ns =
            static_cast<double>(std::chrono::duration_cast<std::chrono::nanoseconds>(
                end - begin).count());
        out.elapsed_ms = elapsed_ns / 1.0e6;
        out.ns_per_op = elapsed_ns / static_cast<double>(operations);
        out.ops_per_sec = static_cast<double>(operations) * 1.0e9 / elapsed_ns;
        const auto stats = db.GetStats();
        out.eligible = stats.write_path.write_latency.eligible_count;
        out.sampled = stats.write_path.write_latency.count;
        out.sampling_ratio = stats.write_path.write_latency.ObservedSamplingRatio();
        out.flushes = stats.flushes;
        out.compactions = stats.compactions;
        // 仅汇总全量计时的 Flush 阶段；与 Compaction 同一统计口径。
        out.flush_stage_calls = stats.write_path.flush_builder_open.calls +
            stats.write_path.flush_iterate_add.calls +
            stats.write_path.flush_finish.calls +
            stats.write_path.flush_file_sync.calls +
            stats.write_path.flush_directory_sync.calls +
            stats.write_path.flush_reader_open.calls +
            stats.write_path.flush_manifest_commit.calls +
            stats.write_path.flush_publish.calls +
            stats.write_path.flush_reclaim.calls;
        // 仅统计全量计时阶段；input_read/output_build 的采样数独立输出，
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
        out.output_build_eligible = stats.write_path.compaction_output_build.eligible_calls;
        out.output_build_sampled = stats.write_path.compaction_output_build.calls;
        out.output_finish_calls = stats.write_path.compaction_output_finish.calls;
        out.output_build_sample_every = stats.write_path.compaction_output_build.sampling_interval;
        if (stats.flushes == 0 || stats.compactions == 0 ||
            (enabled && (out.flush_stage_calls == 0 || out.compaction_stage_calls == 0 ||
                out.output_build_eligible == 0 || out.output_finish_calls == 0 ||
                (sample_every > 0 && out.output_build_sampled == 0)))) {
            std::fprintf(stderr,
                "mode=%s repeat=%d measurement did not exercise Flush/Compaction stages\\n",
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
    const int repeats = argc > 2 ? std::atoi(argv[2]) : 3;
    if (operations == 0 || repeats <= 0) {
        std::fprintf(stderr, "usage: lsm_bench_metrics_overhead [operations>0] [repeats>0]\n");
        return 2;
    }

    const auto nonce = Clock::now().time_since_epoch().count();
    const auto root = std::filesystem::temp_directory_path() /
        ("lsm_metrics_overhead_" + std::to_string(nonce));
    std::error_code ec;
    std::filesystem::create_directories(root, ec);
    if (ec) {
        std::fprintf(stderr, "cannot create benchmark root: %s\n", ec.message().c_str());
        return 2;
    }

    const Mode modes[] = {
        { "disabled", false, 0 },
        { "low_1_64", true, 64 },
        { "full_1_1", true, 1 }
    };
    std::vector<std::vector<Result>> results(3);
    std::printf("[metrics_overhead] operations=%llu repeats=%d value_bytes=256 "
        "sync_wal=0 measured_region=Put_Flush_Compact\n",
        static_cast<unsigned long long>(operations), repeats);

    // 每轮交错运行三种观测模式，并轮换起始顺序：
    // 3 轮时每种模式恰好出现在第 1/2/3 个位置各一次，降低温度/缓存/设备漂移偏差。
    for (int repeat = 0; repeat < repeats; ++repeat) {
        for (size_t slot = 0; slot < 3; ++slot) {
            const size_t m = (static_cast<size_t>(repeat) + slot) % 3;
            const Result r = RunOne(root.string(), modes[m].name, modes[m].enabled,
                modes[m].interval, operations, repeat);
            results[m].push_back(r);
            std::printf("[run] mode=%s repeat=%d order_slot=%zu elapsed_ms=%.3f ns_per_op=%.1f "
                "effective_put_ops_per_sec=%.0f eligible=%llu sampled=%llu observed_ratio=%.6f "
                "flushes=%llu compactions=%llu flush_stage_calls=%llu compaction_stage_calls=%llu "
                "output_build_eligible=%llu output_build_sampled=%llu output_build_sample_every=%u "
                "output_build_ratio=%.6f output_finish_calls=%llu\n",
                modes[m].name, repeat, slot, r.elapsed_ms, r.ns_per_op, r.ops_per_sec,
                static_cast<unsigned long long>(r.eligible),
                static_cast<unsigned long long>(r.sampled), r.sampling_ratio,
                static_cast<unsigned long long>(r.flushes),
                static_cast<unsigned long long>(r.compactions),
                static_cast<unsigned long long>(r.flush_stage_calls),
                static_cast<unsigned long long>(r.compaction_stage_calls),
                static_cast<unsigned long long>(r.output_build_eligible),
                static_cast<unsigned long long>(r.output_build_sampled),
                r.output_build_sample_every,
                r.output_build_eligible == 0 ? 0.0 :
                    static_cast<double>(r.output_build_sampled) / r.output_build_eligible,
                static_cast<unsigned long long>(r.output_finish_calls));
        }
    }

    double medians[3] = {};
    for (size_t m = 0; m < 3; ++m) {
        std::vector<double> elapsed, ns, throughput;
        for (const auto& r : results[m]) {
            elapsed.push_back(r.elapsed_ms);
            ns.push_back(r.ns_per_op);
            throughput.push_back(r.ops_per_sec);
        }
        medians[m] = Median(ns);
        std::printf("[median] mode=%s elapsed_ms=%.3f ns_per_op=%.1f effective_put_ops_per_sec=%.0f\n",
            modes[m].name, Median(elapsed), medians[m], Median(throughput));
    }
    const double base = medians[0] > 0 ? medians[0] : 1.0;
    std::printf("[overhead] low_1_64_vs_disabled=%.2f%% full_1_1_vs_disabled=%.2f%%\n",
        (medians[1] / base - 1.0) * 100.0,
        (medians[2] / base - 1.0) * 100.0);

    std::filesystem::remove_all(root, ec);
    return 0;
}
