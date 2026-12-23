// ============================================================================
// 文件: benchmarks/bench_write_path_profile.cpp
// 模块: 写入路径诊断基准（lsm_write_path_profile）
// 职责: 在不执行 A/B 的前提下，对真实并发写入路径逐节点采样，并与上一轮
//       同口径采集文件进行相对比较。该程序用于找出无效消耗，不用于发布吞吐结论。
// ============================================================================

#include <algorithm>
#include "bench_temp_dir.h"
#include "bench_stats.h"
#include <atomic>
#include <charconv>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <limits>
#include <sstream>
#include <string>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#include "lsm/db.h"
#include "lsm/options.h"

namespace {

using Clock = std::chrono::steady_clock;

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

const char* ProfileOsName() noexcept {
#if defined(_WIN32)
    return "windows";
#elif defined(__linux__)
    return "linux";
#elif defined(__APPLE__)
    return "macos";
#elif defined(__FreeBSD__)
    return "freebsd";
#else
    return "unknown";
#endif
}

const char* ProfileArchName() noexcept {
#if defined(_M_X64) || defined(__x86_64__)
    return "x86_64";
#elif defined(_M_IX86) || defined(__i386__)
    return "x86";
#elif defined(_M_ARM64) || defined(__aarch64__)
    return "arm64";
#elif defined(_M_ARM) || defined(__arm__)
    return "arm";
#else
    return "unknown";
#endif
}

std::string ProfileCpuModel() {
#ifdef _WIN32
    const char* model = std::getenv("PROCESSOR_IDENTIFIER");
    return model && *model ? model : "unknown";
#elif defined(__linux__)
    std::ifstream cpuinfo("/proc/cpuinfo");
    std::string line;
    while (std::getline(cpuinfo, line)) {
        if (line.rfind("model name", 0) == 0 || line.rfind("Hardware", 0) == 0) {
            const size_t colon = line.find(':');
            if (colon != std::string::npos) {
                const size_t first = line.find_first_not_of(" \\t", colon + 1);
                if (first != std::string::npos) return line.substr(first);
            }
        }
    }
    return "unknown";
#else
    return "unknown";
#endif
}

struct Config {
    int threads = 4;
    uint64_t ops_per_thread = 20000;
    size_t value_bytes = 128;
    bool sync_wal = false;
    bool measure = true;
    uint32_t sample_every = 64;
    std::string baseline_file;
    std::string db_path;
};

bool ParseUnsigned(const char* text, uint64_t min_value, uint64_t max_value,
    uint64_t* output) {
    if (!text || !output) return false;
    const char* end = text;
    while (*end) ++end;
    uint64_t value = 0;
    const auto result = std::from_chars(text, end, value);
    if (result.ec != std::errc{} || result.ptr != end ||
        value < min_value || value > max_value) return false;
    *output = value;
    return true;
}

void PrintUsage() {
    std::printf(
        "usage: lsm_write_path_profile [threads=4] [ops/thread=20000] [value_bytes=128] "
        "[sync_wal:0|1=0] [measure:0|1=1] [sample_every=64] "
        "[baseline_file] [db_path]\n"
        "  sample_every=0: count eligible calls only, do not read the clock\n"
        "  baseline_file: absent file captures a baseline; existing file is never overwritten\n");
}

struct ProfileRow {
    std::string key;
    std::string node;
    std::string metric;
    double current = 0.0;
    bool valid = false;
    std::string method;
    std::string other;
    int precision = 2;
};

bool TryDelta(uint64_t before, uint64_t after, uint64_t* delta) {
    if (!delta || after < before) return false;
    *delta = after - before;
    return true;
}

bool WindowDurationValid(const lsm::DurationSnapshot& before,
    const lsm::DurationSnapshot& after) {
    if (before.weakly_consistent || after.weakly_consistent ||
        !before.quiescent_snapshot || !after.quiescent_snapshot ||
        before.total_ns_overflow || after.total_ns_overflow ||
        before.calls_overflow || after.calls_overflow ||
        before.eligible_calls_overflow || after.eligible_calls_overflow ||
        before.mixed_sampling_intervals || after.mixed_sampling_intervals ||
        before.sampling_interval == 0 ||
        before.sampling_interval != after.sampling_interval ||
        before.per_shard_sampling != after.per_shard_sampling ||
        before.calls > before.eligible_calls || after.calls > after.eligible_calls ||
        after.calls < before.calls || after.eligible_calls < before.eligible_calls ||
        after.total_ns < before.total_ns)
        return false;
    const uint64_t calls = after.calls - before.calls;
    const uint64_t eligible = after.eligible_calls - before.eligible_calls;
    if (calls == 0 || eligible == 0 || calls > eligible) return false;
    const uint64_t sampled_ns = after.total_ns - before.total_ns;
    const long double estimate = static_cast<long double>(sampled_ns) *
        static_cast<long double>(eligible) / static_cast<long double>(calls);
    return estimate < static_cast<long double>((std::numeric_limits<uint64_t>::max)());
}

uint64_t EstimatedNs(const lsm::DurationSnapshot& before,
    const lsm::DurationSnapshot& after) {
    if (!WindowDurationValid(before, after)) return 0;
    const uint64_t calls = after.calls - before.calls;
    const uint64_t eligible = after.eligible_calls - before.eligible_calls;
    const uint64_t sampled_ns = after.total_ns - before.total_ns;
    const long double estimated = static_cast<long double>(sampled_ns) *
        static_cast<long double>(eligible) / static_cast<long double>(calls);
    const long double max_value = static_cast<long double>(
        (std::numeric_limits<uint64_t>::max)());
    return estimated >= max_value ? 0 : static_cast<uint64_t>(estimated);
}

void AddDuration(std::vector<ProfileRow>* rows, const char* key,
    const char* node, const char* metric,
    const lsm::DurationSnapshot& before, const lsm::DurationSnapshot& after,
    uint64_t operations, const char* method, const char* note = "") {
    const bool window_valid = WindowDurationValid(before, after);
    const uint64_t calls = after.calls >= before.calls ? after.calls - before.calls : 0;
    const uint64_t eligible = after.eligible_calls >= before.eligible_calls
        ? after.eligible_calls - before.eligible_calls : 0;
    const uint64_t estimate = window_valid ? EstimatedNs(before, after) : 0;
    const bool valid = operations > 0 && window_valid;
    const double ns_per_op = valid
        ? static_cast<double>(estimate) / static_cast<double>(operations) : 0.0;

    std::ostringstream details;
    details << "ns/op; calls=" << calls << "; eligible=" << eligible
        << "; sample_every=" << after.sampling_interval;
    if (window_valid && eligible != 0) {
        details << "; observed_ratio=" << std::fixed << std::setprecision(3)
            << static_cast<double>(calls) / static_cast<double>(eligible);
    } else {
        details << "; observed_ratio=unavailable";
    }
    if (note && *note) details << "; " << note;
    if (!window_valid) details << "; WINDOW_INVALID_WEAK_OR_MIXED_OR_OVERFLOW_OR_NO_SAMPLES";
    if (eligible == 0) details << "; NOT_TRIGGERED";
    else if (calls == 0) details << "; NO_SAMPLES_NOT_ZERO_COST";
    rows->push_back({ key, node, metric, ns_per_op, valid, method, details.str() });
}
void AddCounter(std::vector<ProfileRow>* rows, const char* key,
    const char* node, const char* metric,
    uint64_t before, uint64_t after, uint64_t operations,
    const char* unit, const char* method, const char* note = "") {
    const bool monotonic = after >= before;
    const uint64_t total = monotonic ? after - before : 0;
    const bool valid = operations != 0 && monotonic;
    const double value = valid ? static_cast<double>(total) /
        static_cast<double>(operations) : 0.0;
    std::string details = std::string(unit) + "/write; total_delta=" +
        std::to_string(total);
    if (note && *note) details += std::string("; ") + note;
    if (!monotonic) details += "; COUNTER_REGRESSED";
    if (operations == 0) details += "; NO_OPERATIONS";
    rows->push_back({ key, node, metric, value, valid, method, details, 4 });
}
void AddRawNanos(std::vector<ProfileRow>* rows, const char* key,
    const char* node, const char* metric, uint64_t before, uint64_t after,
    uint64_t operations, const char* method, const char* note = "") {
    const bool monotonic = after >= before;
    const uint64_t total = monotonic ? after - before : 0;
    const bool valid = operations != 0 && monotonic;
    const double value = valid ? static_cast<double>(total) /
        static_cast<double>(operations) : 0.0;
    std::string details = "ns/op; total_delta_ns=" + std::to_string(total);
    if (note && *note) details += std::string("; ") + note;
    if (!monotonic) details += "; COUNTER_REGRESSED";
    if (operations == 0) details += "; NO_OPERATIONS";
    rows->push_back({ key, node, metric, value, valid, method, details, 2 });
}
void AddUnavailable(std::vector<ProfileRow>* rows, const char* key,
    const char* node, const char* metric, const char* method, const char* reason) {
    rows->push_back({ key, node, metric, 0.0, false, method,
        std::string("unavailable; ") + reason, 2 });
}
void AddGauge(std::vector<ProfileRow>* rows, const char* key,
    const char* node, const char* metric, uint64_t value,
    const char* unit, const char* method, const char* note = "") {
    std::string details = std::string(unit) + "; per-run absolute high-water";
    if (note && *note) details += std::string("; ") + note;
    rows->push_back({ key, node, metric, static_cast<double>(value), true,
        method, details, 0 });
}

void AddSnapshotGauge(std::vector<ProfileRow>* rows, const char* key,
    const char* node, const char* metric, uint64_t value,
    const char* unit, const char* method, const char* note = "") {
    std::string details = std::string(unit) +
        "; instantaneous gauge sampled after workload; not a peak";
    if (note && *note) details += std::string("; ") + note;
    rows->push_back({ key, node, metric, static_cast<double>(value), true,
        method, details, 0 });
}

void AddDerivedRatio(std::vector<ProfileRow>* rows, const char* key,
    const char* node, const char* metric, uint64_t numerator, uint64_t denominator,
    const char* unit, const char* method, const char* note = "") {
    const bool valid = denominator != 0;
    const double value = valid ? static_cast<double>(numerator) /
        static_cast<double>(denominator) : 0.0;
    std::string details = std::string(unit) + "; numerator=" +
        std::to_string(numerator) + "; denominator=" + std::to_string(denominator);
    if (note && *note) details += std::string("; ") + note;
    if (!valid) details += "; NO_DENOMINATOR";
    rows->push_back({ key, node, metric, value, valid, method, details, 2 });
}

void AddLatencyPercentiles(std::vector<ProfileRow>* rows, const char* prefix,
    const char* node, const lsm::LatencyHistogramSnapshot& before,
    const lsm::LatencyHistogramSnapshot& after) {
    // 仅在两个端点均为静止快照、采样配置一致、计数单调且每个桶可差分时
    // 计算窗口分位；否则 N/A，不能用被截断的桶差分伪造百分位。
    bool valid_window =
        !before.weakly_consistent && !after.weakly_consistent &&
        before.quiescent_snapshot && after.quiescent_snapshot &&
        !before.count_overflow && !after.count_overflow &&
        !before.eligible_count_overflow && !after.eligible_count_overflow &&
        !before.buckets_overflow && !after.buckets_overflow &&
        !before.mixed_sampling_intervals && !after.mixed_sampling_intervals &&
        before.sampling_interval == after.sampling_interval &&
        before.per_shard_sampling == after.per_shard_sampling &&
        before.count <= before.eligible_count && after.count <= after.eligible_count &&
        after.count >= before.count && after.eligible_count >= before.eligible_count;
    lsm::LatencyHistogramSnapshot window;
    window.weakly_consistent = false;
    window.quiescent_snapshot = valid_window;
    window.sampling_interval = after.sampling_interval;
    if (valid_window) {
        window.count = after.count - before.count;
        window.eligible_count = after.eligible_count - before.eligible_count;
        if (window.count > window.eligible_count) valid_window = false;
        for (size_t i = 0; i < window.buckets.size(); ++i) {
            if (after.buckets[i] < before.buckets[i]) {
                valid_window = false;
                break;
            }
            window.buckets[i] = after.buckets[i] - before.buckets[i];
        }
    }
    window.quiescent_snapshot = valid_window;

    const char* names[] = { "p50", "p95", "p99" };
    const double percentiles[] = { 50.0, 95.0, 99.0 };
    for (size_t i = 0; i < 3; ++i) {
        const auto bounds = valid_window
            ? window.PercentileBounds(percentiles[i])
            : lsm::LatencyPercentileBounds{};
        const bool valid = valid_window && window.count > 0 &&
            window.eligible_count > 0 && bounds.available;
        std::ostringstream details;
        details << "approx_ns; samples=" << window.count
            << "; eligible=" << window.eligible_count
            << "; sample_every=" << window.sampling_interval;
        if (valid) {
            details << "; observed_ratio=" << std::fixed << std::setprecision(4)
                << static_cast<double>(window.count) / window.eligible_count
                << "; bucket=[" << bounds.lower_bound_ns << ","
                << bounds.upper_bound_ns << "]; rank=" << bounds.rank
                << "; value_is_bucket_upper_bound";
        } else if (!valid_window) {
            details << "; INVALID_WEAK_OR_MIXED_OR_REGRESSED_WINDOW";
        } else if (window.count == 0) {
            details << "; NO_SAMPLES_NOT_ZERO_LATENCY";
        } else {
            details << "; INCOMPLETE_HISTOGRAM_BUCKETS";
        }
        const std::string key = std::string(prefix) + "_" + names[i];
        const std::string metric = std::string(prefix) + "_" + names[i] + "_approx_ns";
        rows->push_back({ key, node, metric,
            valid ? static_cast<double>(bounds.upper_bound_ns) : 0.0,
            valid, "最近秩近似百分位（桶上界）", details.str(), 0 });
    }
}
std::string Number(double value, int precision) {
    std::ostringstream out;
    out << std::fixed << std::setprecision(precision) << value;
    return out.str();
}

using BaselineMap = std::unordered_map<std::string, std::pair<bool, double>>;

bool ReadBaseline(const std::string& path, const std::string& signature,
    BaselineMap* values) {
    std::ifstream input(path);
    if (!input) return false;
    std::string header, signature_line;
    if (!std::getline(input, header) ||
        header != "LSM_WRITE_PATH_PROFILE_BASELINE_V1" ||
        !std::getline(input, signature_line) ||
        signature_line != std::string("signature\t") + signature) return false;

    std::string line;
    while (std::getline(input, line)) {
        std::istringstream row(line);
        std::string key, valid_text, value_text;
        if (!std::getline(row, key, '\t') ||
            !std::getline(row, valid_text, '\t') ||
            !std::getline(row, value_text)) continue;
        try {
            (*values)[key] = { valid_text == "1", std::stod(value_text) };
        } catch (...) {
            (*values)[key] = { false, 0.0 };
        }
    }
    return true;
}

bool WriteBaseline(const std::string& path, const std::string& signature,
    const std::vector<ProfileRow>& rows) {
    const std::filesystem::path target(path);
    std::error_code ec;
    if (!target.parent_path().empty())
        std::filesystem::create_directories(target.parent_path(), ec);
    if (ec) return false;
    std::ofstream output(path, std::ios::out | std::ios::trunc);
    if (!output) return false;
    output << "LSM_WRITE_PATH_PROFILE_BASELINE_V1\n";
    output << "signature\t" << signature << "\n";
    output << std::setprecision(17);
    for (const auto& row : rows)
        output << row.key << '\t' << (row.valid ? 1 : 0) << '\t'
            << row.current << '\n';
    return output.good();
}

void PrintTable(const std::vector<ProfileRow>& rows, const Config& config,
    const std::string& signature, uint64_t operations) {
    BaselineMap baseline;
    const bool path_given = !config.baseline_file.empty();
    std::error_code ec;
    const bool exists = path_given &&
        std::filesystem::exists(config.baseline_file, ec) && !ec;
    const bool compatible = exists &&
        ReadBaseline(config.baseline_file, signature, &baseline);
    bool captured = false;
    if (path_given && !exists)
        captured = WriteBaseline(config.baseline_file, signature, rows);

    std::printf("\n[WRITE-PATH-ATTRIBUTION] operations=%llu threads=%d sample_every=%u\n",
        static_cast<unsigned long long>(operations), config.threads, config.sample_every);
    if (captured)
        std::printf("[WRITE-PATH-ATTRIBUTION] first run captured baseline; the next same-signature run compares against it\n");
    else if (exists && !compatible)
        std::printf("[WRITE-PATH-ATTRIBUTION] baseline is incompatible or corrupt; comparison suppressed and original file preserved\n");
    else if (!path_given)
        std::printf("[WRITE-PATH-ATTRIBUTION] no baseline file supplied; current values only\n");
    std::printf("| 写入路径节点 | 测量指标 | 基准值 | 当前值 | 重构方法 | 其他 |\n");
    std::printf("|---|---|---:|---:|---|---|\n");

    for (const auto& row : rows) {
        std::string base_text = path_given ? "首次采集" : "未指定";
        std::string current_text = row.valid ? Number(row.current, row.precision) : "N/A";
        if (exists && compatible) {
            const auto found = baseline.find(row.key);
            if (found == baseline.end() || !found->second.first || !row.valid) {
                base_text = "N/A";
            } else {
                base_text = Number(found->second.second, row.precision);
                const double old_value = found->second.second;
                if (old_value == 0.0) {
                    current_text += " (baseline=0)";
                } else {
                    const double change_pct =
                        (row.current - old_value) * 100.0 / old_value;
                    std::ostringstream delta_text;
                    delta_text << current_text << " (" << std::showpos
                        << std::fixed << std::setprecision(1) << change_pct << "%)";
                    current_text = delta_text.str();
                }
            }
        } else if (exists && !compatible) {
            base_text = "口径不匹配";
        } else if (captured) {
            base_text = row.valid ? "已采为基准" : "未触发";
        }
        std::printf("| %s | %s | %s | %s | %s | %s |\n",
            row.node.c_str(), row.metric.c_str(), base_text.c_str(),
            current_text.c_str(), row.method.c_str(), row.other.c_str());
    }
}

void BuildAndPrintAttribution(const lsm::Stats& before_stats,
    const lsm::Stats& after_stats, uint64_t operations, const Config& config,
    const std::string& signature) {
    const auto& b = before_stats.write_path;
    const auto& a = after_stats.write_path;
    std::vector<ProfileRow> rows;
    rows.reserve(180);
    AddLatencyPercentiles(&rows, "write_latency", "前台写入", b.write_latency, a.write_latency);
    AddLatencyPercentiles(&rows, "flush_latency", "Flush", b.flush_latency, a.flush_latency);
    AddLatencyPercentiles(&rows, "flush_build_latency", "Flush 构建", b.flush_build_latency, a.flush_build_latency);
    AddLatencyPercentiles(&rows, "compaction_latency", "前台 Compaction", b.compaction_latency, a.compaction_latency);
    AddLatencyPercentiles(&rows, "flush_mutex_wait_latency", "Flush 锁等待", b.flush_mutex_wait_latency, a.flush_mutex_wait_latency);
    AddLatencyPercentiles(&rows, "flush_mutex_hold_latency", "Flush 锁持有", b.flush_mutex_hold_latency, a.flush_mutex_hold_latency);
    AddLatencyPercentiles(&rows, "compaction_mutex_wait_latency", "Compaction 锁等待", b.compaction_mutex_wait_latency, a.compaction_mutex_wait_latency);
    AddLatencyPercentiles(&rows, "compaction_mutex_hold_latency", "Compaction 锁持有", b.compaction_mutex_hold_latency, a.compaction_mutex_hold_latency);
    auto d = [&](const char* key, const char* node, const char* metric,
        const lsm::DurationSnapshot& x, const lsm::DurationSnapshot& y,
        const char* method, const char* note = "") {
        AddDuration(&rows, key, node, metric, x, y, operations, method, note);
    };
    auto c = [&](const char* key, const char* node, const char* metric,
        uint64_t x, uint64_t y, const char* unit, const char* method,
        const char* note = "") {
        AddCounter(&rows, key, node, metric, x, y, operations, unit, method, note);
    };

    // 准入和写者协调。
    d("capacity_wait","写入准入","capacity_wait",b.capacity_wait,a.capacity_wait,"针对最大子项优化，不缩短安全等待","父项，包含快检/等待");
    d("capacity_fast_check","写入准入","capacity_fast_check",b.capacity_fast_check,a.capacity_fast_check,"减少重复原子读取，核对快路径分支","lock-free fast path");
    d("capacity_stop_wait","写入准入","capacity_stop_wait",b.capacity_stop_wait,a.capacity_stop_wait,"优化 Flush 消化与 immutable stop 阈值","实际 stop wait");
    d("capacity_slowdown_wait","写入准入","capacity_slowdown_wait",b.capacity_slowdown_wait,a.capacity_slowdown_wait,"改善 L0/immutable 积压","实际 slowdown wait");
    d("capacity_compaction_backlog_wait","写入准入","capacity_compaction_backlog_wait",b.capacity_compaction_backlog_wait,a.capacity_compaction_backlog_wait,"改善后台 Compaction 消化速率","backlog wait");
    d("capacity_mutex_wait","写入准入","capacity_mutex_wait",b.capacity_mutex_wait,a.capacity_mutex_wait,"降低慢路径 memtable_mu_ 争用","capacity_wait 子项");
    d("capacity_recheck_lock_wait","写入准入","capacity_recheck_lock_wait",b.capacity_recheck_lock_wait,a.capacity_recheck_lock_wait,"避免不必要的加锁复核","只在非 lock-free 镜像路径触发");
    d("write_lock_wait","写者协调","write_mu_shared_lock_wait",b.write_lock_wait,a.write_lock_wait,"缩短轮转独占区和共享锁持有区间","获取共享锁等待");
    d("write_lock_hold","写者协调","write_mu_shared_lock_hold",b.write_lock_hold,a.write_lock_hold,"缩短写者共享锁临界区","只计真实持有区间；显式 unlock 前结算");

    d("checkpoint_gate_wait","写者协调","checkpoint_gate_wait",b.checkpoint_gate_wait,a.checkpoint_gate_wait,"缩短 checkpoint drain/publish 窗口","checkpoint 等待");
    d("completion_prepare","序列完成","completion_prepare",b.completion_prepare,a.completion_prepare,"优化 RYW 槽/完成区间预约开销","父项");
    d("completion_prepare_lock_wait","序列完成","watermark_mutex_wait",b.completion_prepare_lock_wait,a.completion_prepare_lock_wait,"降低 watermark_mu_ 预约竞争","completion_prepare 子项");
    d("completion_prepare_reserve","序列完成","pending_ranges_vector_reserve",b.completion_prepare_reserve,a.completion_prepare_reserve,"预留/分块完成区间容器，避免热路径扩容","容量不足时才触发");
    d("completion_publish","序列完成","completion_publish",b.completion_publish,a.completion_publish,"依据区间维护工作量评估结构重构","父项，包含锁与区间更新");
    d("completion_lock_wait","序列完成","watermark_publish_lock_wait",b.completion_lock_wait,a.completion_lock_wait,"缩短水位锁竞争","completion_publish 子项");
    d("completion_lock_hold","序列完成","watermark_publish_lock_hold",b.completion_lock_hold,a.completion_lock_hold,"缩短连续完成水位临界区","不含锁等待");

    d("completion_range_update","序列完成","range_vector_update",b.completion_range_update,a.completion_range_update,"若 vector 搬移占比高，改为可高效合并区间的数据结构","completion_publish 子项");
    d("ryw_cache_miss_lock_wait","序列完成","ryw_mu_cache_miss_wait",b.ryw_cache_miss_lock_wait,a.ryw_cache_miss_lock_wait,"减少线程首次注册 RYW 槽的锁竞争","只在 cache miss");
    d("write_batch_accounting","写入记账","write_batch_bytes_scan",b.write_batch_accounting,a.write_batch_accounting,"复用已有字节统计，避免重复 O(batch) 遍历","entries 线性扫描");
    d("read_your_writes_publish","写后可见性","ryw_bound_publish",b.read_your_writes_publish,a.read_your_writes_publish,"削减冗余原子更新，不移除可见性保证","正确性屏障");
    d("write_commit_accounting","写入记账","DB_user_bytes_puts_atomic_accounting",b.write_commit_accounting,a.write_commit_accounting,"合并热路径原子统计更新","成功写入后");
    c("write_loop_attempts","写者协调","write_loop_attempts",b.write_loop_attempts,a.write_loop_attempts,"attempt","减少容量二次复核导致的循环重进","正常约 1 attempt/写");
    if (config.measure) {
        c("write_calls","写入请求","write_api_calls",before_stats.write_calls,after_stats.write_calls,"request","减少调用方/批次调度开销","一次 Put/WriteBatch 调用计 1");
        c("write_successes","写入请求","write_api_successes",before_stats.write_successes,after_stats.write_successes,"request","降低失败重试与准入阻塞","Status::OK 请求数");
        c("write_failures","写入请求","write_api_failures",before_stats.write_failures,after_stats.write_failures,"request","定位失败路径，不可隐藏失败换吞吐","所有非 OK Status");
        c("write_error_not_found","写入错误","write_not_found_errors",before_stats.write_error_not_found,after_stats.write_error_not_found,"error","区分不存在类错误与 I/O/损坏","Status::kNotFound");
        c("write_error_corruption","写入错误","write_corruption_errors",before_stats.write_error_corruption,after_stats.write_error_corruption,"error","必须优先修复正确性错误","Status::kCorruption");
        c("write_error_io","写入错误","write_io_errors",before_stats.write_error_io,after_stats.write_error_io,"error","定位 WAL/维护/只读等 I/O 类失败","Status::kIOError");
        c("write_error_invalid_argument","写入错误","write_invalid_argument_errors",before_stats.write_error_invalid_argument,after_stats.write_error_invalid_argument,"error","区分调用方参数错误与内部故障","Status::kInvalidArgument");
        c("write_error_busy","写入错误","write_busy_errors",before_stats.write_error_busy,after_stats.write_error_busy,"error","观察可重试冲突","Status::kBusy");
    }

    c("write_checkpoint_retries","写者协调","checkpoint_gate_retries",b.write_checkpoint_retries,a.write_checkpoint_retries,"retry","缩短 checkpoint 阻塞窗口","重试次数");
    c("write_capacity_retries","写者协调","capacity_recheck_retries",b.write_capacity_retries,a.write_capacity_retries,"retry","降低写者之间抢先填满队列的概率","重试次数");

    // WAL 各阶段：所有 wait/IO 项独立展示，不把 overlap 作为可加总墙钟时间。
    d("wal_append","WAL","wal_append_inclusive",b.wal_append,a.wal_append,"按子阶段最大项重构","inclusive 父项");
    d("wal_encode","WAL","record_encode_crc",b.wal_encode,a.wal_encode,"减少 CRC/编码拷贝和临时缓冲扩容","Append/AppendBatch");
    d("wal_metadata_commit","WAL","durable_boundary_manifest_metadata",b.wal_metadata_commit,a.wal_metadata_commit,"核对 durable boundary 与 segment 发布提交成本","MANIFEST metadata commit");
    d("wal_group_commit_wait","WAL","legacy_group_commit_wait",b.wal_group_commit_wait,a.wal_group_commit_wait,"匹配批聚合收益与等待成本","leader 等待；与 follower wait 重叠");
    d("wal_cas_batch_wait","WAL-CAS","CAS_leader_batch_wait",b.wal_cas_batch_wait,a.wal_cas_batch_wait,"按批大小调整主动聚批窗口","cas_batch_us>0 才触发");
    d("wal_cas_hole_wait","WAL-CAS","CAS_sequence_hole_wait",b.wal_cas_hole_wait,a.wal_cas_hole_wait,"定位预留/链接时序造成的序号洞，再优化唤醒","2ms wait_for；可能有 spurious wakeup");
    d("wal_cas_node_acquire","WAL-CAS","cas_node_acquire",b.wal_cas_node_acquire,a.wal_cas_node_acquire,"提高复用池命中率","包含每批 nodes vector reserve");
    d("wal_cas_node_recycle","WAL-CAS","cas_node_recycle",b.wal_cas_node_recycle,a.wal_cas_node_recycle,"降低复用池锁/reset 成本","node recycle");
    d("wal_cas_enqueue_reserve","WAL-CAS","MPSC_ticket_reserve",b.wal_cas_enqueue_reserve,a.wal_cas_enqueue_reserve,"减少 tail CAS 冲突与重试","ticket reservation");
    d("wal_cas_enqueue_link","WAL-CAS","MPSC_release_link",b.wal_cas_enqueue_link,a.wal_cas_enqueue_link,"减少链接发布工作，保持 release/acquire","publication");
    d("wal_cas_queue_drain","WAL-CAS","MPSC_queue_drain",b.wal_cas_queue_drain,a.wal_cas_queue_drain,"减少 leader 无效 drain/空循环","leader");
    d("wal_cas_batch_assemble","WAL-CAS","CAS_batch_assemble",b.wal_cas_batch_assemble,a.wal_cas_batch_assemble,"减少 hold chain 扫描和缓冲拼接","leader 子阶段");
    d("wal_io_mutex_wait","WAL","WAL_io_mutex_wait",b.wal_io_mutex_wait,a.wal_io_mutex_wait,"缩短 I/O 锁争用窗口","文件 I/O 串行锁");
    d("wal_batch_buffer_build","WAL","legacy_buffer_build",b.wal_batch_buffer_build,a.wal_batch_buffer_build,"减少缓冲扩容与拼接复制","legacy path");
    d("wal_prepare_write","WAL","WAL_preallocate",b.wal_prepare_write,a.wal_prepare_write,"批量预分配或降低分配频率","slow path");
    d("wal_durable_boundary","WAL","durable_boundary_metadata",b.wal_durable_boundary,a.wal_durable_boundary,"优化元数据提交，不跳过耐久性边界","durability");
    AddRawNanos(&rows,"wal_mutex_wait_ns","WAL","legacy_group_commit_mutex_wait",b.wal_mutex_wait_ns,a.wal_mutex_wait_ns,operations,"减少组提交锁竞争","legacy");
    AddRawNanos(&rows,"wal_queue_wait_ns","WAL","legacy_follower_cv_wait",b.wal_queue_wait_ns,a.wal_queue_wait_ns,operations,"降低 follower 唤醒/重抢锁成本","与 leader I/O 重叠");
    AddRawNanos(&rows,"wal_ticket_wait_ns","WAL","legacy_ticket_order_wait",b.wal_ticket_wait_ns,a.wal_ticket_wait_ns,operations,"缩短编码顺序等待","spin + cv");
    AddRawNanos(&rows,"wal_cas_completion_wait_ns","WAL-CAS","CAS_writer_completion_wait",b.wal_cas_completion_wait_ns,a.wal_cas_completion_wait_ns,operations,"优化 leader 服务时间/排队","inclusive，和 I/O 重叠");
    AddRawNanos(&rows,"wal_append_io_ns","WAL-I/O","WritableFile_Append",b.wal_append_io_ns,a.wal_append_io_ns,operations,"优化批写/系统调用频率","Append call");
    // WAL 预算刷盘模式下，后台 SyncLoop 也会更新 Flush-to-OS/Sync 原始计时器。
    // 若 WAL prepare-write 字段仍为弱一致，禁止把这些标量差分报成精确窗口值。
    const bool wal_sync_metrics_quiescent =
        !b.wal_prepare_write.weakly_consistent &&
        !a.wal_prepare_write.weakly_consistent;
    if (wal_sync_metrics_quiescent) {
        AddRawNanos(&rows,"wal_flush_to_os_ns","WAL-I/O","WritableFile_Flush",b.wal_flush_to_os_ns,a.wal_flush_to_os_ns,operations,"优化缓冲排空频率","不等于 fsync");
        AddRawNanos(&rows,"wal_sync_ns","WAL-I/O","WritableFile_Sync",b.wal_sync_ns,a.wal_sync_ns,operations,"合理批量化 Sync，不改变 sync 契约","durability");
    } else {
        AddUnavailable(&rows,"wal_flush_to_os_ns","WAL-I/O","WritableFile_Flush","unavailable","budgeted background WAL sync producer remains active");
        AddUnavailable(&rows,"wal_sync_ns","WAL-I/O","WritableFile_Sync","unavailable","budgeted background WAL sync producer remains active");
    }
    AddRawNanos(&rows,"flush_mutex_wait_ns","Flush","flush_mu_wait",b.flush_mutex_wait_ns,a.flush_mutex_wait_ns,operations,"减少 Flush 串行等待","lock wait only");
    AddRawNanos(&rows,"flush_mutex_hold_ns","Flush","flush_mu_hold",b.flush_mutex_hold_ns,a.flush_mutex_hold_ns,operations,"缩短 Flush 临界区","actual owned hold; excludes wait");
    AddRawNanos(&rows,"compaction_mutex_wait_ns","Compaction","compaction_mu_wait",b.compaction_mutex_wait_ns,a.compaction_mutex_wait_ns,operations,"降低 Compaction 锁竞争","lock wait only");
    AddRawNanos(&rows,"compaction_lock_hold_ns","Compaction","compaction_mu_hold",b.compaction_lock_hold_ns,a.compaction_lock_hold_ns,operations,"缩短 Compaction 锁持有区间","parallel unlocked intervals excluded");

    c("wal_cas_completion_spin_iterations","WAL-CAS","completion_spin_iterations",b.wal_cas_completion_spin_iterations,a.wal_cas_completion_spin_iterations,"iteration","调整 spin/yield 分界","非 CPU cycles");
    c("wal_cas_completion_yields","WAL-CAS","completion_yields",b.wal_cas_completion_yields,a.wal_cas_completion_yields,"yield","减少无效 yield/唤醒","非上下文切换计数");
    c("wal_cas_queue_reserve_retries","WAL-CAS","MPSC_tail_reserve_retries",b.wal_cas_queue_reserve_retries,a.wal_cas_queue_reserve_retries,"retry","降低多生产者 tail 冲突","retry/写");
    c("wal_cas_leader_contention","WAL-CAS","CAS_leader_contention",b.wal_cas_leader_contention,a.wal_cas_leader_contention,"contention","优化 leader 交接与连续 drain","contention/写");
    c("wal_cas_hole_wait_timeouts","WAL-CAS","sequence_hole_wait_timeouts",b.wal_cas_hole_wait_timeouts,a.wal_cas_hole_wait_timeouts,"timeout","定位序号洞来源，减少等待超时","timeouts/写");
    c("wal_cas_hole_wait_wakeups","WAL-CAS","sequence_hole_wait_non_timeout_wakeups",b.wal_cas_hole_wait_wakeups,a.wal_cas_hole_wait_wakeups,"wakeup","减少无效 notify/惊群","包括 spurious wakeups");

    // MemTable：区分算法搜索、锁、节点构造/复制、Arena 和统计镜像。
    d("memtable_lock_wait","MemTable","memtable_mutex_wait",b.memtable_lock_wait,a.memtable_lock_wait,"降低写入与 MemTable 维护间的锁等待","真实 lock wait，不含持有时间");
    d("memtable_add","MemTable","memtable_add_inclusive",b.memtable_add,a.memtable_add,"针对最大子项重构","包含 MemTable 子阶段");
    d("memtable_key_encode","MemTable","hash_internal_key_encode",b.memtable_key_encode,a.memtable_key_encode,"降低重复 hash/编码和长 key 临时内存","SkipList");
    d("memtable_shard_lock_wait","MemTable","shard_mutex_wait",b.memtable_shard_lock_wait,a.memtable_shard_lock_wait,"优化 shard 分布/锁粒度","等待");
    d("memtable_lock_hold","MemTable","memtable_mu_owned_hold",b.memtable_lock_hold,a.memtable_lock_hold,"缩短 Flat MemTable 串行临界区","SkipList 分片路径不使用该锁");

    d("memtable_skiplist_search","SkipList","insert_predecessor_search",b.memtable_skiplist_search,a.memtable_skiplist_search,"减少比较次数/层内移动","算法搜索");
    d("memtable_skiplist_node_create","SkipList","node_create_inclusive",b.memtable_skiplist_node_create,a.memtable_skiplist_node_create,"降低初始化/复制/Arena 成本","包含下列 node/allocator 子项");
    d("memtable_skiplist_node_link","SkipList","release_link_publish",b.memtable_skiplist_node_link,a.memtable_skiplist_node_link,"减少链接层数，保持 acquire/release","可见性边界");
    d("memtable_skiplist_random_height","SkipList","random_height_generation",b.memtable_skiplist_random_height,a.memtable_skiplist_random_height,"评估随机层高算法","需验证层高分布");
    d("memtable_skiplist_node_initialize","SkipList","atomic_node_initialize",b.memtable_skiplist_node_initialize,a.memtable_skiplist_node_initialize,"降低 atomic slot 初始化成本","node_create 子项");
    d("memtable_skiplist_node_copy","SkipList","key_value_memcpy",b.memtable_skiplist_node_copy,a.memtable_skiplist_node_copy,"减少数据复制/调整布局","node_create 子项");
    d("memtable_skiplist_accounting","SkipList","shard_atomic_accounting",b.memtable_skiplist_accounting,a.memtable_skiplist_accounting,"合并/批量化统计更新，验证阈值误差","SkipList 内部计数");
    d("memtable_arena_fast_allocate","Arena","bump_pointer_allocate",b.memtable_arena_fast_allocate,a.memtable_arena_fast_allocate,"保持 fast path 少指令","指针推进");
    d("memtable_arena_standard_block_allocate","Arena","malloc_4k_block",b.memtable_arena_standard_block_allocate,a.memtable_arena_standard_block_allocate,"调整 block 粒度减少慢路径","malloc");
    d("memtable_arena_large_object_allocate","Arena","malloc_large_object",b.memtable_arena_large_object_allocate,a.memtable_arena_large_object_allocate,"优化节点布局/大 key 存储","独立 malloc");
    d("memtable_meta_lock_wait","MemTable-Meta","meta_mutex_wait",b.memtable_meta_lock_wait,a.memtable_meta_lock_wait,"分离 RangeTombstone/MergeOperand 锁竞争","DeleteRange/Merge");
    d("memtable_meta_append","MemTable-Meta","meta_vector_append",b.memtable_meta_append,a.memtable_meta_append,"预留/分块存储 metadata","可能含 vector 扩容");
    d("memtable_flat_record_append","Flat-MemTable","record_append",b.memtable_flat_record_append,a.memtable_flat_record_append,"减少编码和 chunk append 成本","Flat path");
    d("memtable_flat_chunk_allocate","Flat-MemTable","chunk_allocate",b.memtable_flat_chunk_allocate,a.memtable_flat_chunk_allocate,"优化 chunk 粒度/预留","慢路径");
    d("memtable_flat_run_merge","Flat-MemTable","run_merge",b.memtable_flat_run_merge,a.memtable_flat_run_merge,"减少 COW run 合并和搬运","可能 copy-on-write");
    d("memtable_flat_snapshot_publish","Flat-MemTable","snapshot_publish",b.memtable_flat_snapshot_publish,a.memtable_flat_snapshot_publish,"减少快照发布复制/引用成本","不可变读视图");
    d("memtable_flat_index_accounting","Flat-MemTable","index_bytes_accounting",b.memtable_flat_index_accounting,a.memtable_flat_index_accounting,"降低重复索引内存核算","index");
    d("memtable_global_accounting","MemTable","size_bytes_atomic_mirror",b.memtable_global_accounting,a.memtable_global_accounting,"合并/降低统计更新频率","SkipList 总量镜像");
    d("memtable_flat_global_accounting","Flat-MemTable","size_bytes_atomic_mirror",b.memtable_flat_global_accounting,a.memtable_flat_global_accounting,"合并 Flat 总量记账","Flat 总量镜像");
    c("skiplist_node_bytes","SkipList","node_allocation_bytes",b.skiplist_node_bytes,a.skiplist_node_bytes,"bytes","降低节点 footprint","逻辑请求字节，不是 RSS");
    c("skiplist_search_steps","SkipList","search_steps",b.skiplist_search_steps,a.skiplist_search_steps,"step","减少搜索移动","算法工作量");
    c("skiplist_comparisons","SkipList","key_comparisons",b.skiplist_comparisons,a.skiplist_comparisons,"comparison","优化 key 布局与比较","算法工作量");
    c("skiplist_key_heap_fallbacks","SkipList","long_key_heap_fallbacks",b.skiplist_key_heap_fallbacks,a.skiplist_key_heap_fallbacks,"fallback","评估栈内 key 缓冲容量/长键布局","heap fallback");

    // Rotation 和后台任务投递。
    d("rotation","MemTable-Rotation","rotation_inclusive",b.rotation,a.rotation,"依据 prepare/commit 最大子项重构","前台写路径触发");
    d("rotation_lock_wait","MemTable-Rotation","rotation_serial_lock_wait",b.rotation_lock_wait,a.rotation_lock_wait,"减少轮转者锁竞争","rotate_mu 或同步 write_mu");
    d("rotation_write_lock_wait","MemTable-Rotation","async_final_write_exclusive_wait",b.rotation_write_lock_wait,a.rotation_write_lock_wait,"缩短写者共享锁区间，降低最终切换排队","rotation_commit 子项");
    d("rotation_memtable_lock_wait","MemTable-Rotation","memtable_mutex_wait",b.rotation_memtable_lock_wait,a.rotation_memtable_lock_wait,"缩短 snapshot/commit 临界区","两处 memtable_mu acquire");
    d("rotation_file_number_lock_wait","MemTable-Rotation","file_number_mutex_wait",b.rotation_file_number_lock_wait,a.rotation_file_number_lock_wait,"缩短文件号 reservation 临界区","获取锁等待");
    d("rotation_prepare","MemTable-Rotation","WAL_generation_and_manifest_prepare",b.rotation_prepare,a.rotation_prepare,"降低文件创建/目录同步/元数据成本","I/O 在 write_mu_ 独占区外");
    d("rotation_commit","MemTable-Rotation","retire_and_publish",b.rotation_commit,a.rotation_commit,"缩短提交，不绕过 WAL 退役与读视图发布","inclusive，含 final write lock wait");
    d("flush_schedule_submit","后台投递","flush_scheduler_submit",b.flush_schedule_submit,a.flush_schedule_submit,"降低重复 submit/调度开销","不含排队和任务执行");
    d("compaction_schedule_submit","后台投递","compaction_scheduler_submit",b.compaction_schedule_submit,a.compaction_schedule_submit,"降低重复 submit/调度开销","不含任务执行");

    // 写入诱发的后台 Flush/Compaction 阶段；累计工作量可能并行重叠。
    d("flush_builder_open","Flush","builder_open",b.flush_builder_open,a.flush_builder_open,"减少 builder/file open 分配和系统调用","按 immutable/SST 计");
    d("flush_iterate_add","Flush","immutable_iterate_and_sst_add",b.flush_iterate_add,a.flush_iterate_add,"优化 immutable 扫描、InternalKey 转换与 SST block 编码","主要 CPU 子阶段");
    d("flush_finish","Flush","table_builder_finish",b.flush_finish,a.flush_finish,"减少 Finish 阶段元数据/索引收尾工作","与 file sync/reader open 等子阶段重叠");
    d("flush_file_sync","Flush-I/O","sst_file_sync",b.flush_file_sync,a.flush_file_sync,"批量化文件同步但不改变 durability 要求","仅延迟同步路径");
    d("flush_directory_sync","Flush-I/O","sst_directory_sync",b.flush_directory_sync,a.flush_directory_sync,"减少重复目录同步/合并安全同步边界","持久性保障不得跳过");
    d("flush_reader_open","Flush","new_sst_reader_open",b.flush_reader_open,a.flush_reader_open,"降低新 SST reader 初始化/索引读取","每个输出文件");
    d("flush_manifest_commit","Flush-Metadata","manifest_log_and_apply",b.flush_manifest_commit,a.flush_manifest_commit,"减少 MANIFEST 元数据提交频率/锁争用","顺序提交不可省略");
    d("flush_publish","Flush-Publish","immutable_pop_and_superversion_publish",b.flush_publish,a.flush_publish,"缩短 memtable 队列和读视图发布临界区","写入可见性边界");
    d("flush_reclaim","Flush-Reclaim","obsolete_wal_reclaim",b.flush_reclaim,a.flush_reclaim,"降低旧 WAL 扫描/删除和目录清理开销","旧 WAL 安全回收");

    d("compaction_plan","Compaction","pick_compaction_plan",b.compaction_plan,a.compaction_plan,"降低选文件与范围/大小计算成本","每轮规划");
    d("compaction_prepare","Compaction","input_reader_snapshot_builder_prepare",b.compaction_prepare,a.compaction_prepare,"减少输入 reader、快照和 builder 重复准备","任务准备");
    d("compaction_run","Compaction","run_compaction_job_inclusive",b.compaction_run,a.compaction_run,"按最大内部阶段重构任务执行","任务级 inclusive");
    d("compaction_input_read","Compaction-I/O","input_iterator_prefetch_read",b.compaction_input_read,a.compaction_input_read,"优化预读窗口、块缓存命中和读取批量","高频采样；可能包含 I/O wait");
    d("compaction_merge_pipeline","Compaction","merge_pipeline_inclusive",b.compaction_merge_pipeline,a.compaction_merge_pipeline,"按 input/merge/output 最大成本设计重构","inclusive 子树");
    d("compaction_output_open","Compaction-Output","output_table_builder_open",b.compaction_output_open,a.compaction_output_open,"降低输出文件创建与 builder 初始化","每个 output SST");
    d("compaction_output_build","Compaction-Output","output_sst_add_records",b.compaction_output_build,a.compaction_output_build,"减少重编码/重写、过滤和 block builder 成本","高频采样");
    d("compaction_output_finish","Compaction-Output","output_sst_finish",b.compaction_output_finish,a.compaction_output_finish,"优化 index/filter/properties 收尾","全量计时");
    d("compaction_output_sync","Compaction-I/O","output_sst_sync",b.compaction_output_sync,a.compaction_output_sync,"批量化同步但保持输出文件耐久性","输出文件 I/O");
    d("compaction_commit","Compaction-Commit","version_install_inclusive",b.compaction_commit,a.compaction_commit,"减少提交临界区中的无效准备/等待","inclusive 子阶段");
    d("compaction_directory_sync","Compaction-Commit","directory_entry_sync",b.compaction_directory_sync,a.compaction_directory_sync,"减少重复目录项同步，保持 crash consistency","同步保障");
    d("compaction_reader_open","Compaction-Commit","output_reader_open",b.compaction_reader_open,a.compaction_reader_open,"降低新文件 reader 初始化成本","发布前打开");
    d("compaction_manifest_commit","Compaction-Commit","manifest_log_and_apply",b.compaction_manifest_commit,a.compaction_manifest_commit,"减少 MANIFEST 提交锁/I/O 成本","版本提交边界");
    d("compaction_reclaim","Compaction-Reclaim","old_sst_cache_evict_delete_sync",b.compaction_reclaim,a.compaction_reclaim,"降低 cache eviction/删除/目录清理成本","回收阶段");

    AddRawNanos(&rows,"background_flush_ns","后台 Flush","background_flush_worker_run",b.background_flush_ns,a.background_flush_ns,operations,"提升 Flush 消化能力，降低写端背压","累计 worker run time；并行任务可重叠");
    c("background_flushes","后台 Flush","background_flush_completed",b.background_flushes,a.background_flushes,"flush","减少小文件/过度轮转，同时保持内存上限","completed flushes per user write");
    AddRawNanos(&rows,"flush_mutex_wait_ns","后台 Flush","flush_mu_lock_wait",b.flush_mutex_wait_ns,a.flush_mutex_wait_ns,operations,"减少 Flush 串行锁等待","前台/后台 Flush");
    AddRawNanos(&rows,"immutable_publish_ns","后台 Flush","immutable_enqueue_to_publish",b.immutable_publish_ns,a.immutable_publish_ns,operations,"减少封存队列与读视图发布等待","按 immutable 计");
    AddRawNanos(&rows,"compaction_lock_hold_ns","后台 Compaction","compaction_mu_lock_hold",b.compaction_lock_hold_ns,a.compaction_lock_hold_ns,operations,"缩短 Compaction 锁持有，减少写端背压耦合","持锁时间不等同锁等待");

    // 任务生命周期计数和队列/运行时长来自同一组 Stats 快照。
    // *_task_run_ns 是并行任务的累计工作时间，不代表墙钟时长。
    c("flush_tasks_submitted","后台 Flush","flush_tasks_submitted",before_stats.flush_tasks_submitted,after_stats.flush_tasks_submitted,"task","减少重复投递/无效重试","任务提交次数");
    c("flush_tasks_started","后台 Flush","flush_tasks_started",before_stats.flush_tasks_started,after_stats.flush_tasks_started,"task","检查调度排队和线程池供给","任务开始次数");
    c("flush_tasks_completed","后台 Flush","flush_tasks_completed",before_stats.scheduler_flush_tasks,after_stats.scheduler_flush_tasks,"task","提高有效 Flush 吞吐而非单纯增加 worker","仅 scheduler 后台任务完成数");
    AddRawNanos(&rows,"flush_queue_wait_ns","后台 Flush","flush_queue_wait",before_stats.flush_queue_wait_ns,after_stats.flush_queue_wait_ns,operations,"降低后台 Flush 排队等待","累计任务排队时间；并行时可超过墙钟");
    AddRawNanos(&rows,"flush_task_run_ns","后台 Flush","flush_task_run",before_stats.flush_task_run_ns,after_stats.flush_task_run_ns,operations,"提高 Flush 消化能力，降低前台背压","累计 worker run time；并行任务可重叠");
    c("compaction_tasks_submitted","后台 Compaction","compaction_tasks_submitted",before_stats.compaction_tasks_submitted,after_stats.compaction_tasks_submitted,"task","减少重复规划/重复投递","任务提交次数");
    c("compaction_tasks_started","后台 Compaction","compaction_tasks_started",before_stats.compaction_tasks_started,after_stats.compaction_tasks_started,"task","识别调度排队或 worker 供给不足","任务开始次数");
    c("compaction_tasks_completed","后台 Compaction","compaction_tasks_completed",before_stats.scheduler_compaction_tasks,after_stats.scheduler_compaction_tasks,"task","减少无效任务并提高单位任务有效合并量","仅 scheduler 后台任务完成数");
    AddRawNanos(&rows,"compaction_queue_wait_ns","后台 Compaction","compaction_queue_wait",before_stats.compaction_queue_wait_ns,after_stats.compaction_queue_wait_ns,operations,"减少 Compaction 排队延迟","累计任务排队时间；并行时可超过墙钟");
    AddRawNanos(&rows,"compaction_task_run_ns","后台 Compaction","compaction_task_run",before_stats.compaction_task_run_ns,after_stats.compaction_task_run_ns,operations,"降低归并单位输出字节的执行成本","累计 worker run time；并行任务可重叠");

    // 当前队列/在途年龄是 workload 结束时的瞬时快照，不是运行期峰值。
    // 它们与 submitted/started/completed 和累计 queue_wait/run_ns 联合解释，
    // 不能把结束时的零值误读为运行期间没有发生排队。
    if (config.measure) {
        AddSnapshotGauge(&rows,"flush_queued_tasks","后台 Flush","flush_queue_depth",
            after_stats.flush_queued_tasks,"task","确认 Flush 排队是否已排空","结束时瞬时值");
        AddSnapshotGauge(&rows,"flush_tasks_inflight","后台 Flush","flush_tasks_inflight",
            after_stats.flush_tasks_inflight,"task","确认 Flush 在途任务","结束时瞬时值");
        AddSnapshotGauge(&rows,"flush_backlog_depth","后台 Flush","flush_backlog",
            after_stats.flush_backlog_depth,"task","确认 Flush 总 backlog","queued + running");
        AddSnapshotGauge(&rows,"flush_queue_oldest_age_ns","后台 Flush","oldest_queued_task_age",
            after_stats.flush_queue_oldest_age_ns,"ns","识别 Flush 队列中最老任务","结束时瞬时值；队列为空时为 0");
        AddSnapshotGauge(&rows,"flush_inflight_oldest_age_ns","后台 Flush","oldest_inflight_task_age",
            after_stats.flush_inflight_oldest_age_ns,"ns","识别最长在途 Flush 任务","结束时瞬时值；无在途任务时为 0");
        AddSnapshotGauge(&rows,"compaction_queued_tasks","后台 Compaction","compaction_queue_depth",
            after_stats.compaction_queued_tasks,"task","确认 Compaction 排队是否已排空","结束时瞬时值");
        AddSnapshotGauge(&rows,"compaction_tasks_inflight","后台 Compaction","compaction_tasks_inflight",
            after_stats.compaction_tasks_inflight,"task","确认 Compaction 在途任务","结束时瞬时值");
        AddSnapshotGauge(&rows,"compaction_backlog_depth","后台 Compaction","compaction_backlog",
            after_stats.compaction_backlog_depth,"task","确认 Compaction 总 backlog","queued + running");
        AddSnapshotGauge(&rows,"compaction_queue_oldest_age_ns","后台 Compaction","oldest_queued_task_age",
            after_stats.compaction_queue_oldest_age_ns,"ns","识别 Compaction 队列中最老任务","结束时瞬时值；队列为空时为 0");
        AddSnapshotGauge(&rows,"compaction_inflight_oldest_age_ns","后台 Compaction","oldest_inflight_task_age",
            after_stats.compaction_inflight_oldest_age_ns,"ns","识别最长在途 Compaction 任务","结束时瞬时值；无在途任务时为 0");
    }

    c("completion_out_of_order_ranges","序列完成","out_of_order_completion_ranges",b.completion_out_of_order_ranges,a.completion_out_of_order_ranges,"range","降低并发写完成顺序的乱序程度","本窗口新增乱序区间数/写");
    AddGauge(&rows,"completion_max_pending_ranges","序列完成","max_pending_completion_ranges",a.completion_max_pending_ranges,"range","减少连续水位前方的积压区间","单次新 DB 运行内的绝对峰值");
    c("wal_cas_pool_hits","WAL-CAS","cas_node_pool_hits",b.wal_cas_pool_hits,a.wal_cas_pool_hits,"hit","提升节点池命中率、减少冷分配","每次写命中次数");
    c("wal_cas_pool_misses","WAL-CAS","cas_node_pool_misses",b.wal_cas_pool_misses,a.wal_cas_pool_misses,"miss","降低池耗尽和节点冷分配","每次写未命中次数");
    c("wal_batches","WAL","wal_batches",b.wal_batches,a.wal_batches,"batch","提高有益聚批，避免无谓等待","每次用户写的批次数");
    c("wal_records","WAL","wal_records",b.wal_records,a.wal_records,"record","确认 WAL 实际接收记录量","每次用户写的记录数");
    uint64_t wal_records_delta = 0;
    uint64_t wal_batches_delta = 0;
    if (TryDelta(b.wal_records, a.wal_records, &wal_records_delta) &&
        TryDelta(b.wal_batches, a.wal_batches, &wal_batches_delta)) {
        AddDerivedRatio(&rows,"wal_average_batch_records","WAL","records_per_batch",
            wal_records_delta, wal_batches_delta,
            "record/batch","在不增加不必要聚批等待前提下提高批效率","窗口记录数/窗口批数");
    } else {
        AddUnavailable(&rows,"wal_average_batch_records","WAL","records_per_batch",
            "unavailable","WAL records/batches cumulative counter regressed");
    }

    c("completion_range_search_steps","序列完成","pending_range_search_steps",b.completion_range_search_steps,a.completion_range_search_steps,"step","若扫描高，评估更合适的区间容器","乱序插入搜索");
    c("completion_range_shifted_pairs","序列完成","pending_range_vector_pairs_moved",b.completion_range_shifted_pairs,a.completion_range_shifted_pairs,"pair_move_estimate","若搬移高，避免 vector 中部 insert/erase","根据位置估算");
    c("completion_ranges_absorbed","序列完成","pending_ranges_absorbed",b.completion_ranges_absorbed,a.completion_ranges_absorbed,"range","与 out-of-order 峰值结合判断","算法工作量");
    c("completion_range_reserves","序列完成","pending_vector_reserve_calls",b.completion_range_reserves,a.completion_range_reserves,"reserve","尽量冷启动预留，减少热路径扩容","reserve calls/写");
    c("completion_range_reserved_pairs","序列完成","pending_vector_requested_capacity",b.completion_range_reserved_pairs,a.completion_range_reserved_pairs,"pair_slot","控制过度 reserve","请求 slot，不是字节");
    c("ryw_cache_hits","序列完成","RYW_thread_cache_hits",b.ryw_cache_hits,a.ryw_cache_hits,"hit","保持 TLS 命中减少查找/锁","hits/写");
    c("ryw_cache_misses","序列完成","RYW_thread_cache_misses",b.ryw_cache_misses,a.ryw_cache_misses,"miss","减少线程冷启动槽注册","misses/写");

    PrintTable(rows, config, signature, operations);
}

} // namespace

int main(int argc, char** argv) {
    Config cfg;
    uint64_t parsed = 0;
    if (argc > 9 ||
        (argc > 1 && (!ParseUnsigned(argv[1], 1, 256, &parsed) || (cfg.threads = static_cast<int>(parsed), false))) ||
        (argc > 2 && (!ParseUnsigned(argv[2], 1, 100000000, &cfg.ops_per_thread))) ||
        (argc > 3 && (!ParseUnsigned(argv[3], 1, 1024 * 1024, &cfg.value_bytes))) ||
        (argc > 4 && (!ParseUnsigned(argv[4], 0, 1, &parsed) || (cfg.sync_wal = parsed != 0, false))) ||
        (argc > 5 && (!ParseUnsigned(argv[5], 0, 1, &parsed) || (cfg.measure = parsed != 0, false))) ||
        (argc > 6 && (!ParseUnsigned(argv[6], 0, 1000000, &parsed) || (cfg.sample_every = static_cast<uint32_t>(parsed), false)))) {
        PrintUsage();
        return 2;
    }
    if (argc > 7) cfg.baseline_file = argv[7];
    if (argc > 8) cfg.db_path = argv[8];
    const bool owns_temporary_db_path = cfg.db_path.empty();
    bench::ScopedDirectoryCleanup temporary_db_cleanup;
    if (owns_temporary_db_path) {
        std::filesystem::path temporary_db_path;
        std::error_code temp_path_error;
        if (!bench::CreateUniqueTempDirectory("lsm_write_path_profile",
                &temporary_db_path, &temp_path_error)) {
            std::fprintf(stderr, "cannot exclusively create temporary DB path: %s\n",
                temp_path_error.message().c_str());
            return 2;
        }
        cfg.db_path = temporary_db_path.string();
        temporary_db_cleanup.Reset(std::move(temporary_db_path));
    }

    const uint64_t total_ops = static_cast<uint64_t>(cfg.threads) * cfg.ops_per_thread;
    std::error_code ec;
    const bool db_path_exists = std::filesystem::exists(cfg.db_path, ec);
    if (ec) {
        std::fprintf(stderr, "cannot inspect DB path: %s\n", ec.message().c_str());
        return 2;
    }
    if (db_path_exists) {
        if (!std::filesystem::is_directory(cfg.db_path, ec) || ec) {
            std::fprintf(stderr, "DB path exists and is not a directory; refusing to modify it: %s\n",
                cfg.db_path.c_str());
            return 2;
        }
        if (!std::filesystem::is_empty(cfg.db_path, ec) || ec) {
            std::fprintf(stderr, "DB path must be empty; refusing to delete or overwrite existing data: %s\n",
                cfg.db_path.c_str());
            return 2;
        }
    }

    lsm::Options opt;
    opt.db_path = cfg.db_path;
    opt.sync_wal = cfg.sync_wal;
    opt.collect_write_path_stats = cfg.measure;
    opt.write_path_stats_sample_every = cfg.sample_every;
    // 诊断档用较小的确定阈值，使 Flush/Backpressure 确实有机会进入观测窗口。
    opt.memtable_entries = 2048;
    opt.memtable_bytes = 2ull * 1024 * 1024;
    opt.level0_trigger = 2;
    // 诊断窗口不启用后台 WAL 预算刷盘；sync_wal=true 时明确测严格批次持久化，
    // 避免后台 Sync 线程在静止快照边界继续写入 WAL 时长计数。
    opt.wal_sync_interval_us = 0;
    opt.wal_bytes_per_sync = 0;
    opt.bg_interval_ms = 3600000;

    const std::string signature =
        "profile_schema=4;measure=" + std::to_string(cfg.measure ? 1 : 0) +
        ";threads=" + std::to_string(cfg.threads) +
        ";ops_per_thread=" + std::to_string(cfg.ops_per_thread) +
        ";value_bytes=" + std::to_string(cfg.value_bytes) +
        ";sync_wal=" + std::to_string(cfg.sync_wal ? 1 : 0) +
        ";sample_every=" + std::to_string(cfg.sample_every) +
        ";memtable_entries=" + std::to_string(opt.memtable_entries) +
        ";memtable_bytes=" + std::to_string(opt.memtable_bytes) +
        ";level0_trigger=" + std::to_string(opt.level0_trigger) +
        ";wal_sync_interval_us=" + std::to_string(opt.wal_sync_interval_us) +
        ";wal_bytes_per_sync=" + std::to_string(opt.wal_bytes_per_sync) +
        ";memtable_type=" + std::string(lsm::MemTableTypeName(opt.memtable_type)) +
        ";wal_cas=" + std::to_string(opt.wal_cas ? 1 : 0) +
        ";wal_direct_encode=" + std::to_string(opt.wal_direct_encode ? 1 : 0) +
        ";write_buffer_bytes=" + std::to_string(opt.write_buffer_bytes) +
        ";lock_free_bp=" + std::to_string(opt.lock_free_backpressure ? 1 : 0) +
        ";async_rotation=" + std::to_string(opt.async_rotation_io ? 1 : 0) +
        ";compiler=" + LSM_PROFILE_COMPILER_ID +
        ";compiler_version=" + LSM_PROFILE_COMPILER_VERSION +
        ";build_type=" + LSM_PROFILE_BUILD_TYPE +
        ";os=" + ProfileOsName() +
        ";arch=" + ProfileArchName() +
        ";hardware_threads=" + std::to_string(std::thread::hardware_concurrency()) +
        ";cpu_model=" + ProfileCpuModel();

    std::printf("[LSM-DIAGNOSTIC-META] schema=4 units=ns counters=window_delta validity=explicit unavailable=N/A timing=overlap-aware\n");
    std::printf("[PROFILE-ENV] commit=%s compiler=%s compiler_version=%s build_type=%s "
        "os=%s arch=%s hardware_threads=%u cpu_model=%s\n",
        LSM_PROFILE_GIT_COMMIT_SHA, LSM_PROFILE_COMPILER_ID,
        LSM_PROFILE_COMPILER_VERSION, LSM_PROFILE_BUILD_TYPE,
        ProfileOsName(), ProfileArchName(), std::thread::hardware_concurrency(),
        ProfileCpuModel().c_str());
    std::printf("[PROFILE-CONFIG] threads=%d ops_per_thread=%llu total_ops=%llu value_bytes=%zu "
        "sync_wal=%d measure=%d sample_every=%u baseline=%s db=%s\n",
        cfg.threads, static_cast<unsigned long long>(cfg.ops_per_thread),
        static_cast<unsigned long long>(total_ops), cfg.value_bytes,
        cfg.sync_wal ? 1 : 0, cfg.measure ? 1 : 0, cfg.sample_every,
        cfg.baseline_file.empty() ? "(none)" : cfg.baseline_file.c_str(),
        cfg.db_path.c_str());

    try {
        lsm::DB db(opt);
        const auto before_stats = db.GetStats(true);
        std::printf("[PROFILE-RECOVERY] available=%d total_ns=%llu manifest_ns=%llu wal_scan_ns=%llu wal_replay_ns=%llu wal_files=%llu wal_bytes=%llu wal_records_scanned=%llu wal_records_applied=%llu sst_files=%llu sst_bytes=%llu\n",
            before_stats.recovery_metrics_available ? 1 : 0,
            static_cast<unsigned long long>(before_stats.recovery_total_ns),
            static_cast<unsigned long long>(before_stats.recovery_manifest_ns),
            static_cast<unsigned long long>(before_stats.recovery_wal_scan_ns),
            static_cast<unsigned long long>(before_stats.recovery_wal_replay_ns),
            static_cast<unsigned long long>(before_stats.recovery_wal_files),
            static_cast<unsigned long long>(before_stats.recovery_wal_bytes),
            static_cast<unsigned long long>(before_stats.recovery_wal_records_scanned),
            static_cast<unsigned long long>(before_stats.recovery_wal_records_applied),
            static_cast<unsigned long long>(before_stats.recovery_sst_files),
            static_cast<unsigned long long>(before_stats.recovery_sst_bytes));
        std::atomic<uint64_t> failures{ 0 };
        const std::string value(cfg.value_bytes, 'v');
        // 每次 Put 的 key 在计时窗口外构造，避免把基准程序自己的 to_string/字符串分配
        // 误计入写操作墙钟；key 内存明确按 workload 大小受限。
        constexpr uint64_t kMaxPrebuiltKeys = 1000000;
        if (total_ops > kMaxPrebuiltKeys) {
            std::fprintf(stderr, "total operations exceed the diagnostic key-cache limit (%llu)\n",
                static_cast<unsigned long long>(kMaxPrebuiltKeys));
            return 2;
        }
        std::vector<std::vector<std::string>> keys(static_cast<size_t>(cfg.threads));
        for (int thread = 0; thread < cfg.threads; ++thread) {
            auto& thread_keys = keys[static_cast<size_t>(thread)];
            thread_keys.reserve(static_cast<size_t>(cfg.ops_per_thread));
            for (uint64_t i = 0; i < cfg.ops_per_thread; ++i)
                thread_keys.push_back("profile_" + std::to_string(thread) +
                    "_" + std::to_string(i));
        }
        std::atomic<int> ready{ 0 };
        std::atomic<bool> start{ false };
        std::vector<std::thread> writers;
        writers.reserve(static_cast<size_t>(cfg.threads));
        for (int thread = 0; thread < cfg.threads; ++thread) {
            writers.emplace_back([&, thread] {
                const auto& thread_keys = keys[static_cast<size_t>(thread)];
                ready.fetch_add(1, std::memory_order_release);
                while (!start.load(std::memory_order_acquire))
                    std::this_thread::yield();
                for (const auto& key : thread_keys) {
                    if (!db.Put(key, value).ok())
                        failures.fetch_add(1, std::memory_order_relaxed);
                }
            });
        }
        while (ready.load(std::memory_order_acquire) != cfg.threads)
            std::this_thread::yield();
        const auto started = Clock::now();
        start.store(true, std::memory_order_release);
        for (auto& writer : writers) writer.join();
        const double elapsed_s = std::chrono::duration<double>(Clock::now() - started).count();
        if (failures.load(std::memory_order_relaxed) != 0) {
            std::fprintf(stderr, "concurrent write failures=%llu\n",
                static_cast<unsigned long long>(failures.load(std::memory_order_relaxed)));
            return 1;
        }

        // Put 计时已经结束；此处在计时窗口外显式排空本轮维护工作。
        // 前台吞吐只覆盖 Put；写路径阶段快照则覆盖 Put + 尾部 Flush + Compact。
        const auto flush_status = db.Flush();
        if (!flush_status.ok()) {
            std::fprintf(stderr, "final Flush failed: %s\n", flush_status.ToString().c_str());
            return 1;
        }
        const auto compact_status = db.Compact();
        if (!compact_status.ok()) {
            std::fprintf(stderr, "final Compact failed: %s\n", compact_status.ToString().c_str());
            return 1;
        }
        lsm::Stats after_stats;
        if (!bench::WaitForMaintenanceIdle(db, "write_path_profile final", &after_stats))
            return 1;
        if (after_stats.puts != total_ops) {
            std::fprintf(stderr, "Put accounting mismatch: actual=%llu expected=%llu\n",
                static_cast<unsigned long long>(after_stats.puts),
                static_cast<unsigned long long>(total_ops));
            return 1;
        }
        if (cfg.measure && (after_stats.write_calls != total_ops ||
            after_stats.write_successes != total_ops || after_stats.write_failures != 0)) {
            std::fprintf(stderr,
                "write request accounting mismatch calls=%llu success=%llu failures=%llu expected=%llu\n",
                static_cast<unsigned long long>(after_stats.write_calls),
                static_cast<unsigned long long>(after_stats.write_successes),
                static_cast<unsigned long long>(after_stats.write_failures),
                static_cast<unsigned long long>(total_ops));
            return 1;
        }
        const auto& after = after_stats.write_path;

        std::printf("[PROFILE-LOAD] writes=%llu failures=0 write_elapsed_s=%.3f write_ops_s=%.0f "
            "write_calls=%llu write_successes=%llu write_failures=%llu "
            "throughput_window=Put_only stage_profile_window=Put+Flush+Compact puts=%llu flushes=%llu compactions=%llu "
            "imm_peak=%zu stops=%llu slowdowns=%llu "
            "flush_tasks(submitted/started/completed)=%llu/%llu/%llu "
            "compaction_tasks(submitted/started/completed)=%llu/%llu/%llu "
            "backlog(flush/compaction)=%zu/%zu\n",
            static_cast<unsigned long long>(total_ops), elapsed_s,
            elapsed_s > 0.0 ? static_cast<double>(total_ops) / elapsed_s : 0.0,
            static_cast<unsigned long long>(after_stats.write_calls),
            static_cast<unsigned long long>(after_stats.write_successes),
            static_cast<unsigned long long>(after_stats.write_failures),
            static_cast<unsigned long long>(after_stats.puts),
            static_cast<unsigned long long>(after_stats.flushes),
            static_cast<unsigned long long>(after_stats.compactions),
            after_stats.immutable_memtables_peak,
            static_cast<unsigned long long>(after_stats.write_stops),
            static_cast<unsigned long long>(after_stats.write_slowdowns),
            static_cast<unsigned long long>(after_stats.flush_tasks_submitted),
            static_cast<unsigned long long>(after_stats.flush_tasks_started),
            static_cast<unsigned long long>(after_stats.scheduler_flush_tasks),
            static_cast<unsigned long long>(after_stats.compaction_tasks_submitted),
            static_cast<unsigned long long>(after_stats.compaction_tasks_started),
            static_cast<unsigned long long>(after_stats.scheduler_compaction_tasks),
            after_stats.flush_backlog_depth, after_stats.compaction_backlog_depth);

        if (cfg.measure)
            BuildAndPrintAttribution(before_stats, after_stats, total_ops, cfg, signature);
        else
            std::printf("[WRITE-PATH-ATTRIBUTION] measurement disabled; no stage clocks/counters were collected\n");
    } catch (const std::exception& e) {
        std::fprintf(stderr, "diagnostic profile failed: %s\n", e.what());
        return 1;
    }

    return 0;
}
