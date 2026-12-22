// ============================================================================
// 文件: benchmarks/bench_memtable.cpp
// 模块: MemTable 插入/点查微观基准
//
// 键、值和重复键最新版本期望均在计时前预生成。Insert 计时只覆盖 Add。
// Get 计时覆盖 Get+轻量 sequence checksum；完整 value/type/sequence 正确性校验
// 在计时外执行，避免字符串比较把验证开销混入查询吞吐。5 轮交错类型顺序，
// 输出 median/MAD/CV。重复键必须返回最后一次写入的 value 与 sequence。
// ============================================================================
#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <random>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>
#include "lsm/memtable.h"

using Clock = std::chrono::steady_clock;
struct Result {
    double insert_ops_per_sec = 0.0;
    double get_ops_per_sec = 0.0;
    size_t memory_bytes = 0;
};
static double Seconds(Clock::time_point start) {
    return std::chrono::duration<double>(Clock::now() - start).count();
}
static double Median(std::vector<double> values) {
    if (values.empty()) return 0.0;
    std::sort(values.begin(), values.end());
    const size_t n = values.size();
    return n % 2 ? values[n / 2] : (values[n / 2 - 1] + values[n / 2]) / 2.0;
}
static double Mad(const std::vector<double>& values) {
    if (values.empty()) return 0.0;
    const double m = Median(values);
    std::vector<double> d;
    for (double x : values) d.push_back(std::abs(x - m));
    return Median(std::move(d));
}
static double CvPct(const std::vector<double>& values) {
    if (values.size() < 2) return 0.0;
    double mean = 0.0;
    for (double x : values) mean += x;
    mean /= static_cast<double>(values.size());
    if (mean == 0.0) return 0.0;
    double variance = 0.0;
    for (double x : values) {
        const double d = x - mean;
        variance += d * d;
    }
    return std::sqrt(variance / static_cast<double>(values.size())) /
        std::abs(mean) * 100.0;
}
static bool Run(lsm::MemTableType type, int n,
    const std::vector<std::string>& keys,
    const std::vector<std::string>& values,
    const std::vector<std::string>& expected_values,
    const std::vector<uint64_t>& expected_seqs,
    Result* out) {
    lsm::MemTable table(type);
    auto start = Clock::now();
    for (int i = 0; i < n; ++i) {
        table.Add(static_cast<uint64_t>(i + 1), keys[static_cast<size_t>(i)],
            values[static_cast<size_t>(i)], lsm::ValueType::kValue);
    }
    const double insert_seconds = Seconds(start);
    if (insert_seconds <= 0.0) return false;

    uint64_t hits = 0, checksum = 0, expected_checksum = 0;
    for (uint64_t seq : expected_seqs) expected_checksum += seq;
    start = Clock::now();
    for (int i = 0; i < n; ++i) {
        const auto result = table.Get(keys[static_cast<size_t>(i)],
            static_cast<uint64_t>(n + 1));
        if (result.found) {
            ++hits;
            checksum += result.seq;
        }
    }
    const double get_seconds = Seconds(start);
    if (get_seconds <= 0.0 || hits != static_cast<uint64_t>(n) ||
        checksum != expected_checksum) {
        std::fprintf(stderr, "%s Get checksum invalid hits=%llu/%d checksum=%llu/%llu\n",
            lsm::MemTableTypeName(type), static_cast<unsigned long long>(hits), n,
            static_cast<unsigned long long>(checksum),
            static_cast<unsigned long long>(expected_checksum));
        return false;
    }

    // 完整正确性检查在吞吐计时之外，避免 value 比较污染 Get 性能。
    for (int i = 0; i < n; ++i) {
        const auto result = table.Get(keys[static_cast<size_t>(i)],
            static_cast<uint64_t>(n + 1));
        if (!result.found || result.type != lsm::ValueType::kValue ||
            result.value != expected_values[static_cast<size_t>(i)] ||
            result.seq != expected_seqs[static_cast<size_t>(i)]) {
            std::fprintf(stderr, "%s full Get validation failed at %d\n",
                lsm::MemTableTypeName(type), i);
            return false;
        }
    }
    out->insert_ops_per_sec = static_cast<double>(n) / insert_seconds;
    out->get_ops_per_sec = static_cast<double>(n) / get_seconds;
    out->memory_bytes = table.MemoryUsage();
    std::printf("[round] type=%s n=%d insert=%.0f ops/s get_plus_checksum=%.0f ops/s "
        "hits=%llu checksum=%llu memory=%zu full_validation=pass\n",
        lsm::MemTableTypeName(type), n, out->insert_ops_per_sec,
        out->get_ops_per_sec, static_cast<unsigned long long>(hits),
        static_cast<unsigned long long>(checksum), out->memory_bytes);
    return true;
}
static void Summary(const char* label, const std::vector<double>& values) {
    std::printf("[summary] type=%s n=%zu median=%.0f ops/s MAD=%.0f CV=%.2f%%\n",
        label, values.size(), Median(values), Mad(values), CvPct(values));
}

int main(int argc, char** argv) {
    const int n = argc > 1 ? std::atoi(argv[1]) : 20000;
    if (n < 100 || n > 1000000) {
        std::fprintf(stderr, "usage: %s [n:100..1000000]\n", argv[0]);
        return 2;
    }
    std::mt19937 rng(1);
    std::uniform_int_distribution<int> dist(0, n * 2);
    std::vector<std::string> keys(static_cast<size_t>(n));
    std::vector<std::string> values(static_cast<size_t>(n));
    std::unordered_map<std::string, int> latest_index;
    latest_index.reserve(static_cast<size_t>(n));
    for (int i = 0; i < n; ++i) {
        keys[static_cast<size_t>(i)] = std::to_string(dist(rng));
        values[static_cast<size_t>(i)] = "value-" + std::to_string(i);
        latest_index[keys[static_cast<size_t>(i)]] = i;
    }
    std::vector<std::string> expected_values(static_cast<size_t>(n));
    std::vector<uint64_t> expected_seqs(static_cast<size_t>(n));
    for (int i = 0; i < n; ++i) {
        const int latest = latest_index.at(keys[static_cast<size_t>(i)]);
        expected_values[static_cast<size_t>(i)] = values[static_cast<size_t>(latest)];
        expected_seqs[static_cast<size_t>(i)] = static_cast<uint64_t>(latest + 1);
    }

    constexpr int kRounds = 5;
    std::vector<double> skip_insert, skip_get, simd_insert, simd_get;
    std::printf("memtable comparison n=%d rounds=%d key_value_prebuilt=1 "
        "duplicate_latest_value_seq_verified=1 order=alternating\n", n, kRounds);
    for (int round = 0; round < kRounds; ++round) {
        Result skip, simd;
        const bool ok = (round & 1) == 0
            ? (Run(lsm::MemTableType::kSkipList, n, keys, values,
                   expected_values, expected_seqs, &skip) &&
               Run(lsm::MemTableType::kAppendOnlySimd, n, keys, values,
                   expected_values, expected_seqs, &simd))
            : (Run(lsm::MemTableType::kAppendOnlySimd, n, keys, values,
                   expected_values, expected_seqs, &simd) &&
               Run(lsm::MemTableType::kSkipList, n, keys, values,
                   expected_values, expected_seqs, &skip));
        if (!ok) return 1;
        skip_insert.push_back(skip.insert_ops_per_sec);
        skip_get.push_back(skip.get_ops_per_sec);
        simd_insert.push_back(simd.insert_ops_per_sec);
        simd_get.push_back(simd.get_ops_per_sec);
    }
    Summary("SkipList insert", skip_insert);
    Summary("SkipList get_plus_checksum", skip_get);
    Summary("AppendOnlySimd insert", simd_insert);
    Summary("AppendOnlySimd get_plus_checksum", simd_get);
    return 0;
}
