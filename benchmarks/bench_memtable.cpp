// ============================================================================
// 文件: benchmarks/bench_memtable.cpp
// 模块: memtable 点查/插入微观基准
//
// 预生成键和值，将驱动层字符串构造移出计时区。重复键按最后一次写入的
// value 和 seq 双重校验，避免“命中但返回旧版本”被错误记为正确。
// ============================================================================
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <random>
#include <string>
#include <unordered_map>
#include <vector>
#include "lsm/memtable.h"

static double MsSince(std::chrono::steady_clock::time_point t0) {
    return std::chrono::duration<double, std::milli>(
        std::chrono::steady_clock::now() - t0).count();
}
static bool Run(lsm::MemTableType type, int n,
    const std::vector<std::string>& keys, const std::vector<std::string>& values,
    const std::vector<std::string>& expected_values,
    const std::vector<uint64_t>& expected_seqs) {
    lsm::MemTable table(type);
    auto t0 = std::chrono::steady_clock::now();
    for (int i = 0; i < n; ++i)
        table.Add(static_cast<uint64_t>(i + 1), keys[static_cast<size_t>(i)],
            values[static_cast<size_t>(i)], lsm::ValueType::kValue);
    const double insert_ms = MsSince(t0);
    int hits = 0, wrong = 0;
    t0 = std::chrono::steady_clock::now();
    for (int i = 0; i < n; ++i) {
        const auto r = table.Get(keys[static_cast<size_t>(i)], static_cast<uint64_t>(n + 1));
        if (!r.found) {
            ++wrong;
            continue;
        }
        ++hits;
        if (r.type != lsm::ValueType::kValue ||
            r.value != expected_values[static_cast<size_t>(i)] ||
            r.seq != expected_seqs[static_cast<size_t>(i)])
            ++wrong;
    }
    const double get_ms = MsSince(t0);
    if (insert_ms <= 0.0 || get_ms <= 0.0 || hits != n || wrong != 0) {
        std::fprintf(stderr, "%s invalid: insert_ms=%.6f get_ms=%.6f hits=%d/%d wrong=%d\n",
            lsm::MemTableTypeName(type), insert_ms, get_ms, hits, n, wrong);
        return false;
    }
    std::printf("%-18s n=%d insert=%.3f ms (%.0f ops/s) get=%.3f ms (%.0f ops/s) "
        "hits=%d wrong=%d mem=%zu\n",
        lsm::MemTableTypeName(type), n, insert_ms, n * 1000.0 / insert_ms,
        get_ms, n * 1000.0 / get_ms, hits, wrong, table.MemoryUsage());
    return true;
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
    std::unordered_map<std::string, int> latest;
    latest.reserve(static_cast<size_t>(n));
    for (int i = 0; i < n; ++i) {
        keys[static_cast<size_t>(i)] = std::to_string(dist(rng));
        values[static_cast<size_t>(i)] = "value-" + std::to_string(i);
        latest[keys[static_cast<size_t>(i)]] = i;
    }
    std::vector<std::string> expected_values(static_cast<size_t>(n));
    std::vector<uint64_t> expected_seqs(static_cast<size_t>(n));
    for (int i = 0; i < n; ++i) {
        const int last = latest.at(keys[static_cast<size_t>(i)]);
        expected_values[static_cast<size_t>(i)] = values[static_cast<size_t>(last)];
        expected_seqs[static_cast<size_t>(i)] = static_cast<uint64_t>(last + 1);
    }
    std::printf("memtable point lookup n=%d duplicate_latest_value_seq_verified=1\n", n);
    const bool skip = Run(lsm::MemTableType::kSkipList, n, keys, values,
        expected_values, expected_seqs);
    const bool simd = Run(lsm::MemTableType::kAppendOnlySimd, n, keys, values,
        expected_values, expected_seqs);
    return skip && simd ? 0 : 1;
}
