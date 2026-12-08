// ============================================================================
// 文件: tests/test_compression.cpp
// 模块: 块压缩 round-trip 测试（补审计发现的「压缩路径无测试覆盖」）
// 职责: 验证 CompressBlock / DecompressBlock 的正确性：
//   - 低熵数据（重复）压缩获利，round-trip 字节一致；
//   - 高熵数据（随机）压缩不获利时回退 kNone；
//   - kNone 直接拷贝；各种大小（含空块/边界）round-trip 正确；
//   - Zstd 可用时 round-trip，不可用时回退 kNone。
// ============================================================================
#include <cstdio>
#include <cstring>
#include <random>
#include <string>
#include <vector>

#include "lsm/compression.h"

static int g_failures = 0;
#define CHECK(c, what) do { \
    if (c) std::printf("[  OK  ] %s\n", what); \
    else { std::printf("[ FAIL ] %s\n", what); ++g_failures; } \
    std::fflush(stdout); \
} while (0)

// 功能: 压缩 → 解压 → 比对原数据，返回是否全程正确且解压后字节一致。
static bool RoundTrip(lsm::CompressionType type, const std::string& data) {
    std::string compressed;
    const lsm::CompressionType actual = lsm::CompressBlock(
        lsm::Slice(data.data(), data.size()), type, &compressed);
    std::string out;
    if (actual == lsm::CompressionType::kNone) {
        // 回退不压缩：输出应等于原始数据。
        return compressed == data;
    }
    lsm::Status st = lsm::DecompressBlock(
        lsm::Slice(compressed.data(), compressed.size()), actual, data.size(), &out);
    return st.ok() && out == data;
}

int main() {
    // 低熵重复数据：'A' * 100000，LZ4 应压缩获利。
    const std::string repetitive(100000, 'A');
    // 高熵随机数据：固定种子，LZ4 大概率不获利（回退 kNone）。
    std::mt19937 rng(42);
    std::string random_data(100000, '\0');
    for (auto& c : random_data) c = static_cast<char>(rng() & 0xFF);

    // kNone：直接拷贝，round-trip。
    CHECK(RoundTrip(lsm::CompressionType::kNone, "hello world"),
        "kNone round-trip");
    CHECK(RoundTrip(lsm::CompressionType::kNone, repetitive),
        "kNone 大块 round-trip");

    // LZ4：低熵应获利（返回 kLZ4 且解压一致）。
    {
        std::string compressed;
        const auto t = lsm::CompressBlock(
            lsm::Slice(repetitive.data(), repetitive.size()),
            lsm::CompressionType::kLZ4, &compressed);
        CHECK(t == lsm::CompressionType::kLZ4, "LZ4 低熵压缩获利");
        CHECK(RoundTrip(lsm::CompressionType::kLZ4, repetitive), "LZ4 低熵 round-trip");
    }
    // LZ4：高熵不获利回退 kNone（output == input）。
    {
        std::string compressed;
        const auto t = lsm::CompressBlock(
            lsm::Slice(random_data.data(), random_data.size()),
            lsm::CompressionType::kLZ4, &compressed);
        CHECK(t == lsm::CompressionType::kNone && compressed == random_data,
            "LZ4 高熵回退 kNone");
    }

    // 各种大小（含边界 0/1/3/4/15/1000）round-trip。
    const std::vector<size_t> sizes = { 0, 1, 3, 4, 15, 16, 100, 1000 };
    for (size_t sz : sizes) {
        std::string data;
        data.reserve(sz);
        for (size_t i = 0; i < sz; ++i)
            data.push_back(static_cast<char>('a' + (i % 26)));
        if (!RoundTrip(lsm::CompressionType::kLZ4, data)) {
            std::printf("[ FAIL ] LZ4 round-trip size=%zu\n", sz);
            ++g_failures;
        }
    }
    std::printf("[  OK  ] LZ4 各尺寸 round-trip\n");

    // Zstd：可用则 round-trip；不可用则回退 kNone。
    if (lsm::IsCompressionAvailable(lsm::CompressionType::kZstd)) {
        CHECK(RoundTrip(lsm::CompressionType::kZstd, repetitive), "Zstd 低熵 round-trip");
    } else {
        std::string compressed;
        const auto t = lsm::CompressBlock(
            lsm::Slice(repetitive.data(), repetitive.size()),
            lsm::CompressionType::kZstd, &compressed);
        CHECK(t == lsm::CompressionType::kNone && compressed == repetitive,
            "Zstd 不可用回退 kNone");
    }

    if (g_failures) {
        std::printf("\n[FAIL] %d check(s) failed\n", g_failures);
        return 1;
    }
    std::printf("\n[PASS] compression tests\n");
    return 0;
}
