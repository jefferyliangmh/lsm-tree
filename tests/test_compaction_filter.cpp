// ============================================================================
// 文件: tests/test_compaction_filter.cpp
// 模块: Compaction Filter 专项验证
// 职责: 验证 compaction 归并时对最新版本 key 的丢弃/保留裁决（TTL 过期等场景）。
// ============================================================================
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <memory>
#include <string>

#include "lsm/compaction_filter.h"
#include "lsm/db.h"
#include "lsm/options.h"

namespace fs = std::filesystem;

static int g_failures = 0;
#define CHECK(c, what) do { \
    if (c) std::printf("[  OK  ] %s\n", what); \
    else { std::printf("[ FAIL ] %s\n", what); ++g_failures; } \
    std::fflush(stdout); \
} while (0)

// 丢弃以 "drop_" 前缀的 key。
struct DropPrefixFilter : public lsm::CompactionFilter {
    bool Filter(int, const lsm::Slice& key, const lsm::Slice&) const override {
        std::string k(key.data(), key.size());
        return k.size() >= 5 && k.compare(0, 5, "drop_") == 0;
    }
    const char* Name() const override { return "drop-prefix"; }
};

// TTL 过滤器：value 编码为 "<timestamp_ms>:<data>"，超过 ttl_ms 的丢弃。
struct TtlFilter : public lsm::CompactionFilter {
    uint64_t ttl_ms = 0;
    uint64_t now_ms = 0;
    bool Filter(int, const lsm::Slice&, const lsm::Slice& value) const override {
        std::string v(value.data(), value.size());
        const size_t pos = v.find(':');
        if (pos == std::string::npos) return false;
        const uint64_t ts = std::strtoull(v.substr(0, pos).c_str(), nullptr, 10);
        return now_ms - ts > ttl_ms;
    }
    const char* Name() const override { return "ttl"; }
};

int main() {
    try {
    const fs::path root = fs::temp_directory_path() / "lsm_compaction_filter_test";
    std::error_code ec;
    fs::remove_all(root, ec);
    fs::create_directories(root, ec);

    // 测试 1：DropPrefixFilter——compaction 后 drop_ 前缀的 key 被丢弃。
    {
        lsm::Options opt;
        opt.db_path = (root / "db1").string();
        opt.compaction_filter = std::make_shared<DropPrefixFilter>();
        opt.level0_trigger = 1;
        lsm::DB db(opt);
        CHECK(db.Put("keep_1", "v").ok(), "写 keep_1");
        CHECK(db.Put("drop_1", "v").ok(), "写 drop_1");
        CHECK(db.Put("keep_2", "v").ok(), "写 keep_2");
        CHECK(db.Flush().ok(), "flush");
        CHECK(db.Compact().ok(), "compact");
        std::string v;
        CHECK(db.Get("keep_1", &v).ok(), "keep_1 保留");
        CHECK(db.Get("keep_2", &v).ok(), "keep_2 保留");
        CHECK(db.Get("drop_1", &v).IsNotFound(), "drop_1 被过滤丢弃");
    }

    // 测试 2：TTL——过期 value 在 compaction 时被丢弃，未过期的保留。
    {
        lsm::Options opt;
        opt.db_path = (root / "db2").string();
        auto ttl = std::make_shared<TtlFilter>();
        ttl->ttl_ms = 1000;
        ttl->now_ms = 2000;
        opt.compaction_filter = ttl;
        opt.level0_trigger = 1;
        lsm::DB db(opt);
        CHECK(db.Put("fresh", "1500:fresh").ok(), "写 fresh（未过期）");
        CHECK(db.Put("stale", "500:stale").ok(), "写 stale（已过期）");
        CHECK(db.Flush().ok(), "flush");
        CHECK(db.Compact().ok(), "compact");
        std::string v;
        CHECK(db.Get("fresh", &v).ok() && v == "1500:fresh", "fresh 保留");
        CHECK(db.Get("stale", &v).IsNotFound(), "stale 过期被丢弃");
    }

    fs::remove_all(root, ec);
    if (g_failures) {
        std::printf("\n[FAIL] %d check(s) failed\n", g_failures);
        return 1;
    }
    std::printf("\n[PASS] compaction filter tests\n");
    return 0;
    } catch (const std::exception& e) {
        std::printf("EXCEPTION: %s\n", e.what());
        return 2;
    } catch (...) {
        std::printf("UNKNOWN EXCEPTION\n");
        return 3;
    }
}
