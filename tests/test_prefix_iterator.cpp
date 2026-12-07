// ============================================================================
// 文件: tests/test_prefix_iterator.cpp
// 模块: 前缀迭代器专项验证
// 职责: 验证 NewPrefixIterator 只遍历前缀内的 key，越过前缀自动停止。
// ============================================================================
#include <cstdio>
#include <filesystem>
#include <string>
#include <vector>

#include "lsm/db.h"
#include "lsm/options.h"

namespace fs = std::filesystem;

static int g_failures = 0;
#define CHECK(c, what) do { \
    if (c) std::printf("[  OK  ] %s\n", what); \
    else { std::printf("[ FAIL ] %s\n", what); ++g_failures; } \
    std::fflush(stdout); \
} while (0)

int main() {
    try {
        const fs::path root = fs::temp_directory_path() / "lsm_prefix_iterator_test";
        std::error_code ec;
        fs::remove_all(root, ec);
        fs::create_directories(root, ec);

        lsm::Options opt;
        opt.db_path = (root / "db").string();
        lsm::DB db(opt);

        // 两个前缀的 key，前缀 "user_1_" 有 3 个，前缀 "user_2_" 有 2 个。
        CHECK(db.Put("user_1_a", "v1a").ok(), "写 user_1_a");
        CHECK(db.Put("user_1_b", "v1b").ok(), "写 user_1_b");
        CHECK(db.Put("user_1_c", "v1c").ok(), "写 user_1_c");
        CHECK(db.Put("user_2_a", "v2a").ok(), "写 user_2_a");
        CHECK(db.Put("user_2_b", "v2b").ok(), "写 user_2_b");

        // 前缀迭代器：只遍历 "user_1_" 前缀。
        auto it = db.NewPrefixIterator("user_1_");
        it->Seek(std::string("user_1_"));
        std::vector<std::string> keys;
        while (it->Valid()) {
            keys.push_back(std::string(it->Key().data(), it->Key().size()));
            it->Next();
        }
        CHECK(it->status().ok(), "迭代无错误");
        CHECK(keys.size() == 3, "前缀内恰好 3 个 key");
        if (keys.size() == 3) {
            CHECK(keys[0] == "user_1_a" && keys[1] == "user_1_b" && keys[2] == "user_1_c",
                "key 升序且未越界到 user_2_");
        }

        // 前缀迭代器 Seek 越过前缀：直接 Valid=false。
        auto it2 = db.NewPrefixIterator("user_1_");
        it2->Seek(std::string("user_2_"));
        CHECK(!it2->Valid(), "Seek 越界前缀后 Valid=false");

        fs::remove_all(root, ec);
        if (g_failures) {
            std::printf("\n[FAIL] %d check(s) failed\n", g_failures);
            return 1;
        }
        std::printf("\n[PASS] prefix iterator tests\n");
        return 0;
    } catch (const std::exception& e) {
        std::printf("EXCEPTION: %s\n", e.what());
        return 2;
    }
}
