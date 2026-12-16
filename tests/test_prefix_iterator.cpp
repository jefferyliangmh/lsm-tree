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

        // 回归（WR-D1 定位的产品缺陷）：库内存在排序小于前缀的异前缀键时，
        // SeekToFirst 必须跳过它们并遍历到前缀内的全部键，而不是直接空。
        // 覆盖 memtable 与 Flush/Compact 后的 SST 两条源路径。
        CHECK(db.Put("aaa-before", "v0").ok(), "写排序更小的异前缀键 aaa-before");
        for (int round = 0; round < 3; ++round) {
            if (round == 1) CHECK(db.Flush().ok(), "Flush 后重验 SeekToFirst");
            if (round == 2) CHECK(db.Compact().ok(), "Compact 后重验 SeekToFirst");
            auto it3 = db.NewPrefixIterator("user_1_");
            it3->SeekToFirst();
            std::vector<std::string> k3;
            while (it3->Valid()) {
                k3.push_back(std::string(it3->Key().data(), it3->Key().size()));
                it3->Next();
            }
            CHECK(it3->status().ok(), "SeekToFirst 迭代无错误");
            CHECK(k3.size() == 3, "存在更小异前缀键时 SeekToFirst 仍遍历前缀内 3 键");
            if (k3.size() == 3) {
                CHECK(k3[0] == "user_1_a" && k3[1] == "user_1_b" && k3[2] == "user_1_c",
                    "SeekToFirst 跳过更小异前缀键且升序无越界");
            }
        }
        // Seek 到前缀之前的键：同样应落在前缀首键，而非空迭代器。
        {
            auto it4 = db.NewPrefixIterator("user_1_");
            it4->Seek(std::string("aaa"));
            CHECK(it4->Valid() &&
                std::string(it4->Key().data(), it4->Key().size()) == "user_1_a",
                "Seek(前缀之前的键) 落在前缀首键");
        }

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
