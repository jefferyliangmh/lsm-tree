// ============================================================================
// 文件: tests/test_edge_cases.cpp
// 模块: 边界用例专项（补齐审计发现的测试遗漏）
// 职责: ① 自定义 MergeOperator（计数器累加）+ PartialMerge 方法；
//       ② DeleteRange 边界（begin >= end 拒绝）；
//       ③ 迭代器 Seek 回退到更小 key。
// ============================================================================
#include <cstdio>
#include <filesystem>
#include <memory>
#include <string>

#include "lsm/db.h"
#include "lsm/merge_operator.h"
#include "lsm/options.h"

namespace fs = std::filesystem;

static int g_failures = 0;
#define CHECK(c, what) do { \
    if (c) std::printf("[  OK  ] %s\n", what); \
    else { std::printf("[ FAIL ] %s\n", what); ++g_failures; } \
    std::fflush(stdout); \
} while (0)

// 计数器 MergeOperator：value 编码为十进制整数，Merge 累加 operand。
// 同时实现 PartialMerge（两个 operand 合成一个），验证其方法本身。
class CounterMergeOperator : public lsm::MergeOperator {
public:
    bool FullMerge(const MergeInput& in, std::string* out) const override {
        long long total = in.has_base ? std::stoll(in.base_value) : 0;
        for (const auto& op : in.operands) total += std::stoll(op);
        *out = std::to_string(total);
        return true;
    }
    bool PartialMerge(const std::string& left, const std::string& right,
        std::string* out) const override {
        *out = std::to_string(std::stoll(left) + std::stoll(right));
        return true;
    }
    const char* Name() const override { return "counter"; }
};

int main() {
    try {
        const fs::path root = fs::temp_directory_path() / "lsm_edge_cases_test";
        std::error_code ec;
        fs::remove_all(root, ec);
        fs::create_directories(root, ec);

        // 测试 1：自定义 MergeOperator 的 FullMerge + PartialMerge。
        {
            // PartialMerge 方法本身（直接调用）。
            CounterMergeOperator op;
            std::string merged;
            CHECK(op.PartialMerge("5", "3", &merged) && merged == "8",
                "PartialMerge(5,3)=8");
            // FullMerge 集成：Put 10 → Merge 5 → Merge 3，最终 18。
            lsm::Options opt;
            opt.db_path = (root / "db1").string();
            opt.level0_trigger = 2;
            opt.memtable_entries = 100;
            lsm::DB db(opt);
            db.SetMergeOperator(std::make_shared<CounterMergeOperator>());
            CHECK(db.Put("k", "10").ok(), "Put 10");
            CHECK(db.Merge("k", "5").ok(), "Merge 5");
            CHECK(db.Merge("k", "3").ok(), "Merge 3");
            std::string v;
            CHECK(db.Get("k", &v).ok() && v == "18", "Put+Merge+Merge = 18");
            // flush + compaction 后值仍正确（operand 持久化 + 归并传递）。
            db.Flush();
            db.Compact();
            CHECK(db.Get("k", &v).ok() && v == "18", "compaction 后仍 18");
        }

        // 测试 2：DeleteRange 边界（begin >= end 拒绝）。
        {
            lsm::Options opt;
            opt.db_path = (root / "db2").string();
            lsm::DB db(opt);
            auto st1 = db.DeleteRange("a", "a");   // 空区间
            auto st2 = db.DeleteRange("b", "a");   // 反序
            CHECK(st1.code() == lsm::Code::kInvalidArgument, "DeleteRange(begin==end) 拒绝");
            CHECK(st2.code() == lsm::Code::kInvalidArgument, "DeleteRange(begin>end) 拒绝");
        }

        // 测试 3：迭代器 Seek 回退到更小 key。
        {
            lsm::Options opt;
            opt.db_path = (root / "db3").string();
            lsm::DB db(opt);
            for (int i = 0; i < 10; ++i)
                CHECK(db.Put("key_" + std::to_string(i), "v" + std::to_string(i)).ok(),
                    "写 key_ 成功");
            auto it = db.NewIterator();
            it->Seek(std::string("key_5"));
            CHECK(it->Valid() &&
                std::string(it->Key().data(), it->Key().size()) == "key_5",
                "Seek 到 key_5");
            it->Seek(std::string("key_2"));   // 回退到更小 key
            CHECK(it->Valid() &&
                std::string(it->Key().data(), it->Key().size()) == "key_2",
                "Seek 回退到 key_2");
            it->Next();
            CHECK(it->Valid() &&
                std::string(it->Key().data(), it->Key().size()) == "key_3",
                "回退后 Next 到 key_3");
            it->SeekToFirst();
            CHECK(it->Valid() &&
                std::string(it->Key().data(), it->Key().size()) == "key_0",
                "SeekToFirst 到 key_0");
        }

        fs::remove_all(root, ec);
        if (g_failures) {
            std::printf("\n[FAIL] %d check(s) failed\n", g_failures);
            return 1;
        }
        std::printf("\n[PASS] edge cases tests\n");
        return 0;
    } catch (const std::exception& e) {
        std::printf("EXCEPTION: %s\n", e.what());
        return 2;
    }
}
