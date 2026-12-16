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
#include <vector>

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
// 同时实现 PartialMerge（两个 operand 合成一个），并统计调用次数。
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
        // String literals must select the C-string overload without ambiguity.
        const lsm::Slice literal_slice("b");
        CHECK(literal_slice.size() == 1 && literal_slice[0] == 'b',
            "Slice constructs from string literal");
        const lsm::Slice null_c_string(static_cast<const char*>(nullptr));
        CHECK(null_c_string.empty() && null_c_string.data() == nullptr,
            "Slice treats null C string as empty");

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
            opt.level0_trigger = 2;      // 两个 L0 文件触发显式归并
            opt.max_levels = 2;          // L1 即 bottommost，PartialMerge 仅在该路径可安全触发
            opt.bg_interval_ms = 60000;   // 延迟后台轮询，避免抢先完成断言目标
            opt.max_levels = 2;         // L1 即 bottommost，PartialMerge 仅在该路径可安全触发
            opt.memtable_entries = 100;
            lsm::DB db(opt);
            auto op2 = std::make_shared<CounterMergeOperator>();
            db.SetMergeOperator(op2);
            CHECK(db.Put("k", "10").ok(), "Put 10");
            CHECK(db.Merge("k", "5").ok(), "Merge 5");
            CHECK(db.Flush().ok(), "base + first Merge operand 刷入 SST");
            CHECK(db.Merge("k", "3").ok(), "Merge 3");
            std::string v;
            CHECK(db.Get("k", &v).ok() && v == "18", "Put+Merge+Merge = 18");
            // 两个 L0 SST 分别保存 operand；bottommost compaction 必须实际执行 PartialMerge。
            CHECK(db.Flush().ok(), "second Merge operand 刷入独立 SST");
            CHECK(db.Compact().ok(), "显式 Compact 成功");
            std::string levels;
            CHECK(db.GetProperty("lsm.level-files", &levels).ok(),
                "读取 compaction 后层级文件布局");
            size_t l0 = 999, l1 = 0;
            const int parsed = std::sscanf(levels.c_str(), "L0=%zu\nL1=%zu", &l0, &l1);
            CHECK(parsed == 2 && l0 == 0 && l1 >= 1,
                "两个 L0 SST 已实际 compact 到 L1");
            CHECK(db.Get("k", &v).ok() && v == "18",
                "compaction 后 Put+Merge+Merge 结果保持正确");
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

        // 测试 4：点查边界与内存分配异常。
        {
            lsm::Options opt;
            opt.db_path = (root / "db4").string();
            lsm::DB db(opt);
            CHECK(db.Put("a", "one").ok(), "点查异常测试写 a");
            CHECK(db.Put("b", "two").ok(), "点查异常测试写 b");

            CHECK(db.Get("a", nullptr).code() == lsm::Code::kInvalidArgument,
                "Get 命中键时拒绝空输出指针");
            CHECK(db.Get("missing", nullptr).code() == lsm::Code::kInvalidArgument,
                "Get 未命中键时同样拒绝空输出指针");

            std::string value = "stale";
            lsm::DB::FailNextPointReadForTesting();
            const lsm::Status failed_get = db.Get("a", &value);
            CHECK(failed_get.code() == lsm::Code::kIOError && value.empty(),
                "Get 将点查 bad_alloc 转换为 IOError 并清空输出");

            const std::vector<std::string> keys = { "b", "a" };
            lsm::DB::FailNextPointReadForTesting();
            const auto multi = db.MultiGet(keys);
            CHECK(multi.size() == 2 &&
                  multi[1].first.code() == lsm::Code::kIOError &&
                  multi[1].second.empty(),
                "MultiGet 将单键 bad_alloc 映射到对应结果");
            CHECK(multi.size() == 2 && multi[0].first.ok() &&
                  multi[0].second == "two",
                "MultiGet 单键失败不影响批内其他键");
            CHECK(db.Get("a", &value).ok() && value == "one",
                "Get/MultiGet 异常后 SuperVersion 引用仍正确释放");

            lsm::DBIterator::FailNextAdvanceForTesting();
            auto constructor_error = db.NewIterator();
            CHECK(constructor_error && !constructor_error->Valid() &&
                  constructor_error->status().code() == lsm::Code::kIOError,
                "迭代器构造期间分配异常通过 status 报告");
            auto iterator = db.NewIterator();
            CHECK(iterator && iterator->Valid(),
                "迭代器构造异常后 SuperVersion 引用已正确释放");
            lsm::DBIterator::FailNextAdvanceForTesting();
            iterator->Next();
            CHECK(!iterator->Valid() &&
                  iterator->status().code() == lsm::Code::kIOError,
                "Next 分配异常通过 status 报告而不逃逸");
            auto seek_iterator = db.NewIterator();
            CHECK(seek_iterator && seek_iterator->Valid(),
                "Next 异常不影响创建新的迭代器");
            lsm::DBIterator::FailNextAdvanceForTesting();
            seek_iterator->Seek(lsm::Slice("b"));
            CHECK(!seek_iterator->Valid() &&
                  seek_iterator->status().code() == lsm::Code::kIOError,
                "Seek 分配异常通过 status 报告而不逃逸");
            seek_iterator->Seek(lsm::Slice());
            CHECK(!seek_iterator->Valid() &&
                  seek_iterator->status().code() == lsm::Code::kIOError,
                "迭代器首个错误保持粘滞，后续 Seek 不会错误恢复");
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
