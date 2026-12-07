// lsm/merge_operator.h — Merge Operator 抽象基类
//
// 设计参考 RocksDB MergeOperator:
//   - FullMerge: 基础值 + operand 列表 → 最终值（读路径和 compaction 调用）
//   - PartialMerge: 合并两个 operand（compaction 时可选优化）
//
// 用法:
//   class CounterMerge : public MergeOperator {
//       bool FullMerge(const MergeInput& in, std::string* out) const override {
//           uint64_t sum = in.has_base ? DecodeCounter(in.base_value) : 0;
//           for (const auto& op : in.operands) sum += DecodeCounter(op);
//           EncodeCounter(sum, out);
//           return true;
//       }
//   };
//   db->SetMergeOperator("counter", std::make_shared<CounterMerge>());
//   db->Merge("key", EncodeCounter(1));  // 累加 1

#pragma once

#include "lsm/status.h"
#include <memory>
#include <string>
#include <vector>

namespace lsm {

    // MergeOperator: 用户自定义的 merge 语义接口。
    // 线程安全: 实现必须是只读的（无可变状态），可在多线程并发调用。
    class MergeOperator {
    public:
        virtual ~MergeOperator() = default;

        // FullMerge: 给定基础值（可选）和 operand 列表，计算最终值。
        //   in.base_value: 基础值（来自最近的 Put），in.has_base=false 表示无基础值。
        //   in.operands: merge operand 列表，按时间顺序排列（front() 最早）。
        //   out: 输出最终值。
        // 返回 true 表示合并成功，false 表示合并失败（返回 IOError 给调用方）。
        struct MergeInput {
            bool        has_base = false;
            std::string base_value;
            std::vector<std::string> operands;
        };
        virtual bool FullMerge(const MergeInput& in, std::string* out) const = 0;

        // PartialMerge（可选）: 合并两个 operand 为一个。
        //   默认实现返回 false（不支持部分合并，compaction 时全部留给 FullMerge）。
        //   支持时可以减少 SST 中的 operand 数量，提高读路径效率。
        virtual bool PartialMerge(const std::string& left,
            const std::string& right, std::string* out) const {
            (void)left; (void)right; (void)out;
            return false;
        }

        // 名称（用于标识和调试）
        virtual const char* Name() const = 0;
    };

    // StringAppendOperator: 简单的字符串拼接 merge 操作符。
    //   Merge("k", "a") → Merge("k", "b") → Get("k") = "ab"
    class StringAppendOperator : public MergeOperator {
    public:
        bool FullMerge(const MergeInput& in, std::string* out) const override {
            if (in.has_base) *out = in.base_value;
            else out->clear();
            for (const auto& op : in.operands) out->append(op);
            return true;
        }
        bool PartialMerge(const std::string& left,
            const std::string& right, std::string* out) const override {
            *out = left + right;
            return true;
        }
        const char* Name() const override { return "StringAppendOperator"; }
    };

} // namespace lsm
