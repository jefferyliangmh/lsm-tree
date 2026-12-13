// ============================================================================
// 文件: src/read_primitive.h
// 模块: 读原语（内部，非公共 API）
// 职责: 把「读一个 key 的可见值」的「遮蔽 + merge 合并」部分收敛为唯一实现，
//   供点查 Get / MultiGet / 迭代器 DBIterator 共用。
//
// 设计要点（为什么必须收敛）:
//   读语义由「数据区可见记录」与「meta 区 range tombstone / merge operand」
//   共同决定。历史上遮蔽判定与 operand 合并逻辑在 Get / MultiGet / 迭代器
//   三处重复实现，导致「DeleteRange 后 Put 被误删」「operand 生命周期错误」
//   「迭代器漏 key」等正确性 bug。此处是唯一实现，消除重复。
//
// 两条不变量（规范，本原语是唯一执行点）:
//   ① 遮蔽不变量：数据区可见记录的 seq 必须 > 覆盖它的 range tombstone seq，
//      否则该记录被 DeleteRange 遮蔽（视为删除）。
//   ② operand 生命周期不变量：merge operand（seq O）只在
//      O > max(可见记录 seq, range tombstone seq) 时才参与合并——
//      早于 base/删除/tombstone 的 operand 已被覆盖，不得并入。
// ============================================================================
#pragma once
#include <cassert>
#include <string>
#include <vector>
#include "lsm/internal_key.h"
#include "lsm/merge_operator.h"
#include "meta_query.h"

namespace lsm {

    struct SuperVersion;

    namespace detail {

        // 数据区可见记录（点查命中，或迭代器归并出的最新可见版本）。
        struct RecordHit {
            bool found = false;
            ValueType type = ValueType::kValue;
            uint64_t seq = 0;
            std::string value;
        };

        // 读原语的最终结果。
        struct ResolvedValue {
            bool found = false;
            std::string value;
            Status status;  // MergeOperator failure must reach Get/MultiGet/Iterator.
        };

        // 读原语：唯一实现「遮蔽不变量」+「operand 生命周期不变量」的地方。
        // 输入：数据区可见记录 hit + 覆盖 key 的最大 range tombstone seq。
        // 输出：最终可见值（含 merge 合并）。
        inline ResolvedValue ResolveWithMeta(const SuperVersion* sv,
            const MergeOperator* merge_op, const Slice& key, uint64_t snap,
            const RecordHit& hit, uint64_t tombstone_seq) {
            ResolvedValue out;
            bool found = hit.found;
            ValueType type = hit.type;
            uint64_t seq = hit.seq;
            std::string value = hit.value;

            // ① 遮蔽不变量：记录 seq <= tombstone seq → 被 DeleteRange 遮蔽。
            if (found && seq <= tombstone_seq) {
                found = false;
                type = ValueType::kDeletion;
            }
            // 不变量断言（仅调试构建）：可见记录 seq 必 > 覆盖它的 tombstone seq。
            assert(!found || seq > tombstone_seq);

            // 无可见记录（不存在，或被 range tombstone 遮蔽）：
            // 只收集 tombstone 之后的新 operand（早于它的已被删除）。
            if (!found) {
                std::vector<std::string> operands;
                if (merge_op && MetaCollectOperands(sv, key, snap, tombstone_seq, &operands)) {
                    MergeOperator::MergeInput in;
                    in.has_base = false;
                    in.operands = std::move(operands);
                    if (!merge_op->FullMerge(in, &out.value)) {
                        const char* name = merge_op->Name();
                        out.status = Status::IOError(std::string("MergeOperator::FullMerge failed: ") +
                            (name ? name : "<unnamed>"));
                        return out;
                    }
                    out.found = true;
                }
                return out;
            }

            // 墓碑：Delete 之后更晚的 Merge（seq > 墓碑 seq）才生效。
            if (type == ValueType::kDeletion) {
                std::vector<std::string> operands;
                if (merge_op && MetaCollectOperands(sv, key, snap, seq, &operands)) {
                    MergeOperator::MergeInput in;
                    in.has_base = false;
                    in.operands = std::move(operands);
                    if (!merge_op->FullMerge(in, &out.value)) {
                        const char* name = merge_op->Name();
                        out.status = Status::IOError(std::string("MergeOperator::FullMerge failed: ") +
                            (name ? name : "<unnamed>"));
                        return out;
                    }
                    out.found = true;
                }
                return out;
            }

            // ② operand 生命周期不变量：只收集 seq > 可见记录 seq 的 operand。
            out.value = std::move(value);
            std::vector<std::string> operands;
            if (merge_op && MetaCollectOperands(sv, key, snap, seq, &operands)) {
                MergeOperator::MergeInput in;
                in.has_base = true;
                in.base_value = out.value;
                in.operands = std::move(operands);
                if (!merge_op->FullMerge(in, &out.value)) {
                        const char* name = merge_op->Name();
                        out.status = Status::IOError(std::string("MergeOperator::FullMerge failed: ") +
                            (name ? name : "<unnamed>"));
                        return out;
                    }
                    out.found = true;
            }
            out.found = true;
            return out;
        }

    } // namespace detail
} // namespace lsm
