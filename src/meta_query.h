// ============================================================================
// 文件: src/meta_query.h
// 模块: meta 区查询原语（内部，非公共 API）
// 职责: 把「遍历 SuperVersion 的 meta 区（mutable → immutable → SST meta block）」
//   的两类查询收敛为唯一实现，供读路径（Get/迭代器）与 compaction 共用。
//
// 设计要点（为什么必须收敛）:
//   - range tombstone 与 merge operand 存储在 meta 区（不进 internal key 数据序列），
//     读路径与 compaction 必须「手动协调数据区 + meta 区」。历史上该协调逻辑
//     分散在多处、重复实现，导致「遮蔽/operand 生命周期/迭代器漏 key」等
//     正确性 bug。此处是唯一实现，消除重复。
//   - 两条不变量（规范）：
//       ① 遮蔽不变量：key 的可见记录 seq 必须 > 覆盖它的 range tombstone seq。
//       ② operand 生命周期不变量：operand（seq O）只在 O > max(可见记录 seq,
//          range tombstone seq) 时才参与合并。
//   - Merge operand 必须按全局 sequence 升序收集；文件号/层级顺序只代表
//     物理布局，不保证跨文件的写入先后，不能用遍历顺序代替 sequence。
// ============================================================================
#pragma once
#include <algorithm>
#include <string>
#include <vector>
#include "lsm/slice.h"
#include "lsm/meta_block.h"

namespace lsm {

    struct SuperVersion;

    namespace detail {

        // 返回覆盖 key 的最大 range tombstone seq（0 = 无覆盖）。
        // 遍历 mutable → immutable → 各层 SST 的 meta block，取最大 seq。
        // 与 operand 收集共用同一遍历，保证两者对「哪些 meta 可见」口径一致。
        inline uint64_t MetaRangeTombstoneSeq(const SuperVersion* sv,
            const Slice& key, uint64_t snap) {
            // 快路径：SST 无 meta 且 memtable 无 meta 时直接返回（避免遍历各层）。
            const bool sst_has_meta = sv->meta_range_tombstone_count.load(
                std::memory_order_acquire) != 0;
            bool mem_has_tombstones = false;
            if (sv->mutable_mem && sv->mutable_mem->HasRangeTombstones())
                mem_has_tombstones = true;
            for (const auto& imm : sv->immutable_mems)
                if (imm && imm->HasRangeTombstones()) { mem_has_tombstones = true; break; }
            if (!sst_has_meta && !mem_has_tombstones) return 0;
            uint64_t max_seq = 0;
            if (sv->mutable_mem)
                max_seq = std::max(max_seq,
                    sv->mutable_mem->MetaIsCoveredByRangeTombstone(key, snap));
            for (const auto& imm : sv->immutable_mems)
                if (imm)
                    max_seq = std::max(max_seq,
                        imm->MetaIsCoveredByRangeTombstone(key, snap));
            if (sv->version) {
                for (const auto& level_files : sv->version->levels) {
                    for (const auto& f : level_files) {
                        if (f.has_meta && f.reader)
                            max_seq = std::max(max_seq,
                                f.reader->MetaIsCoveredByRangeTombstone(key, snap));
                    }
                }
            }
            return max_seq;
        }

        // 收集 key 的 min_seq < seq <= snap 的 merge operand（旧 → 新）。
        // 返回 true 表示有 operand（out 已填充）。
        inline bool MetaCollectOperands(const SuperVersion* sv, const Slice& key,
            uint64_t snap, uint64_t min_seq, std::vector<std::string>* out) {
            const bool sst_has_meta = sv->meta_merge_operand_count.load(
                std::memory_order_acquire) != 0;
            bool mem_has_operands = false;
            if (sv->mutable_mem && sv->mutable_mem->HasMergeOperands())
                mem_has_operands = true;
            for (const auto& imm : sv->immutable_mems)
                if (imm && imm->HasMergeOperands()) { mem_has_operands = true; break; }
            if (!sst_has_meta && !mem_has_operands) return false;

            // Layer/file order is not a chronology guarantee. Keep seq until all
            // sources are visited, then sort globally oldest-to-newest.
            std::vector<MergeOperand> operands;
            if (sv->version) {
                for (const auto& level_files : sv->version->levels) {
                    for (const auto& file : level_files) {
                        if (file.has_meta && file.reader)
                            file.reader->MetaCollectMergeOperands(key, snap, min_seq, &operands);
                    }
                }
            }
            for (const auto& imm : sv->immutable_mems) {
                if (imm)
                    imm->MetaCollectMergeOperands(key, snap, min_seq, &operands);
            }
            if (sv->mutable_mem)
                sv->mutable_mem->MetaCollectMergeOperands(key, snap, min_seq, &operands);

            if (operands.empty()) return false;
            std::sort(operands.begin(), operands.end(),
                [](const MergeOperand& a, const MergeOperand& b) {
                    return a.seq < b.seq;
                });

            // Older versions could copy the same meta records to multiple
            // output SSTs when compaction split its data output. Sequence numbers
            // are globally unique per logical write, so equal-sequence records
            // for this key are physical duplicates, not distinct Merge calls.
            // Collapse them while opening legacy databases after the upgrade.
            bool found = false;
            uint64_t previous_seq = 0;
            for (const auto& operand : operands) {
                if (found && operand.seq == previous_seq) continue;
                out->push_back(operand.operand);
                previous_seq = operand.seq;
                found = true;
            }
            return found;
        }

    } // namespace detail
} // namespace lsm
