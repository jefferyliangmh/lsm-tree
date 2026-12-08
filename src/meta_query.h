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
//   - 收集顺序统一为「旧 → 新」（SST 返回 seq 降序，reverse 后得旧→新；
//     memtable 按入队序即旧→新）。
// ============================================================================
#pragma once
#include <algorithm>
#include <string>
#include <vector>
#include "lsm/slice.h"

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
            bool mem_has_meta = false;
            if (sv->mutable_mem && sv->mutable_mem->HasMeta()) mem_has_meta = true;
            for (const auto& imm : sv->immutable_mems)
                if (imm && imm->HasMeta()) { mem_has_meta = true; break; }
            if (!sst_has_meta && !mem_has_meta) return 0;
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
            // 快路径：SST 无 meta 且 memtable 无 meta 时直接返回。
            const bool sst_has_meta = sv->meta_merge_operand_count.load(
                std::memory_order_acquire) != 0;
            bool mem_has_meta = false;
            if (sv->mutable_mem && sv->mutable_mem->HasMeta()) mem_has_meta = true;
            for (const auto& imm : sv->immutable_mems)
                if (imm && imm->HasMeta()) { mem_has_meta = true; break; }
            if (!sst_has_meta && !mem_has_meta) return false;
            const size_t before = out->size();
            // SST：从最底层向上（旧 → 新）；SST 返回 seq 降序，逐层 reverse 得旧→新。
            if (sv->version) {
                const auto& levels = sv->version->levels;
                for (int level = static_cast<int>(levels.size()) - 1; level >= 0; --level) {
                    std::vector<std::string> sst_ops;
                    if (level == 0) {
                        for (auto it = levels[level].rbegin(); it != levels[level].rend(); ++it) {
                            if (it->has_meta && it->reader)
                                it->reader->MetaCollectMergeOperands(key, snap, min_seq, &sst_ops);
                        }
                    }
                    else {
                        for (const auto& f : levels[level]) {
                            if (f.has_meta && f.reader)
                                f.reader->MetaCollectMergeOperands(key, snap, min_seq, &sst_ops);
                        }
                    }
                    std::reverse(sst_ops.begin(), sst_ops.end());
                    out->insert(out->end(), sst_ops.begin(), sst_ops.end());
                }
            }
            // immutable（旧 → 新）：immutable_mems 存储为新→旧，反向遍历得旧→新。
            for (auto it = sv->immutable_mems.rbegin();
                it != sv->immutable_mems.rend(); ++it) {
                if (*it) (*it)->MetaCollectMergeOperands(key, snap, min_seq, out);
            }
            // mutable（最新，最后追加）。
            if (sv->mutable_mem)
                sv->mutable_mem->MetaCollectMergeOperands(key, snap, min_seq, out);
            return out->size() > before;
        }

    } // namespace detail
} // namespace lsm
