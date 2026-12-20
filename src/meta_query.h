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
#include "lsm/internal_key.h"
#include "lsm/meta_block.h"
#include "lsm/slice.h"
#include "lsm/version_set.h"

namespace lsm {

    struct SuperVersion;

    namespace detail {

        // 该 SST 的有效 user-key 覆盖 = 数据区间 ∪ meta 区间。
        // 没有任何边界时返回 false（调用方必须保守处理，不能当成空覆盖）。
        inline bool FileUserSpan(const Version::FileMeta& f,
            Slice* smallest, Slice* largest) {
            const bool has_data =
                f.smallest_ikey.size() >= 8 && f.largest_ikey.size() >= 8;
            bool have = false;
            if (has_data) {
                *smallest = UserKeyOf(Slice(f.smallest_ikey));
                *largest = UserKeyOf(Slice(f.largest_ikey));
                have = true;
            }
            if (!f.meta_smallest_user.empty()) {
                const Slice ms(f.meta_smallest_user);
                if (!have || CompareUserKeys(ms, *smallest) < 0) *smallest = ms;
                if (!have) *largest = ms;
                have = true;
            }
            if (!f.meta_largest_user.empty()) {
                const Slice ml(f.meta_largest_user);
                if (!have || CompareUserKeys(ml, *largest) > 0) *largest = ml;
                if (!have) *smallest = ml;
                have = true;
            }
            return have;
        }

        // 该 SST 的 meta 是否可能影响 user key。
        // 有效覆盖 = 数据 user-key 区间 ∪ meta 区间（空 meta 区间退化为数据区间，
        // 兼容 flush 旧产物把 tombstone 端点写进 smallest/largest 的文件）。
        // key 落在区间外则本文件的 range tombstone / merge operand 都不可能命中：
        // tombstone 端点已被记入区间，半开上界 key==end 仍保留一次检查（不漏）。
        // 区间信息缺失时保守返回 true，宁多查不可漏查。
        inline bool MetaFileMayAffectUserKey(const Version::FileMeta& f,
            const Slice& key) {
            Slice smallest;
            Slice largest;
            if (!FileUserSpan(f, &smallest, &largest)) return true;
            if (CompareUserKeys(key, smallest) < 0) return false;
            if (CompareUserKeys(key, largest) > 0) return false;
            return true;
        }

        // 发布视图上的 SST meta 并集：区间外（或根本没有这类文件）可整段跳过。
        // bounded=false 时不能按 key 拒绝。key==largest 不跳过（半开端点）。
        inline bool SkipSstMetaSpan(bool bounded, const std::vector<const Version::FileMeta*>& files,
            const std::string& smallest, const std::string& largest, const Slice& key) {
            if (!bounded) return false;
            if (files.empty()) return true;
            if (CompareUserKeys(key, Slice(smallest)) < 0) return true;
            if (CompareUserKeys(key, Slice(largest)) > 0) return true;
            return false;
        }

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
            if (sv->version && !SkipSstMetaSpan(sv->sst_rt_bounded, sv->sst_rt_files,
                    sv->sst_rt_smallest, sv->sst_rt_largest, key)) {
                for (const Version::FileMeta* f : sv->sst_rt_files) {
                    if (f && f->has_meta && f->reader &&
                        MetaFileMayAffectUserKey(*f, key))
                        max_seq = std::max(max_seq,
                            f->reader->MetaIsCoveredByRangeTombstone(key, snap));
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

            // 层/文件顺序并不能保证时间先后。先保留 seq，待所有
            // 来源遍历完后，再按全局从旧到新排序。
            std::vector<MergeOperand> operands;
            if (sv->version && !SkipSstMetaSpan(sv->sst_mo_bounded, sv->sst_mo_files,
                    sv->sst_mo_smallest, sv->sst_mo_largest, key)) {
                for (const Version::FileMeta* file : sv->sst_mo_files) {
                    if (file && file->has_meta && file->reader &&
                        MetaFileMayAffectUserKey(*file, key))
                        file->reader->MetaCollectMergeOperands(
                            key, snap, min_seq, &operands);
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

            // 旧版本在 compaction 切分数据输出时，可能把相同的 meta 记录
            // 复制到多个输出 SST。每次逻辑写入的 sequence 全局唯一，
            // 因此同一 key 下 sequence 相等的记录只是物理重复，
            // 并非不同的 Merge 调用。升级后打开旧数据库时，
            // 在此将其合并去重。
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
