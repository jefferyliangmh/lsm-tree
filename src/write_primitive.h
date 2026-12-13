// ============================================================================
// 文件: src/write_primitive.h
// 模块: 写原语（内部，非公共 API）
// 职责: 把「一条写操作 → memtable 数据区 + meta 区联动」收敛为唯一实现，
//   供 WriteInternal 快/慢路径与 WAL 恢复路径共用。
//
// 设计要点（为什么必须收敛）:
//   range tombstone 与 merge operand 存储在 memtable 的 meta 区（不进 internal
//   key 数据序列），写路径必须「手动协调数据区 + meta 区」。历史上该联动逻辑
//   在 WriteInternal 快路径 / 慢路径 / WAL 恢复三处复制粘贴，未来重构极易
//   不同步。此处是唯一实现，消除重复。
//
// 不变量（规范，本原语是唯一执行点）:
//   operand 生命周期不变量：Put（kValue）与 Delete（kDeletion）都是完整覆盖 /
//   删除，必须清除该 key 在 memtable 内的旧 merge operand；SST 内的旧 operand
//   由读路径 min_seq 过滤 + compaction 联动丢弃兜底（跨 memtable 无法在此清除）。
//   Merge（kMerge）与 RangeDelete（kRangeDeletion）只写 meta 区（不进数据序列）。
// ============================================================================
#pragma once
#include "lsm/internal_key.h"
#include "lsm/memtable.h"
#include "lsm/write_batch.h"

namespace lsm {

    namespace detail {

        // 写原语：应用一条写操作到 memtable，维护数据区 + meta 区联动。
        inline void ApplyWrite(MemTable* mem, RecordType type, const std::string& key,
            const std::string& value, uint64_t seq,
            bool preserve_snapshot_merge_operands = false) {
            switch (type) {
            case RecordType::kRangeDeletion:
                mem->AddRangeTombstone(key, value, seq);
                break;
            case RecordType::kMerge:
                mem->AddMergeOperand(key, value, seq);
                break;
            case RecordType::kDeletion:
                // With a live snapshot, an older operand may be part of that
                // snapshot's value. Keep it; the seq filter and compaction will
                // discard it when it is no longer visible to any snapshot.
                if (!preserve_snapshot_merge_operands)
                    mem->ClearMergeOperands(key);
                mem->Add(seq, key, value, ValueType::kDeletion);
                break;
            default:  // RecordType::kValue（Put）
                if (!preserve_snapshot_merge_operands)
                    mem->ClearMergeOperands(key);
                mem->Add(seq, key, value, ValueType::kValue);
                break;
            }
        }

    } // namespace detail
} // namespace lsm
