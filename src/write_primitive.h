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
//   Put/Delete 通过数据记录的 seq 覆盖较早的 operand；旧 operand 保留在
//   MemTable 中直到该表随 SuperVersion 生命周期结束。普通隐式读者也会
//   固定 completed_seq，因此不能仅凭 SnapshotRegistry 判断 operand 是否可回收。
//   读路径按 base seq 过滤历史 operand，compaction 再按快照边界回收。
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
            const std::string& value, uint64_t seq) {
            switch (type) {
            case RecordType::kRangeDeletion:
                mem->AddRangeTombstone(key, value, seq);
                break;
            case RecordType::kMerge:
                mem->AddMergeOperand(key, value, seq);
                break;
            case RecordType::kDeletion:
                // Keep old meta immutable: implicit Get/MultiGet readers pin a
                // SuperVersion and completed watermark without registering a Snapshot.
                mem->Add(seq, key, value, ValueType::kDeletion);
                break;
            default:  // RecordType::kValue（Put）
                // The new base seq excludes older operands in the read path.
                // Reclaiming them here would race readers pinned to the old seq.
                mem->Add(seq, key, value, ValueType::kValue);
                break;
            }
        }

    } // namespace detail
} // namespace lsm
