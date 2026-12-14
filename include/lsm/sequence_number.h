// ============================================================================
// 文件: include/lsm/sequence_number.h
// 模块: 全库统一序列号空间约束
// 职责: 定义 WAL、MemTable、SST internal key 与快照共享的序列号上限。
//
// 磁盘格式约束:
//   SST internal key 的 tag 为 (sequence << 8) | type，只能保存 56 位序列号。
//   kMaxSequenceNumber 作为无快照点查的探测哨兵，不可分配给用户写入；
//   合法写入序列号为 [1, kMaxAssignableSequenceNumber]。
//   所有 WAL 发号、恢复与 DB 元数据必须遵守同一上限，禁止先确认 64 位序号
//   再由 internal key 左移时静默丢弃高 8 位。
// ============================================================================
#pragma once

#include <cstdint>

namespace lsm {

inline constexpr uint64_t kMaxSequenceNumber =
    (uint64_t{1} << 56) - 1;  // Snapshot/Get 探测哨兵，不分配给写入
inline constexpr uint64_t kMaxAssignableSequenceNumber =
    kMaxSequenceNumber - 1;  // 最大可持久化写入序列号

} // namespace lsm
