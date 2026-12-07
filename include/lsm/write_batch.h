// ============================================================================
// 文件: include/lsm/write_batch.h
// 模块: 批量写入容器（P1-8）
// 职责: 把多条写入（Put/Delete/Merge/DeleteRange）攒成一个批次，交给 DB::Write 一次 WAL 组提交。
//
// 设计要点:
//   - 纯数据结构，不持 DB 引用、无锁；原子性与背压全部由 DB::Write 负责。
//   - 批内序列号在提交时连续分配，磁盘 WAL 与逐条 Append 完全一致，
//     恢复逻辑零改动。
// 性能相关: N 条记录摊薄一次锁获取/票号排队/批 I/O 的固定开销，
//           是批量写吞吐的核心；单条 Put/Delete 也统一包装成批走同一路径
//           （Merge/DeleteRange 同经此批，由 RecordType 区分）。
// 注意事项: 本容器非线程安全——同一 WriteBatch 对象不可多线程同时 Put；
//           不同线程各建各的批再并发 Write 是安全的。
// ============================================================================
#pragma once
#include <cstddef>
#include <string>
#include <vector>
#include "lsm/internal_key.h"

namespace lsm {

    // ============================================================================
    // WriteBatch：把多条 Put/Delete 合成一次 WAL 组提交。
    //
    // 单条 Put 的代价里，WAL 的锁获取、票号排队、批 I/O 是固定开销；
    // N 条合成一批后这些开销只付一次，序列号仍然逐条连续递增，
    // 因此磁盘上的 WAL 记录与逐条 Append 完全一致，恢复逻辑无需改动。
    //
    // 纯数据结构，不持有 DB 引用；DB::Write 负责原子性与背压。
    // ============================================================================
    // ============================================================================
    // RecordType：写记录类型（WAL v2 payload 的 type 字节 + WriteBatch::Entry）。
    //
    // 与 internal key 的 ValueType 分离：ValueType 只含 kDeletion/kValue（data
    // block 的 per-key 排序 tag），而 merge operand 与 range tombstone 通过独立
    // 的 meta block 存储（见 meta_block.h 的 MetaType），不进 internal key 序列。
    // 但 WAL 记录仍需区分这四种操作，恢复重放才能正确落到 data 序列或 meta 区。
    // 取值是磁盘格式（WAL v2 payload type 字节），禁止改动。
    // ============================================================================
    enum class RecordType : uint8_t {
        kDeletion      = 0,    // 单 key 删除墓碑
        kValue         = 1,    // 正常值
        kMerge         = 2,    // merge operand（进 meta block，不进 internal key 序列）
        kRangeDeletion = 3,    // range tombstone（进 meta block，不进 internal key 序列）
    };

    struct WriteBatch {
        // 单条待写记录。提交前不含序列号（seq 由 WAL 分配时才确定）。
        struct Entry {
            RecordType  type = RecordType::kValue;  // 见 RecordType（写入/删除/merge/range-delete）
            std::string key;                        // user key（原始字节，可为任意二进制）
            std::string value;                      // 值；Delete 时为空串
        };

        // 按加入顺序保存的记录列表。顺序即批内序列号的分配顺序。
        // 仅构建线程访问；提交后 DB 只读遍历。
        std::vector<Entry> entries;

        // 功能: 追加一条写入。参数: key/value 原始字节。仅构建线程调用。
        void Put(const std::string& key, const std::string& value) {
            entries.push_back({ RecordType::kValue, key, value });
        }

        // 功能: 追加一条删除（墓碑，value 为空）。仅构建线程调用。
        void Delete(const std::string& key) {
            entries.push_back({ RecordType::kDeletion, key, std::string{} });
        }

        void Clear() noexcept { entries.clear(); }                        // 清空以复用容器（保留 capacity）
        size_t Count() const noexcept { return entries.size(); }          // 记录条数
        bool Empty() const noexcept { return entries.empty(); }           // 是否空批（空批 Write 直接返回 OK）

        // 功能: 估算批的用户字节数（key+value 之和，字节；不含编码头部开销）。
        // 用途: 上层限批/统计。O(N) 只读遍历，可并发（无人在写时）。
        size_t ByteSize() const noexcept {
            size_t total = 0;
            // 逐条累加 key 与 value 长度；Delete 的 value 为空不计
            for (const auto& e : entries) total += e.key.size() + e.value.size();
            return total;
        }
    };

} // namespace lsm