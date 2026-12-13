// ============================================================================
// 文件: include/lsm/compaction_filter.h
// 模块: Compaction Filter 抽象接口（对标 RocksDB CompactionFilter，简化版）
// 职责: 让用户在 compaction 归并时对每个 user key 做丢弃/保留裁决，支持
//       TTL 过期、敏感数据到期清除、逻辑删除下沉等场景。
//
// 设计要点:
//   - 仅在「该 key 的最新版本」上调用（墓碑删除不调用，其丢弃由底层墓碑规则决定）。
//   - Filter 返回 true = 丢弃该 key/value（不写入 compaction 输出）。
//   - 实现必须无状态、线程安全（compaction 可多线程并发调用）。
//   - 保留判定发生在「快照/墓碑保留」之后：被活跃快照引用的旧版本不会被
//     Filter 触碰，只对最终写入输出的最新版本做裁决。
//   - 回调期间 compaction 持有快照/归并协调门；不得重入同一 DB 的
//     GetSnapshot、Flush、Compact 或写接口（会与当前 compaction 互相等待）。
//     只读 Get 不获取该门，可用于只读查询。
// ============================================================================
#pragma once
#include <string>
#include "lsm/slice.h"

namespace lsm {

    // CompactionFilter：用户自定义的 compaction 丢弃策略。
    class CompactionFilter {
    public:
        virtual ~CompactionFilter() = default;

        // 功能: 裁决某 key 的最新版本是否丢弃。
        // 参数: level 输出目标层级（从 L0 起）；key user key；value 当前最新值。
        // 返回: true = 丢弃（不写入输出）；false = 保留。
        // 线程安全: 必须无状态/只读，可多线程并发调用。
        // 回调约束: 不得重入同一 DB 的 GetSnapshot/Flush/Compact/写接口；
        // 这些操作与当前 compaction 的快照保护区互斥。只读 Get 可调用。
        virtual bool Filter(int level, const Slice& key, const Slice& value) const = 0;

        // 功能: 过滤器名称（诊断/日志用）。线程安全: 只读。
        virtual const char* Name() const = 0;
    };

} // namespace lsm
