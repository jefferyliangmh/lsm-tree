// ============================================================================
// 文件: include/lsm/version.h
// 模块: SuperVersion 读视图与生命周期管理（VersionManager）
// 职责: 把 memtable / immutable 列表 / 磁盘 Version 组合成一个读视图
//   （SuperVersion），提供加锁获取 + 引用计数 + 延迟释放，让读路径在
//   拿到视图后完全无锁地访问三层数据。
//
// 设计要点:
//   - GetReadView 在同一临界区内完成「读 current_sv_ 指针 + Ref」，
//     杜绝 Install/PurgeObsolete 在两步之间释放对象（use-after-free）。
//   - Install 换入新视图后旧视图进 pending_free_，等引用归零才真正 delete，
//     仍在读的线程不受影响（RCU 风格的延迟回收）。
//   - 版本号原子发布（release），读者 acquire 读，用于快照/一致性判断。
// 性能相关: 读路径只在获取视图瞬间碰一次短互斥锁，之后全程无锁，是读吞吐核心。
// 注意事项: 读者用完必须 Unref，否则视图泄漏；Unref 返回 true 表示最后一个
//   引用已释放（对象交由 PurgeObsolete 回收，调用方不得再访问）。
//   析构前必须保证所有线程已停止访问 DB。
// ============================================================================
#pragma once
#include <atomic>
#include <memory>
#include <mutex>
#include <vector>
#include "lsm/memtable.h"
#include "lsm/sstable.h"
#include "lsm/version_set.h"
#include "lsm/util/rcu.h"

namespace lsm {

    // 一次读所需的三层数据组合视图；发布后内容不可变，靠引用计数管理生命周期。
    struct SuperVersion {
        std::shared_ptr<MemTable> mutable_mem;                 // 当前可写 memtable
        std::vector<std::shared_ptr<MemTable>> immutable_mems; // 待 flush 的只读 memtable（新→旧）
        std::shared_ptr<const Version> version;                // 磁盘 SST 层布局（不可变）

        // 引用计数（个）。owner（VersionManager）持 1 个，每个读者各持 1 个。
        mutable std::atomic<int> refs{ 0 };
        // 功能: 增加引用。relaxed 即可：调用方已通过 mu_ 临界区保证对象可见性。
        void Ref() const { refs.fetch_add(1, std::memory_order_relaxed); }
        // 功能: 释放引用；返回 true 表示这是最后一个引用（归零）。
        // 原理: acq_rel 保证本线程此前的读操作先于归零完成，回收线程看到
        //   计数 0 时可安全 delete（与 PurgeObsolete 的 acquire 读配对）。
        bool Unref() const {
            return refs.fetch_sub(1, std::memory_order_acq_rel) == 1;
        }
        // 功能: 读当前引用计数（供 RcuManager::PurgeObsolete 判断是否归零）。
        // acquire 读与 Unref 的 acq_rel 递减配对。
        int RefCount() const {
            return refs.load(std::memory_order_acquire);
        }

        // Meta 快路径: 所有 memtable + SST 中 range tombstone / merge operand 的总计数。
        // 0 = 无 meta 数据，读路径跳过 IsCoveredByRangeTombstone / TryMerge 检查。
        // 发布 SuperVersion 时计算（publish 前 release），读路径 acquire 读。
        std::atomic<size_t> meta_range_tombstone_count{ 0 };
        std::atomic<size_t> meta_merge_operand_count{ 0 };
    };

    // ============================================================================
    // VersionManager：RCU 风格的读视图管理（实现已提取到 util::RcuManager<T>，
    // 见 include/lsm/util/rcu.h）。类型别名保持原命名，调用方无需改动。
    // ============================================================================
    using VersionManager = util::RcuManager<SuperVersion>;

} // namespace lsm