// ============================================================================
// 文件: include/lsm/version.h
// 模块: SuperVersion 读视图与生命周期管理（VersionManager）
// 职责: 把 memtable / immutable 列表 / 磁盘 Version 组合成一个读视图
//   （SuperVersion），提供加锁获取 + 引用计数 + 延迟释放，让读路径在
//   拿到视图后完全无锁地访问三层数据。
//
// 设计要点:
//   - GetReadView 无全局锁：hazard 只盖住「load 指针 → Ref」的窗口，
//     之后引用计数保活，读路径不再碰 VersionManager 的锁。
//   - Install 换入新视图后旧视图进 pending_free_，等引用归零且无 hazard
//     指向才真正 delete。先看计数再看 hazard 会提前 delete，写路径会
//     因为堆损坏间歇卡死（见 util/rcu.h）。
//   - 版本号 seq_cst 发布，读者 seq_cst 读，用于快照/一致性判断。
// 性能相关: 读路径获取视图是几次原子操作，不再与 flush/compaction 的
//   Install 抢同一把互斥锁。
// 注意事项: 读者用完必须 Unref，否则视图泄漏；Unref 返回 true 表示最后一个
//   引用已释放（对象交由 PurgeObsolete 回收，调用方不得再访问，也不得自行 delete）。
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
        // 功能: 增加引用。
        // acq_rel：与 Unref 的 acq_rel 配对，也让「Ref 发生在清 hazard 之前」
        // 对 PurgeObsolete 的计数读取可见（无锁 GetReadView 的交接，见 rcu.h）。
        // 视图内容的可见性另由 Install 的 seq_cst exchange 保证，不靠这一次 RMW。
        void Ref() const noexcept { refs.fetch_add(1, std::memory_order_acq_rel); }
        // 功能: 释放引用；返回 true 表示这是最后一个引用（归零）。
        // 原理: acq_rel 保证本线程此前的读操作先于归零完成，回收线程看到
        //   计数 0 时可安全 delete（与 PurgeObsolete 的 acquire 读配对）。
        //   归零后对象仍由 PurgeObsolete 删除，调用方不得 delete，也不得再访问。
        bool Unref() const noexcept {
            return refs.fetch_sub(1, std::memory_order_acq_rel) == 1;
        }
        // 功能: 读当前引用计数（供 RcuManager::PurgeObsolete 判断是否归零）。
        // acquire 读与 Unref 的 acq_rel 递减配对。
        int RefCount() const noexcept {
            return refs.load(std::memory_order_acquire);
        }

        // Meta 快路径: 所有 memtable + SST 中 range tombstone / merge operand 的总计数。
        // 0 = 无 meta 数据，读路径跳过 IsCoveredByRangeTombstone / TryMerge 检查。
        // 发布 SuperVersion 时计算（publish 前 release），读路径 acquire 读。
        std::atomic<size_t> meta_range_tombstone_count{ 0 };
        std::atomic<size_t> meta_merge_operand_count{ 0 };

        // 带 range tombstone / merge operand 的 SST（指向 version 内 FileMeta，
        // 发布后 Version 不可变，指针与本视图同寿命）。点查只查这几张表，
        // 而不是每一层的全部文件。
        // bounded=true 时 [smallest, largest] 是这些文件有效 user-key 覆盖的并集
        // （数据区间 ∪ meta 区间，与 MetaFileMayAffectUserKey 同一口径）；
        // key 落在并集外即可整段跳过。bounded=false 表示某个文件缺边界，
        // 不能按区间拒绝，但仍只查下面列出的文件。
        bool sst_rt_bounded = true;
        std::string sst_rt_smallest;
        std::string sst_rt_largest;
        std::vector<const Version::FileMeta*> sst_rt_files;
        bool sst_mo_bounded = true;
        std::string sst_mo_smallest;
        std::string sst_mo_largest;
        std::vector<const Version::FileMeta*> sst_mo_files;
    };

    // ============================================================================
    // VersionManager：RCU 风格的读视图管理（实现已提取到 util::RcuManager<T>，
    // 见 include/lsm/util/rcu.h）。类型别名保持原命名，调用方无需改动。
    // ============================================================================
    using VersionManager = util::RcuManager<SuperVersion>;

} // namespace lsm