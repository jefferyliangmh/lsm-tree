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

        // Meta 快路径: 所有 memtable + SST 中 range tombstone / merge operand 的总计数。
        // 0 = 无 meta 数据，读路径跳过 IsCoveredByRangeTombstone / TryMerge 检查。
        // 发布 SuperVersion 时计算（publish 前 release），读路径 acquire 读。
        std::atomic<size_t> meta_range_tombstone_count{ 0 };
        std::atomic<size_t> meta_merge_operand_count{ 0 };
    };

    // ============================================================================
    // VersionManager：受互斥锁保护的读视图获取与延迟释放
    //
    // current_sv_ 的读取和 Ref 必须在同一临界区中完成，避免 Install/PurgeObsolete
    // 在指针取得后、引用增加前释放对象。读者用完视图后调用 Unref。
    // ============================================================================
    class VersionManager {
    public:
        // 功能: 创建初始空视图并持有 owner 引用，版本号置 1。
        VersionManager();
        // 注意: 调用方必须保证所有线程已停止访问；释放当前视图与全部待回收视图。
        ~VersionManager();

        // 功能: 获取当前读视图并增加引用（读者用完必须 Unref）。
        // 原理: 「取指针 + Ref」在同一 mu_ 临界区内完成，防止与 Install/
        //   PurgeObsolete 竞争导致对象在两步之间被释放。
        // 返回: 已 Ref 的视图指针，之后可无锁读。线程安全: 内部持 mu_，可并发。
        SuperVersion* GetReadView();
        // 功能: 安装新视图（内部为其加 owner 引用），版本号 +1（release 发布）；
        //   旧视图释放 owner 引用并转入 pending_free_ 延迟回收。
        // 线程安全: 内部持 mu_；由写路径（rotate/flush/compaction 提交）调用。
        void Install(SuperVersion* new_sv);
        // 功能: 扫描 pending_free_，delete 引用已归零的旧视图。
        // 原理: acquire 读 refs 与 Unref 的 acq_rel 配对，确保读者全部退出后
        //   才回收；仍在用的视图跳过留待下轮。线程安全: 内部持 mu_。
        void PurgeObsolete();

        // 当前视图版本号（单调递增，Install 一次 +1）。
        // acquire 读：与 Install 的 release 写配对，保证看到版本号的线程
        // 也能看到该版本对应的全部发布内容。无锁，可并发。
        uint64_t CurrentVersionNumber() const {
            return current_version_number_.load(std::memory_order_acquire);
        }

    private:
        std::mutex mu_;          // 保护 current_sv_ 切换与 pending_free_ 增删
        SuperVersion* current_sv_ = nullptr;   // 当前视图；读写均须持 mu_
        std::atomic<uint64_t> current_version_number_{ 0 };  // 版本号；release 写/acquire 读
        std::vector<SuperVersion*> pending_free_;  // 待回收旧视图；受 mu_ 保护
    };

} // namespace lsm