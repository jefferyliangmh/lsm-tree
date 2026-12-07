// ============================================================================
// 文件: src/version.cpp
// 模块: SuperVersion 读视图生命周期管理（VersionManager）
// 职责: 实现读视图的获取（GetReadView）、安装（Install）与延迟回收
//       （PurgeObsolete），支撑完全无锁的点查/扫描读路径。
//
// 设计要点:
//   - SuperVersion 把 mutable memtable + immutable 队列 + 磁盘 Version
//     组合成不可变读视图。DB::Get（db.cpp）基于该视图的逐层查找顺序：
//     mutable memtable → immutable（新→旧逆序）→ L0 全部重叠文件
//     （按文件号新→旧）→ L1+（不相交层二分 / 重叠层用 OrderByNumberDesc
//     降序索引线性扫）。L0 文件由 flush 直接产出、key 区间互相重叠，
//     同一 user key 的新旧版本可能分散在多个 L0 文件里，必须按新→旧
//     查全部范围重叠的文件、首个命中即最新版本；二分只适用于两两
//     不相交的层（布局判定见 version_set.cpp RefreshLevelLayout）。
//   - 「读 current_sv_ 指针 + Ref」在同一 mu_ 临界区完成，防止 Install/
//     PurgeObsolete 在两步之间释放对象（use-after-free）。
//   - Install 换入新视图后旧视图进 pending_free_，引用归零才 delete
//     （RCU 风格延迟回收），在途读者不受影响。
//   - 版本号 release 发布 / acquire 读取（5.5），保证看到版本号的读者
//     也能看到该版本发布的全部内容。
// 性能相关: 读路径只在 GetReadView 瞬间碰一次短互斥锁，之后全程无锁，
//   是读吞吐核心。
// 注意事项: 读者用完必须 Unref，否则视图泄漏；析构前必须保证所有线程
//   已停止访问 DB。
// ============================================================================
#include "lsm/version.h"

namespace lsm {

    // 功能: 创建初始空 SuperVersion（三层数据均为空），owner 持 1 个引用，
    //       版本号置 1（release 发布，与读侧 acquire 配对）。
    // 线程安全: 构造期单线程。
    // 注意: 空视图供 DB 打开初期兜底，真实数据由首次 Install（rotate/
    //   flush 提交）换入。
    VersionManager::VersionManager() {
        current_sv_ = new SuperVersion();
        current_sv_->Ref();   // owner 持有 1 个引用
        current_version_number_.store(1, std::memory_order_release);
    }

    // 功能: 释放当前视图与全部待回收旧视图。
    // 注意: 调用方必须保证所有线程已停止访问 DB，否则 delete 会导致
    //   在途读者 use-after-free；这里不做引用计数检查，靠关停协议保证。
    VersionManager::~VersionManager() {
        // 调用方必须保证所有线程已停止访问 DB
        delete current_sv_;
        // 循环: 逐个释放延迟回收队列中的旧视图；关停后无在途读者，可直接 delete。
        for (auto* sv : pending_free_) delete sv;
    }

    // 功能: 获取当前读视图并增加读者引用（用完必须 Unref）。
    // 原理: 关键: 「读指针 + Ref」在同一 mu_ 临界区内完成。若先读指针再
    //   在锁外 Ref，Install/PurgeObsolete 可能在两步之间把该视图回收，
    //   Ref 落在已释放内存上。临界区仅两条指令级操作，读吞吐几乎不受影响。
    // 返回: 已 Ref 的视图指针；此后 memtable/Version 靠视图内 shared_ptr
    //   保活，读路径全程无锁。
    // 线程安全: 内部持 mu_，可多线程并发调用（读者之间、读写之间）。
    SuperVersion* VersionManager::GetReadView() {
        std::lock_guard lk(mu_);
        SuperVersion* sv = current_sv_;
        sv->Ref();
        return sv;
    }

    // 功能: 安装新读视图（rotate/flush/compaction 提交后调用），版本号 +1，
    //       旧视图释放 owner 引用并转入 pending_free_ 延迟回收。
    // 原理: 关键: 先给新视图加 owner 引用、再替换指针、最后才 Unref 旧视图，
    //   保证任何时刻 current_sv_ 都持有有效引用；旧视图若仍有读者引用则
    //   计数不归零，等 PurgeObsolete 回收，在途读不受写侧换版影响。
    // 参数: new_sv 新视图裸指针（所有权移交本管理器；内部为其加 owner 引用）。
    // 线程安全: 内部持 mu_；写路径串行调用（同一时刻仅一个安装者）。
    // 注意: 版本号 fetch_add 用 release，与读侧 CurrentVersionNumber 的
    //   acquire 配对（5.5）：看到新版本号即看到该版本全部发布内容。
    void VersionManager::Install(SuperVersion* new_sv) {
        std::lock_guard lk(mu_);
        SuperVersion* old = current_sv_;
        new_sv->Ref();           // owner 持有
        current_sv_ = new_sv;
        current_version_number_.fetch_add(1, std::memory_order_release);

        old->Unref();            // owner 释放
        // 调用方可能仍持有旧视图，延迟到引用计数归零后再释放。
        pending_free_.push_back(old);
    }

    // 功能: 扫描 pending_free_，真正 delete 引用已归零的旧视图（延迟回收兑现）。
    // 原理: 关键: acquire 读 refs 与读者 Unref 的 acq_rel 递减配对——计数为 0
    //   意味着所有读者的读操作都已 happens-before 本次读取，delete 安全。
    //   仍被引用的视图跳过，留待下轮；由后台维护路径周期性调用。
    // 线程安全: 内部持 mu_；与 GetReadView/Install 互斥，读者 Unref 无锁并发。
    void VersionManager::PurgeObsolete() {
        std::lock_guard lk(mu_);
        // [PURGE-DIAG] 临时：待回收队列长度（确认巡检循环阻塞）。
#ifdef LSM_BG_DIAG
        {
            static uint64_t call_n = 0;
            if ((call_n++ % 50) == 0)
                std::fprintf(stderr, "[PURGE-DIAG] pending_free_=%zu\n", pending_free_.size());
        }
#endif
        auto it = pending_free_.begin();
        // 循环: 遍历待回收队列；终止条件扫到队尾。每轮处理一个视图：
        // 引用归零 → delete 并从队列移除（erase 返回下一迭代器）；否则保留。
        while (it != pending_free_.end()) {
            SuperVersion* sv = *it;
            // 分支: 防御性保护——当前在用视图绝不回收（正常流程它不在队列里）。
            if (sv == current_sv_) { ++it; continue; }
            // 分支: 引用归零 → 安全释放；非零 → 仍有读者，跳过留待下轮。
            if (sv->refs.load(std::memory_order_acquire) == 0) {
                delete sv;
                it = pending_free_.erase(it);
            }
            else {
                ++it;
            }
        }
    }

} // namespace lsm