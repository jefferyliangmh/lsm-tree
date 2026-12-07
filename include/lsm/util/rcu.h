// ============================================================================
// 文件: include/lsm/util/rcu.h
// 模块: 通用 RCU 风格读视图管理器（lsm::util::RcuManager）
// 职责: 管理一个"当前读视图"的发布、获取与延迟回收，与 LSM 领域解耦。
//
// 设计要点:
//   - 读路径 GetReadView 在同一临界区内完成「读指针 + Ref」，之后完全无锁读。
//   - 写路径 Install 换入新视图，旧视图释放 owner 引用并进 pending_free_，
//     引用归零才真正 delete（RCU 风格延迟回收），在途读者不受影响。
//   - 版本号 release 发布 / acquire 读取，保证看到版本号的读者看到全部内容。
//
// 模板约束 T：需提供
//   - void Ref() const          增加引用
//   - bool Unref() const        释放引用，返回 true 表示归零
//   - int  RefCount() const     读当前引用计数（供 PurgeObsolete 判断）
// ============================================================================
#pragma once
#include <atomic>
#include <cstdint>
#include <mutex>
#include <vector>

namespace lsm {
namespace util {

    template <typename T>
    class RcuManager {
    public:
        // 功能: 创建初始空视图并持有 owner 引用，版本号置 1。
        RcuManager() {
            current_ = new T();
            current_->Ref();
            version_.store(1, std::memory_order_release);
        }
        // 功能: 释放当前视图与全部待回收旧视图（调用方须保证无在途读者）。
        ~RcuManager() {
            delete current_;
            for (auto* t : pending_free_) delete t;
        }

        RcuManager(const RcuManager&) = delete;
        RcuManager& operator=(const RcuManager&) = delete;

        // 功能: 获取当前读视图并增加读者引用（用完必须 Unref）。
        // 原理: 「读指针 + Ref」在同一临界区内完成，杜绝 Install/PurgeObsolete
        //   在两步之间释放对象（use-after-free）。
        T* GetReadView() {
            std::lock_guard lk(mu_);
            T* sv = current_;
            sv->Ref();
            return sv;
        }

        // 功能: 安装新视图（写路径串行调用），版本号 +1，旧视图延迟回收。
        // 原理: 先给新视图加 owner 引用、再替换指针、最后才 Unref 旧视图。
        void Install(T* new_view) {
            std::lock_guard lk(mu_);
            T* old = current_;
            new_view->Ref();
            current_ = new_view;
            version_.fetch_add(1, std::memory_order_release);
            old->Unref();
            pending_free_.push_back(old);
        }

        // 功能: 扫描 pending_free_，delete 引用已归零的旧视图（延迟回收兑现）。
        // 原理: acquire 读引用计数与读者 Unref 的 acq_rel 递减配对。
        void PurgeObsolete() {
            std::lock_guard lk(mu_);
            auto it = pending_free_.begin();
            while (it != pending_free_.end()) {
                T* sv = *it;
                if (sv == current_) { ++it; continue; }
                if (sv->RefCount() == 0) {
                    delete sv;
                    it = pending_free_.erase(it);
                } else {
                    ++it;
                }
            }
        }

        // 功能: 当前视图版本号（单调递增，Install 一次 +1）。无锁，可并发。
        uint64_t Version() const noexcept {
            return version_.load(std::memory_order_acquire);
        }

    private:
        std::mutex mu_;                            // 保护 current_ 切换与 pending_free_ 增删
        T* current_ = nullptr;                     // 当前视图；读写均须持 mu_
        std::atomic<uint64_t> version_{ 0 };       // 版本号；release 写/acquire 读
        std::vector<T*> pending_free_;             // 待回收旧视图；受 mu_ 保护
    };

} // namespace util
} // namespace lsm
