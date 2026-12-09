// ============================================================================
// 文件: include/lsm/util/rcu.h
// 模块: 通用 RCU 风格读视图管理器（lsm::util::RcuManager）
// 职责: 管理一个"当前读视图"的发布、获取与延迟回收，与 LSM 领域解耦。
//
// 设计要点（hazard pointer 无锁读，seq_cst 保守内存序）:
//   - 读路径 GetReadView 无锁：load current_ → 发布 hazard → 重新验证
//     current_ 未变 → Ref。hazard 保护「load 与 Ref 之间」的窗口。
//   - 写路径 Install 换入新视图，旧视图释放 owner 引用并进 pending_free_，
//     refcount 归零且无任何读者 hazard 指向时才真正 delete。
//   - 内存序一律 seq_cst（保守正确优先，后续可收紧为 release/acquire）。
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
        RcuManager() {
            T* init = new T();
            init->Ref();
            current_.store(init, std::memory_order_seq_cst);
            version_.store(1, std::memory_order_seq_cst);
        }
        ~RcuManager() {
            delete current_.load(std::memory_order_seq_cst);
            for (auto* t : pending_free_) delete t;
        }

        RcuManager(const RcuManager&) = delete;
        RcuManager& operator=(const RcuManager&) = delete;

        T* GetReadView() {
            for (;;) {
                T* sv = current_.load(std::memory_order_seq_cst);
                PublishHazard(sv);
                if (current_.load(std::memory_order_seq_cst) == sv) {
                    sv->Ref();
                    ClearHazard();
                    return sv;
                }
            }
        }

        void Install(T* new_view) {
            new_view->Ref();
            T* old = current_.exchange(new_view, std::memory_order_seq_cst);
            version_.fetch_add(1, std::memory_order_seq_cst);
            if (old) {
                old->Unref();
                std::lock_guard<std::mutex> lk(mu_);
                pending_free_.push_back(old);
            }
        }

        void PurgeObsolete() {
            std::lock_guard<std::mutex> lk(mu_);
            auto it = pending_free_.begin();
            while (it != pending_free_.end()) {
                T* sv = *it;
                if (sv == current_.load(std::memory_order_seq_cst)) { ++it; continue; }
                if (sv->RefCount() == 0 && !AnyHazardPointsTo(sv)) {
                    delete sv;
                    it = pending_free_.erase(it);
                } else {
                    ++it;
                }
            }
        }

        uint64_t Version() const noexcept {
            return version_.load(std::memory_order_seq_cst);
        }

    private:
        static constexpr int kMaxHazards = 256;

        void PublishHazard(T* sv) {
            if (hazard_slot_ < 0) {
                hazard_slot_ = next_hazard_slot_.fetch_add(1, std::memory_order_seq_cst);
            }
            if (hazard_slot_ < kMaxHazards) {
                hazard_slots_[hazard_slot_].store(sv, std::memory_order_seq_cst);
            }
        }

        void ClearHazard() {
            if (hazard_slot_ >= 0 && hazard_slot_ < kMaxHazards)
                hazard_slots_[hazard_slot_].store(nullptr, std::memory_order_seq_cst);
        }

        bool AnyHazardPointsTo(T* sv) const {
            const int n = next_hazard_slot_.load(std::memory_order_seq_cst);
            const int upto = n < kMaxHazards ? n : kMaxHazards;
            for (int i = 0; i < upto; ++i)
                if (hazard_slots_[i].load(std::memory_order_seq_cst) == sv)
                    return true;
            return false;
        }

        std::mutex mu_;
        std::atomic<T*> current_{ nullptr };
        std::atomic<uint64_t> version_{ 0 };
        std::vector<T*> pending_free_;

        static inline std::atomic<T*> hazard_slots_[kMaxHazards]{};
        static inline std::atomic<int> next_hazard_slot_{ 0 };
        static thread_local int hazard_slot_;
    };

    template <typename T>
    thread_local int RcuManager<T>::hazard_slot_ = -1;

} // namespace util
} // namespace lsm
