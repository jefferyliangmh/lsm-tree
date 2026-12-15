// ============================================================================
// 文件: include/lsm/util/rcu.h
// 模块: 通用 RCU 风格读视图管理器（lsm::util::RcuManager）
// 职责: 管理一个"当前读视图"的发布、获取与延迟回收，与 LSM 领域解耦。
//
// 设计要点（无锁读 + 引用计数交接，seq_cst）:
//   - GetReadView 不拿全局锁：seq_cst load current_ → 把指针放进本实例的
//     hazard slot → 再 load 一次确认 current_ 没变 → Ref → 清 hazard。
//     hazard 只覆盖「看到指针」到「Ref 成功」这一小段窗口；之后靠引用计数
//     保活，读者遍历 memtable/SST 时不再占 hazard。
//   - Install 用 seq_cst exchange 换入新视图。旧视图只 Unref（丢掉 owner
//     引用）并进入 pending_free_，绝不在 Install 里 delete。
//   - PurgeObsolete 可以 delete 的充要条件（顺序不能反）:
//       1. 不是 current_；
//       2. 没有任何 hazard slot 等于该指针（seq_cst）；
//       3. 引用计数为 0；
//       4. 再扫一次 hazard。
//     先看计数再看 hazard 是错的：读者可能在两次检查之间 Ref 并清掉 hazard，
//     Purge 会 delete 仍被持有的视图。SuperVersion 析构会拆掉里面的
//     shared_ptr<MemTable>，堆被踩坏之后写路径表现为间歇卡死（互斥量/分配器
//     损坏），TSan 也经常踩不中这么窄的窗口。
//   - hazard slot 按 RcuManager 实例分开。用进程级 static 数组会让同一个
//     线程上的两个 DB 互相覆盖 slot，保护窗口里对象被误删。
//   - slot 用尽时退回 mu_ 临界区里 Ref，绝不出现「没保护也 Ref」。
//
// 为何不用「整段读都握着 hazard」: 一次 Get 会进 memtable 和多层 SST，时间
// 远长于 load+Ref。长 hazard 会挡住旧视图回收，写路径的 Install 本身不需要
// 等读者，但 pending 会无限堆积。引用计数才是长生命周期的正确工具。
//
// 模板约束 T：需提供
//   - void Ref() const noexcept          增加引用（acq_rel）
//   - bool Unref() const noexcept        释放引用，返回 true 表示归零
//   - int  RefCount() const noexcept     读当前引用计数（acquire）
//   引用计数方法必须 noexcept：Install 的指针 exchange 后不能留下任何抛异常点，
//   Purge 的分类阶段也必须能在不破坏待回收队列的前提下完成。
// ============================================================================
#pragma once
#include <atomic>
#include <cstdint>
#include <memory>
#include <stdexcept>
#include <new>
#include <mutex>
#include <limits>
#include <utility>
#include <vector>

namespace lsm {
namespace util {

    template <typename T>
    class RcuManager {
        static_assert(noexcept(std::declval<const T&>().Ref()),
            "RcuManager::Ref must be noexcept");
        static_assert(noexcept(std::declval<const T&>().Unref()),
            "RcuManager::Unref must be noexcept");
        static_assert(noexcept(std::declval<const T&>().RefCount()),
            "RcuManager::RefCount must be noexcept");

    public:
        RcuManager() {
            domain_ = std::make_shared<Domain>();
            T* init = new T();
            init->Ref();
            current_.store(init, std::memory_order_seq_cst);
            version_.store(1, std::memory_order_seq_cst);
        }

        // 功能: 释放当前视图与全部待回收旧视图。
        // 调用契约: 没有在途的 GetReadView / 读者。TLS 登记项只持 weak_ptr；
        // manager 释放最后一个 strong ref 后 Domain/slots 可立即析构，线程退出
        // 或下次 AcquireSlot 清理过期节点时不会解引用已经失效的 slot 地址。
        ~RcuManager() {
            domain_->alive.store(false, std::memory_order_seq_cst);
            delete current_.load(std::memory_order_seq_cst);
            current_.store(nullptr, std::memory_order_seq_cst);
            for (auto* t : pending_free_) delete t;
            pending_free_.clear();
        }

        RcuManager(const RcuManager&) = delete;
        RcuManager& operator=(const RcuManager&) = delete;

        // Deterministic allocation-failure hook for the DB integrity regression.
        // The next Install throws before taking ownership or exchanging current_.
        // It is deliberately one-shot and type-specific.
        static void FailNextInstallForTesting() noexcept {
            FailInstallAfterForTesting(0);
        }

        // Allow a fixed number of successful installs, then fail exactly one.
        // This lets DB tests pass the staged rotation publication and target the
        // later flush/compaction publication after its durable metadata commit.
        static void FailInstallAfterForTesting(uint64_t successful_installs) noexcept {
            fail_after_successful_installs_.store(successful_installs,
                std::memory_order_release);
        }

        static void DisableInstallFailureForTesting() noexcept {
            fail_after_successful_installs_.store(
                (std::numeric_limits<uint64_t>::max)(), std::memory_order_release);
        }

        static bool InstallFailurePendingForTesting() noexcept {
            return fail_after_successful_installs_.load(std::memory_order_acquire) !=
                (std::numeric_limits<uint64_t>::max)();
        }

        // Inject a one-shot failure while registering this thread's hazard slot.
        // GetReadView must fall back to the mutex-protected Ref path.
        static void FailNextSlotRegistrationForTesting() noexcept {
            fail_next_slot_registration_for_testing_.store(true,
                std::memory_order_release);
        }

        static bool SlotRegistrationFailurePendingForTesting() noexcept {
            return fail_next_slot_registration_for_testing_.load(
                std::memory_order_acquire);
        }

        static void FailNextPurgePreparationForTesting() noexcept {
            fail_next_purge_preparation_for_testing_.store(true,
                std::memory_order_release);
        }

        size_t PendingFreeCountForTesting() {
            std::lock_guard<std::mutex> lk(mu_);
            return pending_free_.size();
        }

        static size_t LiveDomainsForTesting() noexcept {
            return live_domains_.load(std::memory_order_acquire);
        }

        // 功能: 获取当前读视图并增加读者引用（用完必须 Unref）。
        // 线程安全: 可与 Install / PurgeObsolete / 其它 GetReadView 并发。
        T* GetReadView() {
            std::atomic<T*>* hz = AcquireSlot();
            if (hz == nullptr) {
                // slot 耗尽的慢路径：与 Purge 互斥，Ref 期间对象不可能被 delete。
                std::lock_guard<std::mutex> lk(mu_);
                T* sv = current_.load(std::memory_order_seq_cst);
                sv->Ref();
                return sv;
            }
            // RAII：验证失败重试、异常、提前返回都把 hazard 清掉，避免槽被
            // 永久钉住一个旧指针（那样 Purge 再也不敢回收，看起来像泄漏/堆积）。
            struct ClearHazard {
                std::atomic<T*>* slot;
                ~ClearHazard() {
                    if (slot) slot->store(nullptr, std::memory_order_seq_cst);
                }
            } clear{ hz };
            for (;;) {
                T* sv = current_.load(std::memory_order_seq_cst);
                hz->store(sv, std::memory_order_seq_cst);
                if (current_.load(std::memory_order_seq_cst) == sv) {
                    sv->Ref();
                    return sv;   // clear 析构清 hazard；引用计数接手
                }
            }
        }

        // 功能: 安装新视图（写路径串行调用），版本号 +1，旧视图延迟回收。
        // 原理: 先给新视图加 owner 引用，再 seq_cst 换指针，最后才 Unref 旧视图。
        //       不在这里 delete——读者可能刚 load 到旧指针、还没 Ref。
        void Install(T* new_view) {
            // Prepare every potentially-throwing resource before consuming the
            // successful-install failpoint budget. In particular, reserve may
            // throw std::bad_alloc; that must not count as a successful install.
            // Holding mu_ also serializes publication within this manager.
            std::unique_lock<std::mutex> lk(mu_);
            if (pending_free_.size() == pending_free_.max_size())
                throw std::length_error("RCU retirement queue is full");
            pending_free_.reserve(pending_free_.size() + 1);

            // From this point onward publication is a no-throw sequence:
            // Ref/exchange/version increment/Unref/push_back cannot throw.
            // Keep the CAS loop so concurrent managers sharing this type-specific
            // test hook still consume the global budget exactly once per install.
            uint64_t remaining = fail_after_successful_installs_.load(std::memory_order_acquire);
            while (remaining != (std::numeric_limits<uint64_t>::max)()) {
                if (remaining == 0) {
                    if (fail_after_successful_installs_.compare_exchange_weak(
                            remaining, (std::numeric_limits<uint64_t>::max)(),
                            std::memory_order_acq_rel, std::memory_order_acquire))
                        throw std::bad_alloc();
                }
                else if (fail_after_successful_installs_.compare_exchange_weak(
                            remaining, remaining - 1,
                            std::memory_order_acq_rel, std::memory_order_acquire)) {
                    break;
                }
            }

            new_view->Ref();
            T* old = current_.exchange(new_view, std::memory_order_seq_cst);
            version_.fetch_add(1, std::memory_order_seq_cst);
            if (old) {
                old->Unref();
                // Capacity is already reserved and T* insertion is noexcept.
                pending_free_.push_back(old);
            }
        }

        // 功能: 扫描 pending_free_，delete 已无人引用且无 hazard 指向的旧视图。
        // 线程安全: 可与 GetReadView / Install 并发。delete 放在判定之后，
        // 判定全程持 mu_（与 slot 增长、慢路径 Ref 互斥）。
        void PurgeObsolete() noexcept {
            std::vector<T*> drop;
            std::vector<T*> keep;
            try {
                {
                    std::lock_guard<std::mutex> lk(mu_);
                    // Build both lists completely before mutating pending_free_.
                    // reserve failures or an unexpected exception from T's
                    // reclamation predicates leave the original queue untouched.
                    if (fail_next_purge_preparation_for_testing_.exchange(
                            false, std::memory_order_acq_rel))
                        throw std::bad_alloc();
                    const size_t count = pending_free_.size();
                    drop.reserve(count);
                    keep.reserve(count);
                    T* current = current_.load(std::memory_order_seq_cst);
                    for (T* sv : pending_free_) {
                        if (sv == current || !CanReclaimLocked(sv))
                            keep.push_back(sv);
                        else
                            drop.push_back(sv);
                    }
                    // All operations after the classification loop are noexcept.
                    pending_free_.swap(keep);
                }
            }
            catch (...) {
                // Reclamation is best-effort. Never let transient memory pressure
                // terminate the background thread; every pointer remains queued.
                return;
            }
            for (T* sv : drop) delete sv;
        }

        // 功能: 当前视图版本号（单调递增，Install 一次 +1）。无锁，可并发。
        uint64_t Version() const noexcept {
            return version_.load(std::memory_order_seq_cst);
        }

    private:
        // 单进程里一个 DB 的读线程数远小于此值。超出后退回互斥慢路径，
        // 不静默跳过 hazard（静默跳过就是 use-after-free）。
        static constexpr int kMaxSlots = 4096;

        struct Domain {
            Domain() noexcept {
                live_domains_.fetch_add(1, std::memory_order_relaxed);
            }
            ~Domain() {
                live_domains_.fetch_sub(1, std::memory_order_relaxed);
            }
            std::atomic<bool> alive{ true };
            // unique_ptr 保证地址稳定：增长 vector 不会挪动已发布的 atomic。
            std::vector<std::unique_ptr<std::atomic<T*>>> slots;
        };

        // 每线程一条链，按 Domain 找自己的 slot。TLS 节点只持 weak_ptr：
        // RcuManager 析构后 Domain/slot vector 可立即释放，TLS 节点不会悬空解引用。
        // 链本身用 TlsList 包一层：thread_local 指针析构不会 delete 指向的
        // 节点，不包的话退出的线程会把 hazard 永久留在槽里。
        struct TlsNode {
            std::weak_ptr<Domain> domain;
            std::atomic<T*>* slot = nullptr;   // 登记时记下地址，之后不再碰 vector
            TlsNode* next = nullptr;
            ~TlsNode() {
                // 只有 Domain 仍存活时 slot 地址才有效。
                if (slot) {
                    const auto owner = domain.lock();
                    if (owner) slot->store(nullptr, std::memory_order_seq_cst);
                }
            }
        };
        struct TlsList {
            TlsNode* head = nullptr;
            ~TlsList() {
                while (head) {
                    TlsNode* n = head;
                    head = n->next;
                    delete n;
                }
            }
        };

        // 功能: 本线程在本管理器上的 hazard 槽；首次登记。耗尽返回 nullptr。
        // 快路径只读线程私有链表，不碰 mu_。槽地址在登记时记下：vector
        // 日后 push_back 会搬迁 unique_ptr，但 atomic 对象本身地址不变。
        std::atomic<T*>* AcquireSlot() {
            // Remove registrations whose manager has already been destroyed.
            // This keeps the per-thread chain bounded when DB objects are opened
            // and closed repeatedly on long-lived worker threads.
            TlsNode** link = &tls_.head;
            while (*link) {
                TlsNode* n = *link;
                const auto owner = n->domain.lock();
                if (!owner) {
                    *link = n->next;
                    n->next = nullptr;
                    delete n;
                    continue;
                }
                if (owner.get() == domain_.get()) return n->slot;
                link = &n->next;
            }
            std::lock_guard<std::mutex> lk(mu_);
            if (!domain_->alive.load(std::memory_order_relaxed)) return nullptr;
            if (static_cast<int>(domain_->slots.size()) >= kMaxSlots) return nullptr;

            // Allocate both objects before publishing either one. If any allocation
            // fails, return nullptr so GetReadView uses its existing mutex/Ref
            // fallback. This avoids leaking an unused slot when TLS-node allocation
            // fails after the slot was already inserted into Domain::slots.
            try {
                if (fail_next_slot_registration_for_testing_.exchange(
                        false, std::memory_order_acq_rel))
                    throw std::bad_alloc();
                auto slot = std::make_unique<std::atomic<T*>>(nullptr);
                auto node = std::make_unique<TlsNode>();
                node->domain = domain_;
                node->slot = slot.get();
                node->next = tls_.head;
                auto* result = node->slot;
                domain_->slots.push_back(std::move(slot));
                tls_.head = node.release();
                return result;
            }
            catch (...) {
                return nullptr;
            }
        }

        // 调用方持 mu_。先 hazard、再计数、再 hazard。见文件头的证明。
        bool CanReclaimLocked(T* sv) const {
            if (HazardPointsToLocked(sv)) return false;
            if (sv->RefCount() != 0) return false;
            if (HazardPointsToLocked(sv)) return false;
            return true;
        }

        bool HazardPointsToLocked(T* sv) const {
            for (const auto& slot : domain_->slots) {
                if (slot->load(std::memory_order_seq_cst) == sv) return true;
            }
            return false;
        }

        inline static std::atomic<size_t> live_domains_{ 0 };
        std::mutex mu_;
        std::shared_ptr<Domain> domain_;
        std::atomic<T*> current_{ nullptr };
        std::atomic<uint64_t> version_{ 0 };
        std::vector<T*> pending_free_;
        inline static std::atomic<uint64_t> fail_after_successful_installs_{
            (std::numeric_limits<uint64_t>::max)() };
        inline static std::atomic<bool> fail_next_slot_registration_for_testing_{ false };
        inline static std::atomic<bool> fail_next_purge_preparation_for_testing_{ false };

        static thread_local TlsList tls_;
    };

    template <typename T>
    thread_local typename RcuManager<T>::TlsList RcuManager<T>::tls_{};

} // namespace util
} // namespace lsm
