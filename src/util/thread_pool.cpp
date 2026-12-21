// ============================================================================
// 文件: src/util/thread_pool.cpp
// 模块: 通用固定线程池实现（lsm::util::ThreadPool）
// 职责: 无界 FIFO 队列 + 优雅关闭的固定线程池，与 LSM 领域完全解耦。
// ============================================================================
#include "lsm/util/thread_pool.h"

#include <algorithm>
#include <cstdio>
#include <utility>

namespace lsm {
namespace util {

    // 功能: 创建线程池并立即启动 threads 个工作线程（<1 钳到 1）。
    ThreadPool::ThreadPool(int threads, std::string name)
        : ThreadPool(threads, std::move(name), false) {}

    ThreadPool::ThreadPool(int threads, std::string name, bool collect_metrics)
        : name_(std::move(name)), collect_metrics_(collect_metrics) {
        if (threads < 1) threads = 1;
        threads_.reserve(static_cast<size_t>(threads));
        if (collect_metrics_) inflight_started_.reserve(static_cast<size_t>(threads));
        try {
            for (int i = 0; i < threads; ++i)
                threads_.emplace_back([this] { Worker(); });
        }
        catch (...) {
            // 部分构造完成的线程池已经拥有工作线程。它们
            // 等待 cv_，且不观察 jthread 的 stop token，因此仅让 threads_
            // 展开析构就会在 join 这些线程时死锁。应发布
            // 正常关闭条件，唤醒每个工作线程，并在重新抛出
            // 原始构造异常之前显式 join。
            {
                std::lock_guard lk(mu_);
                stopping_ = true;
            }
            cv_.notify_all();
            for (auto& thread : threads_) {
                if (thread.joinable()) thread.join();
            }
            throw;
        }
    }

    // 析构兜底关闭：保证线程全部 join，不泄漏（jthread 析构还会自动 join 兜底）。
    ThreadPool::~ThreadPool() { Shutdown(); }

    // 功能: 投递任务。返回 true 已入队；false 池已关闭。
    // 原理: 无界队列 + 短临界区，Submit 永不阻塞；queued_ 在 mu_ 内同步递增。
    bool ThreadPool::Submit(std::function<void()> fn) {
        {
            std::lock_guard lk(mu_);
            if (stopping_) return false;
            Task task;
            task.fn = std::move(fn);
            if (collect_metrics_)
                task.enqueued_at = std::chrono::steady_clock::now();
            queue_.push(std::move(task));
            queued_.fetch_add(1, std::memory_order_relaxed);
            if (collect_metrics_) submitted_.fetch_add(1, std::memory_order_relaxed);
        }
        cv_.notify_one();
        return true;
    }

    // 功能: 关闭池：置 stopping_ → 唤醒全部工作线程 → join → 清空线程表。
    // 已入队任务仍执行完；重复调用幂等（joinable 判断防二次 join）。
    void ThreadPool::Shutdown() {
        {
            std::lock_guard lk(mu_);
            stopping_ = true;
        }
        cv_.notify_all();
        for (auto& t : threads_) {
            if (t.joinable()) t.join();
        }
        threads_.clear();
    }

    // 功能: 加锁读精确队列长度（慢路径/统计用）。
    size_t ThreadPool::Queued() const {
        std::lock_guard lk(mu_);
        return queue_.size();
    }

    // 功能: 工作线程主循环：等待任务 → 锁内取单 → 锁外执行 → 计数。
    // 原理: 执行 fn() 时不持 mu_；谓词等待防丢通知与伪唤醒；
    //   终止条件: 队列空且 stopping_（先排空再退）。
    uint64_t ThreadPool::OldestQueuedAgeNs() const {
        if (!collect_metrics_) return 0;
        std::lock_guard lk(mu_);
        if (queue_.empty()) return 0;
        const auto age = std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::steady_clock::now() - queue_.front().enqueued_at).count();
        return age > 0 ? static_cast<uint64_t>(age) : 0;
    }

    uint64_t ThreadPool::OldestInflightAgeNs() const {
        if (!collect_metrics_) return 0;
        std::lock_guard lk(mu_);
        if (inflight_started_.empty()) return 0;
        const auto oldest = *std::min_element(inflight_started_.begin(), inflight_started_.end());
        const auto age = std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::steady_clock::now() - oldest).count();
        return age > 0 ? static_cast<uint64_t>(age) : 0;
    }

    void ThreadPool::Worker() {
        while (true) {
            Task task;
            std::chrono::steady_clock::time_point started_at{};
            {
                std::unique_lock lk(mu_);
                cv_.wait(lk, [this] { return stopping_ || !queue_.empty(); });
                if (queue_.empty()) {
                    if (stopping_) return;
                    continue;
                }
                task = std::move(queue_.front());
                queue_.pop();
                queued_.fetch_sub(1, std::memory_order_relaxed);
                if (collect_metrics_) {
                    started_at = std::chrono::steady_clock::now();
                    const auto waited = std::chrono::duration_cast<std::chrono::nanoseconds>(
                        started_at - task.enqueued_at).count();
                    queue_wait_ns_.fetch_add(waited > 0 ? static_cast<uint64_t>(waited) : 0,
                        std::memory_order_relaxed);
                    started_.fetch_add(1, std::memory_order_relaxed);
                    running_.fetch_add(1, std::memory_order_relaxed);
                    inflight_started_.push_back(started_at);
                }
            }
            // 异常兜底：任务异常若逃逸线程函数会 std::terminate，这里拦下。
            try {
                task.fn();
            } catch (const std::exception& e) {
                std::fprintf(stderr, "[lsm] pool %s task exception: %s\n",
                    name_.c_str(), e.what());
            } catch (...) {
                std::fprintf(stderr, "[lsm] pool %s task unknown exception\n",
                    name_.c_str());
            }
            if (collect_metrics_) {
                const auto finished_at = std::chrono::steady_clock::now();
                const auto elapsed = std::chrono::duration_cast<std::chrono::nanoseconds>(
                    finished_at - started_at).count();
                run_ns_.fetch_add(elapsed > 0 ? static_cast<uint64_t>(elapsed) : 0,
                    std::memory_order_relaxed);
                {
                    std::lock_guard lk(mu_);
                    const auto it = std::find(inflight_started_.begin(),
                        inflight_started_.end(), started_at);
                    if (it != inflight_started_.end()) inflight_started_.erase(it);
                }
                running_.fetch_sub(1, std::memory_order_relaxed);
            }
            completed_.fetch_add(1, std::memory_order_relaxed);
        }
    }

} // namespace util
} // namespace lsm
