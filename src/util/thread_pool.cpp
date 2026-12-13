// ============================================================================
// 文件: src/util/thread_pool.cpp
// 模块: 通用固定线程池实现（lsm::util::ThreadPool）
// 职责: 无界 FIFO 队列 + 优雅关闭的固定线程池，与 LSM 领域完全解耦。
// ============================================================================
#include "lsm/util/thread_pool.h"

#include <cstdio>
#include <utility>

namespace lsm {
namespace util {

    // 功能: 创建线程池并立即启动 threads 个工作线程（<1 钳到 1）。
    ThreadPool::ThreadPool(int threads, std::string name) : name_(std::move(name)) {
        if (threads < 1) threads = 1;
        threads_.reserve(static_cast<size_t>(threads));
        try {
            for (int i = 0; i < threads; ++i)
                threads_.emplace_back([this] { Worker(); });
        }
        catch (...) {
            // Thread creation can fail after earlier workers have started. Wake
            // those workers before their jthread destructors join; otherwise
            // Worker() could remain asleep forever because it does not consume
            // jthread's stop_token.
            {
                std::lock_guard lk(mu_);
                stopping_ = true;
            }
            cv_.notify_all();
            for (auto& t : threads_) {
                if (t.joinable()) t.join();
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
            queue_.push(std::move(fn));
            queued_.fetch_add(1, std::memory_order_relaxed);
        }
        cv_.notify_one();
        return true;
    }

    // 功能: 关闭池：置 stopping_ → 唤醒全部工作线程 → join → 清空线程表。
    // 已入队任务仍执行完；重复调用幂等（joinable 判断防二次 join）。
    void ThreadPool::Shutdown() {
        // Only one caller may join/clear threads_ at a time. Submit remains
        // independently synchronized by mu_ and rejects work after stopping_.
        std::lock_guard shutdown_lk(shutdown_mu_);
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
    void ThreadPool::Worker() {
        while (true) {
            std::function<void()> fn;
            {
                std::unique_lock lk(mu_);
                cv_.wait(lk, [this] { return stopping_ || !queue_.empty(); });
                if (queue_.empty()) {
                    if (stopping_) return;
                    continue;
                }
                fn = std::move(queue_.front());
                queue_.pop();
                queued_.fetch_sub(1, std::memory_order_relaxed);
            }
            // 异常兜底：任务异常若逃逸线程函数会 std::terminate，这里拦下。
            try {
                fn();
            } catch (const std::exception& e) {
                std::fprintf(stderr, "[lsm] pool %s task exception: %s\n",
                    name_.c_str(), e.what());
            } catch (...) {
                std::fprintf(stderr, "[lsm] pool %s task unknown exception\n",
                    name_.c_str());
            }
            completed_.fetch_add(1, std::memory_order_relaxed);
        }
    }

} // namespace util
} // namespace lsm
