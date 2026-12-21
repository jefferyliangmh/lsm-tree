// ============================================================================
// 文件: include/lsm/util/thread_pool.h
// 模块: 通用固定线程池（lsm::util::ThreadPool）
// 职责: 提供与 LSM 领域无关的、可复用的固定线程池——无界 FIFO 队列 + 优雅关闭。
//
// 设计要点:
//   - 无界队列: Submit 非阻塞，持锁者投单不会反等队列（杜绝锁序死锁）。
//   - 优雅关闭: Shutdown 置停止位 + notify_all，已入队任务仍执行完（drain）。
//   - 异常兜底: 任务抛异常只记日志不逃逸，单任务失败不拖垮整个池。
//   - QueuedFast: 队列长度的原子镜像，无锁读，供背压快路径阈值比较。
//   - C++20: 用 std::jthread（RAII，析构自动 request_stop + join 兜底）。
//
// 通用性: 本类不含任何 LSM 依赖，可直接在其他库中复用。
// ============================================================================
#pragma once
#include <atomic>
#include <condition_variable>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <mutex>
#include <queue>
#include <string>
#include <thread>
#include <vector>

namespace lsm {
namespace util {

    // 固定线程池：构造即启动 threads 个工作线程，析构/Shutdown 优雅排空退出。
    // 线程安全: 所有公开方法内部加锁，可多线程并发调用。
    class ThreadPool {
    public:
        // 功能: 创建并启动 threads 个工作线程（<1 钳到 1）。name 池名（诊断用）。
        ThreadPool(int threads, std::string name);
        ThreadPool(int threads, std::string name, bool collect_metrics);
        // 功能: 等价 Shutdown()：置停止位、唤醒并 join 全部线程（drain 已入队任务）。
        ~ThreadPool();

        ThreadPool(const ThreadPool&) = delete;
        ThreadPool& operator=(const ThreadPool&) = delete;

        // 功能: 任务入队并唤醒一个工作者。返回 true 已入队；false 池已关闭。
        // 线程安全: 可并发；mu_ 保护队列，入队不阻塞（队列无界）。
        bool Submit(std::function<void()> fn);
        // 功能: 置停止位、notify_all、join 所有线程后清空线程表。
        // 已入队任务仍会执行完；可重复调用（幂等）。
        void Shutdown();

        // 功能: 加锁读精确队列长度（统计用；热路径请用 QueuedFast）。
        size_t Queued() const;
        // 无锁读队列长度（仅背压阈值比较，允许瞬时偏差）。
        size_t QueuedFast() const noexcept {
            const int64_t n = queued_.load(std::memory_order_relaxed);
            return n > 0 ? static_cast<size_t>(n) : 0;
        }
        // 已完成任务累计数（relaxed，纯统计）。
        uint64_t Completed() const noexcept {
            return completed_.load(std::memory_order_relaxed);
        }
        uint64_t Submitted() const noexcept { return submitted_.load(std::memory_order_relaxed); }
        uint64_t Started() const noexcept { return started_.load(std::memory_order_relaxed); }
        // 当前执行任务数始终采集，用于维持 backlog=queued+running 的语义；
        // collect_metrics=false 只关闭时间戳、速率和年龄等较高成本观测。
        uint64_t Running() const noexcept { return running_.load(std::memory_order_relaxed); }
        // 所有已开始任务的排队等待时长累计和；不是墙钟时间或当前队列等待年龄。
        uint64_t QueueWaitNs() const noexcept { return queue_wait_ns_.load(std::memory_order_relaxed); }
        // 所有已完成任务的运行时长累计和；并行任务区间可重叠，结果可超过墙钟时长。
        uint64_t RunNs() const noexcept { return run_ns_.load(std::memory_order_relaxed); }
        uint64_t OldestQueuedAgeNs() const;
        uint64_t OldestInflightAgeNs() const;

    private:
        // 工作线程主循环：cv 等待 → 锁内取单 → 锁外执行 → 计数。
        void Worker();

        std::string name_;                          // 池名（构造后不变，只读）
        mutable std::mutex mu_;                     // 保护 queue_/stopping_
        std::condition_variable cv_;                // 任务到达/停止时唤醒工作者
        struct Task {
            std::function<void()> fn;
            std::chrono::steady_clock::time_point enqueued_at{};
        };
        std::queue<Task> queue_;                    // 待执行任务 FIFO；受 mu_ 保护
        std::vector<std::chrono::steady_clock::time_point> inflight_started_;
        std::vector<std::jthread> threads_;         // 工作线程表（jthread：析构自动 join 兜底）
        bool stopping_ = false;                     // 停止位；受 mu_ 保护
        std::atomic<uint64_t> completed_{ 0 };      // 已完成任务数；relaxed，纯统计
        const bool collect_metrics_ = false;
        std::atomic<uint64_t> submitted_{ 0 }, started_{ 0 }, running_{ 0 };
        std::atomic<uint64_t> queue_wait_ns_{ 0 }, run_ns_{ 0 };
        // queue_.size() 的原子镜像：入队 +1、出队 -1，均在 mu_ 内更新。
        std::atomic<int64_t> queued_{ 0 };
    };

} // namespace util
} // namespace lsm
