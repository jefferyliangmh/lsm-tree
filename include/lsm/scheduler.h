// ============================================================================
// 文件: include/lsm/scheduler.h
// 模块: 后台任务调度（flush / compaction 线程池）
// 职责: 提供两个独立的固定线程池，把 flush 与 compaction 移出前台写路径。
//
// 设计要点:
//   - flush 池与 compaction 池队列互不共享，两类后台 I/O 可重叠执行。
//   - Submit 非阻塞（队列无界）；Shutdown 后 Submit 返回 false，
//     已入队任务仍执行完（drain 语义）。
//   - QueuedFast 用原子镜像无锁读队列长度，供背压快路径（P1-5）使用。
// 性能相关: 前台 Put 不为后台任务抢锁；池分离让 flush 写盘与 compaction
//           归并/预取流水线重叠（io_overlap_events 统计重叠次数）。
// 注意事项: DB 析构必须先 join 自己的 bg_ 线程再 Shutdown 本调度器，
//           否则任务回调会访问已析构的 DB（成员声明顺序保证）。
// ============================================================================
#pragma once
#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <mutex>
#include <queue>
#include <string>
#include <thread>
#include <vector>

namespace lsm {

    // ============================================================================
    // 并发模型（flush / compaction 流水线）
    //
    // 两个互不共享队列的线程池：
    //   - flush 池：消化 immutable memtable。任务之间再用 flush_mu_ 串行，
    //     保证 WAL 代际按从旧到新刷盘。默认 1 个线程。
    //   - compaction 池：执行归并。同一 DB 同时只允许一个 compaction
    //     （compaction_mu_），避免两份任务选中同一批 SST。
    //
    // 因为池是分开的，flush 写新 SST 与 compaction 的异步预取/归并可以重叠，
    // 前台 Put 只受 immutable 队列和 compaction backlog 背压，不跟归并共用一把大锁。
    //
    // 背压：
    //   - immutable_mems >= immutable_slowdown_threshold 且 L0 文件数
    //     >= max(level0_trigger*2, 4)：写路径短睡；L0 健康时不睡
    //   - immutable_mems >= immutable_stop_threshold：写路径等待 flush
    //   - compaction 排队 + 在途 >= max_compaction_backlog：写路径再短睡
    //
    // 队列无界，Submit 不阻塞，因此持有 compaction_mu_ 的线程不会反过来等队列。
    // Shutdown 后 Submit 返回 false，已入队任务仍会执行完。
    // ============================================================================
    class ThreadPool {
    public:
        // 功能: 创建并启动 threads 个工作线程。参数: threads 线程数（<1 按 1）；
        // name 池名（诊断用）。线程安全: 构造本身非并发；构造完成后各方法可并发。
        ThreadPool(int threads, std::string name);
        // 功能: 等价 Shutdown()：置停止位、唤醒并 join 全部线程（drain 已入队任务）。
        ~ThreadPool();

        ThreadPool(const ThreadPool&) = delete;
        ThreadPool& operator=(const ThreadPool&) = delete;

        // 功能: 任务入队并唤醒一个工作者。参数: fn 无参回调（在池线程执行）。
        // 返回: true 已入队；false 池已 Shutdown（任务被丢弃，调用方需处理）。
        // 线程安全: 可并发；mu_ 保护队列，入队不阻塞（队列无界）。
        bool Submit(std::function<void()> fn);
        // 功能: 置停止位、notify_all、join 所有线程后清空线程表。
        // 已入队任务仍会执行完；可重复调用（幂等，join 前检查 joinable）。
        // 线程安全: 可与 Submit 并发（后者返回 false）。
        void Shutdown();

        // 功能: 加锁读精确队列长度（个）。用于统计快照；热路径请用 QueuedFast。
        size_t Queued() const;
        // ★ 无锁读：队列长度只用于背压判定（阈值比较），允许瞬时偏差。
        // 写路径每次 Put 都读它，不该为此抢线程池的 mu_。
        size_t QueuedFast() const noexcept {
            const int64_t n = queued_.load(std::memory_order_relaxed);
            return n > 0 ? static_cast<size_t>(n) : 0;
        }
        // 功能: 已完成任务累计数（次）。relaxed 读：仅统计用途，无需同步语义。
        uint64_t Completed() const noexcept {
            return completed_.load(std::memory_order_relaxed);
        }

    private:
        // 功能: 工作线程主循环：cv 等待（停止或队列非空）→ 取队首任务 →
        // 锁外执行 → completed_ +1；停止且队列空时退出（drain 语义）。
        void Worker();

        std::string name_;                          // 池名（构造后不变，只读）
        mutable std::mutex mu_;                     // 保护 queue_/stopping_；mutable 供 const 查询加锁
        std::condition_variable cv_;                // 任务到达/停止时唤醒工作者
        std::queue<std::function<void()>> queue_;   // 待执行任务 FIFO；受 mu_ 保护
        std::vector<std::jthread> threads_;         // 工作线程表（jthread：析构自动 request_stop+join 兜底）
        bool stopping_ = false;                     // 停止位；受 mu_ 保护，置位后 Submit 拒绝
        std::atomic<uint64_t> completed_{ 0 };      // 已完成任务数（次）；relaxed，纯统计
        // queue_.size() 的原子镜像：入队 +1、出队 -1，均在 mu_ 内更新。
        // 读侧 relaxed：只用于阈值比较，允许瞬时偏差，不承载数据同步。
        std::atomic<int64_t> queued_{ 0 };
    };

    // 双池调度器：flush 与 compaction 各一个 ThreadPool，互不共享队列。
    // 任务体内部的串行化（flush_mu_ / compaction_mu_）由 DB 负责，本类只管排队执行。
    class BackgroundScheduler {
    public:
        // 功能: 建两个池。参数: flush_threads / compaction_threads 各池线程数（个，<1 按 1）。
        BackgroundScheduler(int flush_threads, int compaction_threads);
        // 功能: 依次 Shutdown 两个池（先 flush 后 compaction），drain 已入队任务。
        ~BackgroundScheduler();

        BackgroundScheduler(const BackgroundScheduler&) = delete;
        BackgroundScheduler& operator=(const BackgroundScheduler&) = delete;

        // 功能: flush 任务入队。返回 false 表示池已关闭。可并发。
        bool ScheduleFlush(std::function<void()> fn);
        // 功能: compaction 任务入队。返回 false 表示池已关闭。可并发。
        bool ScheduleCompaction(std::function<void()> fn);
        // 功能: 关闭两池并 join 全部线程。可重复调用。
        void Shutdown();

        size_t FlushQueued() const { return flush_.Queued(); }                            // flush 精确队列长度（加锁）
        size_t CompactionQueued() const { return compaction_.Queued(); }                  // compaction 精确队列长度（加锁）
        size_t FlushQueuedFast() const noexcept { return flush_.QueuedFast(); }           // flush 队列长度无锁读（背压用）
        size_t CompactionQueuedFast() const noexcept { return compaction_.QueuedFast(); } // compaction 队列长度无锁读（背压用）
        uint64_t FlushCompleted() const noexcept { return flush_.Completed(); }           // flush 已完成任务数（次）
        uint64_t CompactionCompleted() const noexcept { return compaction_.Completed(); } // compaction 已完成任务数（次）

    private:
        ThreadPool flush_;       // flush 池（默认 1 线程）：消化 immutable memtable
        ThreadPool compaction_;  // compaction 池（默认 1 线程）：执行 SST 归并
    };

} // namespace lsm
