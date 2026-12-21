// ============================================================================
// 文件: include/lsm/scheduler.h
// 模块: 后台任务调度（flush / compaction 双池调度器）
// 职责: 用两个独立的 lsm::util::ThreadPool 把 flush 与 compaction 移出前台写路径。
//
// 设计要点:
//   - flush 池与 compaction 池队列互不共享，两类后台 I/O 可重叠执行。
//   - Submit 非阻塞（队列无界）；Shutdown 后 Submit 返回 false，
//     已入队任务仍执行完（drain 语义）。
//   - QueuedFast 用原子镜像无锁读队列长度，供背压快路径（P1-5）使用。
//   - 通用线程池已提取到 lsm::util::ThreadPool（include/lsm/util/thread_pool.h），
//     与 LSM 领域解耦，可复用。
// 性能相关: 前台 Put 不为后台任务抢锁；池分离让 flush 写盘与 compaction
//           归并/预取流水线重叠（io_overlap_events 统计重叠次数）。
// 注意事项: DB 析构必须先 join 自己的 bg_ 线程再 Shutdown 本调度器，
//           否则任务回调会访问已析构的 DB（成员声明顺序保证）。
// ============================================================================
#pragma once
#include <cstddef>
#include <functional>

#include "lsm/util/thread_pool.h"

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
    // 队列无界，Submit 不阻塞，因此持有 compaction_mu_ 的线程不会反过来等队列。
    // Shutdown 后 Submit 返回 false，已入队任务仍会执行完。
    // ============================================================================
    class BackgroundScheduler {
    public:
        // 功能: 建两个池。flush_threads / compaction_threads 各池线程数（<1 按 1）。
        BackgroundScheduler(int flush_threads, int compaction_threads);
        BackgroundScheduler(int flush_threads, int compaction_threads, bool collect_metrics);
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
        uint64_t FlushCompleted() const noexcept { return flush_.Completed(); }           // flush 已完成任务数
        uint64_t CompactionCompleted() const noexcept { return compaction_.Completed(); } // compaction 已完成任务数
        uint64_t FlushSubmitted() const noexcept { return flush_.Submitted(); }
        uint64_t CompactionSubmitted() const noexcept { return compaction_.Submitted(); }
        uint64_t FlushStarted() const noexcept { return flush_.Started(); }
        uint64_t CompactionStarted() const noexcept { return compaction_.Started(); }
        uint64_t FlushRunning() const noexcept { return flush_.Running(); }
        uint64_t CompactionRunning() const noexcept { return compaction_.Running(); }
        uint64_t FlushQueueWaitNs() const noexcept { return flush_.QueueWaitNs(); }
        uint64_t CompactionQueueWaitNs() const noexcept { return compaction_.QueueWaitNs(); }
        uint64_t FlushRunNs() const noexcept { return flush_.RunNs(); }
        uint64_t CompactionRunNs() const noexcept { return compaction_.RunNs(); }
        uint64_t FlushOldestQueueAgeNs() const { return flush_.OldestQueuedAgeNs(); }
        uint64_t CompactionOldestQueueAgeNs() const { return compaction_.OldestQueuedAgeNs(); }
        uint64_t FlushOldestInflightAgeNs() const { return flush_.OldestInflightAgeNs(); }
        uint64_t CompactionOldestInflightAgeNs() const { return compaction_.OldestInflightAgeNs(); }

    private:
        util::ThreadPool flush_;       // flush 池（默认 1 线程）：消化 immutable memtable
        util::ThreadPool compaction_;  // compaction 池（默认 1 线程）：执行 SST 归并
    };

} // namespace lsm
