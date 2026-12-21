// ============================================================================
// 文件: src/scheduler.cpp
// 模块: 后台任务调度（flush/compaction 双池调度器）
// 职责: 为 DB 提供 flush 与 compaction 两条互不干扰的后台执行流水线，
//       底层线程池复用 lsm::util::ThreadPool（见 src/util/thread_pool.cpp）。
//
// 设计要点:
//   - 双池分离: flush 池消化 immutable memtable，compaction 池执行归并；
//     队列不共享，flush 写新 SST 与 compaction 归并 I/O 可重叠。
//   - 无界队列: Submit 不阻塞——持锁者投单不会反等队列，杜绝锁序死锁。
//   - 任务顺序性由 DB 侧 flush_mu_/compaction_mu_ 与串行提交保证。
// ============================================================================
#include "lsm/scheduler.h"

#include <utility>

namespace lsm {

    // 功能: 构造双池调度器。flush_threads/compaction_threads 默认各 1。
    BackgroundScheduler::BackgroundScheduler(int flush_threads, int compaction_threads)
        : BackgroundScheduler(flush_threads, compaction_threads, false) {}

    BackgroundScheduler::BackgroundScheduler(int flush_threads, int compaction_threads,
        bool collect_metrics)
        : flush_(flush_threads, "lsm-flush", collect_metrics),
          compaction_(compaction_threads, "lsm-compact", collect_metrics) {}

    // 析构兜底关闭两池。
    BackgroundScheduler::~BackgroundScheduler() { Shutdown(); }

    // 功能: 向 flush 池投单；false 表示已关闭（DB 侧回滚 in-flight）。
    bool BackgroundScheduler::ScheduleFlush(std::function<void()> fn) {
        return flush_.Submit(std::move(fn));
    }

    // 功能: 向 compaction 池投单；语义同上。
    bool BackgroundScheduler::ScheduleCompaction(std::function<void()> fn) {
        return compaction_.Submit(std::move(fn));
    }

    // 功能: 顺序关闭两池（先 flush 后 compaction）；各自排空已入队任务。
    void BackgroundScheduler::Shutdown() {
        flush_.Shutdown();
        compaction_.Shutdown();
    }

} // namespace lsm
