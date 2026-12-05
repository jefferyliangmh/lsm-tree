// ============================================================================
// 文件: src/scheduler.cpp
// 模块: 后台任务调度（线程池 + flush/compaction 双池调度器）
// 职责: 为 DB 提供 flush 与 compaction 两条互不干扰的后台执行流水线。
//
// 设计要点:
//   - 双池分离: flush 池消化 immutable memtable，compaction 池执行归并；
//     队列不共享，flush 写新 SST 与 compaction 归并 I/O 可重叠，前台 Put
//     只受背压约束，不与归并共用大锁。
//   - 无界队列: Submit 不阻塞——持锁者（如 compaction_mu_）投单不会反等
//     队列，杜绝锁序死锁；任务量由 DB 侧 in-flight CAS 去重控制。
//   - queued_ 原子镜像: 背压快路径（P1-5）用 QueuedFast 无锁读队列长度，
//     避免每次 Put 抢线程池 mu_。
//   - 优雅关闭: Shutdown 置 stopping_ 后 notify_all，已入队任务仍执行完，
//     join 全部线程；重复 Shutdown 幂等。
// 性能相关: flush_threads/compaction_threads 默认各 1；线程数决定 P1-4
//           并行构建上限与归并吞吐。
// 注意事项: 任务函数自身抛异常会逃逸 Worker（DB 侧工单已自带 try/catch
//           兜底）；池不保证任务顺序语义——顺序性由 DB 侧 flush_mu_/
//           compaction_mu_ 与串行提交保证。
// ============================================================================
#include "lsm/scheduler.h"

#include <cstdio>
#include <utility>

namespace lsm {

    // 功能: 创建线程池并立即启动 threads 个工作线程。
    // 参数: threads 线程数（<1 时钳到 1，保证池可用）；name 池名（诊断用）。
    // 线程安全: 构造期单线程；构造完成后 Submit/Queued 可并发。
    ThreadPool::ThreadPool(int threads, std::string name) : name_(std::move(name)) {
        if (threads < 1) threads = 1;
        threads_.reserve(static_cast<size_t>(threads));
        // 循环意图: 每线程跑同一个 Worker 消费循环，靠队列互斥分单。
        for (int i = 0; i < threads; ++i)
            threads_.emplace_back([this] { Worker(); });
    }

    // 析构兜底关闭：保证线程全部 join，不泄漏。
    ThreadPool::~ThreadPool() { Shutdown(); }

    // 功能: 投递任务。返回 true 已入队；false 池已关闭（调用方需回滚
    //       in-flight 标志）。入队即返回，不等待执行。
    // 原理: 无界队列 + 短临界区，Submit 永不阻塞；queued_ 在 mu_ 内同步
    //       递增，是 QueuedFast 无锁读的数据源。
    // 线程安全: 可并发。
    bool ThreadPool::Submit(std::function<void()> fn) {
        {
            std::lock_guard lk(mu_);
            // 关闭分支: 拒收新任务，但已入队的仍会执行完（见 Worker）。
            if (stopping_) return false;
            queue_.push(std::move(fn));
            queued_.fetch_add(1, std::memory_order_relaxed);
        }
        cv_.notify_one();
        return true;
    }

    // 功能: 关闭池：置 stopping_ → 唤醒全部工作线程 → join → 清空线程表。
    // 原理: 先排空已入队任务再退出（Worker 谓词保证），保证 DB 析构时
    //       不丢已接受的后台工作；重复调用幂等（joinable 判断防二次 join）。
    // 线程安全: 可与 Submit 并发（Submit 会失败返回）；不可与自身并发。
    void ThreadPool::Shutdown() {
        {
            std::lock_guard lk(mu_);
            if (stopping_) {
                // 仍可能有线程没 join（重复 Shutdown）。
            } else {
                stopping_ = true;
            }
        }
        cv_.notify_all();
        // 循环意图: 逐个 join；joinable 过滤已 join 的线程（幂等关键）。
        for (auto& t : threads_) {
            if (t.joinable()) t.join();
        }
        threads_.clear();
    }

    // 功能: 加锁读精确队列长度（慢路径/统计用）；快路径见 QueuedFast。
    size_t ThreadPool::Queued() const {
        std::lock_guard lk(mu_);
        return queue_.size();
    }

    // 功能: 工作线程主循环：等待任务 → 锁内取单 → 锁外执行 → 计数。
    // 原理: 执行 fn() 时不持 mu_，长任务不阻塞投单/取单；谓词等待防丢通知
    //       与伪唤醒。终止条件: 队列空且 stopping_（先排空再退，不丢任务）。
    // 线程安全: 每线程一份；队列访问全部在 mu_ 内。
    void ThreadPool::Worker() {
        while (true) {
            std::function<void()> fn;
            {
                std::unique_lock lk(mu_);
                cv_.wait(lk, [this] { return stopping_ || !queue_.empty(); });
                if (queue_.empty()) {
                    // 分支: 醒来但没活——关闭则退出；否则是伪唤醒，继续等。
                    if (stopping_) return;
                    continue;
                }
                fn = std::move(queue_.front());
                queue_.pop();
                // 镜像递减与入队递增对称，均在 mu_ 内，QueuedFast 允许瞬时偏差。
                queued_.fetch_sub(1, std::memory_order_relaxed);
            }
            // 异常兜底：DB 侧工单已自带 try/catch，这里是最后一道防线——
            // 任务异常若逃逸线程函数会直接 std::terminate（0xc0000409）。
            // 记录后继续消费队列（单任务失败不应拖垮整个池）。
            try {
                fn();
            } catch (const std::exception& e) {
                std::fprintf(stderr, "[lsm] pool %s task exception: %s\n",
                    name_.c_str(), e.what());
            } catch (...) {
                std::fprintf(stderr, "[lsm] pool %s task unknown exception\n", name_.c_str());
            }
            completed_.fetch_add(1, std::memory_order_relaxed);
        }
    }

    // 功能: 构造双池调度器。flush_threads/compaction_threads 默认各 1；
    //       两池独立队列，互不抢锁（并发模型见 scheduler.h 头注释）。
    BackgroundScheduler::BackgroundScheduler(int flush_threads, int compaction_threads)
        : flush_(flush_threads, "lsm-flush"),
          compaction_(compaction_threads, "lsm-compact") {}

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
