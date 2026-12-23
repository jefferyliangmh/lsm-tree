// ============================================================================
// 文件: benchmarks/bench_stats.h
// 模块: DB 测量基准的静止维护快照辅助
// 目的: 把弱一致轮询与静止快照边界统一起来，防止把单次弱快照误当作排空证明。
// 约束: 调用本函数前，调用方必须停止并 join 所有前台 DB/WAL 操作线程。
// ============================================================================
#pragma once

#include <chrono>
#include <cstdio>
#include <thread>
#include <utility>

#include "lsm/db.h"

namespace bench {

inline bool IsMaintenanceIdle(const lsm::Stats& stats) noexcept {
    return stats.immutable_memtables == 0 &&
        stats.flush_backlog_depth == 0 && stats.flush_tasks_inflight == 0 &&
        stats.compaction_backlog_depth == 0 && stats.compaction_tasks_inflight == 0 &&
        stats.pending_compaction_bytes == 0 &&
        stats.flush_queue_oldest_age_ns == 0 &&
        stats.compaction_queue_oldest_age_ns == 0 &&
        stats.flush_inflight_oldest_age_ns == 0 &&
        stats.compaction_inflight_oldest_age_ns == 0 &&
        stats.flush_tasks_submitted == stats.flush_tasks_started &&
        stats.flush_tasks_started == stats.scheduler_flush_tasks &&
        stats.compaction_tasks_submitted == stats.compaction_tasks_started &&
        stats.compaction_tasks_started == stats.scheduler_compaction_tasks;
}

inline bool WaitForMaintenanceIdle(lsm::DB& db, const char* label,
    lsm::Stats* snapshot,
    std::chrono::milliseconds timeout = std::chrono::seconds(30),
    unsigned required_stable_observations = 3) {
    if (!snapshot || timeout.count() <= 0 || required_stable_observations == 0)
        return false;

    const auto deadline = std::chrono::steady_clock::now() + timeout;
    lsm::Stats last;
    unsigned stable_observations = 0;
    do {
        last = db.GetStats();
        if (IsMaintenanceIdle(last)) {
            ++stable_observations;
            if (stable_observations >= required_stable_observations) {
                // true 只改变采样器的快照标记，不会暂停工作线程；
                // 因此必须再次核对静止条件，不能盲信前面的弱一致轮询。
                lsm::Stats settled = db.GetStats(true);
                if (!settled.weakly_consistent && IsMaintenanceIdle(settled)) {
                    *snapshot = std::move(settled);
                    return true;
                }
                last = std::move(settled);
                stable_observations = 0;
            }
        } else {
            stable_observations = 0;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    } while (std::chrono::steady_clock::now() < deadline);

    *snapshot = std::move(last);
    std::fprintf(stderr,
        "%s maintenance did not quiesce within %lldms: weak_snapshot=%d "
        "pending=%llu immutable=%zu flush_backlog=%zu flush_inflight=%zu "
        "flush_submitted/started/completed=%llu/%llu/%llu "
        "compaction_backlog=%zu compaction_inflight=%zu "
        "compaction_submitted/started/completed=%llu/%llu/%llu\n",
        label ? label : "DB", static_cast<long long>(timeout.count()),
        snapshot->weakly_consistent ? 1 : 0,
        static_cast<unsigned long long>(snapshot->pending_compaction_bytes),
        snapshot->immutable_memtables,
        snapshot->flush_backlog_depth, snapshot->flush_tasks_inflight,
        static_cast<unsigned long long>(snapshot->flush_tasks_submitted),
        static_cast<unsigned long long>(snapshot->flush_tasks_started),
        static_cast<unsigned long long>(snapshot->scheduler_flush_tasks),
        snapshot->compaction_backlog_depth, snapshot->compaction_tasks_inflight,
        static_cast<unsigned long long>(snapshot->compaction_tasks_submitted),
        static_cast<unsigned long long>(snapshot->compaction_tasks_started),
        static_cast<unsigned long long>(snapshot->scheduler_compaction_tasks));
    return false;
}

} // namespace bench
