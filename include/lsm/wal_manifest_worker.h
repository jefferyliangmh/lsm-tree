// ============================================================================
// 文件：wal_manifest_worker.h —— WAL durable-boundary 的异步 MANIFEST 提交者
//
// 该 worker 由 DB::Impl 所有。它只消费已完成 WAL Sync 且已经预约的 descriptor，
// 不参与 WAL Append/Sync、segment high-water 发布或 MemTable Apply。
// ============================================================================
#pragma once

#include <chrono>
#include <cstdint>
#include <functional>
#include <mutex>
#include <thread>
#include <unordered_map>
#include <vector>

#include "lsm/wal_completion.h"

namespace lsm {

    class WalManifestWorker final {
    public:
        // 一次 callback 对应一次 MANIFEST Append+Sync，可携带同一 generation
        // 当前已 ready 的连续 descriptor 前缀。
        using CommitCallback = std::function<Status(
            const std::vector<WalBoundaryDescriptor>&)>;
        using FailureCallback = std::function<void(const Status&)>;

        explicit WalManifestWorker(WalBoundaryQueue::Limits limits,
            CommitCallback commit, FailureCallback failure = {},
            size_t max_batch_descriptors = 1, uint32_t max_batch_wait_us = 0);
        WalManifestWorker(const WalManifestWorker&) = delete;
        WalManifestWorker& operator=(const WalManifestWorker&) = delete;
        ~WalManifestWorker();

        // 显式启动，允许 DB::Impl 在所有 worker 依赖成员完成构造后再启动线程。
        Status Start();

        // WAL 在不可逆 Sync 前调用；阻塞时只持有队列内部锁，不持有 WAL/DB 热路径锁。
        Status Reserve(size_t accounted_bytes, WalBoundaryQueue::Reservation* reservation);
        Status Reserve(uint64_t generation, size_t accounted_bytes,
            WalBoundaryQueue::Reservation* reservation);

        // 关闭新预约并排空所有已预约 descriptor。调用方应先停止 WAL 生产者/最终 Sync。
        Status StopAndJoin();

        // 发生 DB/WAL 外部 sticky error 时终止队列并唤醒所有 waiter。
        void FailAll(Status error) noexcept;
        void WaitDrained();
        void WaitGenerationDrained(uint64_t generation);
        // 仅在 WAL 已永久关闭该 generation 且其 fence 已排空后调用；
        // 释放 ordinal 连续性记账，避免长期运行数据库的 generation 表无界增长。
        void ForgetDrainedGeneration(uint64_t generation);
        WalBoundaryQueue::Stats GetStats() const noexcept;
        Status GetFailure() const;

    private:
        void Run() noexcept;
        void SetFailure(const Status& error) noexcept;

        WalBoundaryQueue queue_;
        const size_t max_batch_descriptors_;
        const std::chrono::microseconds max_batch_wait_;
        CommitCallback commit_;
        FailureCallback failure_callback_;
        mutable std::mutex lifecycle_mu_;
        mutable std::mutex failure_mu_;
        mutable std::mutex ordinal_mu_;
        std::unordered_map<uint64_t, uint64_t> last_ordinal_by_generation_;
        WalBoundaryDescriptor pending_descriptor_;
        bool has_pending_descriptor_ = false;
        std::thread worker_;
        Status failure_;
        bool started_ = false;
        bool joined_ = false;
    };

} // namespace lsm
