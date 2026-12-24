#include "lsm/wal_manifest_worker.h"

#include <algorithm>
#include <exception>
#include <limits>
#include <string>
#include <stdexcept>
#include <utility>

namespace lsm {

    WalManifestWorker::WalManifestWorker(WalBoundaryQueue::Limits limits,
        CommitCallback commit, FailureCallback failure, size_t max_batch_descriptors,
        uint32_t max_batch_wait_us)
        : queue_(limits),
          max_batch_descriptors_((std::min)(max_batch_descriptors, limits.max_descriptors)),
          max_batch_wait_(max_batch_wait_us),
          commit_(std::move(commit)), failure_callback_(std::move(failure)) {
        if (!commit_) throw std::invalid_argument("WAL manifest worker requires a commit callback");
        if (max_batch_descriptors == 0)
            throw std::invalid_argument("WAL manifest worker batch limit must be nonzero");
        if (max_batch_wait_us > 5000)
            throw std::invalid_argument("WAL manifest worker batch wait must not exceed 5000us");
    }

    WalManifestWorker::~WalManifestWorker() {
        try { (void)StopAndJoin(); }
        catch (...) { FailAll(Status(Code::kIOError)); }
    }

    Status WalManifestWorker::Start() {
        std::lock_guard<std::mutex> lock(lifecycle_mu_);
        if (started_) return Status::InvalidArgument("WAL manifest worker already started");
        if (joined_) return Status::InvalidArgument("WAL manifest worker already stopped");
        try {
            worker_ = std::thread([this] { Run(); });
            started_ = true;
            return Status::OK();
        }
        catch (...) {
            const Status error(Code::kIOError, "failed to start WAL manifest worker");
            SetFailure(error);
            queue_.FailAll(error);
            return error;
        }
    }

    Status WalManifestWorker::Reserve(size_t accounted_bytes,
        WalBoundaryQueue::Reservation* reservation) {
        return queue_.Reserve(accounted_bytes, reservation);
    }

    Status WalManifestWorker::Reserve(uint64_t generation, size_t accounted_bytes,
        WalBoundaryQueue::Reservation* reservation) {
        return queue_.Reserve(generation, accounted_bytes, reservation);
    }

    Status WalManifestWorker::StopAndJoin() {
        std::lock_guard<std::mutex> lock(lifecycle_mu_);
        if (joined_) return GetFailure();
        queue_.Close();
        if (worker_.joinable()) worker_.join();
        joined_ = true;
        // DB 调用此方法时 WAL 生产者应已退出；WaitDrained 额外验证 reservation
        // 没有跨越 worker 生命周期遗留。正在 Sync 的预约可在 Close 后正常 Publish。
        queue_.WaitDrained();
        return GetFailure();
    }

    void WalManifestWorker::FailAll(Status error) noexcept {
        if (error.ok()) error = Status(Code::kIOError);
        SetFailure(error);
        queue_.FailAll(error);
        try {
            if (failure_callback_) failure_callback_(error);
        }
        catch (...) {}
    }

    void WalManifestWorker::WaitDrained() { queue_.WaitDrained(); }

    void WalManifestWorker::WaitGenerationDrained(uint64_t generation) {
        queue_.WaitGenerationDrained(generation);
    }

    void WalManifestWorker::ForgetDrainedGeneration(uint64_t generation) {
        if (generation == 0) return;
        // 先等待 queue 将该 generation 的 Reserved/Queued/InFlight 全部结算。
        // Run() 在 CompleteBatch 释放 outstanding 前已写入最后 ordinal；
        // ordinal_mu_ 同时保护 worker 更新和本处 erase，避免与新 generation 交错。
        queue_.WaitGenerationDrained(generation);
        std::lock_guard<std::mutex> lock(ordinal_mu_);
        last_ordinal_by_generation_.erase(generation);
    }

    WalBoundaryQueue::Stats WalManifestWorker::GetStats() const noexcept {
        return queue_.GetStats();
    }

    Status WalManifestWorker::GetFailure() const {
        std::lock_guard<std::mutex> lock(failure_mu_);
        return failure_;
    }

    void WalManifestWorker::SetFailure(const Status& error) noexcept {
        try {
            std::lock_guard<std::mutex> lock(failure_mu_);
            if (failure_.ok()) failure_ = error.ok() ? Status(Code::kIOError) : error;
        }
        catch (...) {}
    }

    void WalManifestWorker::Run() noexcept {
        const auto publish_queue_failure = [this](const Status& error) noexcept {
            if (error.ok()) return;
            SetFailure(error);
            try {
                if (failure_callback_) failure_callback_(error);
            }
            catch (...) {}
        };
        try {
            // 该 vector 只由 worker 线程使用，并在进入循环前一次性预留队列
            // 最大容量。批内 descriptor 的 move 不会在每次提交时扩容。
            std::vector<WalBoundaryDescriptor> batch;
            batch.reserve(max_batch_descriptors_);

            for (;;) {
                batch.clear();
                if (has_pending_descriptor_) {
                    batch.push_back(std::move(pending_descriptor_));
                    pending_descriptor_ = WalBoundaryDescriptor{};
                    has_pending_descriptor_ = false;
                }
                else {
                    WalBoundaryDescriptor first;
                    if (!queue_.WaitPop(&first)) {
                        const Status queue_failure = queue_.GetFailure();
                        if (!queue_failure.ok()) publish_queue_failure(queue_failure);
                        break;
                    }
                    batch.push_back(std::move(first));
                }

                const uint64_t generation = batch.front().generation;
                // Ready-prefix：先立即消费已经发布的连续前缀。若同一 generation
                // 还有其他 reservation 正处于 WAL Sync/发布阶段，可选地等待到一个
                // 绝对 deadline；单写者/单 descriptor 不等待，避免空付延迟。
                const auto batch_deadline = std::chrono::steady_clock::now() + max_batch_wait_;
                while (batch.size() < max_batch_descriptors_) {
                    WalBoundaryDescriptor next;
                    if (!queue_.TryPop(&next)) {
                        if (max_batch_wait_.count() == 0 ||
                            !queue_.HasOutstandingGenerationBeyond(generation, batch.size()))
                            break;
                        // 单次绝对 deadline，不按每个 descriptor 重新计时；超时后
                        // 必须提交当前 batch，不能让后续写者无限延长 strict waiter。
                        if (!queue_.WaitPopUntil(batch_deadline, generation,
                                batch.size(), &next)) break;
                    }
                    if (next.generation != generation) {
                        pending_descriptor_ = std::move(next);
                        has_pending_descriptor_ = true;
                        break;
                    }
                    batch.push_back(std::move(next));
                }

                const Status queue_failure = queue_.GetFailure();
                if (!queue_failure.ok()) {
                    publish_queue_failure(queue_failure);
                    return;
                }

                Status result;
                try {
                    if (generation == 0 || batch.front().ordinal == 0) {
                        result = Status::Corruption(
                            "WAL boundary descriptor has no generation/ordinal");
                    }
                    else {
                        // 所有 WAL Sync 路径必须在 ordinal 线性化区间内完成 Sync
                        // 与 Publish。worker 在整个 batch callback 前验证 ordinal
                        // 连续，不允许一个 MANIFEST edit 跨过缺号或重排边界。
                        uint64_t expected = 0;
                        {
                            std::lock_guard<std::mutex> ordinal_lock(ordinal_mu_);
                            auto [it, inserted] = last_ordinal_by_generation_.try_emplace(
                                generation, 0);
                            (void)inserted;
                            expected = it->second;
                        }
                        for (const auto& descriptor : batch) {
                            if (descriptor.generation != generation ||
                                expected == (std::numeric_limits<uint64_t>::max)() ||
                                descriptor.ordinal != expected + 1) {
                                result = Status::Corruption(
                                    "WAL durable-boundary batch ordinal is missing or out of order");
                                break;
                            }
                            expected = descriptor.ordinal;
                        }
                        if (result.ok()) {
                            result = commit_(batch);
                        }
                        if (result.ok()) {
                            // 只有 callback 成功、且 batch 仍处于 outstanding 时才推进
                            // 该 generation 的 ordinal。ForgetDrainedGeneration 必须先等
                            // queue fence，因此不能在此更新前删除正在使用的状态。
                            std::lock_guard<std::mutex> ordinal_lock(ordinal_mu_);
                            const auto it = last_ordinal_by_generation_.find(generation);
                            if (it == last_ordinal_by_generation_.end()) {
                                result = Status::Corruption(
                                    "WAL generation ordinal state was forgotten before its fence drained");
                            }
                            else {
                                it->second = expected;
                            }
                        }
                    }
                }
                catch (const std::exception& error) {
                    result = Status::IOError(std::string("WAL manifest worker callback threw: ") +
                        error.what());
                }
                catch (...) {
                    result = Status::IOError("WAL manifest worker callback threw");
                }

                if (!result.ok()) {
                    // 先发布 worker sticky failure，再唤醒 token waiter；这样 waiter
                    // 观察到终态时，DB/worker 的错误状态也已经可见，不存在通知竞态。
                    SetFailure(result);
                    // DB owner 的 sticky state 也必须先于 token 通知生效；严格写者
                    // 被唤醒后即可观察到同一失败，不会在短暂窗口继续尝试后继写入。
                    try {
                        if (failure_callback_) failure_callback_(result);
                    }
                    catch (...) {}
                    // MANIFEST edit 覆盖整批 descriptors；失败/不确定时当前批次
                    // 与所有后继 descriptor 统一 fail-closed，不能部分完成 waiter。
                    queue_.CompleteBatch(batch, result);
                    return;
                }
                queue_.CompleteBatch(batch, Status::OK());
            }
        }
        catch (...) {
            const Status error(Code::kIOError, "WAL manifest worker terminated unexpectedly");
            SetFailure(error);
            // 与正常 callback 失败保持相同发布顺序：先冻结 DB owner，再唤醒
            // token waiter，避免异常退出时出现短暂的后续写入准入窗口。
            try {
                if (failure_callback_) failure_callback_(error);
            }
            catch (...) {}
            queue_.FailAll(error);
        }
        pending_descriptor_ = WalBoundaryDescriptor{};
        has_pending_descriptor_ = false;
    }

} // namespace lsm
