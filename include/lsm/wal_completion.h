// ============================================================================
// 文件：wal_completion.h —— WAL 物理组完成状态与 durable-boundary 有界队列
//
// 职责：为 WAL Sync 与 MANIFEST durable-boundary 提交解耦提供独立的完成令牌、
//       Sync 前资源预约、Sync 后无分配发布，以及可观察的 outstanding 生命周期。
//
// 重要约束：
//   1. 一个物理 WAL group 对应一个 WalGroupCompletion 和一个 descriptor；
//   2. 资源预约必须先于不可逆 WAL Sync；
//   3. Reservation::Publish() 只移动固定大小对象，不分配内存，且不返回失败；
//   4. outstanding 统计覆盖 reserved、queued 和 worker in-flight，不仅是队列深度；
//   5. worker 失败时，所有已 Sync 的未完成令牌以 FailedUncertain 结束；
//   6. 取消尚未 Sync 的预约以 FailedBeforeSync 结束，所有等待者均被唤醒。
//
// 本文件只定义协议对象，不执行 WAL I/O 或 MANIFEST I/O。队列采用固定槽位环形
// 缓冲，容量与字节预算在构造时确定；消费端应由单一 ManifestWorker 驱动。
// ============================================================================
#pragma once

#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <vector>
#include <unordered_map>

#include "lsm/status.h"

namespace lsm {

    enum class WalGroupCompletionState : uint8_t {
        kReserved = 0,
        kWalSynced,
        kBoundaryCommitted,
        kFailedBeforeSync,
        kFailedUncertain,
    };

    // 一个物理 WAL group 的共享完成令牌。严格写入者可持有同一个 shared_ptr，
    // 在 WAL leader 释放后各自等待；token 不持有 CAS node、文件句柄或 DB 临时对象。
    class WalGroupCompletion final {
    public:
        WalGroupCompletion() = default;
        WalGroupCompletion(const WalGroupCompletion&) = delete;
        WalGroupCompletion& operator=(const WalGroupCompletion&) = delete;

        // 仅允许 Reserved -> WalSynced；重复调用或终态覆盖均返回 false。
        bool MarkWalSynced() noexcept;
        // 仅允许 WalSynced -> BoundaryCommitted。调用者必须已确认 MANIFEST Sync 成功，
        // 或已确认存在覆盖本 boundary 的、更高且已持久化成功的 boundary。
        bool MarkBoundaryCommitted() noexcept;
        // 仅允许 Reserved -> FailedBeforeSync。适用于确认没有发生不可逆 WAL Sync 的路径。
        bool FailBeforeSync(const Status& error) noexcept;
        // 允许 Reserved/WalSynced -> FailedUncertain；终态保持不可覆盖。
        // 对于 Sync 进行中或 MANIFEST 提交结果不确定的路径，必须使用此失败类别。
        bool FailUncertain(const Status& error) noexcept;

        // 等待任一终态。多个 waiter 获得完全一致的结果；虚假唤醒由谓词处理。
        Status Wait();
        WalGroupCompletionState state() const noexcept;
        bool terminal() const noexcept;

    private:
        static bool IsTerminal(WalGroupCompletionState state) noexcept;
        mutable std::mutex mutex_;
        std::condition_variable cv_;
        WalGroupCompletionState state_ = WalGroupCompletionState::kReserved;
        Status result_;
    };

    // 发布给 ManifestWorker 的不可变边界描述。worker 不需要重新读取 WAL 活动文件状态。
    struct WalBoundaryDescriptor final {
        uint64_t generation = 0;
        uint32_t segment = 0;
        uint64_t durable_size = 0;
        uint64_t last_sequence = 0;
        uint64_t ordinal = 0;
        std::shared_ptr<WalGroupCompletion> completion;

    public:
        // 仅供队列内部校验槽位代际；调用方不得修改。
        size_t reservation_slot_ = static_cast<size_t>(-1);
        uint64_t reservation_epoch_ = 0;
    };

    // 预留式、有界 durable-boundary 队列。
    // Reserve() 在 Sync 前取得数量槽和字节额度；Publish() 在 Sync 成功后把保留槽转为
    // queued descriptor。所有槽位及环形索引在构造期分配，Publish 不需要扩容。
    class WalBoundaryQueue final {
    public:
        struct Limits {
            size_t max_descriptors = 256;
            size_t max_bytes = 256 * 1024;
        };

        struct Stats {
            size_t outstanding_descriptors = 0; // reserved + queued + in-flight
            size_t outstanding_bytes = 0;
            size_t queued_descriptors = 0;
            size_t reserved_descriptors = 0;     // 包含正在分配 completion token 的预约
            size_t in_flight_descriptors = 0;
            size_t peak_outstanding_descriptors = 0;
            size_t peak_outstanding_bytes = 0;
            uint64_t reservation_successes = 0;
            uint64_t reservation_failures = 0;
            uint64_t reservation_waits = 0;
            uint64_t published_descriptors = 0;
            uint64_t completed_descriptors = 0;
            uint64_t failed_descriptors = 0;
            // Durable-boundary worker 观测。一次成功回调可能因为 boundary 已被
            // 已提交前缀覆盖而不产生新 Edit；真实 VersionEdit 次数由 DB 单独统计。
            uint64_t boundary_completion_batches = 0;
            uint64_t boundary_committed_descriptors = 0;
            uint64_t batched_descriptors = 0;
            size_t max_descriptors_per_batch = 0;
            uint64_t boundary_batch_failures = 0;
            // Worker 的有界 ready-prefix 等待诊断；只统计实际调用 timed wait 的次数与时长。
            uint64_t timed_wait_calls = 0;
            uint64_t timed_wait_timeouts = 0;
            uint64_t timed_wait_ns = 0;
            bool closed = false;
            bool failed = false;
        };

        class Reservation final {
        public:
            Reservation() noexcept = default;
            ~Reservation();
            Reservation(Reservation&& other) noexcept;
            Reservation& operator=(Reservation&& other) noexcept;
            Reservation(const Reservation&) = delete;
            Reservation& operator=(const Reservation&) = delete;

            explicit operator bool() const noexcept { return active_; }
            std::shared_ptr<WalGroupCompletion> completion() const noexcept { return completion_; }

            // Sync 成功后的唯一发布入口。该方法消费 reservation；成功路径无堆分配、
            // 无队列扩容、无“队列满”返回分支。若 worker 已 sticky-failed，token 被
            // 标记为 FailedUncertain 并释放额度，strict caller 仍不会被错误确认成功。
            void Publish(uint64_t generation, uint32_t segment,
                uint64_t durable_size, uint64_t last_sequence, uint64_t ordinal) noexcept;

            // 明确取消尚未 Sync 的预约。未显式调用时，析构函数执行同样的取消操作。
            void Cancel(Status error = Status(Code::kIOError)) noexcept;
            // Append/Flush/Sync 已产生可能的持久化副作用时，用 uncertain 终态释放预约。
            void FailUncertain(Status error) noexcept;

        public:
            // 不透明共享状态类型，仅为 Reservation 与队列实现共享生命周期。
            struct SharedState;

        private:
            Reservation(std::shared_ptr<SharedState> state, size_t slot,
                uint64_t epoch, uint64_t generation,
                std::shared_ptr<WalGroupCompletion> completion) noexcept;
            void Reset() noexcept;

            std::shared_ptr<SharedState> state_;
            std::shared_ptr<WalGroupCompletion> completion_;
            size_t slot_ = static_cast<size_t>(-1);
            uint64_t epoch_ = 0;
            uint64_t generation_ = 0;
            bool active_ = false;
            friend class WalBoundaryQueue;
        };

        explicit WalBoundaryQueue(Limits limits);
        WalBoundaryQueue(const WalBoundaryQueue&) = delete;
        WalBoundaryQueue& operator=(const WalBoundaryQueue&) = delete;
        ~WalBoundaryQueue();

        // 预约会在资源不足时等待。等待期间不应持有 WAL mu_/io_mu_、CAS pool 锁或 DB
        // memtable_mu_。accounted_bytes 必须包含 descriptor/token 等需要受预算约束的
        // 逻辑占用；单个预约超过总预算则立即拒绝，不会进入永久等待。
        Status Reserve(size_t accounted_bytes, Reservation* reservation);
        // Generation-aware reservation. Its slot contributes to that generation's outstanding fence from before WAL Sync until terminal completion.
        Status Reserve(uint64_t generation, size_t accounted_bytes, Reservation* reservation);

        // ManifestWorker 单消费者使用：取出一个 descriptor；正常 Close 后会先排空
        // 所有已预约任务再返回 false。FailAll 后立即返回 false。
        bool WaitPop(WalBoundaryDescriptor* descriptor);
        // 在绝对 deadline 前等待下一个已发布 descriptor。返回 false 表示 deadline 到期、
        // 队列失败或已关闭且所有 reservation 均已发布/结算；不会延长 deadline。
        bool WaitPopUntil(std::chrono::steady_clock::time_point deadline,
            uint64_t generation, size_t in_batch, WalBoundaryDescriptor* descriptor);
        // 检查当前 generation 是否存在当前 batch 之外的 outstanding descriptor。
        // 这样单写者/单 descriptor 情况不会为不可能形成的 batch 支付等待窗口。
        bool HasOutstandingGenerationBeyond(uint64_t generation, size_t in_batch) const noexcept;
        // 非阻塞取出当前已发布队列头。worker 用它 drain 已 ready 的连续前缀；
        // 不等待未来 descriptor，不引入固定聚批窗口。
        bool TryPop(WalBoundaryDescriptor* descriptor);

        // MANIFEST Append+Sync 成功时传 OK；失败时传原始错误。失败会自动 fail-closed，
        // 并唤醒所有已 Sync 的排队/in-flight waiter。成功提交的 token 不会被后续错误改写。
        void Complete(WalBoundaryDescriptor&& descriptor, Status result) noexcept;
        // 一个 worker callback 覆盖一组 descriptor（DB 可执行一个 Edit/Sync，
        // 也可识别整组已被现有 boundary 覆盖而 no-op）。先整体校验槽及 token，
        // 再统一发布成功，避免部分 waiter 在队列不变量损坏时提前成功。
        void CompleteBatch(const std::vector<WalBoundaryDescriptor>& descriptors,
            Status result) noexcept;

        // 关闭新预约，但允许既有 reservation 发布并由 worker 排空。
        void Close() noexcept;
        // 终止 worker 队列并广播 sticky failure。Sync 中的 reservation 不会被误判为
        // FailedBeforeSync；它们在稍后 Publish/Cancel 时按真实结果结束。
        void FailAll(Status error) noexcept;

        // 确定性单测接缝：让下一次已取得额度的 token 分配失败，验证预约回滚。
        void FailNextTokenAllocationForTesting() noexcept;

        // 等待 reserved/queued/in-flight 全部进入终态。Failure 不会伪造 outstanding=0；
        // 正在执行 Sync 的 reservation 仍须由其所有者发布或取消。
        void WaitDrained();
        void WaitGenerationDrained(uint64_t generation);
        Stats GetStats() const noexcept;
        Status GetFailure() const;
        const Limits& GetLimits() const noexcept { return limits_; }

    private:
        using SharedState = Reservation::SharedState;
        static bool PopLocked(SharedState& state, WalBoundaryDescriptor* descriptor) noexcept;
        static void ReleaseSlotLocked(SharedState& state, size_t slot) noexcept;
        static void FailAllLocked(SharedState& state, const Status& error) noexcept;

        Limits limits_;
        std::shared_ptr<SharedState> state_;
    };

} // namespace lsm
