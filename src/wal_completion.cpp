#include "lsm/wal_completion.h"

#include <algorithm>
#include <exception>
#include <new>
#include <stdexcept>
#include <utility>

namespace lsm {

    bool WalGroupCompletion::IsTerminal(WalGroupCompletionState state) noexcept {
        return state == WalGroupCompletionState::kBoundaryCommitted ||
            state == WalGroupCompletionState::kFailedBeforeSync ||
            state == WalGroupCompletionState::kFailedUncertain;
    }

    bool WalGroupCompletion::MarkWalSynced() noexcept {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (state_ != WalGroupCompletionState::kReserved) return false;
            state_ = WalGroupCompletionState::kWalSynced;
        }
        cv_.notify_all();
        return true;
    }

    bool WalGroupCompletion::MarkBoundaryCommitted() noexcept {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (state_ != WalGroupCompletionState::kWalSynced) return false;
            state_ = WalGroupCompletionState::kBoundaryCommitted;
            result_ = Status::OK();
        }
        cv_.notify_all();
        return true;
    }

    bool WalGroupCompletion::FailBeforeSync(const Status& error) noexcept {
        try {
            const Status fallback = error.ok() ? Status(Code::kIOError) : error;
            {
                std::lock_guard<std::mutex> lock(mutex_);
                if (state_ != WalGroupCompletionState::kReserved) return false;
                state_ = WalGroupCompletionState::kFailedBeforeSync;
                result_ = fallback;
            }
            cv_.notify_all();
            return true;
        }
        catch (...) {
            // 错误状态通常只移动一个已构造的轻量 Status；若异常适配器违反约定，
            // 仍尽最大努力发布一个无消息的失败终态，避免 strict waiter 永久悬挂。
            try {
                std::lock_guard<std::mutex> lock(mutex_);
                if (state_ != WalGroupCompletionState::kReserved) return false;
                state_ = WalGroupCompletionState::kFailedBeforeSync;
                result_ = Status(Code::kIOError);
            }
            catch (...) { return false; }
            cv_.notify_all();
            return true;
        }
    }

    bool WalGroupCompletion::FailUncertain(const Status& error) noexcept {
        try {
            const Status fallback = error.ok() ? Status(Code::kIOError) : error;
            {
                std::lock_guard<std::mutex> lock(mutex_);
                if (IsTerminal(state_)) return false;
                state_ = WalGroupCompletionState::kFailedUncertain;
                result_ = fallback;
            }
            cv_.notify_all();
            return true;
        }
        catch (...) {
            try {
                std::lock_guard<std::mutex> lock(mutex_);
                if (IsTerminal(state_)) return false;
                state_ = WalGroupCompletionState::kFailedUncertain;
                result_ = Status(Code::kIOError);
            }
            catch (...) { return false; }
            cv_.notify_all();
            return true;
        }
    }

    Status WalGroupCompletion::Wait() {
        std::unique_lock<std::mutex> lock(mutex_);
        cv_.wait(lock, [this] { return IsTerminal(state_); });
        return result_;
    }

    WalGroupCompletionState WalGroupCompletion::state() const noexcept {
        std::lock_guard<std::mutex> lock(mutex_);
        return state_;
    }

    bool WalGroupCompletion::terminal() const noexcept {
        std::lock_guard<std::mutex> lock(mutex_);
        return IsTerminal(state_);
    }

    struct WalBoundaryQueue::Reservation::SharedState {
        enum class SlotState : uint8_t { kFree, kAllocating, kReserved, kQueued, kInFlight };
        struct Slot {
            SlotState state = SlotState::kFree;
            uint64_t epoch = 0;
            size_t accounted_bytes = 0;
            uint64_t generation = 0;
            std::shared_ptr<WalGroupCompletion> completion;
            WalBoundaryDescriptor descriptor;
        };

        explicit SharedState(const Limits& requested)
            : limits(requested), slots(requested.max_descriptors),
              ring(requested.max_descriptors) {
            free_slots.reserve(requested.max_descriptors);
            outstanding_by_generation.reserve(requested.max_descriptors);
            for (size_t i = requested.max_descriptors; i > 0; --i)
                free_slots.push_back(i - 1);
        }

        Limits limits;
        mutable std::mutex mutex;
        std::condition_variable capacity_cv;
        std::condition_variable work_cv;
        std::condition_variable drained_cv;
        std::vector<Slot> slots;
        std::vector<size_t> ring;
        std::vector<size_t> free_slots;
        size_t ring_head = 0;
        size_t ring_tail = 0;
        size_t ring_count = 0;
        size_t outstanding_descriptors = 0;
        size_t outstanding_bytes = 0;
        size_t reserved_descriptors = 0;
        size_t in_flight_descriptors = 0;
        size_t peak_outstanding_descriptors = 0;
        size_t peak_outstanding_bytes = 0;
        uint64_t reservation_successes = 0;
        uint64_t reservation_failures = 0;
        uint64_t reservation_waits = 0;
        uint64_t published_descriptors = 0;
        uint64_t completed_descriptors = 0;
        uint64_t failed_descriptors = 0;
        uint64_t boundary_completion_batches = 0;
        uint64_t boundary_committed_descriptors = 0;
        uint64_t batched_descriptors = 0;
        size_t max_descriptors_per_batch = 0;
        uint64_t boundary_batch_failures = 0;
        uint64_t timed_wait_calls = 0;
        uint64_t timed_wait_timeouts = 0;
        uint64_t timed_wait_ns = 0;
        std::unordered_map<uint64_t, size_t> outstanding_by_generation;
        bool closed = false;
        bool failed = false;
        bool fail_next_token_allocation_for_testing = false;
        Status sticky_error;
    };

    namespace {
        using SlotState = WalBoundaryQueue::Reservation::SharedState::SlotState;

        bool IsReservationSlot(SlotState state) noexcept {
            return state == SlotState::kAllocating || state == SlotState::kReserved;
        }

        void ReleaseSlot(WalBoundaryQueue::Reservation::SharedState& state,
            size_t slot_index) noexcept {
            auto& slot = state.slots[slot_index];
            if (slot.state == SlotState::kFree) return;
            if (slot.completion) slot.completion.reset();
            slot.descriptor = WalBoundaryDescriptor{};
            if (state.outstanding_descriptors > 0) --state.outstanding_descriptors;
            if (state.outstanding_bytes >= slot.accounted_bytes)
                state.outstanding_bytes -= slot.accounted_bytes;
            else
                state.outstanding_bytes = 0;
            if (slot.generation != 0) {
                const auto generation = state.outstanding_by_generation.find(slot.generation);
                if (generation != state.outstanding_by_generation.end()) {
                    if (generation->second > 1) --generation->second;
                    else state.outstanding_by_generation.erase(generation);
                }
            }
            slot.generation = 0;
            if (IsReservationSlot(slot.state) && state.reserved_descriptors > 0)
                --state.reserved_descriptors;
            if (slot.state == SlotState::kInFlight && state.in_flight_descriptors > 0)
                --state.in_flight_descriptors;
            slot.accounted_bytes = 0;
            slot.state = SlotState::kFree;
            // free_slots 的容量在构造时已 reserve(max_descriptors)，push_back 不扩容。
            state.free_slots.push_back(slot_index);
        }

        void NotifyReleased(WalBoundaryQueue::Reservation::SharedState& state) noexcept {
            state.capacity_cv.notify_all();
            // 全局 drain 与 generation fence 共用该条件变量；某一代际归零时，
            // 即使其它代际仍有 outstanding，也必须唤醒 fence 等待者复查谓词。
            state.drained_cv.notify_all();
            state.work_cv.notify_all();
        }
    } // namespace

    WalBoundaryQueue::Reservation::Reservation(std::shared_ptr<SharedState> state,
        size_t slot, uint64_t epoch, uint64_t generation,
        std::shared_ptr<WalGroupCompletion> completion) noexcept
        : state_(std::move(state)), completion_(std::move(completion)),
          slot_(slot), epoch_(epoch), generation_(generation), active_(true) {}

    WalBoundaryQueue::Reservation::~Reservation() { Reset(); }

    WalBoundaryQueue::Reservation::Reservation(Reservation&& other) noexcept
        : state_(std::move(other.state_)), completion_(std::move(other.completion_)),
          slot_(other.slot_), epoch_(other.epoch_), generation_(other.generation_),
          active_(other.active_) {
        other.slot_ = static_cast<size_t>(-1);
        other.epoch_ = 0;
        other.generation_ = 0;
        other.active_ = false;
    }

    WalBoundaryQueue::Reservation& WalBoundaryQueue::Reservation::operator=(
        Reservation&& other) noexcept {
        if (this == &other) return *this;
        Reset();
        state_ = std::move(other.state_);
        completion_ = std::move(other.completion_);
        slot_ = other.slot_;
        epoch_ = other.epoch_;
        generation_ = other.generation_;
        active_ = other.active_;
        other.slot_ = static_cast<size_t>(-1);
        other.epoch_ = 0;
        other.generation_ = 0;
        other.active_ = false;
        return *this;
    }

    void WalBoundaryQueue::Reservation::Reset() noexcept {
        if (active_) Cancel(Status(Code::kIOError));
        state_.reset();
        completion_.reset();
        slot_ = static_cast<size_t>(-1);
        epoch_ = 0;
        generation_ = 0;
        active_ = false;
    }

    void WalBoundaryQueue::Reservation::Cancel(Status error) noexcept {
        if (!active_) return;
        auto state = state_;
        if (state && slot_ < state->slots.size()) {
            std::lock_guard<std::mutex> lock(state->mutex);
            auto& slot = state->slots[slot_];
            if (slot.epoch == epoch_ && slot.state != SlotState::kFree) {
                if (slot.completion) {
                    const auto current = slot.completion->state();
                    if (current == WalGroupCompletionState::kReserved)
                        slot.completion->FailBeforeSync(std::move(error));
                    else if (current == WalGroupCompletionState::kWalSynced)
                        slot.completion->FailUncertain(std::move(error));
                }
                ReleaseSlot(*state, slot_);
                NotifyReleased(*state);
            }
        }
        active_ = false;
        state_.reset();
        completion_.reset();
        slot_ = static_cast<size_t>(-1);
        epoch_ = 0;
        generation_ = 0;
    }

    void WalBoundaryQueue::Reservation::FailUncertain(Status error) noexcept {
        if (!active_) return;
        auto state = state_;
        if (state && slot_ < state->slots.size()) {
            std::lock_guard<std::mutex> lock(state->mutex);
            auto& slot = state->slots[slot_];
            if (slot.epoch == epoch_ && slot.state != SlotState::kFree) {
                if (slot.completion) slot.completion->FailUncertain(error);
                ++state->failed_descriptors;
                ReleaseSlot(*state, slot_);
                NotifyReleased(*state);
            }
        }
        active_ = false;
        state_.reset();
        completion_.reset();
        slot_ = static_cast<size_t>(-1);
        epoch_ = 0;
        generation_ = 0;
    }

    void WalBoundaryQueue::Reservation::Publish(uint64_t generation, uint32_t segment,
        uint64_t durable_size, uint64_t last_sequence, uint64_t ordinal) noexcept {
        if (!active_) return;
        auto state = state_;
        auto completion = completion_;
        if (completion) (void)completion->MarkWalSynced();
        if (state && slot_ < state->slots.size()) {
            std::lock_guard<std::mutex> lock(state->mutex);
            auto& slot = state->slots[slot_];
            if (slot.epoch == epoch_ && slot.state == SlotState::kReserved) {
                if (slot.generation != 0 && generation != slot.generation) {
                    const Status mismatch = Status::Corruption(
                        "WAL boundary reservation published for a different generation");
                    if (completion) completion->FailUncertain(mismatch);
                    ReleaseSlot(*state, slot_);
                    FailAllLocked(*state, mismatch);
                    NotifyReleased(*state);
                }
                else if (state->failed) {
                    if (completion)
                        completion->FailUncertain(state->sticky_error.ok()
                            ? Status(Code::kIOError) : state->sticky_error);
                    ReleaseSlot(*state, slot_);
                    NotifyReleased(*state);
                }
                else {
                    auto& descriptor = slot.descriptor;
                    descriptor.generation = generation;
                    descriptor.segment = segment;
                    descriptor.durable_size = durable_size;
                    descriptor.last_sequence = last_sequence;
                    descriptor.ordinal = ordinal;
                    descriptor.completion = completion;
                    descriptor.reservation_slot_ = slot_;
                    descriptor.reservation_epoch_ = epoch_;
                    slot.state = SlotState::kQueued;
                    --state->reserved_descriptors;
                    state->ring[state->ring_tail] = slot_;
                    state->ring_tail = (state->ring_tail + 1) % state->ring.size();
                    ++state->ring_count;
                    ++state->published_descriptors;
                    state->work_cv.notify_one();
                }
            }
            else if (completion && !completion->terminal()) {
                // FailAll 可能在 MarkWalSynced 与此处获取队列锁之间结束了该槽位。
                // 这种已 Sync 但不能再交给 worker 的情况必须显式归类为 uncertain。
                completion->FailUncertain(Status(Code::kIOError));
            }
        }
        else if (completion && !completion->terminal()) {
            completion->FailUncertain(Status(Code::kIOError));
        }
        active_ = false;
        state_.reset();
        completion_.reset();
        slot_ = static_cast<size_t>(-1);
        epoch_ = 0;
    }

    WalBoundaryQueue::WalBoundaryQueue(Limits limits) : limits_(limits) {
        if (limits_.max_descriptors == 0 || limits_.max_bytes == 0)
            throw std::invalid_argument("WAL boundary queue limits must be nonzero");
        state_ = std::make_shared<SharedState>(limits_);
    }

    WalBoundaryQueue::~WalBoundaryQueue() {
        bool has_outstanding = false;
        {
            const auto state = state_;
            std::lock_guard<std::mutex> lock(state->mutex);
            has_outstanding = state->outstanding_descriptors != 0;
        }
        if (has_outstanding)
            FailAll(Status::IOError("WAL boundary queue destroyed before drain"));
    }

    Status WalBoundaryQueue::Reserve(size_t accounted_bytes, Reservation* reservation) {
        return Reserve(0, accounted_bytes, reservation);
    }

    Status WalBoundaryQueue::Reserve(uint64_t generation, size_t accounted_bytes,
        Reservation* reservation) {
        if (!reservation) return Status::InvalidArgument("null WAL boundary reservation output");
        reservation->Reset();
        if (accounted_bytes == 0 || accounted_bytes > limits_.max_bytes)
            return Status::InvalidArgument("WAL boundary reservation exceeds byte budget");

        const auto state = state_;
        size_t slot_index = static_cast<size_t>(-1);
        uint64_t epoch = 0;
        {
            std::unique_lock<std::mutex> lock(state->mutex);
            const bool must_wait = state->free_slots.empty() ||
                accounted_bytes > limits_.max_bytes - state->outstanding_bytes;
            if (must_wait) ++state->reservation_waits;
            state->capacity_cv.wait(lock, [&] {
                return state->failed || state->closed ||
                    (!state->free_slots.empty() &&
                        accounted_bytes <= limits_.max_bytes - state->outstanding_bytes);
            });
            if (state->failed || state->closed) {
                ++state->reservation_failures;
                return state->sticky_error.ok()
                    ? Status::IOError("WAL boundary queue is closed") : state->sticky_error;
            }
            slot_index = state->free_slots.back();
            state->free_slots.pop_back();
            auto& slot = state->slots[slot_index];
            ++slot.epoch;
            if (slot.epoch == 0) ++slot.epoch;
            epoch = slot.epoch;
            slot.state = SlotState::kAllocating;
            slot.accounted_bytes = accounted_bytes;
            slot.generation = generation;
            if (generation != 0) {
                try { ++state->outstanding_by_generation[generation]; }
                catch (...) {
                    slot.generation = 0;
                    slot.accounted_bytes = 0;
                    slot.state = SlotState::kFree;
                    state->free_slots.push_back(slot_index);
                    ++state->reservation_failures;
                    return Status(Code::kIOError);
                }
            }
            ++state->outstanding_descriptors;
            ++state->reserved_descriptors;
            state->outstanding_bytes += accounted_bytes;
            state->peak_outstanding_descriptors =
                std::max(state->peak_outstanding_descriptors, state->outstanding_descriptors);
            state->peak_outstanding_bytes =
                std::max(state->peak_outstanding_bytes, state->outstanding_bytes);
        }

        // Token 分配发生在数量/字节额度已取得之后、WAL Sync 之前。阻塞预约者不会
        // 预先各自分配 token，因此队列之外的等待线程不会绕开资源上界。
        bool inject_allocation_failure = false;
        {
            std::lock_guard<std::mutex> lock(state->mutex);
            inject_allocation_failure = state->fail_next_token_allocation_for_testing;
            state->fail_next_token_allocation_for_testing = false;
        }
        std::shared_ptr<WalGroupCompletion> completion;
        try {
            if (inject_allocation_failure) throw std::bad_alloc();
            completion = std::make_shared<WalGroupCompletion>();
        }
        catch (...) {
            std::lock_guard<std::mutex> lock(state->mutex);
            auto& slot = state->slots[slot_index];
            if (slot.epoch == epoch && slot.state == SlotState::kAllocating) {
                ReleaseSlot(*state, slot_index);
                ++state->reservation_failures;
                NotifyReleased(*state);
            }
            return Status(Code::kIOError);
        }

        {
            std::lock_guard<std::mutex> lock(state->mutex);
            auto& slot = state->slots[slot_index];
            if (slot.epoch != epoch || slot.state != SlotState::kAllocating || state->failed) {
                completion->FailBeforeSync(state->sticky_error.ok()
                    ? Status::IOError("WAL boundary queue failed during reservation")
                    : state->sticky_error);
                if (slot.epoch == epoch && slot.state == SlotState::kAllocating) {
                    ReleaseSlot(*state, slot_index);
                    NotifyReleased(*state);
                }
                ++state->reservation_failures;
                return state->sticky_error.ok()
                    ? Status::IOError("WAL boundary queue failed during reservation")
                    : state->sticky_error;
            }
            slot.completion = completion;
            slot.state = SlotState::kReserved;
            ++state->reservation_successes;
        }
        *reservation = Reservation(state, slot_index, epoch, generation, std::move(completion));
        return Status::OK();
    }

    bool WalBoundaryQueue::PopLocked(SharedState& state,
        WalBoundaryDescriptor* descriptor) noexcept {
        if (!descriptor || state.failed || state.ring_count == 0) return false;

        const size_t slot_index = state.ring[state.ring_head];
        state.ring_head = (state.ring_head + 1) % state.ring.size();
        --state.ring_count;
        if (slot_index >= state.slots.size()) {
            FailAllLocked(state, Status::Corruption(
                "WAL boundary queue ring contains an invalid slot"));
            return false;
        }
        auto& slot = state.slots[slot_index];
        if (slot.state != SlotState::kQueued) {
            FailAllLocked(state, Status::Corruption(
                "WAL boundary queue ring references a non-queued slot"));
            return false;
        }
        slot.state = SlotState::kInFlight;
        ++state.in_flight_descriptors;
        *descriptor = std::move(slot.descriptor);
        state.work_cv.notify_all();
        return true;
    }

    bool WalBoundaryQueue::WaitPop(WalBoundaryDescriptor* descriptor) {
        if (!descriptor) return false;
        const auto state = state_;
        std::unique_lock<std::mutex> lock(state->mutex);
        state->work_cv.wait(lock, [&] {
            return state->failed || state->ring_count != 0 ||
                (state->closed && state->reserved_descriptors == 0);
        });
        return PopLocked(*state, descriptor);
    }

    bool WalBoundaryQueue::WaitPopUntil(
        std::chrono::steady_clock::time_point deadline,
        uint64_t generation, size_t in_batch, WalBoundaryDescriptor* descriptor) {
        if (!descriptor) return false;
        const auto state = state_;
        std::unique_lock<std::mutex> lock(state->mutex);
        ++state->timed_wait_calls;
        const auto started = std::chrono::steady_clock::now();
        const auto has_same_generation_follower = [&] {
            const auto found = state->outstanding_by_generation.find(generation);
            return generation != 0 && found != state->outstanding_by_generation.end() &&
                found->second > in_batch;
        };
        const bool ready = state->work_cv.wait_until(lock, deadline, [&] {
            return state->failed || state->ring_count != 0 ||
                (state->closed && state->reserved_descriptors == 0) ||
                !has_same_generation_follower();
        });
        const auto elapsed = std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::steady_clock::now() - started).count();
        if (elapsed > 0)
            state->timed_wait_ns += static_cast<uint64_t>(elapsed);
        if (!ready) ++state->timed_wait_timeouts;
        if (!ready) return false;
        // A same-generation reservation can be cancelled before WAL Sync. Once no
        // follower remains, stop collecting immediately instead of charging the
        // current batch for the remainder of an otherwise unnecessary wait window.
        if (!state->failed && state->ring_count == 0 && !has_same_generation_follower())
            return false;
        return PopLocked(*state, descriptor);
    }

    bool WalBoundaryQueue::HasOutstandingGenerationBeyond(
        uint64_t generation, size_t in_batch) const noexcept {
        if (generation == 0) return false;
        const auto state = state_;
        std::lock_guard<std::mutex> lock(state->mutex);
        const auto found = state->outstanding_by_generation.find(generation);
        return found != state->outstanding_by_generation.end() &&
            found->second > in_batch;
    }

    bool WalBoundaryQueue::TryPop(WalBoundaryDescriptor* descriptor) {
        if (!descriptor) return false;
        const auto state = state_;
        std::lock_guard<std::mutex> lock(state->mutex);
        return PopLocked(*state, descriptor);
    }

    void WalBoundaryQueue::ReleaseSlotLocked(SharedState& state, size_t slot) noexcept {
        ReleaseSlot(state, slot);
    }

    void WalBoundaryQueue::FailAllLocked(SharedState& state, const Status& error) noexcept {
        state.failed = true;
        state.closed = true;
        if (state.sticky_error.ok()) {
            try { state.sticky_error = error.ok() ? Status(Code::kIOError) : error; }
            catch (...) { state.sticky_error = Status(Code::kIOError); }
        }

        for (size_t i = 0; i < state.slots.size(); ++i) {
            auto& slot = state.slots[i];
            if (slot.state == SlotState::kFree || slot.state == SlotState::kAllocating)
                continue;
            if (slot.state == SlotState::kReserved) {
                // MarkWalSynced 可能刚好发生在 Publish 获取队列锁之前。只有仍处于
                // Reserved 的 token 才能保留给生产者完成；WalSynced 必须 uncertain。
                if (slot.completion &&
                    slot.completion->state() == WalGroupCompletionState::kReserved)
                    continue;
            }
            if (slot.completion) {
                slot.completion->FailUncertain(state.sticky_error);
                ++state.failed_descriptors;
            }
            ReleaseSlot(state, i);
        }
        state.ring_head = state.ring_tail = state.ring_count = 0;
        NotifyReleased(state);
    }

    void WalBoundaryQueue::Complete(WalBoundaryDescriptor&& descriptor, Status result) noexcept {
        const auto state = state_;
        std::lock_guard<std::mutex> lock(state->mutex);
        if (!result.ok()) {
            ++state->boundary_batch_failures;
            FailAllLocked(*state, result);
            return;
        }
        if (state->failed) return;

        const size_t slot_index = descriptor.reservation_slot_;
        if (slot_index >= state->slots.size()) {
            FailAllLocked(*state, Status::Corruption(
                "WAL boundary completion references an invalid reservation slot"));
            return;
        }
        auto& slot = state->slots[slot_index];
        if (slot.state != SlotState::kInFlight ||
            slot.epoch != descriptor.reservation_epoch_ || !slot.completion ||
            slot.completion->state() != WalGroupCompletionState::kWalSynced) {
            FailAllLocked(*state, Status::Corruption(
                "WAL boundary completion references a stale slot or non-synced token"));
            return;
        }
        if (!slot.completion->MarkBoundaryCommitted()) {
            FailAllLocked(*state, Status::Corruption(
                "WAL boundary token changed while completing a validated descriptor"));
            return;
        }
        ++state->boundary_completion_batches;
        ++state->boundary_committed_descriptors;
        ++state->completed_descriptors;
        state->max_descriptors_per_batch =
            (std::max)(state->max_descriptors_per_batch, size_t{ 1 });
        ReleaseSlot(*state, slot_index);
        NotifyReleased(*state);
    }

    void WalBoundaryQueue::CompleteBatch(
        const std::vector<WalBoundaryDescriptor>& descriptors, Status result) noexcept {
        if (descriptors.empty()) return;
        const auto state = state_;
        std::lock_guard<std::mutex> lock(state->mutex);

        if (!result.ok()) {
            ++state->boundary_batch_failures;
            FailAllLocked(*state, result);
            return;
        }
        // 外部 FailAll 可能在 callback 执行期间抢先结束了整个队列。此时每个
        // token 已进入 FailedUncertain，绝不能因 callback 的迟到 OK 被覆盖。
        if (state->failed) return;

        // 先验证整批所有权及状态，再改动任一 token，确保不出现部分成功发布。
        for (const auto& descriptor : descriptors) {
            const size_t slot_index = descriptor.reservation_slot_;
            if (slot_index >= state->slots.size()) {
                FailAllLocked(*state, Status::Corruption(
                    "WAL boundary batch references an invalid reservation slot"));
                return;
            }
            const auto& slot = state->slots[slot_index];
            if (slot.state != SlotState::kInFlight ||
                slot.epoch != descriptor.reservation_epoch_ || !slot.completion ||
                slot.completion->state() != WalGroupCompletionState::kWalSynced) {
                FailAllLocked(*state, Status::Corruption(
                    "WAL boundary batch contains a stale slot or non-synced token"));
                return;
            }
        }

        for (const auto& descriptor : descriptors) {
            const size_t slot_index = descriptor.reservation_slot_;
            auto& slot = state->slots[slot_index];
            if (!slot.completion->MarkBoundaryCommitted()) {
                // 已在完整性检查阶段验证；若仍失败则视为队列协议损坏。
                FailAllLocked(*state, Status::Corruption(
                    "WAL boundary token changed while completing a validated batch"));
                return;
            }
        }

        ++state->boundary_completion_batches;
        state->boundary_committed_descriptors += descriptors.size();
        if (descriptors.size() > 1)
            // 这是同一次 boundary callback 共同完成的额外 descriptor 数，
            // 不等同于 VersionEdit 中被折叠掉的 tag8 数量。
            state->batched_descriptors += descriptors.size() - 1;
        state->max_descriptors_per_batch = (std::max)(
            state->max_descriptors_per_batch, descriptors.size());
        state->completed_descriptors += descriptors.size();
        for (const auto& descriptor : descriptors)
            ReleaseSlot(*state, descriptor.reservation_slot_);
        NotifyReleased(*state);
    }

    void WalBoundaryQueue::Close() noexcept {
        const auto state = state_;
        std::lock_guard<std::mutex> lock(state->mutex);
        state->closed = true;
        state->capacity_cv.notify_all();
        state->work_cv.notify_all();
        if (state->outstanding_descriptors == 0) state->drained_cv.notify_all();
    }

    void WalBoundaryQueue::FailAll(Status error) noexcept {
        try {
            const auto state = state_;
            std::lock_guard<std::mutex> lock(state->mutex);
            FailAllLocked(*state, error);
        }
        catch (...) {
            // 队列失败广播属于故障路径；mutex 锁异常时无法安全访问受保护状态。
        }
    }

    void WalBoundaryQueue::FailNextTokenAllocationForTesting() noexcept {
        const auto state = state_;
        std::lock_guard<std::mutex> lock(state->mutex);
        state->fail_next_token_allocation_for_testing = true;
    }

    void WalBoundaryQueue::WaitDrained() {
        const auto state = state_;
        std::unique_lock<std::mutex> lock(state->mutex);
        state->drained_cv.wait(lock, [&] { return state->outstanding_descriptors == 0; });
    }

    void WalBoundaryQueue::WaitGenerationDrained(uint64_t generation) {
        if (generation == 0) return;
        const auto state = state_;
        std::unique_lock<std::mutex> lock(state->mutex);
        state->drained_cv.wait(lock, [&] {
            return state->outstanding_by_generation.find(generation) ==
                state->outstanding_by_generation.end();
        });
    }

    Status WalBoundaryQueue::GetFailure() const {
        const auto state = state_;
        std::lock_guard<std::mutex> lock(state->mutex);
        return state->failed ? state->sticky_error : Status::OK();
    }

    WalBoundaryQueue::Stats WalBoundaryQueue::GetStats() const noexcept {
        const auto state = state_;
        std::lock_guard<std::mutex> lock(state->mutex);
        Stats stats;
        stats.outstanding_descriptors = state->outstanding_descriptors;
        stats.outstanding_bytes = state->outstanding_bytes;
        stats.queued_descriptors = state->ring_count;
        stats.reserved_descriptors = state->reserved_descriptors;
        stats.in_flight_descriptors = state->in_flight_descriptors;
        stats.peak_outstanding_descriptors = state->peak_outstanding_descriptors;
        stats.peak_outstanding_bytes = state->peak_outstanding_bytes;
        stats.reservation_successes = state->reservation_successes;
        stats.reservation_failures = state->reservation_failures;
        stats.reservation_waits = state->reservation_waits;
        stats.published_descriptors = state->published_descriptors;
        stats.completed_descriptors = state->completed_descriptors;
        stats.failed_descriptors = state->failed_descriptors;
        stats.boundary_completion_batches = state->boundary_completion_batches;
        stats.boundary_committed_descriptors = state->boundary_committed_descriptors;
        stats.batched_descriptors = state->batched_descriptors;
        stats.max_descriptors_per_batch = state->max_descriptors_per_batch;
        stats.boundary_batch_failures = state->boundary_batch_failures;
        stats.timed_wait_calls = state->timed_wait_calls;
        stats.timed_wait_timeouts = state->timed_wait_timeouts;
        stats.timed_wait_ns = state->timed_wait_ns;
        stats.closed = state->closed;
        stats.failed = state->failed;
        return stats;
    }

} // namespace lsm
