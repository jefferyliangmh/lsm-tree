// ============================================================================
// 文件: include/lsm/metrics.h
// 模块: 引擎观测计数
// 职责: 定义进程级 I/O 计数（EngineCounters）与单库过滤器遥测（FilterTelemetry）。
//
// 设计要点:
//   - 高频计数与计时采用生产者分片和 relaxed 原子：纯观测量，不承载同步语义；
//     relaxed 只定义内存序，不代表更新没有成本，实际开销由独立基准测量。
//   - EngineCounters 是 static 进程级：TableReader 不持 DB 指针，只能记到全局。
//   - FilterTelemetry 每 DB 一份，是自适应 Bloom 调参（Tune）的数据来源。
// 性能相关: 观测数据可用于读放大（块读/缓存命中/预取）与过滤器有效性
//           （假阳性率）分析；采集开销取决于启用范围与调用频率，参见
//           benchmarks/bench_metrics_overhead.cpp 的关闭/低采样/全采样对照。
// 注意事项: 多 DB 并发时 EngineCounters 混在一起，单库结论需隔离运行；
//           Reset/ResetWindow 只能在没有并发读数的测量边界调用；eligible 汇总准确，采样序号按分片独立推进。
// ============================================================================
#pragma once
#include <atomic>
#include <cstddef>
#include <cstdint>

#include <algorithm>
#include <array>
#include <chrono>
#include <cmath>
#include <limits>
#include <memory>
#include <mutex>
#include <vector>

namespace lsm {

// 高频计数与计时采用生产者分片，避免所有工作线程争用同一计数缓存行。
// 准确性约定：eligible_calls 是所有已执行计时点的准确累计数（饱和而非回绕）；
// calls/count 只统计实际完成计时的样本。采样序号按生产者分片独立递增，
// 多线程样本数是各分片采样数之和，不承诺等于 floor(全局 eligible/N)。
// 实际采样率始终由实际样本数/准确调用数计算，不根据配置间隔伪造样本数。
// 快照使用 relaxed 原子读取，允许字段来自相邻时刻；注册锁保护分片生命周期。
// TLS 缓存仅保存带唯一实例 ID 的非拥有指针；实例销毁/地址复用后不会解引用旧指针。
// 分片分配失败时退化到对象级原子后备路径，指标分配失败不能改变数据库主路径结果。

namespace metrics_detail {
inline uint64_t NextMetricCounterId() noexcept {
    static std::atomic<uint64_t> next{1};
    uint64_t id = next.fetch_add(1, std::memory_order_relaxed);
    if (id == 0) id = next.fetch_add(1, std::memory_order_relaxed);
    return id;
}
template <class Shard>
struct CacheEntry { uint64_t id = 0; const void* owner = nullptr; Shard* shard = nullptr; };
template <class Shard>
using CacheTable = std::array<CacheEntry<Shard>, 512>;
template <class Shard>
CacheTable<Shard>& LocalCache() noexcept {
    static thread_local CacheTable<Shard> cache{};
    return cache;
}
inline size_t CacheHome(uint64_t id) noexcept {
    id ^= id >> 30; id *= UINT64_C(0xbf58476d1ce4e5b9);
    id ^= id >> 27; id *= UINT64_C(0x94d049bb133111eb);
    id ^= id >> 31; return static_cast<size_t>(id % 512);
}
template <class Shard>
Shard* FindShard(const void* owner, uint64_t id) noexcept {
    auto& cache = LocalCache<Shard>();
    const size_t home = CacheHome(id);
    for (size_t i = 0; i < 16; ++i) {
        const auto& e = cache[(home + i) % cache.size()];
        if (e.id == id && e.owner == owner) return e.shard;
    }
    return nullptr;
}
template <class Shard>
void CacheShard(const void* owner, uint64_t id, Shard* shard) noexcept {
    auto& cache = LocalCache<Shard>();
    const size_t home = CacheHome(id);
    size_t empty = cache.size();
    for (size_t i = 0; i < 16; ++i) {
        const size_t pos = (home + i) % cache.size();
        auto& e = cache[pos];
        if (e.id == id && e.owner == owner) { e.shard = shard; return; }
        if (e.id == 0 && empty == cache.size()) empty = pos;
    }
    auto& e = cache[empty == cache.size() ? home : empty];
    e.id = id; e.owner = owner; e.shard = shard;
}
inline uint64_t SaturatingIncrement(std::atomic<uint64_t>& value,
    std::atomic<bool>& overflow) noexcept {
    uint64_t current = value.load(std::memory_order_relaxed);
    for (;;) {
        if (current == UINT64_MAX) {
            overflow.store(true, std::memory_order_relaxed);
            return current;
        }
        if (value.compare_exchange_weak(current, current + 1,
            std::memory_order_relaxed, std::memory_order_relaxed)) return current + 1;
    }
}
inline void SaturatingAdd(std::atomic<uint64_t>& target, uint64_t value,
    std::atomic<bool>& overflow) noexcept {
    if (value == 0) return;
    uint64_t current = target.load(std::memory_order_relaxed);
    for (;;) {
        const bool over = value > UINT64_MAX - current;
        const uint64_t next = over ? UINT64_MAX : current + value;
        if (target.compare_exchange_weak(current, next,
            std::memory_order_relaxed, std::memory_order_relaxed)) {
            if (over) overflow.store(true, std::memory_order_relaxed);
            return;
        }
    }
}
inline void SaturatingAdd(uint64_t* target, uint64_t value, bool* overflow) noexcept {
    const bool over = value > UINT64_MAX - *target;
    *target = over ? UINT64_MAX : *target + value;
    if (over) *overflow = true;
}
inline void UpdateMaximum(std::atomic<uint64_t>& target, uint64_t value) noexcept {
    uint64_t old = target.load(std::memory_order_relaxed);
    while (old < value && !target.compare_exchange_weak(
        old, value, std::memory_order_relaxed, std::memory_order_relaxed)) {}
}
} // namespace metrics_detail

struct LatencyPercentileBounds {
    uint64_t rank = 0;
    uint64_t lower_bound_ns = 0;
    uint64_t upper_bound_ns = 0;
    bool available = false;
};

struct LatencyHistogramSnapshot {
    std::array<uint64_t, 64> buckets{};
    uint64_t count = 0;
    uint64_t total_ns = 0;
    uint64_t max_ns = 0;
    uint64_t eligible_count = 0;
    uint32_t sampling_interval = 0;
    bool weakly_consistent = true;
    bool total_ns_overflow = false;
    // 新增尾字段，保持原有聚合初始化字段顺序。
    bool count_overflow = false;
    bool eligible_count_overflow = false;
    bool buckets_overflow = false;
    bool per_shard_sampling = false;
    bool mixed_sampling_intervals = false;

    double ObservedSamplingRatio() const noexcept {
        return eligible_count == 0 ? 0.0 :
            static_cast<double>(count) / static_cast<double>(eligible_count);
    }
    LatencyPercentileBounds PercentileBounds(double percentile) const noexcept {
        if (count == 0 || std::isnan(percentile)) return {};
        percentile = std::clamp(percentile, 0.0, 100.0);
        const uint64_t rank = std::max<uint64_t>(1,
            static_cast<uint64_t>(std::ceil(static_cast<long double>(count) *
                static_cast<long double>(percentile) / 100.0L)));
        uint64_t cumulative = 0;
        for (size_t i = 0; i < buckets.size(); ++i) {
            cumulative = buckets[i] > UINT64_MAX - cumulative
                ? UINT64_MAX : cumulative + buckets[i];
            if (cumulative >= rank) {
                const uint64_t lower = i == 0 ? 0 : (uint64_t{1} << i);
                const uint64_t upper = i == 0 ? 1 :
                    (i == 63 ? UINT64_MAX : (uint64_t{1} << (i + 1)) - 1);
                return {rank, lower, upper, true};
            }
        }
        return {rank, 0, 0, false};
    }
    uint64_t PercentileNs(double percentile) const noexcept {
        const auto b = PercentileBounds(percentile);
        return b.available ? b.upper_bound_ns : 0;
    }
};

class AtomicLatencyHistogram {
    struct alignas(64) Shard {
        std::array<std::atomic<uint64_t>, 64> buckets{};
        std::atomic<uint64_t> count{0}, total_ns{0}, max_ns{0}, eligible_count{0};
        std::atomic<bool> count_overflow{false}, total_ns_overflow{false};
        std::atomic<bool> eligible_count_overflow{false}, buckets_overflow{false};
    };
public:
    AtomicLatencyHistogram() noexcept : instance_id_(metrics_detail::NextMetricCounterId()) {}

    uint64_t MarkEligible(uint32_t interval) noexcept {
        PublishSamplingInterval(interval);
        if (Shard* s = GetShard())
            return metrics_detail::SaturatingIncrement(s->eligible_count, s->eligible_count_overflow);
        return metrics_detail::SaturatingIncrement(
            fallback_eligible_, fallback_eligible_overflow_);
    }

    void Record(uint64_t ns) noexcept {
        size_t bucket = 0;
        for (uint64_t v = ns; v > 1 && bucket < 63; v >>= 1) ++bucket;
        if (Shard* s = GetShard()) {
            metrics_detail::SaturatingIncrement(s->buckets[bucket], s->buckets_overflow);
            metrics_detail::SaturatingIncrement(s->count, s->count_overflow);
            metrics_detail::SaturatingAdd(s->total_ns, ns, s->total_ns_overflow);
            metrics_detail::UpdateMaximum(s->max_ns, ns);
        } else {
            metrics_detail::SaturatingIncrement(fallback_buckets_[bucket], fallback_buckets_overflow_);
            metrics_detail::SaturatingIncrement(fallback_count_, fallback_count_overflow_);
            metrics_detail::SaturatingAdd(fallback_total_ns_, ns, fallback_total_overflow_);
            metrics_detail::UpdateMaximum(fallback_max_ns_, ns);
        }
    }

    LatencyHistogramSnapshot Snapshot() const noexcept {
        LatencyHistogramSnapshot out;
        out.sampling_interval = SamplingInterval();
        out.mixed_sampling_intervals = mixed_intervals_.load(std::memory_order_relaxed);
        out.per_shard_sampling = true;
        {
            std::lock_guard<std::mutex> lock(shards_mu_);
            for (const auto& p : shards_) {
                const Shard& s = *p;
                for (size_t i = 0; i < 64; ++i)
                    metrics_detail::SaturatingAdd(&out.buckets[i],
                        s.buckets[i].load(std::memory_order_relaxed), &out.buckets_overflow);
                metrics_detail::SaturatingAdd(&out.count, s.count.load(std::memory_order_relaxed),
                    &out.count_overflow);
                metrics_detail::SaturatingAdd(&out.total_ns, s.total_ns.load(std::memory_order_relaxed),
                    &out.total_ns_overflow);
                metrics_detail::SaturatingAdd(&out.eligible_count,
                    s.eligible_count.load(std::memory_order_relaxed), &out.eligible_count_overflow);
                out.max_ns = std::max(out.max_ns, s.max_ns.load(std::memory_order_relaxed));
                out.count_overflow |= s.count_overflow.load(std::memory_order_relaxed);
                out.total_ns_overflow |= s.total_ns_overflow.load(std::memory_order_relaxed);
                out.eligible_count_overflow |= s.eligible_count_overflow.load(std::memory_order_relaxed);
                out.buckets_overflow |= s.buckets_overflow.load(std::memory_order_relaxed);
            }
        }
        for (size_t i = 0; i < 64; ++i)
            metrics_detail::SaturatingAdd(&out.buckets[i],
                fallback_buckets_[i].load(std::memory_order_relaxed), &out.buckets_overflow);
        metrics_detail::SaturatingAdd(&out.count, fallback_count_.load(std::memory_order_relaxed),
            &out.count_overflow);
        metrics_detail::SaturatingAdd(&out.total_ns, fallback_total_ns_.load(std::memory_order_relaxed),
            &out.total_ns_overflow);
        metrics_detail::SaturatingAdd(&out.eligible_count,
            fallback_eligible_.load(std::memory_order_relaxed), &out.eligible_count_overflow);
        out.max_ns = std::max(out.max_ns, fallback_max_ns_.load(std::memory_order_relaxed));
        out.count_overflow |= fallback_count_overflow_.load(std::memory_order_relaxed);
        out.total_ns_overflow |= fallback_total_overflow_.load(std::memory_order_relaxed);
        out.eligible_count_overflow |= fallback_eligible_overflow_.load(std::memory_order_relaxed);
        out.buckets_overflow |= fallback_buckets_overflow_.load(std::memory_order_relaxed);
        return out;
    }

private:
    Shard* GetShard() const noexcept {
        if (Shard* p = metrics_detail::FindShard<Shard>(this, instance_id_)) return p;
        try {
            auto owned = std::make_unique<Shard>();
            Shard* raw = owned.get();
            { std::lock_guard<std::mutex> lock(shards_mu_); shards_.push_back(std::move(owned)); }
            metrics_detail::CacheShard(this, instance_id_, raw);
            return raw;
        } catch (...) { return nullptr; }
    }
    void PublishSamplingInterval(uint32_t interval) noexcept {
        constexpr uint64_t kReady = uint64_t{1} << 63;
        uint64_t current = sampling_config_.load(std::memory_order_relaxed);
        for (;;) {
            if ((current & kReady) == 0) {
                if (sampling_config_.compare_exchange_weak(current, kReady | interval,
                    std::memory_order_relaxed, std::memory_order_relaxed)) return;
            } else {
                // 首个发布值作为快照中的代表配置，之后不再反复改写共享缓存行。
                // 不同调用方传入不同 interval 时只置一次混合标记，避免配置在 4/8
                // 等值之间来回 CAS，导致混合配置场景退化成高竞争写路径。
                if (static_cast<uint32_t>(current) == interval) return;
                if (!mixed_intervals_.load(std::memory_order_relaxed))
                    mixed_intervals_.store(true, std::memory_order_relaxed);
                return;
            }
        }
    }
    uint32_t SamplingInterval() const noexcept {
        return static_cast<uint32_t>(sampling_config_.load(std::memory_order_relaxed));
    }

    const uint64_t instance_id_;
    mutable std::mutex shards_mu_;
    mutable std::vector<std::unique_ptr<Shard>> shards_;
    std::atomic<uint64_t> sampling_config_{0};
    std::atomic<bool> mixed_intervals_{false};
    std::array<std::atomic<uint64_t>, 64> fallback_buckets_{};
    std::atomic<uint64_t> fallback_count_{0}, fallback_total_ns_{0}, fallback_max_ns_{0};
    std::atomic<uint64_t> fallback_eligible_{0};
    std::atomic<bool> fallback_count_overflow_{false}, fallback_total_overflow_{false};
    std::atomic<bool> fallback_eligible_overflow_{false}, fallback_buckets_overflow_{false};
};

class ScopedLatencyTimer {
public:
    ScopedLatencyTimer(AtomicLatencyHistogram& h, bool enabled, uint32_t interval = 64) noexcept
        : histogram_(enabled ? &h : nullptr) {
        if (!histogram_) return;
        const uint64_t ordinal = histogram_->MarkEligible(interval);
        if (interval == 0) return;
        sampled_ = ordinal % interval == 0;
        if (sampled_) started_ = std::chrono::steady_clock::now();
    }
    ~ScopedLatencyTimer() {
        if (!sampled_ || !histogram_) return;
        const auto ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::steady_clock::now() - started_).count();
        histogram_->Record(ns > 0 ? static_cast<uint64_t>(ns) : 0);
    }
    bool sampled() const noexcept { return sampled_; }
    ScopedLatencyTimer(const ScopedLatencyTimer&) = delete;
    ScopedLatencyTimer& operator=(const ScopedLatencyTimer&) = delete;
private:
    AtomicLatencyHistogram* histogram_ = nullptr;
    bool sampled_ = false;
    std::chrono::steady_clock::time_point started_{};
};

struct DurationSnapshot {
    uint64_t total_ns = 0;
    uint64_t calls = 0;
    uint64_t max_ns = 0;
    bool weakly_consistent = true;
    uint64_t eligible_calls = 0;
    uint32_t sampling_interval = 1;
    bool total_ns_overflow = false;
    // 新增尾字段，保持旧聚合初始化字段顺序。
    bool calls_overflow = false;
    bool eligible_calls_overflow = false;
    bool per_shard_sampling = false;
    bool mixed_sampling_intervals = false;

    double ObservedSamplingRatio() const noexcept {
        return eligible_calls == 0 ? 0.0 :
            static_cast<double>(calls) / static_cast<double>(eligible_calls);
    }
    bool EstimatedTotalNsOverflowed() const noexcept {
        if (total_ns_overflow || calls_overflow || eligible_calls_overflow) return true;
        if (calls == 0 || eligible_calls == 0) return false;
        const long double estimate = static_cast<long double>(total_ns) *
            static_cast<long double>(eligible_calls) / static_cast<long double>(calls);
        return estimate >= static_cast<long double>((std::numeric_limits<uint64_t>::max)());
    }
    uint64_t EstimatedTotalNs() const noexcept {
        if (EstimatedTotalNsOverflowed()) return (std::numeric_limits<uint64_t>::max)();
        if (calls == 0 || eligible_calls == 0) return 0;
        const long double estimate = static_cast<long double>(total_ns) *
            static_cast<long double>(eligible_calls) / static_cast<long double>(calls);
        return static_cast<uint64_t>(estimate);
    }
};

inline void MergeDurationSnapshot(DurationSnapshot* total,
    const DurationSnapshot& active) noexcept {
    if (!total) return;
    const bool empty = total->total_ns == 0 && total->calls == 0 && total->eligible_calls == 0;
    metrics_detail::SaturatingAdd(&total->total_ns, active.total_ns, &total->total_ns_overflow);
    total->total_ns_overflow |= active.total_ns_overflow;
    metrics_detail::SaturatingAdd(&total->calls, active.calls, &total->calls_overflow);
    metrics_detail::SaturatingAdd(&total->eligible_calls, active.eligible_calls,
        &total->eligible_calls_overflow);
    total->calls_overflow |= active.calls_overflow;
    total->eligible_calls_overflow |= active.eligible_calls_overflow;
    total->max_ns = std::max(total->max_ns, active.max_ns);
    if (empty) total->sampling_interval = active.sampling_interval;
    else if (active.eligible_calls != 0 && total->sampling_interval != active.sampling_interval) {
        total->sampling_interval = active.sampling_interval;
        total->mixed_sampling_intervals = true;
    }
    total->mixed_sampling_intervals |= active.mixed_sampling_intervals;
    total->per_shard_sampling |= active.per_shard_sampling;
    total->weakly_consistent = true;
}

class AtomicDurationCounter {
    struct alignas(64) Shard {
        std::atomic<uint64_t> total_ns{0}, calls{0}, max_ns{0}, eligible_calls{0};
        std::atomic<bool> total_overflow{false}, calls_overflow{false}, eligible_overflow{false};
    };
public:
    AtomicDurationCounter() noexcept : instance_id_(metrics_detail::NextMetricCounterId()) {}
    void SetSamplingInterval(uint32_t interval) noexcept { sampling_interval_ = interval; }

    bool MarkEligible() noexcept {
        uint64_t ordinal;
        if (Shard* s = GetShard())
            ordinal = metrics_detail::SaturatingIncrement(s->eligible_calls, s->eligible_overflow);
        else
            ordinal = metrics_detail::SaturatingIncrement(fallback_eligible_, fallback_eligible_overflow_);
        return sampling_interval_ != 0 &&
            (sampling_interval_ == 1 || ordinal % sampling_interval_ == 0);
    }

    void Record(uint64_t ns) noexcept {
        if (Shard* s = GetShard()) {
            metrics_detail::SaturatingAdd(s->total_ns, ns, s->total_overflow);
            metrics_detail::SaturatingIncrement(s->calls, s->calls_overflow);
            metrics_detail::UpdateMaximum(s->max_ns, ns);
        } else {
            metrics_detail::SaturatingAdd(fallback_total_ns_, ns, fallback_total_overflow_);
            metrics_detail::SaturatingIncrement(fallback_calls_, fallback_calls_overflow_);
            metrics_detail::UpdateMaximum(fallback_max_ns_, ns);
        }
    }

    DurationSnapshot Snapshot() const noexcept {
        DurationSnapshot out;
        out.sampling_interval = sampling_interval_;
        out.per_shard_sampling = true;
        {
            std::lock_guard<std::mutex> lock(shards_mu_);
            for (const auto& p : shards_) {
                const Shard& s = *p;
                metrics_detail::SaturatingAdd(&out.total_ns, s.total_ns.load(std::memory_order_relaxed),
                    &out.total_ns_overflow);
                metrics_detail::SaturatingAdd(&out.calls, s.calls.load(std::memory_order_relaxed),
                    &out.calls_overflow);
                metrics_detail::SaturatingAdd(&out.eligible_calls,
                    s.eligible_calls.load(std::memory_order_relaxed), &out.eligible_calls_overflow);
                out.max_ns = std::max(out.max_ns, s.max_ns.load(std::memory_order_relaxed));
                out.total_ns_overflow |= s.total_overflow.load(std::memory_order_relaxed);
                out.calls_overflow |= s.calls_overflow.load(std::memory_order_relaxed);
                out.eligible_calls_overflow |= s.eligible_overflow.load(std::memory_order_relaxed);
            }
        }
        metrics_detail::SaturatingAdd(&out.total_ns, fallback_total_ns_.load(std::memory_order_relaxed),
            &out.total_ns_overflow);
        metrics_detail::SaturatingAdd(&out.calls, fallback_calls_.load(std::memory_order_relaxed),
            &out.calls_overflow);
        metrics_detail::SaturatingAdd(&out.eligible_calls,
            fallback_eligible_.load(std::memory_order_relaxed), &out.eligible_calls_overflow);
        out.max_ns = std::max(out.max_ns, fallback_max_ns_.load(std::memory_order_relaxed));
        out.total_ns_overflow |= fallback_total_overflow_.load(std::memory_order_relaxed);
        out.calls_overflow |= fallback_calls_overflow_.load(std::memory_order_relaxed);
        out.eligible_calls_overflow |= fallback_eligible_overflow_.load(std::memory_order_relaxed);
        out.mixed_sampling_intervals = mixed_intervals_.load(std::memory_order_relaxed);
        return out;
    }

    void Merge(const DurationSnapshot& other) noexcept {
        metrics_detail::SaturatingAdd(fallback_total_ns_, other.total_ns, fallback_total_overflow_);
        if (other.total_ns_overflow) fallback_total_overflow_.store(true, std::memory_order_relaxed);
        metrics_detail::SaturatingAdd(fallback_calls_, other.calls, fallback_calls_overflow_);
        if (other.calls_overflow) fallback_calls_overflow_.store(true, std::memory_order_relaxed);
        metrics_detail::SaturatingAdd(fallback_eligible_, other.eligible_calls,
            fallback_eligible_overflow_);
        if (other.eligible_calls_overflow)
            fallback_eligible_overflow_.store(true, std::memory_order_relaxed);
        metrics_detail::UpdateMaximum(fallback_max_ns_, other.max_ns);
        if (other.mixed_sampling_intervals ||
            (other.eligible_calls != 0 && other.sampling_interval != sampling_interval_))
            mixed_intervals_.store(true, std::memory_order_relaxed);
    }

private:
    Shard* GetShard() const noexcept {
        if (Shard* p = metrics_detail::FindShard<Shard>(this, instance_id_)) return p;
        try {
            auto owned = std::make_unique<Shard>();
            Shard* raw = owned.get();
            { std::lock_guard<std::mutex> lock(shards_mu_); shards_.push_back(std::move(owned)); }
            metrics_detail::CacheShard(this, instance_id_, raw);
            return raw;
        } catch (...) { return nullptr; }
    }

    const uint64_t instance_id_;
    uint32_t sampling_interval_ = 1;
    mutable std::mutex shards_mu_;
    mutable std::vector<std::unique_ptr<Shard>> shards_;
    std::atomic<uint64_t> fallback_total_ns_{0}, fallback_calls_{0}, fallback_max_ns_{0};
    std::atomic<uint64_t> fallback_eligible_{0};
    std::atomic<bool> fallback_total_overflow_{false}, fallback_calls_overflow_{false};
    std::atomic<bool> fallback_eligible_overflow_{false}, mixed_intervals_{false};
};

class ScopedDurationRecorder {
public:
    ScopedDurationRecorder(AtomicDurationCounter* counter, bool enabled) noexcept
        : counter_(enabled ? counter : nullptr) {
        if (!counter_) return;
        sampled_ = counter_->MarkEligible();
        if (sampled_) started_ = std::chrono::steady_clock::now();
    }
    ScopedDurationRecorder(AtomicDurationCounter& counter, bool enabled) noexcept
        : ScopedDurationRecorder(&counter, enabled) {}
    ~ScopedDurationRecorder() { Stop(); }
    void Stop() noexcept {
        if (!counter_ || !sampled_) return;
        const auto ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::steady_clock::now() - started_).count();
        counter_->Record(ns > 0 ? static_cast<uint64_t>(ns) : 0);
        sampled_ = false;
    }
    ScopedDurationRecorder(const ScopedDurationRecorder&) = delete;
    ScopedDurationRecorder& operator=(const ScopedDurationRecorder&) = delete;
private:
    AtomicDurationCounter* counter_ = nullptr;
    bool sampled_ = false;
    std::chrono::steady_clock::time_point started_{};
};

// MemTable 写入微阶段的可选观测指针集合。
// 指针均指向 DB 生命周期内的原子计数器；nullptr 表示对应观测项未启用。
// 该结构按调用栈传递，不拥有计数器，也不改变 MemTable 的数据所有权。
struct MemTableWriteMetrics {
    AtomicDurationCounter* key_encode = nullptr;
    AtomicDurationCounter* shard_lock_wait = nullptr;
    AtomicDurationCounter* skiplist_search = nullptr;
    AtomicDurationCounter* skiplist_node_create = nullptr;
    AtomicDurationCounter* skiplist_node_link = nullptr;
    AtomicDurationCounter* skiplist_random_height = nullptr;
    AtomicDurationCounter* skiplist_node_initialize = nullptr;
    AtomicDurationCounter* skiplist_node_copy = nullptr;
    AtomicDurationCounter* skiplist_accounting = nullptr;
    AtomicDurationCounter* arena_fast_allocate = nullptr;
    AtomicDurationCounter* arena_standard_block_allocate = nullptr;
    AtomicDurationCounter* arena_large_object_allocate = nullptr;
    AtomicDurationCounter* flat_chunk_allocate = nullptr;
    AtomicDurationCounter* meta_lock_wait = nullptr;
    AtomicDurationCounter* meta_append = nullptr;
    AtomicDurationCounter* flat_record_append = nullptr;
    AtomicDurationCounter* flat_run_merge = nullptr;
    AtomicDurationCounter* flat_snapshot_publish = nullptr;
    AtomicDurationCounter* flat_index_accounting = nullptr;
    AtomicDurationCounter* global_accounting = nullptr;
    AtomicDurationCounter* flat_global_accounting = nullptr;
    std::atomic<uint64_t>* skiplist_node_allocations = nullptr;
    std::atomic<uint64_t>* skiplist_node_bytes = nullptr;
    std::atomic<uint64_t>* arena_fast_allocations = nullptr;
    std::atomic<uint64_t>* arena_fallback_allocations = nullptr;
    std::atomic<uint64_t>* arena_standard_blocks = nullptr;
    std::atomic<uint64_t>* arena_large_objects = nullptr;
    std::atomic<uint64_t>* arena_standard_block_bytes = nullptr;
    std::atomic<uint64_t>* arena_large_object_bytes = nullptr;
    std::atomic<uint64_t>* arena_alignment_slack_bytes = nullptr;
    std::atomic<uint64_t>* flat_chunk_bytes = nullptr;
    std::atomic<uint64_t>* skiplist_key_heap_fallbacks = nullptr;
    std::atomic<uint64_t>* skiplist_search_steps = nullptr;
    std::atomic<uint64_t>* skiplist_comparisons = nullptr;
    std::atomic<uint64_t>* meta_records = nullptr;
    std::atomic<uint64_t>* flat_chunk_allocations = nullptr;
    std::atomic<uint64_t>* flat_run_merge_records = nullptr;
};

} // namespace lsm


namespace lsm {

    // 进程级 SST I/O / block-cache 计数。TableReader 不持有 DB 指针，逻辑块读与 Lookup 在这里累计。
    // 基准程序在每次运行前 Reset。多 DB 并发时这些计数会混在一起。
    // 全部字段 relaxed 读写：只用于统计快照，允许瞬时不一致。
    struct EngineCounters {
        static std::atomic<uint64_t> block_reads;         // 通过 CRC 的同步 SST 逻辑块读取次数
        static std::atomic<uint64_t> block_read_bytes;    // 同步 SST 逻辑块读取字节（含 trailer）
        static std::atomic<uint64_t> block_cache_lookups; // 实际调用 block cache Lookup 的次数
        static std::atomic<uint64_t> block_cache_hits;    // Lookup 命中次数
        static std::atomic<uint64_t> block_cache_misses;  // Lookup 未命中次数
        static std::atomic<uint64_t> prefetch_blocks;     // 预取的数据块数（块，迭代器扫描/compaction 流水线）
        static std::atomic<uint64_t> prefetch_bytes;      // 预取完整 SST 文件字节数（含 5B trailer）
        static std::atomic<uint64_t> iterator_direct_read_calls; // Iterator 直接文件读取请求数（次）
        static std::atomic<uint64_t> iterator_direct_read_bytes; // Iterator 直接读取返回字节数（字节，含预读窗口）

        // 功能: 全部清零。仅测量边界（基准每轮开始前）调用，无并发读写时安全。
        static void Reset() noexcept {
            block_reads.store(0, std::memory_order_relaxed);
            block_read_bytes.store(0, std::memory_order_relaxed);
            block_cache_lookups.store(0, std::memory_order_relaxed);
            block_cache_hits.store(0, std::memory_order_relaxed);
            block_cache_misses.store(0, std::memory_order_relaxed);
            prefetch_blocks.store(0, std::memory_order_relaxed);
            prefetch_bytes.store(0, std::memory_order_relaxed);
            iterator_direct_read_calls.store(0, std::memory_order_relaxed);
            iterator_direct_read_bytes.store(0, std::memory_order_relaxed);
        }
    };

    // 单库过滤器遥测。假阳性 = Bloom/前缀模型判可能存在，但表内没有该 user key。
    // 每 DB 一份（DB::filter_telemetry_，shared_ptr 同时交给各 TableReader）。
    // 全部字段 relaxed：观测 + 调参依据，无需精确同步。
    struct FilterTelemetry {
        std::atomic<uint64_t> lookups{ 0 };         // 过滤器查询总次数（次，含命中与拒绝）
        std::atomic<uint64_t> bloom_rejects{ 0 };   // 判"一定不存在"次数（真阴性，省一次磁盘读）
        std::atomic<uint64_t> bloom_hits{ 0 };      // 判"可能存在"次数（含假阳性）
        std::atomic<uint64_t> false_positives{ 0 }; // 判可能存在但表内实际无此 key（次）
        std::atomic<uint64_t> found{ 0 };           // 表内真实找到该 key 的次数（次）
        // 当前调参后的位宽（bit/key）。DB 构造时初始化为 max(1, bloom_bits_per_key)，
        // RetuneFilter 周期性写入；建表时读取（TableBuildOptions）。
        std::atomic<int> tuned_bits{ 10 };

        // 功能: 清零假阳性观测窗口（rejects/hits/false_positives），开始新一轮采样。
        // 由 AdaptiveBloomPolicy::Tune 在完成一次调参后调用；lookups/found/tuned_bits
        // 是累计量，不清。线程安全: relaxed store，仅调参线程（后台循环）调用。
        void ResetWindow() noexcept {
            bloom_rejects.store(0, std::memory_order_relaxed);
            bloom_hits.store(0, std::memory_order_relaxed);
            false_positives.store(0, std::memory_order_relaxed);
        }
    };

} // namespace lsm
