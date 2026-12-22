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

// 高频计数与计时采用有界生产者槽分片，避免所有工作线程争用同一缓存行。
// 每个线程在首次进入指标路径时，从全局位图领取一个槽位；线程退出时释放槽号。
// 每个计数器仅为实际触碰过的槽位懒分配一个分片，槽分片由计数器拥有，最多
// 128 个独立生产者槽 + 1 个超额线程共享槽。超额时只增加局部竞争，不会漏计。
// 槽位可被后续线程复用，因而线程反复创建/退出不会导致分片数量无限增长。
// 线程 TLS 只保存槽号，不保存计数器指针；计数器销毁时没有 TLS 悬空指针风险。
// eligible_calls 是所有已执行计时点的准确累计数（饱和而非回绕）；calls/count
// 只统计真实样本。采样序号按槽位独立推进，不承诺等于 floor(全局 eligible/N)。
// 实际采样率始终由真实样本数/准确调用数计算。快照 relaxed 读取，字段允许弱一致。

namespace metrics_detail {

inline constexpr uint32_t kMetricThreadShardSlots = 128;
inline constexpr uint32_t kMetricOverflowShardSlot = kMetricThreadShardSlots;
inline constexpr size_t kMetricShardSlotCount =
    static_cast<size_t>(kMetricThreadShardSlots) + 1;

inline std::array<std::atomic<uint64_t>, 2>& MetricThreadSlotBitmap() noexcept {
    // 位图只在新线程首次触碰指标及线程退出时访问，不在每次计数时访问。
    // std::atomic 的析构无资源副作用，TLS 退出阶段可以安全清除对应位。
    static std::array<std::atomic<uint64_t>, 2> bitmap{};
    return bitmap;
}

inline uint32_t AcquireMetricThreadShardSlot() noexcept {
    auto& bitmap = MetricThreadSlotBitmap();
    for (uint32_t word = 0; word < bitmap.size(); ++word) {
        uint64_t current = bitmap[word].load(std::memory_order_relaxed);
        for (;;) {
            const uint64_t available = ~current;
            if (available == 0) break;
            uint32_t bit = 0;
            while ((available & (uint64_t{1} << bit)) == 0) ++bit;
            const uint64_t desired = current | (uint64_t{1} << bit);
            // acquire 与线程退出时的 release 配对：新 owner 必须看到前一 owner
            // 在同一 slot 分片上的最后一次 atomic load/store 更新，之后才能走单写者快路径。
            if (bitmap[word].compare_exchange_weak(current, desired,
                std::memory_order_acquire, std::memory_order_relaxed))
                return word * 64 + bit;
        }
    }
    // 活跃指标线程超过 128 个时进入共享溢出槽。它仍然是准确原子计数，
    // 仅在超额线程之间增加竞争；不能因槽位耗尽而丢弃观测数据。
    return kMetricOverflowShardSlot;
}

inline void ReleaseMetricThreadShardSlot(uint32_t slot) noexcept {
    if (slot >= kMetricThreadShardSlots) return;
    auto& bitmap = MetricThreadSlotBitmap();
    const uint32_t word = slot / 64;
    const uint32_t bit = slot % 64;
    // 发布旧 owner 的全部分片更新；下一个成功领取该位的 acquire CAS 与此配对。
    bitmap[word].fetch_and(~(uint64_t{1} << bit), std::memory_order_release);
}

class MetricThreadShardLease {
public:
    MetricThreadShardLease() noexcept : slot_(AcquireMetricThreadShardSlot()) {}
    ~MetricThreadShardLease() {
        ReleaseMetricThreadShardSlot(slot_);
    }
    MetricThreadShardLease(const MetricThreadShardLease&) = delete;
    MetricThreadShardLease& operator=(const MetricThreadShardLease&) = delete;
    uint32_t slot() const noexcept { return slot_; }
private:
    uint32_t slot_;
};

inline uint32_t CurrentMetricThreadShardSlot() noexcept {
    static thread_local MetricThreadShardLease lease;
    return lease.slot();
}

inline uint64_t SaturatingIncrement(std::atomic<uint64_t>& value,
    std::atomic<bool>& overflow) noexcept {
    uint64_t current = value.load(std::memory_order_relaxed);
    for (;;) {
        if (current == UINT64_MAX) {
            overflow.store(true, std::memory_order_relaxed);
            return current;
        }
        const uint64_t next = current + 1;
        if (value.compare_exchange_weak(current, next,
            std::memory_order_relaxed, std::memory_order_relaxed))
            return next;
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


// 独占生产者槽的更新快路径。正常槽位在任一时刻只被一个线程持有，
// 因而不需要 CAS RMW；仍使用 atomic load/store，使并发 Snapshot 读取保持合法。
// overflow 槽和分片分配失败的共享后备路径必须继续使用上面的 CAS 饱和更新。
inline uint64_t SingleWriterSaturatingIncrement(std::atomic<uint64_t>& value,
    std::atomic<bool>& overflow) noexcept {
    const uint64_t current = value.load(std::memory_order_relaxed);
    if (current == UINT64_MAX) {
        overflow.store(true, std::memory_order_relaxed);
        return current;
    }
    const uint64_t next = current + 1;
    value.store(next, std::memory_order_relaxed);
    return next;
}

// 直方图先更新 bucket，再以 release 发布 count。Snapshot 先 acquire 读取 count，
// 再读取 bucket；若并发 Record 已写桶但尚未发布 count，桶总数会领先，分位数校验会拒绝该快照。
inline uint64_t SingleWriterSaturatingIncrementRelease(
    std::atomic<uint64_t>& value, std::atomic<bool>& overflow) noexcept {
    const uint64_t current = value.load(std::memory_order_relaxed);
    if (current == UINT64_MAX) {
        overflow.store(true, std::memory_order_release);
        return current;
    }
    const uint64_t next = current + 1;
    value.store(next, std::memory_order_release);
    return next;
}

inline uint64_t SaturatingIncrementRelease(
    std::atomic<uint64_t>& value, std::atomic<bool>& overflow) noexcept {
    uint64_t current = value.load(std::memory_order_relaxed);
    for (;;) {
        if (current == UINT64_MAX) {
            overflow.store(true, std::memory_order_release);
            return current;
        }
        const uint64_t next = current + 1;
        if (value.compare_exchange_weak(current, next,
            std::memory_order_release, std::memory_order_relaxed))
            return next;
    }
}

inline void SingleWriterSaturatingAdd(std::atomic<uint64_t>& target, uint64_t value,
    std::atomic<bool>& overflow) noexcept {
    if (value == 0) return;
    const uint64_t current = target.load(std::memory_order_relaxed);
    const bool over = value > UINT64_MAX - current;
    target.store(over ? UINT64_MAX : current + value, std::memory_order_relaxed);
    if (over) overflow.store(true, std::memory_order_relaxed);
}

inline void SingleWriterUpdateMaximum(std::atomic<uint64_t>& target,
    uint64_t value) noexcept {
    if (value > target.load(std::memory_order_relaxed))
        target.store(value, std::memory_order_relaxed);
}

template <class Shard>
struct ShardDirectory {
    std::mutex mutex;
    std::vector<std::unique_ptr<Shard>> owned;
    std::array<std::atomic<Shard*>, kMetricShardSlotCount> slots{};
};

/*
 * 每个线程对同一计数器会反复访问同一个分片。目录和槽指针的首次解析完成后，
 * 使用线程本地直接映射缓存保存 (计数器唯一键 -> 分片指针)，避免每次阶段计时
 * 都执行 directory_ 与 slots[slot] 两次 acquire load。
 *
 * 缓存按 Shard 类型隔离；键在对象构造时全局分配，防止计数器析构后同一地址
 * 被新对象复用时误命中旧分片。缓存冲突只导致重新查目录，不影响计数正确性。
 * 生产者线程退出时 TLS 缓存随线程销毁；计数器析构仍要求先停止并 join 生产者。
 */
inline uint64_t NextMetricShardCacheKey() noexcept {
    static std::atomic<uint64_t> next{1};
    return next.fetch_add(1, std::memory_order_relaxed);
}

template <class Shard>
struct ThreadLocalShardCache {
    static constexpr size_t kCapacity = 512; // 必须为 2 的幂
    struct Entry {
        uint64_t key = 0;
        Shard* shard = nullptr;
    };

    static Shard* Lookup(uint64_t key) noexcept {
        const Entry& entry = Entries()[static_cast<size_t>(key) & (kCapacity - 1)];
        return entry.key == key ? entry.shard : nullptr;
    }

    static void Store(uint64_t key, Shard* shard) noexcept {
        Entry& entry = Entries()[static_cast<size_t>(key) & (kCapacity - 1)];
        entry.shard = shard;
        entry.key = key;
    }

private:
    static std::array<Entry, kCapacity>& Entries() noexcept {
        static thread_local std::array<Entry, kCapacity> entries{};
        return entries;
    }
};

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
    bool shared_sampling_slot = false;
    // 仅 SnapshotQuiescent 可置 true；调用者保证所有生产者已停止并 join。
    bool quiescent_snapshot = false;

    double ObservedSamplingRatio() const noexcept {
        return eligible_count == 0 ? 0.0 :
            static_cast<double>(count) / static_cast<double>(eligible_count);
    }

    // 零 eligible 代表本窗口没有可观测机会，而不是观测比例为 0%。
    // 快照可能弱一致；若样本数短暂大于 eligible 数，也不能将其当成有效比例。
    bool ObservedSamplingRatioAvailable() const noexcept {
        return quiescent_snapshot && eligible_count != 0 && !count_overflow &&
            !eligible_count_overflow && count <= eligible_count;
    }

    LatencyPercentileBounds PercentileBounds(double percentile) const noexcept {
        // count 或桶计数发生饱和后，rank/累积分布均不再完整，不能报告分位数。
        if (count == 0 || count_overflow || buckets_overflow || std::isnan(percentile))
            return {};
        // 多个 relaxed 原子独立读取形成弱一致快照。单个 Record 先更新桶、再更新 count，
        // 因此并发 Snapshot 可能观察到桶总数与 count 暂时不相等；此时不返回分位数。
        uint64_t bucket_total = 0;
        for (const uint64_t bucket_count : buckets) {
            if (bucket_count > UINT64_MAX - bucket_total) return {};
            bucket_total += bucket_count;
        }
        if (bucket_total != count) return {};
        percentile = std::clamp(percentile, 0.0, 100.0);
        // MSVC 的 long double 与 double 等精度；UINT64_MAX 转成浮点后可能
        // 舍入到 2^64，直接转 uint64_t 会越界。P100 精确取 count，其余先限幅再转换。
        uint64_t rank = 1;
        if (percentile >= 100.0) {
            rank = count;
        } else if (percentile > 0.0) {
            const long double requested = std::ceil(
                static_cast<long double>(count) *
                static_cast<long double>(percentile) / 100.0L);
            rank = requested >= static_cast<long double>(count)
                ? count : std::max<uint64_t>(1, static_cast<uint64_t>(requested));
        }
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
        const auto bounds = PercentileBounds(percentile);
        return bounds.available ? bounds.upper_bound_ns : 0;
    }
};

class AtomicLatencyHistogram {
private:
    struct alignas(64) Shard {
        std::array<std::atomic<uint64_t>, 64> buckets{};
        std::atomic<uint64_t> count{0}, total_ns{0}, max_ns{0}, eligible_count{0};
        std::atomic<bool> count_overflow{false}, total_ns_overflow{false};
        std::atomic<bool> eligible_count_overflow{false}, buckets_overflow{false};
    };
    using Directory = metrics_detail::ShardDirectory<Shard>;

public:
    AtomicLatencyHistogram() noexcept
        : cache_key_(metrics_detail::NextMetricShardCacheKey()) {}
    // 计数器所属 DB/引擎必须先停掉所有写线程，再析构分片目录。
    ~AtomicLatencyHistogram() noexcept {
        delete directory_.load(std::memory_order_relaxed);
    }

    AtomicLatencyHistogram(const AtomicLatencyHistogram&) = delete;
    AtomicLatencyHistogram& operator=(const AtomicLatencyHistogram&) = delete;

    // 必须在工作线程启动前设置；配置发布后由并发计时线程只读。
    // 若在已有 eligible 数据后顺序更改配置，快照标记 mixed，避免把不同采样窗口
    // 冒充成同一采样策略。配置变更只发生在控制边界，不进入每次 MarkEligible 热路径。
    void SetSamplingInterval(uint32_t interval) noexcept {
        if (sampling_interval_configured_ && sampling_interval_ != interval &&
            HasEligibleCalls()) {
            mixed_sampling_intervals_ = true;
        }
        sampling_interval_ = interval;
        sampling_interval_configured_ = true;
    }

    bool MarkEligible() noexcept {
        const uint32_t slot = metrics_detail::CurrentMetricThreadShardSlot();
        uint64_t ordinal = 0;
        bool eligible_overflow = false;
        if (Shard* shard = GetShard(slot)) {
            ordinal = slot < metrics_detail::kMetricThreadShardSlots
                ? metrics_detail::SingleWriterSaturatingIncrement(
                    shard->eligible_count, shard->eligible_count_overflow)
                : metrics_detail::SaturatingIncrement(
                    shard->eligible_count, shard->eligible_count_overflow);
            eligible_overflow =
                shard->eligible_count_overflow.load(std::memory_order_relaxed);
        } else {
            fallback_shared_sampling_slot_.store(true, std::memory_order_relaxed);
            ordinal = metrics_detail::SaturatingIncrement(
                fallback_eligible_count_, fallback_eligible_count_overflow_);
            eligible_overflow =
                fallback_eligible_count_overflow_.load(std::memory_order_relaxed);
        }
        // 序号饱和后不再按固定 UINT64_MAX 做模采样，防止采样相位永久冻结。
        if (eligible_overflow) return false;
        return sampling_interval_ != 0 &&
            (sampling_interval_ == 1 || ordinal % sampling_interval_ == 0);
    }

    void Record(uint64_t ns) noexcept {
        size_t bucket = 0;
        for (uint64_t value = ns; value > 1 && bucket < 63; value >>= 1) ++bucket;
        const uint32_t slot = metrics_detail::CurrentMetricThreadShardSlot();
        if (Shard* shard = GetShard(slot)) {
            if (slot < metrics_detail::kMetricThreadShardSlots) {
                metrics_detail::SingleWriterSaturatingIncrement(
                    shard->buckets[bucket], shard->buckets_overflow);
                metrics_detail::SingleWriterSaturatingIncrementRelease(
                    shard->count, shard->count_overflow);
                metrics_detail::SingleWriterSaturatingAdd(
                    shard->total_ns, ns, shard->total_ns_overflow);
                metrics_detail::SingleWriterUpdateMaximum(shard->max_ns, ns);
            } else {
                metrics_detail::SaturatingIncrement(
                    shard->buckets[bucket], shard->buckets_overflow);
                metrics_detail::SaturatingIncrementRelease(shard->count, shard->count_overflow);
                metrics_detail::SaturatingAdd(
                    shard->total_ns, ns, shard->total_ns_overflow);
                metrics_detail::UpdateMaximum(shard->max_ns, ns);
            }
        } else {
            // 分片目录或节点分配失败：共享后备路径保留 CAS，避免多线程丢计数。
            metrics_detail::SaturatingIncrement(
                fallback_buckets_[bucket], fallback_buckets_overflow_);
            metrics_detail::SaturatingIncrementRelease(
                fallback_count_, fallback_count_overflow_);
            metrics_detail::SaturatingAdd(fallback_total_ns_, ns, fallback_total_overflow_);
            metrics_detail::UpdateMaximum(fallback_max_ns_, ns);
        }
    }

    LatencyHistogramSnapshot Snapshot() const noexcept {
        LatencyHistogramSnapshot out;
        out.sampling_interval = sampling_interval_;
        out.per_shard_sampling = true;
        out.mixed_sampling_intervals = mixed_sampling_intervals_;
        if (Directory* directory = directory_.load(std::memory_order_acquire)) {
            std::lock_guard<std::mutex> lock(directory->mutex);
            out.shared_sampling_slot =
                directory->slots[metrics_detail::kMetricOverflowShardSlot].load(
                    std::memory_order_relaxed) != nullptr;
            for (const auto& owned : directory->owned) {
                const Shard& shard = *owned;
                // acquire count first: it publishes the bucket increments preceding Record.
                const uint64_t committed_count =
                    shard.count.load(std::memory_order_acquire);
                metrics_detail::SaturatingAdd(&out.count,
                    committed_count, &out.count_overflow);
                for (size_t i = 0; i < out.buckets.size(); ++i) {
                    metrics_detail::SaturatingAdd(&out.buckets[i],
                        shard.buckets[i].load(std::memory_order_relaxed),
                        &out.buckets_overflow);
                }
                metrics_detail::SaturatingAdd(&out.total_ns,
                    shard.total_ns.load(std::memory_order_relaxed), &out.total_ns_overflow);
                metrics_detail::SaturatingAdd(&out.eligible_count,
                    shard.eligible_count.load(std::memory_order_relaxed),
                    &out.eligible_count_overflow);
                out.max_ns = std::max(out.max_ns,
                    shard.max_ns.load(std::memory_order_relaxed));
                out.count_overflow |= shard.count_overflow.load(std::memory_order_relaxed);
                out.total_ns_overflow |= shard.total_ns_overflow.load(std::memory_order_relaxed);
                out.eligible_count_overflow |=
                    shard.eligible_count_overflow.load(std::memory_order_relaxed);
                out.buckets_overflow |= shard.buckets_overflow.load(std::memory_order_relaxed);
            }
        }
        const uint64_t fallback_count =
            fallback_count_.load(std::memory_order_acquire);
        metrics_detail::SaturatingAdd(&out.count, fallback_count, &out.count_overflow);
        for (size_t i = 0; i < out.buckets.size(); ++i) {
            metrics_detail::SaturatingAdd(&out.buckets[i],
                fallback_buckets_[i].load(std::memory_order_relaxed), &out.buckets_overflow);
        }
        out.shared_sampling_slot |=
            fallback_shared_sampling_slot_.load(std::memory_order_relaxed);
        metrics_detail::SaturatingAdd(&out.total_ns,
            fallback_total_ns_.load(std::memory_order_relaxed), &out.total_ns_overflow);
        metrics_detail::SaturatingAdd(&out.eligible_count,
            fallback_eligible_count_.load(std::memory_order_relaxed),
            &out.eligible_count_overflow);
        out.max_ns = std::max(out.max_ns,
            fallback_max_ns_.load(std::memory_order_relaxed));
        out.count_overflow |= fallback_count_overflow_.load(std::memory_order_relaxed);
        out.total_ns_overflow |= fallback_total_overflow_.load(std::memory_order_relaxed);
        out.eligible_count_overflow |=
            fallback_eligible_count_overflow_.load(std::memory_order_relaxed);
        out.buckets_overflow |= fallback_buckets_overflow_.load(std::memory_order_relaxed);
        return out;
    }

    // 仅允许在所有调用 Record/MarkEligible 的线程停止并 join 后调用。
    // 普通 Snapshot 始终标记弱一致；此接口的静止窗口快照可用于采样率统计。
    LatencyHistogramSnapshot SnapshotQuiescent() const noexcept {
        auto out = Snapshot();
        out.weakly_consistent = false;
        out.quiescent_snapshot = true;
        return out;
    }

    // 重置累计窗口。调用方必须先停止并 join 所有 Record/MarkEligible 生产者，
    // 并确保没有并发 Snapshot；采样间隔与已分配分片保留，采样序号从零重新开始。
    void Reset() noexcept {
        if (Directory* directory = directory_.load(std::memory_order_acquire)) {
            std::lock_guard<std::mutex> lock(directory->mutex);
            for (const auto& owned : directory->owned) {
                Shard& shard = *owned;
                for (auto& bucket : shard.buckets) bucket.store(0, std::memory_order_relaxed);
                shard.count.store(0, std::memory_order_relaxed);
                shard.total_ns.store(0, std::memory_order_relaxed);
                shard.max_ns.store(0, std::memory_order_relaxed);
                shard.eligible_count.store(0, std::memory_order_relaxed);
                shard.count_overflow.store(false, std::memory_order_relaxed);
                shard.total_ns_overflow.store(false, std::memory_order_relaxed);
                shard.eligible_count_overflow.store(false, std::memory_order_relaxed);
                shard.buckets_overflow.store(false, std::memory_order_relaxed);
            }
        }
        for (auto& bucket : fallback_buckets_) bucket.store(0, std::memory_order_relaxed);
        fallback_count_.store(0, std::memory_order_relaxed);
        fallback_total_ns_.store(0, std::memory_order_relaxed);
        fallback_max_ns_.store(0, std::memory_order_relaxed);
        fallback_eligible_count_.store(0, std::memory_order_relaxed);
        fallback_count_overflow_.store(false, std::memory_order_relaxed);
        fallback_total_overflow_.store(false, std::memory_order_relaxed);
        fallback_eligible_count_overflow_.store(false, std::memory_order_relaxed);
        fallback_buckets_overflow_.store(false, std::memory_order_relaxed);
        fallback_shared_sampling_slot_.store(false, std::memory_order_relaxed);
        mixed_sampling_intervals_ = false;
    }

private:
    bool HasEligibleCalls() const noexcept {
        if (fallback_eligible_count_.load(std::memory_order_relaxed) != 0) return true;
        Directory* directory = directory_.load(std::memory_order_acquire);
        if (!directory) return false;
        std::lock_guard<std::mutex> lock(directory->mutex);
        for (const auto& owned : directory->owned) {
            if (owned->eligible_count.load(std::memory_order_relaxed) != 0) return true;
        }
        return false;
    }

    Directory* GetDirectory() const noexcept {
        Directory* existing = directory_.load(std::memory_order_acquire);
        if (existing) return existing;
        try {
            auto* created = new Directory();
            Directory* expected = nullptr;
            if (directory_.compare_exchange_strong(expected, created,
                std::memory_order_acq_rel, std::memory_order_acquire)) {
                return created;
            }
            delete created;
            return expected;
        } catch (...) {
            return nullptr;
        }
    }

    Shard* GetShard(uint32_t slot) const noexcept {
        // 热路径先查 TLS；缓存仅属于当前线程，且 cache_key_ 不会随对象地址复用。
        if (Shard* cached =
            metrics_detail::ThreadLocalShardCache<Shard>::Lookup(cache_key_))
            return cached;

        Directory* directory = GetDirectory();
        if (!directory) return nullptr;
        auto& slot_ptr = directory->slots[slot];
        if (Shard* cached = slot_ptr.load(std::memory_order_acquire)) {
            metrics_detail::ThreadLocalShardCache<Shard>::Store(cache_key_, cached);
            return cached;
        }
        try {
            std::lock_guard<std::mutex> lock(directory->mutex);
            if (Shard* cached = slot_ptr.load(std::memory_order_relaxed)) {
                metrics_detail::ThreadLocalShardCache<Shard>::Store(cache_key_, cached);
                return cached;
            }
            auto owned = std::make_unique<Shard>();
            Shard* raw = owned.get();
            directory->owned.push_back(std::move(owned));
            slot_ptr.store(raw, std::memory_order_release);
            metrics_detail::ThreadLocalShardCache<Shard>::Store(cache_key_, raw);
            return raw;
        } catch (...) {
            return nullptr;
        }
    }

    // 独立使用时保持历史默认 1/64；DB 构造期会按 Options 显式覆盖。
    uint32_t sampling_interval_ = 64;
    bool sampling_interval_configured_ = false;
    bool mixed_sampling_intervals_ = false;
    mutable std::atomic<Directory*> directory_{nullptr};
    std::array<std::atomic<uint64_t>, 64> fallback_buckets_{};
    std::atomic<uint64_t> fallback_count_{0}, fallback_total_ns_{0}, fallback_max_ns_{0};
    std::atomic<uint64_t> fallback_eligible_count_{0};
    std::atomic<bool> fallback_count_overflow_{false}, fallback_total_overflow_{false};
    std::atomic<bool> fallback_eligible_count_overflow_{false}, fallback_buckets_overflow_{false};
    std::atomic<bool> fallback_shared_sampling_slot_{false};
    const uint64_t cache_key_;
};

class ScopedLatencyTimer {
public:
    ScopedLatencyTimer(AtomicLatencyHistogram& histogram, bool enabled) noexcept
        : histogram_(enabled ? &histogram : nullptr) {
        if (!histogram_) return;
        sampled_ = histogram_->MarkEligible();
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
    bool shared_sampling_slot = false;
    // 仅 SnapshotQuiescent 可置 true；调用者保证所有生产者已停止并 join。
    bool quiescent_snapshot = false;

    double ObservedSamplingRatio() const noexcept {
        return eligible_calls == 0 ? 0.0 :
            static_cast<double>(calls) / static_cast<double>(eligible_calls);
    }

    // 与直方图相同：没有 eligible 事件时比例不可用；弱一致快照出现 calls > eligible
    // 时也不可用。sampling_interval=0 且 eligible>0 则表示明确的只计数模式，比例为 0。
    bool ObservedSamplingRatioAvailable() const noexcept {
        return quiescent_snapshot && eligible_calls != 0 && !calls_overflow &&
            !eligible_calls_overflow && calls <= eligible_calls;
    }

    // 只有原始样本完整、采样已启用、分母非零且配置一致时，才允许外推阶段总耗时。
    // interval=0 表示只计数不计时；不能因 eligible/calls 饱和而伪造一个 UINT64_MAX 耗时。
    bool EstimatedTotalNsAvailable() const noexcept {
        return quiescent_snapshot && sampling_interval != 0 && calls != 0 &&
            eligible_calls != 0 && calls <= eligible_calls &&
            !total_ns_overflow && !calls_overflow && !eligible_calls_overflow &&
            !mixed_sampling_intervals;
    }

    // 仅表示原始样本耗时饱和，或一个本来可用的外推估算触及 uint64_t 上限。
    // 调用方应先检查 EstimatedTotalNsAvailable()；不可用不等于估算溢出。
    bool EstimatedTotalNsOverflowed() const noexcept {
        if (total_ns_overflow) return true;
        if (!EstimatedTotalNsAvailable()) return false;
        const long double estimate = static_cast<long double>(total_ns) *
            static_cast<long double>(eligible_calls) / static_cast<long double>(calls);
        return estimate >= static_cast<long double>(
            (std::numeric_limits<uint64_t>::max)());
    }

    uint64_t EstimatedTotalNs() const noexcept {
        if (total_ns_overflow || EstimatedTotalNsOverflowed())
            return (std::numeric_limits<uint64_t>::max)();
        if (!EstimatedTotalNsAvailable()) return 0;
        const long double estimate = static_cast<long double>(total_ns) *
            static_cast<long double>(eligible_calls) / static_cast<long double>(calls);
        return static_cast<uint64_t>(estimate);
    }
};

inline void MergeDurationSnapshot(DurationSnapshot* total,
    const DurationSnapshot& active) noexcept {
    if (!total) return;
    const bool empty = total->total_ns == 0 && total->calls == 0 &&
        total->eligible_calls == 0;
    metrics_detail::SaturatingAdd(&total->total_ns, active.total_ns,
        &total->total_ns_overflow);
    total->total_ns_overflow |= active.total_ns_overflow;
    metrics_detail::SaturatingAdd(&total->calls, active.calls, &total->calls_overflow);
    metrics_detail::SaturatingAdd(&total->eligible_calls, active.eligible_calls,
        &total->eligible_calls_overflow);
    total->calls_overflow |= active.calls_overflow;
    total->eligible_calls_overflow |= active.eligible_calls_overflow;
    total->max_ns = std::max(total->max_ns, active.max_ns);
    if (empty) {
        total->sampling_interval = active.sampling_interval;
        total->quiescent_snapshot = active.quiescent_snapshot;
        total->weakly_consistent = active.weakly_consistent;
    } else {
        total->quiescent_snapshot = total->quiescent_snapshot && active.quiescent_snapshot;
        total->weakly_consistent = total->weakly_consistent || active.weakly_consistent;
        if (active.eligible_calls != 0 && total->sampling_interval != active.sampling_interval) {
            total->sampling_interval = active.sampling_interval;
            total->mixed_sampling_intervals = true;
        }
    }
    total->mixed_sampling_intervals |= active.mixed_sampling_intervals;
    total->per_shard_sampling |= active.per_shard_sampling;
    total->shared_sampling_slot |= active.shared_sampling_slot;
}

class AtomicDurationCounter {
private:
    struct alignas(64) Shard {
        std::atomic<uint64_t> total_ns{0}, calls{0}, max_ns{0}, eligible_calls{0};
        std::atomic<bool> total_overflow{false}, calls_overflow{false}, eligible_overflow{false};
    };
    using Directory = metrics_detail::ShardDirectory<Shard>;

public:
    AtomicDurationCounter() noexcept
        : cache_key_(metrics_detail::NextMetricShardCacheKey()) {}
    // DB/WAL 在销毁前必须先停止并 join 所有使用该计数器的工作线程。
    ~AtomicDurationCounter() noexcept {
        delete directory_.load(std::memory_order_relaxed);
    }

    AtomicDurationCounter(const AtomicDurationCounter&) = delete;
    AtomicDurationCounter& operator=(const AtomicDurationCounter&) = delete;

    // 必须在工作线程启动前配置；配置完成后采样间隔只读。
    // 配置必须在 worker 启动前完成。若已有 eligible 事件后改变 interval，
// 当前累计窗口混用了两种采样率，不能再外推成同一口径。
    void SetSamplingInterval(uint32_t interval) noexcept {
        if (sampling_interval_configured_ && sampling_interval_ != interval &&
            HasEligibleCalls()) {
            mixed_intervals_.store(true, std::memory_order_relaxed);
        }
        sampling_interval_ = interval;
        sampling_interval_configured_ = true;
    }

    bool MarkEligible() noexcept {
        const uint32_t slot = metrics_detail::CurrentMetricThreadShardSlot();
        uint64_t ordinal = 0;
        bool eligible_overflow = false;
        if (Shard* shard = GetShard(slot)) {
            ordinal = slot < metrics_detail::kMetricThreadShardSlots
                ? metrics_detail::SingleWriterSaturatingIncrement(
                    shard->eligible_calls, shard->eligible_overflow)
                : metrics_detail::SaturatingIncrement(
                    shard->eligible_calls, shard->eligible_overflow);
            eligible_overflow =
                shard->eligible_overflow.load(std::memory_order_relaxed);
        } else {
            fallback_shared_sampling_slot_.store(true, std::memory_order_relaxed);
            ordinal = metrics_detail::SaturatingIncrement(
                fallback_eligible_calls_, fallback_eligible_overflow_);
            eligible_overflow =
                fallback_eligible_overflow_.load(std::memory_order_relaxed);
        }
        // 饱和以后 ordinal 固定为 UINT64_MAX，停止取模采样，避免采样频率失真。
        if (eligible_overflow) return false;
        return sampling_interval_ != 0 &&
            (sampling_interval_ == 1 || ordinal % sampling_interval_ == 0);
    }

    void Record(uint64_t ns) noexcept {
        const uint32_t slot = metrics_detail::CurrentMetricThreadShardSlot();
        if (Shard* shard = GetShard(slot)) {
            if (slot < metrics_detail::kMetricThreadShardSlots) {
                metrics_detail::SingleWriterSaturatingAdd(
                    shard->total_ns, ns, shard->total_overflow);
                metrics_detail::SingleWriterSaturatingIncrement(
                    shard->calls, shard->calls_overflow);
                metrics_detail::SingleWriterUpdateMaximum(shard->max_ns, ns);
            } else {
                metrics_detail::SaturatingAdd(shard->total_ns, ns, shard->total_overflow);
                metrics_detail::SaturatingIncrement(shard->calls, shard->calls_overflow);
                metrics_detail::UpdateMaximum(shard->max_ns, ns);
            }
        } else {
            metrics_detail::SaturatingAdd(
                fallback_total_ns_, ns, fallback_total_overflow_);
            metrics_detail::SaturatingIncrement(fallback_calls_, fallback_calls_overflow_);
            metrics_detail::UpdateMaximum(fallback_max_ns_, ns);
        }
    }

    DurationSnapshot Snapshot() const noexcept {
        DurationSnapshot out;
        out.sampling_interval = sampling_interval_;
        out.per_shard_sampling = true;
        if (Directory* directory = directory_.load(std::memory_order_acquire)) {
            std::lock_guard<std::mutex> lock(directory->mutex);
            out.shared_sampling_slot =
                directory->slots[metrics_detail::kMetricOverflowShardSlot].load(
                    std::memory_order_relaxed) != nullptr;
            for (const auto& owned : directory->owned) {
                const Shard& shard = *owned;
                metrics_detail::SaturatingAdd(&out.total_ns,
                    shard.total_ns.load(std::memory_order_relaxed), &out.total_ns_overflow);
                metrics_detail::SaturatingAdd(&out.calls,
                    shard.calls.load(std::memory_order_relaxed), &out.calls_overflow);
                metrics_detail::SaturatingAdd(&out.eligible_calls,
                    shard.eligible_calls.load(std::memory_order_relaxed),
                    &out.eligible_calls_overflow);
                out.max_ns = std::max(out.max_ns,
                    shard.max_ns.load(std::memory_order_relaxed));
                out.total_ns_overflow |= shard.total_overflow.load(std::memory_order_relaxed);
                out.calls_overflow |= shard.calls_overflow.load(std::memory_order_relaxed);
                out.eligible_calls_overflow |=
                    shard.eligible_overflow.load(std::memory_order_relaxed);
            }
        }
        metrics_detail::SaturatingAdd(&out.total_ns,
            fallback_total_ns_.load(std::memory_order_relaxed), &out.total_ns_overflow);
        metrics_detail::SaturatingAdd(&out.calls,
            fallback_calls_.load(std::memory_order_relaxed), &out.calls_overflow);
        metrics_detail::SaturatingAdd(&out.eligible_calls,
            fallback_eligible_calls_.load(std::memory_order_relaxed),
            &out.eligible_calls_overflow);
        out.max_ns = std::max(out.max_ns,
            fallback_max_ns_.load(std::memory_order_relaxed));
        out.shared_sampling_slot |=
            fallback_shared_sampling_slot_.load(std::memory_order_relaxed);
        out.total_ns_overflow |= fallback_total_overflow_.load(std::memory_order_relaxed);
        out.calls_overflow |= fallback_calls_overflow_.load(std::memory_order_relaxed);
        out.eligible_calls_overflow |=
            fallback_eligible_overflow_.load(std::memory_order_relaxed);
        out.mixed_sampling_intervals = mixed_intervals_.load(std::memory_order_relaxed);
        return out;
    }

    // 仅允许在所有调用 Record/MarkEligible 的线程停止并 join 后调用。
    // 普通 Snapshot 保留弱一致语义；只有此静止窗口快照可用于耗时外推。
    DurationSnapshot SnapshotQuiescent() const noexcept {
        auto out = Snapshot();
        // 已合并的历史弱一致数据无法因当前线程静止而变成精确数据。
        if (!fallback_weak_source_.load(std::memory_order_relaxed)) {
            out.weakly_consistent = false;
            out.quiescent_snapshot = true;
        }
        return out;
    }

    void Merge(const DurationSnapshot& other) noexcept {
        // WAL 代际收割只向共享后备累计器合并；运行中的 producer shard 不被覆写。
        metrics_detail::SaturatingAdd(
            fallback_total_ns_, other.total_ns, fallback_total_overflow_);
        if (other.total_ns_overflow)
            fallback_total_overflow_.store(true, std::memory_order_relaxed);
        metrics_detail::SaturatingAdd(
            fallback_calls_, other.calls, fallback_calls_overflow_);
        if (other.calls_overflow)
            fallback_calls_overflow_.store(true, std::memory_order_relaxed);
        metrics_detail::SaturatingAdd(
            fallback_eligible_calls_, other.eligible_calls, fallback_eligible_overflow_);
        if (other.eligible_calls_overflow)
            fallback_eligible_overflow_.store(true, std::memory_order_relaxed);
        metrics_detail::UpdateMaximum(fallback_max_ns_, other.max_ns);
        if (other.weakly_consistent || !other.quiescent_snapshot)
            fallback_weak_source_.store(true, std::memory_order_relaxed);
        if (other.mixed_sampling_intervals ||
            (other.eligible_calls != 0 && other.sampling_interval != sampling_interval_)) {
            mixed_intervals_.store(true, std::memory_order_relaxed);
        }
        if (other.shared_sampling_slot)
            fallback_shared_sampling_slot_.store(true, std::memory_order_relaxed);
    }

    // 重置累计窗口。调用方必须先停止并 join 所有 Record/MarkEligible 生产者，
    // 并确保没有并发 Snapshot；采样间隔与已分配分片保留，采样序号从零重新开始。
    void Reset() noexcept {
        if (Directory* directory = directory_.load(std::memory_order_acquire)) {
            std::lock_guard<std::mutex> lock(directory->mutex);
            for (const auto& owned : directory->owned) {
                Shard& shard = *owned;
                shard.total_ns.store(0, std::memory_order_relaxed);
                shard.calls.store(0, std::memory_order_relaxed);
                shard.max_ns.store(0, std::memory_order_relaxed);
                shard.eligible_calls.store(0, std::memory_order_relaxed);
                shard.total_overflow.store(false, std::memory_order_relaxed);
                shard.calls_overflow.store(false, std::memory_order_relaxed);
                shard.eligible_overflow.store(false, std::memory_order_relaxed);
            }
        }
        fallback_total_ns_.store(0, std::memory_order_relaxed);
        fallback_calls_.store(0, std::memory_order_relaxed);
        fallback_max_ns_.store(0, std::memory_order_relaxed);
        fallback_eligible_calls_.store(0, std::memory_order_relaxed);
        fallback_shared_sampling_slot_.store(false, std::memory_order_relaxed);
        fallback_total_overflow_.store(false, std::memory_order_relaxed);
        fallback_calls_overflow_.store(false, std::memory_order_relaxed);
        fallback_eligible_overflow_.store(false, std::memory_order_relaxed);
        fallback_weak_source_.store(false, std::memory_order_relaxed);
        mixed_intervals_.store(false, std::memory_order_relaxed);
    }

private:
    bool HasEligibleCalls() const noexcept {
        if (fallback_eligible_calls_.load(std::memory_order_relaxed) != 0) return true;
        Directory* directory = directory_.load(std::memory_order_acquire);
        if (!directory) return false;
        std::lock_guard<std::mutex> lock(directory->mutex);
        for (const auto& owned : directory->owned) {
            if (owned->eligible_calls.load(std::memory_order_relaxed) != 0) return true;
        }
        return false;
    }

    Directory* GetDirectory() const noexcept {
        Directory* existing = directory_.load(std::memory_order_acquire);
        if (existing) return existing;
        try {
            auto* created = new Directory();
            Directory* expected = nullptr;
            if (directory_.compare_exchange_strong(expected, created,
                std::memory_order_acq_rel, std::memory_order_acquire)) {
                return created;
            }
            delete created;
            return expected;
        } catch (...) {
            return nullptr;
        }
    }

    Shard* GetShard(uint32_t slot) const noexcept {
        // 热路径先查 TLS；缓存仅属于当前线程，且 cache_key_ 不会随对象地址复用。
        if (Shard* cached =
            metrics_detail::ThreadLocalShardCache<Shard>::Lookup(cache_key_))
            return cached;

        Directory* directory = GetDirectory();
        if (!directory) return nullptr;
        auto& slot_ptr = directory->slots[slot];
        if (Shard* cached = slot_ptr.load(std::memory_order_acquire)) {
            metrics_detail::ThreadLocalShardCache<Shard>::Store(cache_key_, cached);
            return cached;
        }
        try {
            std::lock_guard<std::mutex> lock(directory->mutex);
            if (Shard* cached = slot_ptr.load(std::memory_order_relaxed)) {
                metrics_detail::ThreadLocalShardCache<Shard>::Store(cache_key_, cached);
                return cached;
            }
            auto owned = std::make_unique<Shard>();
            Shard* raw = owned.get();
            directory->owned.push_back(std::move(owned));
            slot_ptr.store(raw, std::memory_order_release);
            metrics_detail::ThreadLocalShardCache<Shard>::Store(cache_key_, raw);
            return raw;
        } catch (...) {
            return nullptr;
        }
    }

    uint32_t sampling_interval_ = 1;
    bool sampling_interval_configured_ = false;
    mutable std::atomic<Directory*> directory_{nullptr};
    std::atomic<uint64_t> fallback_total_ns_{0}, fallback_calls_{0}, fallback_max_ns_{0};
    std::atomic<uint64_t> fallback_eligible_calls_{0};
    std::atomic<bool> fallback_shared_sampling_slot_{false};
    std::atomic<bool> fallback_total_overflow_{false}, fallback_calls_overflow_{false};
    std::atomic<bool> fallback_eligible_overflow_{false}, mixed_intervals_{false};
    std::atomic<bool> fallback_weak_source_{false};
    const uint64_t cache_key_;
};

// RAII 阶段计时器。未采中的调用不读取时钟；Stop 可以提前结算且可重复调用。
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
