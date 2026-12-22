// ============================================================================
// 文件: include/lsm/metrics.h
// 模块: 引擎观测计数
// 职责: 定义进程级 I/O 计数（EngineCounters）与单库过滤器遥测（FilterTelemetry）。
//
// 设计要点:
//   - 全部 atomic + relaxed：纯观测量，不承载任何数据同步语义；
//     relaxed 只定义内存序，不代表更新没有成本，实际开销由独立基准测量。
//   - EngineCounters 是 static 进程级：TableReader 不持 DB 指针，只能记到全局。
//   - FilterTelemetry 每 DB 一份，是自适应 Bloom 调参（Tune）的数据来源。
// 性能相关: 观测数据可用于读放大（块读/缓存命中/预取）与过滤器有效性
//           （假阳性率）分析；采集开销取决于启用范围与调用频率，参见
//           benchmarks/bench_metrics_overhead.cpp 的关闭/低采样/全采样对照。
// 注意事项: 多 DB 并发时 EngineCounters 混在一起，单库结论需隔离运行；
//           Reset/ResetWindow 只能在没有并发读数的测量边界调用。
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

namespace lsm {

// 固定 64 桶的近似延迟直方图。桶边界按 2 的幂次增长，百分位返回桶上界，
// 明确这是近似值而非伪精确值；不保存逐请求样本，内存占用恒定。
struct LatencyPercentileBounds {
    uint64_t rank = 0;             // 最近秩定义下的 1-based 样本秩
    uint64_t lower_bound_ns = 0;   // 命中桶的下界（包含）
    uint64_t upper_bound_ns = 0;   // 命中桶的上界（包含）；P 值只可报告为近似值
    bool available = false;        // 弱一致快照下若桶累计不足目标秩，则边界不可用
};

struct LatencyHistogramSnapshot {
    std::array<uint64_t, 64> buckets{};
    uint64_t count = 0;
    uint64_t total_ns = 0;
    uint64_t max_ns = 0;
    // eligible_count 是进入计时点的调用数；count 是真正完成计时并入桶的样本数。
    // 二者不同：采样率为 1/N 时，count 不是请求总数。
    uint64_t eligible_count = 0;
    uint32_t sampling_interval = 0; // 0=未配置/未采样；1=全量；N=每 N 个该直方图 eligible 调用采一个
    bool weakly_consistent = true;  // 各原子字段 relaxed 读取，不构成同一时刻的原子快照
    bool total_ns_overflow = false;  // true 表示累计耗时已饱和到 UINT64_MAX

    // 实际样本覆盖率。并发快照可能短暂出现 count 与 eligible_count 的读时差。
    double ObservedSamplingRatio() const noexcept {
        return eligible_count == 0 ? 0.0 :
            static_cast<double>(count) / static_cast<double>(eligible_count);
    }

    // 返回分位数命中的桶边界，而不是伪精确单点。
    // 固定桶为 [0,1]、[2,3]、[4,7]……[2^62,2^63-1]、[2^63,UINT64_MAX]。
    LatencyPercentileBounds PercentileBounds(double percentile) const noexcept {
        if (count == 0 || std::isnan(percentile)) return {};
        percentile = std::clamp(percentile, 0.0, 100.0);
        // 最近秩定义：rank=max(1, ceil(p*N/100))。因此 P0 与 P1
        // 都落在最小样本桶；P100 落在最大样本桶（返回保守桶上界）。
        const uint64_t rank = std::max<uint64_t>(
            1, static_cast<uint64_t>(std::ceil(static_cast<long double>(count) *
                static_cast<long double>(percentile) / 100.0L)));
        uint64_t cumulative = 0;
        for (size_t i = 0; i < buckets.size(); ++i) {
            cumulative += buckets[i];
            if (cumulative >= rank) {
                // Record() 将 [2^i, 2^(i+1)-1] 映射到 i 桶；
                // i=63 单独饱和，避免移位 64 位。
                const uint64_t lower = i == 0 ? 0 : (uint64_t{1} << i);
                const uint64_t upper = i == 0 ? 1 :
                    (i == 63 ? UINT64_MAX : (uint64_t{1} << (i + 1)) - 1);
                return {rank, lower, upper, true};
            }
        }
        // relaxed 并发读取时桶计数可能暂时与 count 不匹配；不编造分位数。
        return {rank, 0, 0, false};
    }

    // 兼容便捷接口：返回桶上界；报告中应使用“≈”并同时披露桶区间。
    uint64_t PercentileNs(double percentile) const noexcept {
        const auto bounds = PercentileBounds(percentile);
        return bounds.available ? bounds.upper_bound_ns : 0;
    }
};

class AtomicLatencyHistogram {
public:
    void Record(uint64_t ns) noexcept {
        size_t bucket = 0;
        for (uint64_t v = ns; v > 1 && bucket < 63; v >>= 1) ++bucket;
        buckets_[bucket].fetch_add(1, std::memory_order_relaxed);
        count_.fetch_add(1, std::memory_order_relaxed);
        SaturatingAdd(total_ns_, ns, total_ns_overflow_);
        uint64_t old = max_ns_.load(std::memory_order_relaxed);
        while (old < ns && !max_ns_.compare_exchange_weak(
            old, ns, std::memory_order_relaxed, std::memory_order_relaxed)) {}
    }

    uint64_t MarkEligible(uint32_t sample_every) noexcept {
        // 采样间隔通常在 DB 启动后保持不变。仅当配置确实变化时才发布，
        // 避免每条 Put 都对共享缓存行执行 atomic store；并发首次发布由 CAS
        // 收敛为一次成功写入。interval=0 也必须发布，以准确反映关闭采样状态。
        uint32_t configured = sampling_interval_.load(std::memory_order_relaxed);
        if (configured != sample_every) {
            sampling_interval_.compare_exchange_strong(configured, sample_every,
                std::memory_order_relaxed, std::memory_order_relaxed);
        }
        return eligible_count_.fetch_add(1, std::memory_order_relaxed) + 1;
    }

    LatencyHistogramSnapshot Snapshot() const noexcept {
        LatencyHistogramSnapshot out;
        out.count = count_.load(std::memory_order_relaxed);
        out.total_ns = total_ns_.load(std::memory_order_relaxed);
        out.total_ns_overflow = total_ns_overflow_.load(std::memory_order_relaxed);
        out.max_ns = max_ns_.load(std::memory_order_relaxed);
        out.eligible_count = eligible_count_.load(std::memory_order_relaxed);
        out.sampling_interval = sampling_interval_.load(std::memory_order_relaxed);
        for (size_t i = 0; i < buckets_.size(); ++i)
            out.buckets[i] = buckets_[i].load(std::memory_order_relaxed);
        return out;
    }

private:
    static void SaturatingAdd(std::atomic<uint64_t>& target, uint64_t value,
        std::atomic<bool>& overflow) noexcept {
        uint64_t current = target.load(std::memory_order_relaxed);
        for (;;) {
            const uint64_t next =
                value > UINT64_MAX - current ? UINT64_MAX : current + value;
            if (target.compare_exchange_weak(current, next,
                std::memory_order_relaxed, std::memory_order_relaxed)) {
                if (next == UINT64_MAX && value != 0 && value > UINT64_MAX - current)
                    overflow.store(true, std::memory_order_relaxed);
                return;
            }
        }
    }

    std::array<std::atomic<uint64_t>, 64> buckets_{};
    std::atomic<uint64_t> count_{0}, total_ns_{0}, max_ns_{0}, eligible_count_{0};
    std::atomic<bool> total_ns_overflow_{false};
    std::atomic<uint32_t> sampling_interval_{0};
};

// 高频写路径默认 1/64 采样，后台阶段可全量采样。eligible_count 记录进入计时点的
// 调用数，count 记录实际样本数；快照各字段仍是 relaxed 弱一致读取。
// 各直方图使用独立的原子 eligible 序号，避免不同直方图之间串扰。
class ScopedLatencyTimer {
public:
    ScopedLatencyTimer(AtomicLatencyHistogram& histogram, bool enabled,
        uint32_t sample_every = 64) noexcept : histogram_(enabled ? &histogram : nullptr) {
        if (!histogram_) return;
        // 关闭分布采样时仍统计 eligible 次数并明确写入 interval=0；
        // 不读取时钟、不更新延迟桶，实际样本数保持为 0。
        const uint64_t ordinal = histogram_->MarkEligible(sample_every);
        if (sample_every == 0) return;
        // 按“本直方图”的 eligible 序号采样，不与其他直方图共享序号。
        sampled_ = (ordinal % sample_every) == 0;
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

// 累计阶段计时：独立于延迟直方图，提供采样数、eligible 数与近似总耗时。
// calls/total_ns/max_ns 只覆盖真实计时样本；eligible_calls 是进入阶段计时器的总次数。
// 非全采样时 EstimatedTotalNs() = 样本均值 × 本阶段 eligible 数；这是估算，不是精确累计。
struct DurationSnapshot {
    uint64_t total_ns = 0;          // 实际样本耗时和（ns）
    uint64_t calls = 0;             // 实际完成计时的样本数
    uint64_t max_ns = 0;            // 采样子集最大单次耗时（ns）
    bool weakly_consistent = true;  // 保留原聚合初始化字段顺序
    uint64_t eligible_calls = 0;    // 进入计时器的调用总数
    uint32_t sampling_interval = 1; // 0=关闭高频采样；1=全采样；N=每 N 次采 1 次
    bool total_ns_overflow = false;  // true 表示累计耗时已饱和到 UINT64_MAX

    double ObservedSamplingRatio() const noexcept {
        return eligible_calls == 0 ? 0.0 :
            static_cast<double>(calls) / static_cast<double>(eligible_calls);
    }

    // true 表示原始累计值已溢出，或按 eligible_calls/calls 外推时触及
    // uint64_t 表示上限。两种情况都不能把返回的 UINT64_MAX 当作精确耗时。
    bool EstimatedTotalNsOverflowed() const noexcept {
        if (total_ns_overflow) return true;
        if (sampling_interval == 0 || calls == 0 || eligible_calls == 0) return false;
        const long double estimate =
            static_cast<long double>(total_ns) *
            static_cast<long double>(eligible_calls) /
            static_cast<long double>(calls);
        return estimate >= static_cast<long double>(
            (std::numeric_limits<uint64_t>::max)());
    }

    uint64_t EstimatedTotalNs() const noexcept {
        // 固定乘 sampling_interval 在短窗口/不完整周期中会系统性低估；
        // 用本阶段自己的 calls/eligible_calls，不能借用其它阶段的分母。
        if (EstimatedTotalNsOverflowed())
            return (std::numeric_limits<uint64_t>::max)();
        if (sampling_interval == 0 || calls == 0 || eligible_calls == 0) return 0;
        const long double estimate =
            static_cast<long double>(total_ns) *
            static_cast<long double>(eligible_calls) /
            static_cast<long double>(calls);
        return static_cast<uint64_t>(estimate);
    }
};

// 合并两个阶段计时快照。活动 WAL 与 DB 累计统计汇总时使用饱和加法，
// 并传播任一输入的 total_ns_overflow，避免长时间运行后静默回绕。
inline void MergeDurationSnapshot(DurationSnapshot* total,
    const DurationSnapshot& active) noexcept {
    if (!total) return;
    constexpr uint64_t kMax = (std::numeric_limits<uint64_t>::max)();
    const bool overflow = total->total_ns_overflow || active.total_ns_overflow ||
        active.total_ns > kMax - total->total_ns;
    total->total_ns = overflow ? kMax : total->total_ns + active.total_ns;
    total->total_ns_overflow = overflow;
    total->calls = active.calls > kMax - total->calls
        ? kMax : total->calls + active.calls;
    total->eligible_calls = active.eligible_calls > kMax - total->eligible_calls
        ? kMax : total->eligible_calls + active.eligible_calls;
    total->max_ns = std::max(total->max_ns, active.max_ns);
    total->sampling_interval = active.sampling_interval;
    total->weakly_consistent = true;
}

class AtomicDurationCounter {
public:
    // 只允许在工作线程启动前配置；配置后 sampling_interval_ 只读。
    void SetSamplingInterval(uint32_t interval) noexcept {
        sampling_interval_ = interval;
    }

    bool MarkEligible() noexcept {
        const uint64_t ordinal =
            eligible_calls_.fetch_add(1, std::memory_order_relaxed) + 1;
        return sampling_interval_ != 0 &&
            (sampling_interval_ == 1 || ordinal % sampling_interval_ == 0);
    }

    void Record(uint64_t ns) noexcept {
        SaturatingAdd(total_ns_, ns, total_ns_overflow_);
        calls_.fetch_add(1, std::memory_order_relaxed);
        uint64_t old = max_ns_.load(std::memory_order_relaxed);
        while (old < ns && !max_ns_.compare_exchange_weak(
            old, ns, std::memory_order_relaxed, std::memory_order_relaxed)) {}
    }

    DurationSnapshot Snapshot() const noexcept {
        DurationSnapshot out;
        out.total_ns = total_ns_.load(std::memory_order_relaxed);
        out.total_ns_overflow = total_ns_overflow_.load(std::memory_order_relaxed);
        out.calls = calls_.load(std::memory_order_relaxed);
        out.max_ns = max_ns_.load(std::memory_order_relaxed);
        out.eligible_calls = eligible_calls_.load(std::memory_order_relaxed);
        out.sampling_interval = sampling_interval_;
        return out;
    }

    // 将已轮转 WAL 的累计值并入 DB 级计数；仅观测数据，无同步语义。
    void Merge(const DurationSnapshot& other) noexcept {
        SaturatingAdd(total_ns_, other.total_ns, total_ns_overflow_);
        if (other.total_ns_overflow)
            total_ns_overflow_.store(true, std::memory_order_relaxed);
        calls_.fetch_add(other.calls, std::memory_order_relaxed);
        eligible_calls_.fetch_add(other.eligible_calls, std::memory_order_relaxed);
        uint64_t old = max_ns_.load(std::memory_order_relaxed);
        while (old < other.max_ns && !max_ns_.compare_exchange_weak(
            old, other.max_ns, std::memory_order_relaxed, std::memory_order_relaxed)) {}
    }

private:
    static void SaturatingAdd(std::atomic<uint64_t>& target, uint64_t value,
        std::atomic<bool>& overflow) noexcept {
        uint64_t current = target.load(std::memory_order_relaxed);
        for (;;) {
            const bool would_overflow = value > UINT64_MAX - current;
            const uint64_t next = would_overflow ? UINT64_MAX : current + value;
            if (target.compare_exchange_weak(current, next,
                std::memory_order_relaxed, std::memory_order_relaxed)) {
                if (would_overflow) overflow.store(true, std::memory_order_relaxed);
                return;
            }
        }
    }

    uint32_t sampling_interval_ = 1; // 构造完成后只读，先配置再启动并发工作线程
    std::atomic<uint64_t> total_ns_{0};
    std::atomic<bool> total_ns_overflow_{false};
    std::atomic<uint64_t> calls_{0};
    std::atomic<uint64_t> max_ns_{0};
    std::atomic<uint64_t> eligible_calls_{0};
};

// RAII 阶段计时器。关闭或未抽中样本时不读取时钟；eligible 仍会单独统计。
// 低频阶段默认 interval=1，全量计时；高频阶段由 DB/WAL 在构造时配置采样间隔。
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

    // 提前结算计时区间，适用于锁在作用域结束前显式 unlock 的路径。
    // Stop 可重复调用；只有第一次会记录样本，避免把解锁后的时间计入 hold。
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
